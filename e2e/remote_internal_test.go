//go:build integration

package e2e

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	parquetgo "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	streamiofilereceiver "github.com/AlexAslan/streamio-otelreceiver"
	"github.com/AlexAslan/streamio-otelreceiver/internal/metadatatest"
)

type remoteRow struct {
	Msg  string `parquet:"msg"`
	Time int64  `parquet:"time,timestamp(millisecond)"`
}

// TestReceiverReadsObjectsFromS3 reads files uploaded to the floci S3 emulator
// (docker run -p 4566:4566 floci/floci; FLOCI_S3_ENDPOINT=http://localhost:4566).
func TestReceiverReadsObjectsFromS3(t *testing.T) {
	endpoint := os.Getenv("FLOCI_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("FLOCI_S3_ENDPOINT is not set")
	}
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_REGION", "us-east-1")

	t.Cleanup(http.DefaultClient.CloseIdleConnections)
	bucket := fmt.Sprintf("recv-%d", time.Now().UnixNano())
	put := func(path string, body []byte) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, endpoint+"/"+path, bytes.NewReader(body))
		require.NoError(t, err)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		require.Equal(t, http.StatusOK, resp.StatusCode, path)
	}
	put(bucket, nil)

	var nd strings.Builder
	for i := range 250 {
		fmt.Fprintf(&nd, `{"time":"2024-01-01T00:00:00Z","msg":"m%d"}`+"\n", i)
	}
	put(bucket+"/logs/a.ndjson", []byte(nd.String()))
	put(bucket+"/logs/skip.tmp.ndjson", []byte(`{"time":"2024-01-01T00:00:00Z","msg":"skipped"}`+"\n"))

	var pq bytes.Buffer
	w := parquetgo.NewGenericWriter[remoteRow](&pq)
	rows := make([]remoteRow, 500)
	for i := range rows {
		rows[i] = remoteRow{Msg: fmt.Sprintf("p%d", i), Time: 1_704_067_200_000 + int64(i)}
	}
	_, err := w.Write(rows)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	put(bucket+"/logs/b.parquet", pq.Bytes())

	cfg := streamiofilereceiver.NewFactory().CreateDefaultConfig().(*streamiofilereceiver.Config)
	cfg.Include = []string{"s3://" + bucket + "/logs/*.ndjson", "s3://" + bucket + "/logs/*.parquet"}
	cfg.Exclude = []string{"skip.*"}
	cfg.Fields.Timestamp, cfg.Fields.Body = "time", "msg"
	cfg.Remote = streamiofilereceiver.RemoteConfig{
		Endpoint: endpoint, PathStyle: true, AllowInsecure: true, BlockSize: 1 << 20,
	}
	require.NoError(t, cfg.Validate())

	factory := streamiofilereceiver.NewFactory()
	sink := new(consumertest.LogsSink)
	tt := componenttest.NewTelemetry()
	t.Cleanup(func() { require.NoError(t, tt.Shutdown(context.Background())) })
	r, err := factory.CreateLogs(context.Background(), metadatatest.NewSettings(tt), cfg, sink)
	require.NoError(t, err)
	require.NoError(t, r.Start(context.Background(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, r.Shutdown(context.Background())) })

	require.Eventually(t, func() bool { return sink.LogRecordCount() >= 750 }, 20*time.Second, 20*time.Millisecond)
	time.Sleep(200 * time.Millisecond)
	assert.Equal(t, 750, sink.LogRecordCount(), "the excluded object is not read")

	// Every object is read at least once, so there are requests and fetched bytes, and no retries.
	for _, name := range []string{"requests", "bytes_fetched"} {
		m, merr := tt.GetMetric("otelcol_receiver_streamiofile_object_" + name)
		require.NoError(t, merr, name)
		sum, ok := m.Data.(metricdata.Sum[int64])
		require.True(t, ok, name)
		require.NotEmpty(t, sum.DataPoints, name)
		assert.Positive(t, sum.DataPoints[0].Value, name)
	}

	paths := map[string]bool{}
	for _, l := range sink.AllLogs() {
		for i := range l.ResourceLogs().Len() {
			if v, ok := l.ResourceLogs().At(i).Resource().Attributes().Get("log.file.path"); ok {
				paths[v.Str()] = true
			}
		}
	}
	assert.Equal(t, map[string]bool{
		"s3://" + bucket + "/logs/a.ndjson": true, "s3://" + bucket + "/logs/b.parquet": true,
	}, paths)
}
