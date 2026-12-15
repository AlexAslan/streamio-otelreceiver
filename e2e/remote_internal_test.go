//go:build integration

package e2e

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/url"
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

// devAccountKey is the well-known development key that Azure emulators accept.
const devAccountKey = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="

// emulator is one object store run as an emulator (see docs/configuration.md), and how to fill it.
type emulator struct {
	// setup returns a func that uploads an object, the URL prefix of the bucket, and the receiver's remote
	// settings. endpoint is the value of env.
	setup func(t *testing.T, endpoint string, send sendFunc) (
		put func(key string, body []byte), prefix string, remote streamiofilereceiver.RemoteConfig,
	)
	// name is the test's name; env holds the endpoint of the emulator, which skips the test when unset.
	name, env string
}

// sendFunc makes one HTTP request to an emulator and fails the test unless it succeeds.
type sendFunc func(method, url string, header map[string]string, body []byte)

func emulators() []emulator {
	return []emulator{
		{
			name: "s3", env: "FLOCI_S3_ENDPOINT", // docker run -p 4566:4566 floci/floci
			setup: func(t *testing.T, endpoint string, send sendFunc) (
				func(string, []byte), string, streamiofilereceiver.RemoteConfig,
			) {
				t.Helper()
				t.Setenv("AWS_ACCESS_KEY_ID", "test")
				t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
				t.Setenv("AWS_REGION", "us-east-1")
				bucket := fmt.Sprintf("recv-%d", time.Now().UnixNano())
				send(http.MethodPut, endpoint+"/"+bucket, nil, nil)
				return func(key string, body []byte) { send(http.MethodPut, endpoint+"/"+bucket+"/"+key, nil, body) },
					"s3://" + bucket + "/",
					streamiofilereceiver.RemoteConfig{Endpoint: endpoint, PathStyle: true, AllowInsecure: true, BlockSize: 1 << 20}
			},
		},
		{
			name: "gcs", env: "FLOCI_GCS_ENDPOINT", // docker run -p 4588:4588 floci/floci-gcp; .../storage/v1/
			setup: func(t *testing.T, endpoint string, send sendFunc) (
				func(string, []byte), string, streamiofilereceiver.RemoteConfig,
			) {
				t.Helper()
				u, err := url.Parse(endpoint)
				require.NoError(t, err)
				host := u.Scheme + "://" + u.Host
				bucket := fmt.Sprintf("recv-%d", time.Now().UnixNano())
				send(http.MethodPost, host+"/storage/v1/b?project=p", map[string]string{"Content-Type": "application/json"},
					[]byte(`{"name":"`+bucket+`"}`))
				return func(key string, body []byte) {
						send(http.MethodPost, host+"/upload/storage/v1/b/"+bucket+"/o?uploadType=media&name="+url.QueryEscape(key),
							map[string]string{"Content-Type": "application/octet-stream"}, body)
					},
					"gs://" + bucket + "/",
					streamiofilereceiver.RemoteConfig{Endpoint: endpoint, AllowInsecure: true, BlockSize: 1 << 20}
			},
		},
		{
			name: "azure", env: "FLOCI_AZ_ENDPOINT", // docker run -p 4577:4577 floci/floci-az; .../devstoreaccount1
			setup: func(t *testing.T, endpoint string, send sendFunc) (
				func(string, []byte), string, streamiofilereceiver.RemoteConfig,
			) {
				t.Helper()
				// The well-known development account and key that Azure emulators accept.
				t.Setenv("AZURE_STORAGE_KEY", devAccountKey)
				container := fmt.Sprintf("recv-%d", time.Now().UnixNano())
				send(http.MethodPut, endpoint+"/"+container+"?restype=container", nil, nil)
				return func(key string, body []byte) {
						send(http.MethodPut, endpoint+"/"+container+"/"+key, map[string]string{"x-ms-blob-type": "BlockBlob"}, body)
					},
					"azblob://devstoreaccount1/" + container + "/",
					streamiofilereceiver.RemoteConfig{Endpoint: endpoint, AllowInsecure: true, BlockSize: 1 << 20}
			},
		},
	}
}

// TestReceiverReadsObjects reads files uploaded to each emulator that is running and checks what arrives.
func TestReceiverReadsObjects(t *testing.T) {
	for _, em := range emulators() {
		t.Run(em.name, func(t *testing.T) {
			endpoint := os.Getenv(em.env)
			if endpoint == "" {
				t.Skip(em.env + " is not set")
			}
			t.Cleanup(http.DefaultClient.CloseIdleConnections)
			send := func(method, target string, header map[string]string, body []byte) {
				req, err := http.NewRequestWithContext(t.Context(), method, target, bytes.NewReader(body))
				require.NoError(t, err)
				for k, v := range header {
					req.Header.Set(k, v)
				}
				resp, err := http.DefaultClient.Do(req)
				require.NoError(t, err)
				require.NoError(t, resp.Body.Close())
				require.Less(t, resp.StatusCode, 300, "%s %s", method, target)
			}
			put, prefix, remote := em.setup(t, endpoint, send)

			uploadFixtures(t, put)

			cfg := streamiofilereceiver.NewFactory().CreateDefaultConfig().(*streamiofilereceiver.Config)
			cfg.Include = []string{prefix + "logs/*.ndjson", prefix + "logs/*.parquet"}
			cfg.Exclude = []string{"skip.*"}
			cfg.Fields.Timestamp, cfg.Fields.Body = "time", "msg"
			cfg.Remote = remote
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

			assertObjectMetrics(t, tt)
			assert.Equal(t, map[string]bool{prefix + "logs/a.ndjson": true, prefix + "logs/b.parquet": true}, loggedPaths(sink))
		})
	}
}

// uploadFixtures puts 250 NDJSON rows, an object to exclude and 500 Parquet rows under logs/.
func uploadFixtures(t *testing.T, put func(key string, body []byte)) {
	t.Helper()
	var nd strings.Builder
	for i := range 250 {
		fmt.Fprintf(&nd, `{"time":"2024-01-01T00:00:00Z","msg":"m%d"}`+"\n", i)
	}
	put("logs/a.ndjson", []byte(nd.String()))
	put("logs/skip.tmp.ndjson", []byte(`{"time":"2024-01-01T00:00:00Z","msg":"skipped"}`+"\n"))

	var pq bytes.Buffer
	w := parquetgo.NewGenericWriter[remoteRow](&pq)
	rows := make([]remoteRow, 500)
	for i := range rows {
		rows[i] = remoteRow{Msg: fmt.Sprintf("p%d", i), Time: 1_704_067_200_000 + int64(i)}
	}
	_, err := w.Write(rows)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	put("logs/b.parquet", pq.Bytes())
}

// assertObjectMetrics checks the request and byte counters moved: every object is read at least once.
func assertObjectMetrics(t *testing.T, tt *componenttest.Telemetry) {
	t.Helper()
	for _, name := range []string{"requests", "bytes_fetched"} {
		m, err := tt.GetMetric("otelcol_receiver_streamiofile_object_" + name)
		require.NoError(t, err, name)
		sum, ok := m.Data.(metricdata.Sum[int64])
		require.True(t, ok, name)
		require.NotEmpty(t, sum.DataPoints, name)
		assert.Positive(t, sum.DataPoints[0].Value, name)
	}
}

// loggedPaths is the set of log.file.path resource attributes the sink received.
func loggedPaths(sink *consumertest.LogsSink) map[string]bool {
	paths := map[string]bool{}
	for _, l := range sink.AllLogs() {
		for i := range l.ResourceLogs().Len() {
			if v, ok := l.ResourceLogs().At(i).Resource().Attributes().Get("log.file.path"); ok {
				paths[v.Str()] = true
			}
		}
	}
	return paths
}
