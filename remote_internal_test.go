package streamiofilereceiver

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexAslan/streamio"
	"github.com/AlexAslan/streamio/objectio"
	"github.com/AlexAslan/streamio/rangeio"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/receiver/receivertest"

	"github.com/AlexAslan/streamio-otelreceiver/internal/metadata"
)

var errTransient = errors.New("connection reset")

// fakeObject is an object held in memory.
type fakeObject struct {
	version string
	body    []byte
}

// fakeStore is an objectStore over in-memory objects, with failures that can be injected.
type fakeStore struct {
	objects  map[string]*fakeObject // by URL
	openErrs map[string][]error     // errors to return, in order, before an Open succeeds
	opens    map[string]int
	mu       sync.Mutex
}

func newFakeStore() *fakeStore {
	return &fakeStore{objects: map[string]*fakeObject{}, openErrs: map[string][]error{}, opens: map[string]int{}}
}

func (f *fakeStore) put(url, body, version string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.objects[url] = &fakeObject{body: []byte(body), version: version}
}

func (f *fakeStore) List(_ context.Context, pattern string) ([]objectio.Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	prefix, _, _ := strings.Cut(pattern, "*")
	var out []objectio.Entry
	for url, o := range f.objects {
		if strings.HasPrefix(url, prefix) {
			out = append(out, objectio.Entry{URL: url, Size: int64(len(o.body)), Version: o.version})
		}
	}
	return out, nil
}

//nolint:ireturn // objectStore returns the interface.
func (f *fakeStore) Open(_ context.Context, url string) (remoteObject, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.opens[url]++
	if errs := f.openErrs[url]; len(errs) > 0 {
		f.openErrs[url] = errs[1:]
		return nil, errs[0]
	}
	o, ok := f.objects[url]
	if !ok {
		return nil, rangeio.ErrNotFound
	}
	return &openedFake{url: url, body: o.body, version: o.version}, nil
}

type openedFake struct {
	url, version string
	body         []byte
}

func (o *openedFake) Source() streamio.Source {
	return streamio.Source{Reader: bytes.NewReader(o.body), Size: int64(len(o.body)), Name: rangeio.Redact(o.url)}
}

func (o *openedFake) Info() rangeio.Info {
	return rangeio.Info{Name: rangeio.Redact(o.url), Size: int64(len(o.body)), Version: o.version}
}

func (o *openedFake) Stats() rangeio.Stats {
	return rangeio.Stats{Requests: 1, Bytes: int64(len(o.body))}
}
func (o *openedFake) Close() error { return nil }

var _ io.Closer = (*openedFake)(nil)

func ndjson(prefix string, n int) string {
	var b strings.Builder
	for i := range n {
		fmt.Fprintf(&b, `{"time":"2024-01-01T00:00:00Z","msg":"%s%d"}`+"\n", prefix, i)
	}
	return b.String()
}

// remoteReceiver builds a receiver over store whose pauses between attempts are zero.
func remoteReceiver(t *testing.T, store *fakeStore, include ...string) (*fileReceiver, *consumertest.LogsSink) {
	t.Helper()
	cfg := createDefaultConfig()
	cfg.Include = include
	cfg.Fields.Timestamp, cfg.Fields.Body = "time", "msg"
	require.NoError(t, cfg.Validate())

	sink := new(consumertest.LogsSink)
	r, err := newReceiver(cfg, receivertest.NewNopSettings(metadata.Type), sink)
	require.NoError(t, err)
	r.objects = store
	r.pause = func(int) time.Duration { return 0 }
	return r, sink
}

func TestRemote_ReadsListedObjectsAndHonoursExclude(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	store.put("s3://b/logs/a.ndjson", ndjson("a", 10), "v1")
	store.put("s3://b/logs/b.ndjson", ndjson("b", 5), "v1")
	store.put("s3://b/logs/skip.tmp", ndjson("x", 99), "v1")

	r, sink := remoteReceiver(t, store, "s3://b/logs/*")
	r.cfg.Exclude = []string{"*.tmp"}
	r.scan(t.Context())

	assert.Equal(t, 15, sink.LogRecordCount())
	assert.Zero(t, store.opens["s3://b/logs/skip.tmp"])
}

func TestRemote_RetriesTransientFailures(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	url := "s3://b/a.ndjson"
	store.put(url, ndjson("a", 10), "v1")
	store.openErrs[url] = []error{errTransient, errTransient}

	r, sink := remoteReceiver(t, store, url)
	r.scan(t.Context())

	assert.Equal(t, 3, store.opens[url], "two failures and a success")
	assert.Equal(t, 10, sink.LogRecordCount(), "rows are delivered once")
}

func TestRemote_GivesUpAfterTheAttempts(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	url := "s3://b/a.ndjson"
	store.put(url, ndjson("a", 10), "v1")
	store.openErrs[url] = []error{errTransient, errTransient, errTransient, errTransient}

	r, sink := remoteReceiver(t, store, url)
	r.scan(t.Context())

	assert.Equal(t, readAttempts, store.opens[url])
	assert.Zero(t, sink.LogRecordCount())

	// The object was not marked done, so the next poll reads it again.
	r.scan(t.Context())
	assert.Equal(t, 10, sink.LogRecordCount())
}

func TestRemote_DoesNotRetryAMissingOrForbiddenObject(t *testing.T) {
	t.Parallel()
	for name, err := range map[string]error{"missing": rangeio.ErrNotFound, "forbidden": rangeio.ErrPermission} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := newFakeStore()
			url := "s3://b/a.ndjson"
			store.put(url, ndjson("a", 3), "v1")
			store.openErrs[url] = []error{err, err, err}

			r, sink := remoteReceiver(t, store, url)
			r.scan(t.Context())

			assert.Equal(t, 1, store.opens[url])
			assert.Zero(t, sink.LogRecordCount())
		})
	}
}

func TestRemote_ReadsAChangedObjectAgainAndAnUnchangedOneOnce(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	url := "s3://b/a.ndjson"
	store.put(url, ndjson("a", 4), "v1")

	r, sink := remoteReceiver(t, store, "s3://b/*")
	r.scan(t.Context())
	r.scan(t.Context())
	assert.Equal(t, 4, sink.LogRecordCount(), "an unchanged object is not read again")

	store.put(url, ndjson("a", 6), "v2")
	r.scan(t.Context())
	assert.Equal(t, 4+6, sink.LogRecordCount(), "a new version is read again")
}

func TestRemote_RecordsCarryTheRedactedName(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	store.put("s3://b/a.ndjson", ndjson("a", 2), "v1")

	r, sink := remoteReceiver(t, store, "s3://b/*")
	r.scan(t.Context())

	require.NotEmpty(t, sink.AllLogs())
	path, ok := sink.AllLogs()[0].ResourceLogs().At(0).Resource().Attributes().Get("log.file.path")
	require.True(t, ok)
	assert.Equal(t, "s3://b/a.ndjson", path.Str())
}

func TestRemote_ListingErrorsDoNotEchoAPresignedURL(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	presigned := "https://host/a.parquet?X-Amz-Signature=topsecret"
	store.openErrs[presigned] = []error{errTransient}

	r, _ := remoteReceiver(t, store, presigned)
	_, err := r.list(t.Context())

	require.Error(t, err)
	assert.NotContains(t, err.Error(), "topsecret")
}

// slowStore is a fakeStore whose Open waits, so overlapping reads can be seen.
type slowStore struct {
	*fakeStore
	inFlight, peak atomic.Int32
}

//nolint:ireturn // objectStore returns the interface.
func (s *slowStore) Open(ctx context.Context, url string) (remoteObject, error) {
	n := s.inFlight.Add(1)
	for {
		p := s.peak.Load()
		if n <= p || s.peak.CompareAndSwap(p, n) {
			break
		}
	}
	time.Sleep(30 * time.Millisecond)
	s.inFlight.Add(-1)
	return s.fakeStore.Open(ctx, url)
}

func TestRemote_ReadsObjectsConcurrentlyUpToTheLimit(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ limit int }{
		"one at a time":  {0},
		"explicit one":   {1},
		"three at once":  {3},
		"more than have": {20},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := &slowStore{fakeStore: newFakeStore()}
			for i := range 8 {
				store.put(fmt.Sprintf("s3://b/o%d.ndjson", i), ndjson("x", 5), "v1")
			}
			r, sink := remoteReceiver(t, store.fakeStore, "s3://b/*")
			r.objects = store
			r.cfg.Remote.ConcurrentObjects = tc.limit
			r.scan(t.Context())

			assert.Equal(t, 8*5, sink.LogRecordCount())
			if tc.limit <= 1 {
				assert.Equal(t, int32(1), store.peak.Load())
			} else {
				assert.LessOrEqual(t, store.peak.Load(), int32(tc.limit))
				assert.Greater(t, store.peak.Load(), int32(1), "reads overlap")
			}
		})
	}
}

func TestRemote_ReadsAGzipObject(t *testing.T) {
	t.Parallel()
	var zipped bytes.Buffer
	zw := gzip.NewWriter(&zipped)
	_, err := zw.Write([]byte(ndjson("g", 40)))
	require.NoError(t, err)
	require.NoError(t, zw.Close())

	store := newFakeStore()
	store.put("s3://b/a.ndjson.gz", zipped.String(), "v1")
	r, sink := remoteReceiver(t, store, "s3://b/*.gz")
	r.scan(t.Context())

	assert.Equal(t, 40, sink.LogRecordCount())
}
