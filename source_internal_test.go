package streamiofilereceiver

import (
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/AlexAslan/streamio/objectio"
	"github.com/AlexAslan/streamio/rangeio"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/config/configopaque"
)

func TestConfig_ValidateRemote(t *testing.T) {
	t.Parallel()

	with := func(include string, mutate func(*Config)) *Config {
		c := createDefaultConfig()
		c.Include = []string{include}
		if mutate != nil {
			mutate(c)
		}
		return c
	}

	for name, tc := range map[string]struct {
		cfg *Config
		ok  bool
	}{
		"s3 glob":               {with("s3://bucket/logs/*.parquet", nil), true},
		"gs key":                {with("gs://bucket/logs/a.parquet", nil), true},
		"azure glob":            {with("azblob://acct/cont/logs/*.csv", nil), true},
		"https url with query":  {with("https://host/a.parquet?X-Amz-Signature=abc", nil), true},
		"https glob":            {with("https://host/logs/*.parquet", nil), false},
		"unknown scheme":        {with("ftp://host/a", nil), false},
		"http is not supported": {with("http://host/a", nil), false},
		"s3 without a key":      {with("s3://bucket", nil), false},
		"s3 without a bucket":   {with("s3:///key", nil), false},
		"local path unchanged":  {with("/data/*.parquet", nil), true},
		"endpoint":              {with("s3://b/k", func(c *Config) { c.Remote.Endpoint = "http://localhost:4566" }), true},
		"endpoint with secrets": {with("s3://b/k", func(c *Config) { c.Remote.Endpoint = "https://u:p@host" }), false},
		"endpoint with a query": {with("s3://b/k", func(c *Config) { c.Remote.Endpoint = "https://host/?sig=x" }), false},
		"endpoint not a URL":    {with("s3://b/k", func(c *Config) { c.Remote.Endpoint = "localhost" }), false},
		"headers with an https include": {with("https://host/a.parquet", func(c *Config) {
			c.Remote.Headers = map[string]configopaque.String{"X-Api-Key": "k"}
		}), true},
		"headers without an https include": {with("s3://b/k", func(c *Config) {
			c.Remote.Headers = map[string]configopaque.String{"X-Api-Key": "k"}
		}), false},
		"a reserved header": {with("https://host/a.parquet", func(c *Config) {
			c.Remote.Headers = map[string]configopaque.String{"Range": "bytes=0-1"}
		}), false},
		"a header value with a newline": {with("https://host/a.parquet", func(c *Config) {
			c.Remote.Headers = map[string]configopaque.String{"X-Api-Key": "a\nb"}
		}), false},
		"negative concurrency": {with("s3://b/k", func(c *Config) { c.Remote.ConcurrentObjects = -1 }), false},
		"negative block size":  {with("s3://b/k", func(c *Config) { c.Remote.BlockSize = -1 }), false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if tc.ok {
				require.NoError(t, tc.cfg.Validate())
			} else {
				require.Error(t, tc.cfg.Validate())
			}
		})
	}
}

func TestConfig_ValidateErrorsDoNotEchoPresignedURLs(t *testing.T) {
	t.Parallel()
	c := createDefaultConfig()
	c.Include = []string{"https://host/logs/*.parquet?X-Amz-Signature=topsecret"}
	err := c.Validate()
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "topsecret")
}

func TestExcluded(t *testing.T) {
	t.Parallel()
	object := location{id: "s3://b/logs/2026/a.tmp", display: "s3://b/logs/2026/a.tmp", remote: true}
	file := location{id: "/data/a.tmp", display: "/data/a.tmp"}

	for name, tc := range map[string]struct {
		pattern string
		loc     location
		want    bool
	}{
		"object: basename pattern":         {"*.tmp", object, true},
		"object: basename pattern, no hit": {"*.csv", object, false},
		"object: pattern with a slash":     {"s3://b/logs/2026/*.tmp", object, true},
		"object: star stays in a segment":  {"s3://b/logs/*.tmp", object, false},
		"file: full path pattern":          {"/data/*.tmp", file, true},
		"file: basename pattern as before": {"*.tmp", file, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got, err := excluded(tc.pattern, tc.loc)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestSchemeOf(t *testing.T) {
	t.Parallel()
	assert.Empty(t, schemeOf("/data/a.parquet"))
	assert.Empty(t, schemeOf(`C:\data\a.parquet`))
	assert.Equal(t, "s3", schemeOf("S3://b/k"))
}

// TestRemoteHeaders_AreSentToAnHTTPSObject opens an object on a TLS server that wants a key, with the options the
// receiver builds from remote.headers.
func TestRemoteHeaders_AreSentToAnHTTPSObject(t *testing.T) {
	t.Parallel()

	const key = "k3y-value"
	body := strings.Repeat("x", 100)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Api-Key") != key {
			http.Error(w, "no", http.StatusUnauthorized)
			return
		}
		w.Header().Set("ETag", `"v1"`)
		http.ServeContent(w, r, "a.ndjson", time.Unix(0, 0), strings.NewReader(body))
	}))
	t.Cleanup(srv.Close)
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	trust := objectio.WithTLSConfig(&tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12})

	build := func(headers map[string]configopaque.String) cloudStore {
		cfg := createDefaultConfig()
		cfg.Remote.Headers = headers
		r := &fileReceiver{cfg: cfg}
		return cloudStore{opts: append(r.objectOptions(), trust)}
	}

	obj, err := build(map[string]configopaque.String{"X-Api-Key": key}).Open(t.Context(), srv.URL+"/a.ndjson")
	require.NoError(t, err)
	require.NoError(t, obj.Close())

	_, err = build(nil).Open(t.Context(), srv.URL+"/a.ndjson")
	require.ErrorIs(t, err, rangeio.ErrPermission, "without the header the server refuses")
}

func TestObjectOptions_AnonymousAddsAnOption(t *testing.T) {
	t.Parallel()

	options := func(anonymous bool) int {
		cfg := createDefaultConfig()
		cfg.Remote.Anonymous = anonymous
		return len((&fileReceiver{cfg: cfg}).objectOptions())
	}
	require.Equal(t, options(false)+1, options(true))
}
