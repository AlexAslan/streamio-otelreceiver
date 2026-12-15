package streamiofilereceiver

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
		"negative concurrency":  {with("s3://b/k", func(c *Config) { c.Remote.ConcurrentObjects = -1 }), false},
		"negative block size":   {with("s3://b/k", func(c *Config) { c.Remote.BlockSize = -1 }), false},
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
