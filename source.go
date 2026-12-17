package streamiofilereceiver

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"

	"github.com/AlexAslan/streamio"
	"github.com/AlexAslan/streamio/objectio"
	"github.com/AlexAslan/streamio/rangeio"
)

// remoteSchemes are the URL schemes an include entry can use to name objects instead of files.
const schemeHTTPS = "https"

// isRemoteScheme says whether scheme names object storage or an https URL.
func isRemoteScheme(scheme string) bool {
	switch scheme {
	case "s3", "gs", "azblob", schemeHTTPS:
		return true
	default:
		return false
	}
}

// objectStore lists and opens objects; the receiver uses objectio's, and tests replace it.
type objectStore interface {
	List(ctx context.Context, pattern string) ([]objectio.Entry, error)
	Open(ctx context.Context, url string) (remoteObject, error)
}

// remoteObject is an opened object: what *objectio.Object offers the receiver.
type remoteObject interface {
	Source() streamio.Source
	Info() rangeio.Info
	Stats() rangeio.Stats
	Close() error
}

// cloudStore is the objectStore backed by objectio.
type cloudStore struct{ opts []objectio.Option }

func (c cloudStore) List(ctx context.Context, pattern string) ([]objectio.Entry, error) {
	return objectio.List(ctx, pattern, c.opts...) //nolint:wrapcheck // the caller adds the pattern
}

//nolint:ireturn // objectStore returns the interface.
func (c cloudStore) Open(ctx context.Context, url string) (remoteObject, error) {
	return objectio.Open(ctx, url, c.opts...) //nolint:wrapcheck // the caller adds the name
}

// location is one file or object the receiver can read.
type location struct {
	// id is what opens it: a path, or a URL that must never be logged, since it may hold a signature.
	id string
	// display is what is logged and put on records: the path, or the URL without its query or user info.
	display string
	stamp   stamp
	remote  bool
}

// schemeOf returns the URL scheme of an include entry, or "" for a local path.
func schemeOf(pattern string) string {
	scheme, _, found := strings.Cut(pattern, "://")
	if !found {
		return ""
	}
	return strings.ToLower(scheme)
}

// list expands Include and Exclude into a sorted, de-duplicated list of files and objects.
func (r *fileReceiver) list(ctx context.Context) ([]location, error) {
	found := map[string]location{}
	for _, pattern := range r.cfg.Include {
		var (
			locs []location
			err  error
		)
		if schemeOf(pattern) == "" {
			locs, err = listLocal(pattern)
		} else {
			locs, err = r.listRemote(ctx, pattern)
		}
		if err != nil {
			return nil, err
		}
		for _, loc := range locs {
			found[loc.id] = loc
		}
	}

	for _, pattern := range r.cfg.Exclude {
		for id, loc := range found {
			ok, err := excluded(pattern, loc)
			if err != nil {
				return nil, fmt.Errorf("exclude %q: %w", pattern, err)
			}
			if ok {
				delete(found, id)
			}
		}
	}

	out := make([]location, 0, len(found))
	for _, loc := range found {
		out = append(out, loc)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].id < out[j].id })
	return out, nil
}

// excluded says whether an Exclude pattern removes loc. For a file the pattern is matched against its
// path. For an object, `*` cannot cross a `/`, so a pattern without one is matched against the key's last
// segment and one with a `/` against the whole URL.
func excluded(pattern string, loc location) (bool, error) {
	if !loc.remote {
		return filepath.Match(pattern, loc.id)
	}
	target := loc.display
	if !strings.Contains(pattern, "/") {
		target = path.Base(target)
	}
	return path.Match(pattern, target)
}

func listLocal(pattern string) ([]location, error) {
	matches, err := filepath.Glob(pattern)
	if err != nil {
		return nil, fmt.Errorf("include %q: %w", pattern, err)
	}
	var locs []location
	for _, p := range matches {
		info, statErr := os.Stat(p)
		if statErr != nil || !info.Mode().IsRegular() {
			continue
		}
		locs = append(locs, location{id: p, display: p, stamp: stamp{modTime: info.ModTime(), size: info.Size()}})
	}
	return locs, nil
}

// listRemote lists the objects a pattern names. An https URL names one object and is not listed; it is
// opened to learn its size and version.
func (r *fileReceiver) listRemote(ctx context.Context, pattern string) ([]location, error) {
	if schemeOf(pattern) == schemeHTTPS {
		obj, err := r.objects.Open(ctx, pattern)
		if err != nil {
			return nil, fmt.Errorf("include %q: %w", rangeio.Redact(pattern), err)
		}
		defer func() { r.recordRequests(ctx, obj.Stats()); _ = obj.Close() }()
		info := obj.Info()
		return []location{{
			id: pattern, display: info.Name, remote: true, stamp: stamp{size: info.Size, version: info.Version},
		}}, nil
	}

	entries, err := r.objects.List(ctx, pattern)
	if err != nil {
		return nil, fmt.Errorf("include %q: %w", rangeio.Redact(pattern), err)
	}
	locs := make([]location, 0, len(entries))
	for _, e := range entries {
		locs = append(locs, location{
			id: e.URL, display: e.URL, remote: true,
			stamp: stamp{modTime: e.ModTime, size: e.Size, version: e.Version},
		})
	}
	return locs, nil
}

// objectOptions turns the remote settings into objectio options.
func (r *fileReceiver) objectOptions() []objectio.Option {
	rc := r.cfg.Remote
	opts := []objectio.Option{objectio.WithProviders(providers()...), objectio.WithWorkers(r.workers())}
	if rc.Endpoint != "" {
		opts = append(opts, objectio.WithEndpoint(rc.Endpoint))
	}
	if rc.PathStyle {
		opts = append(opts, objectio.WithPathStyle())
	}
	if rc.Region != "" {
		opts = append(opts, objectio.WithRegion(rc.Region))
	}
	if rc.AllowInsecure {
		opts = append(opts, objectio.WithAllowInsecure())
	}
	if rc.Anonymous {
		opts = append(opts, objectio.WithAnonymous())
	}
	for name, value := range rc.Headers {
		opts = append(opts, objectio.WithHeader(name, string(value)))
	}
	if rc.BlockSize > 0 {
		opts = append(opts, objectio.WithReaderOptions(rangeio.WithBlockSize(rc.BlockSize)))
	}
	return opts
}

// open returns a source for loc and the func that releases it.
func (r *fileReceiver) open(ctx context.Context, loc location) (streamio.Source, func(), error) {
	if loc.remote {
		obj, err := r.objects.Open(ctx, loc.id)
		if err != nil {
			return streamio.Source{}, nil, fmt.Errorf("open %s: %w", loc.display, err)
		}
		return obj.Source(), func() { r.recordRequests(ctx, obj.Stats()); _ = obj.Close() }, nil
	}

	f, err := os.Open(loc.id)
	if err != nil {
		return streamio.Source{}, nil, err //nolint:wrapcheck // os errors already name the path
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return streamio.Source{}, nil, err //nolint:wrapcheck // os errors already name the path
	}
	return streamio.Source{Reader: f, Size: info.Size(), Name: loc.id}, func() { _ = f.Close() }, nil
}

// recordRequests adds one object's request counts to the receiver's metrics.
func (r *fileReceiver) recordRequests(ctx context.Context, st rangeio.Stats) {
	r.tel.ReceiverStreamiofileObjectRequests.Add(ctx, st.Requests)
	r.tel.ReceiverStreamiofileObjectBytesFetched.Add(ctx, st.Bytes)
	r.tel.ReceiverStreamiofileObjectRetries.Add(ctx, st.Retries)
}

// retryable says whether a failed read of an object is worth trying again.
func retryable(err error) bool {
	return !errors.Is(err, rangeio.ErrNotFound) && !errors.Is(err, rangeio.ErrPermission) &&
		!errors.Is(err, objectio.ErrInsecure) && !errors.Is(err, objectio.ErrUnsupportedScheme)
}
