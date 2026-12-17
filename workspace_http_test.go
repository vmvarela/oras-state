package orasstate

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

// Exercise the actual ORAS remote client, including tag listing and blob reads.
func workspaceHTTPFixture(t testing.TB, mode string, size int, delay time.Duration) (*Client, *atomic.Int64, []byte) {
	t.Helper()
	tag := stateTagPrefix + workspaceTagFor("bench")
	state := []byte(`{"version":4,"serial":1,"padding":"` + strings.Repeat("x", size-37) + `"}`)
	layer := digest.FromBytes(state)
	manifest := []byte(fmt.Sprintf(`{"schemaVersion":2,"artifactType":%q,"annotations":{%q:"bench"},"layers":[{"mediaType":%q,"digest":%q,"size":%d}]}`, artifactTypeState, annotationWorkspace, mediaTypeStateLayer, layer, len(state)))
	md := digest.FromBytes(manifest)
	var count atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count.Add(1)
		time.Sleep(delay)
		switch r.URL.Path {
		case "/v2/test/state/tags/list":
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"name":"test/state","tags":[%q]}`, tag)
		case "/v2/test/state/manifests/" + tag, "/v2/test/state/manifests/" + md.String():
			w.Header().Set("Content-Type", ocispec.MediaTypeImageManifest)
			w.Header().Set("Docker-Content-Digest", md.String())
			if r.Method == http.MethodGet {
				switch mode {
				case "missing":
					http.NotFound(w, r)
					return
				case "chunked":
					if r.URL.Path == "/v2/test/state/manifests/"+tag {
						w.(http.Flusher).Flush()
						_, _ = w.Write(manifest)
						return
					}
				case "corrupt":
					w.Header().Set("Docker-Content-Digest", layer.String())
				case "no-header":
					w.Header().Del("Docker-Content-Digest")
				}
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(manifest)))
			if r.Method != http.MethodHead {
				_, _ = w.Write(manifest)
			}
		case "/v2/test/state/blobs/" + layer.String():
			w.Header().Set("Content-Type", mediaTypeStateLayer)
			w.Header().Set("Docker-Content-Digest", layer.String())
			_, _ = w.Write(state)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	c, err := NewClient(strings.TrimPrefix(srv.URL, "http://"), "test/state", Config{PlainHTTP: true, HTTPClient: srv.Client()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c, &count, state
}

func BenchmarkWorkspaceHTTPGet(b *testing.B) {
	for _, size := range []int{10240, 102400, 1048576, 10485760} {
		for _, delay := range []time.Duration{0, 10 * time.Millisecond} {
			for _, path := range []string{"resolve", "direct"} {
				b.Run(fmt.Sprintf("%d/%s/%s", size, delay, path), func(b *testing.B) {
					c, count, want := workspaceHTTPFixture(b, "", size, delay)
					if path == "resolve" {
						// Hide the optional ReferenceFetcher to exercise the previous path.
						c.repoClient.inner = struct{ orasRepository }{c.repoClient.inner}
					}
					ctx := b.Context()
					got, err := c.Get(ctx, "bench")
					if err != nil || !bytes.Equal(got, want) {
						b.Fatalf("warm-up failed: %v", err)
					}
					count.Store(0)
					b.SetBytes(int64(len(want)))
					b.ReportAllocs()
					for b.Loop() {
						got, err = c.Get(ctx, "bench")
						if err != nil || len(got) != len(want) {
							b.Fatalf("Get failed: %v", err)
						}
					}
					b.ReportMetric(float64(count.Load())/float64(b.N), "requests/op")
				})
			}
		}
	}
}

func TestWorkspaceHTTPGet(t *testing.T) {
	for _, mode := range []string{"normal", "no-header", "chunked", "missing", "corrupt"} {
		t.Run(mode, func(t *testing.T) {
			c, count, want := workspaceHTTPFixture(t, mode, 10240, 0)
			got, err := c.Get(t.Context(), "bench")
			switch mode {
			case "missing":
				if !isMissingContent(err) {
					t.Fatalf("expected missing content, got %v", err)
				}
			case "corrupt":
				if err == nil || !strings.Contains(err.Error(), "digest mismatch") {
					t.Fatalf("expected digest mismatch, got %v", err)
				}
			default:
				if err != nil || !bytes.Equal(got, want) {
					t.Fatalf("Get failed: %v", err)
				}
				n := int64(3)
				if mode == "no-header" || mode == "chunked" {
					n = 5
				}
				if count.Load() != n {
					t.Fatalf("requests = %d, want %d", count.Load(), n)
				}
			}
		})
	}
}
