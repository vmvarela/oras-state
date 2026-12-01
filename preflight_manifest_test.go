package orasstate

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"maps"
	"sync/atomic"
	"testing"

	digest "github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

type preflightRepo struct {
	delegatingRepo
	stateTag, markerTag         string
	manifest, layer             digest.Digest
	resolves, manifests, layers atomic.Int32
	afterFetch                  func(context.Context) error
	afterMarker                 func(context.Context) error
	fetchFired, markerFired     atomic.Bool
}

func (r *preflightRepo) Resolve(ctx context.Context, ref string) (ocispec.Descriptor, error) {
	if ref == r.stateTag {
		r.resolves.Add(1)
	}
	if ref == r.markerTag && r.afterMarker != nil && r.markerFired.CompareAndSwap(false, true) {
		if err := r.afterMarker(ctx); err != nil {
			return ocispec.Descriptor{}, err
		}
	}
	return r.delegatingRepo.Resolve(ctx, ref)
}

func (r *preflightRepo) Fetch(ctx context.Context, desc ocispec.Descriptor) (io.ReadCloser, error) {
	rc, err := r.delegatingRepo.Fetch(ctx, desc)
	if err != nil {
		return nil, err
	}
	if desc.Digest == r.manifest {
		r.manifests.Add(1)
		if r.afterFetch != nil && r.fetchFired.CompareAndSwap(false, true) {
			if err := r.afterFetch(ctx); err != nil {
				_ = rc.Close()
				return nil, err
			}
		}
	}
	if desc.Digest == r.layer {
		r.layers.Add(1)
	}
	return rc, nil
}

func TestPreflightManifestGet(t *testing.T) {
	for _, layout := range []struct {
		name  string
		value WorkspaceLayout
	}{{"hashed", 0}, {"legacy", WorkspaceLayoutLegacy}} {
		t.Run(layout.name, func(t *testing.T) {
			ctx := context.Background()
			inner := newFakeORASRepo()
			c := newTestClient(&orasRepositoryClient{inner: inner})
			c.config.WorkspaceLayout = layout.value
			if err := c.Put(ctx, "dev", []byte("A")); err != nil {
				t.Fatal(err)
			}
			wc := newWorkspaceClient(c, "dev")
			a, err := inner.Resolve(ctx, wc.stateTag)
			if err != nil {
				t.Fatal(err)
			}
			var manifest ocispec.Manifest
			if err := json.Unmarshal(inner.blobs[a.Digest], &manifest); err != nil {
				t.Fatal(err)
			}
			if len(manifest.Layers) != 1 {
				t.Fatalf("layers = %d", len(manifest.Layers))
			}
			if err := c.Put(ctx, "dev", []byte("B")); err != nil {
				t.Fatal(err)
			}
			b, err := inner.Resolve(ctx, wc.stateTag)
			if err != nil {
				t.Fatal(err)
			}
			if err := inner.Tag(ctx, a, wc.stateTag); err != nil {
				t.Fatal(err)
			}
			repo := &preflightRepo{
				delegatingRepo: delegatingRepo{inner: inner}, stateTag: wc.stateTag,
				manifest: a.Digest, layer: manifest.Layers[0].Digest,
				afterFetch: func(ctx context.Context) error { return inner.Tag(ctx, b, wc.stateTag) },
			}
			c.repoClient.inner = repo
			got, err := c.Get(ctx, "dev")
			if err != nil {
				t.Fatal(err)
			}
			if !repo.fetchFired.Load() {
				t.Fatal("manifest replacement did not fire")
			}
			if string(got) != "A" {
				t.Errorf("Get = %q, want preflight state A", got)
			}
			if resolves, manifests, layers := repo.resolves.Load(), repo.manifests.Load(), repo.layers.Load(); resolves != 1 || manifests != 1 || layers != 1 {
				t.Errorf("Resolve(state)=%d Fetch(manifest A)=%d Fetch(layer A)=%d; want 1 each", resolves, manifests, layers)
			}
		})
	}
}

func TestPreflightManifestPutRereadsVersion(t *testing.T) {
	ctx := context.Background()
	inner := newFakeORASRepo()
	rival := newTestClient(&orasRepositoryClient{inner: inner})
	rival.config.MaxVersions = 10
	if err := rival.Put(ctx, "dev", []byte("v1")); err != nil {
		t.Fatal(err)
	}
	rival.WaitForRetention()
	wc := newWorkspaceClient(rival, "dev")
	repo := &preflightRepo{delegatingRepo: delegatingRepo{inner: inner}, markerTag: wc.markerTag}
	repo.afterMarker = func(ctx context.Context) error {
		for _, state := range []string{"v2", "v3"} {
			if err := rival.Put(ctx, "dev", []byte(state)); err != nil {
				return err
			}
			rival.WaitForRetention()
		}
		return nil
	}
	c := newTestClient(&orasRepositoryClient{inner: repo})
	c.config.MaxVersions = 10
	if err := c.Put(ctx, "dev", []byte("v4")); err != nil {
		t.Fatal(err)
	}
	c.WaitForRetention()
	if !repo.markerFired.Load() {
		t.Fatal("rival publication did not fire")
	}
	for version, want := range map[int]string{2: "v2", 3: "v3", 4: "v4"} {
		got, err := c.GetVersion(ctx, "dev", version)
		if err != nil || string(got) != want {
			t.Errorf("GetVersion(%d) = %q, %v; want %q", version, got, err, want)
		}
	}
	got, err := c.Get(ctx, "dev")
	if err != nil || string(got) != "v4" {
		t.Errorf("Get = %q, %v; want v4", got, err)
	}
}

func BenchmarkPreflightManifest(b *testing.B) {
	for _, operation := range []string{"Get", "Put", "PutVersioned"} {
		b.Run(operation, func(b *testing.B) {
			ctx := context.Background()
			repo := newFakeORASRepo()
			c := newTestClient(&orasRepositoryClient{inner: repo})
			if operation == "PutVersioned" {
				c.config.MaxVersions = 4
			}
			data := bytes.Repeat([]byte("state payload "), 256)
			if err := c.Put(ctx, "dev", data); err != nil {
				b.Fatal(err)
			}
			c.WaitForRetention()
			blobs, tags := maps.Clone(repo.blobs), maps.Clone(repo.tags)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if operation == "Get" {
					got, err := c.Get(ctx, "dev")
					if err != nil || !bytes.Equal(got, data) {
						b.Fatalf("Get: %v", err)
					}
				} else {
					if err := c.Put(ctx, "dev", data); err != nil {
						b.Fatal(err)
					}
					b.StopTimer()
					c.WaitForRetention()
					repo.mu.Lock()
					repo.blobs, repo.tags = maps.Clone(blobs), maps.Clone(tags)
					repo.mu.Unlock()
					b.StartTimer()
				}
			}
		})
	}
}
