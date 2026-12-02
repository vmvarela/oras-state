// Benchmarks for the workspace preflight check and lock acquisition. This
// file must stay copyable onto origin/master: it must not reference Config
// fields introduced after that base.
package orasstate

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

// latencyRepo adds a fixed per-read latency, mimicking a remote registry so
// per-read sequencing costs show up in benchmarks.
type latencyRepo struct {
	delegatingRepo
}

// shortcut: the sleep ignores ctx cancellation; benchmarks only, short sleeps.
func (r *latencyRepo) Resolve(ctx context.Context, reference string) (ocispec.Descriptor, error) {
	time.Sleep(2 * time.Millisecond)
	return r.delegatingRepo.Resolve(ctx, reference)
}

func (r *latencyRepo) Fetch(ctx context.Context, target ocispec.Descriptor) (io.ReadCloser, error) {
	time.Sleep(2 * time.Millisecond)
	return r.delegatingRepo.Fetch(ctx, target)
}

// Tags is inherited from delegatingRepo and does not sleep.

func BenchmarkWorkspaceCheck(b *testing.B) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	c := newTestClient(&orasRepositoryClient{inner: &latencyRepo{delegatingRepo: delegatingRepo{inner: fake}}})
	wc := newWorkspaceClient(c, "default")

	desc, err := wc.packLockManifest(ctx, `{"ID":"holder"}`, 1, 0, "holder")
	if err != nil {
		b.Fatalf("packLockManifest: %v", err)
	}
	for _, tag := range []string{wc.stateTag, wc.lockTag, wc.unlockedTag} {
		if err := fake.Tag(ctx, desc, tag); err != nil {
			b.Fatalf("Tag %s: %v", tag, err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := wc.checkWorkspace(ctx); err != nil {
			b.Fatalf("checkWorkspace: %v", err)
		}
	}
}

func BenchmarkLockUncontended(b *testing.B) {
	ctx := context.Background()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		fake := newFakeORASRepo()
		c := newTestClient(&orasRepositoryClient{inner: &latencyRepo{delegatingRepo: delegatingRepo{inner: fake}}})
		if err := c.Put(ctx, "default", []byte("seed")); err != nil {
			b.Fatalf("Put: %v", err)
		}
		b.StartTimer()
		id, err := c.Lock(ctx, "default", LockInfo{ID: "holder"})
		if err != nil {
			b.Fatalf("Lock: %v", err)
		}
		if id == "" {
			b.Fatal("Lock returned an empty lock ID")
		}
	}
}

func BenchmarkLockContended(b *testing.B) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	c := newTestClient(&orasRepositoryClient{inner: &latencyRepo{delegatingRepo: delegatingRepo{inner: fake}}})
	if err := c.Put(ctx, "default", []byte("seed")); err != nil {
		b.Fatalf("Put: %v", err)
	}
	wc := newWorkspaceClient(c, "default")
	desc, err := wc.packLockManifest(ctx, "", 1, 0, "rival")
	if err != nil {
		b.Fatalf("packLockManifest: %v", err)
	}
	if err := fake.Tag(ctx, desc, wc.lockTag); err != nil {
		b.Fatalf("Tag: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := c.Lock(ctx, "default", LockInfo{ID: "me"})
		if !errors.Is(err, errStateLocked) {
			b.Fatalf("Lock error = %v, want errors.Is(err, errStateLocked)", err)
		}
	}
}
