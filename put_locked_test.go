package orasstate

import (
	"context"
	"io"
	"sync/atomic"
	"testing"
	"time"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

type lockedWriteRepo struct {
	delegatingRepo
	lockTag             string
	listings, lockReads atomic.Int32
	afterLayer          func(context.Context) error
}

func (r *lockedWriteRepo) Tags(ctx context.Context, last string, fn func([]string) error) error {
	r.listings.Add(1)
	return r.delegatingRepo.Tags(ctx, last, fn)
}

func (r *lockedWriteRepo) Resolve(ctx context.Context, ref string) (ocispec.Descriptor, error) {
	if ref == r.lockTag {
		r.lockReads.Add(1)
	}
	return r.delegatingRepo.Resolve(ctx, ref)
}

func (r *lockedWriteRepo) Push(ctx context.Context, d ocispec.Descriptor, body io.Reader) error {
	if err := r.delegatingRepo.Push(ctx, d, body); err != nil {
		return err
	}
	if d.MediaType == mediaTypeStateLayer && r.afterLayer != nil {
		return r.afterLayer(ctx)
	}
	return nil
}

func lockedFixture(t *testing.T, layout WorkspaceLayout) (*Client, *workspaceClient, *lockedWriteRepo) {
	t.Helper()
	r := &lockedWriteRepo{delegatingRepo: delegatingRepo{inner: newFakeORASRepo()}}
	c := newTestClient(&orasRepositoryClient{inner: r})
	t.Cleanup(func() { c.Close() })
	c.config.WorkspaceLayout = layout
	c.config.LockStabilityDelay = time.Millisecond
	wc := newWorkspaceClient(c, "dev")
	r.lockTag = wc.lockTag
	if _, err := c.Lock(t.Context(), "dev", LockInfo{ID: "mine"}); err != nil {
		t.Fatal(err)
	}
	r.listings.Store(0)
	r.lockReads.Store(0)
	return c, wc, r
}

func TestPutLockedChecks(t *testing.T) {
	ctx := t.Context()
	c, _, r := lockedFixture(t, 0)
	if err := c.PutLocked(ctx, "dev", "mine", []byte("next")); err != nil {
		t.Fatal(err)
	}
	if r.listings.Load() != 1 || r.lockReads.Load() != 2 {
		t.Fatalf("listings=%d, lock reads=%d; want 1 and 2", r.listings.Load(), r.lockReads.Load())
	}
	for _, op := range []func(context.Context, string, string) error{c.VerifyLock, c.Unlock} {
		r.lockReads.Store(0)
		if err := op(ctx, "dev", "mine"); err != nil {
			t.Fatal(err)
		}
		if r.lockReads.Load() != 1 {
			t.Fatalf("expected one fresh lock read, got %d", r.lockReads.Load())
		}
	}
	if got, err := c.Get(ctx, "dev"); err != nil || string(got) != "next" {
		t.Fatalf("Get=%q, %v", got, err)
	}
}

func TestPutLockedRejectsBeforeWrites(t *testing.T) {
	ctx := t.Context()
	c, _, r := lockedFixture(t, 0)
	for _, id := range []string{"", "rival"} {
		before := len(r.inner.blobs)
		if err := c.PutLocked(ctx, "dev", id, []byte("bad")); err == nil {
			t.Fatalf("accepted %q", id)
		}
		if len(r.inner.blobs) != before || len(r.inner.tags) != 1 {
			t.Fatal("unexpected write")
		}
	}
	if err := c.Unlock(ctx, "dev", "mine"); err != nil {
		t.Fatal(err)
	}
	if err := c.PutLocked(ctx, "dev", "mine", []byte("bad")); err == nil {
		t.Fatal("accepted missing lock")
	}
	if len(r.inner.tags) != 0 {
		t.Fatal("published despite missing lock")
	}
}

func TestPutLockedRechecksAfterStaging(t *testing.T) {
	for _, tc := range []struct {
		name, id string
		expiry   int64
		layout   WorkspaceLayout
	}{
		{"rival", "other", 0, 0}, {"expired", "mine", 1, 0}, {"legacy", "other", 0, WorkspaceLayoutLegacy},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			c, wc, r := lockedFixture(t, tc.layout)
			c.config.MaxVersions = 5
			if err := c.PutLocked(ctx, "dev", "mine", []byte("old")); err != nil {
				t.Fatal(err)
			}
			c.WaitForRetention()
			desc, err := wc.packLockManifest(ctx, `{"ID":"`+tc.id+`"}`, 2, tc.expiry, tc.id)
			if err != nil {
				t.Fatal(err)
			}
			fired := false
			r.afterLayer = func(ctx context.Context) error { fired = true; return r.inner.Tag(ctx, desc, wc.lockTag) }
			if err := c.PutLocked(ctx, "dev", "mine", []byte("new")); err == nil || !fired {
				t.Fatalf("staging hook=%v, error=%v", fired, err)
			}
			c.WaitForRetention()
			if got, err := c.Get(ctx, "dev"); err != nil || string(got) != "old" {
				t.Fatalf("Get=%q, %v", got, err)
			}
			if _, ok := r.inner.tags[wc.versionTagFor(2)]; ok {
				t.Fatal("published history after lock loss")
			}
		})
	}
}

// Neither read can complete until the other starts. The second lock
// verification after staging passes through without waiting.
type overlappingReadsRepo struct {
	*lockedWriteRepo
	markerTag                  string
	lockStarted, markerStarted chan struct{}
}

func (r *overlappingReadsRepo) Resolve(ctx context.Context, ref string) (ocispec.Descriptor, error) {
	var wait chan struct{}
	switch ref {
	case r.lockTag:
		if r.lockReads.Load() == 0 {
			close(r.lockStarted)
			wait = r.markerStarted
		}
	case r.markerTag:
		close(r.markerStarted)
		wait = r.lockStarted
	}
	if wait != nil {
		select {
		case <-wait:
		case <-ctx.Done():
			return ocispec.Descriptor{}, ctx.Err()
		}
	}
	return r.lockedWriteRepo.Resolve(ctx, ref)
}

func TestPutLockedOverlapsMarkerAndOwnership(t *testing.T) {
	c, wc, r := lockedFixture(t, WorkspaceLayoutHashed)
	if err := c.Put(t.Context(), "dev", []byte("old")); err != nil {
		t.Fatal(err)
	}
	r.lockReads.Store(0)
	c.repoClient.inner = &overlappingReadsRepo{r, wc.markerTag, make(chan struct{}), make(chan struct{})}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := c.PutLocked(ctx, "dev", "mine", []byte("new")); err != nil {
		t.Fatal(err)
	}
	if got := r.lockReads.Load(); got != 2 {
		t.Fatalf("lock reads = %d, want 2", got)
	}
}

func TestLockedWriteChecksBeforeMutation(t *testing.T) {
	for _, mode := range []string{"lost-lock", "missing-marker-and-lost-lock", "invalid-marker"} {
		t.Run(mode, func(t *testing.T) {
			c, wc, r := lockedFixture(t, WorkspaceLayoutHashed)
			ctx := t.Context()
			if err := c.Put(ctx, "dev", []byte("old")); err != nil {
				t.Fatal(err)
			}
			obs, err := wc.checkBeforeLockRead(ctx)
			if err != nil {
				t.Fatal(err)
			}
			id := "rival"
			switch mode {
			case "missing-marker-and-lost-lock":
				delete(r.inner.tags, wc.markerTag)
			case "invalid-marker":
				id = "mine"
				r.inner.tags[wc.markerTag] = r.inner.tags[wc.stateTag]
			}
			before := len(r.inner.blobs)
			marker := r.inner.tags[wc.markerTag]
			state := r.inner.tags[wc.stateTag]
			if err := wc.writeChecked(ctx, obs, id, []byte("new")); err == nil {
				t.Fatal("accepted invalid write")
			}
			if len(r.inner.blobs) != before || marker.Digest != r.inner.tags[wc.markerTag].Digest || state.Digest != r.inner.tags[wc.stateTag].Digest {
				t.Fatal("failed preflight mutated the repository")
			}
		})
	}
}
