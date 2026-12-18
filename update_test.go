package orasstate

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

func updateFixture(t *testing.T) (*Client, *workspaceClient, *lockedWriteRepo) {
	t.Helper()
	r := &lockedWriteRepo{delegatingRepo: delegatingRepo{inner: newFakeORASRepo()}}
	c := newTestClient(&orasRepositoryClient{inner: r})
	t.Cleanup(func() { c.Close() })
	c.config.LockStabilityDelay = time.Millisecond
	wc := newWorkspaceClient(c, "dev")
	r.lockTag = wc.lockTag
	return c, wc, r
}

func TestUpdateLifecycle(t *testing.T) {
	c, wc, r := updateFixture(t)
	ctx := t.Context()
	for _, tc := range []struct{ before, after string }{{"", "first"}, {"first", "second"}} {
		calls := 0
		r.listings.Store(0)
		err := c.Update(ctx, "dev", LockInfo{ID: tc.after}, func(ctx context.Context, data []byte) ([]byte, error) {
			calls++
			if string(data) != tc.before || tc.before == "" && data != nil {
				t.Fatalf("input = %q", data)
			}
			if err := wc.verifyLock(ctx, tc.after); err != nil {
				t.Fatal(err)
			}
			return []byte(tc.after), nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if calls != 1 || r.listings.Load() != 2 {
			t.Fatalf("callback calls=%d, listings=%d", calls, r.listings.Load())
		}
		if _, held := r.inner.tags[wc.lockTag]; held {
			t.Fatal("lock leaked")
		}
		if got, err := c.Get(ctx, "dev"); err != nil || string(got) != tc.after {
			t.Fatalf("Get=%q, %v", got, err)
		}
	}
}

func TestUpdateRefusesConcurrentStateChange(t *testing.T) {
	for _, layout := range []WorkspaceLayout{WorkspaceLayoutHashed, WorkspaceLayoutLegacy} {
		for _, initial := range []bool{false, true} {
			c, _, _ := updateFixture(t)
			c.config.WorkspaceLayout = layout
			ctx := t.Context()
			if initial {
				if err := c.Put(ctx, "dev", []byte("original")); err != nil {
					t.Fatal(err)
				}
			}
			calls := 0
			err := c.Update(ctx, "dev", LockInfo{ID: "mine"}, func(ctx context.Context, _ []byte) ([]byte, error) {
				calls++
				return []byte("stale"), c.Put(ctx, "dev", []byte("rival"))
			})
			if !errors.Is(err, ErrStateChanged) || calls != 1 {
				t.Fatalf("layout=%v initial=%v: calls=%d err=%v", layout, initial, calls, err)
			}
			if got, err := c.Get(ctx, "dev"); err != nil || string(got) != "rival" {
				t.Fatalf("Get=%q, %v", got, err)
			}
		}
	}
}

func TestUpdateRejectsReplacedLockEvenWithSameID(t *testing.T) {
	for _, when := range []string{"callback", "upload"} {
		t.Run(when, func(t *testing.T) {
			c, wc, r := updateFixture(t)
			ctx := t.Context()
			if err := c.Put(ctx, "dev", []byte("old")); err != nil {
				t.Fatal(err)
			}
			rival, err := wc.packLockManifest(ctx, `{"ID":"mine"}`, 42, 0, "mine")
			if err != nil {
				t.Fatal(err)
			}
			replace := func(ctx context.Context) error { return r.inner.Tag(ctx, rival, wc.lockTag) }
			if when == "upload" {
				r.afterLayer = replace
			}
			err = c.Update(ctx, "dev", LockInfo{ID: "mine"}, func(ctx context.Context, _ []byte) ([]byte, error) {
				if when == "callback" {
					return []byte("new"), replace(ctx)
				}
				return []byte("new"), nil
			})
			if err == nil || r.inner.tags[wc.lockTag].Digest != rival.Digest {
				t.Fatalf("replacement lock was not protected: %v", err)
			}
			if got, err := c.Get(ctx, "dev"); err != nil || string(got) != "old" {
				t.Fatalf("Get=%q, %v", got, err)
			}
		})
	}
}

func TestUpdateAbort(t *testing.T) {
	for _, mode := range []string{"nil", "error", "cancel", "mixed", "panic"} {
		t.Run(mode, func(t *testing.T) {
			c, wc, r := updateFixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			sentinel := errors.New("stop")
			defer func() {
				if v := recover(); v != nil && (mode != "panic" || v != sentinel) {
					panic(v)
				}
				for _, tag := range []string{wc.lockTag, wc.stateTag, wc.markerTag} {
					if _, ok := r.inner.tags[tag]; ok {
						t.Errorf("unexpected tag %q", tag)
					}
				}
			}()
			err := c.Update(ctx, "dev", LockInfo{ID: "mine"}, func(ctx context.Context, _ []byte) ([]byte, error) {
				switch mode {
				case "nil":
					return nil, nil
				case "error":
					return []byte("ignored"), sentinel
				case "cancel":
					cancel()
				case "panic":
					panic(sentinel)
				case "mixed":
					return []byte("new"), r.inner.Tag(ctx, r.inner.tags[wc.lockTag], "state-legacy")
				}
				return []byte("new"), nil
			})
			if err == nil || mode == "panic" || mode == "error" && !errors.Is(err, sentinel) || mode == "cancel" && !errors.Is(err, context.Canceled) {
				t.Fatalf("unexpected result: %v", err)
			}
		})
	}
}

type updateCleanupErrorRepo struct {
	delegatingRepo
	failure error
}

func (r *updateCleanupErrorRepo) Delete(context.Context, ocispec.Descriptor) error { return r.failure }

func TestUpdateJoinsCleanupError(t *testing.T) {
	failed, cleanup := errors.New("callback"), errors.New("cleanup")
	r := &updateCleanupErrorRepo{delegatingRepo{newFakeORASRepo()}, cleanup}
	c := newTestClient(&orasRepositoryClient{inner: r})
	defer c.Close()
	c.config.LockStabilityDelay = time.Millisecond
	err := c.Update(t.Context(), "dev", LockInfo{ID: "mine"}, func(context.Context, []byte) ([]byte, error) { return nil, failed })
	if !errors.Is(err, failed) || !errors.Is(err, cleanup) {
		t.Fatal(err)
	}
}

func TestUpdateExpiresDuringCallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, wc, r := updateFixture(t)
		c.config.LockTTL = time.Minute
		err := c.Update(t.Context(), "dev", LockInfo{ID: "mine"}, func(context.Context, []byte) ([]byte, error) {
			time.Sleep(2 * time.Minute)
			return []byte("late"), nil
		})
		if err == nil {
			t.Fatal("published after expiry")
		}
		for _, tag := range []string{wc.stateTag, wc.markerTag, wc.lockTag} {
			if _, ok := r.inner.tags[tag]; ok {
				t.Errorf("unexpected tag %q", tag)
			}
		}
	})
}

func TestUpdateRejectsIncompleteState(t *testing.T) {
	c, wc, r := updateFixture(t)
	ctx := t.Context()
	if err := c.Put(ctx, "dev", []byte("existing")); err != nil {
		t.Fatal(err)
	}
	// The state tag still resolves but its manifest has disappeared.
	delete(r.inner.blobs, r.inner.tags[wc.stateTag].Digest)
	err := c.Update(ctx, "dev", LockInfo{ID: "mine"}, func(context.Context, []byte) ([]byte, error) {
		t.Fatal("callback received incomplete state")
		return nil, nil
	})
	if err == nil {
		t.Fatal("expected failure")
	}
	if _, ok := r.inner.tags[wc.lockTag]; ok {
		t.Fatal("lock leaked")
	}
}

type configProbeRepo struct {
	delegatingRepo
	probes int
}

func (r *configProbeRepo) Exists(ctx context.Context, d ocispec.Descriptor) (bool, error) {
	if isEmptyJSONDescriptor(d) {
		r.probes++
	}
	return r.delegatingRepo.Exists(ctx, d)
}

func TestUpdateLockEmptyBlobReuse(t *testing.T) {
	for _, tc := range []struct {
		registry string
		known    bool
		want     int
	}{
		{"ghcr.io", true, 0},
		{"ghcr.io", false, 1},
		{"ghcr.io.example.org", true, 1},
	} {
		r := &configProbeRepo{delegatingRepo: delegatingRepo{inner: newFakeORASRepo()}}
		c := newTestClient(&orasRepositoryClient{repository: tc.registry + "/org/test", inner: r})
		t.Cleanup(func() { c.Close() })
		wc := newWorkspaceClient(c, "dev")
		wc.update = &updateGuard{}
		if tc.known {
			if err := c.Put(t.Context(), "dev", []byte("existing")); err != nil {
				t.Fatal(err)
			}
			obs, err := wc.checkBeforeLockRead(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			wc.update.hint = obs
			obs.stateManifest.Config.Annotations = map[string]string{"untrusted": "ignore"}
		}
		r.probes = 0
		m, err := wc.prepareLock(t.Context(), `{"ID":"mine"}`, 1, 0, "mine")
		if err != nil {
			t.Fatal(err)
		}
		if r.probes != tc.want {
			t.Fatalf("%s known=%v probes=%d want %d", tc.registry, tc.known, r.probes, tc.want)
		}
		manifest, err := decodeManifest(m.body, m.desc, wc.lockTag)
		if err != nil {
			t.Fatal(err)
		}
		if !isEmptyJSONDescriptor(manifest.Config) || len(manifest.Config.Annotations) != 0 || len(manifest.Layers) != 1 || !isEmptyJSONDescriptor(manifest.Layers[0]) {
			t.Fatal("unexpected empty config or layer")
		}
	}
}

type updateMarkerRepo struct {
	*fakeORASRepo
	marker       string
	reads        atomic.Int32
	afterPublish func(context.Context, string) error
}

func (r *updateMarkerRepo) PushReference(ctx context.Context, d ocispec.Descriptor, body io.Reader, tag string) error {
	if err := r.fakeORASRepo.PushReference(ctx, d, body, tag); err != nil {
		return err
	}
	if r.afterPublish != nil {
		return r.afterPublish(ctx, tag)
	}
	return nil
}

func (r *updateMarkerRepo) FetchReference(ctx context.Context, tag string) (ocispec.Descriptor, io.ReadCloser, error) {
	if tag == r.marker {
		r.reads.Add(1)
	}
	d, err := r.Resolve(ctx, tag)
	if err != nil {
		return d, nil, err
	}
	body, err := r.Fetch(ctx, d)
	return d, body, err
}

func TestUpdateReusesVerifiedUnlockMarker(t *testing.T) {
	ctx := t.Context()
	r := &updateMarkerRepo{fakeORASRepo: newFakeORASRepo()}
	c := newTestClient(&orasRepositoryClient{repository: "ghcr.io/test/repo", inner: r})
	defer c.Close()
	c.config.LockStabilityDelay = time.Millisecond
	wc := newWorkspaceClient(c, "dev")
	r.marker = wc.unlockedTag
	write := func(context.Context, []byte) ([]byte, error) { return []byte("state"), nil }
	if err := c.Update(ctx, "dev", LockInfo{ID: "first"}, write); err != nil {
		t.Fatal(err)
	}
	initial := r.tags[r.marker]
	r.reads.Store(0)
	if err := c.Update(ctx, "dev", LockInfo{ID: "second"}, write); err != nil {
		t.Fatal(err)
	}
	if r.reads.Load() != 2 || r.tags[wc.lockTag].Digest != initial.Digest {
		t.Fatalf("want two preflight reads and exact marker reuse, got %d reads and lock %s", r.reads.Load(), r.tags[wc.lockTag].Digest)
	}
	// A callback can change the marker. Never use the acquisition copy
	// when the second observation sees a different, invalid artifact.
	r.reads.Store(0)
	err := c.Update(ctx, "dev", LockInfo{ID: "third"}, func(ctx context.Context, _ []byte) ([]byte, error) {
		return []byte("updated"), r.Tag(ctx, r.tags[wc.stateTag], r.marker)
	})
	if err != nil {
		t.Fatal(err)
	}
	if r.reads.Load() < 3 || !wc.holdsUnlockMarker(ctx, r.tags[r.marker]) || r.tags[wc.lockTag].Digest != r.tags[r.marker].Digest {
		t.Fatal("invalid marker was not repaired before cleanup")
	}

	// Change the holder after publication, when cleanup has a reusable
	// marker. An identical ID must not permit releasing another generation.
	rival, err := wc.packLockManifest(ctx, `{"ID":"fourth"}`, 42, 0, "fourth")
	if err != nil {
		t.Fatal(err)
	}
	r.afterPublish = func(ctx context.Context, tag string) error {
		if tag == wc.stateTag {
			return r.Tag(ctx, rival, wc.lockTag)
		}
		return nil
	}
	r.reads.Store(0)
	err = c.Update(ctx, "dev", LockInfo{ID: "fourth"}, write)
	if err == nil || r.tags[wc.lockTag].Digest != rival.Digest || r.reads.Load() != 2 {
		t.Fatalf("replacement lock lost or not detected: %v", err)
	}
}
