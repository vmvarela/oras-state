package orasstate

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/oras-project/oras-go/v3/registry/remote/errcode"
)

type speculativeRepo struct {
	delegatingRepo
	reads atomic.Int32
	first func(context.Context) error
}

func (r *speculativeRepo) Fetch(ctx context.Context, d ocispec.Descriptor) (io.ReadCloser, error) {
	if d.MediaType == mediaTypeStateLayer && r.reads.Add(1) == 1 && r.first != nil {
		if err := r.first(ctx); err != nil {
			return nil, err
		}
	}
	return r.inner.Fetch(ctx, d)
}

func TestUpdatePrefetch(t *testing.T) {
	for _, mode := range []string{"same", "changed", "failed", "canceled", "lost", "deadline"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			inner := newFakeORASRepo()
			r := &speculativeRepo{delegatingRepo: delegatingRepo{inner: inner}}
			c := newTestClient(&orasRepositoryClient{inner: r})
			defer c.Close()
			if mode == "deadline" {
				c.config.LockStabilityDelay = time.Millisecond
			}
			wc := newWorkspaceClient(c, "dev")
			if err := c.Put(ctx, "dev", []byte("original")); err != nil {
				t.Fatal(err)
			}
			r.first = func(readCtx context.Context) error {
				if _, ok := inner.tags[wc.lockTag]; !ok {
					t.Fatal("preload before publication")
				}
				switch mode {
				case "changed":
					return c.Put(ctx, "dev", []byte("replacement"))
				case "failed":
					return errors.New("speculative read failed")
				case "canceled":
					cancel()
					return readCtx.Err()
				case "lost":
					d, err := wc.packLockManifest(ctx, `{"ID":"rival"}`, 42, 0, "rival")
					if err != nil {
						return err
					}
					return inner.Tag(ctx, d, wc.lockTag)
				case "deadline":
					<-readCtx.Done()
					return readCtx.Err()
				}
				return nil
			}
			calls := 0
			start := time.Now()
			err := c.Update(ctx, "dev", LockInfo{ID: "owner"}, func(_ context.Context, b []byte) ([]byte, error) {
				calls++
				want := "original"
				if mode == "changed" {
					want = "replacement"
				}
				if string(b) != want {
					t.Fatalf("callback got %q, want %q", b, want)
				}
				return []byte("next"), nil
			})
			if mode == "lost" || mode == "canceled" {
				if err == nil || calls != 0 {
					t.Fatalf("callback calls=%d err=%v", calls, err)
				}
				if mode == "lost" {
					if err := wc.verifyLock(ctx, "rival"); err != nil {
						t.Fatal(err)
					}
				} else if !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
				return
			}
			want := int32(1)
			if mode != "same" {
				want = 2
			}
			if err != nil || calls != 1 || r.reads.Load() != want {
				t.Fatalf("calls=%d reads=%d want=%d err=%v", calls, r.reads.Load(), want, err)
			}
			if mode == "deadline" {
				if elapsed := time.Since(start); elapsed > 5*time.Second {
					t.Errorf("Update took %v, prefetch deadline did not bound the speculative read", elapsed)
				}
			}
		})
	}
}

type lockDeleteProbe struct {
	delegatingRepo
	method string
	status int
	calls  int
}

func (r *lockDeleteProbe) Delete(ctx context.Context, d ocispec.Descriptor) error {
	r.calls++
	return &errcode.ErrorResponse{Method: r.method, StatusCode: r.status}
}

func TestGHCRLockDeleteCapability(t *testing.T) {
	for _, tc := range []struct {
		name, host, method string
		status, calls      int
	}{
		{"ghcr", "ghcr.io", "DELETE", 405, 1},
		{"other", "example.org", "DELETE", 405, 2},
		{"lookalike", "ghcr.io.example.org", "DELETE", 405, 2},
		{"get", "ghcr.io", "GET", 405, 2},
		{"denied", "ghcr.io", "DELETE", 403, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &lockDeleteProbe{delegatingRepo: delegatingRepo{inner: newFakeORASRepo()}, method: tc.method, status: tc.status}
			repo := &orasRepositoryClient{inner: r, repository: tc.host + "/test/state"}
			c := newTestClient(repo)
			defer c.Close()
			c.config.LockStabilityDelay = time.Millisecond
			for _, ws := range []string{"a", "b"} {
				id, err := c.Lock(t.Context(), ws, LockInfo{ID: ws})
				if err != nil {
					t.Fatal(err)
				}
				err = c.Unlock(t.Context(), ws, id)
				if (err != nil) != (tc.status == http.StatusForbidden) {
					t.Fatalf("unexpected unlock result: %v", err)
				}
				if err == nil && c.VerifyLock(t.Context(), ws, id) == nil {
					t.Fatal("lock still owned")
				}
			}
			if r.calls != tc.calls {
				t.Fatalf("DELETE attempts=%d, want %d", r.calls, tc.calls)
			}
			if newTestClient(repo).ghcrLockDeleteUnsupported.Load() {
				t.Fatal("capability leaked between clients")
			}
		})
	}
}
