package orasstate

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/oras-project/oras-go/v3/errdef"
)

type acquisitionRepo struct {
	delegatingRepo
	lockTag                                    string
	packCalls, tagCalls, postTagReads, deletes int
	packFailures                               int
	packErr                                    error
	cancel                                     context.CancelFunc
	land                                       bool
	observeFailures                            int
	foreign                                    ocispec.Descriptor
	replaceAt                                  int
	desc                                       ocispec.Descriptor
	verifyErr, cleanupErr                      error
}

func (r *acquisitionRepo) Push(ctx context.Context, desc ocispec.Descriptor, content io.Reader) error {
	if desc.MediaType != ocispec.MediaTypeEmptyJSON {
		return r.delegatingRepo.Push(ctx, desc, content)
	}
	r.packCalls++
	if r.packCalls <= r.packFailures {
		if r.cancel != nil {
			r.cancel()
		}
		return r.packErr
	}
	return r.delegatingRepo.Push(ctx, desc, content)
}

func (r *acquisitionRepo) PushReference(ctx context.Context, desc ocispec.Descriptor, body io.Reader, ref string) error {
	if err := r.delegatingRepo.Push(ctx, desc, body); err != nil {
		return err
	}
	if ref != r.lockTag {
		return r.delegatingRepo.Tag(ctx, desc, ref)
	}
	r.tagCalls++
	r.desc = desc
	if r.land && r.observeFailures >= 0 {
		if err := r.delegatingRepo.Tag(ctx, desc, ref); err != nil {
			return err
		}
	}
	if r.foreign.Digest != "" && r.replaceAt == 0 {
		if err := r.delegatingRepo.Tag(ctx, r.foreign, ref); err != nil {
			return err
		}
	}
	if r.observeFailures >= 0 {
		return transientHTTPStatus(http.StatusInternalServerError)
	}
	return r.delegatingRepo.Tag(ctx, desc, ref)
}

func (r *acquisitionRepo) Resolve(ctx context.Context, ref string) (ocispec.Descriptor, error) {
	if ref == r.lockTag && r.tagCalls > 0 {
		r.postTagReads++
		if r.postTagReads <= r.observeFailures {
			return ocispec.Descriptor{}, transientHTTPStatus(http.StatusInternalServerError)
		}
		if r.replaceAt == r.postTagReads {
			if err := r.delegatingRepo.Tag(ctx, r.foreign, ref); err != nil {
				return ocispec.Descriptor{}, err
			}
		}
	}
	return r.delegatingRepo.Resolve(ctx, ref)
}

func (r *acquisitionRepo) Delete(ctx context.Context, desc ocispec.Descriptor) error {
	r.deletes++
	if r.cleanupErr != nil {
		return r.cleanupErr
	}
	return r.delegatingRepo.Delete(ctx, desc)
}

func (r *acquisitionRepo) Fetch(ctx context.Context, desc ocispec.Descriptor) (io.ReadCloser, error) {
	if r.verifyErr != nil && r.tagCalls > 0 && r.postTagReads >= mutableTagObservationLimit+2 && desc.Digest == r.desc.Digest {
		return nil, r.verifyErr
	}
	reader, err := r.delegatingRepo.Fetch(ctx, desc)
	if err == nil && r.cancel != nil && r.tagCalls > 0 && r.postTagReads == mutableTagObservationLimit+2 {
		r.cancel()
	}
	return reader, err
}

func acquisitionWorkspace() (*workspaceClient, *acquisitionRepo, *fakeORASRepo) {
	fake := newFakeORASRepo()
	h := &acquisitionRepo{delegatingRepo: delegatingRepo{inner: fake}, observeFailures: -1}
	wc := newRemoteClient(&orasRepositoryClient{inner: h}, "default")
	h.lockTag = wc.lockTag
	return wc, h, fake
}

func TestLock_StrandedRecovered(t *testing.T) {
	for _, verifyErr := range []error{errors.New("verification failed"), context.Canceled} {
		t.Run(verifyErr.Error(), func(t *testing.T) {
			wc, h, _ := acquisitionWorkspace()
			cleanupErr := errors.New("delete failed")
			h.land, h.observeFailures = true, mutableTagObservationLimit
			h.cleanupErr = cleanupErr
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if errors.Is(verifyErr, context.Canceled) {
				h.cancel = cancel
			} else {
				h.verifyErr = verifyErr
			}
			_, err := wc.lock(ctx, &LockInfo{ID: "stranded"})
			var stranded *StrandedLockError
			if !errors.As(err, &stranded) {
				t.Fatalf("error = %v, want *StrandedLockError", err)
			}
			if stranded.LockTag != wc.lockTag || stranded.LockID != "stranded" ||
				!errors.Is(stranded.VerificationErr, verifyErr) || !errors.Is(stranded.CleanupErr, cleanupErr) ||
				!errors.Is(err, verifyErr) || !errors.Is(err, cleanupErr) {
				t.Errorf("stranded error = %+v", stranded)
			}
			want := fmt.Sprintf("%s; additionally, %s (the workspace may remain locked under tag %q until it is cleared via Unlock or TTL expiry)", stranded.VerificationErr, stranded.CleanupErr, wc.lockTag)
			if err.Error() != want {
				t.Errorf("error = %q, want %q", err, want)
			}
			var contention *LockError
			if errors.As(err, &contention) || errors.Is(err, errStateLocked) {
				t.Errorf("classified as contention: %v", err)
			}
			if h.tagCalls != 1 || h.deletes != 1 {
				t.Errorf("tag writes=%d deletes=%d", h.tagCalls, h.deletes)
			}
		})
	}
}

func TestLock_Pack(t *testing.T) {
	permanent := errors.New("pack failure")
	for _, tc := range []struct {
		name                     string
		failures, attempts       int
		err                      error
		cancel, expires, success bool
	}{
		{"transient", 1, 2, transientHTTPStatus(http.StatusInternalServerError), false, false, true},
		{"permanent", 1, 1, permanent, false, false, false},
		{"cancelled", 1, 1, transientHTTPStatus(http.StatusInternalServerError), true, false, false},
		{"exhausted", 3, 3, transientHTTPStatus(http.StatusInternalServerError), false, false, false},
		{"expired", 1, 2, transientHTTPStatus(http.StatusInternalServerError), false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wc, h, _ := acquisitionWorkspace()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			h.packFailures, h.packErr = tc.failures, tc.err
			if tc.cancel {
				h.cancel = cancel
			}
			if tc.expires {
				wc.client.config.LockTTL = time.Millisecond
			}
			id, err := wc.lock(ctx, &LockInfo{ID: "pack", Created: time.Now()})
			if tc.success && (err != nil || id != "pack") {
				t.Fatalf("lock = %q, %v", id, err)
			}
			if !tc.success && err == nil {
				t.Fatal("expected failure")
			}
			if tc.cancel && !errors.Is(err, context.Canceled) {
				t.Errorf("error = %v, want cancellation", err)
			}
			if h.packCalls != tc.attempts {
				t.Errorf("config push attempts = %d, want %d", h.packCalls, tc.attempts)
			}
			wantTags := 0
			if tc.success {
				wantTags = 1
			}
			if h.tagCalls != wantTags {
				t.Errorf("tag writes = %d, want %d", h.tagCalls, wantTags)
			}
		})
	}
}

func TestLock_Ambiguous(t *testing.T) {
	for _, tc := range []struct {
		name     string
		failures int
	}{
		{"absent", 0}, {"unresolved", 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wc, h, fake := acquisitionWorkspace()
			h.observeFailures = tc.failures
			_, err := wc.lock(context.Background(), &LockInfo{ID: "ambiguous"})
			var contention *LockError
			if !errors.Is(err, ErrMutableTagMoved) || errors.As(err, &contention) {
				t.Errorf("error = %v, want non-contention moved", err)
			}
			if h.tagCalls != 1 || h.deletes != 0 {
				t.Errorf("tag writes=%d deletes=%d", h.tagCalls, h.deletes)
			}
			if _, e := fake.Resolve(context.Background(), wc.lockTag); !errors.Is(e, errdef.ErrNotFound) {
				t.Errorf("tag resolve = %v, want absent", e)
			}
		})
	}
}

func TestLock_Recovered(t *testing.T) {
	for _, tc := range []struct {
		name      string
		foreignID string
		replaceAt int
		expires   bool
	}{
		{"own", "", 0, false},
		{"sameIDFollowup", "recovered", 0, false},
		{"sameIDVerification", "recovered", mutableTagObservationLimit + 2, false},
		{"sameIDStability", "recovered", mutableTagObservationLimit + 3, false},
		{"rivalVerification", "rival", mutableTagObservationLimit + 2, false},
		{"conflictingIdentities", "rival", 0, false},
		{"expired", "", 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			wc, h, fake := acquisitionWorkspace()
			if tc.foreignID != "" {
				holder := tc.foreignID
				if tc.name == "conflictingIdentities" {
					holder = "recovered"
				}
				d, err := wc.packLockManifest(ctx, fmt.Sprintf(`{"ID":%q}`, tc.foreignID), 2, 0, holder)
				if err != nil {
					t.Fatal(err)
				}
				h.foreign = d
				h.packCalls = 0
			}
			h.land, h.observeFailures, h.replaceAt = true, mutableTagObservationLimit, tc.replaceAt
			if tc.expires {
				wc.client.config.LockTTL = 750 * time.Millisecond
			}
			id, err := wc.lock(ctx, &LockInfo{ID: "recovered"})
			if tc.name == "own" {
				if err != nil || id != "recovered" {
					t.Fatalf("lock = %q, %v", id, err)
				}
			} else if err == nil {
				t.Fatal("expected failure")
			}
			if tc.expires && (!strings.Contains(err.Error(), "expired") || h.deletes != 1) {
				t.Errorf("expired error = %v, deletes = %d", err, h.deletes)
			}
			if tc.foreignID == "recovered" || tc.name == "conflictingIdentities" {
				var contention *LockError
				if errors.As(err, &contention) || errors.Is(err, errStateLocked) {
					t.Errorf("same-ID foreign digest classified as contention: %v", err)
				}
			}
			if tc.foreignID != "" && !errors.Is(err, ErrMutableTagMoved) {
				t.Errorf("foreign digest error = %v, want ErrMutableTagMoved", err)
			}
			if tc.name == "rivalVerification" {
				var contention *LockError
				if !errors.As(err, &contention) || !errors.Is(err, errStateLocked) || contention.Info == nil || contention.Info.ID != "rival" {
					t.Errorf("rival error = %v", err)
				}
			}
			if h.tagCalls != 1 {
				t.Errorf("tag writes = %d, want 1", h.tagCalls)
			}
			if !tc.expires {
				got, e := fake.Resolve(ctx, wc.lockTag)
				want := h.desc.Digest
				if tc.foreignID != "" {
					want = h.foreign.Digest
				}
				if e != nil || got.Digest != want || h.deletes != 0 {
					t.Errorf("tag = %s (%v), want %s; deletes=%d", got.Digest, e, want, h.deletes)
				}
			}
		})
	}
}
