package orasstate

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/oras-project/oras-go/v3/errdef"
)

// unlockVerificationRepo scripts only reads after the successful lock-tag write.
type unlockVerificationRepo struct {
	deleteUnsupportedRepo
	lockTag                                          string
	previous                                         ocispec.Descriptor
	marker                                           ocispec.Descriptor
	rival                                            ocispec.Descriptor
	script                                           []string
	reads, tags                                      int
	written                                          bool
	firstRead                                        chan struct{}
	preflight404, deleteAttempted, preflightInjected bool
}

func (r *unlockVerificationRepo) Delete(ctx context.Context, desc ocispec.Descriptor) error {
	r.deleteAttempted = true
	return r.deleteUnsupportedRepo.Delete(ctx, desc)
}

func (r *unlockVerificationRepo) PushReference(ctx context.Context, desc ocispec.Descriptor, body io.Reader, ref string) error {
	if ref == r.lockTag {
		r.tags++
	}
	err := r.deleteUnsupportedRepo.PushReference(ctx, desc, body, ref)
	if err == nil && ref == r.lockTag {
		r.marker, r.written = desc, true
	}
	return err
}

func (r *unlockVerificationRepo) Resolve(ctx context.Context, ref string) (ocispec.Descriptor, error) {
	if ref == r.lockTag && !r.written && r.preflight404 && r.deleteAttempted && !r.preflightInjected {
		r.preflightInjected = true
		return ocispec.Descriptor{}, errdef.ErrNotFound
	}
	if ref != r.lockTag || !r.written {
		return r.deleteUnsupportedRepo.Resolve(ctx, ref)
	}
	r.reads++
	if r.firstRead != nil && r.reads == 1 {
		close(r.firstRead)
	}
	if r.reads > len(r.script) {
		return r.marker, nil
	}
	switch r.script[r.reads-1] {
	case "previous":
		return r.previous, nil
	case "rival":
		return r.rival, nil
	case "transient":
		return ocispec.Descriptor{}, io.ErrUnexpectedEOF
	case "404":
		return ocispec.Descriptor{}, errdef.ErrNotFound
	case "empty":
		return ocispec.Descriptor{}, nil
	default:
		return r.marker, nil
	}
}

func newUnlockVerificationFixture(t *testing.T, script ...string) (*Client, *unlockVerificationRepo) {
	t.Helper()
	ctx := context.Background()
	fake := newFakeORASRepo()
	setup := newRemoteClient(&orasRepositoryClient{inner: fake}, "default")
	previous, err := setup.packLockManifest(ctx, `{"ID":"holder"}`, 4, time.Now().Add(-time.Hour).UnixNano(), "holder")
	if err != nil {
		t.Fatal(err)
	}
	if err := fake.Tag(ctx, previous, setup.lockTag); err != nil {
		t.Fatal(err)
	}
	rival, _ := newRivalLockManifest(ctx, t, fake, "rival", 5)
	repo := &unlockVerificationRepo{
		deleteUnsupportedRepo: deleteUnsupportedRepo{delegatingRepo{inner: fake}},
		lockTag:               setup.lockTag, previous: previous, rival: rival, script: script,
	}
	client := newTestClient(&orasRepositoryClient{inner: repo, repository: "example.com/test/repo"})
	return client, repo
}

func TestUnlockVerificationScript(t *testing.T) {
	tests := []struct {
		name       string
		script     []string
		reads      int
		elapsed    time.Duration
		success    bool
		diagnostic string
	}{
		{"marker", []string{"marker"}, 1, 0, true, ""},
		{"previous-marker", []string{"previous", "marker"}, 2, time.Second, true, ""},
		{"exhausted", []string{"previous", "previous", "previous"}, 3, 3 * time.Second, false, "previous"},
		{"rival", []string{"rival"}, 1, 0, false, "rival"},
		{"previous-rival-marker", []string{"previous", "rival", "marker"}, 2, time.Second, false, "rival"},
		{"transient-previous-marker", []string{"transient", "previous", "marker"}, 3, 3 * time.Second, true, ""},
		{"previous-transient-previous", []string{"previous", "transient", "previous"}, 3, 3 * time.Second, false, ""},
		{"not-found", []string{"404", "marker"}, 1, 0, false, ""},
		{"empty-descriptor", []string{"empty", "marker"}, 1, 0, false, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client, repo := newUnlockVerificationFixture(t, tt.script...)
				start := time.Now()
				err := client.Unlock(context.Background(), "default", "holder")
				if (err == nil) != tt.success {
					t.Errorf("Unlock error = %v, success wanted %v", err, tt.success)
				}
				if repo.reads != tt.reads || repo.tags != 1 {
					t.Errorf("post-Tag reads = %d, lock Tags = %d; want %d, 1", repo.reads, repo.tags, tt.reads)
				}
				if elapsed := time.Since(start); elapsed != tt.elapsed {
					t.Errorf("elapsed = %v, want %v", elapsed, tt.elapsed)
				}
				if tt.diagnostic != "" && err != nil {
					observed := repo.previous.Digest.String()
					if tt.diagnostic == "rival" {
						observed = repo.rival.Digest.String()
					}
					for _, field := range []string{repo.lockTag, repo.previous.Digest.String(), repo.marker.Digest.String(), observed} {
						if !strings.Contains(err.Error(), field) {
							t.Errorf("error %q lacks %q", err, field)
						}
					}
					if tt.diagnostic == "previous" && !strings.Contains(err.Error(), `last observed "`+observed+`"`) {
						t.Errorf("error %q lacks last observed digest %q", err, observed)
					}
				}
				if tt.name == "not-found" {
					if !errors.Is(err, errdef.ErrNotFound) {
						t.Errorf("Unlock error = %v, want errdef.ErrNotFound", err)
					}
					if err != nil && !strings.Contains(err.Error(), `last observed "<none>"`) {
						t.Errorf("error %q does not report absent observation", err)
					}
				}
			})
		})
	}
}

func TestUnlockVerificationPreflightNotFound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, repo := newUnlockVerificationFixture(t, "previous", "marker")
		repo.preflight404 = true
		err := client.Unlock(context.Background(), "default", "holder")
		if err == nil {
			t.Error("Unlock succeeded after preflight 404 and previous digest")
		}
		if !repo.preflightInjected || repo.reads != 1 || repo.tags != 1 {
			t.Errorf("preflight 404 injected = %v, post-Tag reads = %d, lock Tags = %d; want true, 1, 1",
				repo.preflightInjected, repo.reads, repo.tags)
		}
	})
}

func TestUnlockVerificationContext(t *testing.T) {
	for _, deadline := range []bool{false, true} {
		name := "cancel"
		if deadline {
			name = "deadline"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client, repo := newUnlockVerificationFixture(t, "previous", "marker")
				repo.firstRead = make(chan struct{})
				ctx, cancel := context.WithCancel(context.Background())
				want := context.Canceled
				if deadline {
					cancel()
					ctx, cancel = context.WithTimeout(context.Background(), 500*time.Millisecond)
					want = context.DeadlineExceeded
				}
				defer cancel()
				result := make(chan error, 1)
				go func() { result <- client.Unlock(ctx, "default", "holder") }()
				<-repo.firstRead
				if !deadline {
					synctest.Wait()
					cancel()
				}
				err := <-result
				if !errors.Is(err, want) {
					t.Errorf("Unlock error = %v, want %v", err, want)
				}
				if repo.reads != 1 || repo.tags != 1 {
					t.Errorf("post-Tag reads = %d, lock Tags = %d; want 1, 1", repo.reads, repo.tags)
				}
			})
		})
	}
}

func TestUnlockVerificationTakeoverFailsClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, repo := newUnlockVerificationFixture(t, "previous", "marker")
		client.config.LockTTL = time.Minute
		start := time.Now()
		_, err := client.Lock(context.Background(), "default", LockInfo{ID: "new-holder"})
		if err == nil {
			t.Error("takeover succeeded after stale read of previous lock")
		}
		if repo.reads != 1 || repo.tags != 1 {
			t.Errorf("post-Tag reads = %d, lock Tags = %d; want 1, 1 (no new lock)", repo.reads, repo.tags)
		}
		if elapsed := time.Since(start); elapsed != 0 {
			t.Errorf("takeover waited %v, want immediate failure", elapsed)
		}
	})
}
