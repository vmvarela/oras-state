package orasstate

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

// barrierRepo blocks the three identity Resolve calls until release is closed,
// so a test can prove that state/lock/unlocked are read concurrently.
type barrierRepo struct {
	delegatingRepo
	started chan string
	release chan struct{}
}

func (r *barrierRepo) Resolve(ctx context.Context, reference string) (ocispec.Descriptor, error) {
	if strings.HasPrefix(reference, stateTagPrefix) ||
		strings.HasPrefix(reference, lockTagPrefix) ||
		strings.HasPrefix(reference, unlockedTagPrefix) {
		select {
		case r.started <- reference:
		case <-ctx.Done():
			return ocispec.Descriptor{}, ctx.Err()
		}
		select {
		case <-r.release:
		case <-ctx.Done():
			return ocispec.Descriptor{}, ctx.Err()
		}
	}
	return r.delegatingRepo.Resolve(ctx, reference)
}

// newBarrierWorkspace seeds state/lock/unlocked with one manifest and returns a
// workspaceClient whose identity reads block on the returned release func.
func newBarrierWorkspace(t *testing.T, ctx context.Context) (*barrierRepo, *workspaceClient, func()) {
	t.Helper()
	fake := newFakeORASRepo()
	seed := newWorkspaceClient(newTestClient(&orasRepositoryClient{inner: fake}), "ws")
	desc, err := seed.packLockManifest(ctx, "{}", 1, 0, "holder")
	if err != nil {
		t.Fatal(err)
	}
	for _, tag := range []string{seed.stateTag, seed.lockTag, seed.unlockedTag} {
		if err := fake.Tag(ctx, desc, tag); err != nil {
			t.Fatal(err)
		}
	}
	br := &barrierRepo{
		delegatingRepo: delegatingRepo{inner: fake},
		started:        make(chan string, 3),
		release:        make(chan struct{}),
	}
	var once sync.Once
	release := func() { once.Do(func() { close(br.release) }) }
	t.Cleanup(release)
	wc := newWorkspaceClient(newTestClient(&orasRepositoryClient{inner: br}), "ws")
	return br, wc, release
}

// waitStarted waits for exactly len(want) identity reads to reach the barrier.
func waitStarted(t *testing.T, br *barrierRepo, want []string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for i := 0; i < len(want); i++ {
		select {
		case ref := <-br.started:
			if !slices.Contains(want, ref) {
				t.Fatalf("unexpected identity ref %q", ref)
			}
		case <-time.After(time.Until(deadline)):
			t.Fatalf("only %d of %d identity reads started", i, len(want))
		}
	}
}

// The three identity reads must be in flight at once: a sequential preflight
// would block on the first Resolve and never reach the others.
func TestWorkspacePreflightIdentityReadsParallel(t *testing.T) {
	ctx := context.Background()
	br, wc, release := newBarrierWorkspace(t, ctx)
	want := []string{wc.stateTag, wc.lockTag, wc.unlockedTag}

	errCh := make(chan error, 1)
	go func() {
		_, err := wc.checkWorkspace(ctx)
		errCh <- err
	}()
	waitStarted(t, br, want)
	release()

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("checkWorkspace: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("checkWorkspace did not return after release")
	}
}

// Cancelling the caller context must surface through g.Wait as
// context.Canceled instead of hanging on a blocked identity read.
func TestWorkspacePreflightIdentityReadsCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	br, wc, _ := newBarrierWorkspace(t, ctx)
	want := []string{wc.stateTag, wc.lockTag, wc.unlockedTag}

	errCh := make(chan error, 1)
	go func() {
		_, err := wc.checkWorkspace(ctx)
		errCh <- err
	}()
	waitStarted(t, br, want)
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("checkWorkspace did not return after cancel")
	}
}
