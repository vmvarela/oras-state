package orasstate

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	digest "github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

// ─── Deterministic parallelism gates ─────────────────────────────────────────

// tagGate blocks Resolve calls whose reference matches one of the prefixes and
// releases each one individually. Unlike the preflight barrierRepo it covers
// every tag namespace (state, marker, history), so List and ListVersions can be
// observed while their manifest reads are in flight.
type tagGate struct {
	ch   chan struct{}
	once sync.Once
}

type gatedRepo struct {
	orasRepository
	prefixes []string
	started  chan string
	mu       sync.Mutex
	gates    map[string]*tagGate
}

func newGatedRepo(inner orasRepository, prefixes ...string) *gatedRepo {
	return &gatedRepo{
		orasRepository: inner,
		prefixes:       prefixes,
		started:        make(chan string, 64),
		gates:          make(map[string]*tagGate),
	}
}

func matchesAnyPrefix(reference string, prefixes []string) bool {
	for _, prefix := range prefixes {
		if strings.HasPrefix(reference, prefix) {
			return true
		}
	}
	return false
}

func (r *gatedRepo) Resolve(ctx context.Context, reference string) (ocispec.Descriptor, error) {
	if !matchesAnyPrefix(reference, r.prefixes) {
		return r.orasRepository.Resolve(ctx, reference)
	}

	r.mu.Lock()
	gate, ok := r.gates[reference]
	if !ok {
		gate = &tagGate{ch: make(chan struct{})}
		r.gates[reference] = gate
	}
	r.mu.Unlock()

	select {
	case r.started <- reference:
	case <-ctx.Done():
		return ocispec.Descriptor{}, ctx.Err()
	}
	select {
	case <-gate.ch:
	case <-ctx.Done():
		return ocispec.Descriptor{}, ctx.Err()
	}
	return r.orasRepository.Resolve(ctx, reference)
}

func (r *gatedRepo) release(reference string) {
	r.mu.Lock()
	gate := r.gates[reference]
	r.mu.Unlock()
	if gate != nil {
		gate.once.Do(func() { close(gate.ch) })
	}
}

// waitGated blocks until n gated reads have reached the gate, proving they are
// in flight at once, and returns the arrival order.
func waitGated(t *testing.T, repo *gatedRepo, n int) []string {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	started := make([]string, 0, n)
	for len(started) < n {
		select {
		case reference := <-repo.started:
			started = append(started, reference)
		case <-time.After(time.Until(deadline)):
			t.Fatalf("only %d of %d gated reads started", len(started), n)
		}
	}
	return started
}

// releaseReverse finishes the gated reads in the opposite order of arrival, so
// results completed out of order must still be returned deterministically.
func releaseReverse(repo *gatedRepo, started []string) {
	for i := len(started) - 1; i >= 0; i-- {
		repo.release(started[i])
	}
}

// boundedRepo counts Resolve calls matching prefixes and holds each one for a
// short delay so a bounded worker pool must overlap them.
type boundedRepo struct {
	orasRepository
	prefixes []string
	delay    time.Duration
	mu       sync.Mutex
	current  int
	max      int
}

func (r *boundedRepo) Resolve(ctx context.Context, reference string) (ocispec.Descriptor, error) {
	if !matchesAnyPrefix(reference, r.prefixes) {
		return r.orasRepository.Resolve(ctx, reference)
	}

	r.mu.Lock()
	r.current++
	if r.current > r.max {
		r.max = r.current
	}
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.current--
		r.mu.Unlock()
	}()

	time.Sleep(r.delay)
	return r.orasRepository.Resolve(ctx, reference)
}

func (r *boundedRepo) maxConcurrent() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.max
}

// ─── Seeding ─────────────────────────────────────────────────────────────────

func seedWorkspaces(t *testing.T, ctx context.Context, fake *fakeORASRepo, n int) {
	t.Helper()
	c := newTestClient(&orasRepositoryClient{inner: fake})
	for i := 0; i < n; i++ {
		name := fmt.Sprintf("ws-%02d", i)
		if err := c.Put(ctx, name, []byte(name)); err != nil {
			t.Fatalf("seed workspace %s: %v", name, err)
		}
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
}

func seedVersions(t *testing.T, ctx context.Context, fake *fakeORASRepo, workspace string, n int) {
	t.Helper()
	c := newTestClient(&orasRepositoryClient{inner: fake})
	c.config.MaxVersions = n + 5
	for i := 0; i < n; i++ {
		if err := c.Put(ctx, workspace, []byte(fmt.Sprintf("state-%d", i+1))); err != nil {
			t.Fatalf("seed version %d: %v", i+1, err)
		}
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
}

func corruptTag(t *testing.T, ctx context.Context, fake *fakeORASRepo, reference string) {
	t.Helper()
	data := []byte("not a manifest")
	desc := ocispec.Descriptor{Digest: digest.FromBytes(data), Size: int64(len(data))}
	if err := fake.Push(ctx, desc, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	if err := fake.Tag(ctx, desc, reference); err != nil {
		t.Fatal(err)
	}
}

// ─── List workspaces ─────────────────────────────────────────────────────────

func TestListWorkspacesFromTagsParallelAndOrdered(t *testing.T) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	seedWorkspaces(t, ctx, fake, 4)
	gate := newGatedRepo(fake, stateTagPrefix, markerTagPrefix)

	type result struct {
		names []string
		err   error
	}
	done := make(chan result, 1)
	go func() {
		names, err := listWorkspacesFromTags(ctx, &orasRepositoryClient{inner: gate})
		done <- result{names: names, err: err}
	}()

	started := waitGated(t, gate, 8) // 4 state + 4 marker tags
	releaseReverse(gate, started)

	got := <-done
	if got.err != nil {
		t.Fatalf("listWorkspacesFromTags: %v", got.err)
	}
	want := []string{"ws-00", "ws-01", "ws-02", "ws-03"}
	if !slices.Equal(got.names, want) {
		t.Fatalf("workspaces = %v, want %v", got.names, want)
	}
}

func TestListWorkspacesFromTagsBoundedAtTen(t *testing.T) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	seedWorkspaces(t, ctx, fake, 6) // 12 identity tags
	repo := &boundedRepo{
		orasRepository: fake,
		prefixes:       []string{stateTagPrefix, markerTagPrefix},
		delay:          2 * time.Millisecond,
	}

	names, err := listWorkspacesFromTags(ctx, &orasRepositoryClient{inner: repo})
	if err != nil {
		t.Fatalf("listWorkspacesFromTags: %v", err)
	}
	if len(names) != 6 {
		t.Fatalf("workspaces = %v, want 6", names)
	}
	if max := repo.maxConcurrent(); max != 10 {
		t.Fatalf("max concurrent identity reads = %d, want 10", max)
	}
}

func TestListWorkspacesFromTagsFailsClosedUnderParallelism(t *testing.T) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	seedWorkspaces(t, ctx, fake, 3)
	corruptTag(t, ctx, fake, newWorkspaceClient(newTestClient(&orasRepositoryClient{inner: fake}), "ws-01").stateTag)

	if _, err := listWorkspacesFromTags(ctx, &orasRepositoryClient{inner: fake}); err == nil {
		t.Fatal("expected List to fail closed on a corrupt manifest")
	}
}

// ─── List versions ───────────────────────────────────────────────────────────

func TestListVersionsParallelAndOrdered(t *testing.T) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	seedVersions(t, ctx, fake, "default", 8)
	gate := newGatedRepo(fake, stateVersionTagPrefix)
	c := newTestClient(&orasRepositoryClient{inner: gate})

	type result struct {
		versions []StateVersion
		err      error
	}
	done := make(chan result, 1)
	go func() {
		versions, err := c.ListVersions(ctx, "default")
		done <- result{versions: versions, err: err}
	}()

	started := waitGated(t, gate, 8)
	releaseReverse(gate, started)

	got := <-done
	if got.err != nil {
		t.Fatalf("ListVersions: %v", got.err)
	}
	if len(got.versions) != 8 {
		t.Fatalf("ListVersions returned %d versions, want 8", len(got.versions))
	}
	for i, version := range got.versions {
		if version.Version != i+1 {
			t.Fatalf("version[%d] = %d, want %d", i, version.Version, i+1)
		}
		if version.Digest == "" || version.UpdatedAt.IsZero() {
			t.Fatalf("incomplete metadata for version %d: %#v", version.Version, version)
		}
	}
}

func TestListVersionsBoundedAtTen(t *testing.T) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	seedVersions(t, ctx, fake, "default", 12)
	repo := &boundedRepo{
		orasRepository: fake,
		prefixes:       []string{stateVersionTagPrefix},
		delay:          2 * time.Millisecond,
	}

	versions, err := newTestClient(&orasRepositoryClient{inner: repo}).ListVersions(ctx, "default")
	if err != nil {
		t.Fatalf("ListVersions: %v", err)
	}
	if len(versions) != 12 {
		t.Fatalf("ListVersions returned %d versions, want 12", len(versions))
	}
	if max := repo.maxConcurrent(); max != 10 {
		t.Fatalf("max concurrent version reads = %d, want 10", max)
	}
}

func TestListVersionsFailsClosedUnderParallelism(t *testing.T) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	seedVersions(t, ctx, fake, "default", 4)
	wc := newWorkspaceClient(newTestClient(&orasRepositoryClient{inner: fake}), "default")
	corruptTag(t, ctx, fake, wc.versionTagFor(2))

	if _, err := newTestClient(&orasRepositoryClient{inner: fake}).ListVersions(ctx, "default"); err == nil {
		t.Fatal("expected ListVersions to fail closed on a corrupt manifest")
	}
}

func TestListVersionsSkipsDeletedVersion(t *testing.T) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	seedVersions(t, ctx, fake, "default", 4)
	wc := newWorkspaceClient(newTestClient(&orasRepositoryClient{inner: fake}), "default")
	desc, err := fake.Resolve(ctx, wc.versionTagFor(2))
	if err != nil {
		t.Fatal(err)
	}
	if err := fake.Delete(ctx, desc); err != nil {
		t.Fatal(err)
	}

	versions, err := newTestClient(&orasRepositoryClient{inner: fake}).ListVersions(ctx, "default")
	if err != nil {
		t.Fatalf("ListVersions: %v", err)
	}
	want := []int{1, 3, 4}
	got := make([]int, len(versions))
	for i, version := range versions {
		got[i] = version.Version
	}
	if !slices.Equal(got, want) {
		t.Fatalf("versions = %v, want %v", got, want)
	}
}

// ─── Verified versions ───────────────────────────────────────────────────────

func TestVerifiedVersionsParallelAndOrdered(t *testing.T) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	seedVersions(t, ctx, fake, "default", 8)
	gate := newGatedRepo(fake, stateVersionTagPrefix)
	wc := newWorkspaceClient(newTestClient(&orasRepositoryClient{inner: gate}), "default")

	type result struct {
		versions []int
		err      error
	}
	done := make(chan result, 1)
	go func() {
		versions, err := wc.verifiedVersions(ctx)
		done <- result{versions: versions, err: err}
	}()

	started := waitGated(t, gate, 8)
	releaseReverse(gate, started)

	got := <-done
	if got.err != nil {
		t.Fatalf("verifiedVersions: %v", got.err)
	}
	want := []int{1, 2, 3, 4, 5, 6, 7, 8}
	if !slices.Equal(got.versions, want) {
		t.Fatalf("verified versions = %v, want %v", got.versions, want)
	}
}

func TestVerifiedVersionsSkipsDeletedVersion(t *testing.T) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	seedVersions(t, ctx, fake, "default", 4)
	wc := newWorkspaceClient(newTestClient(&orasRepositoryClient{inner: fake}), "default")
	desc, err := fake.Resolve(ctx, wc.versionTagFor(2))
	if err != nil {
		t.Fatal(err)
	}
	if err := fake.Delete(ctx, desc); err != nil {
		t.Fatal(err)
	}

	versions, err := wc.verifiedVersions(ctx)
	if err != nil {
		t.Fatalf("verifiedVersions: %v", err)
	}
	want := []int{1, 3, 4}
	if !slices.Equal(versions, want) {
		t.Fatalf("verified versions = %v, want %v", versions, want)
	}
}

func TestVerifiedVersionsFailsClosedOnForeignTag(t *testing.T) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	c := newTestClient(&orasRepositoryClient{inner: fake})
	if err := c.Put(ctx, "other", []byte("other state")); err != nil {
		t.Fatal(err)
	}
	if err := c.Put(ctx, "default", []byte("own state")); err != nil {
		t.Fatal(err)
	}
	foreign, err := fake.Resolve(ctx, newWorkspaceClient(c, "other").stateTag)
	if err != nil {
		t.Fatal(err)
	}
	wc := newWorkspaceClient(c, "default")
	if err := fake.Tag(ctx, foreign, wc.versionTagFor(2)); err != nil {
		t.Fatal(err)
	}

	if _, err := wc.verifiedVersions(ctx); err == nil || !strings.Contains(err.Error(), "identity mismatch") {
		t.Fatalf("verifiedVersions = %v, want identity mismatch", err)
	}
}
