package orasstate

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	digest "github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/oras-project/oras-go/v3/errdef"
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

// drainStarted reads n already-started reads. Call it only after synctest.Wait,
// when every goroutine is blocked and the started channel is quiescent.
func drainStarted(t *testing.T, repo *gatedRepo, n int) []string {
	t.Helper()
	started := make([]string, 0, n)
	for i := 0; i < n; i++ {
		select {
		case reference := <-repo.started:
			started = append(started, reference)
		default:
			t.Fatalf("only %d of %d gated reads started", i, n)
		}
	}
	return started
}

// runOrdered starts run, waits until every expected read is blocked, then
// releases the references in the given order and waits for each to finish.
// Passing the expected output order reversed makes completion order the
// opposite of the returned order.
func runOrdered(t *testing.T, gate *gatedRepo, releaseOrder []string, run func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- run() }()

	synctest.Wait()
	started := drainStarted(t, gate, len(releaseOrder))
	if extra := len(gate.started); extra != 0 {
		t.Fatalf("%d unexpected extra reads started", extra)
	}
	got := slices.Clone(started)
	want := slices.Clone(releaseOrder)
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("started reads = %v, want %v", started, releaseOrder)
	}

	for _, reference := range releaseOrder {
		gate.release(reference)
		synctest.Wait()
	}
	if err := <-done; err != nil {
		t.Fatalf("operation: %v", err)
	}
}

// runBounded proves that a 12-read operation starts exactly ten reads, blocks
// the rest until one finishes, and then starts the remaining two.
func runBounded(t *testing.T, gate *gatedRepo, run func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- run() }()

	synctest.Wait()
	first := drainStarted(t, gate, 10)
	if extra := len(gate.started); extra != 0 {
		t.Fatalf("%d reads started beyond the limit of 10", extra)
	}
	for _, reference := range first {
		gate.release(reference)
	}
	synctest.Wait()

	second := drainStarted(t, gate, 2)
	if extra := len(gate.started); extra != 0 {
		t.Fatalf("%d unexpected extra reads started", extra)
	}
	for _, reference := range second {
		gate.release(reference)
	}
	synctest.Wait()
	if err := <-done; err != nil {
		t.Fatalf("operation: %v", err)
	}
}

// ─── Test doubles for 404 paths ──────────────────────────────────────────────

// missingRefRepo advertises every tag through Tags but fails Resolve for the
// selected references, exercising the pure-404 skip without deleting the tag.
type missingRefRepo struct {
	orasRepository
	missing map[string]bool
}

func (r *missingRefRepo) Resolve(ctx context.Context, reference string) (ocispec.Descriptor, error) {
	if r.missing[reference] {
		return ocispec.Descriptor{}, errdef.ErrNotFound
	}
	return r.orasRepository.Resolve(ctx, reference)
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

// tagWithoutBlob leaves the tag resolvable but its manifest content missing,
// which is the missing-content case that must fail closed except in
// verifiedVersions.
func tagWithoutBlob(t *testing.T, ctx context.Context, fake *fakeORASRepo, reference string) {
	t.Helper()
	desc := ocispec.Descriptor{Digest: digest.FromString("missing blob for " + reference), Size: 1}
	if err := fake.Tag(ctx, desc, reference); err != nil {
		t.Fatal(err)
	}
}

func workspaceRefs(c *Client, n int) []string {
	refs := make([]string, 0, 2*n)
	for i := n - 1; i >= 0; i-- {
		wc := newWorkspaceClient(c, fmt.Sprintf("ws-%02d", i))
		refs = append(refs, wc.stateTag, wc.markerTag)
	}
	return refs
}

func versionRefs(c *Client, workspace string, n int) []string {
	wc := newWorkspaceClient(c, workspace)
	refs := make([]string, 0, n)
	for version := n; version >= 1; version-- {
		refs = append(refs, wc.versionTagFor(version))
	}
	return refs
}

// ─── List workspaces ─────────────────────────────────────────────────────────

func TestListWorkspacesFromTagsParallelAndOrdered(t *testing.T) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	seedWorkspaces(t, ctx, fake, 4)
	gate := newGatedRepo(fake, stateTagPrefix, markerTagPrefix)
	c := newTestClient(&orasRepositoryClient{inner: gate})

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var names []string
		runOrdered(t, gate, workspaceRefs(c, 4), func() error {
			var err error
			names, err = listWorkspacesFromTags(ctx, &orasRepositoryClient{inner: gate})
			return err
		})

		want := []string{"ws-00", "ws-01", "ws-02", "ws-03"}
		if !slices.Equal(names, want) {
			t.Fatalf("workspaces = %v, want %v", names, want)
		}
	})
}

func TestListWorkspacesFromTagsBoundedAtTen(t *testing.T) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	seedWorkspaces(t, ctx, fake, 6) // 12 identity tags
	gate := newGatedRepo(fake, stateTagPrefix, markerTagPrefix)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var names []string
		runBounded(t, gate, func() error {
			var err error
			names, err = listWorkspacesFromTags(ctx, &orasRepositoryClient{inner: gate})
			return err
		})
		if len(names) != 6 {
			t.Fatalf("workspaces = %v, want 6", names)
		}
	})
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

func TestListWorkspacesFromTagsSkipsMissingTags(t *testing.T) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	seedWorkspaces(t, ctx, fake, 3)
	wc := newWorkspaceClient(newTestClient(&orasRepositoryClient{inner: fake}), "ws-01")
	repo := &missingRefRepo{
		orasRepository: fake,
		missing:        map[string]bool{wc.stateTag: true, wc.markerTag: true},
	}

	names, err := listWorkspacesFromTags(ctx, &orasRepositoryClient{inner: repo})
	if err != nil {
		t.Fatalf("listWorkspacesFromTags: %v", err)
	}
	want := []string{"ws-00", "ws-02"}
	if !slices.Equal(names, want) {
		t.Fatalf("workspaces = %v, want %v", names, want)
	}
}

func TestListWorkspacesFromTagsFailsClosedOnMissingContent(t *testing.T) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	seedWorkspaces(t, ctx, fake, 3)
	tagWithoutBlob(t, ctx, fake, newWorkspaceClient(newTestClient(&orasRepositoryClient{inner: fake}), "ws-01").stateTag)

	if _, err := listWorkspacesFromTags(ctx, &orasRepositoryClient{inner: fake}); err == nil {
		t.Fatal("expected List to fail closed on missing manifest content")
	}
}

// ─── List versions ───────────────────────────────────────────────────────────

func TestListVersionsParallelAndOrdered(t *testing.T) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	seedVersions(t, ctx, fake, "default", 8)
	gate := newGatedRepo(fake, stateVersionTagPrefix)
	c := newTestClient(&orasRepositoryClient{inner: gate})

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var versions []StateVersion
		runOrdered(t, gate, versionRefs(c, "default", 8), func() error {
			var err error
			versions, err = c.ListVersions(ctx, "default")
			return err
		})

		if len(versions) != 8 {
			t.Fatalf("ListVersions returned %d versions, want 8", len(versions))
		}
		for i, version := range versions {
			if version.Version != i+1 {
				t.Fatalf("version[%d] = %d, want %d", i, version.Version, i+1)
			}
			if version.Digest == "" || version.UpdatedAt.IsZero() {
				t.Fatalf("incomplete metadata for version %d: %#v", version.Version, version)
			}
		}
	})
}

func TestListVersionsBoundedAtTen(t *testing.T) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	seedVersions(t, ctx, fake, "default", 12)
	gate := newGatedRepo(fake, stateVersionTagPrefix)
	c := newTestClient(&orasRepositoryClient{inner: gate})

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var versions []StateVersion
		runBounded(t, gate, func() error {
			var err error
			versions, err = c.ListVersions(ctx, "default")
			return err
		})
		if len(versions) != 12 {
			t.Fatalf("ListVersions returned %d versions, want 12", len(versions))
		}
	})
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

func TestListVersionsFailsClosedOnMissingContent(t *testing.T) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	seedVersions(t, ctx, fake, "default", 4)
	wc := newWorkspaceClient(newTestClient(&orasRepositoryClient{inner: fake}), "default")
	tagWithoutBlob(t, ctx, fake, wc.versionTagFor(2))

	if _, err := newTestClient(&orasRepositoryClient{inner: fake}).ListVersions(ctx, "default"); err == nil {
		t.Fatal("expected ListVersions to fail closed on missing manifest content")
	}
}

func TestListVersionsSkipsDeletedVersion(t *testing.T) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	seedVersions(t, ctx, fake, "default", 4)
	wc := newWorkspaceClient(newTestClient(&orasRepositoryClient{inner: fake}), "default")
	repo := &missingRefRepo{
		orasRepository: fake,
		missing:        map[string]bool{wc.versionTagFor(2): true},
	}

	versions, err := newTestClient(&orasRepositoryClient{inner: repo}).ListVersions(ctx, "default")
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
	c := newTestClient(&orasRepositoryClient{inner: gate})
	wc := newWorkspaceClient(c, "default")

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var versions []int
		runOrdered(t, gate, versionRefs(c, "default", 8), func() error {
			var err error
			versions, err = wc.verifiedVersions(ctx)
			return err
		})

		want := []int{1, 2, 3, 4, 5, 6, 7, 8}
		if !slices.Equal(versions, want) {
			t.Fatalf("verified versions = %v, want %v", versions, want)
		}
	})
}

func TestVerifiedVersionsBoundedAtTen(t *testing.T) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	seedVersions(t, ctx, fake, "default", 12)
	gate := newGatedRepo(fake, stateVersionTagPrefix)
	wc := newWorkspaceClient(newTestClient(&orasRepositoryClient{inner: gate}), "default")

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var versions []int
		runBounded(t, gate, func() error {
			var err error
			versions, err = wc.verifiedVersions(ctx)
			return err
		})
		if len(versions) != 12 {
			t.Fatalf("verified versions = %v, want 12", versions)
		}
	})
}

func TestVerifiedVersionsSkipsDeletedVersion(t *testing.T) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	seedVersions(t, ctx, fake, "default", 4)
	wc := newWorkspaceClient(newTestClient(&orasRepositoryClient{inner: fake}), "default")
	repo := &missingRefRepo{
		orasRepository: fake,
		missing:        map[string]bool{wc.versionTagFor(2): true},
	}

	versions, err := newWorkspaceClient(newTestClient(&orasRepositoryClient{inner: repo}), "default").verifiedVersions(ctx)
	if err != nil {
		t.Fatalf("verifiedVersions: %v", err)
	}
	want := []int{1, 3, 4}
	if !slices.Equal(versions, want) {
		t.Fatalf("verified versions = %v, want %v", versions, want)
	}
}

func TestVerifiedVersionsSkipsMissingContent(t *testing.T) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	seedVersions(t, ctx, fake, "default", 4)
	wc := newWorkspaceClient(newTestClient(&orasRepositoryClient{inner: fake}), "default")
	tagWithoutBlob(t, ctx, fake, wc.versionTagFor(2))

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

// ─── Copy inventory ───────────────────────────────────────────────────────────

func TestInventoryTagsParallelBounded(t *testing.T) {
	fake := newFakeORASRepo()
	for i := 0; i < 12; i++ {
		addCopyArtifact(t, fake, fmt.Sprintf("inv-%02d", i), nil)
	}
	gate := newGatedRepo(fake, "inv-")
	c := newTestClient(&orasRepositoryClient{inner: gate})

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var inventory map[string]ocispec.Descriptor
		runBounded(t, gate, func() error {
			var err error
			inventory, err = c.inventoryCopyTags(ctx, false)
			return err
		})
		if len(inventory) != 12 {
			t.Fatalf("inventory = %d tags, want 12", len(inventory))
		}
		for i := 0; i < 12; i++ {
			if _, ok := inventory[fmt.Sprintf("inv-%02d", i)]; !ok {
				t.Fatalf("inventory is missing inv-%02d", i)
			}
		}
	})
}

func TestInventoryTagsFailsClosedOnVanishedTag(t *testing.T) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	for i := 0; i < 5; i++ {
		addCopyArtifact(t, fake, fmt.Sprintf("inv-%02d", i), nil)
	}
	repo := &vanishingTagRepo{delegatingRepo: delegatingRepo{inner: fake}, tag: "inv-03"}
	c := newTestClient(&orasRepositoryClient{inner: repo})

	inventory, err := c.inventoryCopyTags(ctx, false)
	if err == nil || !strings.Contains(err.Error(), "disappeared") {
		t.Fatalf("inventoryCopyTags = %v, want a fail-closed error on the vanished tag", err)
	}
	if inventory != nil {
		t.Fatalf("inventory = %v, want no map when the inventory fails", inventory)
	}
}
