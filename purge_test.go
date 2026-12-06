package orasstate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/oras-project/oras-go/v3"
	"github.com/oras-project/oras-go/v3/errdef"
)

// seedManifest pushes a minimal manifest and tags it, standing in for the
// state/marker/history artifacts a real repository holds.
func seedManifest(t *testing.T, repo *fakeORASRepo, tag string) ocispec.Descriptor {
	t.Helper()
	ctx := context.Background()
	// The tag goes into the manifest so each seeded tag has its own digest,
	// like real state, marker and history artifacts do.
	desc, err := oras.PackManifest(ctx, repo, oras.PackManifestVersion1_1, "application/vnd.test.state", oras.PackManifestOptions{
		ManifestAnnotations: map[string]string{"test.tag": tag},
	})
	if err != nil {
		t.Fatalf("pack manifest: %v", err)
	}
	if err := repo.Tag(ctx, desc, tag); err != nil {
		t.Fatalf("tag %q: %v", tag, err)
	}
	return desc
}

// purgeVersionsBody renders a GitHub packages version list with timestamps.
func purgeVersionsBody(versions []githubPackageVersion) string {
	b, err := json.Marshal(versions)
	if err != nil {
		panic(err)
	}
	return string(b)
}

func purgeVersion(id int64, digest string, tags []string, age time.Duration) githubPackageVersion {
	v := githubPackageVersion{ID: id, Name: digest, UpdatedAt: time.Now().Add(-age)}
	v.Metadata.Container.Tags = tags
	return v
}

// newPurgeClient builds a client over a fake OCI repo at a ghcr.io reference
// whose GitHub API calls are answered by handler.
func newPurgeClient(t *testing.T, repo orasRepository, maxVersions int, handler roundTripFunc) *Client {
	t.Helper()
	c := newTestClient(&orasRepositoryClient{
		inner:        repo,
		repository:   "ghcr.io/myorg/myrepo",
		credentialFn: resolveCredentials("ghcr.io", Config{Token: "tok"}),
		httpClient:   &http.Client{Transport: handler},
		githubAPI:    &http.Client{Transport: handler},
	})
	c.config.MaxVersions = maxVersions
	return c
}

func TestPurge_RejectsNonGHCRRepository(t *testing.T) {
	var calls int
	c := newTestClient(&orasRepositoryClient{
		inner:        newFakeORASRepo(),
		repository:   "zot.local/myorg/myrepo",
		credentialFn: resolveCredentials("zot.local", Config{Token: "tok"}),
		httpClient: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls++
			return fakeGitHubResponse(http.StatusOK, "[]"), nil
		})},
	})

	if _, err := c.Purge(context.Background(), PurgeOptions{}); err == nil {
		t.Fatal("expected an error for a non-ghcr.io repository")
	}
	if calls != 0 {
		t.Errorf("GitHub API calls = %d, want 0", calls)
	}
}

func TestPurge_RefusesWhenLockIsLive(t *testing.T) {
	repo := newFakeORASRepo()
	id := testWorkspaceTag(t, "default")
	seedManifest(t, repo, "locked-"+id)

	c := newPurgeClient(t, repo, 0, func(r *http.Request) (*http.Response, error) {
		t.Errorf("unexpected GitHub API call: %s", r.URL.Path)
		return fakeGitHubResponse(http.StatusOK, "[]"), nil
	})

	_, err := c.Purge(context.Background(), PurgeOptions{})
	if err == nil || !strings.Contains(err.Error(), "live lock tag") {
		t.Fatalf("err = %v, want a live-lock refusal", err)
	}
}

func TestPurge_DryRunReportsCandidatesWithoutDeleting(t *testing.T) {
	repo := newFakeORASRepo()
	id := testWorkspaceTag(t, "default")
	state := seedManifest(t, repo, "state-"+id)
	seedManifest(t, repo, "wsmeta-"+id)

	versions := []githubPackageVersion{
		purgeVersion(100, "sha256:"+strings.Repeat("01", 32), nil, time.Hour),
		purgeVersion(101, state.Digest.String(), []string{"state-" + id}, time.Hour),
	}
	for n := 1; n <= 5; n++ {
		tag := fmt.Sprintf("stver-%s-v%d", id, n)
		d := seedManifest(t, repo, tag)
		versions = append(versions, purgeVersion(int64(200+n), d.Digest.String(), []string{tag}, time.Hour))
	}

	var deletes int
	c := newPurgeClient(t, repo, 2, func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodDelete {
			deletes++
			return fakeGitHubResponse(http.StatusNoContent, ""), nil
		}
		return fakeGitHubResponse(http.StatusOK, purgeVersionsBody(versions)), nil
	})

	report, err := c.Purge(context.Background(), PurgeOptions{})
	if err != nil {
		t.Fatalf("purge: %v", err)
	}

	if deletes != 0 {
		t.Errorf("deletes = %d, want 0 in dry-run", deletes)
	}

	got := map[int64]string{}
	for _, cand := range report.Candidates {
		got[cand.VersionID] = cand.Reason
	}
	if _, ok := got[100]; !ok {
		t.Error("untagged version 100 is missing from the candidates")
	}
	for n := 1; n <= 3; n++ { // keep = 2, so v1..v3 are excess
		if _, ok := got[int64(200+n)]; !ok {
			t.Errorf("history version v%d is missing from the candidates", n)
		}
	}
	for n := 4; n <= 5; n++ {
		if _, ok := got[int64(200+n)]; ok {
			t.Errorf("history version v%d must be kept", n)
		}
	}
	if len(report.Deleted) != 0 {
		t.Errorf("deleted = %d, want 0", len(report.Deleted))
	}
}

func TestPurge_ApplyDeletesUntaggedAndKeepsLastTagged(t *testing.T) {
	repo := newFakeORASRepo()
	id := testWorkspaceTag(t, "default")
	state := seedManifest(t, repo, "state-"+id)
	seedManifest(t, repo, "wsmeta-"+id)

	versions := []githubPackageVersion{
		purgeVersion(7, "sha256:"+strings.Repeat("07", 32), nil, time.Hour),
		purgeVersion(8, state.Digest.String(), []string{"state-" + id}, time.Hour),
	}

	var deleted []string
	c := newPurgeClient(t, repo, 0, func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodDelete {
			deleted = append(deleted, r.URL.Path)
			if strings.HasSuffix(r.URL.Path, "/versions/8") {
				// GHCR refuses to delete the last tagged version.
				return fakeGitHubResponse(http.StatusBadRequest, `{"message":"cannot delete the last tagged version"}`), nil
			}
			return fakeGitHubResponse(http.StatusNoContent, ""), nil
		}
		return fakeGitHubResponse(http.StatusOK, purgeVersionsBody(versions)), nil
	})

	report, err := c.Purge(context.Background(), PurgeOptions{Apply: true})
	if err != nil {
		t.Fatalf("purge: %v", err)
	}

	if len(deleted) != 1 || !strings.HasSuffix(deleted[0], "/versions/7") {
		t.Fatalf("deleted paths = %v, want only the untagged version 7", deleted)
	}
	if len(report.Deleted) != 1 || report.Deleted[0].VersionID != 7 {
		t.Errorf("report.Deleted = %+v, want version 7", report.Deleted)
	}
	if report.KeptTagged != 1 {
		t.Errorf("KeptTagged = %d, want 1 (the tagged version stays)", report.KeptTagged)
	}
}

type purgeVerificationRepo struct {
	*fakeORASRepo
	beforeFetch func(context.Context) error
}

func (r *purgeVerificationRepo) Fetch(ctx context.Context, desc ocispec.Descriptor) (io.ReadCloser, error) {
	if r.beforeFetch != nil {
		if err := r.beforeFetch(ctx); err != nil {
			return nil, err
		}
	}
	return r.fakeORASRepo.Fetch(ctx, desc)
}

func TestPurge_Verification(t *testing.T) {
	const deletionTime = 9 * time.Minute
	for _, tt := range []struct {
		name                string
		verifyTimeout       time.Duration
		callerTimeout       time.Duration
		readTime            time.Duration
		cancelDuringFetch   bool
		cancelAfterDeletion bool
		readErr             error
		wantErr             error
		wantTime            time.Duration
	}{
		{
			name: "fresh default budget", readTime: 6 * time.Minute, wantTime: 6 * time.Minute,
		},
		{
			name: "default budget expires", readTime: 11 * time.Minute,
			wantErr: context.DeadlineExceeded, wantTime: 10 * time.Minute,
		},
		{
			name: "verification timeout", verifyTimeout: 20 * time.Second, readTime: 6 * time.Minute,
			wantErr: context.DeadlineExceeded, wantTime: 20 * time.Second,
		},
		{
			name: "caller deadline caps verification", callerTimeout: 10 * time.Minute, readTime: 6 * time.Minute,
			wantErr: context.DeadlineExceeded, wantTime: time.Minute,
		},
		{
			name: "caller cancels during read", cancelDuringFetch: true, wantErr: context.Canceled,
			readErr: io.ErrUnexpectedEOF,
		},
		{
			name: "caller cancels before tag listing", cancelAfterDeletion: true, wantErr: context.Canceled,
		},
		{
			name:    "read timeout with live context",
			readErr: fmt.Errorf("transport: %w", context.DeadlineExceeded), wantErr: context.DeadlineExceeded,
		},
		{
			name:    "transport timeout with live context",
			readErr: fmt.Errorf("transport: %w", os.ErrDeadlineExceeded), wantErr: os.ErrDeadlineExceeded,
		},
		{
			name: "missing manifest", readErr: errdef.ErrNotFound, wantErr: errdef.ErrNotFound,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				repo := &purgeVerificationRepo{fakeORASRepo: newFakeORASRepo()}
				tag := "state-" + testWorkspaceTag(t, "default")
				state := seedManifest(t, repo.fakeORASRepo, tag)
				versions := []githubPackageVersion{
					purgeVersion(7, "sha256:"+strings.Repeat("07", 32), nil, time.Hour),
					purgeVersion(8, state.Digest.String(), []string{tag}, time.Hour),
				}
				parent := context.Background()
				if tt.callerTimeout > 0 {
					var cancel context.CancelFunc
					parent, cancel = context.WithTimeout(parent, tt.callerTimeout)
					defer cancel()
				}
				ctx, cancel := context.WithCancel(parent)
				defer cancel()
				c := newPurgeClient(t, repo, 0, func(r *http.Request) (*http.Response, error) {
					if r.Method != http.MethodDelete {
						return fakeGitHubResponse(http.StatusOK, purgeVersionsBody(versions)), nil
					}
					time.Sleep(deletionTime)
					if tt.cancelAfterDeletion {
						cancel()
					}
					repo.beforeFetch = func(ctx context.Context) error {
						if tt.cancelDuringFetch {
							cancel()
						}
						if tt.readTime > 0 {
							select {
							case <-time.After(tt.readTime):
							case <-ctx.Done():
								return ctx.Err()
							}
						}
						return tt.readErr
					}
					return fakeGitHubResponse(http.StatusNoContent, ""), nil
				})

				start := time.Now()
				report, err := c.Purge(ctx, PurgeOptions{Apply: true, VerifyTimeout: tt.verifyTimeout})
				if len(report.Deleted) != 1 || report.Deleted[0].VersionID != 7 {
					t.Errorf("report.Deleted = %+v, want version 7", report.Deleted)
				}
				if elapsed := time.Since(start) - deletionTime; elapsed != tt.wantTime {
					t.Errorf("verification took %v, want %v", elapsed, tt.wantTime)
				}
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("Purge error = %v, want %v", err, tt.wantErr)
				}
				if tt.readErr != nil && !errors.Is(err, tt.readErr) {
					t.Errorf("Purge error = %v, want original read error %v", err, tt.readErr)
				}
				if tt.wantErr == nil {
					return
				}
				var verifyErr *PurgeVerificationError
				incomplete := tt.wantErr != errdef.ErrNotFound
				wantTag := tag
				message := "is unreadable after purge"
				if incomplete {
					message = "verification incomplete"
				}
				if tt.cancelAfterDeletion {
					wantTag = ""
					message = "verification incomplete before checking"
				}
				if !errors.As(err, &verifyErr) || verifyErr.Incomplete != incomplete || verifyErr.Tag != wantTag ||
					!strings.Contains(err.Error(), message) {
					t.Errorf("Purge error = %T (%v), want verification error for tag %q with Incomplete=%t and %q",
						err, err, wantTag, incomplete, message)
				}
			})
		})
	}
}

func TestPurge_GracePeriodSkipsFreshUntaggedVersions(t *testing.T) {
	repo := newFakeORASRepo()
	id := testWorkspaceTag(t, "default")
	state := seedManifest(t, repo, "state-"+id)

	versions := []githubPackageVersion{
		purgeVersion(9, "sha256:"+strings.Repeat("09", 32), nil, 10*time.Second),
		purgeVersion(10, state.Digest.String(), []string{"state-" + id}, time.Hour),
	}

	c := newPurgeClient(t, repo, 0, func(r *http.Request) (*http.Response, error) {
		return fakeGitHubResponse(http.StatusOK, purgeVersionsBody(versions)), nil
	})

	report, err := c.Purge(context.Background(), PurgeOptions{GracePeriod: time.Minute})
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	for _, cand := range report.Candidates {
		if cand.VersionID == 9 {
			t.Error("a version younger than the grace period must not be a candidate")
		}
	}
}

// testWorkspaceTag mirrors the hashed workspace id used by the tag scheme.
func testWorkspaceTag(t *testing.T, workspace string) string {
	t.Helper()
	c := &Client{}
	return c.workspaceTagFor(workspace)
}

func TestPurge_ApplyDeletesExcessHistoryWithLiveTags(t *testing.T) {
	repo := newFakeORASRepo()
	id := testWorkspaceTag(t, "default")
	seedManifest(t, repo, "state-"+id)
	seedManifest(t, repo, "wsmeta-"+id)

	var versions []githubPackageVersion
	for i := 1; i <= 4; i++ {
		tag := fmt.Sprintf("stver-%s-v%d", id, i)
		desc := seedManifest(t, repo, tag)
		if i == 1 {
			if err := repo.Tag(context.Background(), desc, "alias-"+id); err != nil {
				t.Fatalf("tag alias: %v", err)
			}
		}
		versions = append(versions, purgeVersion(int64(i), desc.Digest.String(), []string{tag}, time.Hour))
	}

	var deleted []string
	c := newPurgeClient(t, repo, 2, func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodDelete {
			deleted = append(deleted, r.URL.Path)
			return fakeGitHubResponse(http.StatusNoContent, ""), nil
		}
		return fakeGitHubResponse(http.StatusOK, purgeVersionsBody(versions)), nil
	})

	report, err := c.Purge(context.Background(), PurgeOptions{Apply: true})
	if err != nil {
		t.Fatalf("purge: %v", err)
	}

	// A candidate's own history tag must not stop deletion, but an alias must.
	if len(deleted) != 1 || !strings.HasSuffix(deleted[0], "/versions/2") {
		t.Fatalf("deleted paths = %v, want only version 2", deleted)
	}
	if len(report.Deleted) != 1 || report.Deleted[0].VersionID != 2 {
		t.Errorf("report.Deleted = %+v, want version 2", report.Deleted)
	}
	if len(report.Skipped) != 1 || !strings.Contains(report.Skipped[0], versions[0].Name) {
		t.Errorf("Skipped = %v, want the aliased version 1 digest", report.Skipped)
	}
}

// TestPurge_RepeatedVersionMetadataDoesNotInflateExcess covers GHCR metadata
// that repeats a version tag (documented after a retag). The excess cut must
// count unique version numbers: with keep=2 over v1..v3, a duplicated v3 tag
// must not turn v1 and v2 into excess and leave a single real version.
func TestPurge_RepeatedVersionMetadataDoesNotInflateExcess(t *testing.T) {
	repo := newFakeORASRepo()
	id := testWorkspaceTag(t, "default")
	seedManifest(t, repo, "state-"+id)
	seedManifest(t, repo, "wsmeta-"+id)

	var versions []githubPackageVersion
	for i := 1; i <= 3; i++ {
		tag := fmt.Sprintf("stver-%s-v%d", id, i)
		desc := seedManifest(t, repo, tag)
		tags := []string{tag}
		if i == 3 {
			tags = append(tags, tag) // duplicate alias in the metadata
		}
		versions = append(versions, purgeVersion(int64(i), desc.Digest.String(), tags, time.Hour))
	}

	var deleted []string
	c := newPurgeClient(t, repo, 2, func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodDelete {
			deleted = append(deleted, r.URL.Path)
			return fakeGitHubResponse(http.StatusNoContent, ""), nil
		}
		return fakeGitHubResponse(http.StatusOK, purgeVersionsBody(versions)), nil
	})

	report, err := c.Purge(context.Background(), PurgeOptions{Apply: true})
	if err != nil {
		t.Fatalf("purge: %v", err)
	}

	if len(report.Candidates) != 1 || report.Candidates[0].VersionID != 1 {
		t.Errorf("Candidates = %+v, want only version 1 beyond keep=2", report.Candidates)
	}
	if len(deleted) != 1 || !strings.HasSuffix(deleted[0], "/versions/1") {
		t.Fatalf("deleted paths = %v, want only version 1", deleted)
	}
	if len(report.Deleted) != 1 || report.Deleted[0].VersionID != 1 {
		t.Errorf("report.Deleted = %+v, want version 1", report.Deleted)
	}
}

// TestPurge_SkipsCandidateReferencedOnlyByForeignLiveTag covers stale GHCR
// metadata: the candidate still lists stver-v1, but the live inventory holds
// only an alias on its digest because the original tag moved elsewhere.
// Counting live tags would delete it; comparing tag identities must skip it
// and still delete v2, which only carries its own tag.
func TestPurge_SkipsCandidateReferencedOnlyByForeignLiveTag(t *testing.T) {
	repo := newFakeORASRepo()
	id := testWorkspaceTag(t, "default")
	seedManifest(t, repo, "state-"+id)
	seedManifest(t, repo, "wsmeta-"+id)

	// The candidate digest keeps only a foreign alias in the live repository;
	// the original stver-v1 tag has moved onto a different manifest.
	aliased := seedManifest(t, repo, "alias-"+id)
	seedManifest(t, repo, fmt.Sprintf("stver-%s-v1", id))
	v2 := seedManifest(t, repo, fmt.Sprintf("stver-%s-v2", id))
	v3 := seedManifest(t, repo, fmt.Sprintf("stver-%s-v3", id))

	versions := []githubPackageVersion{
		// Version 1 metadata still claims stver-v1 for the old digest.
		purgeVersion(1, aliased.Digest.String(), []string{fmt.Sprintf("stver-%s-v1", id)}, time.Hour),
		purgeVersion(2, v2.Digest.String(), []string{fmt.Sprintf("stver-%s-v2", id)}, time.Hour),
		purgeVersion(3, v3.Digest.String(), []string{fmt.Sprintf("stver-%s-v3", id)}, time.Hour),
	}

	var deleted []string
	c := newPurgeClient(t, repo, 1, func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodDelete {
			deleted = append(deleted, r.URL.Path)
			return fakeGitHubResponse(http.StatusNoContent, ""), nil
		}
		return fakeGitHubResponse(http.StatusOK, purgeVersionsBody(versions)), nil
	})

	report, err := c.Purge(context.Background(), PurgeOptions{Apply: true})
	if err != nil {
		t.Fatalf("purge: %v", err)
	}

	if len(report.Skipped) != 1 || !strings.Contains(report.Skipped[0], aliased.Digest.String()) {
		t.Errorf("Skipped = %v, want the aliased version 1 digest", report.Skipped)
	}
	if len(deleted) != 1 || !strings.HasSuffix(deleted[0], "/versions/2") {
		t.Fatalf("deleted paths = %v, want only version 2", deleted)
	}
	if len(report.Deleted) != 1 || report.Deleted[0].VersionID != 2 {
		t.Errorf("report.Deleted = %+v, want version 2", report.Deleted)
	}
}

// purgeUntaggedManifest pushes a manifest without tagging it, like a GHCR
// version whose tags all moved away.
func purgeUntaggedManifest(t *testing.T, repo *fakeORASRepo) ocispec.Descriptor {
	t.Helper()
	desc, err := oras.PackManifest(context.Background(), repo, oras.PackManifestVersion1_1, "application/vnd.test.state", oras.PackManifestOptions{})
	if err != nil {
		t.Fatalf("pack manifest: %v", err)
	}
	return desc
}

// TestPurge_DryRunAndApplyAgreeOnCandidates pins the single-inventory
// contract: both modes run the same selection over T₀ and report identical
// Candidates and Skipped. The fixture mixes a stale-metadata version (its
// stver tag lives on another digest), an otherwise eligible version whose
// digest also carries a non-excess alias, retained history and untagged
// garbage, so any metadata-only or apply-time-only selection diverges.
func TestPurge_DryRunAndApplyAgreeOnCandidates(t *testing.T) {
	repo := newFakeORASRepo()
	id := testWorkspaceTag(t, "default")
	stver1 := fmt.Sprintf("stver-%s-v1", id)
	stver2 := fmt.Sprintf("stver-%s-v2", id)
	d1 := seedManifest(t, repo, stver1)
	if err := repo.Tag(context.Background(), d1, "alias-"+id); err != nil {
		t.Fatalf("tag alias: %v", err)
	}
	d2 := seedManifest(t, repo, stver2)
	stale := purgeUntaggedManifest(t, repo)

	versions := []githubPackageVersion{
		// Metadata claims stver-v1, but the live tag points at d1.
		purgeVersion(10, stale.Digest.String(), []string{stver1}, time.Hour),
		purgeVersion(1, d1.Digest.String(), []string{stver1}, time.Hour),
		purgeVersion(2, d2.Digest.String(), []string{stver2}, time.Hour),
		purgeVersion(3, "sha256:"+strings.Repeat("03", 32), nil, time.Hour),
	}

	var deletes []string
	c := newPurgeClient(t, repo, 1, func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodDelete {
			deletes = append(deletes, r.URL.Path)
			return fakeGitHubResponse(http.StatusNoContent, ""), nil
		}
		return fakeGitHubResponse(http.StatusOK, purgeVersionsBody(versions)), nil
	})

	dry, err := c.Purge(context.Background(), PurgeOptions{})
	if err != nil {
		t.Fatalf("dry-run purge: %v", err)
	}
	applied, err := c.Purge(context.Background(), PurgeOptions{Apply: true})
	if err != nil {
		t.Fatalf("apply purge: %v", err)
	}

	if !reflect.DeepEqual(dry.Candidates, applied.Candidates) {
		t.Errorf("Candidates differ between modes: dry = %+v, apply = %+v", dry.Candidates, applied.Candidates)
	}
	if !reflect.DeepEqual(dry.Skipped, applied.Skipped) {
		t.Errorf("Skipped differ between modes: dry = %q, apply = %q", dry.Skipped, applied.Skipped)
	}
	// Only the untagged orphan is deletable: keep=1 retains stver-v2, the
	// stale version disagrees with the registry, and the alias protects d1.
	if len(applied.Candidates) != 1 || applied.Candidates[0].VersionID != 3 {
		t.Errorf("Candidates = %+v, want only untagged version 3", applied.Candidates)
	}
	var staleSkip, foreignSkip bool
	for _, s := range applied.Skipped {
		if strings.Contains(s, "disagree") && strings.Contains(s, stale.Digest.String()) {
			staleSkip = true
		}
		if strings.Contains(s, "referenced by a live tag") && strings.Contains(s, d1.Digest.String()) {
			foreignSkip = true
		}
	}
	if !staleSkip {
		t.Errorf("Skipped = %q, want a disagreement reason naming digest %s", applied.Skipped, stale.Digest)
	}
	if !foreignSkip {
		t.Errorf("Skipped = %q, want a live-tag reason naming digest %s", applied.Skipped, d1.Digest)
	}
	if len(deletes) != 1 || !strings.HasSuffix(deletes[0], "/versions/3") {
		t.Errorf("deleted paths = %v, want only /versions/3", deletes)
	}
	if len(applied.Deleted) != 1 || applied.Deleted[0].VersionID != 3 {
		t.Errorf("report.Deleted = %+v, want version 3", applied.Deleted)
	}
}

// TestPurge_SkipsStaleMetadataTag covers a metadata stver-* tag that points
// at another digest: the version must be reported as a disagreement and never
// deleted, while the version that really carries the excess tag goes.
func TestPurge_SkipsStaleMetadataTag(t *testing.T) {
	repo := newFakeORASRepo()
	id := testWorkspaceTag(t, "default")
	stver1 := fmt.Sprintf("stver-%s-v1", id)
	stver2 := fmt.Sprintf("stver-%s-v2", id)
	d1 := seedManifest(t, repo, stver1)
	d2 := seedManifest(t, repo, stver2)
	stale := purgeUntaggedManifest(t, repo)

	versions := []githubPackageVersion{
		purgeVersion(10, stale.Digest.String(), []string{stver1}, time.Hour),
		purgeVersion(1, d1.Digest.String(), []string{stver1}, time.Hour),
		purgeVersion(2, d2.Digest.String(), []string{stver2}, time.Hour),
	}

	var deletes []string
	c := newPurgeClient(t, repo, 1, func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodDelete {
			deletes = append(deletes, r.URL.Path)
			return fakeGitHubResponse(http.StatusNoContent, ""), nil
		}
		return fakeGitHubResponse(http.StatusOK, purgeVersionsBody(versions)), nil
	})

	report, err := c.Purge(context.Background(), PurgeOptions{Apply: true})
	if err != nil {
		t.Fatalf("purge: %v", err)
	}

	if len(deletes) != 1 || !strings.HasSuffix(deletes[0], "/versions/1") {
		t.Errorf("deleted paths = %v, want only the real stver-v1 version 1", deletes)
	}
	if len(report.Deleted) != 1 || report.Deleted[0].VersionID != 1 {
		t.Errorf("report.Deleted = %+v, want version 1", report.Deleted)
	}
	for _, cand := range report.Candidates {
		if cand.VersionID == 10 {
			t.Errorf("stale version 10 must not be a candidate: %+v", cand)
		}
	}
	var staleSkip bool
	for _, s := range report.Skipped {
		if strings.Contains(s, "disagree") && strings.Contains(s, stale.Digest.String()) {
			staleSkip = true
		}
	}
	if !staleSkip {
		t.Errorf("Skipped = %q, want a disagreement reason naming digest %s", report.Skipped, stale.Digest)
	}
}

// TestPurge_DryRunSkipsDigestReferencedByNonExcessTag covers a digest that
// carries its excess history tag plus a non-excess live alias: the version is
// reported as skipped, not selected, even in a dry run.
func TestPurge_DryRunSkipsDigestReferencedByNonExcessTag(t *testing.T) {
	repo := newFakeORASRepo()
	id := testWorkspaceTag(t, "default")
	seedManifest(t, repo, "state-"+id)
	seedManifest(t, repo, "wsmeta-"+id)

	var versions []githubPackageVersion
	for i := 1; i <= 4; i++ {
		tag := fmt.Sprintf("stver-%s-v%d", id, i)
		desc := seedManifest(t, repo, tag)
		if i == 1 {
			if err := repo.Tag(context.Background(), desc, "alias-"+id); err != nil {
				t.Fatalf("tag alias: %v", err)
			}
		}
		versions = append(versions, purgeVersion(int64(i), desc.Digest.String(), []string{tag}, time.Hour))
	}

	c := newPurgeClient(t, repo, 2, func(r *http.Request) (*http.Response, error) {
		return fakeGitHubResponse(http.StatusOK, purgeVersionsBody(versions)), nil
	})

	report, err := c.Purge(context.Background(), PurgeOptions{})
	if err != nil {
		t.Fatalf("dry-run purge: %v", err)
	}

	if len(report.Candidates) != 1 || report.Candidates[0].VersionID != 2 {
		t.Errorf("Candidates = %+v, want only version 2 (v1 carries the alias)", report.Candidates)
	}
	var foreignSkip bool
	for _, s := range report.Skipped {
		if strings.Contains(s, "referenced by a live tag") && strings.Contains(s, versions[0].Name) {
			foreignSkip = true
		}
	}
	if !foreignSkip {
		t.Errorf("Skipped = %q, want a live-tag reason naming digest %s", report.Skipped, versions[0].Name)
	}
}

// TestPurge_KeepsOneTaggedVersionWhenAllTaggedAreCandidates covers the last
// tagged guard: the only metadata-tagged versions are both excess history,
// but one must survive because GHCR rejects deleting the last tagged version.
// The kept version's live stver tag sits on a version with empty metadata,
// which does not count as tagged.
func TestPurge_KeepsOneTaggedVersionWhenAllTaggedAreCandidates(t *testing.T) {
	repo := newFakeORASRepo()
	id := testWorkspaceTag(t, "default")
	d1 := seedManifest(t, repo, fmt.Sprintf("stver-%s-v1", id))
	d2 := seedManifest(t, repo, fmt.Sprintf("stver-%s-v2", id))
	d3 := seedManifest(t, repo, fmt.Sprintf("stver-%s-v3", id))

	versions := []githubPackageVersion{
		purgeVersion(1, d1.Digest.String(), []string{fmt.Sprintf("stver-%s-v1", id)}, time.Hour),
		purgeVersion(2, d2.Digest.String(), []string{fmt.Sprintf("stver-%s-v2", id)}, time.Hour),
		// Metadata is empty although live stver-v3 resolves to this digest.
		purgeVersion(3, d3.Digest.String(), nil, time.Hour),
	}

	var deletes []string
	c := newPurgeClient(t, repo, 1, func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodDelete {
			deletes = append(deletes, r.URL.Path)
			return fakeGitHubResponse(http.StatusNoContent, ""), nil
		}
		return fakeGitHubResponse(http.StatusOK, purgeVersionsBody(versions)), nil
	})

	report, err := c.Purge(context.Background(), PurgeOptions{Apply: true})
	if err != nil {
		t.Fatalf("purge: %v", err)
	}

	if len(report.Candidates) != 1 || report.Candidates[0].VersionID != 1 {
		t.Errorf("Candidates = %+v, want only version 1; version 2 is the last tagged one", report.Candidates)
	}
	if len(deletes) != 1 || !strings.HasSuffix(deletes[0], "/versions/1") {
		t.Errorf("deleted paths = %v, want only /versions/1", deletes)
	}
	if len(report.Skipped) != 1 ||
		!strings.Contains(report.Skipped[0], "last tagged version") ||
		!strings.Contains(report.Skipped[0], d2.Digest.String()) {
		t.Errorf("Skipped = %q, want a last-tagged reason naming digest %s", report.Skipped, d2.Digest)
	}
}

// TestPurge_VerificationDetectsProtectedTagChange deletes an untagged version
// while a protected state tag vanishes or moves in the DELETE handler. The
// verification must fail against T₀ (it never re-lists) and still report the
// confirmed deletion.
func TestPurge_VerificationDetectsProtectedTagChange(t *testing.T) {
	for _, tt := range []struct {
		name   string
		mutate func(t *testing.T, repo *fakeORASRepo, tag string)
	}{
		{
			name: "moved",
			mutate: func(t *testing.T, repo *fakeORASRepo, tag string) {
				other := seedManifest(t, repo, "other-tag")
				if err := repo.Tag(context.Background(), other, tag); err != nil {
					t.Fatalf("move tag: %v", err)
				}
			},
		},
		{
			name: "vanished",
			mutate: func(t *testing.T, repo *fakeORASRepo, tag string) {
				repo.mu.Lock()
				delete(repo.tags, tag)
				repo.mu.Unlock()
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			repo := newFakeORASRepo()
			id := testWorkspaceTag(t, "default")
			tag := "state-" + id
			state := seedManifest(t, repo, tag)

			versions := []githubPackageVersion{
				purgeVersion(7, "sha256:"+strings.Repeat("07", 32), nil, time.Hour),
				purgeVersion(8, state.Digest.String(), []string{tag}, time.Hour),
			}

			mutated := false
			c := newPurgeClient(t, repo, 0, func(r *http.Request) (*http.Response, error) {
				if r.Method == http.MethodDelete {
					if !mutated {
						mutated = true
						tt.mutate(t, repo, tag)
					}
					return fakeGitHubResponse(http.StatusNoContent, ""), nil
				}
				return fakeGitHubResponse(http.StatusOK, purgeVersionsBody(versions)), nil
			})

			report, err := c.Purge(context.Background(), PurgeOptions{Apply: true})
			var verifyErr *PurgeVerificationError
			if !errors.As(err, &verifyErr) {
				t.Fatalf("Purge error = %v (%T), want *PurgeVerificationError", err, err)
			}
			if verifyErr.Incomplete {
				t.Errorf("Incomplete = true, want a completed check that failed")
			}
			if verifyErr.Tag != tag {
				t.Errorf("Tag = %q, want %q", verifyErr.Tag, tag)
			}
			if len(report.Deleted) != 1 || report.Deleted[0].VersionID != 7 {
				t.Errorf("report.Deleted = %+v, want the confirmed version 7", report.Deleted)
			}
		})
	}
}

// purgeFillerVersions builds n untagged versions young enough to stay inside
// the grace window. They only pad pages; they must never become candidates.
func purgeFillerVersions(startID int64, n int) []githubPackageVersion {
	out := make([]githubPackageVersion, n)
	for i := range out {
		id := startID + int64(i)
		out[i] = purgeVersion(id, fmt.Sprintf("sha256:%064x", id), nil, 10*time.Second)
	}
	return out
}

// TestPurge_VersionPagerFollowsPages serves two full pages plus a short page:
// the listing must collect all 230 versions, and Purge's excess selection must
// see the tagged version that only exists on the last page.
func TestPurge_VersionPagerFollowsPages(t *testing.T) {
	repo := newFakeORASRepo()
	id := testWorkspaceTag(t, "default")
	seedManifest(t, repo, "state-"+id)
	seedManifest(t, repo, "wsmeta-"+id)

	var tagged []githubPackageVersion
	for i := 1; i <= 5; i++ {
		tag := fmt.Sprintf("stver-%s-v%d", id, i)
		d := seedManifest(t, repo, tag)
		tagged = append(tagged, purgeVersion(int64(i), d.Digest.String(), []string{tag}, time.Hour))
	}

	// Page 1: excess v1, v2 plus retained v4, v5 (96 fillers → 100 entries).
	// Page 2: fillers only (100). Page 3: excess v3 and 29 fillers (short).
	page1 := append(purgeFillerVersions(10000, 96), tagged[0], tagged[1], tagged[3], tagged[4])
	page2 := purgeFillerVersions(10100, 100)
	page3 := append(purgeFillerVersions(10200, 29), tagged[2])
	bodies := map[string]string{
		"1": purgeVersionsBody(page1),
		"2": purgeVersionsBody(page2),
		"3": purgeVersionsBody(page3),
	}

	var pagesSeen []string
	handler := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		page := r.URL.Query().Get("page")
		pagesSeen = append(pagesSeen, page)
		body, ok := bodies[page]
		if !ok {
			return fakeGitHubResponse(http.StatusNotFound, `{"message":"unexpected page"}`), nil
		}
		return fakeGitHubResponse(http.StatusOK, body), nil
	})

	versions, endpoint, err := listAllGitHubPackageVersions(context.Background(),
		&http.Client{Transport: handler}, githubAPIBaseURL, "myorg", "myrepo", "tok")
	if err != nil {
		t.Fatalf("listAllGitHubPackageVersions: %v", err)
	}
	if len(versions) != 230 {
		t.Errorf("collected %d versions, want 230 (100 + 100 + 30)", len(versions))
	}
	if !strings.HasSuffix(endpoint, "/orgs/myorg/packages/container/myrepo") {
		t.Errorf("endpoint = %q, want the organisation endpoint", endpoint)
	}
	wantPages := []string{"1", "2", "3"}
	if !reflect.DeepEqual(pagesSeen, wantPages) {
		t.Errorf("pages requested = %v, want %v", pagesSeen, wantPages)
	}

	// Excess selection over the collected list: keep=2 of v1..v5 leaves
	// v1, v2 and v3 (the last only present because page 3 was followed).
	pagesSeen = nil
	c := newPurgeClient(t, repo, 2, handler)
	report, err := c.Purge(context.Background(), PurgeOptions{})
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if !reflect.DeepEqual(pagesSeen, wantPages) {
		t.Errorf("Purge pages requested = %v, want %v", pagesSeen, wantPages)
	}
	got := make([]int64, 0, len(report.Candidates))
	for _, cand := range report.Candidates {
		got = append(got, cand.VersionID)
	}
	if want := []int64{1, 2, 3}; !reflect.DeepEqual(got, want) {
		t.Errorf("candidate IDs = %v, want %v (the excess set)", got, want)
	}
}

// TestPurge_VersionPagerErrors surfaces a 500 on page 2 instead of silently
// returning the pages collected so far.
func TestPurge_VersionPagerErrors(t *testing.T) {
	handler := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Query().Get("page") == "2" {
			return fakeGitHubResponse(http.StatusInternalServerError, `{"message":"boom"}`), nil
		}
		// Page 1 is full, so the pager advances to page 2.
		return fakeGitHubResponse(http.StatusOK, purgeVersionsBody(purgeFillerVersions(10000, githubVersionsPerPage))), nil
	})

	_, _, err := listAllGitHubPackageVersions(context.Background(),
		&http.Client{Transport: handler}, githubAPIBaseURL, "myorg", "myrepo", "tok")
	if err == nil {
		t.Fatal("expected the page-2 500 to surface, got nil")
	}
	if !isHTTPStatus(err, http.StatusInternalServerError) {
		t.Errorf("err = %v, want the HTTP 500", err)
	}
}

// TestPurge_VersionPagerStopsAtCap serves full pages forever and expects the
// page-cap error instead of an unbounded loop, bounded by a context timeout
// in case the cap ever regresses.
func TestPurge_VersionPagerStopsAtCap(t *testing.T) {
	body := purgeVersionsBody(purgeFillerVersions(10000, githubVersionsPerPage))
	var calls int
	handler := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if err := r.Context().Err(); err != nil {
			return nil, err
		}
		calls++
		return fakeGitHubResponse(http.StatusOK, body), nil // always a full page
	})

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, _, err := listAllGitHubPackageVersions(ctx, &http.Client{Transport: handler},
		githubAPIBaseURL, "myorg", "myrepo", "tok")
	if err == nil {
		t.Fatal("expected the page-cap error, got nil")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("listing ran to the context timeout: the page cap did not stop it (%v)", err)
	}
	if !strings.Contains(err.Error(), "page cap") {
		t.Fatalf("err = %v, want the page-cap error", err)
	}
	if calls > maxGitHubVersionPages+1 {
		t.Errorf("HTTP calls = %d, want at most %d", calls, maxGitHubVersionPages+1)
	}
}
