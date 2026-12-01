package orasstate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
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
					message = "verification incomplete while listing"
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
