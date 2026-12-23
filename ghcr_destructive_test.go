package orasstate

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

func newDisposableGHCRClient(t *testing.T, ctx context.Context, token string) (*Client, []byte) {
	t.Helper()
	name := "oras-state-ci-destructive-" + strings.ToLower(rand.Text())
	endpoint := githubPackagesURL(githubAPIBaseURL, "users", "vmvarela", name)
	api := &http.Client{Timeout: 30 * time.Second}
	if err := githubRequest(ctx, api, http.MethodGet, endpoint, token, "check unused package", http.StatusNotFound, nil); err != nil {
		t.Fatalf("refusing to use package %s: %v", name, err)
	}
	c, err := NewClient(ghcrAddr, "vmvarela/"+name, Config{Token: token, MaxVersions: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("disposable package: ghcr.io/vmvarela/%s", name)
	anchor := ghcrPutFixture(t, ctx, c, "anchor", 1)
	t.Cleanup(func() {
		if err := githubRequest(context.Background(), api, http.MethodDelete, endpoint, token, "delete disposable package", http.StatusNoContent, nil); err != nil {
			t.Errorf("cleanup %s: %v", name, err)
		}
	})
	return c, anchor
}

func ghcrPutFixture(t *testing.T, ctx context.Context, c *Client, workspace string, serial int) []byte {
	t.Helper()
	data := []byte(fmt.Sprintf(`{"version":4,"serial":%d,"fixture":%q}`, serial, workspace))
	if err := c.Put(ctx, workspace, data); err != nil {
		t.Fatal(err)
	}
	return data
}

func ghcrAssertState(t *testing.T, ctx context.Context, c *Client, workspace string, want []byte, versions ...int) {
	t.Helper()
	got, err := c.Get(ctx, workspace)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("Get(%q) = %q, %v; want %q", workspace, got, err, want)
	}
	history, err := c.ListVersions(ctx, workspace)
	if err != nil {
		t.Fatal(err)
	}
	var numbers []int
	for _, v := range history {
		numbers = append(numbers, v.Version)
	}
	if !slices.Equal(numbers, versions) {
		t.Fatalf("%s history = %v; want %v", workspace, numbers, versions)
	}
}

func TestGHCRDestructive(t *testing.T) {
	token := requireGHCRTest(t)
	t.Run("DeleteWorkspace", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
		defer cancel()
		c, anchor := newDisposableGHCRClient(t, ctx, token)
		ghcrPutFixture(t, ctx, c, "victim", 1)
		latest := ghcrPutFixture(t, ctx, c, "victim", 2)
		ghcrAssertState(t, ctx, c, "victim", latest, 1, 2)
		id, err := c.Lock(ctx, "victim", LockInfo{ID: "test-lock"})
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Unlock(ctx, "victim", id); err != nil {
			t.Fatal(err)
		}
		if err := c.DeleteWorkspace(ctx, "victim"); err != nil {
			t.Fatal(err)
		}
		ghcrAssertState(t, ctx, c, "victim", nil)
		ghcrAssertState(t, ctx, c, "anchor", anchor, 1)
		if err := c.DeleteWorkspace(ctx, "anchor"); err != nil {
			t.Fatal(err)
		}
		ghcrAssertState(t, ctx, c, "anchor", nil)
		if names, err := c.List(ctx); err != nil || len(names) != 0 {
			t.Fatalf("List = %v, %v; want no workspaces", names, err)
		}
	})

	t.Run("Purge", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
		defer cancel()
		c, anchor := newDisposableGHCRClient(t, ctx, token)
		ghcrPutFixture(t, ctx, c, "history", 1)
		ghcrPutFixture(t, ctx, c, "history", 2)
		latest := ghcrPutFixture(t, ctx, c, "history", 3)
		ghcrAssertState(t, ctx, c, "history", latest, 1, 2, 3)

		id, err := c.Lock(ctx, "history", LockInfo{ID: "test-lock"})
		if err != nil {
			t.Fatal(err)
		}
		if report, err := c.Purge(ctx, PurgeOptions{Apply: true, KeepPerWorkspace: 1}); err == nil || !strings.Contains(err.Error(), "live lock") || len(report.Deleted) != 0 {
			t.Fatalf("Purge with lock = %+v, %v; want refusal before deletion", report, err)
		}
		if err := c.Unlock(ctx, "history", id); err != nil {
			t.Fatal(err)
		}

		opts := PurgeOptions{KeepPerWorkspace: 1}
		var dry PurgeReport
		deadline := time.Now().Add(20 * time.Second)
		for {
			dry, err = c.Purge(ctx, opts)
			if err != nil {
				t.Fatal(err)
			}
			if len(dry.Candidates) >= 2 || time.Now().After(deadline) {
				break
			}
			time.Sleep(time.Second)
		}
		if len(dry.Candidates) != 2 || len(dry.Deleted) != 0 || dry.KeptTagged < 1 {
			t.Fatalf("dry run = %+v; want two history candidates and retained tags", dry)
		}
		wc := newWorkspaceClient(c, "history")
		for _, version := range []int{1, 2} {
			if !slices.ContainsFunc(dry.Candidates, func(candidate PurgeCandidate) bool {
				return slices.Contains(candidate.Tags, wc.versionTagFor(version))
			}) {
				t.Fatalf("dry run did not select history version %d: %+v", version, dry)
			}
		}
		ghcrAssertState(t, ctx, c, "history", latest, 1, 2, 3)
		opts.Apply = true
		applied, err := c.Purge(ctx, opts)
		if err != nil {
			t.Fatal(err)
		}
		if len(applied.Deleted) != 2 {
			t.Fatalf("apply = %+v; want two deletions", applied)
		}
		for _, candidate := range dry.Candidates {
			if !slices.ContainsFunc(applied.Deleted, func(deleted PurgeCandidate) bool {
				return deleted.VersionID == candidate.VersionID && deleted.Digest == candidate.Digest
			}) {
				t.Fatalf("dry-run candidate %s was not deleted", candidate.Digest)
			}
		}
		ghcrAssertState(t, ctx, c, "history", latest, 3)
		ghcrAssertState(t, ctx, c, "anchor", anchor, 1)
	})
}
