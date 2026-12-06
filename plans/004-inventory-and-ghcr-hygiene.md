# Plan 004: Parallel inventories, bounded GitHub API reads, and idempotent GHCR deletes

> Executor: follow the steps in order. Run every **Verify** before moving on. If a
> STOP condition fires, stop and report. When done, update this plan's row in
> `plans/README.md`.
>
> Drift check first: `git diff --stat 6a72402..HEAD -- copy.go purge.go ghcr.go client.go copy_test.go purge_test.go ghcr_http_test.go list_parallel_test.go`.
> Plan 003 must be merged first: this plan uses its `githubAPIClient` helper.

## Status

- **Priority**: P2
- **Effort**: M
- **Risk**: MED — touches delete paths and a shared HTTP helper; the fail-closed inventory semantics must survive.
- **Depends on**: `plans/003-host-and-github-tls.md`
- **Category**: performance + correctness + security hardening
- **Planned at**: commit `6a72402`, 2026-12-06

## Why this matters

Five defects share one seam, the "list everything, then act" helpers:

- `inventoryCopyTags` resolves tags one at a time. It is the last serial fan-out in
  a codebase where every other listing already uses `errgroup.SetLimit(10)`. On a
  500-tag repository one inventory is ~500 round trips; `CopyTo` performs four
  (~2000), and `Delete`, `DeleteWorkspace`, retention and `Purge` each pay one.
- `CopyTo` cannot copy an empty plan: the final destination inventory uses
  `allowMissing=false`, so a destination that was never created (nothing to write)
  aborts with "repository not found".
- The GitHub Packages URL is built two ways: `PathEscape`-ed in `ghcr.go`, raw
  `fmt.Sprintf` in `purge.go`. For nested package names (`owner/repo/sub`) the two
  call sites address different paths.
- `githubRequest` decodes `resp.Body` with no limit and the pagers have no page
  cap, so a hostile or broken endpoint can grow memory or loop until the operation
  deadline.
- A GHCR fallback 404 ("no package version matching tag and digest") is returned as
  a failure while the OCI delete path maps 404 to success, so a tag that vanished
  between inventory and delete fails the whole operation.
- `Purge` lists the whole repository twice before doing any work.

## Current state

`copy.go` — the serial inventory:

```go
	inventory := make(map[string]ocispec.Descriptor, len(tags))
	for _, tag := range tags {
		desc, err := resolveCopyTag(ctx, c.repoClient.inner, tag)
		if isNotFound(err) {
			return nil, fmt.Errorf("tag %q disappeared while inventorying; refusing to continue", tag)
		}
		if err != nil {
			return nil, fmt.Errorf("resolving tag %q: %w", tag, err)
		}
		inventory[tag] = desc
	}
	return inventory, nil
```

`copy.go` — final destination inventory in `CopyTo`: `dst.inventoryCopyTags(ctx, false)`,
while the preflight uses `dst.inventoryCopyTags(ctx, true)`.

`ghcr.go` — escaped URL construction:

```go
	pkgEscaped := url.PathEscape(packageName)
	ownerEscaped := url.PathEscape(owner)
	orgBase := fmt.Sprintf("%s/orgs/%s/packages/container/%s", baseURL, ownerEscaped, pkgEscaped)
```

`purge.go` — raw construction (same package, different result):
`fmt.Sprintf("%s/orgs/%s/packages/container/%s", baseURL, owner, packageName)` and
the `users/` variant; `grep -n "packages/container" purge.go`.

`ghcr.go` — unbounded decode and pager:

```go
	if err := githubRequest(ctx, client, http.MethodGet, versionsURL.String(), token, "list package versions", http.StatusOK, &versions); err != nil {
```

with `githubRequest` ending in `return json.NewDecoder(resp.Body).Decode(decode)`.

`client.go` — `deleteDigestWithFallback`: the OCI branch returns `nil` for
`err == nil || isNotFound(err)`; the GHCR branch only special-cases `errNotGHCR`
and the 400 "last tagged version" anchor path, so a Packages API 404 surfaces as
`"GHCR API fallback failed for %q: %w"`.

`purge.go` — `rejectLiveLocks` lists tags, then `Purge` calls
`inventoryCopyTags` immediately after.

Conventions: `errgroup` with `SetLimit(10)` and `sync.Mutex` around map writes
(`groupInventoryTags`, `verifiedVersions`); errors wrapped with the tag name;
`retry`/`retryWithResult` for transient failures.

## Commands you will need

| Purpose | Command | Expected on success |
|---|---|---|
| Build | `go build ./...` | exit 0 |
| Targeted | `go test -race -count=1 -run 'Copy|Purge|GHCR|Delete|Versions' ./...` | `ok` |
| Full suite | `go test -race -count=1 -timeout 10m ./...` | `ok` |
| Vet / format | `go vet ./...` and `gofmt -l .` | no output |

## Scope

**In scope**: `copy.go` (`inventoryCopyTags`, the final inventory in `CopyTo`),
`ghcr.go` (URL helper, `githubRequest` limits, page caps, 404 classification),
`purge.go` (URL helper use, single listing, pager cap), `client.go`
(`deleteDigestWithFallback` 404 mapping), tests in `copy_test.go`,
`purge_test.go`, `ghcr_http_test.go`, `list_parallel_test.go`.

**Out of scope**: the four inventory passes in `CopyTo` themselves (a later
refactor), `verifyCopyGraph`'s per-artifact `seen` (same), retention behaviour
(plan 005), the TLS/host work (plan 003), `client.go`'s file split.

## Git workflow

Conventional commits, one per concern (`perf:`, `fix:`, `refactor:`). Branch
`advisor/004-inventory-and-ghcr-hygiene`. Do not push.

## Steps

### Step 1: Parallelize `inventoryCopyTags` without weakening fail-closed

Rewrite the loop with `errgroup` mirroring `verifiedVersions` (client.go): a
mutex around the map, `g.SetLimit(10)`, and the same two errors — a listed tag
whose `Resolve` returns not-found still aborts the whole inventory, and any other
error is wrapped with `resolving tag %q: %w`.

**Verify**: `go test -race -count=1 -run 'Copy|Delete|Purge|Retention' ./...` → pass.

### Step 2: Add the bounded-concurrency regression test

In `list_parallel_test.go`, follow `TestVerifiedVersionsBoundedAtTen`: seed 12
tags, wrap the repo in the existing gated fake, and assert the inventory observes
at most 10 concurrent `Resolve` calls and returns all 12 tags. Add a second case
with a repo that 404s one tag mid-inventory and assert the whole call errors and
returns no map.

**Verify**: `go test -race -count=1 -run 'Inventory' ./...` → pass.

### Step 3: Let `CopyTo` finish an empty plan

Change the final destination inventory to `dst.inventoryCopyTags(ctx, true)`. A
destination that disappears mid-copy still fails in `compareCopyDestination`,
which is what makes this safe.

Add `TestCopyTo_EmptyPlanCreatesNothingAndSucceeds` in `copy_test.go`: a source
repo with only lock tombstones (or no tags), a destination repo that does not
exist, expect `CopyTo` to return nil and the fake to hold no destination
artifacts.

**Verify**: `go test -race -count=1 -run 'CopyTo' ./...` → pass.

### Step 4: One escaped Packages URL builder

In `ghcr.go`:

```go
// githubPackagesURL builds a Packages API path for one package. Owner and
// package are escaped exactly once, here, so every call site addresses the same
// route for nested names.
func githubPackagesURL(baseURL, scope, owner, packageName string) string {
	return fmt.Sprintf("%s/%s/%s/packages/container/%s",
		strings.TrimRight(baseURL, "/"), scope, url.PathEscape(owner), url.PathEscape(packageName))
}
```

where `scope` is `"orgs"` or `"users"`. Use it in `ghcr.go`
(`deleteGitHubPackageVersionByTagCached`) and in `purge.go`'s
`listAllGitHubPackageVersions`, deleting the local `Sprintf`s.

**Verify**: `grep -rn "packages/container" *.go` → only the helper;
`go test -race -count=1 -run 'GHCR|Purge' ./...` → pass.

### Step 5: Bound the GitHub API reads

In `githubRequest`, wrap the body before decoding:
`json.NewDecoder(io.LimitReader(resp.Body, maxGitHubResponseBytes)).Decode(decode)`
with `const maxGitHubResponseBytes = 4 << 20` next to `githubVersionsPerPage`.
Bound `readGitHubErrorDetail`'s drain with `io.CopyN(io.Discard, r, 1<<20)` and
ignore the copy error.

Add a page cap constant, `maxGitHubVersionPages = 1000`, enforced in both pagers
(`findGitHubVersionIDCached`/`scanEndpointPages` and
`listAllGitHubPackageVersions`): return a clear error instead of looping when
exceeded.

**Verify**: `go test -race -count=1 -run GHCR ./...` → pass.

### Step 6: Test pagination and the cap

In `purge_test.go`, add `TestPurge_VersionPagerFollowsPages`: a `roundTripFunc`
serving two full pages (100 entries each) plus a short page; assert all versions
are collected and the excess set matches. Add `TestPurge_VersionPagerErrors`: a
500 on page 2 returns the error. Add a cap test that serves full pages forever
and expects the cap error rather than a hang (bound it with a context timeout).

**Verify**: `go test -race -count=1 -run 'Purge_VersionPager' ./...` → pass.

### Step 7: Map only the "version already gone" 404 to success

In `client.go` `deleteDigestWithFallback`, after the GHCR attempt, treat exactly
one 404 as success: the one whose `httpStatusErr.op ==
"no package version matching tag and digest"`. A `"list package versions"` 404
(wrong owner or endpoint) must stay an error. Implement a small predicate next to
`isGHCRDeleteBadRequest`:

```go
func isGHCRDeleteAlreadyGone(err error) bool {
	var e httpStatusErr
	return errors.As(err, &e) && e.code == http.StatusNotFound && e.op == "no package version matching tag and digest"
}
```

**Verify**: `go test -race -count=1 -run 'Delete|GHCR' ./...` → pass.

### Step 8: Test the idempotent delete

In `ghcr_http_test.go`, add `TestDelete_GHCRFallbackTagAlreadyGone`: the Packages
listing returns 200 with no matching version (so the helper reports the 404
"no package version matching tag and digest"); expect `Delete` to return nil. Add
a companion where the *listing* returns 404: expect an error.

**Verify**: `go test -race -count=1 -run 'GHCR' ./...` → pass.

### Step 9: List the repository once in `Purge`

Change `rejectLiveLocks` to accept the already-built inventory
(`map[string]ocispec.Descriptor`) instead of listing tags itself, and call it
after `inventoryCopyTags` in `Purge`. Keep the lock check *before* any deletion.

**Verify**: `grep -n "rejectLiveLocks" purge.go` → one call site, after the
inventory; `go test -race -count=1 -run Purge ./...` → pass.

## Test plan

New tests: `TestInventoryTagsParallelBounded`, `TestInventoryTagsFailsClosedOnVanishedTag`,
`TestCopyTo_EmptyPlanCreatesNothingAndSucceeds`, `TestPurge_VersionPagerFollowsPages`,
`TestPurge_VersionPagerErrors`, `TestPurge_VersionPagerStopsAtCap`,
`TestDelete_GHCRFallbackTagAlreadyGone`, `TestDelete_GHCRListingNotFound`. Patterns:
`TestVerifiedVersionsBoundedAtTen` (concurrency bound), `TestPurge_DryRunReportsCandidatesWithoutDeleting`
(roundTripFunc), `TestDelete_GHCRLastTaggedVersionPublishesUnlockAnchor` (Packages
API fake).

## Done criteria

- [ ] `inventoryCopyTags` uses `errgroup` with `SetLimit(10)` and still aborts on a vanished tag
- [ ] `CopyTo` succeeds with an empty plan; `copy.go` has no `inventoryCopyTags(ctx, false)` on the destination
- [ ] One `githubPackagesURL` helper; no raw `packages/container` `Sprintf` remains
- [ ] Body decode and error drain are limited; both pagers honour a page cap
- [ ] Only the "no package version matching tag and digest" 404 maps to success
- [ ] `Purge` performs exactly one repository listing before work (plus Packages pages)
- [ ] `go test -race -count=1 -timeout 10m ./...`, `go vet ./...`, `gofmt -l .`, `git diff --check` clean

## STOP conditions

- Parallelizing changes the order tags are recorded in a way a test depends on:
  the map has no order; if a test asserts order, it is testing the wrong thing.
- `url.PathEscape(packageName)` turns out to be wrong for nested packages (GitHub
  may expect the slash preserved). Verify against one live or documented example
  before merging; if uncertain, STOP and report instead of guessing — a wrong
  escape silently deletes nothing.
- The 404 predicate would also catch an auth failure (401/403): it must not.
- Any test starts depending on wall-clock paging: use the existing fakes.

## Maintenance notes

`CopyTo` still performs four inventories; collapsing them is the next performance
step and is deliberately not bundled. Reviewer focus: the fail-closed inventory
semantics and the single 404 predicate. If a later change adds a Packages API
call, it must use `githubPackagesURL` and `githubAPIClient`.
