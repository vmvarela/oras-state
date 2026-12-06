# Plan 003: Normalize `/v1` hosts and stop sending the GitHub token over the registry's TLS settings

> Executor: follow the steps in order. Run every **Verify** before moving on. If a
> STOP condition fires, stop and report. When done, update this plan's row in
> `plans/README.md`.
>
> Drift check first: `git diff --stat 6a72402..HEAD -- credentials.go auth.go ghcr.go purge.go credentials_test.go`.
> Re-read the cited lines if anything moved, and STOP if the shape changed.

## Status

- **Priority**: P2
- **Effort**: S
- **Risk**: LOW — smaller, additive changes; the TLS split can break corporate TLS-interception setups, which must be documented.
- **Depends on**: none; plan 004 builds on the URL helper introduced here
- **Category**: security / correctness
- **Planned at**: commit `6a72402`, 2026-12-06

## Why this matters

Two defects in the same seam — "we are talking to GHCR":

1. `normalizeRegistryHost` advertises `/v1` stripping in a comment and does not
   do it. A registry configured as `https://ghcr.io/v1/` becomes `ghcr.io/v1`, so
   every `== "ghcr.io"` branch misses: token discovery falls back to anonymous
   (fail-closed but wrong), `parseGHCRRepository` treats `v1` as the owner, and
   the caller's `CredentialFunc` is called with a host it never configured.
2. The GHCR Packages API calls reuse `repo.httpClient`, the client built from
   `Config.TLSSkipVerify`/`CAFile` for the *registry*. The call attaches
   `Authorization: Bearer <token>` and goes to `api.github.com`. With
   `TLSSkipVerify` the GitHub credential is sent to a second host with
   certificate verification off; with a private `CAFile` it inherits a trust
   pool meant for the registry.

## Current state

`credentials.go` (whole function, lines 8-18):

```go
func normalizeRegistryHost(s string) string {
	s = strings.TrimSpace(s)
	s = strings.TrimPrefix(s, "https://")
	s = strings.TrimPrefix(s, "http://")
	s = strings.TrimSuffix(s, "/")
	s = strings.ToLower(s)
	if s == "index.docker.io/v1" {
		s = "index.docker.io"
	}
	return s
}
```

`auth.go:218-221` — the comment above its caller:

```go
	// Normalize the host (lowercase, strip scheme//v1 suffixes) so token
	// selection, the GHCR delete fallback, and credential matching all agree
	// even when the user configures "GHCR.IO" or "https://ghcr.io".
	registry = normalizeRegistryHost(registry)
```

`ghcr.go:105-110` — the Packages API transport:

```go
	client := repo.httpClient
	if client == nil {
		client = &http.Client{}
	}
```

`purge.go` obtains its GitHub client the same way: `grep -n "httpClient" purge.go`.
The token is attached at `ghcr.go`, in `githubRequest`:
`req.Header.Set("Authorization", "Bearer "+token)`. `auth.go` builds that client
in `BuildHTTPClient(skipVerify, caFile)`, which clones `http.DefaultTransport`
and sets `TLSClientConfig.InsecureSkipVerify` / `RootCAs`.

## Commands you will need

| Purpose | Command | Expected on success |
|---|---|---|
| Build | `go build ./...` | exit 0 |
| Targeted | `go test -race -count=1 -run 'Normalize|GHCR|Purge' ./...` | `ok` |
| Full suite | `go test -race -count=1 -timeout 10m ./...` | `ok` |
| Vet / format | `go vet ./...` and `gofmt -l .` | no output |

## Scope

**In scope**: `credentials.go` (`normalizeRegistryHost`), `auth.go` (the comment
and `Config.TLSSkipVerify`/`CAFile` docs), `ghcr.go` and `purge.go` (client
acquisition for GitHub API calls), `credentials_test.go`.

**Out of scope**: `README` beyond the one config note below; the OCI client's own
TLS behaviour; credential *discovery* order; retry policy; the escaping/limit
cleanup (plan 004).

## Git workflow

Conventional commits; two commits (host normalization, TLS isolation). Branch
`advisor/003-host-normalization`. Do not push.

## Steps

### Step 1: Strip a trailing `/v1` from the host

In `normalizeRegistryHost`, after the trailing-slash trim and before lowercasing,
strip exactly one `/v1` suffix. It is a host-suffix rule, mirroring the existing
`index.docker.io/v1` case; it must never touch a repository path or a port.

```go
	s = strings.TrimSuffix(s, "/")
	s = strings.TrimSuffix(s, "/v1")
	s = strings.ToLower(s)
	if s == "index.docker.io" {
		s = "index.docker.io"
	}
```

Keep the docker special case *behaviour* identical (after stripping `/v1`,
`index.docker.io/v1` already becomes `index.docker.io`); if the now-redundant
branch reads oddly, leave it — it documents intent.

**Verify**: `go build ./...` → exit 0.

### Step 2: Test the normalization table

In `credentials_test.go` (create if absent, package `orasstate`), table-driven:

| input | want |
|---|---|
| `https://ghcr.io/v1/` | `ghcr.io` |
| `GHCR.IO` | `ghcr.io` |
| `ghcr.io/` | `ghcr.io` |
| `registry.example.com:5000` | `registry.example.com:5000` |
| `https://index.docker.io/v1/` | `index.docker.io` |
| `  http://Zot.Example:5000/v1  ` | `zot.example:5000` |

**Verify**: `go test -race -count=1 -run Normalize ./...` → pass.

### Step 3: Give the GitHub API its own transport

Add one helper in `ghcr.go` and use it in both call sites:

```go
// githubAPIClient returns the client used for api.github.com calls. It must not
// inherit the registry's TLS overrides: the GitHub bearer token travels on it.
func githubAPIClient() *http.Client {
	return &http.Client{}
}
```

Replace, in `tryDeleteGHCRTagCached` (`ghcr.go`) and in the function in
`purge.go` that currently assigns `repo.httpClient`, the client acquisition with
`client := githubAPIClient()`.

Do not delete `repo.httpClient`: the OCI path still uses it.

**Verify**: `grep -rn "httpClient" ghcr.go purge.go` → no production assignment
to a GitHub call remains; `go build ./...` → exit 0.

### Step 4: Document the consequence

In `auth.go`, `Config.TLSSkipVerify` and `Config.CAFile` doc comments, add one
sentence: these settings apply to registry traffic only, never to
`api.github.com`; an egress proxy that intercepts TLS must therefore trust its
own CA through the system pool for GitHub Packages calls (`HTTP(S)_PROXY` still
applies, Go's default transport honours it).

**Verify**: `go doc . Config` → the sentence appears.

### Step 5: Test the isolation

In `ghcr_test.go`, add a test asserting the client returned by
`githubAPIClient()` is not the registry client and has no `TLSClientConfig`:

```go
c := githubAPIClient()
tr, ok := c.Transport.(*http.Transport)
if ok && tr.TLSClientConfig != nil && tr.TLSClientConfig.InsecureSkipVerify {
	t.Fatal("github api client must not inherit InsecureSkipVerify")
}
```

**Verify**: `go test -race -count=1 -run 'GHCR|Purge' ./...` → pass.

## Test plan

`credentials_test.go` table above; `ghcr_test.go` isolation test. Structural
pattern for HTTP-level GHCR tests: `TestDelete_GHCRFallbackCallsPackagesAPI`
(existing, in `ghcr_http_test.go`), which already drives the Packages API through
`httptest`.

## Done criteria

- [ ] `https://ghcr.io/v1/` normalizes to `ghcr.io`; the table test passes
- [ ] No production GitHub API call uses `repo.httpClient`
- [ ] `Config` docs state the TLS scope limitation
- [ ] `go test -race -count=1 -timeout 10m ./...`, `go vet ./...`, `gofmt -l .`, `git diff --check` clean

## STOP conditions

- Some caller passes a *custom* `Config.HTTPClient` expecting the GitHub API to
  use it (proxy support). If so, do not silently drop it: report the conflict and
  propose an explicit `GitHubHTTPClient` field as a separate plan.
- Stripping `/v1` would change a test that encodes the old value: read it before
  editing; if the test asserts `ghcr.io/v1`, it was written against the bug.
- A repository path legitimately ends in `/v1` in a test fixture: the strip must
  apply to the host only; if the code path makes that ambiguous, STOP.

## Maintenance notes

Plan 004 adds `githubPackagesURL` and reads bodies with a limit; keep it built on
this helper. Reviewer focus: the client split is the security-relevant hunk —
confirm no request that carries a credential uses the registry transport.
