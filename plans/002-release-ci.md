# Plan 002: Unblock releases and make CI catch formatting and coverage regressions

> Executor: follow the steps in order. Run every **Verify** before moving on. If a
> STOP condition fires, stop and report. When done, update this plan's row in
> `plans/README.md`.
>
> Drift check first: `git diff --stat 6a72402..HEAD -- VERSION auth.go auth_test.go .github/workflows/release.yml .github/workflows/test.yml`.
> Empty output means the excerpts below match live code, otherwise re-read and STOP
> if the shape changed.

## Status

- **Priority**: P1
- **Effort**: S
- **Risk**: LOW — metadata, one runtime lookup and CI steps; no engine behaviour change.
- **Depends on**: none (may run alongside plan 001)
- **Category**: DX / release engineering
- **Planned at**: commit `6a72402`, 2026-12-06

## Why this matters

The release workflow is not merely stale, it is broken: it fails hard before
tagging. `VERSION` still says `0.5.1`, the `v0.5.1` tag exists, and the workflow
aborts with `Tag v0.5.1 already exists` whenever it runs without an explicit
`version` input. Every release since is a manual dispatch that leaves `VERSION`
further behind. Separately, released consumers send `User-Agent:
oras-state/dev`, because the library is never stamped with `-ldflags` and the
value cannot be set for a library at all — only the consumer's build could, and
nobody does. Finally CI runs `go vet` but not `gofmt`, and reports no coverage,
so a formatting drift or a coverage collapse in the destructive paths is
invisible in review.

## Current state

`VERSION` (whole file, line 1): `0.5.1`. Remote tags reach `v0.6.1`.

`.github/workflows/release.yml:42-65` — the version step:

```yaml
      - name: Resolve and validate version
        id: version
        shell: bash
        env:
          INPUT_VERSION: ${{ inputs.version }}
        run: |
          VERSION="${INPUT_VERSION:-}"
          if [[ -z "$VERSION" ]]; then
            VERSION="$(tr -d '[:space:]' < VERSION)"
          fi
          ...
          TAG="v$VERSION"
          if git rev-parse "$TAG" >/dev/null 2>&1; then
            echo "::error::Tag $TAG already exists."
            exit 1
          fi
```

`.github/workflows/test.yml:30` — unit job: `- run: go test -race -count=1 -timeout 10m ./...`.
`test.yml:32-47` — lint job: `go mod tidy`, a tidy check, `go vet ./...`.

`auth.go:56-67`:

```go
// Version is the library version, set at build time via -ldflags
// (e.g. -X 'github.com/vmvarela/oras-state.Version=1.0.0').
// Defaults to "dev" for development builds.
var Version = "dev"

// userAgent returns the User-Agent string for HTTP requests.
func userAgent(configured ...string) string {
	if len(configured) > 0 && configured[0] != "" {
		return configured[0]
	}
	return "oras-state/" + Version
}
```

Module path is `github.com/vmvarela/oras-state` (go.mod). There is no
`-ldflags` anywhere under `.github/` except gosec's own build in
`security.yml`. Conventional-commit history: `fix:`, `perf:`, `docs:`.

## Commands you will need

| Purpose | Command | Expected on success |
|---|---|---|
| Tags on remote | `git ls-remote --tags origin 'refs/tags/v*'` | list; confirm the chosen version is absent |
| Build | `go build ./...` | exit 0 |
| Unit | `go test -race -count=1 -run 'UserAgent|Transport' ./...` | `ok` |
| Full suite | `go test -race -count=1 -timeout 10m ./...` | `ok` |
| Vet | `go vet ./...` | no output |
| Format | `gofmt -l .` | no output |

## Scope

**In scope**: `VERSION`, `auth.go` (default version resolution and its test),
`.github/workflows/release.yml` (pass the resolved version to the test/build
step), `.github/workflows/test.yml` (gofmt gate, coverage report).

**Out of scope**: adding `staticcheck`/`golangci-lint` (new tool dependency and a
likely backlog; record as a follow-up), `CHANGELOG.md`, `CONTRIBUTING.md`,
`AGENTS.md`, cutting the release itself, changing the module path.

## Git workflow

Conventional commits. Branch `advisor/002-release-ci`. One commit for the
version/UA fix, one for CI. Do not push, tag, or publish.

## Steps

### Step 1: Choose and set the next version

Run `git ls-remote --tags origin 'refs/tags/v*'`. The value must not be an
existing tag; `0.6.2` is the intended next patch (the change set includes
behaviour changes from plan 001 that deserve a release note, but not a break).
Write `0.6.2` as the single line in `VERSION` (newline at end).

Never "sync `VERSION` to the latest tag": `v0.5.1` and `v0.6.1` both exist, and
that keeps the workflow failing at its gate.

**Verify**: `git ls-remote --tags origin 'refs/tags/v0.6.2'` → no output;
`tr -d '[:space:]' < VERSION` → `0.6.2`.

### Step 2: Derive the default User-Agent from the consumer's build info

Add to `auth.go` (import `runtime/debug`):

```go
// modulePath is this module's import path, used to find the version the
// consumer's build resolved for it.
const modulePath = "github.com/vmvarela/oras-state"

// moduleVersion reports the version this package was built into. A library
// cannot be stamped by its own CI, so the consumer's build info is the only
// reliable source; Version remains the explicit override.
func moduleVersion() string {
	if Version != "" && Version != "dev" {
		return Version
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		if info.Main.Path == modulePath && info.Main.Version != "" && info.Main.Version != "(devel)" {
			return info.Main.Version
		}
		for _, dep := range info.Deps {
			if dep.Path == modulePath {
				return dep.Version
			}
		}
	}
	return Version
}
```

and change the default branch of `userAgent` to `return "oras-state/" + moduleVersion()`.

**Verify**: `go build ./...` → exit 0.

### Step 3: Add the test for the default and the override

In `auth_test.go` (create it if absent; same package `orasstate`):

- `TestUserAgent_ExplicitOverrideWins`: `userAgent("custom/1")` → `custom/1`.
- `TestUserAgent_DefaultsToModuleVersion`: save `Version`, set it to `"9.9.9"`,
  `defer` restore; expect `oras-state/9.9.9`.
- `TestUserAgent_NeverEmpty`: with `Version = "dev"` expect a value with the
  `oras-state/` prefix and a non-empty suffix (covers the `(devel)` path).

**Verify**: `go test -race -count=1 -run UserAgent ./...` → pass.

### Step 4: Add the gofmt gate and a coverage report to CI

In `.github/workflows/test.yml`, inside the existing `lint` job after the tidy
check:

```yaml
      - name: Check formatting
        run: |
          unformatted="$(gofmt -l .)"
          if [[ -n "$unformatted" ]]; then
            echo "$unformatted"
            exit 1
          fi
```

In the `unit-tests` job, replace the test step with a coverprofile run plus a
summary line (no upload service, no new dependency):

```yaml
      - run: go test -race -count=1 -timeout 10m -coverprofile=coverage.out ./...
      - name: Coverage summary
        run: go tool cover -func=coverage.out | tail -n 1
```

Leave `go vet ./...` where it is.

**Verify**: `gofmt -l .` locally → no output; `go test -race -count=1 -coverprofile=/tmp/c.out ./...` locally → `ok` and `go tool cover -func=/tmp/c.out | tail -1` prints a total.

### Step 5: Make the release workflow's verify step use the resolved version

Optional but cheap: in `.github/workflows/release.yml`, pass the version into the
verify step so a test that needs it can see it:

```yaml
      - name: Verify
        env:
          VERSION: ${{ steps.version.outputs.version }}
        run: |
          go test -race -count=1 -timeout 10m ./...
          go vet ./...
```

Do not add `-ldflags`: it would stamp only the test binaries, not consumers.

**Verify**: `python3 -c "import yaml,sys; yaml.safe_load(open('.github/workflows/release.yml'))"` → exit 0 (or any YAML parse check available).

## Test plan

`auth_test.go`, three cases above; the only behaviour worth pinning is "explicit
override wins" and "never an empty suffix". There is no way to fake
`debug.ReadBuildInfo` without dependency injection, so do not add one.

## Done criteria

- [ ] `VERSION` is exactly one valid semver with no trailing spaces, and its tag does not exist remotely
- [ ] `auth.go` has `modulePath`/`moduleVersion` and `userAgent` uses it
- [ ] `auth_test.go` covers override, stamped version, and the `dev` fallback
- [ ] `test.yml` fails on unformatted files and prints a coverage total
- [ ] `go test -race -count=1 -timeout 10m ./...`, `go vet ./...`, `gofmt -l .`, `git diff --check` all clean
- [ ] Workflow YAML files parse

## STOP conditions

- `git ls-remote` shows the chosen version already tagged: pick the next patch and record why in the commit message.
- A workflow step needs a repository secret you do not have: stop; never invent one.
- The repo's Go version cannot run `go tool cover` (it can; this is a sanity reminder only): stop and report.

## Maintenance notes

Coverage is printed, not enforced; adding a threshold is a later decision once a
baseline exists. `staticcheck` is deliberately not added here: it needs a tool
install step and would fail on day one. The `VERSION`/tag split (dispatch input
vs file) remains; the durable fix is for the release job to also update
`VERSION` in a follow-up commit — out of scope here, note it in the PR.
