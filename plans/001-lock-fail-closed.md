# Plan 001: Make the lock family fail closed when a lock manifest is unreadable

> Executor: follow the steps in order. Run every **Verify** before moving on. If a
> STOP condition fires, stop and report. When done, update this plan's row in
> `plans/README.md`.
>
> Drift check first: `git diff --stat 6a72402..HEAD -- client.go workspace.go client_test.go lock_stability_test.go`.
> Empty output means the excerpts below match live code. Any difference: re-read the
> cited lines and STOP if the shape changed.

## Status

- **Priority**: P1
- **Effort**: S
- **Risk**: MED — a caller that relied on the lenient path now gets an error; that is the point, and it needs a release note.
- **Depends on**: none
- **Category**: correctness (locking)
- **Planned at**: commit `6a72402`, 2026-12-06

## Why this matters

`Get`, `GetVersion` and `Put` distinguish "the tag does not exist" from "the tag
exists but its manifest bytes are missing" and fail closed on the second. The
lock family does not: `lock`, `verifyLock`, `unlock` and the workspace identity
preflight all treat `isNotFound(err)` as absence, and `missingContentError`
satisfies `isNotFound`. A single transient 404 on a manifest GET — the exact
failure the code already documents for GHCR lock acquisition
(`client.go`, comment above `tagPrePushNotFoundRetry`: "intermittent
digest-not-found errors have been observed during initial GHCR lock
acquisition") — lets `Lock` publish generation 1 over a rival's live lock, and
lets `Unlock` report success while the workspace stays locked. That is the only
place in the library where the fail-closed policy is inverted, and it breaks the
one guarantee the cooperative locking model still offers.

## Current state

`isMissingContent` reports an error that wraps `missingContentError`; a manifest
GET that 404s after the tag resolved produces it. The repository idiom for
"genuinely absent" is `isNotFound(err) && !isMissingContent(err)`, used at
`history.go:126` and `client.go:529`.

`client.go` — `lock()`, reading the current lock tag:

```go
	var currentGen *lockManifestData
	lockM, lockDesc, err := wc.fetchManifestWithDesc(ctx, wc.lockTag)
	if err != nil && !isNotFound(err) {
		return "", fmt.Errorf("failed to read current lock state: %w", err)
	}
	if err == nil {
```

`client.go` — `verifyLock()`:

```go
	fm, _, err := wc.fetchManifestWithDesc(ctx, wc.lockTag)
	if err != nil {
		if isNotFound(err) {
			return fmt.Errorf("lock for %q no longer exists", wc.lockTag)
		}
		return fmt.Errorf("failed to verify lock: %w", err)
	}
```

`client.go` — `unlock()`:

```go
	fm, desc, err := wc.fetchManifestWithDesc(ctx, wc.lockTag)
	if err != nil {
		if isNotFound(err) {
			return nil
		}
		return err
	}
```

`workspace.go` — identity fan-out in `checkWorkspace`:

```go
			name, manifest, err := workspaceIdentityFromTag(gctx, wc.client.repoClient, tag)
			if isNotFound(err) {
				// Concurrent deletion: no object remains to inspect.
				return nil
			}
```

Conventions: same-package helpers, `fmt.Errorf("...: %w", err)` wrapping, no new
dependency, `gofmt` clean. Exemplar of the intended predicate:
`client.go` `put` preflight — `if !isNotFound(err) || isMissingContent(err)`.

## Commands you will need

| Purpose | Command | Expected on success |
|---|---|---|
| Unit only | `go test -race -count=1 -run 'Lock|Unlock|Marker|Workspace' ./...` | `ok  github.com/vmvarela/oras-state` |
| Full suite | `go test -race -count=1 -timeout 10m ./...` | `ok`, no failures |
| Vet | `go vet ./...` | no output, exit 0 |
| Format | `gofmt -l .` | no output |
| Whitespace | `git diff --check` | no output |

## Scope

**In scope**: `client.go` (`lock`, `verifyLock`, `unlock`), `workspace.go`
(`checkWorkspace` identity goroutine), tests.

**Out of scope**: `Delete`/`DeleteWorkspace`/retention alias rules; the
`missingContentError` type and `isNotFound`/`isMissingContent` helpers; retry
policy; the `Close` lifecycle (plan 005).

## Git workflow

Conventional commits, matching `git log` (`fix:`, `perf:`, `docs:`). Branch
`advisor/001-lock-fail-closed`. Do not push or open a PR unless told.

## Steps

### Step 1: `lock()` treats missing content as an error

In `client.go` `lock()`, replace the guard so only a genuinely absent tag is
accepted as "no current lock":

```go
	lockM, lockDesc, err := wc.fetchManifestWithDesc(ctx, wc.lockTag)
	if err != nil {
		if !isNotFound(err) || isMissingContent(err) {
			return "", fmt.Errorf("failed to read current lock state: %w", err)
		}
	}
```

**Verify**: `go build ./...` → exit 0.

### Step 2: `verifyLock()` distinguishes corrupt from absent

Keep the "no longer exists" message for a real 404; report missing content as a
verification failure:

```go
	fm, _, err := wc.fetchManifestWithDesc(ctx, wc.lockTag)
	if err != nil {
		if isNotFound(err) && !isMissingContent(err) {
			return fmt.Errorf("lock for %q no longer exists", wc.lockTag)
		}
		return fmt.Errorf("failed to verify lock: %w", err)
	}
```

**Verify**: `go build ./...` → exit 0.

### Step 3: `unlock()` stops reporting success over an unreadable lock

`Unlock` documents "Returns nil if no lock exists". That contract is about a
genuinely absent tag, so keep it and let missing content surface:

```go
	fm, desc, err := wc.fetchManifestWithDesc(ctx, wc.lockTag)
	if err != nil {
		if isNotFound(err) && !isMissingContent(err) {
			return nil
		}
		return err
	}
```

**Verify**: `go build ./...` → exit 0.

### Step 4: `checkWorkspace` stops swallowing unreadable identity manifests

Same predicate in `workspace.go`:

```go
			if isNotFound(err) && !isMissingContent(err) {
				// Concurrent deletion: no object remains to inspect.
				return nil
			}
```

**Verify**: `go build ./...` → exit 0.

## Test plan

Add to `client_test.go` and `lock_stability_test.go`. Structural patterns:
`TestRemoteClient_LockTTL_ClearsStaleLock` (client_test.go) for a seeded lock
tag, and the `missingRefRepo`/`tagWithoutBlob` helpers already used to make a tag
resolve while its blob is absent (`list_parallel_test.go` uses
`tagWithoutBlob`).

Cases:

1. `TestLock_UnreadableLockFailsClosed` — seed a lock manifest via `Lock`, drop
   its blob with `tagWithoutBlob`, call `Lock` with a new ID: expect an error
   mentioning the lock tag, the tag to still resolve to the original digest, and
   no generation bump.
2. `TestUnlock_UnreadableLockIsNotSuccess` — same setup, call `Unlock` with the
   original ID: expect a non-nil error, and the tag still present.
3. `TestVerifyLock_UnreadableLockIsNotAbsence` — expect an error that is *not*
   `"no longer exists"`.
4. `TestWorkspaceCheck_UnreadableStateTagFailsClosed` — drop the state
   manifest's blob, call any operation that runs `checkWorkspace` (for example
   `Get`), expect an error rather than an empty observation.
5. Keep `TestUnlock_NoLockIsNil` (add it if absent) proving a missing tag still
   returns nil, so the step-3 change does not over-tighten the contract.

**Verify**: `go test -race -count=1 -run 'Lock|Unlock|Workspace' ./...` → all
pass; then the full suite.

## Done criteria

- [ ] `go test -race -count=1 -timeout 10m ./...` passes
- [ ] `go vet ./...` exits 0
- [ ] `gofmt -l .` is empty
- [ ] `git diff --check` is empty
- [ ] The four call sites use `isNotFound(err) && !isMissingContent(err)` (grep it)
- [ ] A plain 404 still yields nil from `Unlock` and "no longer exists" from `VerifyLock`

## STOP conditions

- `fetchManifestWithDesc` no longer wraps a fetch 404 into `missingContentError`
  for a resolved tag: re-read `fetchDecodedManifest` and STOP; the whole premise
  is that the wrap exists.
- Any existing test asserts that `Lock` succeeds or `Unlock` returns nil while a
  lock manifest blob is missing. That test encodes the bug: report it instead of
  editing it silently.
- A fix here would require changing `isNotFound` (used by ~20 call sites): STOP,
  that is a different plan.

## Maintenance notes

`Lock` still cannot fence (`ErrMutableTagMoved`, generation read-back, stability
window). This plan only stops the library from *pretending* an unreadable lock is
absent. Release-note it: `Unlock` and `VerifyLock` can now return errors where
they previously succeeded, and `Lock` can now refuse. Pairs with plan 005 (the
`Close` lifecycle) because both touch shutdown/lock behaviour.
