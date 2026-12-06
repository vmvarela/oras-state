# Plan 005: Make `Close` safe against a concurrent `Put` and stop retention from lapsing silently

> Executor: follow the steps in order. Run every **Verify** before moving on. If a
> STOP condition fires, stop and report. When done, update this plan's row in
> `plans/README.md`.
>
> Drift check first: `git diff --stat 6a72402..HEAD -- client.go auth.go client_test.go`.
> Re-read the cited lines if they moved, and STOP if the shape changed.

## Status

- **Priority**: P2
- **Effort**: S
- **Risk**: LOW — one mutex and log levels; `Put` keeps returning nil when retention is skipped.
- **Depends on**: none (independent of plans 001-004)
- **Category**: concurrency / observability
- **Planned at**: commit `6a72402`, 2026-12-06

## Why this matters

`Close()` is `retentionWg.Wait()` with no closed state. `Put` calls
`retentionWg.Add(1)` from whatever goroutine the caller uses. If a program does
the documented thing — `defer client.Close()` while a `Put` may still be running
— Go raises `sync: WaitGroup misuse: Add called concurrently with Wait` and the
process panics from inside the library. A naive "check a bool, then Add" fix
reproduces the same panic; the check and the Add must be serialized against
`Wait`.

Separately, two paths drop retention silently: when the semaphore is full the
code logs at `Debug` and returns, and when the detached 30-second budget expires
it only logs a warning. With three concurrent `Put`s — not a large repository —
`MaxVersions` stops applying and nothing in the logs at normal verbosity says so.

## Current state

`auth.go` — `Client`:

```go
type Client struct {
	repoClient   *orasRepositoryClient
	config       Config
	retentionSem chan struct{}
	retentionWg  sync.WaitGroup
}
```

`client.go` — `Close`:

```go
// Close waits for all in-flight background retention work to finish.
// It is safe to call multiple times. Consumers should prefer Close over
// depending on retention implementation details.
func (c *Client) Close() error {
	c.retentionWg.Wait()
	return nil
}
```

`client.go` — the spawn decision in `put`:

```go
	wc.client.retentionWg.Add(1)
	select {
	case sem <- struct{}{}:
		go func() { // #nosec G118 -- ...
			defer wc.client.retentionWg.Done()
			...
		}()
	default:
		wc.client.retentionWg.Done()
		slog.Debug("async retention skipped: too many pending cleanups")
	}
```

Inside the goroutine: `context.WithTimeout(context.Background(), 30*time.Second)`,
`verifiedVersions`, then `enforceVersionRetention`, failures via `slog.Warn`.

Existing tests to follow: `TestAsyncRetentionNotBlocking` and
`TestRetentionCompleteAfterWait` (client_test.go), which drive
`retentionSem`/`retentionWg` directly.

## Commands you will need

| Purpose | Command | Expected on success |
|---|---|---|
| Build | `go build ./...` | exit 0 |
| Race, targeted | `go test -race -count=1 -run 'Retention|Close' ./...` | `ok` |
| Full suite | `go test -race -count=1 -timeout 10m ./...` | `ok` |
| Vet / format | `go vet ./...` and `gofmt -l .` | no output |

## Scope

**In scope**: `auth.go` (`Client` fields), `client.go` (`put` spawn block,
`Close`), `client_test.go`.

**Out of scope**: retention selection logic and its 30-second budget value
(plan for another day), the deprecated `WaitForRetention` semantics (keep it
working; it may share the guard), GHCR's retention opt-out, and any change to
`Delete`/`Copy` paths.

## Git workflow

Conventional commit `fix: make Close safe against a concurrent Put`. Branch
`advisor/005-close-lifecycle`. Do not push.

## Steps

### Step 1: Add a closed flag guarded by a mutex

In `auth.go`, extend `Client`:

```go
	// retentionMu guards closed and serializes retentionWg.Add against Close's
	// Wait: Add after Wait has returned panics, and a plain bool check cannot
	// close that window.
	retentionMu sync.Mutex
	closed      bool
```

**Verify**: `go build ./...` → exit 0.

### Step 2: Take the spawn decision under the mutex

In `put`, replace the bare `Add` with a guarded block; when the client is closed,
skip retention and keep returning nil:

```go
	wc.client.retentionMu.Lock()
	if wc.client.closed {
		wc.client.retentionMu.Unlock()
		return nil
	}
	wc.client.retentionWg.Add(1)
	wc.client.retentionMu.Unlock()
```

Leave the following `select` unchanged except the default branch log level
(step 4).

**Verify**: `go build ./...` → exit 0.

### Step 3: Mark closed before waiting

```go
func (c *Client) Close() error {
	c.retentionMu.Lock()
	c.closed = true
	c.retentionMu.Unlock()
	c.retentionWg.Wait()
	return nil
}
```

Because every `Add` and the `closed` transition are serialized by the same
mutex, no `Add` can happen after `closed` is set, so `Wait` cannot race an `Add`.
Keep `Close` callable repeatedly and with zero retention work ever spawned.

**Verify**: `go build ./...` → exit 0.

### Step 4: Make the skip visible

Change the default branch's `slog.Debug` to `slog.Warn` with the workspace and
the fact that `MaxVersions` is not being enforced for this write:

```go
	default:
		wc.client.retentionWg.Done()
		slog.Warn("async retention skipped: too many cleanups in flight; history retention was not enforced for this write",
			"workspace", wc.stateID, "tag", wc.stateTag)
	}
```

Do not retry, and do not block the caller: the contract is best-effort.

**Verify**: `grep -n "retention skipped" client.go` → a single `slog.Warn`.

### Step 5: Tests

In `client_test.go`:

1. `TestClose_ConcurrentWithPutDoesNotPanic` — start 50 goroutines calling `c.Put`
   in a loop while another goroutine calls `c.Close()`; run under `-race`; expect
   no panic and no test failure. Keep it short (a bounded number of iterations,
   no sleeps beyond the existing synctest patterns).
2. `TestClose_IsIdempotent` — call `Close` twice, expect nil both times.
3. `TestClose_WithNoRetentionRun` — a client that never called `Put`; `Close`
   returns nil immediately.
4. `TestPut_AfterCloseSkipsRetentionButSucceeds` — `Close`, then `Put` with
   `MaxVersions > 0`: expect nil error and no goroutine started (assert via
   `retentionWg` counter being zero through the existing test accessors).

**Verify**: `go test -race -count=1 -run 'Close|Retention' ./...` → pass.

## Test plan

Four cases above; pattern `TestAsyncRetentionNotBlocking` for driving the
semaphore, `TestWaitForRetentionIsIdempotent` for repeated-close behaviour.

## Done criteria

- [ ] `Client` has `retentionMu`/`closed`; `Add` and the `closed` transition are both under the mutex
- [ ] `Close` sets `closed` before `Wait`, returns nil, and is safe to call repeatedly
- [ ] A `Put` after `Close` returns nil and starts no goroutine
- [ ] Semaphore-skip logs at `Warn` with workspace and tag
- [ ] `go test -race -count=1 -timeout 10m ./...`, `go vet ./...`, `gofmt -l .`, `git diff --check` clean

## STOP conditions

- `Put` does not return before retention completes (it must stay asynchronous): if
  the fix would make it wait, STOP.
- `WaitForRetention` is called by tests that also expect `Add` to keep working
  after it; if so, give `WaitForRetention` the same closed semantics only if the
  tests allow it, otherwise leave it and report the conflict.
- Promoting the log to `Warn` makes an existing test fail on captured logs: adjust
  the test expectation, but do not lower it back to `Debug`.

## Maintenance notes

`Close` still does not close the HTTP transport; documented as intentionally
draining retention only. Reviewer focus: the mutex must cover both the flag and
`Add` — an atomic bool alone is the bug being fixed. If a future change adds
another background worker, it must share this lifecycle.

## Applied deviation (execution note)

The `closed` flag was dropped. Existing tests use `Close`/`WaitForRetention` as a
barrier and keep writing afterwards (`history_test.go` `TestClient_PutContinuesVersionNumberingAfterDelete`),
so a terminal flag silently disabled retention and broke them. The applied fix
keeps the mutex-only barrier: `put` holds `retentionMu` around
`retentionWg.Add(1)`, and `waitRetention` holds it for the whole `Wait()`. That
still closes the `Add`-during-`Wait` panic and keeps the documented
"Close waits for in-flight retention" contract without marking the client dead.
