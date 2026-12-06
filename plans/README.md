# oras-state improvement plans

Generated 2026-12-06 from a deep audit of `github.com/vmvarela/oras-state` at
commit `6a72402` (released v0.6.1). Each plan is self-contained: an executor with
no context from the audit session can run it from the file alone. Every plan
starts with a drift check against `6a72402`; if the cited code has moved, the
executor stops rather than improvising.

## Execution order & status

| Plan | Title | Priority | Effort | Depends on | Status |
|---|---|---|---|---|---|
| [001](001-lock-fail-closed.md) | Lock family fails closed on unreadable lock manifests | P1 | S | — | DONE |
| [002](002-release-ci.md) | Unblock releases; CI formatting and coverage | P1 | S | — | DONE |
| [003](003-host-and-github-tls.md) | Normalize `/v1` hosts; isolate api.github.com TLS | P2 | S | — | DONE |
| [004](004-inventory-and-ghcr-hygiene.md) | Parallel inventories, bounded GitHub reads, idempotent GHCR delete | P2 | M | 003 | DONE |
| [005](005-retention-lifecycle.md) | `Close`/`Put` race and silent retention lapse | P2 | S | — | DONE |

Status values: `TODO`, `IN PROGRESS`, `DONE`, `BLOCKED <reason>`, `REJECTED <reason>`.

## Dependency notes

- **001 and 002 are independent** and change user-visible behaviour (001) and
  release metadata (002); land them together so the next release carries both the
  fix and a release note.
- **003 before 004**: 004 reuses the `githubAPIClient` helper and the escaped URL
  builder; running 004 first would duplicate both.
- **005 is independent** but touches the same `Client` struct as nothing else;
  it can run in parallel with 001/002 on a separate branch, with the usual
  rebase before merge.
- Do not start a second plan in the same files while a branch is open: 001, 004
  and 005 all edit `client.go`.

## Findings considered and rejected

These were verified in the audit and deliberately left out of the plan set:

- **Split `client.go` (2613 lines, 51% of production code)** — pure code motion,
  no behaviour gain, and the file's comments carry the concurrency contract that
  would be scattered. Do it only when a real change forces work in that file.
- **Untagged manifests stranded by a failed `Put`/`Lock`** — real, higher-rate on
  `Lock`, but no fix exists that does not either publish history after the current
  state (violating the documented "history-pack failure leaves the current tag
  untouched" guarantee) or add a destructive cleanup edge case. GHCR `Purge`
  already removes untagged versions past the grace period. Document, don't fix.
- **Legacy `state-<ws>-vN` history invisible to `ListVersions`/`GetVersion`** —
  the read-only half is feature work in a compatibility mode nobody asked to
  browse; the retention half is unsafe, because those manifests lack
  `annotationStateHistory` and loosening `isVerifiedHistoryManifest` would make
  unmarked legacy manifests prunable. Document the asymmetry next to
  `legacyHistoryAlias` if a legacy user reports it.
- **Micro-optimisations** — one redundant state-manifest read per `Put`, duplicate
  manifest fetches per alias, four inventory passes in `CopyTo`, `verifyCopyGraph`
  per-artifact `seen`: all real, none worth a standalone plan. Fold them into the
  next change that touches those functions.
- **Dead test seams** (`workspaceNameFromTag`, three nil-cache GHCR wrappers) —
  removing them means rewriting green tests for zero behaviour gain.
- **GHCR live coverage for `DeleteWorkspace`/`Purge`** — already tracked by
  [issue #60](https://github.com/vmvarela/oras-state/issues/60); not duplicated here.
- **Missing `CHANGELOG`/`CONTRIBUTING`/`AGENTS.md`/`Makefile`** — real DX gaps, low
  leverage compared with the plans above. Revisit after 002 lands.

## Not audited

Live GHCR/Harbor/Zot suites, `govulncheck` (not installed), and any behaviour that
only a real registry exhibits. Request counts in the performance findings are
derived from reading, not measured.
