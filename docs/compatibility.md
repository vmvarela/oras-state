# OCI registry compatibility

`oras-state` stores Terraform/OpenTofu state as OCI artifacts, so registry behavior is part of the state engine's contract. This document records which registries are validated, how each test suite runs, and the registry-specific differences that affect the engine.

Compatibility testing lives in this repository because it belongs to the shared OCI state engine, not to a single adapter (`terraform-provider-oras`). Engine semantics — layout, locking model, retention, concurrency — are described in the [README](../README.md); this document covers only registry behavior.

## Tested matrix

| Registry | State read/write | Locking | Version history | Client-side retention | Compression | Large state |
|---|---|---|---|---|---|---|
| Zot | ✅ CI + local | ✅ CI + local | ✅ CI + local | ✅ CI + local | ✅ CI + local | ✅ 2 MiB local |
| GHCR (`ghcr.io`) | ✅ opt-in CI | ✅ opt-in CI | ✅ opt-in CI | ⚠️ skipped by design | ✅ opt-in CI | not tested |
| Harbor | ✅ CI | ✅ CI | ✅ CI | ✅ CI | ✅ CI | not tested |

- **CI** = exercised automatically by the `zot-integration` and `harbor-integration` jobs in [`.github/workflows/test.yml`](../.github/workflows/test.yml). The Harbor job boots a throwaway local v2.15.4 instance over plain HTTP, so it needs no secrets or external service. GHCR is opt-in: manually run the workflow on the default branch and enable `run_ghcr`; the job writes to `ghcr.io/vmvarela/oras-state`.
- **opt-in CI** = exercised only when explicitly enabled in a manual workflow run.
- **⚠️ GHCR retention** = the engine skips automatic pruning on `ghcr.io`, so `MaxVersions` does not bound history there; the GHCR suite asserts this documented behavior.

Workspace/state identity mapping is exercised live on Zot (`TestZotWorkspaceIsolation`, including legacy-layout migration). GHCR and Harbor suites use unique per-run workspaces.

## Registry-specific behavior

### Zot

The mandatory CI target. Tests run PlainHTTP without authentication, using either Docker (`ghcr.io/project-zot/zot-linux-amd64:v2.1.0`) or a native binary via `TF_ORAS_ZOT_BINARY`. Full state lifecycle, locking, retention, compression, history, workspace isolation, concurrent-writer behavior, and repository copy are covered.

### GitHub Container Registry (ghcr.io)

- Manifest `DELETE` is not supported (HTTP 405). Explicit `Delete`/`DeleteWorkspace` fall back to the GitHub Packages API; `Unlock` retags the lock tag to an `unlocked-` marker instead.
- The opt-in suite exercises `Delete` (405, then the Packages API) and `Unlock` (retag to the `unlocked-*` marker) live. The separate opt-in `run_ghcr_destructive` suite exercises `DeleteWorkspace` and `Purge` in uniquely named disposable packages, with synthetic state and package cleanup. The token must have package admin and deletion access; a failed cleanup is reported with the package name. The simulated HTTP 400 and last-tagged guard cases remain covered deterministically by unit tests ([#60](https://github.com/vmvarela/oras-state/issues/60)).
- Automatic pruning is skipped entirely on `ghcr.io` — `Put` issues no delete at all — so `MaxVersions` does not bound history there and it can grow without limit. Explicit deletes still work through the Packages API fallback.
- Deleting the last tagged version of a package can be rejected by GHCR; the integration tests keep an anchor fixture for this reason.
- Publication uses a classic PAT with `write:packages` and package write access, or the workflow `GITHUB_TOKEN` with `packages: write`. Deletion requires additional access; see the [GHCR retention investigation](ghcr-retention-investigation.md#permissions-writing-is-not-deletion).

### Harbor

- Manifest `DELETE` is supported; the opt-in suite asserts the real delete path.
- Tags are overwritable by default; immutability is opt-in per project. Keep immutability off for state repositories, or the engine's overwrite model breaks.
- Server-side retention rules are independent of the client and can delete artifacts the engine still references. Leave them disabled for state projects and rely on the engine's `MaxVersions`.
- Deleting artifacts does not free storage until Harbor's garbage collection runs.
- `/v2/_catalog` requires an administrator account; use project robot accounts (basic auth) for automation — push permission implies pull.
- Evaluated 2026-10-18 against a local Harbor v2.15.4 over HTTP (admin account): state round-trip including delete, lock/unlock, and compressed history with client-side retention all pass (`TestHarborIntegration_*`). Since then the same suite runs on every CI run against a throwaway local instance.

## Registry request behavior

For workspace checks, lock verification and recovery marker checks, the client
can read a tag and verify its content in one GET. The registry must provide
both a digest and a known response size. Redirects, incomplete metadata and
404 responses trigger separate resolution. A digest mismatch fails the read.
The initial lock probe still uses HEAD and the stability check still reads
the registry twice.

ORAS can upload blobs up to 4 MiB in a single POST. This can temporarily
buffer another copy of the payload. Larger blobs use the regular upload
session. If a registry returns an upload location or reports the feature
unsupported, ORAS handles the session and remembers that capability on the
repository client.

## Mutable tags and concurrency

OCI tags are last-writer-wins with no compare-and-swap. The [conditional-write investigation](oci-cas-investigation.md) explains why OCI defines no portable conditional-update mechanism and the current fail-closed model remains the contract.

The engine:
- treats a moved mutable tag as a fail-closed error (`ErrMutableTagMoved`) when a transient failure leaves the outcome ambiguous, and
- retries a bounded number of times before publishing; the retry may overwrite a rival writer's tag (documented limitation, see the README).

Live validation: Zot exercises concurrent writers (`TestZotIntegration_MutableTagConcurrency`) and sequential last-writer-wins; the GHCR and Harbor suites exercise sequential overwrites and lock contention. Failure paths (lost responses, rival moves, ambiguous outcomes) are covered deterministically by the unit seam tests (`mutabletag_test.go`, `tagprepush_test.go`, `recovery_test.go`).

## TLS and custom CAs

Transport selection (`CAFile`, `TLSSkipVerify`) and HTTP client construction are unit-tested; no live registry suite exercises custom CAs yet. Registries exposed over TLS with a private CA are expected to work through `Config.CAFile`.

## Upgrades and rollbacks

The state compatibility job runs on pull requests, pushes to master and manual
Test runs. It discovers stable Git tags matching `vX.Y.Z` at checkout. Each new
stable tag joins the next run automatically. The job builds the same small
driver against the working tree and against each tag with its own Go module.

Each case uses a separate repository on a disposable Zot registry. The tagged
version writes serial 1, the candidate reads it and writes serial 2, the tagged
version reads that and writes serial 3, then the candidate uses `Update` to
write serial 4. The tagged version reads it back. Writers take and release
the lock. The candidate uses `PutLocked` for serial 2 when available.
The driver compares exact state bytes and retained revisions where supported.

Each tag runs eight combinations of hashed or legacy layout, plain or gzip
layers, and history off or on. Settings stay fixed within each case. This checks
sequential handoffs. It does not cover changing layouts, concurrent writers,
Terraform schema migrations or registry-specific behavior outside Zot.

Run from a trusted checkout with all release tags, Git, tar and Docker. Set
`TF_ORAS_ZOT_BINARY` to an absolute Zot executable path to use native Zot.

```sh
git fetch --tags
TF_ORAS_COMPAT_TEST=1 go test -count=1 -parallel 4 -timeout 15m -v -run '^TestReleaseCompatibility$' .
```

## Running the suites

```sh
# Unit suite (all platforms, no registry)
go test -race -count=1 -timeout 10m ./...

# Zot — Docker, or a native binary
TF_ORAS_ZOT_TEST=1 go test -race -count=1 -timeout 300s -run Zot ./...
TF_ORAS_ZOT_TEST=1 TF_ORAS_ZOT_BINARY=/path/to/zot go test -race -count=1 -timeout 300s -run Zot ./...

# GHCR (classic PAT: read:packages + write:packages + delete:packages and package admin;
# the suite includes explicit deletion; Actions GITHUB_TOKEN needs package admin)
TF_ORAS_GHCR_TEST=1 TF_ORAS_GHCR_TOKEN=... go test -race -count=1 -timeout 300s -run TestGHCRIntegration ./...
TF_ORAS_GHCR_TEST=1 TF_ORAS_GHCR_TOKEN=... go test -race -count=1 -timeout 10m -run "^TestGHCRDestructive$" ./...

# Harbor (any reachable instance; plain HTTP by default, set TF_ORAS_HARBOR_PLAIN_HTTP=0 for https)
TF_ORAS_HARBOR_TEST=1 \
  TF_ORAS_HARBOR_ADDR=harbor.example.com \
  TF_ORAS_HARBOR_REPO=myproject/oras-state \
  TF_ORAS_HARBOR_USERNAME='robot$myproject+ci' TF_ORAS_HARBOR_PASSWORD=... \
  go test -race -count=1 -timeout 300s -run Harbor ./...
```

## Known gaps

- No live TLS/custom-CA suite (unit coverage only).
- Large state is validated live on Zot (2 MiB); GHCR and Harbor are not exercised with large states.
- Repository copy (`PlanCopy`/`CopyTo`) is exercised on Zot only; GHCR and Harbor copies are untested.
- The Harbor job boots a single-node instance with its default settings, so multi-node deployments, robot accounts with scoped permissions, and project immutability policies are not covered.

## Update latency

For uncompressed states up to 1 MiB, Update can fetch the previously observed
layer during the lock stability wait. This is bounded by the wait interval.
The state tag is read again after acquisition. A changed digest, a failed
preload or a timeout uses the ordinary state read. No bytes are shared across
operations. Lock and Get used separately do not preload.

On ghcr.io, lock cleanup uses the verified unlock marker from the first
operation, skipping the unsupported manifest DELETE. A listed lock tag is
read directly even by a fresh client. An omitted tag still gets a fresh
lookup. Other registries retain DELETE with a 405 fallback. State and
history deletion are unchanged.

Within one GHCR Update, an observed state or verified lock referencing the
standard empty OCI config lets the lock packer reuse that immutable blob
for both config and layer. The packer supplies canonical descriptors.
First use without a known reference still checks the blob through ORAS.

If a listed unlock marker can be read and validated directly, Update
compares the live lock digest to the one pinned at acquisition immediately
before retagging. It still checks the result afterward. A different digest
aborts cleanup even if the holder ID matches. A missing lock is left alone.
Standalone Unlock still reads the owner from the manifest.

After a successful GHCR Update, cleanup can reuse the exact empty marker
bytes verified during the post-callback workspace check. The snapshot
lasts only for this operation. Changes to the marker tag during publication
are not rechecked on this path. The current lock digest is still resolved
immediately before retagging. Failed updates and unverified markers keep
the normal cleanup path.
