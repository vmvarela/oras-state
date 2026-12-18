# oras-state

`oras-state` is a Go library for storing Terraform and OpenTofu state in OCI registries via ORAS.
If you already operate a registry, your state adapter can use it for shared storage instead of provisioning a separate state store.

Use [gh-tofu](https://github.com/vmvarela/gh-tofu), a GitHub-first OpenTofu distribution, for its built-in `backend "oras"`.
For Terraform's experimental `StateStore` API, use [terraform-provider-oras](https://github.com/vmvarela/terraform-provider-oras).
Use this library directly if you're building a Go adapter.

## Quick start

Requires Go 1.26.9 or later. In your Go module, install the library:

```sh
go get github.com/vmvarela/oras-state
```

Save this as `main.go`, replace `my-org/infra-state` with your GHCR repository, and run `go run .` with `GHCR_TOKEN` set to a token that can read the package.
The program checks whether the `staging` workspace has state without changing the registry or printing the state.

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"

	orasstate "github.com/vmvarela/oras-state"
)

func main() {
	if err := readStaging(); err != nil {
		log.Fatal(err)
	}
}

func readStaging() error {
	client, err := orasstate.NewClient("ghcr.io", "my-org/infra-state", orasstate.Config{Token: os.Getenv("GHCR_TOKEN")})
	if err != nil {
		return err
	}
	defer client.Close()

	state, err := client.Get(context.Background(), "staging")
	if err != nil {
		return err
	}
	fmt.Printf("staging has state: %t\n", state != nil)
	return nil
}
```

## Reading and writing state

In the default hashed layout, `Get` returns `nil` state only when both the current-state tag and the workspace marker are absent.
A marker without current state is an error, not an empty workspace.
A tag that resolves but has missing manifest or layer content is also an error, including in the legacy layout.
`Get` uses the manifest it checked up front, so it can return that revision even if the tag moves before it reads the blob.

For a read–modify–write within one process, `Update` acquires the lock and
reads the state after acquisition. Pass a unique lock ID per attempt. The
callback runs at most once and receives nil on first use. Return the next
state bytes or an error. A nil result also aborts the write.

```go
func updateState(ctx context.Context, client *orasstate.Client, workspace, operationID string,
    change func(context.Context, []byte) ([]byte, error)) error {
    info := orasstate.LockInfo{ID: operationID, Operation: "apply"}
    return client.Update(ctx, workspace, info, change)
}
```

`Update` checks the workspace again after the callback. If it observes that
the state manifest changed, it returns an error matching `ErrStateChanged`.
It also checks the exact lock digest and stored lease before writing and
after staging the data. The final check and publication are separate requests.
A competing writer can still race publication. Keep the callback within
the lease and honor its context. The lock is never renewed automatically.

Cleanup gets a separate 30-second budget even after cancellation. A cleanup
error can accompany a successful write. Inspect the state before retrying.
A failed first write can leave a recovery marker or staged blobs.

Adapters managing lock lifetime across separate calls can keep using
`Lock`, `Get`, `PutLocked` and `Unlock`. `PutLocked` verifies ownership before
writing and after staging. Plain `Put` does not acquire or verify a lock.

### Locking and ambiguous writes

`Lock` and `Unlock` require a non-empty ID. `LockTTL` sets a fixed lease; it does not renew, and `0` means no automatic expiry.
Set a positive TTL longer than your longest expected run: `VerifyLock` checks the stored expiry.
`LockStabilityDelay` controls the wait between the two lock-tag reads in `Lock` (default 100 ms); lower it only if lock latency matters more than the race-detection window. Values `<= 0` use the default.
Lock acquisition publishes the manifest directly to the lock tag in one manifest PUT and retains both ownership checks. This is not an atomic compare-and-swap.
If a registry cannot delete the lock manifest, `Unlock` retags to an unlocked marker.
If verification sees the previous lock digest, `Unlock` retries only the read (at most three reads total), and only if it confirmed that digest immediately before the retag.
An unexpected digest fails verification without another retag. Expired-lock takeover does not use this stale-read retry.

Locks are cooperative: `VerifyLock` cannot fence a rival writer or make a later `Put` atomic.
OCI tags are last-writer-wins, not [compare-and-swap](docs/oci-cas-investigation.md).
Versioned `Put` reads the current version after checking the workspace marker (hashed layout) and preparing the payload; this narrows the window but does not close it.
Generation-aware lock metadata and bounded read-back checks help detect ambiguous writes, but you still need to coordinate writers.
If a lock-tag push has an ambiguous result, `Lock` can recover by verifying its own manifest. It does not replay the push, even if a read reports the tag missing.

- `ErrMutableTagMoved`: stop and inspect the state; don't blindly retry the publication.
- `StrandedLockError`: `Lock` published its tag but could neither verify nor clean it up. Use `errors.As` to get the lock tag and ID. This is not contention; inspect the lock before attempting to unlock it.
- `ErrForeignAlias`: a tag outside the operation's ownership shares a digest it would delete. Inspect the tag; stop all writers before retrying.
- `PartialPublicationError`: a later step, such as publishing the history tag, failed after the main state tag was published. Do not treat it as a rollback or assume that revision is still current.

## Workspaces and explicit deletion

- **Layout:** New repositories should use the default layout, which hashes names with full SHA-256 so logical names don't need to be valid tags. Use `WorkspaceLayoutLegacy` only for existing repositories that require it. Do not mix layouts in one repository.
- **Recovery marker:** The first hashed `Put` writes a `wsmeta-` marker before state. A marker write failure aborts publication; a later initialization failure leaves the marker, and `Get`, `Put`, and `Lock` refuse to treat marker-only state as new. The marker is not a transaction or fence and cannot detect state lost before the workspace was marked. Locking, unlocking, and history reads do not create or require it.
- **Listing:** In the hashed layout, `List` reads only the manifests for `state-` and `wsmeta-` tags to find names. It checks the naming of history, lock, and unlock tags without reading their content; operations using those manifests still validate them.
- **Existence:** `WorkspaceExists` probes one workspace's own tags and does not validate the layout of the whole repository. A negative legacy probe for `default` falls back to `List` to check for the implicit default of an empty repository. Legacy `List` checks at most 16 version-shaped candidates per base; it can omit a literal name that `WorkspaceExists` finds.
- **Deletion:** Recover missing state if you can. Stop all writers to the workspace before either operation. Both return nil when the repository holds no state.
  - Both operations read one inventory of every repository tag before deleting. A manifest is deleted by digest, so every tag sharing that digest goes with it: the operation refuses with `ErrForeignAlias`, before deleting anything, if any of those tags belongs to another workspace or is otherwise unrecognized.
  - `Delete` removes current state and resets the workspace marker. It does not scan history, but deleting the state manifest also removes verified history tags of the same workspace that point to the same digest. It recognizes such a tag only when its pinned manifest verifies as history for that tag; `DeleteWorkspace` instead trusts the workspace's own reserved tag names. Both stay inside this workspace's namespace.
  - `DeleteWorkspace` also removes history and locks of this workspace, even active locks, without checking who holds them. On GHCR, it may leave an empty `unlocked-*` marker because GHCR won't delete the last tagged version.
  - In the hashed layout, both operations validate and pin the workspace marker first and delete it last, so an earlier failure leaves evidence for recovery.

## Read-only state history

`ListVersions` returns versions in ascending numeric order, with their verified manifest digests.
`GetVersion` returns uncompressed state bytes with the same ownership, media-type, compression, and size checks as `Get`.
Missing versions wrap `ErrStateVersionNotFound`; incomplete history is a different error, and history reads never fall back to current state.
The history API reads logical versions, not OCI tags; it does not restore, delete individual versions, or collect garbage.

- `MaxVersions <= 0` stops new history publication; existing history can remain readable.
- A positive value publishes history and sets a best-effort retention target. Retention spares a digest that any retained, legacy, unmarked, or foreign tag also references, so those entries can remain and the published count can exceed the target.
- Versioned `Put` refuses to publish over an existing version tag whose manifest content is missing; the error names the tag so an operator can inspect or remove it.
- **GHCR publishes history but never prunes it automatically.** `MaxVersions` does not bound history there; see the [retention investigation](docs/ghcr-retention-investigation.md).

Retention runs in the background where supported. Stop issuing writes and call `Close()` before exit to wait for in-flight work.
`WaitForRetention()` also waits but is deprecated; use `Close()` for lifecycle management.
When upgrading, stop old writers and drain their retention workers before relying on the new writers' behavior.

## Copying state to another repository

Drain writers on both repositories, then use `PlanCopy` to pin an immutable snapshot of the source tags and digests.
`CopyTo` copies those OCI graphs without decoding state, verifies destination tags and graphs, and rechecks both tag inventories.
Repoint consumers only after verification; retire the source separately. The caller's context bounds the copy if it has a deadline.

- Copy skips validated lock and unlock markers and refuses live locks. It does not discover untagged versions or referrers, and it never deletes from or publishes to the source.
- The destination must be empty or contain only matching tags from the plan. A retry skips matching, complete graphs and copies the rest.
- The overwrite check is best-effort, not CAS. A concurrent write can race even the final inventory.

## Purging unused GHCR package versions

Use `Purge` only on `ghcr.io`. Start with the default dry run (`Apply: false`), review the candidates, then stop writers before applying. Deletion needs package admin and a token with deletion access (`delete:packages` for a classic PAT); a state-write token alone isn't enough.

- Candidates are untagged versions past `GracePeriod` (10 minutes by default; negative disables the window), or versions whose every live tag is excess history. The excess set comes from the repository's own `stver-*` tags, and a version is a candidate only when GitHub's version list and the live tags agree. Disagreements and tags outside the excess set are reported in `Skipped` and retried on a later run; the dry run reports the same candidates as an apply. `KeepPerWorkspace: 0` inherits `MaxVersions`; a non-positive effective value leaves tagged history alone.
- Purge keeps the last tagged version and rejects published locks, even stale ones. It still does not fence writers.
- Verification compares against the inventory captured before deleting: each surviving `state-*`, `wsmeta-*`, and `stver-*` tag must still resolve to the same digest and its manifest must be readable. Without a caller deadline, the default budgets are 10 minutes for scanning/deleting and another 10 for verification (`VerifyTimeout`). A caller deadline can bound both.
- A `PurgeVerificationError` leaves confirmed deletions in `report.Deleted`. `Incomplete` means a timeout or cancellation interrupted verification, not that a manifest was found unreadable.

## Configuration and registry differences

- `MaxStateSize <= 0` uses the 256 MiB read/write limit. `Compression` enables gzip; clients read logical, uncompressed state.
- Credentials resolve in this order: `CredentialFunc`, `Token`, `Username`/`Password`, `ORAS_TOKEN`, then `GHCR_TOKEN` and `GITHUB_TOKEN` on `ghcr.io` only. If none are available, access is anonymous.
- `PlainHTTP` selects HTTP; it is not the same as `TLSSkipVerify`, which disables HTTPS certificate verification. Prefer `CAFile` for a private CA. Use `BuildHTTPClient` for TLS options when building your own `HTTPClient`; a supplied client takes precedence over the TLS fields in `Config`.

See the [Go API reference](https://pkg.go.dev/github.com/vmvarela/oras-state) for signatures, remaining settings, and types. The [registry matrix](docs/compatibility.md) explains GHCR's explicit-delete fallback and how to run each integration suite.

## Development

Run the unit tests before changing shared state behavior:

```sh
go test -race -count=1 -timeout 10m ./...
```

This library is independent of Terraform Core, OpenTofu Core, and the Terraform Plugin Framework. Shared OCI state behavior belongs here; Terraform plugin integration belongs in `terraform-provider-oras`, and OpenTofu `oras` backend integration belongs in `gh-tofu`.

## License

MPL-2.0. See [LICENSE](LICENSE).
