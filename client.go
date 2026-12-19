// Package orasstate provides an OCI registry client for storing state as
// OCI artifacts using the ORAS (OCI Registry As Storage) protocol.
//
// State is stored as OCI image manifests tagged with a workspace-derived name.
// Locking is implemented via a separate lock manifest with generation-based
// optimistic concurrency control to detect simultaneous lock attempts.
package orasstate

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/vmvarela/oras-state/internal/phasetrace"

	specs "github.com/opencontainers/image-spec/specs-go"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	oras "github.com/oras-project/oras-go/v3"
	"github.com/oras-project/oras-go/v3/errdef"
	orasErrcode "github.com/oras-project/oras-go/v3/registry/remote/errcode"
	"golang.org/x/sync/errgroup"
)

const (
	mediaTypeStateLayer     = "application/vnd.terraform.statefile.v1"
	mediaTypeStateLayerGzip = "application/vnd.terraform.statefile.v1+gzip"
	artifactTypeState       = "application/vnd.terraform.state.v1"
	artifactTypeLock        = "application/vnd.terraform.lock.v1"
	// artifactTypeWorkspaceMarker identifies the prospective workspace witness.
	// It is deliberately distinct from state and lock artifact types.
	artifactTypeWorkspaceMarker = "application/vnd.terraform.workspace.v1"

	annotationWorkspace    = "org.terraform.workspace"
	annotationUpdatedAt    = "org.terraform.state.updated_at"
	annotationStateVersion = "org.terraform.state.version"
	annotationStateHistory = "org.terraform.state.history"
	annotationLockID       = "org.terraform.lock.id"
	annotationLockInfo     = "org.terraform.lock.info"
	annotationLockGen      = "org.terraform.lock.generation"
)

// annotationCreated is the OCI image-spec created timestamp. PackManifest
// stamps the wall clock when it is absent, which would make every pack of
// the same logical publication produce a different digest; puts fix it to a
// single value per logical Put so packing is reproducible.
const annotationCreated = ocispec.AnnotationCreated

// defaultMaxStateSize is the default upper bound on state data read from the
// registry. It guards against OOM caused by a maliciously large or corrupted
// OCI layer (256 MiB).
const defaultMaxStateSize int64 = 256 * 1024 * 1024

// maxManifestSize bounds manifest reads from the registry. Manifests are tiny
// JSON documents (1 MiB is generous); the cap prevents OOM on a corrupted or
// malicious response.
// ponytail: fixed 1 MiB cap; raise if OCI manifests ever legitimately exceed it.
const maxManifestSize int64 = 1 << 20

// defaultLockStabilityDelay is the default wait between the first and second
// lock-tag reads in lock(). It widens the observed window enough to catch a
// rival that tags between our first verification and the stability re-read,
// without adding a noticeable latency to lock acquisition. Callers override
// it through Config.LockStabilityDelay.
const defaultLockStabilityDelay = 100 * time.Millisecond

// lockCleanupTimeout bounds the lock-tag cleanup that runs with a context
// detached from the caller's: by the time cleanup runs, the caller's context
// may already be cancelled (stability window expired, verification failed),
// and a cancelled context would make the cleanup itself fail.
const lockCleanupTimeout = 30 * time.Second

// Tag naming scheme:
//   - State is stored at "state-<workspaceTag>".
//   - State versions are stored at "stver-<workspaceTag>-v<N>".
//   - Lock is stored at "locked-<workspaceTag>".
//   - On registries that don't support manifest deletion (GHCR returns 405),
//     unlock retags to "unlocked-<workspaceTag>" instead.
//   - The prospective workspace witness is stored at "wsmeta-<workspaceTag>".
const (
	stateTagPrefix           = "state-"
	lockTagPrefix            = "locked-"
	unlockedTagPrefix        = "unlocked-"
	stateVersionTagPrefix    = "stver-"
	markerTagPrefix          = "wsmeta-"
	stateVersionTagSeparator = "-v"
)

// workspaceMarkerCreated is a fixed timestamp so a workspace marker's
// annotations and digest are deterministic for its exact original name.
const workspaceMarkerCreated = "1970-01-01T00:00:00Z"

// maxStateVersion bounds version numbers (32-bit safe); tags beyond it are
// not recognized as version tags.
const maxStateVersion = 1 << 30

// ─── Exported types ───────────────────────────────────────────────────────────

// LockInfo holds information about a state lock.
type LockInfo struct {
	// ID is the unique identifier for this lock.
	ID string `json:"ID"`
	// Operation is the Terraform operation holding the lock.
	Operation string `json:"Operation"`
	// Info is additional free-form information about the lock holder.
	Info string `json:"Info"`
	// Who is the user/host holding the lock.
	Who string `json:"Who"`
	// Version is the Terraform version.
	Version string `json:"Version"`
	// Created is the time the lock was acquired.
	Created time.Time `json:"Created"`
	// Path is the state path for this lock.
	Path string `json:"Path"`
}

// errStateLocked is the contention error carried inside a *LockError.
var errStateLocked = errors.New("state is locked")

// LockError is returned when a state lock operation fails due to contention.
type LockError struct {
	// Info is the lock information of the current holder, if available.
	Info *LockInfo
	// Err is the underlying error.
	Err error
}

// Error implements the error interface.
func (e *LockError) Error() string {
	if e.Err != nil {
		return e.Err.Error()
	}
	if e.Info != nil {
		return fmt.Sprintf("state locked by %s (%s)", e.Info.Who, e.Info.ID)
	}
	return "state is locked"
}

// Unwrap exposes the underlying error so errors.Is(err, errStateLocked) works.
func (e *LockError) Unwrap() error { return e.Err }

// ErrMutableTagMoved is returned when, after a transient (lost or failed)
// response while publishing to a mutable OCI tag, the tag resolves to a
// foreign manifest — or its state cannot be determined. OCI tags have no CAS,
// so re-applying the publication would blindly overwrite whoever published
// last; the operation fails closed instead. Lock may verify its own
// publication on a follow-up read, or report contention if a rival is
// confirmed. For the state tag, refuse the write and ask for a fresh lock.
var ErrMutableTagMoved = errors.New("mutable OCI tag moved or ambiguous")

// ErrForeignAlias reports that a digest this operation was about to delete is
// also referenced by at least one tag the operation is not authorized to
// remove (another workspace's tags, user aliases, retained versions). OCI
// delete-by-digest removes EVERY alias of the manifest, so destructive paths
// fail closed before the first delete instead of silently detaching someone
// else's tag. The error wraps the offending tag names; callers can separate
// this from transient registry failures with errors.Is.
var ErrForeignAlias = errors.New("manifest digest is aliased by a tag this operation may not remove")

// PartialPublicationError reports a PARTIAL publication: the current-state
// manifest (C) was published under StateTag during this Put — verified ours
// at publication time — but the subsequent mutable tag of the same
// publication (currently the history/version tag) failed or conflicted (Err
// carries the underlying failure, possibly wrapping ErrMutableTagMoved).
// There is no rollback. The state write is NOT wholly rejected: the state
// was readable at publication time. However, OCI tags are last-writer-wins
// with no CAS, so by the time the caller observes this error StateTag may
// have been superseded by a later writer — the error guarantees only that
// THIS publication succeeded under the tag, not that the tag still holds it
// or is still current when observed. This is deliberately typed (not a
// sentinel) so callers can inspect which tag succeeded and which failed;
// false failure is preferred over silently overwriting the version tag, so
// no retry is made.
type PartialPublicationError struct {
	// StateTag is the mutable tag that published successfully.
	StateTag string
	// VersionTag is the mutable tag whose publication failed.
	VersionTag string
	// Err is the underlying failure of the version-tag publication.
	Err error
}

func (e *PartialPublicationError) Error() string {
	return fmt.Sprintf("state published under %q, but publishing version tag %q failed: %v", e.StateTag, e.VersionTag, e.Err)
}

func (e *PartialPublicationError) Unwrap() error { return e.Err }

// StrandedLockError reports that Lock published its tag but could neither
// verify nor clean it up. It is not a contention error. The lock may remain
// under LockTag until Unlock clears it with LockID or the lease expires.
type StrandedLockError struct {
	LockTag         string
	LockID          string
	VerificationErr error
	CleanupErr      error
}

func (e *StrandedLockError) Error() string {
	return fmt.Sprintf("%v; additionally, %v (the workspace may remain locked under tag %q until it is cleared via Unlock or TTL expiry)", e.VerificationErr, e.CleanupErr, e.LockTag)
}

// Unwrap exposes the verification and cleanup failures.
func (e *StrandedLockError) Unwrap() []error {
	var causes []error
	if e.VerificationErr != nil {
		causes = append(causes, e.VerificationErr)
	}
	if e.CleanupErr != nil {
		causes = append(causes, e.CleanupErr)
	}
	return causes
}

// ─── Internal types ───────────────────────────────────────────────────────────

// lockManifestData holds metadata stored in a lock manifest's annotations.
type lockManifestData struct {
	Generation  int64  `json:"generation"`
	LeaseExpiry int64  `json:"lease_expiry,omitempty"`
	HolderID    string `json:"holder_id,omitempty"`
}

// digestGroup pins one manifest descriptor together with every inventory tag
// that aliases it. Groups are the unit of deletion for digest-scoped
// operations: deleting the descriptor removes all of its tags at once.
type digestGroup struct {
	desc ocispec.Descriptor
	tags []string
}

// workspaceClient is an internal per-workspace OCI client. It is created per
// operation on Client.
type workspaceClient struct {
	client         *Client
	stateID        string
	stateTag       string
	versionTagBase string
	lockTag        string
	lockListed     bool
	unlockedTag    string
	markerTag      string
	ghcrCache      *ghcrVersionCache
	manifest       *ocispec.Manifest
	update         *updateGuard
}

// newWorkspaceClient creates a workspaceClient for the given stateID (workspace name).
func newWorkspaceClient(c *Client, stateID string) *workspaceClient {
	wsTag := c.workspaceTagFor(stateID)
	return &workspaceClient{
		client:         c,
		stateID:        stateID,
		stateTag:       stateTagPrefix + wsTag,
		versionTagBase: stateVersionTagPrefix + wsTag,
		lockTag:        lockTagPrefix + wsTag,
		unlockedTag:    unlockedTagPrefix + wsTag,
		markerTag:      markerTagPrefix + wsTag,
	}
}

// ─── Client ───────────────────────────────────────────────────────────────────

// defaultOperationTimeout bounds public operations when the caller's context
// carries no deadline. BuildHTTPClient no longer sets a fixed HTTP client
// timeout (operations are context-driven), so without this a hung registry
// connection could block indefinitely. 10 minutes is generous for the largest
// allowed state push (256 MiB over a slow link) while still bounding every
// operation. Callers that set their own deadline keep it untouched.
const defaultOperationTimeout = 10 * time.Minute

// opContext returns ctx unchanged (with a no-op cancel) when it already has a
// deadline; otherwise it derives one with defaultOperationTimeout.
func (c *Client) opContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, defaultOperationTimeout)
}

// Get retrieves the state for the given stateID. Returns nil if no state exists.
//
// When the current tag is absent in the hashed layout, a valid workspace
// marker turns the absence into an explicit fail-closed error instead of nil:
// the marker witnesses that initialization was attempted (or that state was
// lost). A genuinely absent marker preserves nil; malformed or uncertain
// marker metadata propagates. Legacy layout is unchanged.
func (c *Client) Get(ctx context.Context, stateID string) ([]byte, error) {
	ctx, cancel := c.opContext(ctx)
	defer cancel()
	wc := newWorkspaceClient(c, stateID)
	obs, err := wc.checkWorkspace(ctx)
	if err != nil {
		return nil, err
	}
	wc.manifest = obs.stateManifest
	return wc.get(ctx)
}

// maxStateSize returns the effective maximum state size, applying the default
// when unset or non-positive. Shared by the read and write paths so both
// enforce the same limit.
func (c *Client) maxStateSize() int64 {
	if c.config.MaxStateSize <= 0 {
		return defaultMaxStateSize
	}
	return c.config.MaxStateSize
}

// checkStateSize is the shared local, non-mutating size validation. Callers
// run it before any registry write (including the workspace marker).
func (c *Client) checkStateSize(size int) error {
	if limit := c.maxStateSize(); int64(size) > limit {
		return fmt.Errorf("state size exceeds maximum allowed size of %d bytes; use the max_state_size option to increase the limit", limit)
	}
	return nil
}

func (wc *workspaceClient) get(ctx context.Context) ([]byte, error) {
	var data []byte
	var err error
	if wc.manifest != nil {
		data, err = wc.readStateManifest(ctx, wc.stateTag, *wc.manifest)
	} else {
		data, err = wc.readStateReference(ctx, wc.stateTag)
	}
	return wc.finishRead(ctx, data, err)
}

func (wc *workspaceClient) finishRead(ctx context.Context, data []byte, err error) ([]byte, error) {
	if err != nil {
		if isNotFound(err) && !isMissingContent(err) {
			// The tag itself is absent. In the hashed layout the marker is
			// re-resolved directly (not trusted from an earlier listing): a
			// concurrent initializer may have published it after that listing.
			// A valid marker turns the absence into a fail-closed error; real
			// marker absence preserves nil; malformed/incomplete metadata
			// propagates. Legacy layout is unchanged.
			if wc.client.config.WorkspaceLayout != WorkspaceLayoutLegacy {
				present, markerErr := wc.verifiedMarkerPresent(ctx)
				if markerErr != nil {
					return nil, markerErr
				}
				if present {
					return nil, fmt.Errorf("state for workspace %q is absent but workspace marker %q exists: refusing to report missing state; recover it or explicitly reset with Delete (the marker is a witness, not a transaction)", wc.stateID, wc.markerTag)
				}
			}
			return nil, nil
		}
		if isMissingContent(err) {
			// The tag resolved but its content is missing: existing state
			// is incomplete and must NOT be reported as absent.
			return nil, fmt.Errorf("state manifest at tag %q is incomplete: the tag resolved but its content is missing: %w", wc.stateTag, err)
		}
		return nil, err
	}
	return data, nil
}

// missingContentError marks a NotFound that occurred while fetching content
// whose reference had already resolved (the state/version tag exists but its
// manifest or layer is missing). It preserves the wrapped NotFound for
// errors.Is/isNotFound, while letting Get/GetVersion distinguish "absent
// state" from "incomplete existing state".
type missingContentError struct{ err error }

func (e *missingContentError) Error() string { return e.err.Error() }
func (e *missingContentError) Unwrap() error { return e.err }

func isMissingContent(err error) bool {
	var e *missingContentError
	return errors.As(err, &e)
}

// readStateReference reads one verified state manifest reference and returns
// the logical, uncompressed state bytes. Workspace ownership is enforced by
// fetchManifestWithDesc, and the same MaxStateSize limit applies to current
// and historical reads.
func (wc *workspaceClient) readStateReference(ctx context.Context, reference string) ([]byte, error) {
	fm, _, err := wc.fetchManifestWithDesc(ctx, reference)
	if err != nil {
		return nil, err
	}
	return wc.readStateManifest(ctx, reference, fm)
}

func (wc *workspaceClient) readStateManifest(ctx context.Context, reference string, fm ocispec.Manifest) ([]byte, error) {
	if fm.ArtifactType != "" && fm.ArtifactType != artifactTypeState {
		return nil, fmt.Errorf("unexpected state manifest artifactType %q for %q", fm.ArtifactType, reference)
	}
	if len(fm.Layers) != 1 {
		return nil, fmt.Errorf("invalid state manifest for %q: expected 1 layer, got %d", reference, len(fm.Layers))
	}

	layer := fm.Layers[0]
	if err := layer.Digest.Validate(); err != nil {
		return nil, fmt.Errorf("invalid state layer digest %q for %q: %w", layer.Digest, reference, err)
	}
	return retryWithResult(ctx, func(ctx context.Context) ([]byte, error) {
		return wc.fetchStateLayer(ctx, reference, layer)
	})
}

func (wc *workspaceClient) fetchStateLayer(ctx context.Context, reference string, layer ocispec.Descriptor) ([]byte, error) {
	rc, err := wc.client.repoClient.inner.Fetch(ctx, layer)
	if err != nil {
		if isNotFound(err) {
			return nil, &missingContentError{fmt.Errorf("layer %s of %q: %w", layer.Digest, reference, err)}
		}
		return nil, err
	}
	defer func() { _ = rc.Close() }()

	limit := wc.client.maxStateSize()
	rawLimit := limit
	if layer.MediaType == mediaTypeStateLayerGzip {
		rawLimit = limit + maxManifestSize
	}
	rawReader := &io.LimitedReader{R: rc, N: rawLimit + 1}
	verifier := layer.Digest.Verifier()
	verifiedStream := io.TeeReader(rawReader, verifier)

	var (
		r  io.Reader = verifiedStream
		gz *gzip.Reader
	)
	switch layer.MediaType {
	case mediaTypeStateLayer:
		// no decompression needed
	case mediaTypeStateLayerGzip:
		gz, err = gzip.NewReader(verifiedStream)
		if err != nil {
			return nil, err
		}
		defer func() { _ = gz.Close() }()
		r = gz
	default:
		return nil, fmt.Errorf("unsupported state layer media type %q", layer.MediaType)
	}

	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("state size exceeds maximum allowed size of %d bytes; use the max_state_size option to increase the limit", limit)
	}
	if gz != nil {
		if err := gz.Close(); err != nil {
			return nil, err
		}
		if _, err := io.Copy(io.Discard, verifiedStream); err != nil {
			return nil, err
		}
	}
	wireRead := (rawLimit + 1) - rawReader.N
	if wireRead > rawLimit {
		return nil, fmt.Errorf("state layer %s of %q exceeds maximum allowed wire size of %d bytes", layer.Digest, reference, rawLimit)
	}
	if layer.Size > 0 && wireRead != layer.Size {
		return nil, fmt.Errorf("state layer %s of %q size mismatch: got %d bytes, expected %d", layer.Digest, reference, wireRead, layer.Size)
	}
	if !verifier.Verified() {
		return nil, fmt.Errorf("state layer %s of %q digest mismatch", layer.Digest, reference)
	}
	return data, nil
}

// Put stores the state for the given stateID.
//
// Content-addressed steps (layer push, history-manifest pack, version read) are
// idempotent/retried. The current-state publication is ONE tag-addressed
// manifest PUT when the repository supports ORAS ReferencePusher
// (publishCurrentState), and a content-addressed pack plus a tag PUT otherwise;
// the history tag goes through publishMutableTag. Either way a transient tag
// response is never followed by a blind re-apply: own digest ⇒ response-lost
// success, foreign digest ⇒ fail closed, absent tag ⇒ fail closed (no
// re-apply: a Resolve(404)→Tag reapply is itself a clobber window), ambiguous
// ⇒ fail closed. The old behavior — wrapping the whole put in a retry that
// re-pushed and re-tagged with a fresh manifest digest — is gone: it silently
// overwrote a rival's newer state because ownership is verified only once,
// before the first Put.
func (c *Client) Put(ctx context.Context, stateID string, data []byte) error {
	return c.putState(ctx, stateID, "", data)
}

// PutLocked writes state under a lock already held by the caller. It checks
// ownership and the stored lease before any write and again after preparing
// the layer and optional history manifest, before publishing current state.
// It neither acquires nor releases the lock. A lost lock may leave staged
// content or a first-use recovery marker. OCI tags do not provide CAS, so the
// last check cannot prevent a competing writer from racing publication.
func (c *Client) PutLocked(ctx context.Context, stateID, lockID string, data []byte) error {
	if lockID == "" {
		return errors.New("lock ID is required")
	}
	return c.putState(ctx, stateID, lockID, data)
}

func (c *Client) putState(ctx context.Context, stateID, lockID string, data []byte) error {
	ctx, cancel := c.opContext(ctx)
	defer cancel()
	wc := newWorkspaceClient(c, stateID)
	obs, err := wc.checkWorkspaceTags(ctx, lockID != "")
	if err != nil {
		return err
	}
	return wc.writeChecked(ctx, obs, lockID, data)
}

func (wc *workspaceClient) writeChecked(ctx context.Context, obs workspaceObservation, lockID string, data []byte) error {
	// Only reads may overlap. In particular a listed marker can disappear,
	// so defer its creation until ownership and all other checks succeed.
	marker, err := wc.checkWrite(ctx, obs, lockID, len(data))
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if wc.client.config.WorkspaceLayout != WorkspaceLayoutLegacy && !marker {
		if err := wc.createWorkspaceMarker(ctx); err != nil {
			return err
		}
	}
	return wc.publishState(ctx, data, lockID)
}

func (wc *workspaceClient) put(ctx context.Context, state []byte) error {
	return wc.publishState(ctx, state, "")
}

func (wc *workspaceClient) publishState(ctx context.Context, state []byte, lockID string) error {
	stateToPush := state
	layerMediaType := mediaTypeStateLayer

	if wc.client.config.Compression {
		compressed, err := compressGzip(state)
		if err != nil {
			return fmt.Errorf("compressing state: %w", err)
		}
		stateToPush = compressed
		layerMediaType = mediaTypeStateLayerGzip
	}

	// The version number is read under retry, but only ONCE per publication:
	// recomputing it per retry attempt would mint different version tags.
	var nextVersion int
	if wc.client.config.MaxVersions > 0 {
		v, err := retryWithResult(ctx, func(ctx context.Context) (int, error) {
			current, err := wc.currentStateVersion(ctx)
			if err != nil {
				return 0, fmt.Errorf("failed to determine current state version: %w", err)
			}
			return current + 1, nil
		})
		if err != nil {
			return err
		}
		nextVersion = v
		if nextVersion > maxStateVersion {
			return fmt.Errorf("state version %d exceeds the supported maximum of %d", nextVersion, maxStateVersion)
		}
		// Verify on use: an existing destination version tag must belong to
		// this workspace before it is overwritten. A tag that resolves but
		// whose manifest content is missing is OCCUPIED, not free —
		// publishing over it would destroy the only record of that history.
		// Only a genuinely absent tag (404 that is not missing content) is
		// publishable; every other failure aborts before anything is
		// written. Checked before publishing state; not atomic with the Tag
		// below.
		if _, _, err := wc.fetchManifestWithDesc(ctx, wc.versionTagFor(nextVersion)); err != nil {
			if !isNotFound(err) || isMissingContent(err) {
				return fmt.Errorf("version tag %q is not publishable; refusing to overwrite it: %w", wc.versionTagFor(nextVersion), err)
			}
			// A genuine 404 (tag absent, content not involved) is the only
			// state that leaves the destination free.
		}
	}

	layerDesc, err := retryWithResult(ctx, func(ctx context.Context) (ocispec.Descriptor, error) {
		return oras.PushBytes(ctx, wc.client.repoClient.inner, layerMediaType, stateToPush)
	})
	if err != nil {
		return err
	}

	// Manifest annotations are computed ONCE per logical Put so every push
	// attempt has identical bytes — and therefore one stable digest. created
	// is fixed to the same single RFC3339 value: PackManifest stamps the
	// wall clock when the annotation is absent, which would make each pack
	// of the same logical publication produce a different digest.
	now := time.Now().UTC().Format(time.RFC3339Nano)
	annotations := map[string]string{
		annotationWorkspace: wc.stateID,
		annotationUpdatedAt: now,
		annotationCreated:   now,
	}
	if nextVersion > 0 {
		annotations[annotationStateVersion] = strconv.Itoa(nextVersion)
	}
	// H: the distinct history manifest for the version tag, PREPARED (packed
	// and pushed, content-addressed) before current is published — a
	// history-pack failure leaves the current tag untouched. H is prepared
	// first because publishing current may be a single tag-addressed PUT
	// (publishCurrentState), which cannot be split from its pack.
	// The dedicated history marker guarantees C and H digests differ even
	// when layer, bytes and timestamps are identical, and lets retention
	// prove a candidate manifest is history before deleting it.
	var historyDesc ocispec.Descriptor
	if wc.client.config.MaxVersions > 0 {
		historyAnnotations := make(map[string]string, len(annotations)+1)
		maps.Copy(historyAnnotations, annotations)
		historyAnnotations[annotationStateHistory] = strconv.Itoa(nextVersion)
		historyDesc, err = retryWithResult(ctx, func(ctx context.Context) (ocispec.Descriptor, error) {
			return wc.packStateManifestAnnotated(ctx, []ocispec.Descriptor{layerDesc}, historyAnnotations)
		})
		if err != nil {
			return err
		}
	}

	// Uploads and history preparation can outlast the lease.
	if lockID != "" {
		if err := wc.verifyLock(ctx, lockID); err != nil {
			return err
		}
	}

	// C: the current manifest, published under the state tag. It carries NO
	// history marker. manifestDesc is needed by async retention below.
	manifestDesc, err := wc.publishCurrentState(ctx, []ocispec.Descriptor{layerDesc}, annotations)
	if err != nil {
		return err
	}

	if wc.client.config.MaxVersions <= 0 {
		return nil
	}

	newVersionTag := wc.versionTagFor(nextVersion)
	if err := wc.publishMutableTag(ctx, historyDesc, newVersionTag); err != nil {
		// The state tag was published and verified ours at publication time
		// (it may be superseded by a later writer by the time the caller
		// observes this): report the failure as PARTIAL (state was visible,
		// history publication failed) instead of a whole-write rejection.
		// There is no rollback: the failed version tag is never re-applied
		// or deleted (false-failure preference: it may belong to a rival).
		return &PartialPublicationError{
			StateTag:   wc.stateTag,
			VersionTag: newVersionTag,
			Err:        err,
		}
	}

	// Automatic retention is disabled for ghcr.io (ghcrRegistry): no
	// automatic Delete, Packages-API fallback or tag cleanup is issued
	// there. History is still published and readable; the consequence is
	// that MaxVersions does not bound history on ghcr.io (it can grow
	// unbounded). Explicit Delete/DeleteWorkspace are unaffected.
	if wc.client.ghcrRegistry() {
		return nil
	}

	// Async retention: limits concurrent goroutines via semaphore.
	// The detached background context (context.Background) is intentional —
	// these cleanup operations must complete even if the parent context is
	// cancelled, ensuring version retention limits are enforced regardless
	// of the calling operation's lifecycle.
	sem := wc.client.retentionSem
	// Register the goroutine with the WaitGroup before attempting the
	// semaphore acquire: adding after the select leaves a window where
	// WaitForRetention can observe a zero counter and return while a
	// goroutine is about to be spawned.
	wc.client.retentionMu.Lock()
	wc.client.retentionWg.Add(1)
	wc.client.retentionMu.Unlock()
	select {
	case sem <- struct{}{}:
		go func() { // #nosec G118 -- intentionally continues after the caller's context is cancelled, with a 30s timeout
			defer wc.client.retentionWg.Done()
			defer func() { <-sem }()
			asyncCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			existing, listErr := wc.verifiedVersions(asyncCtx)
			if listErr != nil {
				slog.Warn("async retention: failed to list versions", "workspace", wc.stateID, "tag", wc.stateTag, "error", listErr)
				return
			}
			if !slices.Contains(existing, nextVersion) {
				existing = append(existing, nextVersion)
			}
			if err := wc.enforceVersionRetention(asyncCtx, manifestDesc, existing); err != nil {
				slog.Warn("async retention cleanup failed", "workspace", wc.stateID, "tag", wc.stateTag, "error", err)
			}
		}()
	default:
		wc.client.retentionWg.Done()
		slog.Warn("async retention skipped: too many cleanups in flight; history retention was not enforced for this write",
			"workspace", wc.stateID, "tag", wc.stateTag)
	}

	return nil
}

// packWorkspaceMarker builds and pushes the deterministic, zero-layer marker
// manifest for wc. The fixed created timestamp keeps the digest stable for the
// same exact workspace name.
func (wc *workspaceClient) packWorkspaceMarker(ctx context.Context) (ocispec.Descriptor, error) {
	configDesc, err := retryWithResult(ctx, func(ctx context.Context) (ocispec.Descriptor, error) {
		return oras.PushBytes(ctx, wc.client.repoClient.inner, ocispec.MediaTypeEmptyJSON, ocispec.DescriptorEmptyJSON.Data)
	})
	if err != nil {
		return ocispec.Descriptor{}, err
	}
	m := ocispec.Manifest{
		Versioned:    specs.Versioned{SchemaVersion: 2},
		MediaType:    ocispec.MediaTypeImageManifest,
		ArtifactType: artifactTypeWorkspaceMarker,
		Config:       configDesc,
		Layers:       []ocispec.Descriptor{},
		Annotations: map[string]string{
			annotationWorkspace: wc.stateID,
			annotationCreated:   workspaceMarkerCreated,
		},
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return ocispec.Descriptor{}, err
	}
	desc, err := retryWithResult(ctx, func(ctx context.Context) (ocispec.Descriptor, error) {
		return oras.PushBytes(ctx, wc.client.repoClient.inner, ocispec.MediaTypeImageManifest, raw)
	})
	if err != nil {
		return ocispec.Descriptor{}, err
	}
	desc.ArtifactType = artifactTypeWorkspaceMarker
	desc.Annotations = m.Annotations
	return desc, nil
}

// createWorkspaceMarker publishes the marker before any state manifest. A
// failure or ambiguous result is returned as-is: the caller must not publish
// state without its witness.
func (wc *workspaceClient) createWorkspaceMarker(ctx context.Context) error {
	desc, err := wc.packWorkspaceMarker(ctx)
	if err != nil {
		return fmt.Errorf("preparing workspace marker %q: %w", wc.markerTag, err)
	}
	if err := wc.publishMutableTag(ctx, desc, wc.markerTag); err != nil {
		return fmt.Errorf("publishing workspace marker %q before state: %w", wc.markerTag, err)
	}
	return nil
}

// checkWrite reports whether a validated marker already exists. The
// post-upload lock check in publishState remains independent of this one.
func (wc *workspaceClient) checkWrite(ctx context.Context, obs workspaceObservation, lockID string, size int) (bool, error) {
	sizeErr := wc.client.checkStateSize(size)
	if !obs.markerPresent || sizeErr != nil {
		if lockID != "" {
			if err := wc.verifyLock(ctx, lockID); err != nil {
				return false, err
			}
		}
		return false, sizeErr
	}

	var present bool
	checkMarker := func(ctx context.Context) error {
		var err error
		present, err = wc.verifiedMarkerPresent(ctx)
		if err == nil && present && !obs.statePresent {
			return wc.markerOnlyError()
		}
		return err
	}
	if lockID == "" {
		err := checkMarker(ctx)
		return present, err
	}

	group, readCtx := errgroup.WithContext(ctx)
	group.Go(func() error { return wc.verifyLock(readCtx, lockID) })
	group.Go(func() error { return checkMarker(readCtx) })
	err := group.Wait()
	return present, err
}

func (wc *workspaceClient) markerOnlyError() error {
	return fmt.Errorf("workspace %q has workspace marker %q but no current state: refusing to continue; recover the state or explicitly reset it with Delete (the marker is a witness, not a transaction)", wc.stateID, wc.markerTag)
}

// rejectMarkerOnly blocks Put/Lock on a valid marker without current state.
// Unlock, VerifyLock, and history reads deliberately do not call it.
func (wc *workspaceClient) rejectMarkerOnly(ctx context.Context, obs workspaceObservation) error {
	if !obs.markerPresent || obs.statePresent {
		return nil
	}
	present, err := wc.verifiedMarkerPresent(ctx)
	if err != nil {
		return err
	}
	if !present {
		return nil
	}
	return wc.markerOnlyError()
}

// verifiedMarkerPresent validates the marker's identity, exact artifact type,
// and zero layers. It returns false (not an error) only when the tag is
// genuinely absent; malformed or incomplete metadata propagates.
func (wc *workspaceClient) verifiedMarkerPresent(ctx context.Context) (bool, error) {
	m, _, _, err := tryDirectManifest(ctx, wc.client.repoClient.inner, wc.markerTag)
	if errors.Is(err, errNeedResolve) {
		// Keep the original descriptor pinned across content retries.
		_, found, err := wc.resolveVerifiedMarker(ctx)
		return found, err
	}
	if err != nil {
		return false, fmt.Errorf("verifying workspace marker %q: %w", wc.markerTag, err)
	}
	if err := validateWorkspaceMarker(m, wc.markerTag, wc.stateID); err != nil {
		return false, err
	}
	return true, nil
}

// resolveVerifiedMarker resolves and PINS the marker descriptor, then validates
// it. Deletion uses the pinned descriptor so a concurrent tag move cannot make
// the cleanup delete a foreign object.
func (wc *workspaceClient) resolveVerifiedMarker(ctx context.Context) (ocispec.Descriptor, bool, error) {
	desc, err := retryWithResult(ctx, func(ctx context.Context) (ocispec.Descriptor, error) {
		return wc.client.repoClient.inner.Resolve(ctx, wc.markerTag)
	})
	if err != nil {
		if isNotFound(err) {
			return ocispec.Descriptor{}, false, nil
		}
		return ocispec.Descriptor{}, false, err
	}
	var m ocispec.Manifest
	err = retry(ctx, func(ctx context.Context) error {
		var fetchErr error
		m, fetchErr = wc.fetchManifestByDesc(ctx, desc)
		return fetchErr
	})
	if err != nil {
		return ocispec.Descriptor{}, false, fmt.Errorf("verifying workspace marker %q: %w", wc.markerTag, err)
	}
	if err := validateWorkspaceMarker(m, wc.markerTag, wc.stateID); err != nil {
		return ocispec.Descriptor{}, false, err
	}
	return desc, true, nil
}

// Delete removes the state for the given stateID. Returns nil if no state exists.
//
// The repository is inventoried ONCE (T₀) and the resulting descriptors are
// pinned for the bounded delete retries: a transient delete failure followed by
// a concurrent writer publishing under the same tag must never make a retry
// delete the later writer's manifest. Before anything is deleted, every live
// alias of the state digest in T₀ must be removable by this operation: the
// state tag itself, the pinned marker when it shares that digest, an own
// version tag whose pinned manifest is this workspace's verified history for
// that tag, or a verified legacy state-<base>-vN history alias. Any other
// alias fails closed with ErrForeignAlias, because delete-by-digest would
// detach that tag too.
//
// Delete is also the explicit reset for marker-only state: the marker is
// validated and pinned BEFORE any destructive work, the current state is
// deleted first, and the marker last (skipped when both share one digest).
// Any earlier failure leaves the marker in place so the reset can be retried.
func (c *Client) Delete(ctx context.Context, stateID string) error {
	ctx, cancel := c.opContext(ctx)
	defer cancel()
	wc := newWorkspaceClient(c, stateID)
	if _, err := wc.checkWorkspace(ctx); err != nil {
		return err
	}

	var (
		markerDesc  ocispec.Descriptor
		markerFound bool
	)
	if c.config.WorkspaceLayout != WorkspaceLayoutLegacy {
		var err error
		markerDesc, markerFound, err = wc.resolveVerifiedMarker(ctx)
		if err != nil {
			return err
		}
	}

	// A missing repository holds no state to delete; a tag listed and then
	// gone still fails closed inside the inventory.
	inventory, err := c.inventoryCopyTags(ctx, true)
	if err != nil {
		return err
	}

	stateDesc, hasState := inventory[wc.stateTag]
	sameDigest := hasState && markerFound && stateDesc.Digest == markerDesc.Digest

	// Validate every digest this call will delete BEFORE the first delete, so a
	// refused Delete leaves state and marker intact and can be retried as-is.
	if hasState {
		check := func(tag string, desc ocispec.Descriptor) (bool, error) {
			return wc.removableStateAlias(ctx, tag, desc, markerDesc, markerFound)
		}
		if err := wc.checkDigestAliases(inventory, stateDesc, fmt.Sprintf("state tag %q", wc.stateTag), check); err != nil {
			return err
		}
	}
	if markerFound && !sameDigest {
		// The marker is deleted last and, like the state digest, only when
		// every alias on its digest is the marker itself.
		markerOnly := func(tag string, _ ocispec.Descriptor) (bool, error) {
			return tag == wc.markerTag, nil
		}
		if err := wc.checkDigestAliases(inventory, markerDesc, fmt.Sprintf("workspace marker %q", wc.markerTag), markerOnly); err != nil {
			return err
		}
	}

	if hasState {
		if err := retry(ctx, func(ctx context.Context) error {
			return wc.delete(ctx, stateDesc)
		}); err != nil {
			return err
		}
	}

	if !markerFound || sameDigest {
		// Nothing to remove, or one digest carried both the state tag and the
		// marker: the delete above already removed it.
		return nil
	}
	return retry(ctx, func(ctx context.Context) error {
		return wc.deleteDigestWithFallback(ctx, markerDesc, wc.markerTag)
	})
}

// checkDigestAliases fails with ErrForeignAlias — before anything is deleted —
// when T₀ shows a live alias of desc that removable rejects. Every alias is
// decided from the pinned T₀ descriptor; a verification failure (missing
// content, unreadable manifest) propagates instead of being guessed away.
func (wc *workspaceClient) checkDigestAliases(inventory map[string]ocispec.Descriptor, desc ocispec.Descriptor, label string, removable func(tag string, desc ocispec.Descriptor) (bool, error)) error {
	var foreign []string
	for tag, alias := range inventory {
		if alias.Digest != desc.Digest {
			continue
		}
		ok, err := removable(tag, alias)
		if err != nil {
			return err
		}
		if !ok {
			foreign = append(foreign, tag)
		}
	}
	if len(foreign) == 0 {
		return nil
	}
	slices.Sort(foreign)
	return fmt.Errorf("%w: manifest %s (%s) is also tagged %s; refusing to delete it", ErrForeignAlias, desc.Digest, label, strings.Join(foreign, ", "))
}

// removableStateAlias reports whether the inventory alias tag of desc may be
// removed together with the workspace's current state. Ownership is proven
// from the pinned descriptor: the marker only when it was validated onto the
// same digest, an own version tag only when its manifest is this workspace's
// verified history for that version, and a legacy state-<base>-vN tag only
// when its manifest proves workspace ownership (and, for Delete, version
// agreement).
func (wc *workspaceClient) removableStateAlias(ctx context.Context, tag string, desc, markerDesc ocispec.Descriptor, markerFound bool) (bool, error) {
	switch {
	case tag == wc.stateTag:
		return true, nil
	case tag == wc.markerTag:
		return markerFound && markerDesc.Digest == desc.Digest, nil
	case isVersionTagFor(tag, wc.versionTagBase):
		_, version, _ := splitStateVersionTag(tag)
		m, err := wc.fetchManifestByDesc(ctx, desc)
		if err != nil {
			return false, fmt.Errorf("verifying version alias %q of manifest %s: %w", tag, desc.Digest, err)
		}
		return isVerifiedHistoryManifest(&m, version), nil
	}
	if wc.client.config.WorkspaceLayout == WorkspaceLayoutLegacy {
		return wc.legacyHistoryAlias(ctx, tag, desc, true)
	}
	return false, nil
}

// legacyHistoryAlias verifies a legacy state-<base>-vN alias from the PINNED
// descriptor instead of re-resolving the mutable tag. Ownership is proven by
// the manifest's workspace annotation; requireVersionMatch additionally
// demands that any version annotations on the manifest agree with the tag —
// Delete removes exactly one manifest and needs that agreement, while
// DeleteWorkspace removes the whole workspace anyway.
func (wc *workspaceClient) legacyHistoryAlias(ctx context.Context, tag string, desc ocispec.Descriptor, requireVersionMatch bool) (bool, error) {
	prefix := wc.stateTag + stateVersionTagSeparator
	if !strings.HasPrefix(tag, prefix) {
		return false, nil
	}
	raw := strings.TrimPrefix(tag, prefix)
	version, err := strconv.Atoi(raw)
	if err != nil || version <= 0 || version > maxStateVersion || strconv.Itoa(version) != raw {
		return false, nil
	}
	m, err := fetchDecodedManifest(ctx, wc.client.repoClient.inner, desc, tag)
	if err != nil {
		if isNotFound(err) && !isMissingContent(err) {
			// The pinned content vanished between inventory and verification:
			// it cannot be proven ours, so it is not removable.
			return false, nil
		}
		return false, fmt.Errorf("verifying legacy history alias %q: %w", tag, err)
	}
	if m.Annotations[annotationWorkspace] != wc.stateID {
		return false, nil
	}
	if requireVersionMatch {
		if v, ok := m.Annotations[annotationStateVersion]; ok && v != raw {
			return false, nil
		}
		if v, ok := m.Annotations[annotationStateHistory]; ok && v != raw {
			return false, nil
		}
	}
	return true, nil
}

func (wc *workspaceClient) delete(ctx context.Context, desc ocispec.Descriptor) error {
	// Reuse the GHCR Packages API fallback: registries like ghcr.io return
	// HTTP 405 for manifest deletion. Non-GHCR registries without deletion
	// keep a clear error.
	return wc.deleteDigestWithFallback(ctx, desc, wc.stateTag)
}

// DeleteWorkspace removes state, locks, unlocked markers, retained state
// versions, and the workspace marker for one logical workspace. It is the
// operation backend adapters should use when implementing workspace deletion.
// The repository is inventoried ONCE (T₀) and grouped by digest; the marker is
// validated and pinned first and deleted last: any earlier failure retains the
// witness so the cleanup can be retried. A digest that carries at least one
// owned tag must carry ONLY owned-or-marker tags in T₀ — any other alias fails
// closed with ErrForeignAlias before the first delete, because delete-by-digest
// would detach it too. Each deletable group is removed exactly once through
// deleteDigestWithFallback with one of its owned tags as the fallback (GHCR
// anchor preservation); the marker digest is always the final deletion. Marker
// handling is absent in the legacy layout.
func (c *Client) DeleteWorkspace(ctx context.Context, stateID string) error {
	ctx, cancel := c.opContext(ctx)
	defer cancel()

	wc := newWorkspaceClient(c, stateID)
	wc.ghcrCache = &ghcrVersionCache{}
	if _, err := wc.checkWorkspace(ctx); err != nil {
		return err
	}

	var (
		markerDesc  ocispec.Descriptor
		markerFound bool
	)
	if c.config.WorkspaceLayout != WorkspaceLayoutLegacy {
		var err error
		markerDesc, markerFound, err = wc.resolveVerifiedMarker(ctx)
		if err != nil {
			return err
		}
	}

	// T₀: the one inventory this operation works from. It is deliberately
	// never refreshed mid-operation: an unlock anchor republished by the GHCR
	// fallback below is not part of T₀ by construction and must not be
	// re-classified while the deletion runs.
	inventory, err := c.inventoryCopyTags(ctx, true)
	if err != nil {
		return err
	}
	if c.config.WorkspaceLayout != WorkspaceLayoutLegacy && !markerFound {
		// The marker may have landed between the preflight resolve and the
		// inventory (a concurrent first Put): validate and pin it now — still
		// before any delete — so it is removed last from the pinned
		// descriptor, never by tag name.
		if _, ok := inventory[wc.markerTag]; ok {
			markerDesc, markerFound, err = wc.resolveVerifiedMarker(ctx)
			if err != nil {
				return err
			}
		}
	}

	groups := groupInventoryTags(inventory)

	// Validation pass over ALL groups before the first delete: classify every
	// digest that carries an owned tag and collect foreign aliases across the
	// whole repository, so a single foreign tag anywhere aborts with nothing
	// deleted.
	type plannedDelete struct {
		desc     ocispec.Descriptor
		fallback string
	}
	var (
		plan    []plannedDelete
		foreign []string
	)
	for _, key := range slices.Sorted(maps.Keys(groups)) {
		g := groups[key]
		isMarkerGroup := markerFound && g.desc.Digest == markerDesc.Digest
		owned := make([]string, 0, len(g.tags))
		var notOwned []string
		for _, tag := range g.tags {
			isOwned, err := wc.ownedWorkspaceTag(ctx, tag, g.desc)
			if err != nil {
				return err
			}
			if isOwned {
				owned = append(owned, tag)
			} else {
				notOwned = append(notOwned, tag)
			}
		}
		if len(owned) == 0 && !isMarkerGroup {
			// Not this workspace's business: no owned tag points here.
			continue
		}
		// Delete-by-digest detaches every alias, so each one must be ours.
		foreign = append(foreign, notOwned...)
		if isMarkerGroup {
			// Checked above for foreign aliases, removed last below.
			continue
		}
		plan = append(plan, plannedDelete{desc: g.desc, fallback: preferredDeletionTag(wc, owned)})
	}
	if len(foreign) > 0 {
		slices.Sort(foreign)
		return fmt.Errorf("%w: tags %s alias manifests this operation cannot remove exclusively; nothing was deleted", ErrForeignAlias, strings.Join(foreign, ", "))
	}

	// Deterministic order that mirrors the historical sorted-tag walk: groups
	// are keyed by their fallback tag, and the marker digest is always last.
	slices.SortFunc(plan, func(a, b plannedDelete) int { return strings.Compare(a.fallback, b.fallback) })
	for _, d := range plan {
		if err := retry(ctx, func(ctx context.Context) error {
			return wc.deleteDigestWithFallback(ctx, d.desc, d.fallback)
		}); err != nil {
			return err
		}
	}
	if markerFound {
		if err := retry(ctx, func(ctx context.Context) error {
			return wc.deleteDigestWithFallback(ctx, markerDesc, wc.markerTag)
		}); err != nil {
			return err
		}
	}
	return nil
}

// ownedWorkspaceTag reports whether tag — resolved in T₀ to desc — is this
// workspace's to remove during DeleteWorkspace: a provider-owned mutable tag,
// an own stver-* version tag, or a legacy state-<base>-vN history tag proven
// from the pinned descriptor.
func (wc *workspaceClient) ownedWorkspaceTag(ctx context.Context, tag string, desc ocispec.Descriptor) (bool, error) {
	switch {
	case tag == wc.stateTag, tag == wc.lockTag, tag == wc.unlockedTag:
		return true, nil
	case tag == wc.markerTag:
		// The marker only exists in the hashed layout; in legacy a literal
		// wsmeta-* tag is unrelated namespace.
		return wc.client.config.WorkspaceLayout != WorkspaceLayoutLegacy, nil
	case isVersionTagFor(tag, wc.versionTagBase):
		return true, nil
	}
	if wc.client.config.WorkspaceLayout == WorkspaceLayoutLegacy {
		return wc.legacyHistoryAlias(ctx, tag, desc, false)
	}
	return false, nil
}

// preferredDeletionTag picks the fallback tag for one digest deletion: a
// provider-owned mutable tag in fixed preference order (state first, matching
// the historical per-tag delete order), falling back to the group's first
// sorted owned tag.
//
// DeleteWorkspace deletes groups in ascending fallback-tag order and the
// marker digest is never in the plan, so the state group (fallback state-*)
// always goes before the marker. The prefixes make that ordering structural:
// "state-" < "stver-" < "locked-" < "unlocked-" < "wsmeta-".
func preferredDeletionTag(wc *workspaceClient, owned []string) string {
	for _, pref := range []string{wc.stateTag, wc.lockTag, wc.unlockedTag} {
		if slices.Contains(owned, pref) {
			return pref
		}
	}
	return owned[0]
}

// groupInventoryTags groups an inventory's tags by manifest digest, pinning
// each group to one inventoried descriptor (the first tag in sorted order).
// Tags within a group are sorted so every consumer sees a deterministic order.
func groupInventoryTags(inventory map[string]ocispec.Descriptor) map[string]*digestGroup {
	byDigest := make(map[string][]string, len(inventory))
	for tag, desc := range inventory {
		byDigest[desc.Digest.String()] = append(byDigest[desc.Digest.String()], tag)
	}
	groups := make(map[string]*digestGroup, len(byDigest))
	for key, tags := range byDigest {
		slices.Sort(tags)
		groups[key] = &digestGroup{desc: inventory[tags[0]], tags: tags}
	}
	return groups
}

// effectiveLockStabilityDelay returns the configured stability wait, falling
// back to the default when unset or non-positive.
func (c *Client) effectiveLockStabilityDelay() time.Duration {
	if c.config.LockStabilityDelay > 0 {
		return c.config.LockStabilityDelay
	}
	return defaultLockStabilityDelay
}

// Lock acquires a lock for the given stateID. Returns the lock ID on success.
// It returns *LockError on contention or *StrandedLockError if publication
// succeeded but verification and cleanup both failed.
func (c *Client) Lock(ctx context.Context, stateID string, info LockInfo) (string, error) {
	ctx, cancel := c.opContext(ctx)
	defer cancel()
	wc := newWorkspaceClient(c, stateID)
	return wc.acquire(ctx, info)
}

func (wc *workspaceClient) acquire(ctx context.Context, info LockInfo) (string, error) {
	c := wc.client
	obs, err := wc.checkBeforeLockRead(ctx)
	if err != nil {
		return "", err
	}
	if c.config.WorkspaceLayout != WorkspaceLayoutLegacy {
		// Lock never creates a marker, preserving Lock→Get→Put first use. It
		// rejects marker-only state (an interrupted/lost initialization).
		if err := wc.rejectMarkerOnly(ctx, obs); err != nil {
			return "", err
		}
	}
	if wc.update != nil {
		wc.update.hint = obs
	}
	wc.lockListed = c.ghcrRegistry() && slices.Contains(obs.reservedTags, wc.lockTag)
	return wc.lock(ctx, &info)
}

// lock acquires a distributed lock for the workspace using generation-based
// optimistic concurrency control.
//
// Pre:  ctx is non-nil; info is non-nil with a non-empty ID field.
// Post: on success, returns info.ID and the lock tag references a manifest with
//
//	Generation == previous_generation+1 and HolderID == info.ID.
//	On contention, returns *LockError. If verification and cleanup both fail
//	after publication, returns *StrandedLockError.
//
// Bounding function (termination): the function does not loop; it performs at
// most one stale-lock clear followed by one tag+verify attempt. All retries are
// delegated to retry/retryWithResult with a finite attempt bound.
func (wc *workspaceClient) lock(ctx context.Context, info *LockInfo) (string, error) {
	if info == nil || info.ID == "" {
		return "", fmt.Errorf("lock info with a non-empty ID is required")
	}

	var (
		currentGen *lockManifestData
		lockM      ocispec.Manifest
		lockDesc   ocispec.Descriptor
		err        error
	)
	if wc.lockListed {
		// The listing only selects GET vs HEAD. Always read the current
		// lock, even when the listing omitted it.
		lockM, lockDesc, err = wc.readLock(ctx)
	} else {
		lockM, lockDesc, err = wc.fetchManifestWithDesc(ctx, wc.lockTag)
	}
	if err != nil {
		if !isNotFound(err) || isMissingContent(err) {
			return "", fmt.Errorf("failed to read current lock state: %w", err)
		}
	}
	if err == nil {
		currentGen, err = parseLockManifestData(&lockM)
		if err != nil {
			return "", fmt.Errorf("failed to parse current lock metadata: %w", err)
		}

		existing, parseErr := parseLockInfo(&lockM, wc.stateTag)
		if parseErr != nil {
			return "", fmt.Errorf("failed to parse current lock info: %w", parseErr)
		}
		if existing != nil && existing.ID != "" {
			if !wc.isLockStale(currentGen) {
				return "", &LockError{Info: existing, Err: errStateLocked}
			}
			if err := wc.clearLock(ctx, lockDesc, false); err != nil {
				return "", err
			}
		}
	}

	newGeneration := int64(1)
	if currentGen != nil && currentGen.Generation > 0 {
		newGeneration = currentGen.Generation + 1
	}

	leaseExpiry := int64(0)
	if wc.client.config.LockTTL > 0 {
		leaseExpiry = time.Now().UTC().Add(wc.client.config.LockTTL).UnixNano()
	}

	info.Path = wc.stateTag
	infoBytes, err := json.Marshal(info)
	if err != nil {
		return "", err
	}

	// Only the empty config blob can be uploaded during preparation.
	prepared, err := retryWithResult(ctx, func(ctx context.Context) (preparedLock, error) {
		return wc.prepareLock(ctx, string(infoBytes), newGeneration, leaseExpiry, info.ID)
	})
	if err != nil {
		return "", err
	}
	if isStoredLeaseExpired(&lockManifestData{LeaseExpiry: leaseExpiry}) {
		return "", fmt.Errorf("lock lease for tag %q expired before publication", wc.lockTag)
	}

	manifestDesc := prepared.desc
	publishErr := wc.publishLock(ctx, prepared, wc.lockTag)
	movedLock := func(held *ocispec.Manifest) error {
		data, err := parseLockManifestData(held)
		if err != nil {
			return publishErr
		}
		existing, err := parseLockInfo(held, wc.stateTag)
		if err != nil || existing == nil || existing.ID == "" || existing.ID == info.ID {
			return publishErr
		}
		if id := held.Annotations[annotationLockID]; id != "" && id != existing.ID {
			return publishErr
		}
		if data.HolderID != "" && data.HolderID != existing.ID {
			return publishErr
		}
		return &LockError{
			Info: existing,
			Err:  fmt.Errorf("%w: lock tag %q moved during acquisition: %w", errStateLocked, wc.lockTag, publishErr),
		}
	}
	if publishErr != nil {
		if !errors.Is(publishErr, ErrMutableTagMoved) {
			return "", publishErr
		}
		held, desc, fetchErr := wc.fetchManifestWithDesc(ctx, wc.lockTag)
		if fetchErr != nil {
			return "", publishErr
		}
		if desc.Digest != manifestDesc.Digest {
			return "", movedLock(&held)
		}
		// The expected manifest landed. Verify it normally, without another push.
	}

	// Post-write verification: one fetch, both parses — ensure we hold the lock.
	// The cleanup is a no-op whenever the tag has moved, which is the only way
	// parsing can fail: content addressing guarantees our own digest fetches
	// back our own bytes. A cleanup FAILURE is never swallowed: it is
	// surfaced together with the original verification failure so the caller
	// knows the workspace may remain locked and can inspect/recover.
	cleanupOurTag := func() error {
		// Detached, bounded context: the caller's ctx may already be
		// cancelled at every cleanup call site (the stability-window branch
		// literally runs on a cancelled context), and cleanup on a cancelled
		// context is a no-op that strands the lock until TTL expiry. The
		// digest check below still guards against clearing a rival's tag.
		cleanupCtx, cancel := context.WithTimeout(context.Background(), lockCleanupTimeout)
		defer cancel()
		d, err := retryWithResult(cleanupCtx, func(ctx context.Context) (ocispec.Descriptor, error) {
			return wc.client.repoClient.inner.Resolve(ctx, wc.lockTag)
		})
		if err != nil {
			if isNotFound(err) {
				// Confirmed absent: the lock is already gone — idempotent
				// success, nothing stranded to clean.
				return nil
			}
			return fmt.Errorf("lock-tag cleanup after failed verification: could not confirm the state of lock tag %q: %w", wc.lockTag, err)
		}
		if d.Digest != manifestDesc.Digest {
			// The tag moved: nothing of ours to clean, and nothing stranded.
			return nil
		}
		if err := wc.clearLock(cleanupCtx, d, false); err != nil {
			return fmt.Errorf("lock-tag cleanup after failed verification: %w", err)
		}
		return nil
	}

	// failVerification surfaces the verification failure, attaching any
	// cleanup failure so a stranded lock is visible instead of silent.
	failVerification := func(err error) error {
		if cleanupErr := cleanupOurTag(); cleanupErr != nil {
			return &StrandedLockError{
				LockTag:         wc.lockTag,
				LockID:          info.ID,
				VerificationErr: err,
				CleanupErr:      cleanupErr,
			}
		}
		return err
	}

	held, heldDesc, err := wc.readLock(ctx)
	if err != nil {
		return "", failVerification(fmt.Errorf("failed to verify lock acquisition: %w", err))
	}
	if publishErr != nil && heldDesc.Digest != manifestDesc.Digest {
		return "", movedLock(&held)
	}
	verified, err := parseLockManifestData(&held)
	if err != nil {
		return "", failVerification(fmt.Errorf("failed to verify lock acquisition: %w", err))
	}
	if verified.Generation != newGeneration || verified.HolderID != info.ID {
		if publishErr != nil {
			return "", failVerification(fmt.Errorf("failed to verify recovered lock %q: unexpected generation or holder", wc.lockTag))
		}
		existing, _ := parseLockInfo(&held, wc.stateTag)
		return "", &LockError{Info: existing, Err: fmt.Errorf("%w (lost race)", errStateLocked)}
	}

	// Stability re-read after a short, context-cancellable wait. OCI tags are
	// last-writer-wins — registries offer no CAS/If-Match — so a rival that
	// tags the lock after our first verification would otherwise go undetected.
	// This narrows the race window but does NOT eliminate it: a rival can
	// still win immediately after this second read. Generation + read-back is
	// a mitigation, not strong mutual exclusion.
	delay := wc.client.effectiveLockStabilityDelay()
	timer := time.NewTimer(delay)
	defer timer.Stop()
	if wc.update != nil {
		wc.prefetchUpdate(ctx, delay)
		phasetrace.Set(ctx, "wait")
	}
	select {
	case <-ctx.Done():
		return "", failVerification(ctx.Err())
	case <-timer.C:
		if wc.update != nil {
			phasetrace.Set(ctx, "lock")
		}
	}

	// A different digest is not ours to clear. After an ambiguous publish,
	// report contention only when the read confirms a different holder.
	stable, stableDesc, err := wc.readLock(ctx)
	if err != nil {
		return "", failVerification(fmt.Errorf("failed to confirm lock stability: %w", err))
	}
	if stableDesc.Digest != manifestDesc.Digest {
		if publishErr != nil {
			return "", movedLock(&stable)
		}
		existing, _ := parseLockInfo(&stable, wc.stateTag)
		return "", &LockError{Info: existing, Err: fmt.Errorf("%w (lost race)", errStateLocked)}
	}
	stableData, err := parseLockManifestData(&stable)
	if err != nil || stableData.Generation != newGeneration || stableData.HolderID != info.ID {
		if publishErr != nil {
			if err == nil {
				err = fmt.Errorf("unexpected generation or holder")
			}
			return "", failVerification(fmt.Errorf("failed to confirm recovered lock stability: %w", err))
		}
		existing, _ := parseLockInfo(&stable, wc.stateTag)
		return "", &LockError{Info: existing, Err: fmt.Errorf("%w (lost race)", errStateLocked)}
	}
	if publishErr != nil && isStoredLeaseExpired(stableData) {
		return "", failVerification(fmt.Errorf("recovered lock for tag %q expired before acquisition could be verified", wc.lockTag))
	}

	if wc.update != nil {
		wc.update.lockDigest = stableDesc.Digest.String()
		wc.update.lease = stableData
		// The verified lock references this immutable blob, so later
		// publications within the same Update can reuse it.
		if isEmptyJSONDescriptor(stable.Config) {
			wc.update.config = &stable.Config
		}
	}
	return info.ID, nil
}

// Unlock releases the lock for the given stateID. Returns nil if no lock exists.
func (c *Client) Unlock(ctx context.Context, stateID, lockID string) error {
	ctx, cancel := c.opContext(ctx)
	defer cancel()
	wc := newWorkspaceClient(c, stateID)
	if _, err := wc.checkBeforeLockRead(ctx); err != nil {
		return err
	}
	return wc.unlock(ctx, lockID)
}

// VerifyLock reports whether the lock for stateID is still held by lockID: it
// reads the lock tag, compares the lock holder ID, and — after the holder
// matches — rejects a STORED positive lease_expiry already past the
// verifier's wall clock (the stored expiry governs, NOT the verifier's
// configured LockTTL; LeaseExpiry = 0 remains non-expiring). It returns an
// error when the lock is gone, held by a different holder, past its stored
// lease, or the check itself fails.
// There is no CAS on OCI tags and registries do not enforce leases, so a
// caller cannot close the race between a successful VerifyLock and a
// subsequent Put — this is a best-effort ownership check (the W1 window is
// unchanged; clock skew between holders is unmodeled).
func (c *Client) VerifyLock(ctx context.Context, stateID, lockID string) error {
	ctx, cancel := c.opContext(ctx)
	defer cancel()
	wc := newWorkspaceClient(c, stateID)
	if _, err := wc.checkBeforeLockRead(ctx); err != nil {
		return err
	}
	return wc.verifyLock(ctx, lockID)
}

// readLock is for a lock expected to exist. Initial acquisition still
// resolves first so an uncontended miss costs just one HEAD.
func (wc *workspaceClient) readLock(ctx context.Context) (ocispec.Manifest, ocispec.Descriptor, error) {
	m, d, err := fetchTagManifest(ctx, wc.client.repoClient.inner, wc.lockTag)
	if err != nil {
		return ocispec.Manifest{}, ocispec.Descriptor{}, err
	}
	if err := validateWorkspaceManifest(m, wc.lockTag, wc.stateID); err != nil {
		return ocispec.Manifest{}, ocispec.Descriptor{}, err
	}
	if g := wc.update; g != nil && g.lockDigest != "" && g.lockDigest != d.Digest.String() {
		return ocispec.Manifest{}, ocispec.Descriptor{}, fmt.Errorf("lock %q changed during update", wc.lockTag)
	}
	return m, d, nil
}

func (wc *workspaceClient) verifyLock(ctx context.Context, lockID string) error {
	fm, _, err := wc.readLock(ctx)
	if err != nil {
		if isNotFound(err) && !isMissingContent(err) {
			return fmt.Errorf("lock for %q no longer exists", wc.lockTag)
		}
		return fmt.Errorf("failed to verify lock: %w", err)
	}
	existing, err := parseLockInfo(&fm, wc.stateTag)
	if err != nil {
		return fmt.Errorf("failed to verify lock: %w", err)
	}
	if existing == nil || existing.ID == "" {
		// Includes the "unlocked-" marker case: the tag points at a
		// manifest with no holder.
		return fmt.Errorf("lock for %q no longer exists", wc.lockTag)
	}
	if existing.ID != lockID {
		return fmt.Errorf("lock for %q is held by %q, not %q", wc.lockTag, existing.ID, lockID)
	}
	// Stored-lease enforcement: the manifest's own lease_expiry decides, not
	// the verifier's configured LockTTL (the holder and a rival may have
	// different TTL configs; the stored value is what was agreed at
	// acquisition). LeaseExpiry = 0 remains non-expiring. Takeover staleness
	// (isLockStale) is a separate, config-TTL-based check on the next Lock.
	lease, err := parseLockManifestData(&fm)
	if err != nil {
		return fmt.Errorf("failed to verify lock: %w", err)
	}
	if isStoredLeaseExpired(lease) {
		return fmt.Errorf("lock for %q expired: stored lease_expiry is in the past (%s; checked with the local clock; clock skew between holders is unmodeled)",
			wc.lockTag, time.Unix(0, lease.LeaseExpiry).UTC().Format(time.RFC3339Nano))
	}
	return nil
}

// isStoredLeaseExpired reports whether a stored positive lease_expiry is
// already past according to the local wall clock. The verifier's configured
// LockTTL is deliberately ignored here: the manifest's stored expiry is the
// shared fact both sides agree on. LeaseExpiry <= 0 means non-expiring.
func isStoredLeaseExpired(data *lockManifestData) bool {
	if data == nil || data.LeaseExpiry <= 0 {
		return false
	}
	return time.Now().UTC().UnixNano() > data.LeaseExpiry
}

// mutableTagObservationLimit bounds how often the tag is OBSERVED after a
// transient mutable-tag publication failure before failing closed. The tag
// is never re-applied after a transient failure: a Resolve→Tag reapply is
// itself a clobber window (rivals can publish between the 404 and a re-Tag).
const mutableTagObservationLimit = 3

// mutableTagObservationDelay is the backoff base between observation
// attempts; the worst-case bounded wait is 1.5 seconds (0.5s + 1.0s before
// the final observation). The publication is never re-applied on an unknown
// tag state, so no longer wait is needed.
const mutableTagObservationDelay = 500 * time.Millisecond

// tagPrePushNotFoundRetryLimit bounds the total Tag attempts made by ONE
// call of the helper below when the pinned ORAS manifestStore.Tag pre-push
// Fetch reports the manifest absent.
const tagPrePushNotFoundRetryLimit = 3

// tagPrePushNotFoundRetryDelay is the fixed, context-cancellable backoff
// between attempts (worst-case added wait: 200ms before the third attempt).
const tagPrePushNotFoundRetryDelay = 100 * time.Millisecond

// tagPrePushNotFoundRetry issues a Tag call on repo, retrying ONLY the
// sentinel errdef.ErrNotFound — which the pinned ORAS manifestStore.Tag
// produces when its PRE-PUSH Fetch (a plain GET of the manifest digest)
// reports the manifest absent (registry/remote/repository.go: Tag → Fetch;
// Fetch maps GET 404 to fmt.Errorf("%s: %w", digest, errdef.ErrNotFound)).
//
// Why retry at all: intermittent digest-not-found errors have been observed
// during initial GHCR lock acquisition (unchanged source, successful rerun).
// Delayed availability of a freshly pushed manifest is the hypothesis this
// retry accommodates: a manifest pushed moments earlier can 404 on that digest
// GET even though the tag PUT itself would succeed. The helper handles exactly
// the pinned ORAS pre-PUT GET-404 path and nothing else.
//
// Scope of the 3-attempt cap: it bounds ONE helper call. Callers must never
// wrap this helper in an outer blind retry: a transient PUT failure keeps
// its fail-closed observation handling (publishMutableTag), so no retry
// loop replays a mutable-tag PUT whose response was lost. A pure
// ErrNotFound exhaustion is NOT transient and is surfaced as-is.
//
// KNOWN LIMITATION — accepted, NOT concurrency-safe: OCI tags are
// unconditional last-writer-wins (no CAS). Between a 404 and the retried
// PUT, a rival can publish its own intent under the tag, and this retry
// overwrites it; that stale-intent window is deliberately accepted to
// unblock eventually-consistent registries. This must never be described as
// compare-and-swap or as making tag publication concurrency-safe.
// Everything else stays fail-closed: any other error is returned
// immediately — including a tag PUT that failed with an HTTP 404
// ErrorResponse, which is a remote errcode.ErrorResponse, NOT
// errdef.ErrNotFound — and transient PUT failures keep their existing
// per-callsite handling (observation in publishMutableTag).
func tagPrePushNotFoundRetry(ctx context.Context, repo orasRepository, desc ocispec.Descriptor, reference string) error {
	for attempt := 1; ; attempt++ {
		err := repo.Tag(ctx, desc, reference)
		if err == nil || !errors.Is(err, errdef.ErrNotFound) || attempt == tagPrePushNotFoundRetryLimit {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w: tag %q retry aborted before attempt %d after pre-push not-found: %w",
				ctx.Err(), reference, attempt+1, err)
		case <-time.After(tagPrePushNotFoundRetryDelay):
		}
	}
}

// publishMutableTag publishes desc under tag via a plain Tag PUT, with
// observation instead of blind retry after a transient (response-lost or
// failed) result.
//
// This is NOT CAS and does not claim to be: on the normal/ambiguous PUT
// path (success, or transient failure handled by observation) the existing
// last-writer-wins and fail-closed handling is unchanged, and what this
// prevents is the BLIND reapplication of a publication whose response was
// lost: a retried tag PUT cannot silently overwrite a rival that published
// in the gap, and an ambiguous result fails closed instead of being
// re-applied. The one deliberate exception below (pre-push digest GET 404)
// DOES add a stale-intent window; see tagPrePushNotFoundRetry.
//
// The one deliberate exception to "never re-apply" is the pre-push digest
// GET 404 (tagPrePushNotFoundRetry): it is a pre-publication failure — no
// tag PUT was issued yet — so retrying it cannot replay an ambiguous PUT.
// It still adds a stale-intent window (a rival can publish between
// attempts) and is not CAS; see tagPrePushNotFoundRetry.
//
//   - initial Tag succeeds          → done.
//   - Tag fails with pre-push 404   → bounded retry (stale-intent window
//     accepted; see tagPrePushNotFoundRetry).
//   - Tag fails non-transiently     → surface the error (no observation).
//   - Tag fails transiently         → observeMutableTag (below).
func (wc *workspaceClient) publishMutableTag(ctx context.Context, desc ocispec.Descriptor, tag string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tagErr := tagPrePushNotFoundRetry(ctx, wc.client.repoClient.inner, desc, tag)
	if tagErr == nil {
		return nil
	}
	if !isTransientError(tagErr) {
		return tagErr
	}
	return wc.observeMutableTag(ctx, desc, tag, tagErr)
}

// observeMutableTag reacts to a transient publication failure by observing
// the tag before ever re-tagging:
//
//   - resolves to desc.Digest → the response was lost, the publication landed:
//     success, no second Tag is issued.
//   - resolves to a foreign digest → ErrMutableTagMoved, no re-tag.
//   - not found → the lost response did not publish, but the tag is NEVER
//     re-applied: Resolve→Tag is itself a clobber window (a rival can publish
//     between the 404 and a re-Tag), so the publication fails closed.
//   - ambiguous (transient resolve error, or the bound exhausted) → fail
//     closed with ErrMutableTagMoved: false failure is preferable to
//     silently overwriting a possibly newer publication.
//
// All waits are bounded and context-cancellable; cancellation identity
// (context.Canceled / context.DeadlineExceeded) is preserved on fail-closed
// errors.
func (wc *workspaceClient) observeMutableTag(ctx context.Context, desc ocispec.Descriptor, tag string, initialErr error) error {
	failClosed := func(detail string, cause error) error {
		err := fmt.Errorf("%w: state of tag %q unknown after transient publish error (%w); %s; refusing to re-apply, a re-tag could overwrite a newer publication",
			ErrMutableTagMoved, tag, initialErr, detail)
		if cause != nil {
			return fmt.Errorf("%w: %w", err, cause)
		}
		return err
	}

	for attempt := 1; attempt <= mutableTagObservationLimit; attempt++ {
		if err := ctx.Err(); err != nil {
			return failClosed("observation cancelled", err)
		}
		current, resolveErr := wc.client.repoClient.inner.Resolve(ctx, tag)
		switch {
		case resolveErr == nil:
			if current.Digest == desc.Digest {
				// The initial response was lost, but the publication landed.
				return nil
			}
			return fmt.Errorf("%w: tag %q points at %s, not this attempt's digest %s; refusing to overwrite",
				ErrMutableTagMoved, tag, current.Digest, desc.Digest)
		case isNotFound(resolveErr):
			// KNOWN absent (not unknown state): the lost response did not
			// publish. Fail closed — a Resolve(404)→Tag re-apply is itself a
			// clobber window (a rival can publish between the 404 and a
			// re-Tag).
			return fmt.Errorf("%w: tag %q confirmed absent after transient publish error (%w), observation %d of %d; refusing to re-apply, a Resolve(404)→Tag reapply is a clobber window",
				ErrMutableTagMoved, tag, initialErr, attempt, mutableTagObservationLimit)
		case isTransientError(resolveErr):
			// Observation itself failed transiently: bounded re-observation,
			// never a re-Tag on an unknown tag state.
		default:
			// Non-transient observation error: ambiguous, fail closed.
			return failClosed(fmt.Sprintf("unresolvable after %d attempt(s)", attempt), resolveErr)
		}
		if attempt < mutableTagObservationLimit {
			select {
			case <-ctx.Done():
				return failClosed("observation cancelled", ctx.Err())
			case <-time.After(time.Duration(attempt) * mutableTagObservationDelay):
			}
		}
	}
	return failClosed(fmt.Sprintf("%d observations did not disambiguate", mutableTagObservationLimit), initialErr)
}

func (wc *workspaceClient) unlock(ctx context.Context, id string) error {
	if id == "" {
		return errors.New("lock ID is required")
	}
	// Update already verified the exact lock manifest at acquisition. With
	// a valid existing marker, no write is needed before the final digest
	// check. Keep the ordinary ownership read before any marker creation.
	if g := wc.update; g != nil && g.lockDigest != "" && g.lease != nil &&
		g.lease.HolderID == id && wc.client.ghcrRegistry() && slices.Contains(g.hint.reservedTags, wc.unlockedTag) {
		if g.unlockMarker != nil {
			return wc.retagPrepared(ctx, *g.unlockMarker, g.lockDigest, true)
		}
		if marker, ok := wc.directUnlockedMarker(ctx); ok {
			return wc.retagPrepared(ctx, marker, g.lockDigest, true)
		}
	}
	fm, desc, err := wc.readLock(ctx)
	if err != nil {
		if isNotFound(err) && !isMissingContent(err) {
			return nil
		}
		return err
	}

	existing, err := parseLockInfo(&fm, wc.stateTag)
	if err != nil {
		return err
	}
	if existing == nil || existing.ID == "" {
		return nil
	}
	if existing.ID != id {
		return fmt.Errorf("lock ID mismatch: held by %q", existing.ID)
	}

	// Only explicit Unlock may wait out a stale read of its own lock.
	return wc.clearLock(ctx, desc, true)
}

// List returns all workspace names stored in the OCI repository.
func (c *Client) List(ctx context.Context) ([]string, error) {
	ctx, cancel := c.opContext(ctx)
	defer cancel()
	if c.config.WorkspaceLayout == WorkspaceLayoutLegacy {
		return listLegacyWorkspaces(ctx, c.repoClient)
	}
	return listWorkspacesFromTags(ctx, c.repoClient)
}

// WorkspaceExists reports whether the named workspace exists, probing only
// that workspace's own tags instead of enumerating the repository like List.
// The answer matches List's membership for the name: the hashed layout
// requires a verifiable current-state tag or workspace marker; the legacy
// layout decides from the workspace's literal or hashed state tag, and a tag
// that proves another workspace's retained history (state-foo-v1 while it is
// history of foo) does not make that name exist.
//
// One documented discrepancy: listLegacyWorkspaces validates at most
// legacyVersionWorkspaceValidationLimitPerBase version-shaped tags per base
// and omits the middle candidates beyond that bound, so List can drop an
// exact literal workspace (state-foo-v9 among more than 16 candidates) while
// this lookup still answers for it. Reproducing that bound would need the
// enumeration this API exists to avoid, and the bound is a listing read
// limit, not an ownership rule.
//
// This is neither CAS nor repository-wide validation: tags can move after the
// probe, and List/state operations still reject a mixed-layout repository
// that this probe never inventories.
func (c *Client) WorkspaceExists(ctx context.Context, stateID string) (bool, error) {
	ctx, cancel := c.opContext(ctx)
	defer cancel()
	if c.config.WorkspaceLayout == WorkspaceLayoutLegacy {
		exists, err := legacyWorkspaceExists(ctx, c.repoClient, stateID)
		if err != nil || exists || stateID != "default" {
			return exists, err
		}
		// The listing reports the implicit "default" of a repository with no
		// state; only the listing can prove that absence, so a negative
		// probe of "default" falls back to it.
		names, err := listLegacyWorkspaces(ctx, c.repoClient)
		if err != nil {
			return false, err
		}
		return slices.Contains(names, "default"), nil
	}
	return c.hashedWorkspaceExists(ctx, stateID)
}

// hashedWorkspaceExists probes this workspace's own state tag first and its
// workspace marker second, applying the same identity rules List uses for the
// tags it discovers.
func (c *Client) hashedWorkspaceExists(ctx context.Context, stateID string) (bool, error) {
	wc := newWorkspaceClient(c, stateID)
	name, _, err := workspaceIdentityFromTag(ctx, c.repoClient, wc.stateTag)
	switch {
	case err == nil:
		return name == stateID, nil
	case isNotFound(err) && !isMissingContent(err):
		// No current state: the marker alone still witnesses the workspace.
	default:
		return false, err
	}
	m, _, err := resolveAndFetchManifest(ctx, c.repoClient.inner, wc.markerTag)
	switch {
	case err == nil:
		if err := validateWorkspaceMarker(m, wc.markerTag, stateID); err != nil {
			return false, err
		}
		return true, nil
	case isNotFound(err) && !isMissingContent(err):
		return false, nil
	default:
		return false, err
	}
}

// Close waits for all in-flight background retention work to finish.
// It is safe to call multiple times. Consumers should prefer Close over
// depending on retention implementation details.
func (c *Client) Close() error {
	c.waitRetention()
	return nil
}

// waitRetention waits for in-flight retention with the spawn mutex held, so a
// concurrent Put either registers before the wait or after it returns; it never
// Adds while Wait is running.
func (c *Client) waitRetention() {
	c.retentionMu.Lock()
	defer c.retentionMu.Unlock()
	c.retentionWg.Wait()
}

// WaitForRetention blocks until all in-flight async retention goroutines complete.
// Deprecated: use Close for lifecycle management. Kept for compatibility and tests.
func (c *Client) WaitForRetention() {
	c.waitRetention()
}

// ─── workspaceClient helpers ──────────────────────────────────────────────────

// packStateManifestAnnotated packs the state manifest with caller-provided
// annotations, so a publication can be re-pushed with identical bytes (one
// stable digest) instead of minting a fresh updated_at per attempt.
func (wc *workspaceClient) packStateManifestAnnotated(ctx context.Context, layers []ocispec.Descriptor, annotations map[string]string) (ocispec.Descriptor, error) {
	return oras.PackManifest(ctx, wc.client.repoClient.inner, oras.PackManifestVersion1_1, artifactTypeState, wc.stateOptions(layers, annotations))
}

func (wc *workspaceClient) stateOptions(layers []ocispec.Descriptor, annotations map[string]string) oras.PackManifestOptions {
	opts := oras.PackManifestOptions{Layers: layers, ManifestAnnotations: annotations}
	if wc.update != nil {
		opts.ConfigDescriptor = wc.update.config
	}
	return opts
}

// discardPusher lets PackManifest compute a manifest's descriptor — and
// therefore its digest — without publishing it. PackManifestN returns an empty
// descriptor on push error, and response-loss observation needs the expected
// digest up front.
type discardPusher struct{}

func (discardPusher) Push(context.Context, ocispec.Descriptor, io.Reader) error { return nil }

// publishCurrentState publishes C, the current-state manifest, under the state
// tag and returns its descriptor (async retention needs it).
//
// The manifest is packed and published with ONE tag-addressed manifest PUT
// (PackManifestN): no digest-addressed manifest is written first, so a failed
// or lost tag PUT cannot leave an untagged manifest behind. That single PUT is
// deliberately NOT wrapped in the content-addressed retry: a transient failure
// is resolved by observing the tag with the pre-computed expected digest, never
// by re-applying it (observeMutableTag). This is not CAS.
//
// Callers must pass a fixed annotationCreated (put does): the expected digest
// is computed by packing once more, so an absent created stamp would make the
// two packs mint different digests.
func (wc *workspaceClient) publishCurrentState(ctx context.Context, layers []ocispec.Descriptor, annotations map[string]string) (ocispec.Descriptor, error) {
	opts := wc.stateOptions(layers, annotations)
	expected, err := oras.PackManifest(ctx, discardPusher{}, oras.PackManifestVersion1_1, artifactTypeState, opts)
	if err != nil {
		return ocispec.Descriptor{}, err
	}
	desc, err := oras.PackManifestN(ctx, wc.client.repoClient.inner, oras.PackManifestVersion1_1, artifactTypeState, []string{wc.stateTag}, opts)
	if err == nil {
		return desc, nil
	}
	if !isTransientError(err) {
		return ocispec.Descriptor{}, err
	}
	// Transient failure: the manifest PUT may have landed with its response
	// lost. Observe the tag; never re-publish. (A transient content push
	// inside PackManifestN lands here too and fails closed, which is safe but
	// imprecise: no tag PUT was issued in that case.)
	if err := wc.observeMutableTag(ctx, expected, wc.stateTag, err); err != nil {
		return ocispec.Descriptor{}, err
	}
	return expected, nil
}

// Keep the exact ORAS-encoded manifest for a single tag-addressed PUT.
// The descriptor is available even if the registry loses the response.
type preparedLock struct {
	desc ocispec.Descriptor
	body []byte
}

type lockPacker struct {
	orasRepository
	body []byte
}

func (p *lockPacker) Push(ctx context.Context, d ocispec.Descriptor, r io.Reader) error {
	if d.MediaType != ocispec.MediaTypeImageManifest {
		return p.orasRepository.Push(ctx, d, r)
	}
	data, err := io.ReadAll(io.LimitReader(r, maxManifestSize+1))
	if err != nil {
		return err
	}
	if int64(len(data)) > maxManifestSize {
		return fmt.Errorf("lock manifest exceeds %d bytes", maxManifestSize)
	}
	p.body = data
	return nil
}

// Never retry a mutable PUT. A 404 here is a PUT failure, not a pre-push GET.
func (wc *workspaceClient) publishLock(ctx context.Context, m preparedLock, tag string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	err := wc.client.repoClient.inner.PushReference(ctx, m.desc, bytes.NewReader(m.body), tag)
	if err != nil && isTransientError(err) {
		return wc.observeMutableTag(ctx, m.desc, tag, err)
	}
	return err
}

func (wc *workspaceClient) prepareLock(ctx context.Context, infoJSON string, generation, leaseExpiry int64, holderID string) (preparedLock, error) {
	lockData := lockManifestData{
		Generation:  generation,
		LeaseExpiry: leaseExpiry,
		HolderID:    holderID,
	}
	lockDataJSON, err := json.Marshal(lockData)
	if err != nil {
		return preparedLock{}, fmt.Errorf("failed to marshal lock metadata: %w", err)
	}

	p := &lockPacker{orasRepository: wc.client.repoClient.inner}
	opts := oras.PackManifestOptions{
		ManifestAnnotations: map[string]string{
			annotationWorkspace: wc.stateID,
			annotationLockID:    holderID,
			annotationLockInfo:  infoJSON,
			annotationLockGen:   string(lockDataJSON),
		},
	}
	// The lock config and its single empty layer refer to the same blob.
	// Use canonical descriptors, never metadata supplied by another writer.
	// ORAS probes the layer even if only ConfigDescriptor is supplied.
	if g := wc.update; g != nil && wc.client.ghcrRegistry() {
		state := g.hint.stateManifest
		if g.config != nil || (state != nil && isEmptyJSONDescriptor(state.Config)) {
			empty := ocispec.DescriptorEmptyJSON
			opts.ConfigDescriptor = &empty
			opts.Layers = []ocispec.Descriptor{empty}
		}
	}
	desc, err := oras.PackManifest(ctx, p, oras.PackManifestVersion1_1, artifactTypeLock, opts)
	if err != nil {
		return preparedLock{}, err
	}
	if int64(len(p.body)) != desc.Size || len(p.body) == 0 {
		return preparedLock{}, errors.New("missing or incomplete lock manifest")
	}
	return preparedLock{desc, p.body}, nil
}

func (wc *workspaceClient) versionTagFor(version int) string {
	return fmt.Sprintf("%s%s%d", wc.versionTagBase, stateVersionTagSeparator, version)
}

// currentStateVersion returns the highest known version number for the
// workspace: from the state manifest annotation, falling back to the version
// tags (including after Delete removed the current state tag while keeping
// stver-* history). Any failure other than an absent state tag is propagated
// so Put fails instead of silently resetting versioning to 1.
func (wc *workspaceClient) currentStateVersion(ctx context.Context) (int, error) {
	fm, _, err := wc.fetchManifestWithDesc(ctx, wc.stateTag)
	if err != nil && (!isNotFound(err) || isMissingContent(err)) {
		return 0, err
	}
	if err == nil {
		if v, ok := fm.Annotations[annotationStateVersion]; ok {
			n, parseErr := strconv.Atoi(v)
			if parseErr == nil && n > 0 && n <= maxStateVersion {
				return n, nil
			}
		}
	}
	existing, listErr := wc.verifiedVersions(ctx)
	if listErr != nil {
		return 0, listErr
	}
	if len(existing) == 0 {
		return 0, nil
	}
	return slices.Max(existing), nil
}

// verifiedVersions returns the existing version tags whose manifests belong to
// the workspace. 404s are skipped; a manifest that belongs to another workspace
// fails the operation. Manifests are read in parallel, bounded at 10.
func (wc *workspaceClient) verifiedVersions(ctx context.Context) ([]int, error) {
	versions, err := wc.listExistingVersions(ctx)
	if err != nil {
		return nil, err
	}
	keep := make([]bool, len(versions))
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(10)
	for i, v := range versions {
		tag := wc.versionTagFor(v)
		group.Go(func() error {
			_, _, err := wc.fetchManifestWithDesc(groupCtx, tag)
			if isNotFound(err) {
				return nil
			}
			if err != nil {
				return err
			}
			keep[i] = true
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	verified := versions[:0]
	for i, v := range versions {
		if keep[i] {
			verified = append(verified, v)
		}
	}
	return verified, nil
}

func (wc *workspaceClient) observedOrListedVersions(ctx context.Context, obs workspaceObservation) ([]int, error) {
	if obs.tagsListed {
		return wc.extractVersions(obs.reservedTags), nil
	}
	return wc.listExistingVersions(ctx)
}

func (wc *workspaceClient) listExistingVersions(ctx context.Context) ([]int, error) {
	tags, err := listRepoTags(ctx, wc.client.repoClient.inner)
	if err != nil {
		return nil, err
	}
	return wc.extractVersions(tags), nil
}

func (wc *workspaceClient) extractVersions(tags []string) []int {
	var existing []int
	for _, t := range tags {
		base, v, ok := splitStateVersionTag(t)
		if !ok || base != wc.versionTagBase {
			continue
		}
		existing = append(existing, v)
	}
	return existing
}

// enforceVersionRetention prunes old state versions, keeping at most
// wc.client.config.MaxVersions versions.
//
// Pre:  wc.client.config.MaxVersions > 0; versions contains the list of known
//
//	version numbers for this workspace.
//
// Post: at most wc.client.config.MaxVersions versions remain, counting only
//
//	exact verified history manifests. The current manifest (current.Digest)
//	is never deleted.
//
// Deletion safety: the repository is inventoried ONCE (T₀) and grouped by
// digest. A group is a candidate only when it carries at least one retired
// stver-* tag AND every tag in T₀ that aliases its digest is also in the
// retire set — any other alias (foreign workspace, user alias, retained
// version) preserves the whole group, because OCI delete-by-digest removes
// ALL aliases to the exact manifest (the spec does not promise shared blob
// GC semantics). The manifest fetched BY THE GROUPED DESCRIPTOR must then be
// an exact verified history manifest for EVERY version tag in the group
// (workspace ownership is enforced by the fetch; any logically incompatible
// alias preserves the whole group). Unmarked or unrecognized manifests —
// legacy writers, foreign formats — are preserved. The grouped descriptor is
// what gets deleted and no mutable tag is ever resolved again after
// inventory: a re-resolve could return a different manifest and delete the
// wrong one. No retagging exists in this protocol: current and history
// manifests have distinct digests, so retiring history never detaches the
// current tag. Failures other than 404 propagate with tag context.
// Bounding function: len(groups) - index of processed group.
func (wc *workspaceClient) enforceVersionRetention(ctx context.Context, current ocispec.Descriptor, versions []int) error {
	if wc.client.config.MaxVersions <= 0 || len(versions) <= wc.client.config.MaxVersions {
		return nil
	}

	slices.Sort(versions)
	retire := versions[:len(versions)-wc.client.config.MaxVersions]
	retired := make(map[string]struct{}, len(retire))
	for _, v := range retire {
		retired[wc.versionTagFor(v)] = struct{}{}
	}

	inventory, err := wc.client.inventoryCopyTags(ctx, false)
	if err != nil {
		return err
	}

	groups := groupInventoryTags(inventory)
	for _, key := range slices.Sorted(maps.Keys(groups)) {
		g := groups[key]
		hasRetired, preserved := false, false
		for _, tag := range g.tags {
			if _, ok := retired[tag]; ok {
				hasRetired = true
			} else {
				preserved = true
			}
		}
		if !hasRetired || preserved {
			// No retired alias here, or the digest is shared with a tag that
			// is NOT being retired: preserve the whole group.
			continue
		}
		if g.desc.Digest == current.Digest {
			// The current manifest is never a deletion candidate, even when a
			// retired version tag somehow aliases it.
			continue
		}

		// Final validation fetches the EXACT grouped descriptor — it never
		// re-resolves a mutable version tag, which may have moved since
		// inventory and must never become a deletion target.
		fm, err := retryWithResult(ctx, func(ctx context.Context) (ocispec.Manifest, error) {
			return wc.fetchManifestByDesc(ctx, g.desc)
		})
		if isNotFound(err) {
			// A concurrent retention may have deleted it already.
			continue
		}
		if err != nil {
			return fmt.Errorf("verifying version group %s (tags %s): %w", key, strings.Join(g.tags, ", "), err)
		}
		if !isVerifiedHistoryGroup(&fm, g.tags) {
			continue
		}

		if err := retry(ctx, func(ctx context.Context) error {
			// Every tag in the group is a retired version tag (checked
			// above), so g.tags[0] is an owned fallback tag.
			return wc.deleteDigestWithFallback(ctx, g.desc, g.tags[0])
		}); err != nil {
			return err
		}
	}

	return nil
}

// isVerifiedHistoryGroup reports whether the validated manifest m is an
// exact, recognized history manifest for EVERY version tag aliased to its
// digest group: each tag's version must be recognized and agree with m's
// marker (and version annotation). Any logically incompatible alias
// preserves the whole digest group — deletion by digest removes all aliases.
func isVerifiedHistoryGroup(m *ocispec.Manifest, tags []string) bool {
	for _, tag := range tags {
		_, version, ok := splitStateVersionTag(tag)
		if !ok || !isVerifiedHistoryManifest(m, version) {
			return false
		}
	}
	return true
}

// isVerifiedHistoryManifest reports whether m is an exact, recognized history
// manifest for version: exactly the state artifact type (untyped manifests
// are NOT eligible — new H manifests always carry the type; legacy readers
// remain lenient), a dedicated history marker whose value equals the
// version, and (when present) a version annotation that agrees with it.
// Unmarked or unrecognized manifests — legacy writers, foreign formats,
// ambiguous markers — are never eligible for automatic deletion.
func isVerifiedHistoryManifest(m *ocispec.Manifest, version int) bool {
	if m.ArtifactType != artifactTypeState {
		return false
	}
	raw, ok := m.Annotations[annotationStateHistory]
	if !ok {
		return false
	}
	marked, err := strconv.Atoi(raw)
	if err != nil || marked != version {
		return false
	}
	if rawVersion, ok := m.Annotations[annotationStateVersion]; ok {
		annotated, err := strconv.Atoi(rawVersion)
		if err != nil || annotated != version {
			return false
		}
	}
	return true
}

// ghcrRegistry reports whether the configured registry is ghcr.io. Automatic
// retention is disabled there: manifest deletion returns HTTP 405 and the
// Packages-API fallback is reserved for explicit Delete/DeleteWorkspace.
func (c *Client) ghcrRegistry() bool {
	host, _, _, err := parseGHCRRepository(c.repoClient.repository)
	return err == nil && host == ghcrHost
}

func (wc *workspaceClient) deleteDigestWithFallback(ctx context.Context, desc ocispec.Descriptor, fallbackTag string) error {
	err := wc.client.repoClient.inner.Delete(ctx, desc)
	if err == nil || isNotFound(err) {
		return nil
	}
	if !isDeleteUnsupported(err) {
		return err
	}

	ghErr := tryDeleteGHCRTagCached(ctx, wc.client.repoClient, fallbackTag, desc.Digest.String(), wc.ghcrCache)
	if isGHCRDeleteBadRequest(ghErr) {
		wsTag := strings.TrimPrefix(wc.unlockedTag, unlockedTagPrefix)
		if fallbackTag == wc.unlockedTag || fallbackTag == wc.lockTag {
			// GHCR rejects deleting the sole remaining tagged version of a
			// package with HTTP 400. A positively validated empty unlock
			// tombstone is already retired state (ignored by Get/List/Lock/Put
			// and skipped by PlanCopy), so leaving it as the package anchor is
			// safe.
			if data, mErr := copyManifestFromDescriptor(ctx, wc.client.repoClient.inner, desc); mErr == nil && wc.client.isCopyUnlockMarker(data, wsTag) {
				return nil
			}
		}
		if fallbackTag != wc.unlockedTag {
			// Publish the workspace's empty unlock tombstone first so the
			// target tag (for example wsmeta-* when resetting or deleting the
			// sole workspace in a package) is no longer the last tagged
			// version, then retry the delete.
			anchor, anchorErr := wc.ensureUnlockedMarker(ctx)
			if anchorErr != nil {
				return fmt.Errorf("registry does not support manifest deletion and GHCR API fallback failed for %q: %w (unlock anchor publish failed: %v)", fallbackTag, ghErr, anchorErr)
			}
			if anchor.desc.Digest != desc.Digest {
				ghErr = tryDeleteGHCRTagCached(ctx, wc.client.repoClient, fallbackTag, desc.Digest.String(), wc.ghcrCache)
				if isGHCRDeleteBadRequest(ghErr) {
					// The Packages backend can need a moment to observe the
					// freshly published anchor. One bounded retry covers that
					// propagation window without masking a real 400.
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(ghcrDeleteRetryDelay):
					}
					ghErr = tryDeleteGHCRTagCached(ctx, wc.client.repoClient, fallbackTag, desc.Digest.String(), wc.ghcrCache)
				}
			}
		}
	}
	if errors.Is(ghErr, errNotGHCR) {
		return fmt.Errorf("registry does not support manifest deletion (HTTP 405) and no alternative deletion method is available for %q", fallbackTag)
	}
	if isGHCRDeleteAlreadyGone(ghErr) {
		// The OCI path treats a 404 as "already deleted"; the Packages API
		// reports the same condition with this status. Any other 404 (such as
		// "list package versions") means the wrong endpoint or owner and stays
		// an error.
		return nil
	}
	if ghErr != nil {
		return fmt.Errorf("registry does not support manifest deletion and GHCR API fallback failed for %q: %w", fallbackTag, ghErr)
	}
	return nil
}

// isGHCRDeleteAlreadyGone reports whether the Packages API answered that the
// version tagged with the pinned digest no longer exists. Only that exact 404
// proves the delete's intent is already satisfied; a 404 from listing package
// versions means the endpoint or owner is wrong and must stay an error.
func isGHCRDeleteAlreadyGone(err error) bool {
	var e httpStatusErr
	return errors.As(err, &e) && e.code == http.StatusNotFound &&
		e.op == "no package version matching tag and digest"
}

func (wc *workspaceClient) isLockStale(data *lockManifestData) bool {
	return wc.client.config.LockTTL > 0 && isStoredLeaseExpired(data)
}

func (wc *workspaceClient) clearLock(ctx context.Context, desc ocispec.Descriptor, allowStaleRead bool) error {
	// GHCR rejects manifest DELETE. Skip the probe and its authorization
	// round trips even on the first unlock. Explicit deletion is separate.
	if wc.client.ghcrRegistry() {
		return wc.retagToUnlocked(ctx, desc.Digest.String(), allowStaleRead)
	}
	err := retry(ctx, func(ctx context.Context) error {
		return wc.client.repoClient.inner.Delete(ctx, desc)
	})
	if err == nil || isNotFound(err) {
		return nil
	}
	if !isDeleteUnsupported(err) {
		return err
	}
	return wc.retagToUnlocked(ctx, desc.Digest.String(), allowStaleRead)
}

func (wc *workspaceClient) ensureUnlockedMarker(ctx context.Context) (preparedLock, error) {
	if marker, ok := wc.directUnlockedMarker(ctx); ok {
		return marker, nil
	}
	existing, resolveErr := retryWithResult(ctx, func(ctx context.Context) (ocispec.Descriptor, error) {
		return wc.client.repoClient.inner.Resolve(ctx, wc.unlockedTag)
	})
	if resolveErr != nil && !isNotFound(resolveErr) {
		return preparedLock{}, resolveErr
	}
	if resolveErr == nil {
		if body, ok := wc.unlockMarkerBytes(ctx, existing); ok {
			return preparedLock{existing, body}, nil
		}
	}
	marker, err := wc.prepareLock(ctx, "", 0, 0, "")
	if err != nil {
		return preparedLock{}, err
	}
	if resolveErr == nil {
		// Releases before v0.3.1 reused whatever content sat under the
		// provider-owned unlocked-* tag without validating it, so a workspace
		// written by an older release can hold a tombstone this build rejects.
		// Repair the tag instead of blocking every future unlock: only the
		// unlocked-* tombstone is overwritten, never state or a live lock, and
		// every writer publishes an empty marker for this workspace.
		slog.Warn("repairing invalid unlocked marker", "workspace", wc.stateID, "tag", wc.unlockedTag)
	}
	if err := wc.publishLock(ctx, marker, wc.unlockedTag); err != nil {
		return preparedLock{}, err
	}
	return marker, nil
}

// directUnlockedMarker reuses a verified tombstone from one tag-addressed GET
// when the registry returns an independent digest; unsupported reads, misses
// and invalid content fall through to the resolve-and-fetch path.
func (wc *workspaceClient) directUnlockedMarker(ctx context.Context) (preparedLock, bool) {
	body, desc, err := tryDirectManifestBytes(ctx, wc.client.repoClient.inner, wc.unlockedTag)
	if err != nil {
		return preparedLock{}, false
	}
	return wc.verifiedUnlockMarker(body, desc)
}

// The caller must have checked the digest and size of the original bytes.
func (wc *workspaceClient) verifiedUnlockMarker(body []byte, desc ocispec.Descriptor) (preparedLock, bool) {
	data, err := decodeCopyManifest(body, desc)
	if err != nil || !wc.client.isCopyUnlockMarker(data, strings.TrimPrefix(wc.unlockedTag, unlockedTagPrefix)) {
		return preparedLock{}, false
	}
	return preparedLock{desc, body}, true
}

// Reuse only the verified bytes, never a re-encoded marker.
func (wc *workspaceClient) unlockMarkerBytes(ctx context.Context, desc ocispec.Descriptor) ([]byte, bool) {
	body, err := fetchManifestBytes(ctx, wc.client.repoClient.inner, desc)
	if err != nil {
		return nil, false
	}
	data, err := decodeCopyManifest(body, desc)
	if err != nil {
		return nil, false
	}
	return body, wc.client.isCopyUnlockMarker(data, strings.TrimPrefix(wc.unlockedTag, unlockedTagPrefix))
}

// retagToUnlocked points the lock tag at the "unlocked-" marker manifest, for
// registries that cannot delete manifests. expectedDigest is the lock digest
// the caller just read; immediately before the retag the tag is re-resolved
// and the operation aborts if it moved. This narrows the check→Tag race but
// does NOT eliminate the residual last-writer-wins window (OCI tags have no
// CAS); the read-back in verifyUnlockedMarker remains the race detector.
func (wc *workspaceClient) retagToUnlocked(ctx context.Context, expectedDigest string, allowStaleRead bool) error {
	marker, err := wc.ensureUnlockedMarker(ctx)
	if err != nil {
		return err
	}

	return wc.retagPrepared(ctx, marker, expectedDigest, allowStaleRead)
}

func (wc *workspaceClient) retagPrepared(ctx context.Context, marker preparedLock, expectedDigest string, allowStaleRead bool) error {
	// Preflight: re-Resolve the lock tag right before overwriting it. A
	// missing tag is fine (nobody holds the lock); a moved tag means another
	// holder won — never overwrite their manifest with the marker.
	current, preflightErr := wc.client.repoClient.inner.Resolve(ctx, wc.lockTag)
	if wc.update != nil && isNotFound(preflightErr) {
		if isMissingContent(preflightErr) {
			return preflightErr
		}
		// Update cleanup must not recreate a lock that disappeared.
		return nil
	}
	if preflightErr != nil && !isNotFound(preflightErr) {
		return fmt.Errorf("failed to check lock tag %q before retag to unlocked: %w", wc.lockTag, preflightErr)
	}
	if preflightErr == nil && current.Digest.String() != expectedDigest {
		return fmt.Errorf("lock tag %q changed before retag to unlocked (another holder may have re-locked)", wc.lockTag)
	}

	// No intervening digest GET between the preflight and the marker PUT.
	if err := wc.publishLock(ctx, marker, wc.lockTag); err != nil {
		return err
	}
	return wc.verifyUnlockedMarker(ctx, marker.desc, expectedDigest, allowStaleRead && preflightErr == nil && expectedDigest != "")
}

func (wc *workspaceClient) verifyUnlockedMarker(ctx context.Context, marker ocispec.Descriptor, previousDigest string, allowStaleRead bool) error {
	stillLocked := errors.New("previous lock digest is still visible")
	lastObserved := "<none>"
	got, err := retryWithResultIf(ctx, func(ctx context.Context) (ocispec.Descriptor, error) {
		got, err := wc.client.repoClient.inner.Resolve(ctx, wc.lockTag)
		if err != nil {
			return got, err
		}
		lastObserved = got.Digest.String()
		// Only the preflight-confirmed digest may be stale; a rival ends the check.
		if allowStaleRead && got.Digest != marker.Digest && lastObserved == previousDigest {
			return got, stillLocked
		}
		return got, nil
	}, func(err error) bool { return err == stillLocked || isTransientError(err) })
	if err != nil {
		return fmt.Errorf("failed to verify unlocked marker for %q (previous %q, expected %q, last observed %q): %w",
			wc.lockTag, previousDigest, marker.Digest, lastObserved, err)
	}
	if got.Digest != marker.Digest {
		return fmt.Errorf("lock tag %q no longer points at the unlocked marker (previous %q, expected %q, observed %q)",
			wc.lockTag, previousDigest, marker.Digest, got.Digest)
	}
	return nil
}

func (wc *workspaceClient) fetchManifestWithDesc(ctx context.Context, reference string) (ocispec.Manifest, ocispec.Descriptor, error) {
	m, desc, err := resolveAndFetchManifest(ctx, wc.client.repoClient.inner, reference)
	if err != nil {
		return ocispec.Manifest{}, ocispec.Descriptor{}, err
	}
	if err := validateWorkspaceManifest(m, reference, wc.stateID); err != nil {
		return ocispec.Manifest{}, ocispec.Descriptor{}, err
	}
	return m, desc, nil
}

func checkManifestDescriptor(desc ocispec.Descriptor) error {
	if err := desc.Digest.Validate(); err != nil {
		return fmt.Errorf("invalid manifest digest %q: %w", desc.Digest, err)
	}
	if desc.Size > maxManifestSize {
		return fmt.Errorf("manifest %s size %d exceeds maximum allowed size of %d bytes", desc.Digest, desc.Size, maxManifestSize)
	}
	return nil
}

// fetchManifestBytes reads a manifest by an ALREADY-RESOLVED descriptor with
// bounded size and SHA-256 digest verification. It never resolves a tag.
func fetchManifestBytes(ctx context.Context, repo orasRepository, desc ocispec.Descriptor) ([]byte, error) {
	if err := checkManifestDescriptor(desc); err != nil {
		return nil, err
	}
	rc, err := repo.Fetch(ctx, desc)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rc.Close() }()

	return readManifestBytes(rc, desc)
}

func readManifestBytes(rc io.Reader, desc ocispec.Descriptor) ([]byte, error) {
	verifier := desc.Digest.Verifier()
	data, err := io.ReadAll(io.LimitReader(io.TeeReader(rc, verifier), maxManifestSize+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxManifestSize {
		return nil, fmt.Errorf("manifest %s exceeds maximum allowed size of %d bytes", desc.Digest, maxManifestSize)
	}
	if desc.Size > 0 && int64(len(data)) != desc.Size {
		return nil, fmt.Errorf("manifest %s size mismatch: got %d bytes, expected %d", desc.Digest, len(data), desc.Size)
	}
	if !verifier.Verified() {
		return nil, fmt.Errorf("manifest %s digest mismatch", desc.Digest)
	}
	return data, nil
}

func fetchDecodedManifest(ctx context.Context, repo orasRepository, desc ocispec.Descriptor, reference string) (ocispec.Manifest, error) {
	data, err := fetchManifestBytes(ctx, repo, desc)
	if err != nil {
		if reference != "" && isNotFound(err) {
			return ocispec.Manifest{}, &missingContentError{fmt.Errorf("manifest %s for %q: %w", desc.Digest, reference, err)}
		}
		return ocispec.Manifest{}, err
	}
	return decodeManifest(data, desc, reference)
}

func decodeManifest(data []byte, desc ocispec.Descriptor, reference string) (ocispec.Manifest, error) {
	var m ocispec.Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		label := desc.Digest.String()
		if reference != "" {
			label = reference
		}
		return ocispec.Manifest{}, fmt.Errorf("decoding manifest %s: %w", label, err)
	}
	if m.Annotations == nil {
		m.Annotations = map[string]string{}
	}
	return m, nil
}

func resolveAndFetchManifest(ctx context.Context, repo orasRepository, reference string) (ocispec.Manifest, ocispec.Descriptor, error) {
	var (
		m    ocispec.Manifest
		desc ocispec.Descriptor
	)
	err := retry(ctx, func(ctx context.Context) error {
		var rErr error
		desc, rErr = repo.Resolve(ctx, reference)
		if rErr != nil {
			return rErr
		}
		m, rErr = fetchDecodedManifest(ctx, repo, desc, reference)
		return rErr
	})
	if err != nil {
		return ocispec.Manifest{}, ocispec.Descriptor{}, err
	}
	return m, desc, nil
}

// fetchManifestByDesc fetches and parses the manifest identified by an
// ALREADY-RESOLVED descriptor — it never resolves a mutable tag, so callers
// validating a digest group get exactly the grouped bytes. It applies the
// same bounded read, digest verification, decoding, and workspace validation
// as the by-tag path.
func (wc *workspaceClient) fetchManifestByDesc(ctx context.Context, desc ocispec.Descriptor) (ocispec.Manifest, error) {
	m, err := fetchDecodedManifest(ctx, wc.client.repoClient.inner, desc, "")
	if err != nil {
		return ocispec.Manifest{}, err
	}
	if err := validateWorkspaceManifest(m, desc.Digest.String(), wc.stateID); err != nil {
		return ocispec.Manifest{}, err
	}
	return m, nil
}

// ─── Package-level helpers ────────────────────────────────────────────────────

func parseLockInfo(m *ocispec.Manifest, stateTag string) (*LockInfo, error) {
	if m.ArtifactType != "" && m.ArtifactType != artifactTypeLock {
		return nil, fmt.Errorf("unexpected lock manifest artifactType %q", m.ArtifactType)
	}
	if m.Annotations == nil {
		return &LockInfo{}, nil
	}
	if raw, ok := m.Annotations[annotationLockInfo]; ok && raw != "" {
		var info LockInfo
		if err := json.Unmarshal([]byte(raw), &info); err != nil {
			return nil, fmt.Errorf("decoding lock info: %w", err)
		}
		if info.ID == "" {
			info.ID = m.Annotations[annotationLockID]
		}
		if info.Path == "" {
			info.Path = stateTag
		}
		return &info, nil
	}
	id := m.Annotations[annotationLockID]
	if id == "" {
		return &LockInfo{}, nil
	}
	return &LockInfo{ID: id, Path: stateTag}, nil
}

func parseLockManifestData(m *ocispec.Manifest) (*lockManifestData, error) {
	if m.ArtifactType != "" && m.ArtifactType != artifactTypeLock {
		return nil, fmt.Errorf("unexpected lock manifest artifactType %q", m.ArtifactType)
	}
	if raw, ok := m.Annotations[annotationLockGen]; ok && raw != "" {
		var data lockManifestData
		if err := json.Unmarshal([]byte(raw), &data); err != nil {
			return nil, fmt.Errorf("decoding lock generation data: %w", err)
		}
		return &data, nil
	}
	return &lockManifestData{Generation: 0}, nil
}

// workspaceTagFor hashes exact workspace bytes; literals never bypass encoding.
func workspaceTagFor(workspace string) string {
	h := sha256.Sum256([]byte(workspace))
	return hex.EncodeToString(h[:])
}

func (c *Client) workspaceTagFor(workspace string) string {
	// A nil client is used by a few pure tag-mapping tests. Treat it as the
	// zero-value configuration, which is the strict hashed layout.
	if c != nil && c.config.WorkspaceLayout == WorkspaceLayoutLegacy {
		return legacyWorkspaceTagFor(workspace)
	}
	return workspaceTagFor(workspace)
}

// listWorkspacesFromTags discovers workspace names by scanning the repository's
// OCI tags.
//
// Pre:  ctx is non-nil; repo is non-nil with a valid inner repository.
// Post: returns sorted, deduplicated original names from verified manifest
// annotations. Returns nil (not an error) if no workspaces exist. Legacy or
// ambiguous identities fail closed. Identity manifests are read in parallel,
// bounded at 10; the first failure aborts the listing.
func listWorkspacesFromTags(ctx context.Context, repo *orasRepositoryClient) ([]string, error) {
	tags, err := reservedWorkspaceTags(ctx, repo)
	if err != nil {
		return nil, err
	}
	var out []string
	var mu sync.Mutex
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(10)
	for _, tag := range tags {
		// Only state-* and wsmeta-* tags represent live or interrupted
		// workspaces; history (stver-*) and lock (locked-*, unlocked-*) tags
		// were already format-checked by reservedWorkspaceTags and never add
		// workspace names.
		isMarker := strings.HasPrefix(tag, markerTagPrefix)
		if !isMarker && !strings.HasPrefix(tag, stateTagPrefix) {
			continue
		}
		group.Go(func() error {
			name, m, err := workspaceIdentityFromTag(groupCtx, repo, tag)
			if isNotFound(err) && !isMissingContent(err) {
				return nil
			}
			if err != nil {
				return err
			}
			if isMarker {
				if err := validateWorkspaceMarker(m, tag, name); err != nil {
					return err
				}
			}
			mu.Lock()
			out = append(out, name)
			mu.Unlock()
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}

func listRepoTags(ctx context.Context, repo orasRepository) ([]string, error) {
	var tags []string
	err := retry(ctx, func(ctx context.Context) error {
		tags = tags[:0]
		return repo.Tags(ctx, "", func(page []string) error {
			tags = append(tags, page...)
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	return tags, nil
}

func isVersionTagFor(tag, versionTagBase string) bool {
	base, _, ok := splitStateVersionTag(tag)
	return ok && base == versionTagBase
}

func splitStateVersionTag(tag string) (base string, version int, ok bool) {
	if !strings.HasPrefix(tag, stateVersionTagPrefix) {
		return "", 0, false
	}
	idx := strings.LastIndex(tag, stateVersionTagSeparator)
	if idx < 0 {
		return "", 0, false
	}
	base = tag[:idx]
	if base == "" {
		return "", 0, false
	}
	s := tag[idx+len(stateVersionTagSeparator):]
	v, err := strconv.Atoi(s)
	// Version numbers are bounded to prevent overflow on 32-bit systems;
	// only the canonical form counts ("-v02" must not alias "-v2").
	if err != nil || v <= 0 || v > maxStateVersion || strconv.Itoa(v) != s {
		return "", 0, false
	}
	return base, v, true
}

func workspaceNameFromTag(ctx context.Context, repo *orasRepositoryClient, tag string) (string, error) {
	name, _, err := workspaceIdentityFromTag(ctx, repo, tag)
	return name, err
}

func workspaceIdentityFromTag(ctx context.Context, repo *orasRepositoryClient, tag string) (string, ocispec.Manifest, error) {
	m, _, err := resolveAndFetchManifest(ctx, repo.inner, tag)
	if err != nil {
		return "", ocispec.Manifest{}, err
	}
	name, ok := m.Annotations[annotationWorkspace]
	id, reserved := workspaceIDFromTag(tag)
	if !ok || !reserved || id != workspaceTagFor(name) {
		return "", ocispec.Manifest{}, fmt.Errorf("workspace identity mismatch at tag %q; stop writers and restore verified metadata", tag)
	}
	return name, m, nil
}

// compressGzip compresses data using gzip at the default level.
//
// Pre:  data may be nil or empty (both produce valid gzip output).
// Post: len(result) > 0; gzip.NewReader(bytes.NewReader(result)) succeeds and
//
//	decompressing result reproduces data exactly.
func compressGzip(data []byte) ([]byte, error) {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, err := gz.Write(data); err != nil {
		_ = gz.Close()
		return nil, err
	}
	if err := gz.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// ─── Retry helpers ────────────────────────────────────────────────────────────
//
// Retry runs operation up to 3 times with exponential backoff (1s, 2s),
// retrying only on transient errors.
func retry(ctx context.Context, operation func(context.Context) error) error {
	_, err := retryWithResult(ctx, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, operation(ctx)
	})
	return err
}

func retryWithResult[T any](ctx context.Context, operation func(context.Context) (T, error)) (T, error) {
	return retryWithResultIf(ctx, operation, isTransientError)
}

func retryWithResultIf[T any](ctx context.Context, operation func(context.Context) (T, error), shouldRetry func(error) bool) (T, error) {
	var zero T
	var lastErr error
	for attempt := 1; attempt <= 3; attempt++ {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		result, err := operation(ctx)
		if err == nil {
			return result, nil
		}
		lastErr = err
		if ctx.Err() != nil {
			// The context was cancelled during the failed attempt: surface
			// the cancellation (not the op error) so errors.Is matches,
			// while keeping the op error inspectable via errors.As/Unwrap.
			return zero, fmt.Errorf("%w: %w", ctx.Err(), err)
		}
		if !shouldRetry(err) {
			return zero, err
		}
		if attempt < 3 {
			select {
			case <-ctx.Done():
				return zero, ctx.Err()
			case <-time.After(time.Duration(attempt) * time.Second):
			}
		}
	}
	return zero, lastErr
}

// isTransientError reports whether err is worth retrying: a retryable HTTP
// status, a network-level reset/refusal/DNS failure, a timeout, or a truncated
// read.
func isTransientError(err error) bool {
	if err == nil {
		return false
	}

	var errResp *orasErrcode.ErrorResponse
	if errors.As(err, &errResp) {
		return isRetryableHTTPStatus(errResp.StatusCode)
	}

	var ghErr httpStatusErr
	if errors.As(err, &ghErr) {
		return isRetryableHTTPStatus(ghErr.code)
	}

	switch {
	case errors.Is(err, syscall.ECONNRESET),
		errors.Is(err, syscall.ECONNREFUSED),
		errors.Is(err, io.ErrUnexpectedEOF),
		errors.Is(err, io.EOF),
		errors.Is(err, context.DeadlineExceeded):
		return true
	}

	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}

	var netErr net.Error
	if errors.As(err, &netErr) {
		return netErr.Timeout()
	}

	return false
}

func isRetryableHTTPStatus(code int) bool {
	switch code {
	case http.StatusTooManyRequests,
		http.StatusRequestTimeout,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		return true
	}
	return false
}

// ─── Error helpers ────────────────────────────────────────────────────────────

func isNotFound(err error) bool {
	if errors.Is(err, errdef.ErrNotFound) {
		return true
	}
	var resp *orasErrcode.ErrorResponse
	if errors.As(err, &resp) {
		return resp.StatusCode == 404
	}
	return false
}

func isDeleteUnsupported(err error) bool {
	var resp *orasErrcode.ErrorResponse
	if errors.As(err, &resp) {
		return resp.StatusCode == 405
	}
	return false
}
