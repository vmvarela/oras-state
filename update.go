package orasstate

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/vmvarela/oras-state/internal/phasetrace"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

// ErrStateChanged reports a change to the current manifest during Update.
var ErrStateChanged = errors.New("state changed during update")

// updateGuard lives on one operation only. An ID match alone cannot
// distinguish a replacement lock using the same caller-supplied ID.
type updateGuard struct {
	hint         workspaceObservation
	prefetched   []byte
	lockDigest   string
	lease        *lockManifestData
	config       *ocispec.Descriptor
	unlockMarker *preparedLock
}

// Update acquires a lock, reads the current state and calls change at most
// once. A missing workspace is passed as nil. Returning an error or nil data
// aborts the write. Use a unique info.ID for each operation. The callback
// must honor its context. Update attempts bounded cleanup even if canceled.
//
// A changed state digest observed after change returns yields ErrStateChanged.
// This is optimistic coordination: OCI cannot atomically compare and publish.
// An unlock error can follow successful publication. Do not retry blindly.
func (c *Client) Update(ctx context.Context, stateID string, info LockInfo, change func(context.Context, []byte) ([]byte, error)) (err error) {
	if change == nil {
		return errors.New("update callback is required")
	}
	ctx, cancel := c.opContext(ctx)
	defer cancel()
	wc := newWorkspaceClient(c, stateID)
	wc.update = &updateGuard{}
	phasetrace.Set(ctx, "lock")
	id, err := wc.acquire(ctx, info)
	if err != nil {
		return err
	}
	defer func() {
		phasetrace.Set(ctx, "unlock")
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), lockCleanupTimeout)
		defer stop()
		// Only release the exact lock we acquired. An unrelated layout
		// change must not prevent an attempt to clean up our own lock.
		if e := wc.unlock(cleanup, id); e != nil {
			err = errors.Join(err, fmt.Errorf("unlock after update: %w", e))
		}
	}()
	// The pre-lock manifest may already be stale. Always read after the
	// stability check, including on first use and in legacy layout.
	phasetrace.Set(ctx, "read")
	current, before, err := wc.readForUpdate(ctx)
	if err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if isStoredLeaseExpired(wc.update.lease) {
		return fmt.Errorf("lock %q expired before update callback", wc.lockTag)
	}
	phasetrace.Set(ctx, "change")
	next, err := change(ctx, current)
	if err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if next == nil {
		return errors.New("update returned nil state")
	}
	phasetrace.Set(ctx, "verify")
	obs, err := wc.checkBeforeLockRead(ctx)
	if err != nil {
		return err
	}
	if obs.stateManifest == nil {
		// A listing alone cannot prove absence. Confirm directly even if
		// the tag was omitted or disappeared during the preflight.
		_, e := wc.client.repoClient.inner.Resolve(ctx, wc.stateTag)
		if e == nil {
			return ErrStateChanged
		}
		if !isNotFound(e) {
			return e
		}
	}
	if obs.stateDigest != before {
		return ErrStateChanged
	}
	phasetrace.Set(ctx, "write")
	if err := wc.writeChecked(ctx, obs, id, next); err != nil {
		return err
	}
	wc.update.unlockMarker = obs.unlockMarker
	return nil
}

// Use only the stability interval for speculative I/O. Starting the timer
// first preserves the minimum interval even when the blob is already local.
// No background worker survives cancellation or failed acquisition.
func (wc *workspaceClient) prefetchUpdate(ctx context.Context, delay time.Duration) {
	hint := wc.update.hint
	if hint.stateManifest == nil || hint.stateDigest == "" {
		return
	}
	// Limit speculative transfers to 1 MiB. A slow canceled fetch may
	// otherwise duplicate a large download. Compressed sizes do not bound
	// the decoded size, so defer those reads to the normal path.
	layers := hint.stateManifest.Layers
	if len(layers) != 1 || layers[0].MediaType != mediaTypeStateLayer || layers[0].Size <= 0 || layers[0].Size > 1<<20 {
		return
	}
	phasetrace.Set(ctx, "prefetch")
	readCtx, cancel := context.WithTimeout(ctx, delay)
	defer cancel()
	data, err := wc.readStateManifest(readCtx, wc.stateTag, *hint.stateManifest)
	if err == nil {
		wc.update.prefetched = data
	}
}

func (wc *workspaceClient) readForUpdate(ctx context.Context) ([]byte, string, error) {
	m, d, err := fetchTagManifest(ctx, wc.client.repoClient.inner, wc.stateTag)
	if err != nil {
		data, e := wc.finishRead(ctx, nil, err)
		return data, "", e
	}
	if err := validateWorkspaceManifest(m, wc.stateTag, wc.stateID); err != nil {
		return nil, "", err
	}
	// Always re-read the mutable tag after acquisition. Only bytes
	// verified against the identical manifest can cross that boundary.
	cached := wc.update.prefetched
	wc.update.prefetched = nil
	if cached != nil && d.Digest.String() == wc.update.hint.stateDigest {
		return cached, d.Digest.String(), nil
	}
	data, err := wc.readStateManifest(ctx, wc.stateTag, m)
	data, err = wc.finishRead(ctx, data, err)
	return data, d.Digest.String(), err
}
