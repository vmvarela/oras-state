package orasstate

import (
	"context"
	"errors"
	"fmt"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

// ErrStateChanged reports a change to the current manifest during Update.
var ErrStateChanged = errors.New("state changed during update")

// updateGuard lives on one operation only. An ID match alone cannot
// distinguish a replacement lock using the same caller-supplied ID.
type updateGuard struct {
	lockDigest string
	lease      *lockManifestData
	config     *ocispec.Descriptor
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
	id, err := wc.acquire(ctx, info)
	if err != nil {
		return err
	}
	defer func() {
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
	return wc.writeChecked(ctx, obs, id, next)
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
	data, err := wc.readStateManifest(ctx, wc.stateTag, m)
	data, err = wc.finishRead(ctx, data, err)
	return data, d.Digest.String(), err
}
