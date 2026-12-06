// Tests for the Config.LockStabilityDelay option: the lock-tag stability
// window stays configurable without removing the wait itself, plus the
// fail-closed behaviour of the lock family on an unreadable lock manifest.
package orasstate

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestEffectiveLockStabilityDelay(t *testing.T) {
	cases := []struct {
		name  string
		value time.Duration
		want  time.Duration
	}{
		{"unset uses default", 0, defaultLockStabilityDelay},
		{"negative uses default", -time.Second, defaultLockStabilityDelay},
		{"positive is honored", 5 * time.Millisecond, 5 * time.Millisecond},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := &Client{config: Config{LockStabilityDelay: tc.value}}
			if got := c.effectiveLockStabilityDelay(); got != tc.want {
				t.Fatalf("effectiveLockStabilityDelay() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestLockWithReducedStabilityDelay(t *testing.T) {
	ctx := context.Background()
	c := newTestClient(&orasRepositoryClient{inner: newFakeORASRepo()})
	c.config.LockStabilityDelay = time.Millisecond

	id, err := c.Lock(ctx, "default", LockInfo{ID: "holder"})
	if err != nil {
		t.Fatalf("Lock: %v", err)
	}
	if id == "" {
		t.Fatal("Lock returned an empty lock ID")
	}
	if err := c.VerifyLock(ctx, "default", id); err != nil {
		t.Fatalf("VerifyLock: %v", err)
	}
	if err := c.Unlock(ctx, "default", id); err != nil {
		t.Fatalf("Unlock: %v", err)
	}
}

// ─── Fail-closed behaviour on an unreadable lock manifest ────────────────────

// seedUnreadableLock seeds a live lock for workspace "default" and then makes
// the lock tag resolve to a descriptor whose manifest content is missing —
// present but unreadable, not absent.
func seedUnreadableLock(t *testing.T) (*workspaceClient, *fakeORASRepo) {
	t.Helper()
	ctx := context.Background()
	fake := newFakeORASRepo()
	wc := newRemoteClient(&orasRepositoryClient{inner: fake}, "default")
	if _, err := wc.lock(ctx, &LockInfo{ID: "holder-1", Operation: "apply", Created: time.Now()}); err != nil {
		t.Fatalf("seed lock: %v", err)
	}
	tagWithoutBlob(t, ctx, fake, wc.lockTag)
	return wc, fake
}

// TestLock_UnreadableLockFailsClosed — a lock tag that resolves but whose
// manifest content is missing must NOT be read as "no current lock": Lock must
// refuse rather than publish generation 1 over a rival's live lock.
func TestLock_UnreadableLockFailsClosed(t *testing.T) {
	ctx := context.Background()
	wc, fake := seedUnreadableLock(t)
	want := mustResolve(ctx, t, fake, wc.lockTag)

	_, err := wc.lock(ctx, &LockInfo{ID: "holder-2", Operation: "apply", Created: time.Now()})
	if err == nil {
		t.Fatal("Lock over an unreadable lock manifest = nil, want fail-closed error")
	}
	if !strings.Contains(err.Error(), wc.lockTag) {
		t.Errorf("Lock error = %v, want it to name lock tag %q", err, wc.lockTag)
	}
	// No publication may have happened: the tag still resolves to the digest
	// it had when Lock was attempted, so the generation did not bump.
	if got := mustResolve(ctx, t, fake, wc.lockTag); got.Digest != want.Digest {
		t.Errorf("lock tag moved to %s, want unchanged %s (no generation bump)", got.Digest, want.Digest)
	}

	// The public API refuses too (it fails in checkWorkspace's identity read).
	if _, err := wc.client.Lock(ctx, "default", LockInfo{ID: "holder-2", Operation: "apply", Created: time.Now()}); err == nil {
		t.Error("public Lock over an unreadable lock manifest = nil, want fail-closed error")
	}
}

// TestUnlock_UnreadableLockIsNotSuccess — Unlock must not report success while
// the lock manifest is unreadable: the workspace stays locked.
func TestUnlock_UnreadableLockIsNotSuccess(t *testing.T) {
	ctx := context.Background()
	wc, fake := seedUnreadableLock(t)

	if err := wc.unlock(ctx, "holder-1"); err == nil {
		t.Error("Unlock over an unreadable lock manifest = nil, want error")
	}
	mustResolve(ctx, t, fake, wc.lockTag) // the lock tag is still there
}

// TestVerifyLock_UnreadableLockIsNotAbsence — an unreadable lock is a
// verification failure, NOT the "no longer exists" absence message.
func TestVerifyLock_UnreadableLockIsNotAbsence(t *testing.T) {
	ctx := context.Background()
	wc, _ := seedUnreadableLock(t)

	err := wc.verifyLock(ctx, "holder-1")
	if err == nil {
		t.Fatal("VerifyLock over an unreadable lock manifest = nil, want error")
	}
	if strings.Contains(err.Error(), "no longer exists") {
		t.Errorf("VerifyLock error = %q, want missing content reported as a failure, not absence", err)
	}
}

// TestUnlock_NoLockIsNil — a genuinely absent lock tag (plain 404) still
// yields nil from Unlock and "no longer exists" from VerifyLock, so the
// fail-closed change does not over-tighten the contract.
func TestUnlock_NoLockIsNil(t *testing.T) {
	ctx := context.Background()
	fake := newFakeORASRepo()
	wc := newRemoteClient(&orasRepositoryClient{inner: fake}, "default")

	if err := wc.unlock(ctx, "holder-1"); err != nil {
		t.Errorf("Unlock with no lock tag = %v, want nil", err)
	}
	err := wc.verifyLock(ctx, "holder-1")
	if err == nil || !strings.Contains(err.Error(), "no longer exists") {
		t.Errorf("VerifyLock with no lock tag = %v, want %q", err, "no longer exists")
	}
	if err := wc.client.Unlock(ctx, "default", "holder-1"); err != nil {
		t.Errorf("public Unlock with no lock tag = %v, want nil", err)
	}
}
