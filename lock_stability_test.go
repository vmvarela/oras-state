// Tests for the Config.LockStabilityDelay option: the lock-tag stability
// window stays configurable without removing the wait itself.
package orasstate

import (
	"context"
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
