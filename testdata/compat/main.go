// The same driver is built against the candidate and each historical module.
package main

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"os"
	"time"

	oras "github.com/vmvarela/oras-state"
)

type updater interface {
	Update(context.Context, string, oras.LockInfo, func(context.Context, []byte) ([]byte, error)) error
}
type lockedWriter interface {
	PutLocked(context.Context, string, string, []byte) error
}
type historyReader interface {
	GetVersion(context.Context, string, int) ([]byte, error)
}

func state(serial int) []byte {
	if serial == 0 {
		return nil
	}
	return fmt.Appendf(nil, `{"version":4,"terraform_version":"1.10.0","serial":%d,"lineage":"fb9e5e9f-3478-47e1-a7a5-629c1ea27216","outputs":{"item":{"value":"acción-%d","type":"string"}},"resources":[]}`, serial, serial)
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	if len(os.Args) != 7 {
		log.Fatal("expected registry, repository, layout, compression, history and step")
	}
	host, repo, layout, compression, history, step := os.Args[1], os.Args[2], os.Args[3], os.Args[4], os.Args[5], os.Args[6]
	cfg := oras.Config{PlainHTTP: true, Compression: compression == "gzip"}
	if layout == "legacy" {
		cfg.WorkspaceLayout = oras.WorkspaceLayoutLegacy
	}
	if history == "history" {
		cfg.MaxVersions = 8
	}
	c, err := oras.NewClient(host, repo, cfg)
	check(err)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const ws = "staging"
	expect := func(serial int) {
		got, err := c.Get(ctx, ws)
		check(err)
		if !bytes.Equal(got, state(serial)) || (serial == 0 && got != nil) {
			log.Fatalf("current state mismatch at serial %d", serial)
		}
	}
	serial, ok := map[string]int{"seed": 0, "upgrade": 1, "rollback": 2, "reopen": 3, "check-update": 4}[step]
	if !ok {
		log.Fatal("unknown compatibility step")
	}
	reader, canReadHistory := any(c).(historyReader)
	// v0.1.0 can store history but does not expose GetVersion.
	if !canReadHistory && (step == "upgrade" || step == "reopen") {
		log.Fatal("candidate is missing GetVersion")
	}
	expect(serial)
	if step == "reopen" {
		u, ok := any(c).(updater)
		if !ok {
			log.Fatal("candidate is missing Update")
		}
		check(u.Update(ctx, ws, oras.LockInfo{ID: "writer-update"}, func(_ context.Context, current []byte) ([]byte, error) {
			if !bytes.Equal(current, state(serial)) {
				return nil, fmt.Errorf("Update input mismatch at serial %d", serial)
			}
			return state(serial + 1), nil
		}))
		serial++
		c.WaitForRetention()
		expect(serial)
	} else if step != "check-update" {
		id, err := c.Lock(ctx, ws, oras.LockInfo{ID: "writer-" + step})
		check(err)
		expect(serial)
		serial++
		if writer, ok := any(c).(lockedWriter); ok && step == "upgrade" {
			check(writer.PutLocked(ctx, ws, id, state(serial)))
		} else {
			check(c.VerifyLock(ctx, ws, id))
			check(c.Put(ctx, ws, state(serial)))
		}
		check(c.Unlock(ctx, ws, id))
		c.WaitForRetention()
		expect(serial)
	}
	if canReadHistory && cfg.MaxVersions > 0 {
		for n := 1; n <= serial; n++ {
			got, err := reader.GetVersion(ctx, ws, n)
			check(err)
			if !bytes.Equal(got, state(n)) {
				log.Fatalf("history mismatch at serial %d", n)
			}
		}
	}
	check(c.Close())
}
