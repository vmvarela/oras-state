package compare

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	git "github.com/plumber-cd/terraform-backend-git/storages/git"
	oras "github.com/vmvarela/oras-state"
)

func check(b testing.TB, err error) {
	b.Helper()
	if err != nil {
		b.Fatal(err)
	}
}

func startZot(b testing.TB) string {
	b.Helper()
	dir := b.TempDir()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	check(b, err)
	host := l.Addr().String()
	cfg := filepath.Join(dir, "config.json")
	check(b, os.WriteFile(cfg, []byte(fmt.Sprintf(`{"storage":{"rootDirectory":%q},"http":{"address":"127.0.0.1","port":"%d"},"log":{"level":"error"}}`, filepath.Join(dir, "data"), l.Addr().(*net.TCPAddr).Port)), 0600))
	check(b, l.Close())
	cmd := exec.Command("zot", "serve", cfg)
	cmd.Stderr = os.Stderr
	check(b, cmd.Start())
	b.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	client := http.Client{Timeout: time.Second}
	for range 100 {
		resp, err := client.Get("http://" + host + "/v2/")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				return host
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	b.Fatal("Zot did not start")
	return ""
}

func startGit(b testing.TB, data []byte, requests *atomic.Int64) string {
	b.Helper()
	root := b.TempDir()
	run := func(args ...string) string {
		cmd := exec.Command("git", args...)
		cmd.Dir = root
		out, err := cmd.CombinedOutput()
		if err != nil {
			b.Fatalf("git %v: %s (%v)", args, out, err)
		}
		return strings.TrimSpace(string(out))
	}
	run("init", "-b", "master", "seed")
	check(b, os.WriteFile(filepath.Join(root, "seed", "state.json"), data, 0600))
	run("-C", "seed", "add", "state.json")
	run("-C", "seed", "-c", "user.name=bench", "-c", "user.email=bench@example.invalid", "-c", "commit.gpgsign=false", "commit", "-m", "seed")
	run("clone", "--bare", "seed", "state.git")
	run("-C", "state.git", "config", "http.receivepack", "true")
	h := &cgi.Handler{Path: filepath.Join(run("--exec-path"), "git-http-backend"), Env: []string{"GIT_PROJECT_ROOT=" + root, "GIT_HTTP_EXPORT_ALL=1"}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		time.Sleep(*requestDelay)
		h.ServeHTTP(w, r)
	}))
	b.Cleanup(srv.Close)
	b.Setenv("GIT_USERNAME", "bench")
	b.Setenv("GIT_PASSWORD", "bench")
	return srv.URL + "/state.git"
}

type store struct {
	read   func() []byte
	write  func([]byte)
	locked func(string, []byte)
	update func(string, func([]byte) []byte)
	lock   func(string)
	verify func(string)
	unlock func(string)
	close  func()
}

func newGit(b testing.TB, url string) store {
	return gitStore(b, url, "master", "state.json")
}
func gitStore(b testing.TB, url, branch, file string) store {
	c := git.NewStorageClient()
	p := &git.RequestMetadataParams{Repository: url, Ref: branch, State: file}
	connect := func() { check(b, c.Connect(p)) }
	info := func(id string) []byte { return []byte(fmt.Sprintf(`{"ID":%q}`, id)) }
	return store{
		read: func() []byte {
			connect()
			defer c.Disconnect(p)
			data, err := c.GetState(p)
			check(b, err)
			return data
		},
		write: func(data []byte) { connect(); defer c.Disconnect(p); check(b, c.UpdateState(p, data)) },
		lock:  func(id string) { connect(); defer c.Disconnect(p); check(b, c.LockState(p, info(id))) },
		verify: func(id string) {
			connect()
			defer c.Disconnect(p)
			v, err := c.ReadStateLock(p)
			check(b, err)
			if !bytes.Equal(v, info(id)) {
				b.Fatal("lock changed")
			}
		},
		unlock: func(string) { connect(); defer c.Disconnect(p); check(b, c.UnLockState(p)) },
		close:  func() {},
	}
}

var requestDelay = flag.Duration("request-delay", 0, "simulated delay per Git and OCI request")

type measuredTransport struct {
	http.RoundTripper
	requests *atomic.Int64
}

func (d measuredTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	d.requests.Add(1)
	time.Sleep(*requestDelay)
	return d.RoundTripper.RoundTrip(req)
}

func newOCI(b *testing.B, host string, requests *atomic.Int64) store {
	ctx := b.Context()
	tr := &http.Transport{}
	c, err := oras.NewClient(host, "bench/state", oras.Config{PlainHTTP: true, HTTPClient: &http.Client{Transport: measuredTransport{tr, requests}}})
	check(b, err)
	return store{
		read:   func() []byte { data, err := c.Get(ctx, "bench"); check(b, err); return data },
		write:  func(data []byte) { check(b, c.Put(ctx, "bench", data)) },
		locked: func(id string, data []byte) { check(b, c.PutLocked(ctx, "bench", id, data)) },
		update: func(id string, fn func([]byte) []byte) {
			check(b, c.Update(ctx, "bench", oras.LockInfo{ID: id}, func(_ context.Context, current []byte) ([]byte, error) { return fn(current), nil }))
		},
		lock:   func(id string) { _, err := c.Lock(ctx, "bench", oras.LockInfo{ID: id}); check(b, err) },
		verify: func(id string) { check(b, c.VerifyLock(ctx, "bench", id)) },
		unlock: func(id string) { check(b, c.Unlock(ctx, "bench", id)) },
		close:  func() { check(b, c.Close()); tr.CloseIdleConnections() },
	}
}

func BenchmarkStorage(b *testing.B) {
	for _, size := range []int{10240, 102400, 1048576, 10485760} {
		for _, op := range []string{"cycle", "cold", "warm", "write", "lock"} {
			for _, backend := range []string{"git", "oci", "oci-locked", "oci-update"} {
				if (backend == "oci-locked" || backend == "oci-update") && op != "cycle" {
					continue
				}
				b.Run(fmt.Sprintf("%d/%s/%s", size, op, backend), func(b *testing.B) {
					prefix := `{"version":4,"serial":`
					suffix := `,"outputs":{"data":{"type":"string","value":"`
					state := []byte(prefix + "10000000" + suffix + strings.Repeat("x", size-len(prefix)-8-len(suffix)-4) + `"}}}`)
					rng := rand.New(rand.NewPCG(1, 2))
					for i := len(prefix) + 8 + len(suffix); i < len(state)-4; i++ {
						state[i] = byte('a' + rng.IntN(26))
					}
					var requests atomic.Int64
					var open func() store
					if backend == "git" {
						url := startGit(b, state, &requests)
						open = func() store { return newGit(b, url) }
					} else {
						host := startZot(b)
						open = func() store { return newOCI(b, host, &requests) }
					}
					s := open()
					defer s.close()
					if backend != "git" {
						s.write(state)
					}
					validate := func(data []byte) {
						if !bytes.Equal(data, state) {
							b.Fatal("state mismatch")
						}
					}
					validate(s.read())
					serial := 10000000
					requests.Store(0)
					for b.Loop() {
						switch op {
						case "cold":
							fresh := open()
							validate(fresh.read())
							fresh.close()
						case "warm":
							validate(s.read())
						case "lock":
							serial++
							id := fmt.Sprint(serial)
							s.lock(id)
							s.unlock(id)
						case "write", "cycle":
							serial++
							id := fmt.Sprint(serial)
							if backend == "oci-update" {
								s.update(id, func(current []byte) []byte {
									validate(current)
									copy(state[len(prefix):], id)
									return state
								})
								continue
							}
							if op == "cycle" {
								s.lock(id)
								validate(s.read())
								if backend != "oci-locked" {
									s.verify(id)
								}
							}
							copy(state[len(prefix):], id)
							if op == "cycle" && backend == "oci-locked" {
								s.locked(id, state)
							} else {
								s.write(state)
							}
							if op == "cycle" {
								s.unlock(id)
							}
						}
					}
					b.ReportMetric(float64(requests.Load())/float64(b.N), "requests/op")
					validate(s.read())
				})
			}
		}
	}
}
