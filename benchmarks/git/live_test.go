package compare

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	oras "github.com/vmvarela/oras-state"
)

const project = "vmvarela/oras-state"

var digestRE = regexp.MustCompile(`sha256:[0-9a-fA-F]+`)

type traceKey struct {
	caseName, method, path string
	status                 int
}

type tracer struct {
	mu          sync.Mutex
	currentCase string
	counts      map[traceKey]int
}

type tracingTransport struct {
	http.RoundTripper
	tracer *tracer
}

func (t tracingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.RoundTripper.RoundTrip(req)
	status := 0
	if err == nil {
		status = resp.StatusCode
	}
	t.tracer.mu.Lock()
	t.tracer.counts[traceKey{t.tracer.currentCase, req.Method, digestRE.ReplaceAllString(req.URL.Path, "<digest>"), status}]++
	t.tracer.mu.Unlock()
	return resp, err
}

func (t *tracer) lines(caseName string) []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	var out []string
	for k, n := range t.counts {
		if k.caseName != caseName {
			continue
		}
		status := strconv.Itoa(k.status)
		if k.status == 0 {
			status = "ERR"
		}
		out = append(out, fmt.Sprintf("TRACE case=%s %s %s -> %s x%d", caseName, k.method, k.path, status, n))
	}
	slices.Sort(out)
	return out
}

// Exercise the same measurement code locally without any GitHub credentials.
func TestRegistrySmoke(t *testing.T) {
	if os.Getenv("BENCH_LOCAL") != "1" {
		t.Skip("set BENCH_LOCAL=1 for disposable local services")
	}
	host := startZot(t)
	payload := synthetic(100 * 1024)
	url := startGit(t, payload, new(atomic.Int64))
	measure(t, host, url, "master", "state.json", "local", payload, 2, false)
}

func TestRegistryLive(t *testing.T) {
	if os.Getenv("BENCH_LIVE") != "1" {
		t.Skip("manual registry benchmark")
	}
	if os.Getenv("GITHUB_REPOSITORY") != project || os.Getenv("GITHUB_REF") != "refs/heads/master" || os.Getenv("GIT_PASSWORD") == "" {
		t.Fatal("requires the master workflow and run token")
	}
	run := "bench-" + os.Getenv("GITHUB_RUN_ID") + "-" + os.Getenv("GITHUB_RUN_ATTEMPT")
	if !regexp.MustCompile(`^bench-[0-9]+-[0-9]+$`).MatchString(run) {
		t.Fatal("invalid run identifiers")
	}
	for _, size := range []int{102400, 1048576, 10485760} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			name := run + "-" + strconv.Itoa(size)
			data := synthetic(size)
			file := name + ".json"
			url := "https://github.com/" + project + ".git"
			seed(t, url, name, file, data)
			measure(t, "ghcr.io", url, name, file, name, data, 5, true)
		})
	}
}

func synthetic(size int) []byte {
	data := []byte(`{"version":4,"serial":10000000,"outputs":{"data":{"type":"string","value":"`)
	rng := rand.New(rand.NewPCG(1, 2))
	for len(data) < size-4 {
		data = append(data, byte('a'+rng.IntN(26)))
	}
	return append(data, `"}}}`...)
}

// An orphan branch contains only the synthetic payload. Refuse to replace an
// existing branch. Keep authentication out of command arguments and logs.
func seed(t *testing.T, url, name, file string, data []byte) {
	dir := t.TempDir()
	git := func(args ...string) error {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Stderr = os.Stderr
		return cmd.Run()
	}
	ask := filepath.Join(dir, "askpass")
	check(t, os.WriteFile(ask, []byte("#!/bin/sh\ncase \"$1\" in *Username*) echo x-access-token;; *) printf '%s\\n' \"$GIT_PASSWORD\";; esac\n"), 0700))
	t.Setenv("GIT_ASKPASS", ask)
	t.Setenv("GIT_TERMINAL_PROMPT", "0")
	check(t, git("init", "-q", "-b", name))
	check(t, os.WriteFile(filepath.Join(dir, file), data, 0600))
	check(t, git("add", "--", file))
	check(t, git("-c", "user.name=benchmark", "-c", "user.email=bench@example.invalid", "commit", "-qm", "Synthetic state"))
	ref := "refs/heads/" + name
	check(t, git("push", "--force-with-lease="+ref+":", url, "HEAD:"+ref))
	t.Cleanup(func() {
		if err := git("push", url, "--delete", ref); err != nil {
			t.Errorf("remove %s: %v", ref, err)
		}
	})
}

func measure(t *testing.T, host, url, branch, file, ws string, state []byte, n int, live bool) {
	ctx := t.Context()
	var requests atomic.Int64
	var trace *tracer
	if os.Getenv("BENCH_TRACE") != "" {
		trace = &tracer{counts: map[traceKey]int{}}
	}
	openOCI := func() *oras.Client {
		var rt http.RoundTripper = measuredTransport{http.DefaultTransport, &requests}
		if trace != nil {
			rt = tracingTransport{rt, trace}
		}
		cfg := oras.Config{
			PlainHTTP:  !live,
			HTTPClient: &http.Client{Transport: rt},
		}
		if live {
			cfg.Token = os.Getenv("GIT_PASSWORD")
		}
		c, err := oras.NewClient(host, project, cfg)
		check(t, err)
		return c
	}
	c := openOCI()
	defer c.Close()
	if live {
		defer func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			if err := c.DeleteWorkspace(cleanup, ws); err != nil {
				t.Errorf("cleanup %s: %v", ws, err)
			}
		}()
	}
	check(t, c.Put(ctx, ws, state))
	openGit := func() store { return gitStore(t, url, branch, file) }
	g := openGit()
	verify := func(got []byte) {
		if !bytes.Equal(state, got) {
			t.Fatal("state mismatch")
		}
	}
	read := func(c *oras.Client) { got, err := c.Get(ctx, ws); check(t, err); verify(got) }
	verify(g.read())
	read(c)
	results := map[string][]time.Duration{}
	// Git requests are not counted here; git RESULT lines report req=0.
	reqResults := map[string][]int64{}
	sample := func(key string, fn func()) {
		if trace != nil {
			trace.mu.Lock()
			trace.currentCase = key
			trace.mu.Unlock()
		}
		before := requests.Load()
		start := time.Now()
		fn()
		if trace != nil {
			trace.mu.Lock()
			trace.currentCase = ""
			trace.mu.Unlock()
		}
		results[key] = append(results[key], time.Since(start))
		reqResults[key] = append(reqResults[key], requests.Load()-before)
	}
	offset := bytes.Index(state, []byte("10000000"))
	for i := 1; i <= n; i++ {
		id := ws + "-" + strconv.Itoa(i)
		sample("git-new", func() { verify(openGit().read()) })
		sample("oci-new", func() { fresh := openOCI(); defer fresh.Close(); read(fresh) })
		sample("git-warm", func() { verify(g.read()) })
		sample("oci-warm", func() { read(c) })
		next := bytes.Clone(state)
		copy(next[offset:], strconv.Itoa(10000000+i))
		sample("git-cycle", func() {
			g.lock(id)
			defer g.unlock(id)
			verify(g.read())
			g.verify(id)
			g.write(next)
		})
		sample("oci-cycle", func() {
			check(t, c.Update(ctx, ws, oras.LockInfo{ID: id}, func(_ context.Context, b []byte) ([]byte, error) { verify(b); return next, nil }))
		})
		state = next
		if live {
			time.Sleep(3 * time.Second)
		}
	}
	verify(g.read())
	read(c)
	for _, key := range []string{"git-new", "oci-new", "git-warm", "oci-warm", "git-cycle", "oci-cycle"} {
		a := results[key]
		slices.Sort(a)
		pct := func(p int) int64 { return a[(len(a)*p+99)/100-1].Milliseconds() }
		req := slices.Clone(reqResults[key])
		slices.Sort(req)
		median := req[len(req)/2]
		t.Logf("RESULT bytes=%d case=%s n=%d p50=%d p95=%d p99=%d ms req=%d", len(state), key, len(a), pct(50), pct(95), pct(99), median)
		if trace != nil {
			for _, line := range trace.lines(key) {
				t.Logf("%s", line)
			}
		}
	}
}
