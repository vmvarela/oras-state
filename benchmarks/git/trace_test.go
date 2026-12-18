package compare

import (
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Only emit known endpoint names. Redirects and upload sessions can
// contain credentials or identifiers in both the path and the query.
func endpoint(path string) string {
	for _, suffix := range []string{"/info/refs", "/git-upload-pack", "/git-receive-pack", "/token", "/tags/list"} {
		if strings.HasSuffix(path, suffix) {
			return suffix
		}
	}
	if _, tag, ok := strings.Cut(path, "/manifests/"); ok {
		for _, prefix := range []string{"locked", "unlocked", "state", "wsmeta", "stver"} {
			if strings.HasPrefix(tag, prefix+"-") {
				return "/manifests/" + prefix
			}
		}
		return "/manifests/other"
	}
	if strings.Contains(path, "/blobs/uploads/") {
		return "/blobs/uploads"
	}
	if strings.Contains(path, "/blobs/") {
		return "/blobs"
	}
	if path == "/v2/" {
		return path
	}
	return "/other"
}

type requestTrace struct {
	phase, method, path, status string
	offset, headers, total      time.Duration
	outcome                     string
}

type sampleTrace struct {
	key          string
	index        int
	start, since time.Time
	phase        string
	phases       map[string]time.Duration
	requests     []*requestTrace
}

type tracer struct {
	mu      sync.Mutex
	current *sampleTrace
	samples []*sampleTrace
}

func (t *tracer) start(key string, index int, now time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	phase := "read"
	if strings.HasSuffix(key, "-cycle") {
		phase = "lock"
	}
	t.current = &sampleTrace{key: key, index: index, start: now, since: now, phase: phase, phases: make(map[string]time.Duration)}
	t.samples = append(t.samples, t.current)
}

func (s *sampleTrace) advance(name string, now time.Time) {
	s.phases[s.phase] += now.Sub(s.since)
	s.phase, s.since = name, now
}

func (t *tracer) phase(name string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.current != nil {
		t.current.advance(name, time.Now())
	}
}

func (t *tracer) end(now time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.current.advance("", now)
	t.current = nil
}

type benchmarkTransport struct {
	http.RoundTripper
	requests *atomic.Int64
	trace    *tracer
	delay    time.Duration
}

func (b benchmarkTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	b.requests.Add(1)
	t := b.trace
	if t == nil {
		time.Sleep(b.delay)
		return b.RoundTripper.RoundTrip(req)
	}
	t.mu.Lock()
	s := t.current
	if s == nil {
		t.mu.Unlock()
		time.Sleep(b.delay)
		return b.RoundTripper.RoundTrip(req)
	}
	start := time.Now()
	r := &requestTrace{phase: s.phase, method: req.Method, path: endpoint(req.URL.Path), offset: start.Sub(s.start), status: "ERR", outcome: "pending"}
	s.requests = append(s.requests, r)
	t.mu.Unlock()
	time.Sleep(b.delay)
	resp, err := b.RoundTripper.RoundTrip(req)
	elapsed := time.Since(start)
	t.mu.Lock()
	defer t.mu.Unlock()
	if err != nil {
		r.total, r.outcome = elapsed, "error"
		return resp, err
	}
	r.status, r.headers = strconv.Itoa(resp.StatusCode), elapsed
	if resp.Body == nil || resp.Body == http.NoBody {
		r.total, r.outcome = elapsed, "empty"
	} else {
		resp.Body = &timedBody{ReadCloser: resp.Body, finish: func(outcome string) {
			total := time.Since(start)
			t.mu.Lock()
			defer t.mu.Unlock()
			r.total, r.outcome = total, outcome
		}}
	}
	return resp, nil
}

type timedBody struct {
	io.ReadCloser
	once   sync.Once
	finish func(string)
}

func (b *timedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil {
		b.once.Do(func() {
			if err == io.EOF {
				b.finish("eof")
			} else {
				b.finish("read-error")
			}
		})
	}
	return n, err
}

func (b *timedBody) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(func() {
		if err != nil {
			b.finish("close-error")
		} else {
			b.finish("closed")
		}
	})
	return err
}

// Format after measurement. Overlapping HTTP durations do not add up
// to wall time, so report phase boundaries independently.
func (t *tracer) lines(key string, size int) []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	counts := map[string]int{}
	var lines, aggregate []string
	for _, s := range t.samples {
		if s.key != key {
			continue
		}
		cohort := "later"
		if s.index == 1 {
			cohort = "first"
		}
		label := fmt.Sprintf("bytes=%d case=%s sample=%d cohort=%s", size, key, s.index, cohort)
		phases := fmt.Sprintf("PHASE %s req=%d total_us=%d", label, len(s.requests), s.since.Sub(s.start).Microseconds())
		for _, name := range []string{"lock", "prefetch", "wait", "read", "change", "verify", "write", "unlock"} {
			if d, ok := s.phases[name]; ok {
				phases += fmt.Sprintf(" %s_us=%d", name, d.Microseconds())
			}
		}
		lines = append(lines, phases)
		for i, r := range s.requests {
			counts[fmt.Sprintf("TRACE case=%s %s %s -> %s", key, r.method, r.path, r.status)]++
			lines = append(lines, fmt.Sprintf("REQUEST %s seq=%d phase=%s method=%s path=%s status=%s start_us=%d headers_us=%d total_us=%d outcome=%s", label, i+1, r.phase, r.method, r.path, r.status, r.offset.Microseconds(), r.headers.Microseconds(), r.total.Microseconds(), r.outcome))
		}
	}
	for k, n := range counts {
		aggregate = append(aggregate, fmt.Sprintf("%s x%d", k, n))
	}
	slices.Sort(aggregate)
	return append(lines, aggregate...)
}
