package compare

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestTraceAttribution(t *testing.T) {
	var tr tracer
	var count atomic.Int64
	req := httptest.NewRequest("GET", "https://secret.example/v2/secret/blobs/uploads/secret?sig=secret", nil)
	req.Header.Set("Authorization", "secret")
	transport := benchmarkTransport{roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("secret"))}, nil
	}), &count, &tr, 0}
	tr.start("oci-cycle", 1, time.Now())
	tr.phase("prefetch")
	resp, err := transport.RoundTrip(req)
	check(t, err)
	tr.phase("wait")
	tr.end(time.Now())
	tr.start("oci-cycle", 2, time.Now())
	// A delayed body must retain its starting phase and sample.
	if !strings.Contains(strings.Join(tr.lines("oci-cycle", 1), " "), "outcome=pending") {
		t.Fatal("body finished at headers")
	}
	data, err := io.ReadAll(resp.Body)
	check(t, err)
	check(t, resp.Body.Close())
	if string(data) != "secret" {
		t.Fatal("response changed")
	}
	transport.RoundTripper = roundTripFunc(func(*http.Request) (*http.Response, error) { return nil, errors.New("secret") })
	if _, err := transport.RoundTrip(req); err == nil {
		t.Fatal("lost transport error")
	}
	tr.end(time.Now())
	log := strings.Join(tr.lines("oci-cycle", 1), "\n")
	if count.Load() != 2 || strings.Contains(log, "secret") {
		t.Fatal("incorrect count or leaked request data")
	}
	for _, part := range []string{"sample=1 cohort=first seq=1 phase=prefetch", "path=/blobs/uploads status=200", "outcome=eof", "sample=2 cohort=later seq=1 phase=lock", "status=ERR", "outcome=error", "wait_us="} {
		if !strings.Contains(log, part) {
			t.Errorf("missing %q in %s", part, log)
		}
	}
}

func TestTracePhaseDurations(t *testing.T) {
	var tr tracer
	start := time.Now()
	tr.start("oci-cycle", 1, start)
	tr.current.advance("prefetch", start.Add(time.Millisecond))
	tr.current.advance("wait", start.Add(3*time.Millisecond))
	tr.current.advance("lock", start.Add(7*time.Millisecond))
	tr.end(start.Add(8 * time.Millisecond))
	got := tr.lines("oci-cycle", 1)[0]
	if !strings.Contains(got, "total_us=8000 lock_us=2000 prefetch_us=2000 wait_us=4000") {
		t.Fatal(got)
	}
}
