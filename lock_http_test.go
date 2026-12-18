package orasstate

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Exercise the real remote.Repository against a registry without DELETE.
// Include both an initial unlock and reuse of a previously verified marker.
func TestLockDirectHTTP(t *testing.T) {
	s := &tagRetryServer{t: t, manifests: make(map[string]seededManifest), tags: make(map[string]string)}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		const prefix = "/v2/test/repo/manifests/"
		if !strings.HasPrefix(r.URL.Path, prefix) {
			s.ServeHTTP(w, r)
			return
		}
		ref := strings.TrimPrefix(r.URL.Path, prefix)
		if r.Method == http.MethodGet && (strings.HasPrefix(ref, lockTagPrefix) || strings.HasPrefix(ref, unlockedTagPrefix)) {
			s.record(r.Method, ref)
			s.mu.Lock()
			d := s.tags[ref]
			m, ok := s.manifests[d]
			s.mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", m.mediaType)
			w.Header().Set("Docker-Content-Digest", d)
			w.Header().Set("Content-Length", strconv.Itoa(len(m.body)))
			_, _ = w.Write(m.body)
			return
		}
		switch r.Method {
		case http.MethodHead:
			s.record(r.Method, ref)
			s.mu.Lock()
			d := s.tags[ref]
			m, ok := s.manifests[d]
			s.mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", m.mediaType)
			w.Header().Set("Content-Length", strconv.Itoa(len(m.body)))
			w.Header().Set("Docker-Content-Digest", d)
		case http.MethodDelete:
			w.WriteHeader(http.StatusMethodNotAllowed)
		default:
			s.ServeHTTP(w, r)
		}
	}))
	defer srv.Close()
	wc := newTagRetryRepo(t, srv)
	ctx := t.Context()
	for i, id := range []string{"first", "second"} {
		start := len(s.requests())
		got, err := wc.lock(ctx, &LockInfo{ID: id})
		if err != nil || got != id {
			t.Fatalf("lock = %q, %v", got, err)
		}
		held := s.tagDigest(wc.lockTag)
		want := []tagRetryReq{{http.MethodPut, wc.lockTag}, {http.MethodGet, wc.lockTag}, {http.MethodGet, wc.lockTag}}
		if i > 0 {
			want = append([]tagRetryReq{{http.MethodGet, s.tagDigest(wc.unlockedTag)}}, want...)
		}
		want = append([]tagRetryReq{{http.MethodHead, wc.lockTag}}, want...)
		if reqs := s.requests()[start:]; !slices.Equal(reqs, want) {
			t.Fatalf("lock GET/PUT = %v, want %v", reqs, want)
		}
		start = len(s.requests())
		if err := wc.unlock(ctx, id); err != nil {
			t.Fatal(err)
		}
		marker := s.tagDigest(wc.unlockedTag)
		if marker == "" || marker != s.tagDigest(wc.lockTag) {
			t.Fatal("unlock marker digest changed")
		}
		anchor := []tagRetryReq{{http.MethodGet, wc.unlockedTag}, {http.MethodHead, wc.unlockedTag}, {http.MethodPut, wc.unlockedTag}}
		if i > 0 {
			anchor = []tagRetryReq{{http.MethodGet, wc.unlockedTag}}
		}
		// ORAS reads the held manifest again for referrer indexing on Delete.
		want = append([]tagRetryReq{{http.MethodGet, wc.lockTag}, {http.MethodGet, held}}, anchor...)
		want = append(want, tagRetryReq{http.MethodHead, wc.lockTag}, tagRetryReq{http.MethodPut, wc.lockTag}, tagRetryReq{http.MethodHead, wc.lockTag})
		if reqs := s.requests()[start:]; !slices.Equal(reqs, want) {
			t.Fatalf("unlock GET/PUT = %v, want %v", reqs, want)
		}
	}
}

// Once the 405 fallback is known, locked-* persists pointing at the unlocked
// marker; the next acquisition must read it by tag without a leading HEAD.
func TestLockDirectHTTP_GHCRSkipsHeadAfterFallback(t *testing.T) {
	s := &tagRetryServer{t: t, manifests: make(map[string]seededManifest), tags: make(map[string]string)}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		const prefix = "/v2/test/repo/manifests/"
		if !strings.HasPrefix(r.URL.Path, prefix) {
			s.ServeHTTP(w, r)
			return
		}
		ref := strings.TrimPrefix(r.URL.Path, prefix)
		if r.Method == http.MethodGet && (strings.HasPrefix(ref, lockTagPrefix) || strings.HasPrefix(ref, unlockedTagPrefix)) {
			s.record(r.Method, ref)
			s.mu.Lock()
			d := s.tags[ref]
			m, ok := s.manifests[d]
			s.mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", m.mediaType)
			w.Header().Set("Docker-Content-Digest", d)
			w.Header().Set("Content-Length", strconv.Itoa(len(m.body)))
			_, _ = w.Write(m.body)
			return
		}
		switch r.Method {
		case http.MethodHead:
			s.record(r.Method, ref)
			s.mu.Lock()
			d := s.tags[ref]
			m, ok := s.manifests[d]
			s.mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", m.mediaType)
			w.Header().Set("Content-Length", strconv.Itoa(len(m.body)))
			w.Header().Set("Docker-Content-Digest", d)
		case http.MethodDelete:
			w.WriteHeader(http.StatusMethodNotAllowed)
		default:
			s.ServeHTTP(w, r)
		}
	}))
	defer srv.Close()
	wc := newTagRetryRepo(t, srv)
	wc.client.repoClient.repository = "ghcr.io/test/repo"
	wc.client.config.LockStabilityDelay = time.Millisecond

	id, err := wc.lock(t.Context(), &LockInfo{ID: "first"})
	if err != nil {
		t.Fatal(err)
	}
	if err := wc.unlock(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	if !wc.client.ghcrLockDeleteUnsupported.Load() {
		t.Fatal("405 fallback capability not learned")
	}
	start := len(s.requests())
	if _, err := wc.lock(t.Context(), &LockInfo{ID: "second"}); err != nil {
		t.Fatal(err)
	}
	want := []tagRetryReq{{http.MethodGet, wc.lockTag}, {http.MethodPut, wc.lockTag}, {http.MethodGet, wc.lockTag}, {http.MethodGet, wc.lockTag}}
	if reqs := s.requests()[start:]; !slices.Equal(reqs, want) {
		t.Fatalf("lock requests = %v, want %v", reqs, want)
	}
}

func TestLockDirectPut404(t *testing.T) {
	s, srv := newTagRetryServer(t)
	s.setPutStatus(http.StatusNotFound)
	wc := newTagRetryRepo(t, srv)
	m, err := wc.prepareLock(t.Context(), `{"ID":"test"}`, 1, 0, "test")
	if err != nil {
		t.Fatal(err)
	}
	if err = wc.publishLock(t.Context(), m, wc.lockTag); err == nil {
		t.Fatal("expected PUT failure")
	}
	if got := s.requests(); !slices.Equal(got, []tagRetryReq{{http.MethodPut, wc.lockTag}}) {
		t.Fatalf("unexpected requests: %+v", got)
	}
}
