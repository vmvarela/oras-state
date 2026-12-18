package orasstate

import (
	"encoding/json"
	"errors"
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

// A fresh GHCR client should skip DELETE and read a listed lock by tag.
func TestLockDirectHTTP_GHCR(t *testing.T) {
	var omitLock bool // guarded by s.mu
	s := &tagRetryServer{t: t, manifests: make(map[string]seededManifest), tags: make(map[string]string)}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v2/test/repo/tags/list" {
			s.mu.Lock()
			defer s.mu.Unlock()
			var tags []string
			for tag := range s.tags {
				if omitLock && strings.HasPrefix(tag, lockTagPrefix) {
					continue
				}
				tags = append(tags, tag)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "test/repo", "tags": tags})
			return
		}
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
			t.Error("unexpected GHCR manifest DELETE")
			w.WriteHeader(http.StatusMethodNotAllowed)
		default:
			s.ServeHTTP(w, r)
		}
	}))
	defer srv.Close()
	wc := newTagRetryRepo(t, srv)
	wc.client.repoClient.repository = "ghcr.io/test/repo"
	wc.client.config.LockStabilityDelay = time.Millisecond

	id, err := wc.acquire(t.Context(), LockInfo{ID: "first"})
	if err != nil {
		t.Fatal(err)
	}
	if err := wc.unlock(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	wc = newTagRetryRepo(t, srv)
	wc.client.repoClient.repository = "ghcr.io/test/repo"
	wc.client.config.LockStabilityDelay = time.Millisecond
	wc.update = &updateGuard{}
	start := len(s.requests())
	if _, err := wc.acquire(t.Context(), LockInfo{ID: "second"}); err != nil {
		t.Fatal(err)
	}
	want := []tagRetryReq{{http.MethodGet, wc.unlockedTag}, {http.MethodGet, wc.lockTag}, {http.MethodPut, wc.lockTag}, {http.MethodGet, wc.lockTag}, {http.MethodGet, wc.lockTag}}
	if reqs := s.requests()[start:]; !slices.Equal(reqs, want) {
		t.Fatalf("lock requests = %v, want %v", reqs, want)
	}
	// A stale listing must never let a rival overwrite a live holder.
	s.mu.Lock()
	omitLock = true
	s.mu.Unlock()
	if _, err := wc.client.Lock(t.Context(), wc.stateID, LockInfo{ID: "rival"}); !errors.Is(err, errStateLocked) {
		t.Fatalf("omitted lock: got %v, want contention", err)
	}
	if err := wc.verifyLock(t.Context(), "second"); err != nil {
		t.Fatal(err)
	}
	start = len(s.requests())
	if err := wc.unlock(t.Context(), "second"); err != nil {
		t.Fatal(err)
	}
	want = []tagRetryReq{
		{http.MethodGet, wc.unlockedTag},
		{http.MethodHead, wc.lockTag},
		{http.MethodPut, wc.lockTag},
		{http.MethodHead, wc.lockTag},
	}
	if reqs := s.requests()[start:]; !slices.Equal(reqs, want) {
		t.Fatalf("update cleanup = %v, want %v", reqs, want)
	}
	// Replaying cleanup against a different generation must fail even
	// when the replacement holder reuses our ID.
	replacement, err := wc.prepareLock(t.Context(), `{"ID":"second"}`, 77, 0, "second")
	if err != nil {
		t.Fatal(err)
	}
	if err := wc.publishLock(t.Context(), replacement, wc.lockTag); err != nil {
		t.Fatal(err)
	}
	start = len(s.requests())
	if err := wc.unlock(t.Context(), "second"); err == nil {
		t.Fatal("accepted a replacement lock")
	}
	s.mu.Lock()
	delete(s.tags, wc.lockTag)
	s.mu.Unlock()
	if err := wc.unlock(t.Context(), "second"); err != nil {
		t.Fatalf("missing lock: %v", err)
	}
	for _, req := range s.requests()[start:] {
		if req.Method == http.MethodPut {
			t.Fatal("cleanup replaced or recreated the lock")
		}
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
