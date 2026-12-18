package orasstate

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	oras "github.com/oras-project/oras-go/v3"
)

func TestStateUploadNegotiation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		want   []string
	}{
		{"accepted", 201, []string{"single", "single"}},
		{"session", 202, []string{"single", "put", "open", "put"}},
		{"unsupported", 405, []string{"single", "open", "put", "open", "put"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := []byte("synthetic state")
			wantDigest := digest.FromBytes(data).String()
			var mu sync.Mutex
			var got []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
				}
				status := http.StatusCreated
				switch {
				case r.Method == "POST" && r.URL.Query().Get("digest") == "":
					got = append(got, "open")
					if len(body) != 0 {
						t.Error("expected empty upload initializer")
					}
					status = http.StatusAccepted
				case r.Method == "POST" || r.Method == "PUT":
					if r.URL.Query().Get("digest") != wantDigest || !bytes.Equal(body, data) {
						t.Error("unexpected digest or payload")
					}
					if r.Method == "POST" {
						got = append(got, "single")
						status = tc.status
					} else {
						got = append(got, "put")
					}
				default:
					t.Errorf("unexpected method %s", r.Method)
				}
				if status == http.StatusAccepted {
					w.Header().Set("Location", "/v2/test/state/blobs/uploads/session")
				}
				if status == http.StatusCreated {
					w.Header().Set("Docker-Content-Digest", wantDigest)
				}
				w.WriteHeader(status)
			}))
			defer srv.Close()
			c, err := NewClient(strings.TrimPrefix(srv.URL, "http://"), "test/state", Config{PlainHTTP: true, HTTPClient: srv.Client()})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			for range 2 {
				if _, err := oras.PushBytes(t.Context(), c.repoClient.inner, mediaTypeStateLayer, data); err != nil {
					t.Fatal(err)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			if !slices.Equal(got, tc.want) {
				t.Fatalf("requests=%v, want %v", got, tc.want)
			}
		})
	}
}

func TestDirectLockVerification(t *testing.T) {
	for _, mode := range []string{"valid", "no-digest", "redirect", "missing", "corrupt", "foreign", "rival"} {
		t.Run(mode, func(t *testing.T) {
			workspace, id := "dev", "owner"
			if mode == "foreign" {
				workspace = "another"
			}
			if mode == "rival" {
				id = "rival"
			}
			seed := newRemoteClient(&orasRepositoryClient{inner: newFakeORASRepo()}, workspace)
			m, err := seed.prepareLock(t.Context(), `{"ID":"`+id+`"}`, 1, 0, id)
			if err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "GET" && strings.Contains(r.URL.Path, "/manifests/locked-") {
					if r.Header.Get("Cache-Control") != "no-cache" {
						t.Error("mutable lock read did not request revalidation")
					}
					if mode == "redirect" {
						http.Redirect(w, r, "/signed", http.StatusTemporaryRedirect)
						return
					}
				}
				if r.URL.Path == "/signed" {
					t.Error("followed redirect without resolving first")
				}
				if mode == "missing" && r.Method == "GET" {
					http.NotFound(w, r)
					return
				}
				w.Header().Set("Content-Type", ocispec.MediaTypeImageManifest)
				w.Header().Set("Content-Length", strconv.Itoa(len(m.body)))
				w.Header().Set("Docker-Content-Digest", m.desc.Digest.String())
				if r.Method == "GET" {
					if mode == "no-digest" {
						w.Header().Del("Docker-Content-Digest")
					}
					if mode == "corrupt" {
						w.Header().Set("Docker-Content-Digest", digest.FromString("wrong").String())
					}
					_, _ = w.Write(m.body)
				}
			}))
			defer srv.Close()
			c, err := NewClient(strings.TrimPrefix(srv.URL, "http://"), "test/state", Config{PlainHTTP: true, HTTPClient: srv.Client()})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			err = newWorkspaceClient(c, "dev").verifyLock(t.Context(), "owner")
			if mode == "valid" || mode == "no-digest" || mode == "redirect" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil {
				t.Fatalf("accepted %s lock", mode)
			}
			if mode == "missing" && !isMissingContent(err) {
				t.Fatalf("lost missing content classification: %v", err)
			}
		})
	}
}
