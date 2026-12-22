package gcs

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ludocrata/actions-cache/internal/backend"
	"google.golang.org/api/option"
)

func TestDetectCredentialsType(t *testing.T) {
	cases := map[string]option.CredentialsType{
		`{"type":"service_account"}`:              option.ServiceAccount,
		`{"type":"external_account"}`:             option.ExternalAccount,
		`{"type":"authorized_user"}`:              option.AuthorizedUser,
		`{"type":"impersonated_service_account"}`: option.ImpersonatedServiceAccount,
	}
	for raw, want := range cases {
		got, err := detectCredentialsType([]byte(raw))
		if err != nil || got != want {
			t.Fatalf("detectCredentialsType(%s) = (%q, %v), want %q", raw, got, err, want)
		}
	}
	if _, err := detectCredentialsType([]byte(`{"type":"unknown"}`)); err == nil {
		t.Fatal("expected error for unknown credential type")
	}
}

func TestConfigValidation(t *testing.T) {
	ctx := context.Background()
	if _, err := New(ctx, Config{}); err == nil {
		t.Fatal("expected error for empty bucket")
	}
	if _, err := New(ctx, Config{Bucket: "b", Transport: "ftp"}); err == nil {
		t.Fatal("expected error for invalid transport")
	}
}

func TestGCSHTTPSInProcessMock(t *testing.T) {
	type mockObj struct {
		data    []byte
		updated time.Time
	}
	var mu sync.Mutex
	objects := make(map[string]mockObj)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		// Upload: POST /upload/storage/v1/b/<bucket>/o
		if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/upload/storage/v1/b/") {
			body, _ := io.ReadAll(r.Body)
			// Multipart upload from Go storage client contains JSON metadata part + binary payload part.
			// Extract name from query or multipart JSON.
			name := r.URL.Query().Get("name")
			payload := body
			if ct := r.Header.Get("Content-Type"); strings.HasPrefix(ct, "multipart/related") {
				if idx := strings.Index(ct, "boundary="); idx >= 0 {
					boundary := strings.Trim(ct[idx+len("boundary="):], `"`)
					parts := strings.Split(string(body), "--"+boundary)
					if len(parts) >= 3 {
						metaPart := parts[1]
						if jIdx := strings.Index(metaPart, "{"); jIdx >= 0 {
							var meta struct {
								Name string `json:"name"`
							}
							_ = json.Unmarshal([]byte(metaPart[jIdx:]), &meta)
							if meta.Name != "" {
								name = meta.Name
							}
						}
						dataPart := parts[2]
						if sep := strings.Index(dataPart, "\r\n\r\n"); sep >= 0 {
							payload = []byte(strings.TrimSuffix(dataPart[sep+4:], "\r\n"))
						}
					}
				}
			}
			now := time.Now().UTC()
			objects[name] = mockObj{data: payload, updated: now}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":    name,
				"size":    strconv.Itoa(len(payload)),
				"updated": now.Format(time.RFC3339Nano),
			})
			return
		}

		// List: GET /storage/v1/b/<bucket>/o
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/o") {
			prefix := r.URL.Query().Get("prefix")
			var items []map[string]any
			for k, v := range objects {
				if strings.HasPrefix(k, prefix) {
					items = append(items, map[string]any{
						"name":    k,
						"size":    strconv.Itoa(len(v.data)),
						"updated": v.updated.Format(time.RFC3339Nano),
					})
				}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
			return
		}

		// Object metadata or media: GET /storage/v1/b/<bucket>/o/<object> or /<bucket>/<object>
		if r.Method == http.MethodGet {
			var objName string
			if idx := strings.Index(r.URL.Path, "/o/"); idx >= 0 {
				raw := r.URL.Path[idx+3:]
				objName, _ = url.PathUnescape(raw)
			} else {
				parts := strings.SplitN(strings.TrimPrefix(r.URL.Path, "/"), "/", 2)
				if len(parts) == 2 {
					objName, _ = url.PathUnescape(parts[1])
				}
			}

			obj, ok := objects[objName]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if r.URL.Query().Get("alt") == "media" || !strings.Contains(r.URL.Path, "/storage/v1/") {
				w.Header().Set("Content-Type", "application/octet-stream")
				_, _ = w.Write(obj.data)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":    objName,
				"size":    strconv.Itoa(len(obj.data)),
				"updated": obj.updated.Format(time.RFC3339Nano),
			})
			return
		}

		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	ctx := context.Background()
	store, err := New(ctx, Config{
		Bucket:         "test-bucket",
		Prefix:         "caches/go",
		Transport:      TransportAuto, // http:// endpoint auto-selects HTTPS/HTTP
		Endpoint:       srv.URL + "/storage/v1/",
		InsecureNoAuth: true,
	})
	if err != nil {
		t.Fatalf("New GCS store: %v", err)
	}
	defer func() { _ = store.Close() }()

	if store.Transport() != TransportHTTPS {
		t.Fatalf("expected auto transport on http:// endpoint to select https, got %q", store.Transport())
	}

	if err := store.Put(ctx, "linux-go-v1", bytes.NewReader([]byte("gcs-payload-1")), 13); err != nil {
		t.Fatalf("Put v1: %v", err)
	}
	time.Sleep(10 * time.Millisecond)
	if err := store.Put(ctx, "linux-go-v2", bytes.NewReader([]byte("gcs-payload-2")), 13); err != nil {
		t.Fatalf("Put v2: %v", err)
	}

	ok, err := store.Exists(ctx, "linux-go-v1")
	if err != nil || !ok {
		t.Fatalf("expected Exists=true, got ok=%v err=%v", ok, err)
	}

	res, err := backend.Resolve(ctx, store, "linux-go-v3", []string{"linux-go-"})
	if err != nil || res.ExactMatch || res.MatchedKey != "linux-go-v2" {
		t.Fatalf("expected fallback to linux-go-v2, got %+v err=%v", res, err)
	}

	rc, err := store.Get(ctx, res.MatchedKey)
	if err != nil {
		t.Fatalf("Get v2: %v", err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(got) != "gcs-payload-2" {
		t.Fatalf("unexpected payload %q", got)
	}
}

// TestGCSEmulatorIntegration runs when GCS_EMULATOR_ENDPOINT is provided (e.g., fake-gcs-server in CI).
func TestGCSEmulatorIntegration(t *testing.T) {
	endpoint := os.Getenv("GCS_EMULATOR_ENDPOINT")
	if endpoint == "" {
		t.Skip("GCS_EMULATOR_ENDPOINT not set")
	}
	bucket := os.Getenv("GCS_EMULATOR_BUCKET")
	if bucket == "" {
		bucket = "actions-cache-test"
	}

	ctx := context.Background()
	store, err := New(ctx, Config{
		Bucket:         bucket,
		Prefix:         "ci-emulated",
		Transport:      TransportHTTPS,
		Endpoint:       endpoint,
		InsecureNoAuth: true,
	})
	if err != nil {
		t.Fatalf("New GCS emulator store: %v", err)
	}
	defer func() { _ = store.Close() }()

	key := "emu-gcs-" + time.Now().UTC().Format("20060102150405.000000")
	payload := []byte("fake-gcs-server integration payload")
	if err := store.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatalf("Put: %v", err)
	}

	rc, err := store.Get(ctx, key)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(got) != string(payload) {
		t.Fatalf("got %q, want %q", got, payload)
	}
}
