package s3

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ludocrata/actions-cache/internal/backend"
)

func TestS3ConfigValidation(t *testing.T) {
	if _, err := New(context.Background(), Config{}); err == nil {
		t.Fatal("expected error for empty bucket")
	}
}

func TestS3InProcessMock(t *testing.T) {
	type mockObj struct {
		data    []byte
		updated time.Time
	}
	var mu sync.Mutex
	objects := make(map[string]mockObj)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		// Path-style: /<bucket> or /<bucket>/<key>
		trimmed := strings.TrimPrefix(r.URL.Path, "/")
		parts := strings.SplitN(trimmed, "/", 2)
		if len(parts) == 0 || parts[0] != "test-bucket" {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		// ListObjectsV2: GET /test-bucket?list-type=2&prefix=...
		if r.Method == http.MethodGet && (len(parts) == 1 || parts[1] == "") {
			prefix := r.URL.Query().Get("prefix")
			var b strings.Builder
			b.WriteString(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>test-bucket</Name><IsTruncated>false</IsTruncated>`)
			for k, v := range objects {
				if strings.HasPrefix(k, prefix) {
					fmt.Fprintf(&b, `<Contents><Key>%s</Key><LastModified>%s</LastModified><Size>%d</Size></Contents>`,
						k, v.updated.UTC().Format(time.RFC3339), len(v.data))
				}
			}
			b.WriteString(`</ListBucketResult>`)
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(b.String()))
			return
		}

		objKey := parts[1]
		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			objects[objKey] = mockObj{data: body, updated: time.Now().UTC()}
			w.Header().Set("ETag", `"mock-etag"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodHead:
			obj, ok := objects[objKey]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(obj.data)))
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			obj, ok := objects[objKey]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_, _ = w.Write(obj.data)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	store, err := New(ctx, Config{
		Bucket:          "test-bucket",
		Prefix:          "s3-caches",
		Region:          "us-east-1",
		Endpoint:        srv.URL,
		ForcePathStyle:  true,
		AccessKeyID:     "test-access",
		SecretAccessKey: "test-secret",
	})
	if err != nil {
		t.Fatalf("New S3 store: %v", err)
	}
	defer func() { _ = store.Close() }()

	if err := store.Put(ctx, "node-24-a", bytes.NewReader([]byte("s3-alpha")), 8); err != nil {
		t.Fatalf("Put alpha: %v", err)
	}
	if err := store.Put(ctx, "node-24-b", bytes.NewReader([]byte("s3-bravo")), 8); err != nil {
		t.Fatalf("Put bravo: %v", err)
	}

	ok, err := store.Exists(ctx, "node-24-a")
	if err != nil || !ok {
		t.Fatalf("expected Exists=true, got ok=%v err=%v", ok, err)
	}

	res, err := backend.Resolve(ctx, store, "node-24-c", []string{"node-24-"})
	if err != nil || res.ExactMatch || res.MatchedKey != "node-24-b" {
		t.Fatalf("expected fallback to node-24-b, got %+v err=%v", res, err)
	}

	rc, err := store.Get(ctx, res.MatchedKey)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(got) != "s3-bravo" {
		t.Fatalf("unexpected payload %q", got)
	}
}

// TestS3EmulatorIntegration runs when S3_EMULATOR_ENDPOINT is provided (e.g., MinIO in CI).
func TestS3EmulatorIntegration(t *testing.T) {
	endpoint := os.Getenv("S3_EMULATOR_ENDPOINT")
	if endpoint == "" {
		t.Skip("S3_EMULATOR_ENDPOINT not set")
	}
	bucket := os.Getenv("S3_EMULATOR_BUCKET")
	if bucket == "" {
		bucket = "actions-cache-test"
	}

	ctx := context.Background()
	store, err := New(ctx, Config{
		Bucket:          bucket,
		Prefix:          "ci-emulated",
		Region:          "us-east-1",
		Endpoint:        endpoint,
		ForcePathStyle:  true,
		AccessKeyID:     os.Getenv("S3_EMULATOR_ACCESS_KEY"),
		SecretAccessKey: os.Getenv("S3_EMULATOR_SECRET_KEY"),
	})
	if err != nil {
		t.Fatalf("New S3 emulator store: %v", err)
	}
	defer func() { _ = store.Close() }()

	key := "emu-s3-" + time.Now().UTC().Format("20060102150405.000000")
	payload := []byte("minio s3 integration payload")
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
