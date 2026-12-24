package remote

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	repb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/ludocrata/actions-cache/internal/backend"
	"google.golang.org/genproto/googleapis/bytestream"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRemoteRequiresAuthByDefault(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		proto    Protocol
		endpoint string
	}{
		{ProtocolHTTP, "https://cache.example.com"},
		{ProtocolWebDAV, "https://dav.example.com"},
		{ProtocolBazelHTTP, "https://bazel.example.com"},
		{ProtocolBazelGRPC, "grpcs://bazel.example.com:443"},
	}
	for _, tc := range cases {
		if _, err := New(ctx, Config{Protocol: tc.proto, Endpoint: tc.endpoint}); err == nil {
			t.Fatalf("expected %s without auth or allow-unauthenticated to fail", tc.proto)
		}
		// Succeeds with explicit allow-unauthenticated opt-in
		s, err := New(ctx, Config{Protocol: tc.proto, Endpoint: tc.endpoint, AllowUnauthenticated: true})
		if err != nil {
			t.Fatalf("expected %s with AllowUnauthenticated=true to succeed: %v", tc.proto, err)
		}
		_ = s.Close()
		// Succeeds with custom API-key header
		s2, err := New(ctx, Config{
			Protocol: tc.proto,
			Endpoint: tc.endpoint,
			Headers:  map[string]string{"x-api-key": "secret"},
		})
		if err != nil {
			t.Fatalf("expected %s with auth header to succeed: %v", tc.proto, err)
		}
		_ = s2.Close()
	}
}

func TestHTTPProtocolCRUDAndPrefixResolve(t *testing.T) {
	var mu sync.Mutex
	objects := make(map[string][]byte)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer secret-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			objects[r.URL.Path] = body
			w.WriteHeader(http.StatusCreated)
		case http.MethodHead:
			if _, ok := objects[r.URL.Path]; !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			data, ok := objects[r.URL.Path]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_, _ = w.Write(data)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	store, err := New(ctx, Config{
		Protocol:    ProtocolHTTP,
		Endpoint:    srv.URL,
		Prefix:      "runner-cache",
		BearerToken: "secret-token",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	if err := store.Put(ctx, "go-1.27-a", bytes.NewReader([]byte("alpha")), 5); err != nil {
		t.Fatalf("Put alpha: %v", err)
	}
	time.Sleep(10 * time.Millisecond)
	if err := store.Put(ctx, "go-1.27-b", bytes.NewReader([]byte("bravo")), 5); err != nil {
		t.Fatalf("Put bravo: %v", err)
	}

	res, err := backend.Resolve(ctx, store, "go-1.27-c", []string{"go-1.27-"})
	if err != nil || res.ExactMatch || res.MatchedKey != "go-1.27-b" {
		t.Fatalf("expected fallback to go-1.27-b, got %+v err=%v", res, err)
	}

	rc, err := store.Get(ctx, res.MatchedKey)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(got) != "bravo" {
		t.Fatalf("unexpected payload %q", got)
	}
}

func TestWebDAVProtocolCRUDAndPropfind(t *testing.T) {
	var mu sync.Mutex
	type entry struct {
		data    []byte
		modTime time.Time
	}
	objects := make(map[string]entry)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case "MKCOL":
			w.WriteHeader(http.StatusCreated)
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			objects[r.URL.Path] = entry{data: body, modTime: time.Now().UTC()}
			w.WriteHeader(http.StatusCreated)
		case http.MethodHead:
			if _, ok := objects[r.URL.Path]; !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			e, ok := objects[r.URL.Path]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_, _ = w.Write(e.data)
		case "PROPFIND":
			var b strings.Builder
			b.WriteString(`<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:">`)
			for p, e := range objects {
				if strings.HasPrefix(p, r.URL.Path) {
					fmt.Fprintf(&b, `<D:response><D:href>%s</D:href><D:propstat><D:prop><D:getlastmodified>%s</D:getlastmodified><D:getcontentlength>%d</D:getcontentlength></D:prop></D:propstat></D:response>`,
						p, e.modTime.Format(http.TimeFormat), len(e.data))
				}
			}
			b.WriteString(`</D:multistatus>`)
			w.WriteHeader(http.StatusMultiStatus)
			_, _ = w.Write([]byte(b.String()))
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	store, err := New(ctx, Config{
		Protocol: ProtocolWebDAV,
		Endpoint: srv.URL,
		Prefix:   "dav/caches",
		Username: "davuser",
		Password: "davpassword",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	if err := store.Put(ctx, "pnpm-1", bytes.NewReader([]byte("one")), 3); err != nil {
		t.Fatalf("Put pnpm-1: %v", err)
	}
	// HTTP Date header has 1-second resolution; verify deterministic tie-break / listing.
	if err := store.Put(ctx, "pnpm-2", bytes.NewReader([]byte("two")), 3); err != nil {
		t.Fatalf("Put pnpm-2: %v", err)
	}

	res, err := backend.Resolve(ctx, store, "pnpm-3", []string{"pnpm-"})
	if err != nil || res.ExactMatch || res.MatchedKey != "pnpm-2" {
		t.Fatalf("expected pnpm-2 via PROPFIND, got %+v err=%v", res, err)
	}
}

func TestBazelHTTPProtocolCRUDAndDedup(t *testing.T) {
	var mu sync.Mutex
	cas := make(map[string][]byte)
	ac := make(map[string][]byte)
	casPuts := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		p := strings.TrimPrefix(r.URL.Path, "/")
		var target map[string][]byte
		var hash string
		if strings.HasPrefix(p, "cas/") {
			target = cas
			hash = strings.TrimPrefix(p, "cas/")
		} else if strings.HasPrefix(p, "ac/") {
			target = ac
			hash = strings.TrimPrefix(p, "ac/")
		} else {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			if strings.HasPrefix(p, "cas/") {
				casPuts++
			}
			target[hash] = body
			w.WriteHeader(http.StatusOK)
		case http.MethodHead:
			if _, ok := target[hash]; !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			data, ok := target[hash]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_, _ = w.Write(data)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	store, err := New(ctx, Config{
		Protocol:             ProtocolBazelHTTP,
		Endpoint:             srv.URL,
		Prefix:               "repo-a",
		AllowUnauthenticated: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	payload := []byte("identical-archive-content")
	if err := store.Put(ctx, "bazel-k1", bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	// Second key with identical payload should deduplicate CAS upload!
	if err := store.Put(ctx, "bazel-k2", bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	if casPuts != 1 {
		t.Fatalf("expected CAS dedup (1 upload), got %d uploads", casPuts)
	}

	rc, err := store.Get(ctx, "bazel-k2")
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(got) != string(payload) {
		t.Fatalf("unexpected payload %q", got)
	}

	res, err := backend.Resolve(ctx, store, "bazel-k3", []string{"bazel-"})
	if err != nil || res.ExactMatch || res.MatchedKey != "bazel-k2" {
		t.Fatalf("expected bazel-k2 fallback, got %+v err=%v", res, err)
	}
}

type fakeBazelREAPIServer struct {
	repb.UnimplementedActionCacheServer
	repb.UnimplementedContentAddressableStorageServer
	bytestream.UnimplementedByteStreamServer

	mu    sync.Mutex
	blobs map[string][]byte
	ac    map[string]*repb.ActionResult
}

func (f *fakeBazelREAPIServer) GetActionResult(_ context.Context, req *repb.GetActionResultRequest) (*repb.ActionResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	res, ok := f.ac[req.ActionDigest.Hash]
	if !ok {
		return nil, status.Error(codes.NotFound, "not found")
	}
	return res, nil
}

func (f *fakeBazelREAPIServer) UpdateActionResult(_ context.Context, req *repb.UpdateActionResultRequest) (*repb.ActionResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ac[req.ActionDigest.Hash] = req.ActionResult
	return req.ActionResult, nil
}

func (f *fakeBazelREAPIServer) FindMissingBlobs(_ context.Context, req *repb.FindMissingBlobsRequest) (*repb.FindMissingBlobsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var missing []*repb.Digest
	for _, d := range req.BlobDigests {
		if _, ok := f.blobs[d.Hash]; !ok {
			missing = append(missing, d)
		}
	}
	return &repb.FindMissingBlobsResponse{MissingBlobDigests: missing}, nil
}

func (f *fakeBazelREAPIServer) Write(stream bytestream.ByteStream_WriteServer) error {
	var hash string
	var buf bytes.Buffer
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if req.ResourceName != "" {
			parts := strings.Split(req.ResourceName, "/")
			if len(parts) >= 2 {
				hash = parts[len(parts)-2]
			}
		}
		buf.Write(req.Data)
		if req.FinishWrite {
			break
		}
	}
	f.mu.Lock()
	f.blobs[hash] = buf.Bytes()
	f.mu.Unlock()
	return stream.SendAndClose(&bytestream.WriteResponse{CommittedSize: int64(buf.Len())})
}

func (f *fakeBazelREAPIServer) Read(req *bytestream.ReadRequest, stream bytestream.ByteStream_ReadServer) error {
	parts := strings.Split(req.ResourceName, "/")
	if len(parts) < 2 {
		return status.Error(codes.InvalidArgument, "bad resource name")
	}
	hash := parts[len(parts)-2]
	f.mu.Lock()
	data, ok := f.blobs[hash]
	f.mu.Unlock()
	if !ok {
		return status.Error(codes.NotFound, "blob not found")
	}
	return stream.Send(&bytestream.ReadResponse{Data: data})
}

func TestBazelGRPCProtocolCRUD(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lis.Close() }()

	fake := &fakeBazelREAPIServer{
		blobs: make(map[string][]byte),
		ac:    make(map[string]*repb.ActionResult),
	}
	grpcSrv := grpc.NewServer()
	repb.RegisterActionCacheServer(grpcSrv, fake)
	repb.RegisterContentAddressableStorageServer(grpcSrv, fake)
	bytestream.RegisterByteStreamServer(grpcSrv, fake)
	go func() { _ = grpcSrv.Serve(lis) }()
	defer grpcSrv.Stop()

	ctx := context.Background()
	store, err := New(ctx, Config{
		Protocol:             ProtocolBazelGRPC,
		Endpoint:             "grpc://" + lis.Addr().String(),
		InstanceName:         "main",
		Prefix:               "ci",
		AllowUnauthenticated: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	payload := []byte("grpc-bytestream-archive-payload")
	if err := store.Put(ctx, "rust-1.85-a", bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatalf("Put rust-1.85-a: %v", err)
	}

	ok, err := store.Exists(ctx, "rust-1.85-a")
	if err != nil || !ok {
		t.Fatalf("expected Exists=true, got ok=%v err=%v", ok, err)
	}

	rc, err := store.Get(ctx, "rust-1.85-a")
	if err != nil {
		t.Fatalf("Get rust-1.85-a: %v", err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(got) != string(payload) {
		t.Fatalf("unexpected payload %q", got)
	}

	res, err := backend.Resolve(ctx, store, "rust-1.85-b", []string{"rust-1.85-"})
	if err != nil || res.ExactMatch || res.MatchedKey != "rust-1.85-a" {
		t.Fatalf("expected fallback to rust-1.85-a, got %+v err=%v", res, err)
	}
}

// TestBazelRemoteHTTPContainerIntegration runs against a real buchgr/bazel-remote-cache container.
func TestBazelRemoteHTTPContainerIntegration(t *testing.T) {
	endpoint := os.Getenv("BAZEL_REMOTE_HTTP_ENDPOINT")
	if endpoint == "" {
		t.Skip("BAZEL_REMOTE_HTTP_ENDPOINT not set")
	}

	ctx := context.Background()
	store, err := New(ctx, Config{
		Protocol:             ProtocolBazelHTTP,
		Endpoint:             endpoint,
		Prefix:               "ci-bazel-http",
		AllowUnauthenticated: true,
	})
	if err != nil {
		t.Fatalf("New bazel-http store: %v", err)
	}
	defer func() { _ = store.Close() }()

	prefix := "emu-bhttp-" + time.Now().UTC().Format("20060102150405.000000") + "-"
	key := prefix + "v1"
	payload := []byte("real bazel-remote-cache HTTP integration payload")
	if err := store.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatalf("Put: %v", err)
	}

	res, err := backend.Resolve(ctx, store, prefix+"v2", []string{prefix})
	if err != nil || res.ExactMatch || res.MatchedKey != key {
		t.Fatalf("Resolve fallback failed: res=%+v err=%v", res, err)
	}

	rc, err := store.Get(ctx, res.MatchedKey)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(got) != string(payload) {
		t.Fatalf("got %q, want %q", got, payload)
	}
}

// TestBazelRemoteGRPCContainerIntegration runs against a real buchgr/bazel-remote-cache container.
func TestBazelRemoteGRPCContainerIntegration(t *testing.T) {
	endpoint := os.Getenv("BAZEL_REMOTE_GRPC_ENDPOINT")
	if endpoint == "" {
		t.Skip("BAZEL_REMOTE_GRPC_ENDPOINT not set")
	}

	ctx := context.Background()
	store, err := New(ctx, Config{
		Protocol:             ProtocolBazelGRPC,
		Endpoint:             endpoint,
		Prefix:               "ci-bazel-grpc",
		AllowUnauthenticated: true,
	})
	if err != nil {
		t.Fatalf("New bazel-grpc store: %v", err)
	}
	defer func() { _ = store.Close() }()

	prefix := "emu-bgrpc-" + time.Now().UTC().Format("20060102150405.000000") + "-"
	key := prefix + "v1"
	payload := []byte("real bazel-remote-cache gRPC integration payload")
	if err := store.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatalf("Put: %v", err)
	}

	res, err := backend.Resolve(ctx, store, prefix+"v2", []string{prefix})
	if err != nil || res.ExactMatch || res.MatchedKey != key {
		t.Fatalf("Resolve fallback failed: res=%+v err=%v", res, err)
	}

	rc, err := store.Get(ctx, res.MatchedKey)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(got) != string(payload) {
		t.Fatalf("got %q, want %q", got, payload)
	}
}
