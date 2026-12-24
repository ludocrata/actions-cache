package remote

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"

	repb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/ludocrata/actions-cache/internal/backend"
	"google.golang.org/protobuf/proto"
)

// Protocol identifies the remote cache transport protocol.
type Protocol string

const (
	ProtocolHTTP      Protocol = "http"
	ProtocolWebDAV    Protocol = "webdav"
	ProtocolBazelHTTP Protocol = "bazel-http"
	ProtocolBazelGRPC Protocol = "bazel-grpc"
)

// Config configures the remote cache backend (HTTP, WebDAV, Bazel HTTP, Bazel gRPC).
type Config struct {
	Protocol     Protocol
	Endpoint     string
	Prefix       string
	InstanceName string // Used by bazel-grpc
	BearerToken  string
	Username             string
	Password             string
	Headers              map[string]string
	AllowUnauthenticated bool  // Must be explicitly set to allow requests without credentials
	TLS                  *bool // Used by bazel-grpc; nil defaults to true unless endpoint starts with http://
	Timeout              time.Duration
}

func hasAuthConfig(cfg Config) bool {
	if strings.TrimSpace(cfg.BearerToken) != "" {
		return true
	}
	if strings.TrimSpace(cfg.Username) != "" && cfg.Password != "" {
		return true
	}
	for k, v := range cfg.Headers {
		if strings.TrimSpace(k) != "" && strings.TrimSpace(v) != "" {
			return true
		}
	}
	return false
}

// New constructs a backend.Store for the requested remote protocol.
func New(ctx context.Context, cfg Config) (backend.Store, error) {
	if strings.TrimSpace(cfg.Endpoint) == "" {
		return nil, errors.New("remote backend requires a non-empty endpoint")
	}
	if !hasAuthConfig(cfg) && !cfg.AllowUnauthenticated {
		return nil, errors.New("remote backend requires authentication by default (provide bearer-token, username/password, or auth headers-json, or explicitly set allow-unauthenticated=true)")
	}

	proto := Protocol(strings.ToLower(strings.TrimSpace(string(cfg.Protocol))))
	if proto == "" {
		proto = ProtocolHTTP
	}

	switch proto {
	case ProtocolHTTP, ProtocolWebDAV, ProtocolBazelHTTP:
		return newHTTPStore(cfg, proto)
	case ProtocolBazelGRPC:
		return newBazelGRPCStore(ctx, cfg)
	default:
		return nil, fmt.Errorf("unsupported remote protocol %q (expected http, webdav, bazel-http, or bazel-grpc)", cfg.Protocol)
	}
}

type indexEntry struct {
	Key       string    `json:"key"`
	Size      int64     `json:"size"`
	UpdatedAt time.Time `json:"updatedAt"`
}

type cacheIndex struct {
	Entries map[string]indexEntry `json:"entries"`
}

type bazelACRecord struct {
	Key       string    `json:"key"`
	Digest    string    `json:"digest"`
	Size      int64     `json:"size"`
	UpdatedAt time.Time `json:"updatedAt"`
}

type httpStore struct {
	proto       Protocol
	baseURL     *url.URL
	prefix      string
	bearerToken string
	username    string
	password    string
	headers     map[string]string
	client      *http.Client
}

func newHTTPStore(cfg Config, proto Protocol) (*httpStore, error) {
	parsed, err := url.Parse(strings.TrimRight(strings.TrimSpace(cfg.Endpoint), "/"))
	if err != nil {
		return nil, fmt.Errorf("parse remote endpoint: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("remote %s endpoint must start with http:// or https://", proto)
	}

	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Minute
	}

	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.ForceAttemptHTTP2 = true
	transport.MaxIdleConns = 64
	transport.MaxIdleConnsPerHost = 16

	return &httpStore{
		proto:       proto,
		baseURL:     parsed,
		prefix:      backend.CleanPrefix(cfg.Prefix),
		bearerToken: cfg.BearerToken,
		username:    cfg.Username,
		password:    cfg.Password,
		headers:     cfg.Headers,
		client: &http.Client{
			Transport: transport,
			Timeout:   timeout,
		},
	}, nil
}

func (s *httpStore) Name() string { return "remote:" + string(s.proto) }

func (s *httpStore) Close() error {
	s.client.CloseIdleConnections()
	return nil
}

func (s *httpStore) applyAuth(req *http.Request) {
	if s.bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+s.bearerToken)
	} else if s.username != "" || s.password != "" {
		req.SetBasicAuth(s.username, s.password)
	}
	for k, v := range s.headers {
		req.Header.Set(k, v)
	}
}

func (s *httpStore) objectURL(relPath string) string {
	u := *s.baseURL
	u.Path = path.Join(u.Path, relPath)
	return u.String()
}

func (s *httpStore) scopedKey(key string) string {
	if s.prefix == "" {
		return key
	}
	return s.prefix + "/" + key
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (s *httpStore) bazelACKeyHash(logicalKey string) string {
	return sha256Hex([]byte("actions-cache:v1:" + s.scopedKey(logicalKey)))
}

func (s *httpStore) bazelIndexHash() string {
	return sha256Hex([]byte("actions-cache:v1:index:" + s.prefix))
}

func (s *httpStore) httpIndexPath() string {
	if s.prefix == "" {
		return "_actions_cache_index.json"
	}
	return s.prefix + "/_actions_cache_index.json"
}

func (s *httpStore) Exists(ctx context.Context, key string) (bool, error) {
	switch s.proto {
	case ProtocolBazelHTTP:
		if _, digest, _, ok := backend.ParseCASKey(key); ok {
			return s.headExists(ctx, s.objectURL("cas/"+digest))
		}
		rec, err := s.getBazelACRecord(ctx, key)
		if errors.Is(err, backend.ErrNotFound) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		return s.headExists(ctx, s.objectURL("cas/"+rec.Digest))
	default:
		objPath := backend.ObjectName(s.prefix, key)
		return s.headExists(ctx, s.objectURL(objPath))
	}
}

func (s *httpStore) headExists(ctx context.Context, targetURL string) (bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, targetURL, nil)
	if err != nil {
		return false, err
	}
	s.applyAuth(req)
	resp, err := s.client.Do(req)
	if err != nil {
		return false, err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)

	if resp.StatusCode == http.StatusNotFound {
		return false, nil
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return true, nil
	}
	return false, fmt.Errorf("HEAD %s failed with status %d", targetURL, resp.StatusCode)
}

func (s *httpStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	var targetURL string
	switch s.proto {
	case ProtocolBazelHTTP:
		if _, digest, _, ok := backend.ParseCASKey(key); ok {
			targetURL = s.objectURL("cas/" + digest)
		} else {
			rec, err := s.getBazelACRecord(ctx, key)
			if err != nil {
				return nil, err
			}
			targetURL = s.objectURL("cas/" + rec.Digest)
		}
	default:
		targetURL = s.objectURL(backend.ObjectName(s.prefix, key))
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return nil, err
	}
	s.applyAuth(req)
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusNotFound {
		_ = resp.Body.Close()
		return nil, backend.ErrNotFound
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		return nil, fmt.Errorf("GET %s failed with status %d: %s", targetURL, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return resp.Body, nil
}

func (s *httpStore) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	switch s.proto {
	case ProtocolBazelHTTP:
		if _, digest, _, ok := backend.ParseCASKey(key); ok {
			return s.httpPut(ctx, s.objectURL("cas/"+digest), r, size, "application/octet-stream")
		}
		return s.putBazelHTTP(ctx, key, r)
	case ProtocolWebDAV:
		if err := s.ensureWebDAVDirs(ctx); err != nil {
			return err
		}
		targetURL := s.objectURL(backend.ObjectName(s.prefix, key))
		return s.httpPut(ctx, targetURL, r, size, "application/octet-stream")
	default:
		targetURL := s.objectURL(backend.ObjectName(s.prefix, key))
		if err := s.httpPut(ctx, targetURL, r, size, "application/octet-stream"); err != nil {
			return err
		}
		// Best-effort index update so restore-keys prefix matching works on plain HTTP servers.
		// Internal shard objects are skipped so concurrent shard uploads never contend on the index.
		if !backend.IsInternalKey(key) {
			_ = s.updateHTTPIndex(ctx, key, size)
		}
		return nil
	}
}

func (s *httpStore) httpPut(ctx context.Context, targetURL string, r io.Reader, size int64, contentType string) error {
	// Wrap with io.NopCloser so net/http does not close the caller's underlying reader/file.
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, targetURL, io.NopCloser(r))
	if err != nil {
		return err
	}
	if size >= 0 {
		req.ContentLength = size
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	s.applyAuth(req)

	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("PUT %s failed with status %d: %s", targetURL, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

func (s *httpStore) ensureWebDAVDirs(ctx context.Context) error {
	if s.prefix == "" {
		return nil
	}
	parts := strings.Split(s.prefix, "/")
	cur := ""
	for _, p := range parts {
		if cur == "" {
			cur = p
		} else {
			cur = cur + "/" + p
		}
		req, err := http.NewRequestWithContext(ctx, "MKCOL", s.objectURL(cur)+"/", nil)
		if err != nil {
			return err
		}
		s.applyAuth(req)
		resp, err := s.client.Do(req)
		if err != nil {
			return err
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		// 201 Created, 405 Method Not Allowed (already exists), 301/409 are non-fatal for existing dirs.
		if resp.StatusCode >= 500 || resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			return fmt.Errorf("MKCOL %s failed with status %d", cur, resp.StatusCode)
		}
	}
	return nil
}

func (s *httpStore) putBazelHTTP(ctx context.Context, key string, r io.Reader) error {
	// Stream to hash + buffer (or temp file when large) so we know the exact SHA-256 digest for /cas/<sha256>.
	var buf bytes.Buffer
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(&buf, h), r)
	if err != nil {
		return fmt.Errorf("hash archive for bazel-http: %w", err)
	}
	digest := hex.EncodeToString(h.Sum(nil))

	casURL := s.objectURL("cas/" + digest)
	exists, err := s.headExists(ctx, casURL)
	if err != nil || !exists {
		if err := s.httpPut(ctx, casURL, bytes.NewReader(buf.Bytes()), n, "application/octet-stream"); err != nil {
			return fmt.Errorf("upload bazel CAS blob: %w", err)
		}
	}

	rec := bazelACRecord{
		Key:       key,
		Digest:    digest,
		Size:      n,
		UpdatedAt: time.Now().UTC(),
	}
	recBytes, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	arBytes, err := proto.Marshal(&repb.ActionResult{
		OutputFiles: []*repb.OutputFile{
			{
				Path: "archive.cache",
				Digest: &repb.Digest{
					Hash:      digest,
					SizeBytes: n,
				},
			},
		},
		StdoutRaw: recBytes,
	})
	if err != nil {
		return fmt.Errorf("marshal bazel ActionResult: %w", err)
	}
	acURL := s.objectURL("ac/" + s.bazelACKeyHash(key))
	if err := s.httpPut(ctx, acURL, bytes.NewReader(arBytes), int64(len(arBytes)), "application/octet-stream"); err != nil {
		return fmt.Errorf("upload bazel AC entry: %w", err)
	}

	// Best-effort index update in AC for restore-keys support (skip internal shard objects).
	if !backend.IsInternalKey(key) {
		_ = s.updateBazelHTTPIndex(ctx, key, n)
	}
	return nil
}

func (s *httpStore) getBazelACRecord(ctx context.Context, key string) (bazelACRecord, error) {
	acURL := s.objectURL("ac/" + s.bazelACKeyHash(key))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, acURL, nil)
	if err != nil {
		return bazelACRecord{}, err
	}
	s.applyAuth(req)
	resp, err := s.client.Do(req)
	if err != nil {
		return bazelACRecord{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		return bazelACRecord{}, backend.ErrNotFound
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return bazelACRecord{}, fmt.Errorf("GET %s failed with status %d", acURL, resp.StatusCode)
	}
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return bazelACRecord{}, fmt.Errorf("read bazel AC record: %w", err)
	}

	var ar repb.ActionResult
	if err := proto.Unmarshal(raw, &ar); err == nil {
		if len(ar.OutputFiles) > 0 && ar.OutputFiles[0].Digest != nil {
			return bazelACRecord{
				Key:    key,
				Digest: ar.OutputFiles[0].Digest.Hash,
				Size:   ar.OutputFiles[0].Digest.SizeBytes,
			}, nil
		}
		if len(ar.StdoutRaw) > 0 {
			var rec bazelACRecord
			if err := json.Unmarshal(ar.StdoutRaw, &rec); err == nil && rec.Digest != "" {
				return rec, nil
			}
		}
	}

	var rec bazelACRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return bazelACRecord{}, fmt.Errorf("decode bazel AC record: %w", err)
	}
	return rec, nil
}

func (s *httpStore) ListPrefix(ctx context.Context, prefix string) ([]backend.ObjectInfo, error) {
	switch s.proto {
	case ProtocolWebDAV:
		return s.listWebDAV(ctx, prefix)
	case ProtocolBazelHTTP:
		return s.listFromIndexURL(ctx, s.objectURL("ac/"+s.bazelIndexHash()), prefix)
	default:
		return s.listFromIndexURL(ctx, s.objectURL(s.httpIndexPath()), prefix)
	}
}

func (s *httpStore) loadIndexFromURL(ctx context.Context, indexURL string) cacheIndex {
	idx := cacheIndex{Entries: make(map[string]indexEntry)}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, indexURL, nil)
	if err != nil {
		return idx
	}
	s.applyAuth(req)
	resp, err := s.client.Do(req)
	if err != nil {
		return idx
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return idx
	}
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return idx
	}
	if s.proto == ProtocolBazelHTTP {
		var ar repb.ActionResult
		if err := proto.Unmarshal(raw, &ar); err == nil && len(ar.StdoutRaw) > 0 {
			_ = json.Unmarshal(ar.StdoutRaw, &idx)
		}
	} else {
		_ = json.Unmarshal(raw, &idx)
	}
	if idx.Entries == nil {
		idx.Entries = make(map[string]indexEntry)
	}
	return idx
}

func (s *httpStore) listFromIndexURL(ctx context.Context, indexURL, prefix string) ([]backend.ObjectInfo, error) {
	idx := s.loadIndexFromURL(ctx, indexURL)
	var out []backend.ObjectInfo
	for _, entry := range idx.Entries {
		if strings.HasPrefix(entry.Key, prefix) {
			out = append(out, backend.ObjectInfo{
				Key:       entry.Key,
				Size:      entry.Size,
				UpdatedAt: entry.UpdatedAt,
			})
		}
	}
	return out, nil
}

func (s *httpStore) updateHTTPIndex(ctx context.Context, key string, size int64) error {
	indexURL := s.objectURL(s.httpIndexPath())
	idx := s.loadIndexFromURL(ctx, indexURL)
	idx.Entries[key] = indexEntry{
		Key:       key,
		Size:      size,
		UpdatedAt: time.Now().UTC(),
	}
	data, err := json.Marshal(idx)
	if err != nil {
		return err
	}
	return s.httpPut(ctx, indexURL, bytes.NewReader(data), int64(len(data)), "application/json")
}

func (s *httpStore) updateBazelHTTPIndex(ctx context.Context, key string, size int64) error {
	indexURL := s.objectURL("ac/" + s.bazelIndexHash())
	idx := s.loadIndexFromURL(ctx, indexURL)
	idx.Entries[key] = indexEntry{
		Key:       key,
		Size:      size,
		UpdatedAt: time.Now().UTC(),
	}
	data, err := json.Marshal(idx)
	if err != nil {
		return err
	}
	arBytes, err := proto.Marshal(&repb.ActionResult{StdoutRaw: data})
	if err != nil {
		return err
	}
	return s.httpPut(ctx, indexURL, bytes.NewReader(arBytes), int64(len(arBytes)), "application/octet-stream")
}

type davMultistatus struct {
	Responses []davResponse `xml:"response"`
}

type davResponse struct {
	Href     string      `xml:"href"`
	Propstat davPropstat `xml:"propstat"`
}

type davPropstat struct {
	Prop davProp `xml:"prop"`
}

type davProp struct {
	LastModified  string `xml:"getlastmodified"`
	ContentLength int64  `xml:"getcontentlength"`
}

func (s *httpStore) listWebDAV(ctx context.Context, prefix string) ([]backend.ObjectInfo, error) {
	dirPath := s.prefix
	targetURL := s.objectURL(dirPath)
	if !strings.HasSuffix(targetURL, "/") {
		targetURL += "/"
	}

	req, err := http.NewRequestWithContext(ctx, "PROPFIND", targetURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Depth", "1")
	s.applyAuth(req)

	resp, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	if resp.StatusCode != http.StatusMultiStatus && (resp.StatusCode < 200 || resp.StatusCode >= 300) {
		return nil, fmt.Errorf("PROPFIND %s failed with status %d", targetURL, resp.StatusCode)
	}

	var ms davMultistatus
	if err := xml.NewDecoder(resp.Body).Decode(&ms); err != nil {
		return nil, fmt.Errorf("decode WebDAV PROPFIND XML: %w", err)
	}

	var out []backend.ObjectInfo
	for _, r := range ms.Responses {
		hrefPath := r.Href
		if parsed, err := url.Parse(r.Href); err == nil {
			hrefPath = parsed.Path
		}
		base := path.Base(strings.TrimSuffix(hrefPath, "/"))
		if !strings.HasSuffix(base, backend.CacheFileSuffix) {
			continue
		}
		key, err := backend.DecodeKey(strings.TrimSuffix(base, backend.CacheFileSuffix))
		if err != nil || !strings.HasPrefix(key, prefix) {
			continue
		}
		var modTime time.Time
		if r.Propstat.Prop.LastModified != "" {
			if t, err := http.ParseTime(r.Propstat.Prop.LastModified); err == nil {
				modTime = t
			}
		}
		out = append(out, backend.ObjectInfo{
			Key:       key,
			Size:      r.Propstat.Prop.ContentLength,
			UpdatedAt: modTime,
		})
	}
	return out, nil
}
