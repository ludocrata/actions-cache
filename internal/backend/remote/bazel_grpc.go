package remote

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"strings"
	"time"

	repb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/google/uuid"
	"github.com/ludocrata/actions-cache/internal/backend"
	"google.golang.org/genproto/googleapis/bytestream"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const grpcChunkSize = 1024 * 1024 // 1 MiB ByteStream chunks

type bazelGRPCStore struct {
	conn         *grpc.ClientConn
	acClient     repb.ActionCacheClient
	casClient    repb.ContentAddressableStorageClient
	bsClient     bytestream.ByteStreamClient
	instanceName string
	prefix       string
	bearerToken  string
	headers      map[string]string
}

func newBazelGRPCStore(_ context.Context, cfg Config) (*bazelGRPCStore, error) {
	target := strings.TrimSpace(cfg.Endpoint)
	useTLS := true

	if strings.HasPrefix(target, "grpc://") || strings.HasPrefix(target, "http://") {
		u, err := url.Parse(target)
		if err != nil {
			return nil, fmt.Errorf("parse bazel-grpc endpoint: %w", err)
		}
		target = u.Host
		useTLS = false
	} else if strings.HasPrefix(target, "grpcs://") || strings.HasPrefix(target, "https://") {
		u, err := url.Parse(target)
		if err != nil {
			return nil, fmt.Errorf("parse bazel-grpc endpoint: %w", err)
		}
		target = u.Host
		useTLS = true
	}

	if cfg.TLS != nil {
		useTLS = *cfg.TLS
	}

	var dialOpt grpc.DialOption
	if useTLS {
		dialOpt = grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12}))
	} else {
		dialOpt = grpc.WithTransportCredentials(insecure.NewCredentials())
	}

	conn, err := grpc.NewClient(target, dialOpt)
	if err != nil {
		return nil, fmt.Errorf("dial bazel-grpc %q: %w", target, err)
	}

	return &bazelGRPCStore{
		conn:         conn,
		acClient:     repb.NewActionCacheClient(conn),
		casClient:    repb.NewContentAddressableStorageClient(conn),
		bsClient:     bytestream.NewByteStreamClient(conn),
		instanceName: strings.Trim(strings.TrimSpace(cfg.InstanceName), "/"),
		prefix:       backend.CleanPrefix(cfg.Prefix),
		bearerToken:  cfg.BearerToken,
		headers:      cfg.Headers,
	}, nil
}

func (s *bazelGRPCStore) Name() string { return "remote:bazel-grpc" }

func (s *bazelGRPCStore) Close() error {
	return s.conn.Close()
}

func (s *bazelGRPCStore) withMetadata(ctx context.Context) context.Context {
	pairs := make([]string, 0, len(s.headers)*2+2)
	if s.bearerToken != "" {
		pairs = append(pairs, "authorization", "Bearer "+s.bearerToken)
	}
	for k, v := range s.headers {
		pairs = append(pairs, strings.ToLower(k), v)
	}
	if len(pairs) == 0 {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, pairs...)
}

func (s *bazelGRPCStore) actionDigest(logicalKey string) *repb.Digest {
	scoped := logicalKey
	if s.prefix != "" {
		scoped = s.prefix + "/" + logicalKey
	}
	raw := []byte("actions-cache:grpc:v1:" + scoped)
	sum := sha256.Sum256(raw)
	return &repb.Digest{
		Hash:      hex.EncodeToString(sum[:]),
		SizeBytes: int64(len(raw)),
	}
}

func (s *bazelGRPCStore) indexDigest() *repb.Digest {
	raw := []byte("actions-cache:grpc:v1:index:" + s.prefix)
	sum := sha256.Sum256(raw)
	return &repb.Digest{
		Hash:      hex.EncodeToString(sum[:]),
		SizeBytes: int64(len(raw)),
	}
}

func (s *bazelGRPCStore) casReadResource(d *repb.Digest) string {
	if s.instanceName == "" {
		return fmt.Sprintf("blobs/%s/%d", d.Hash, d.SizeBytes)
	}
	return fmt.Sprintf("%s/blobs/%s/%d", s.instanceName, d.Hash, d.SizeBytes)
}

func (s *bazelGRPCStore) casWriteResource(d *repb.Digest) string {
	id := uuid.NewString()
	if s.instanceName == "" {
		return fmt.Sprintf("uploads/%s/blobs/%s/%d", id, d.Hash, d.SizeBytes)
	}
	return fmt.Sprintf("%s/uploads/%s/blobs/%s/%d", s.instanceName, id, d.Hash, d.SizeBytes)
}

func (s *bazelGRPCStore) getActionRecord(ctx context.Context, key string) (*repb.Digest, error) {
	ctx = s.withMetadata(ctx)
	res, err := s.acClient.GetActionResult(ctx, &repb.GetActionResultRequest{
		InstanceName: s.instanceName,
		ActionDigest: s.actionDigest(key),
		InlineStdout: true,
	})
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, backend.ErrNotFound
		}
		return nil, fmt.Errorf("GetActionResult: %w", err)
	}
	if len(res.OutputFiles) > 0 && res.OutputFiles[0].Digest != nil {
		return res.OutputFiles[0].Digest, nil
	}
	if len(res.StdoutRaw) > 0 {
		var rec bazelACRecord
		if err := json.Unmarshal(res.StdoutRaw, &rec); err == nil && rec.Digest != "" {
			return &repb.Digest{Hash: rec.Digest, SizeBytes: rec.Size}, nil
		}
	}
	return nil, backend.ErrNotFound
}

func (s *bazelGRPCStore) Exists(ctx context.Context, key string) (bool, error) {
	var blobDigest *repb.Digest
	if _, hash, sz, ok := backend.ParseCASKey(key); ok {
		blobDigest = &repb.Digest{Hash: hash, SizeBytes: sz}
	} else {
		var err error
		blobDigest, err = s.getActionRecord(ctx, key)
		if err != nil {
			if err == backend.ErrNotFound {
				return false, nil
			}
			return false, err
		}
	}
	ctx = s.withMetadata(ctx)
	resp, err := s.casClient.FindMissingBlobs(ctx, &repb.FindMissingBlobsRequest{
		InstanceName: s.instanceName,
		BlobDigests:  []*repb.Digest{blobDigest},
	})
	if err != nil {
		return false, fmt.Errorf("FindMissingBlobs: %w", err)
	}
	return len(resp.MissingBlobDigests) == 0, nil
}

// ExistsBatch implements backend.BatchExister using Bazel REAPI FindMissingBlobs
// to check hundreds of CAS file blobs in minimal gRPC round-trips.
func (s *bazelGRPCStore) ExistsBatch(ctx context.Context, keys []string) (map[string]bool, error) {
	result := make(map[string]bool, len(keys))
	ctx = s.withMetadata(ctx)

	type pending struct {
		key    string
		digest *repb.Digest
	}
	var casBatch []pending
	for _, k := range keys {
		if _, hash, sz, ok := backend.ParseCASKey(k); ok {
			casBatch = append(casBatch, pending{
				key:    k,
				digest: &repb.Digest{Hash: hash, SizeBytes: sz},
			})
			result[k] = true
		} else {
			ok, err := s.Exists(ctx, k)
			if err != nil {
				return nil, err
			}
			result[k] = ok
		}
	}

	const batchSize = 500
	for start := 0; start < len(casBatch); start += batchSize {
		end := start + batchSize
		if end > len(casBatch) {
			end = len(casBatch)
		}
		chunk := casBatch[start:end]
		digests := make([]*repb.Digest, len(chunk))
		byHash := make(map[string][]string, len(chunk))
		for i, p := range chunk {
			digests[i] = p.digest
			byHash[p.digest.Hash] = append(byHash[p.digest.Hash], p.key)
		}
		resp, err := s.casClient.FindMissingBlobs(ctx, &repb.FindMissingBlobsRequest{
			InstanceName: s.instanceName,
			BlobDigests:  digests,
		})
		if err != nil {
			return nil, fmt.Errorf("FindMissingBlobs batch: %w", err)
		}
		for _, missing := range resp.MissingBlobDigests {
			for _, k := range byHash[missing.Hash] {
				result[k] = false
			}
		}
	}
	return result, nil
}

func (s *bazelGRPCStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	var blobDigest *repb.Digest
	if _, hash, sz, ok := backend.ParseCASKey(key); ok {
		blobDigest = &repb.Digest{Hash: hash, SizeBytes: sz}
	} else {
		var err error
		blobDigest, err = s.getActionRecord(ctx, key)
		if err != nil {
			return nil, err
		}
	}

	ctx = s.withMetadata(ctx)
	stream, err := s.bsClient.Read(ctx, &bytestream.ReadRequest{
		ResourceName: s.casReadResource(blobDigest),
	})
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, backend.ErrNotFound
		}
		return nil, fmt.Errorf("ByteStream.Read: %w", err)
	}

	pr, pw := io.Pipe()
	go func() {
		for {
			resp, err := stream.Recv()
			if err == io.EOF {
				_ = pw.Close()
				return
			}
			if err != nil {
				if status.Code(err) == codes.NotFound {
					_ = pw.CloseWithError(backend.ErrNotFound)
				} else {
					_ = pw.CloseWithError(err)
				}
				return
			}
			if len(resp.Data) > 0 {
				if _, wErr := pw.Write(resp.Data); wErr != nil {
					return
				}
			}
		}
	}()

	return pr, nil
}

func (s *bazelGRPCStore) Put(ctx context.Context, key string, r io.Reader, _ int64) error {
	if _, hash, sz, ok := backend.ParseCASKey(key); ok {
		data, err := io.ReadAll(r)
		if err != nil {
			return fmt.Errorf("read CAS blob %q: %w", key, err)
		}
		ctx = s.withMetadata(ctx)
		return s.writeBlob(ctx, &repb.Digest{Hash: hash, SizeBytes: sz}, data)
	}

	var buf bytes.Buffer
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(&buf, h), r)
	if err != nil {
		return fmt.Errorf("hash archive for bazel-grpc: %w", err)
	}
	blobDigest := &repb.Digest{
		Hash:      hex.EncodeToString(h.Sum(nil)),
		SizeBytes: n,
	}

	ctx = s.withMetadata(ctx)
	missingResp, err := s.casClient.FindMissingBlobs(ctx, &repb.FindMissingBlobsRequest{
		InstanceName: s.instanceName,
		BlobDigests:  []*repb.Digest{blobDigest},
	})
	if err != nil || len(missingResp.MissingBlobDigests) > 0 {
		if err := s.writeBlob(ctx, blobDigest, buf.Bytes()); err != nil {
			return err
		}
	}

	rec := bazelACRecord{
		Key:       key,
		Digest:    blobDigest.Hash,
		Size:      n,
		UpdatedAt: time.Now().UTC(),
	}
	recBytes, _ := json.Marshal(rec)

	_, err = s.acClient.UpdateActionResult(ctx, &repb.UpdateActionResultRequest{
		InstanceName: s.instanceName,
		ActionDigest: s.actionDigest(key),
		ActionResult: &repb.ActionResult{
			OutputFiles: []*repb.OutputFile{
				{
					Path:   "archive.cache",
					Digest: blobDigest,
				},
			},
			StdoutRaw: recBytes,
		},
	})
	if err != nil {
		return fmt.Errorf("UpdateActionResult: %w", err)
	}

	if !backend.IsInternalKey(key) {
		_ = s.updateIndex(ctx, key, n)
	}
	return nil
}

func (s *bazelGRPCStore) writeBlob(ctx context.Context, d *repb.Digest, data []byte) error {
	stream, err := s.bsClient.Write(ctx)
	if err != nil {
		return fmt.Errorf("ByteStream.Write: %w", err)
	}

	resource := s.casWriteResource(d)
	var offset int64
	for offset < int64(len(data)) || (len(data) == 0 && offset == 0) {
		end := offset + grpcChunkSize
		if end > int64(len(data)) {
			end = int64(len(data))
		}
		chunk := data[offset:end]
		finish := end == int64(len(data))
		req := &bytestream.WriteRequest{
			WriteOffset: offset,
			FinishWrite: finish,
			Data:        chunk,
		}
		if offset == 0 {
			req.ResourceName = resource
		}
		if err := stream.Send(req); err != nil {
			return fmt.Errorf("ByteStream.Write send: %w", err)
		}
		offset = end
		if finish {
			break
		}
	}

	resp, err := stream.CloseAndRecv()
	if err != nil {
		return fmt.Errorf("ByteStream.Write close: %w", err)
	}
	if resp.CommittedSize != int64(len(data)) {
		return fmt.Errorf("ByteStream.Write committed %d bytes, want %d", resp.CommittedSize, len(data))
	}
	return nil
}

func (s *bazelGRPCStore) loadIndex(ctx context.Context) cacheIndex {
	idx := cacheIndex{Entries: make(map[string]indexEntry)}
	res, err := s.acClient.GetActionResult(ctx, &repb.GetActionResultRequest{
		InstanceName: s.instanceName,
		ActionDigest: s.indexDigest(),
		InlineStdout: true,
	})
	if err != nil || len(res.StdoutRaw) == 0 {
		return idx
	}
	_ = json.Unmarshal(res.StdoutRaw, &idx)
	if idx.Entries == nil {
		idx.Entries = make(map[string]indexEntry)
	}
	return idx
}

func (s *bazelGRPCStore) updateIndex(ctx context.Context, key string, size int64) error {
	idx := s.loadIndex(ctx)
	idx.Entries[key] = indexEntry{
		Key:       key,
		Size:      size,
		UpdatedAt: time.Now().UTC(),
	}
	raw, err := json.Marshal(idx)
	if err != nil {
		return err
	}
	_, err = s.acClient.UpdateActionResult(ctx, &repb.UpdateActionResultRequest{
		InstanceName: s.instanceName,
		ActionDigest: s.indexDigest(),
		ActionResult: &repb.ActionResult{
			StdoutRaw: raw,
		},
	})
	return err
}

func (s *bazelGRPCStore) ListPrefix(ctx context.Context, prefix string) ([]backend.ObjectInfo, error) {
	ctx = s.withMetadata(ctx)
	idx := s.loadIndex(ctx)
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
