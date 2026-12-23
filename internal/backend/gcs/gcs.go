package gcs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	"cloud.google.com/go/storage"
	"github.com/ludocrata/actions-cache/internal/backend"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Transport controls the GCS wire protocol.
type Transport string

const (
	TransportHTTPS Transport = "https"
	TransportGRPC  Transport = "grpc"
	TransportAuto  Transport = "auto"
)

// Config configures the Google Cloud Storage backend.
type Config struct {
	Bucket          string
	Prefix          string
	Transport       Transport
	Endpoint        string // Optional custom endpoint (e.g., fake-gcs-server or PSC)
	CredentialsJSON string // Optional inline JSON credentials fallback (ambient ADC/WIF used first)
	CredentialsFile string // Optional credentials file path fallback
	InsecureNoAuth  bool   // Disables auth (for local emulators like fake-gcs-server)
	ChunkSize       int    // Upload chunk size in bytes (optional)
	GRPCConnPool    int    // Optional gRPC connection pool size
}

// Store implements backend.Store backed by a Google Cloud Storage bucket folder.
type Store struct {
	client    *storage.Client
	bucket    *storage.BucketHandle
	prefix    string
	transport Transport
	chunkSize int
}

// New creates a GCS Store supporting both HTTPS/HTTP2 and official GA gRPC (with DirectPath).
func New(ctx context.Context, cfg Config) (*Store, error) {
	if strings.TrimSpace(cfg.Bucket) == "" {
		return nil, errors.New("gcs backend requires a non-empty bucket")
	}

	transport := Transport(strings.ToLower(strings.TrimSpace(string(cfg.Transport))))
	if transport == "" {
		transport = TransportAuto
	}

	switch transport {
	case TransportHTTPS, TransportGRPC, TransportAuto:
	default:
		return nil, fmt.Errorf("unsupported gcs transport %q (expected https, grpc, or auto)", cfg.Transport)
	}

	// If an explicit HTTP endpoint is set (e.g., fake-gcs-server), auto selects HTTPS/HTTP.
	effectiveTransport := transport
	if transport == TransportAuto && strings.HasPrefix(strings.ToLower(cfg.Endpoint), "http://") {
		effectiveTransport = TransportHTTPS
	}

	var client *storage.Client
	var err error

	switch effectiveTransport {
	case TransportGRPC:
		opts, optErr := buildClientOptions(cfg, true)
		if optErr != nil {
			return nil, optErr
		}
		client, err = storage.NewGRPCClient(ctx, opts...)
		if err != nil {
			return nil, fmt.Errorf("create GCS gRPC client: %w", err)
		}
	case TransportAuto:
		grpcOpts, optErr := buildClientOptions(cfg, true)
		if optErr != nil {
			return nil, optErr
		}
		client, err = storage.NewGRPCClient(ctx, grpcOpts...)
		if err == nil {
			effectiveTransport = TransportGRPC
		} else {
			httpsOpts, hErr := buildClientOptions(cfg, false)
			if hErr != nil {
				return nil, hErr
			}
			client, err = storage.NewClient(ctx, httpsOpts...)
			if err != nil {
				return nil, fmt.Errorf("create GCS client (auto fallback to HTTPS): %w", err)
			}
			effectiveTransport = TransportHTTPS
		}
	case TransportHTTPS:
		opts, optErr := buildClientOptions(cfg, false)
		if optErr != nil {
			return nil, optErr
		}
		client, err = storage.NewClient(ctx, opts...)
		if err != nil {
			return nil, fmt.Errorf("create GCS HTTPS client: %w", err)
		}
	}

	return &Store{
		client:    client,
		bucket:    client.Bucket(strings.TrimSpace(cfg.Bucket)),
		prefix:    backend.CleanPrefix(cfg.Prefix),
		transport: effectiveTransport,
		chunkSize: cfg.ChunkSize,
	}, nil
}

func buildClientOptions(cfg Config, isGRPC bool) ([]option.ClientOption, error) {
	var opts []option.ClientOption

	if cfg.Endpoint != "" {
		opts = append(opts, option.WithEndpoint(cfg.Endpoint))
	}

	if cfg.InsecureNoAuth {
		opts = append(opts, option.WithoutAuthentication())
		if isGRPC {
			opts = append(opts, option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())))
		}
	} else if strings.TrimSpace(cfg.CredentialsJSON) != "" {
		credType, err := detectCredentialsType([]byte(cfg.CredentialsJSON))
		if err != nil {
			return nil, fmt.Errorf("parse gcs credentials json: %w", err)
		}
		opts = append(opts, option.WithAuthCredentialsJSON(credType, []byte(cfg.CredentialsJSON)))
	} else if strings.TrimSpace(cfg.CredentialsFile) != "" {
		raw, err := os.ReadFile(cfg.CredentialsFile)
		if err != nil {
			return nil, fmt.Errorf("read gcs credentials file: %w", err)
		}
		credType, err := detectCredentialsType(raw)
		if err != nil {
			return nil, fmt.Errorf("parse gcs credentials file: %w", err)
		}
		opts = append(opts, option.WithAuthCredentialsJSON(credType, raw))
	}

	if isGRPC {
		poolSize := cfg.GRPCConnPool
		if poolSize <= 0 {
			poolSize = 4
		}
		opts = append(opts, option.WithGRPCConnectionPool(poolSize))
	} else if cfg.Endpoint != "" {
		// Use JSON API for reads against custom endpoints (such as fake-gcs-server)
		// so object reads resolve under /storage/v1/b/<bucket>/o/<object>?alt=media.
		opts = append(opts, storage.WithJSONReads())
		if cfg.InsecureNoAuth {
			tr := http.DefaultTransport.(*http.Transport).Clone()
			tr.ForceAttemptHTTP2 = true
			tr.MaxIdleConns = 64
			tr.MaxIdleConnsPerHost = 16
			opts = append(opts, option.WithHTTPClient(&http.Client{Transport: tr}))
		}
	}

	return opts, nil
}

func detectCredentialsType(raw []byte) (option.CredentialsType, error) {
	var meta struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(raw, &meta); err != nil {
		return "", err
	}
	switch meta.Type {
	case "service_account":
		return option.ServiceAccount, nil
	case "authorized_user":
		return option.AuthorizedUser, nil
	case "external_account":
		return option.ExternalAccount, nil
	case "impersonated_service_account":
		return option.ImpersonatedServiceAccount, nil
	default:
		return "", fmt.Errorf("unsupported GCP credential type %q", meta.Type)
	}
}

func (s *Store) Name() string { return "gcs:" + string(s.transport) }

// Transport returns the active wire transport (https or grpc).
func (s *Store) Transport() Transport { return s.transport }

func (s *Store) Close() error {
	return s.client.Close()
}

func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	objName := backend.ObjectName(s.prefix, key)
	_, err := s.bucket.Object(objName).Attrs(ctx)
	if err != nil {
		if errors.Is(err, storage.ErrObjectNotExist) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (s *Store) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	objName := backend.ObjectName(s.prefix, key)
	rc, err := s.bucket.Object(objName).NewReader(ctx)
	if err != nil {
		if errors.Is(err, storage.ErrObjectNotExist) {
			return nil, backend.ErrNotFound
		}
		return nil, err
	}
	return rc, nil
}

func (s *Store) Put(ctx context.Context, key string, r io.Reader, _ int64) error {
	objName := backend.ObjectName(s.prefix, key)
	w := s.bucket.Object(objName).NewWriter(ctx)
	w.ContentType = "application/octet-stream"
	if s.chunkSize > 0 {
		w.ChunkSize = s.chunkSize
	}

	if _, err := io.Copy(w, r); err != nil {
		_ = w.Close()
		return fmt.Errorf("stream upload to gs://%s: %w", objName, err)
	}
	if err := w.Close(); err != nil {
		return fmt.Errorf("finalize upload to gs://%s: %w", objName, err)
	}
	return nil
}

func (s *Store) ListPrefix(ctx context.Context, prefix string) ([]backend.ObjectInfo, error) {
	encodedPrefix := backend.EncodeKey(prefix)
	queryPrefix := encodedPrefix
	if s.prefix != "" {
		queryPrefix = s.prefix + "/" + encodedPrefix
	}

	it := s.bucket.Objects(ctx, &storage.Query{Prefix: queryPrefix})
	var results []backend.ObjectInfo
	for {
		attrs, err := it.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return nil, err
		}
		key, ok := backend.KeyFromObjectName(s.prefix, attrs.Name)
		if !ok || !strings.HasPrefix(key, prefix) {
			continue
		}
		results = append(results, backend.ObjectInfo{
			Key:       key,
			Size:      attrs.Size,
			UpdatedAt: attrs.Updated,
		})
	}
	return results, nil
}
