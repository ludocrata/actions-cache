package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/ludocrata/actions-cache/internal/archive"
	"github.com/ludocrata/actions-cache/internal/backend"
	"github.com/ludocrata/actions-cache/internal/backend/gcs"
	"github.com/ludocrata/actions-cache/internal/backend/local"
	"github.com/ludocrata/actions-cache/internal/backend/remote"
	"github.com/ludocrata/actions-cache/internal/backend/s3"
	"github.com/ludocrata/actions-cache/internal/cache"
)

// Version is set at build time via -ldflags "-X main.Version=...".
var Version = "dev"

type stringSliceFlag []string

func (s *stringSliceFlag) String() string { return strings.Join(*s, ",") }
func (s *stringSliceFlag) Set(val string) error {
	for _, line := range strings.Split(val, "\n") {
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			*s = append(*s, trimmed)
		}
	}
	return nil
}

type commonFlags struct {
	backendType string
	prefix      string
	workingDir  string
	concurrency int

	// GCS
	gcsBucket          string
	gcsTransport       string
	gcsEndpoint        string
	gcsCredentialsJSON string
	gcsCredentialsFile string
	gcsInsecureNoAuth  bool
	gcsChunkSize       int

	// S3
	s3Bucket          string
	s3Region          string
	s3Endpoint        string
	s3ForcePathStyle  bool
	s3AccessKeyID     string
	s3SecretAccessKey string
	s3SessionToken    string

	// Remote
	remoteProtocol     string
	remoteEndpoint     string
	remoteInstanceName string
	remoteBearerToken  string
	remoteUsername     string
	remotePassword             string
	remoteHeadersJSON          string
	remoteAllowUnauthenticated bool
	remoteTLS                  string // "auto", "true", "false"

	// Local
	localDir    string
	localMaxAge string
}

func registerCommonFlags(fs *flag.FlagSet, c *commonFlags) {
	fs.StringVar(&c.backendType, "backend", "", "Storage backend: gcs, s3, remote, local")
	fs.StringVar(&c.prefix, "prefix", "", "Optional folder/key prefix inside the storage backend")
	fs.StringVar(&c.workingDir, "working-dir", "", "Base working directory for resolving relative paths")
	fs.IntVar(&c.concurrency, "concurrency", cache.DefaultConcurrency, "Max concurrent shard uploads/downloads and decompressions")

	// GCS flags
	fs.StringVar(&c.gcsBucket, "gcs-bucket", "", "GCS bucket name")
	fs.StringVar(&c.gcsTransport, "gcs-transport", "auto", "GCS transport: https, grpc, auto")
	fs.StringVar(&c.gcsEndpoint, "gcs-endpoint", "", "Custom GCS endpoint URL (e.g. emulator)")
	fs.StringVar(&c.gcsCredentialsJSON, "gcs-credentials-json", "", "Inline GCP credentials JSON (or set ACTIONS_CACHE_GCS_CREDENTIALS_JSON)")
	fs.StringVar(&c.gcsCredentialsFile, "gcs-credentials-file", "", "Path to GCP credentials JSON file")
	fs.BoolVar(&c.gcsInsecureNoAuth, "gcs-insecure-no-auth", false, "Disable GCS authentication (for local emulators)")
	fs.IntVar(&c.gcsChunkSize, "gcs-chunk-size", 0, "Optional GCS upload chunk size in bytes")

	// S3 flags
	fs.StringVar(&c.s3Bucket, "s3-bucket", "", "S3 bucket name")
	fs.StringVar(&c.s3Region, "s3-region", "", "AWS region")
	fs.StringVar(&c.s3Endpoint, "s3-endpoint", "", "Custom S3-compatible endpoint URL")
	fs.BoolVar(&c.s3ForcePathStyle, "s3-force-path-style", false, "Use S3 path-style addressing (MinIO/LocalStack)")
	fs.StringVar(&c.s3AccessKeyID, "s3-access-key-id", "", "Optional static AWS access key ID")
	fs.StringVar(&c.s3SecretAccessKey, "s3-secret-access-key", "", "Optional static AWS secret access key")
	fs.StringVar(&c.s3SessionToken, "s3-session-token", "", "Optional static AWS session token")

	// Remote flags
	fs.StringVar(&c.remoteProtocol, "remote-protocol", "http", "Remote protocol: http, webdav, bazel-http, bazel-grpc")
	fs.StringVar(&c.remoteEndpoint, "remote-endpoint", "", "Remote cache endpoint URL or host:port")
	fs.StringVar(&c.remoteInstanceName, "remote-instance-name", "", "Bazel remote instance name")
	fs.StringVar(&c.remoteBearerToken, "remote-bearer-token", "", "Optional Bearer token (or set ACTIONS_CACHE_REMOTE_BEARER_TOKEN)")
	fs.StringVar(&c.remoteUsername, "remote-username", "", "Optional HTTP Basic username")
	fs.StringVar(&c.remotePassword, "remote-password", "", "Optional HTTP Basic password")
	fs.StringVar(&c.remoteHeadersJSON, "remote-headers-json", "", "Optional JSON object of extra HTTP/gRPC headers")
	fs.BoolVar(&c.remoteAllowUnauthenticated, "remote-allow-unauthenticated", false, "Explicitly allow unauthenticated requests to remote cache (disabled by default)")
	fs.StringVar(&c.remoteTLS, "remote-tls", "auto", "Enable TLS for bazel-grpc: auto, true, false")

	// Local flags
	fs.StringVar(&c.localDir, "local-dir", "", "Local/mounted directory for local backend")
	fs.StringVar(&c.localMaxAge, "local-max-age", "", "Optional max entry age for local backend (e.g. 168h)")
}

func openStore(ctx context.Context, c commonFlags) (backend.Store, error) {
	switch strings.ToLower(strings.TrimSpace(c.backendType)) {
	case "gcs":
		credsJSON := c.gcsCredentialsJSON
		if credsJSON == "" {
			credsJSON = os.Getenv("ACTIONS_CACHE_GCS_CREDENTIALS_JSON")
		}
		return gcs.New(ctx, gcs.Config{
			Bucket:          c.gcsBucket,
			Prefix:          c.prefix,
			Transport:       gcs.Transport(c.gcsTransport),
			Endpoint:        c.gcsEndpoint,
			CredentialsJSON: credsJSON,
			CredentialsFile: c.gcsCredentialsFile,
			InsecureNoAuth:  c.gcsInsecureNoAuth,
			ChunkSize:       c.gcsChunkSize,
		})
	case "s3":
		accessKey := c.s3AccessKeyID
		if accessKey == "" {
			accessKey = os.Getenv("ACTIONS_CACHE_S3_ACCESS_KEY_ID")
		}
		secretKey := c.s3SecretAccessKey
		if secretKey == "" {
			secretKey = os.Getenv("ACTIONS_CACHE_S3_SECRET_ACCESS_KEY")
		}
		sessionToken := c.s3SessionToken
		if sessionToken == "" {
			sessionToken = os.Getenv("ACTIONS_CACHE_S3_SESSION_TOKEN")
		}
		return s3.New(ctx, s3.Config{
			Bucket:          c.s3Bucket,
			Prefix:          c.prefix,
			Region:          c.s3Region,
			Endpoint:        c.s3Endpoint,
			ForcePathStyle:  c.s3ForcePathStyle,
			AccessKeyID:     accessKey,
			SecretAccessKey: secretKey,
			SessionToken:    sessionToken,
		})
	case "remote":
		token := c.remoteBearerToken
		if token == "" {
			token = os.Getenv("ACTIONS_CACHE_REMOTE_BEARER_TOKEN")
		}
		password := c.remotePassword
		if password == "" {
			password = os.Getenv("ACTIONS_CACHE_REMOTE_PASSWORD")
		}
		var headers map[string]string
		headersRaw := c.remoteHeadersJSON
		if headersRaw == "" {
			headersRaw = os.Getenv("ACTIONS_CACHE_REMOTE_HEADERS_JSON")
		}
		if strings.TrimSpace(headersRaw) != "" {
			if err := json.Unmarshal([]byte(headersRaw), &headers); err != nil {
				return nil, fmt.Errorf("parse remote-headers-json: %w", err)
			}
		}
		var tlsOpt *bool
		switch strings.ToLower(strings.TrimSpace(c.remoteTLS)) {
		case "true":
			v := true
			tlsOpt = &v
		case "false":
			v := false
			tlsOpt = &v
		}
		return remote.New(ctx, remote.Config{
			Protocol:             remote.Protocol(c.remoteProtocol),
			Endpoint:             c.remoteEndpoint,
			Prefix:               c.prefix,
			InstanceName:         c.remoteInstanceName,
			BearerToken:          token,
			Username:             c.remoteUsername,
			Password:             password,
			Headers:              headers,
			AllowUnauthenticated: c.remoteAllowUnauthenticated,
			TLS:                  tlsOpt,
		})
	case "local":
		var maxAge time.Duration
		if strings.TrimSpace(c.localMaxAge) != "" {
			var err error
			maxAge, err = time.ParseDuration(c.localMaxAge)
			if err != nil {
				return nil, fmt.Errorf("parse local-max-age %q: %w", c.localMaxAge, err)
			}
		}
		return local.New(local.Config{
			Directory: c.localDir,
			Prefix:    c.prefix,
			MaxAge:    maxAge,
		})
	default:
		return nil, fmt.Errorf("unsupported backend %q (expected gcs, s3, remote, or local)", c.backendType)
	}
}

func runRestore(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("restore", flag.ContinueOnError)
	var common commonFlags
	registerCommonFlags(fs, &common)

	var primaryKey string
	var restoreKeys stringSliceFlag
	var lookupOnly bool
	var failOnMiss bool

	fs.StringVar(&primaryKey, "key", "", "Primary cache key to restore")
	fs.Var(&restoreKeys, "restore-key", "Ordered prefix fallback key (repeatable or newline-separated)")
	fs.BoolVar(&lookupOnly, "lookup-only", false, "Only check if a matching cache entry exists without downloading")
	fs.BoolVar(&failOnMiss, "fail-on-miss", false, "Exit non-zero if no cache entry matches")

	if err := fs.Parse(args); err != nil {
		return err
	}

	store, err := openStore(ctx, common)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	res, err := cache.Restore(ctx, store, cache.RestoreOptions{
		PrimaryKey:  primaryKey,
		RestoreKeys: restoreKeys,
		WorkingDir:  common.workingDir,
		LookupOnly:  lookupOnly,
		Concurrency: common.concurrency,
	})
	if errors.Is(err, backend.ErrNotFound) {
		if emitErr := emitJSON(res); emitErr != nil {
			return emitErr
		}
		if failOnMiss {
			return fmt.Errorf("cache miss for key %q", primaryKey)
		}
		return nil
	}
	if err != nil {
		return err
	}
	return emitJSON(res)
}

func runSave(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("save", flag.ContinueOnError)
	var common commonFlags
	registerCommonFlags(fs, &common)

	var key string
	var paths stringSliceFlag
	var layoutStr string
	var compressionStr string
	var forceSave bool
	var shards int
	var onlyAccessed bool
	var accessedSinceStr string

	fs.StringVar(&key, "key", "", "Cache key to save")
	fs.Var(&paths, "path", "File, directory, or glob pattern to cache (repeatable or newline-separated)")
	fs.StringVar(&layoutStr, "layout", "auto", "Storage layout: auto (backend default), blob, chunked, or files (SHA-256 CAS)")
	fs.StringVar(&compressionStr, "compression", "zstd", "Archive/file compression: zstd, gzip, none")
	fs.BoolVar(&forceSave, "force", false, "Overwrite cache entry even if primary key already exists")
	fs.IntVar(&shards, "shards", cache.DefaultShards, "Number of parallel archive shards for chunked layout (default 8)")
	fs.BoolVar(&onlyAccessed, "only-accessed", false, "Save only files accessed or modified at/after --accessed-since (with automatic noatime fallback)")
	fs.StringVar(&accessedSinceStr, "accessed-since", "", "RFC3339/RFC3339Nano UTC cutoff timestamp for --only-accessed")

	if err := fs.Parse(args); err != nil {
		return err
	}

	layout, err := cache.ParseLayout(layoutStr)
	if err != nil {
		return err
	}
	comp, err := archive.ParseCompression(compressionStr)
	if err != nil {
		return err
	}

	var accessedSince time.Time
	if strings.TrimSpace(accessedSinceStr) != "" {
		accessedSince, err = time.Parse(time.RFC3339Nano, strings.TrimSpace(accessedSinceStr))
		if err != nil {
			return fmt.Errorf("parse --accessed-since %q (expected RFC3339): %w", accessedSinceStr, err)
		}
	}

	store, err := openStore(ctx, common)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	res, err := cache.Save(ctx, store, cache.SaveOptions{
		Key:           key,
		Patterns:      paths,
		WorkingDir:    common.workingDir,
		Layout:        layout,
		Compression:   comp,
		Force:         forceSave,
		Shards:        shards,
		Concurrency:   common.concurrency,
		OnlyAccessed:  onlyAccessed,
		AccessedSince: accessedSince,
	})
	if err != nil {
		return err
	}
	return emitJSON(res)
}

func emitJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	return enc.Encode(v)
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: actions-cache <restore|save|version> [flags]")
		os.Exit(2)
	}

	ctx := context.Background()
	var err error

	switch os.Args[1] {
	case "restore":
		err = runRestore(ctx, os.Args[2:])
	case "save":
		err = runSave(ctx, os.Args[2:])
	case "version":
		fmt.Println(Version)
		return
	default:
		err = fmt.Errorf("unknown subcommand %q (expected restore, save, or version)", os.Args[1])
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}
