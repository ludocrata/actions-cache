package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/ludocrata/actions-cache/internal/archive"
	"github.com/ludocrata/actions-cache/internal/backend"
	"github.com/ludocrata/actions-cache/internal/backend/gcs"
	"github.com/ludocrata/actions-cache/internal/backend/local"
	"github.com/ludocrata/actions-cache/internal/backend/remote"
	"github.com/ludocrata/actions-cache/internal/backend/s3"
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

type restoreOutput struct {
	Backend        string `json:"backend"`
	CacheHit       bool   `json:"cacheHit"`
	MatchedKey     string `json:"matchedKey"`
	PrimaryKey     string `json:"primaryKey"`
	LookupOnly     bool   `json:"lookupOnly"`
	FilesExtracted int    `json:"filesExtracted"`
	BytesExtracted int64  `json:"bytesExtracted"`
	DurationMs     int64  `json:"durationMs"`
}

type saveOutput struct {
	Backend       string `json:"backend"`
	Saved         bool   `json:"saved"`
	SkippedReason string `json:"skippedReason,omitempty"`
	Key           string `json:"key"`
	FilesArchived int    `json:"filesArchived"`
	BytesWritten  int64  `json:"bytesWritten"`
	DurationMs    int64  `json:"durationMs"`
}

type commonFlags struct {
	backendType string
	prefix      string
	workingDir  string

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
	remotePassword     string
	remoteHeadersJSON  string
	remoteTLS          string // "auto", "true", "false"

	// Local
	localDir    string
	localMaxAge string
}

func registerCommonFlags(fs *flag.FlagSet, c *commonFlags) {
	fs.StringVar(&c.backendType, "backend", "", "Storage backend: gcs, s3, remote, local")
	fs.StringVar(&c.prefix, "prefix", "", "Optional folder/key prefix inside the storage backend")
	fs.StringVar(&c.workingDir, "working-dir", "", "Base working directory for resolving relative paths")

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
			Protocol:     remote.Protocol(c.remoteProtocol),
			Endpoint:     c.remoteEndpoint,
			Prefix:       c.prefix,
			InstanceName: c.remoteInstanceName,
			BearerToken:  token,
			Username:     c.remoteUsername,
			Password:     password,
			Headers:      headers,
			TLS:          tlsOpt,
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

	start := time.Now()
	store, err := openStore(ctx, common)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	res, err := backend.Resolve(ctx, store, primaryKey, restoreKeys)
	if errors.Is(err, backend.ErrNotFound) {
		out := restoreOutput{
			Backend:    store.Name(),
			CacheHit:   false,
			PrimaryKey: primaryKey,
			LookupOnly: lookupOnly,
			DurationMs: time.Since(start).Milliseconds(),
		}
		if err := emitJSON(out); err != nil {
			return err
		}
		if failOnMiss {
			return fmt.Errorf("cache miss for key %q", primaryKey)
		}
		return nil
	}
	if err != nil {
		return err
	}

	out := restoreOutput{
		Backend:    store.Name(),
		CacheHit:   res.ExactMatch,
		MatchedKey: res.MatchedKey,
		PrimaryKey: primaryKey,
		LookupOnly: lookupOnly,
	}

	if !lookupOnly {
		rc, err := store.Get(ctx, res.MatchedKey)
		if err != nil {
			return fmt.Errorf("download cache key %q: %w", res.MatchedKey, err)
		}
		stats, unpackErr := archive.Unpack(rc, archive.UnpackOptions{BaseDir: common.workingDir})
		closeErr := rc.Close()
		if unpackErr != nil {
			return fmt.Errorf("extract cache key %q: %w", res.MatchedKey, unpackErr)
		}
		if closeErr != nil {
			return fmt.Errorf("close cache stream %q: %w", res.MatchedKey, closeErr)
		}
		out.FilesExtracted = stats.FilesExtracted
		out.BytesExtracted = stats.BytesExtracted
	}

	out.DurationMs = time.Since(start).Milliseconds()
	return emitJSON(out)
}

func runSave(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("save", flag.ContinueOnError)
	var common commonFlags
	registerCommonFlags(fs, &common)

	var key string
	var paths stringSliceFlag
	var compressionStr string
	var forceSave bool

	fs.StringVar(&key, "key", "", "Cache key to save")
	fs.Var(&paths, "path", "File, directory, or glob pattern to cache (repeatable or newline-separated)")
	fs.StringVar(&compressionStr, "compression", "zstd", "Archive compression: zstd, gzip, none")
	fs.BoolVar(&forceSave, "force", false, "Overwrite cache entry even if primary key already exists")

	if err := fs.Parse(args); err != nil {
		return err
	}

	if strings.TrimSpace(key) == "" {
		return errors.New("save requires --key")
	}
	if len(paths) == 0 {
		return errors.New("save requires at least one --path")
	}

	comp, err := archive.ParseCompression(compressionStr)
	if err != nil {
		return err
	}

	start := time.Now()
	store, err := openStore(ctx, common)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	if !forceSave {
		exists, err := store.Exists(ctx, key)
		if err != nil {
			return fmt.Errorf("check existing key %q: %w", key, err)
		}
		if exists {
			return emitJSON(saveOutput{
				Backend:       store.Name(),
				Saved:         false,
				SkippedReason: "cache entry already exists",
				Key:           key,
				DurationMs:    time.Since(start).Milliseconds(),
			})
		}
	}

	// Stream archive to a temporary file first so backends requiring Content-Length or
	// SHA-256 pre-computation (HTTP, Bazel CAS, S3/GCS retries) can upload reliably
	// without holding multi-GB archives in RAM.
	tmp, err := os.CreateTemp("", "actions-cache-pack-*.tar")
	if err != nil {
		return fmt.Errorf("create temp archive: %w", err)
	}
	tmpPath := tmp.Name()
	defer func() { _ = os.Remove(tmpPath) }()

	stats, err := archive.Pack(tmp, archive.PackOptions{
		BaseDir:     common.workingDir,
		Patterns:    paths,
		Compression: comp,
	})
	if err != nil {
		_ = tmp.Close()
		return fmt.Errorf("pack cache paths: %w", err)
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("rewind temp archive: %w", err)
	}

	err = store.Put(ctx, key, tmp, stats.BytesWritten)
	closeErr := tmp.Close()
	if err != nil {
		return fmt.Errorf("upload cache key %q: %w", key, err)
	}
	if closeErr != nil {
		return fmt.Errorf("close temp archive: %w", closeErr)
	}

	return emitJSON(saveOutput{
		Backend:       store.Name(),
		Saved:         true,
		Key:           key,
		FilesArchived: stats.FilesArchived,
		BytesWritten:  stats.BytesWritten,
		DurationMs:    time.Since(start).Milliseconds(),
	})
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
