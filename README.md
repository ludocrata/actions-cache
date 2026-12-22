# `ludocrata/actions-cache`

Pluggable GitHub Actions cache replacement built for **ephemeral runners** (self-hosted ARC/GCE/EC2/Kubernetes runners and GitHub-hosted runners), supporting multiple storage backends with single-step restore + conditional post-job save as well as split `restore` and `save` sub-actions.

## Architecture & Language Rationale

This repository uses a **hybrid architecture**:

1. **Thin TypeScript (`node24`) Action Layer (`src/` -> `dist/`)**
   - Handles native GitHub Actions `main:` + `post:` lifecycle hooks (single-step restore at step time and conditional save at job end — something `composite` actions cannot do).
   - Validates backend-specific inputs, passes secrets via environment variables (never CLI flags), and resolves the Go engine binary with SHA-256 verification and runner tool-cache reuse (falling back to local `go build` on dev/PR branches).
2. **Go Cache Engine (`cmd/actions-cache`, `internal/`)**
   - Uses **official, GA, pure-Go SDKs** across all storage protocols — critically, Google's official Go SDK (`cloud.google.com/go/storage`) provides **GA GCS gRPC + DirectPath** (`storage.NewGRPCClient`) alongside HTTPS/HTTP2, whereas the official Node.js `@google-cloud/storage` SDK does not support native GCS gRPC.
   - Official AWS SDK for Go v2 (`aws-sdk-go-v2` + `transfermanager`) with HTTP/2 and S3-compatible endpoint support.
   - Official Bazel Remote Execution API v2 (`github.com/bazelbuild/remote-apis` + `google.golang.org/grpc`) for `bazel-grpc`, plus `bazel-http`, `webdav`, and `http` (HTTP/2).
   - High-throughput streaming tar + `zstd` (default), `gzip`, or raw `none` archives with automatic compression detection on restore and path-traversal protection.
   - Also usable as a standalone CLI (`actions-cache restore` / `actions-cache save`).

## Available Sub-Actions

| Backend | Single-Step (Restore + Post-Save) | Restore Only | Save Only |
|---|---|---|---|
| **Google Cloud Storage** (`https`, `grpc`, `auto`) | `ludocrata/actions-cache/gcs@v0` | `ludocrata/actions-cache/gcs/restore@v0` | `ludocrata/actions-cache/gcs/save@v0` |
| **AWS S3 / S3-Compatible** (MinIO, R2, LocalStack) | `ludocrata/actions-cache/s3@v0` | `ludocrata/actions-cache/s3/restore@v0` | `ludocrata/actions-cache/s3/save@v0` |
| **Remote Cache** (`http`, `webdav`, `bazel-http`, `bazel-grpc`) | `ludocrata/actions-cache/remote@v0` | `ludocrata/actions-cache/remote/restore@v0` | `ludocrata/actions-cache/remote/save@v0` |
| **Local / Mounted FS** (NFS, PVC, host volume) | `ludocrata/actions-cache/local@v0` | `ludocrata/actions-cache/local/restore@v0` | `ludocrata/actions-cache/local/save@v0` |

## Usage Examples

### 1. Google Cloud Storage (gRPC / DirectPath or HTTPS/HTTP2)

Prefers ambient ADC / Workload Identity Federation (`google-github-actions/auth` or GCE/GKE metadata), with optional `credentials-json` / `credentials-file` fallback.

```yaml
- name: Cache Go build and modules in GCS (gRPC)
  uses: ludocrata/actions-cache/gcs@v0
  with:
    bucket: my-ci-cache-bucket
    prefix: repos/${{ github.repository }}/go
    transport: grpc # auto | grpc | https
    path: |
      ~/go/pkg/mod
      ~/.cache/go-build
    key: ${{ runner.os }}-go-${{ hashFiles('**/go.sum') }}
    restore-keys: |
      ${{ runner.os }}-go-
    # Skip uploading cache on PRs (restore-only on PRs, read-write on main)
    save: ${{ github.event_name != 'pull_request' }}
    github-token: ${{ secrets.ACTIONS_CACHE_TOKEN }} # needed only while repo is private
```

### 2. AWS S3 (or MinIO / Cloudflare R2)

Prefers ambient OIDC / IAM roles (`aws-actions/configure-aws-credentials` or EC2/EKS IRSA), with optional `access-key-id` / `secret-access-key` fallback.

```yaml
- name: Cache pnpm store in S3
  uses: ludocrata/actions-cache/s3@v0
  with:
    bucket: my-ci-cache-s3
    prefix: repos/${{ github.repository }}/pnpm
    region: us-east-1
    path: ~/.local/share/pnpm/store
    key: ${{ runner.os }}-pnpm-${{ hashFiles('**/pnpm-lock.yaml') }}
    restore-keys: |
      ${{ runner.os }}-pnpm-
    save: ${{ github.ref == 'refs/heads/main' }}
```

### 3. Remote Cache (HTTP, WebDAV, Bazel HTTP, Bazel gRPC)

```yaml
- name: Cache build artifacts in Bazel Remote Cache (gRPC)
  uses: ludocrata/actions-cache/remote@v0
  with:
    protocol: bazel-grpc # http | webdav | bazel-http | bazel-grpc
    endpoint: grpcs://remote-cache.example.com:443
    instance-name: ci
    bearer-token: ${{ secrets.REMOTE_CACHE_TOKEN }}
    prefix: ${{ github.repository }}
    path: target/release/deps
    key: ${{ runner.os }}-cargo-${{ hashFiles('**/Cargo.lock') }}
    restore-keys: |
      ${{ runner.os }}-cargo-
    save: ${{ github.event_name != 'pull_request' }}
```

### 4. Local / Mounted Filesystem (NFS / Kubernetes PVC)

```yaml
- name: Cache on mounted PVC
  uses: ludocrata/actions-cache/local@v0
  with:
    directory: /mnt/runner-cache
    prefix: ${{ github.repository }}
    max-age: 168h
    path: node_modules
    key: ${{ runner.os }}-node-${{ hashFiles('**/package-lock.json') }}
    restore-keys: |
      ${{ runner.os }}-node-
```

### 5. Split Restore & Save (Save Even When Tests Fail)

Because GitHub Actions runs single-step `post` hooks only on job success (`post-if: success()`), use the split sub-actions with `if: always()` when you want to persist build caches even after a failing test step:

```yaml
- name: Restore cache
  id: cache
  uses: ludocrata/actions-cache/gcs/restore@v0
  with:
    bucket: my-ci-cache-bucket
    key: ${{ runner.os }}-build-${{ hashFiles('go.sum') }}
    restore-keys: |
      ${{ runner.os }}-build-

- name: Build & test
  run: go test ./...

- name: Save cache even on failure (main branch only)
  if: always() && steps.cache.outputs.cache-hit != 'true'
  uses: ludocrata/actions-cache/gcs/save@v0
  with:
    bucket: my-ci-cache-bucket
    key: ${{ steps.cache.outputs.cache-primary-key }}
    path: ~/.cache/go-build
    save: ${{ github.ref == 'refs/heads/main' }}
```

## Outputs

### Single-step & `/restore` sub-actions
- `cache-hit`: `'true'` if the exact primary `key` matched, otherwise `'false'`.
- `cache-matched-key`: The matched key (exact or first matching `restore-keys` entry), or `''` on miss.
- `cache-primary-key`: The primary `key` passed to the action.
- `cache-restored`: `'true'` if any cache entry (exact or fallback) was restored.

### `/save` sub-actions
- `cache-saved`: `'true'` if a new archive was uploaded, `'false'` if skipped (`save: false` or already exists without `force-save: true`).

## Extending with New Backends

Implement `backend.Store` in `internal/backend/<name>`:

```go
type Store interface {
    Name() string
    Get(ctx context.Context, key string) (io.ReadCloser, error)
    Put(ctx context.Context, key string, r io.Reader, size int64) error
    Exists(ctx context.Context, key string) (bool, error)
    ListPrefix(ctx context.Context, prefix string) ([]ObjectInfo, error)
    Close() error
}
```

Then wire flags in `cmd/actions-cache/main.go`, input mapping in `src/inputs.ts`, and add `<name>/action.yml` (+ `/restore`, `/save`). Future candidates (e.g., SFTP, Memcached/Redis, OCI Registry) plug directly into this interface.

## Development & Verification

```bash
pnpm install
pnpm run check          # typecheck + biome lint + esbuild bundle + TS coverage + go vet + go test -race
pnpm run go:build       # builds bin/actions-cache standalone CLI
```
