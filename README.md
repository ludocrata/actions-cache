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
   - High-throughput **8-way parallel sharded archives** by default (`shards: 8`, `concurrency: 8`): files are size-balanced across 8 independent `tar+zstd` shards (LPT bin-packing), compressed and uploaded simultaneously, and atomically committed via a lightweight JSON manifest at the primary key only after all shards succeed. On restore, all 8 shards download, verify SHA-256, decompress, and extract concurrently directly to disk (with full backward compatibility for single-file archives when `shards: 1` or <=1 file).
   - Also usable as a standalone CLI (`actions-cache restore` / `actions-cache save`).

## Available Sub-Actions & Storage-Tailored Defaults

Each storage variant automatically defaults its `layout` to match that storage engine's strengths, while letting you explicitly override `layout` (`auto` | `blob` | `chunked` | `files`) and `compression` (`zstd` | `gzip` | `none`):

| Backend | Default `layout` | Why | Single-Step | Restore Only | Save Only |
|---|---|---|---|---|---|
| **Google Cloud Storage** (`https`, `grpc`, `auto`) | `chunked` (`shards: 8`, `zstd`) | Parallel big-object throughput with low Class A/B op count | `ludocrata/actions-cache/gcs@v0` | `ludocrata/actions-cache/gcs/restore@v0` | `ludocrata/actions-cache/gcs/save@v0` |
| **AWS S3 / S3-Compatible** (MinIO, R2, LocalStack) | `chunked` (`shards: 8`, `zstd`) | Parallel multipart throughput with low PUT/GET cost | `ludocrata/actions-cache/s3@v0` | `ludocrata/actions-cache/s3/restore@v0` | `ludocrata/actions-cache/s3/save@v0` |
| **Bazel Remote Cache** (`bazel-http`, `bazel-grpc`) | `files` (`zstd`, SHA-256 CAS) | Native CAS + batched `FindMissingBlobs` dedup (0 bytes uploaded for unchanged files) | `ludocrata/actions-cache/remote@v0` | `ludocrata/actions-cache/remote/restore@v0` | `ludocrata/actions-cache/remote/save@v0` |
| **Generic HTTP / WebDAV** (`http`, `webdav`) | `blob` (`zstd`) | Single compressed blob avoids request overhead & WebDAV lock contention | `ludocrata/actions-cache/remote@v0` | `ludocrata/actions-cache/remote/restore@v0` | `ludocrata/actions-cache/remote/save@v0` |
| **Local / Mounted FS** (NFS, PVC, host volume) | `files` (`zstd`, SHA-256 CAS) | Instant `stat` dedup, zero tar repacking of unchanged files | `ludocrata/actions-cache/local@v0` | `ludocrata/actions-cache/local/restore@v0` | `ludocrata/actions-cache/local/save@v0` |

> Restore automatically detects `blob`, `chunked`, and `files` layouts as well as compression (`zstd`, `gzip`, `none`) from the stored payload/manifest.

## Usage Examples

### 1. Google Cloud Storage (gRPC / DirectPath or HTTPS/HTTP2)

Prefers ambient ADC / Workload Identity Federation (`google-github-actions/auth` or GCE/GKE metadata), with optional `credentials-json` / `credentials-file` fallback.

```yaml
- name: Cache Go build and modules in GCS
  uses: ludocrata/actions-cache/gcs@v0
  with:
    bucket: my-ci-cache-bucket
    prefix: repos/${{ github.repository }}/go
    path: |
      ~/go/pkg/mod
      ~/.cache/go-build
    key: ${{ runner.os }}-go-${{ hashFiles('**/go.sum') }}
    restore-keys: |
      ${{ runner.os }}-go-
    only-accessed: 'true'
    # Skip uploading cache on PRs (restore-only on PRs, read-write on main)
    save: ${{ github.event_name != 'pull_request' }}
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

Authentication is **required by default** (`bearer-token`, `username` + `password`, or `headers-json`). For trusted internal/private-network caches without auth, explicitly set `allow-unauthenticated: 'true'`.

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
- `cache-restore-timestamp`: RFC3339Nano UTC timestamp captured immediately after restore completes (pass to `/save` `accessed-since` when using split actions with `only-accessed: true`).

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

## Fork & CI Security Policy

This repository is public and forkable, with two layers of protection against untrusted fork CI execution:
1. **GitHub Fork PR Approval Policy**: Configured to `all_external_contributors` so external fork PRs cannot trigger workflows without explicit maintainer approval.
2. **Workflow Trust Gate**: `ci.yml` and `pre-commit.yml` restrict pull request jobs to repository owners, org members, collaborators/teams with repository access, same-repo branches, or usernames explicitly listed in repository variable `vars.TRUSTED_CI_USERS` (JSON array, e.g. `["trusted-contributor"]`).

## Development & Verification

```bash
pnpm install
pnpm run check          # typecheck + biome lint + esbuild bundle + TS coverage + go vet + go test -race
pnpm run go:build       # builds bin/actions-cache standalone CLI
```
