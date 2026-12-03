<p align="center">
  <img src="./docs/s2-gopher-gemini.png" alt="S2 — Simple Storage" width="100%">
</p>

# S2 — Simple Storage

[![PkgGoDev](https://pkg.go.dev/badge/github.com/mojatter/s2)](https://pkg.go.dev/github.com/mojatter/s2)
[![Go Report Card](https://goreportcard.com/badge/github.com/mojatter/s2)](https://goreportcard.com/report/github.com/mojatter/s2)

S2 is a lightweight object storage library and S3-compatible server written in Go.

## Why S2?

MinIO was the go-to S3-compatible server for local development, but it entered maintenance mode in December 2025 and was archived in February 2026. S2 fills this gap with a different philosophy:

- **Drop-in MinIO replacement** — Same role in `docker-compose` for local development.
- **Unified Storage interface** — Stop reinventing the S3-vs-local-filesystem swap in every project.

## Features

- **S3-Compatible Server** — Enough for local development, with `osfs` and `memfs` out of the box
- **Web Console** — Built-in browser interface for managing buckets and objects
- **Lightweight** — Minimal dependencies, single binary, `go install` ready
- **Unified Storage Interface** — One API for local filesystem, in-memory, AWS S3, Google Cloud Storage, and Azure Blob Storage
- **Pluggable Backends** — Register storage implementations with a blank import

<p align="center">
  <img src="./docs/web-console.png" alt="S2 Web Console" width="720">
</p>

<p align="center">
  <img src="./docs/web-console-gallery.png" alt="S2 Web Console — Gallery View" width="720">
</p>

## Migrating from MinIO

For most local-development use cases, replacing MinIO with S2 is a one-line change in `docker-compose.yml`. S2 serves the S3 API at the root path on `:9000` — the same endpoint layout MinIO uses — so existing S3 clients need no changes; a client that puts the bucket in the host name needs `S2_SERVER_DOMAINS`, as on MinIO it needs `MINIO_DOMAIN` (see [Virtual-hosted-style requests](#virtual-hosted-style-requests)). The Web Console runs on a dedicated port (`:9001` by default) so that the S3 API owns the root path cleanly.

**docker-compose.yml**

```yaml
services:
  s2:
    image: mojatter/s2-server
    ports:
      - "9000:9000" # S3 API
      - "9001:9001" # Web Console
    environment:
      S2_SERVER_USER: myuser
      S2_SERVER_PASSWORD: mypassword
      S2_SERVER_BUCKETS: assets,uploads
    volumes:
      - s2-data:/var/lib/s2

volumes:
  s2-data:
```

**Environment variable mapping**

| MinIO | S2 |
|-------|----|
| `MINIO_ROOT_USER` | `S2_SERVER_USER` |
| `MINIO_ROOT_PASSWORD` | `S2_SERVER_PASSWORD` |
| `MINIO_VOLUMES` | `S2_SERVER_ROOT` (default `/var/lib/s2`) |
| `MINIO_DEFAULT_BUCKETS` | `S2_SERVER_BUCKETS` |
| `MINIO_DOMAIN` | `S2_SERVER_DOMAINS` |
| `MINIO_BROWSER` / `MINIO_CONSOLE_ADDRESS` | `S2_SERVER_CONSOLE_LISTEN` (default `:9001`; empty disables) |

**Migrating existing data** — use any S3 client to copy data from MinIO to S2:

```sh
# Mirror an existing MinIO instance into a fresh S2 instance
aws --endpoint-url http://old-minio:9000 s3 sync s3://my-bucket /tmp/dump
aws --endpoint-url http://localhost:9000 s3 sync /tmp/dump s3://my-bucket
```

Or use `mc mirror` directly between the two endpoints.

## Anatomy

S2 has two parts: **S2 Server**, a standalone S3-compatible daemon, and a Go **library** you import into your code. S2 Server embeds the library, so both share the same pluggable backends.

```
                   ┌───────────────────────────────┐
                   │              S2               │
                   └───────────────────────────────┘
                      │                          │
         ┌────────────┴─────────┐   ┌────────────┴─────────┐
         │      S2 Server       ├──►│      S2 library      │
         │                      │   │                      │
         │  run as S3 endpoint  │   │  import from Go      │
         │  (drop-in for MinIO) │   │  (s2 package)        │
         └──────────────────────┘   └───────┬──────────────┘
                                            │
                                            │ implemented by
                                            ▼
                    ┌──────────────────────────────────────┐
                    │   Backends                           │
                    │   osfs · memfs · s3 · gcs · azblob   │
                    └──────────────────────────────────────┘
```

## S2 Server Storage Layout

The `osfs` backend stores objects as plain files on disk under the configured root directory (default `/var/lib/s2` in Docker, `./data` otherwise). Each bucket is a top-level directory, and object keys map directly to file paths:

```
$S2_SERVER_ROOT/
├── .buckets/               # per-bucket state: creation time, multipart generation (internal, not a bucket)
├── .multipart/             # in-progress multipart uploads (internal, not a bucket)
├── assets/                 # each top-level dir is a bucket
│   ├── .keep               # bucket marker
│   ├── .meta/
│   │   └── logo.png        # JSON metadata file for logo.png (etag, content_type, metadata)
│   ├── logo.png
│   └── css/
│       ├── .meta/
│       │   ├── .meta       # directory marker css/, as the console makes a folder (no body)
│       │   └── style.css   # metadata file for css/style.css, beside it
│       └── style.css
└── uploads/
    ├── .keep
    └── photo.jpg
```

Before v0.18.2 the per-bucket state directory was `.meta/`. A root written by an older s2-server keeps its multipart generations if that directory is renamed to `.buckets/` before the new version starts for the first time. [docs/upgrading.md](docs/upgrading.md) collects the steps an s2-server upgrade needs, version by version, from v0.14.0 on.

You can **seed a bucket by bind-mounting a host directory** — handy for serving git-tracked static assets without uploading them manually.

```yaml
services:
  s2:
    image: mojatter/s2-server
    ports:
      - "9000:9000"
      - "9001:9001"
    environment:
      S2_SERVER_USER: myuser
      S2_SERVER_PASSWORD: mypassword
    volumes:
      - ./public/assets:/var/lib/s2/assets   # host dir → bucket "assets"
      - s2-data:/var/lib/s2

volumes:
  s2-data:
```

The bind-mounted directory is auto-recognized as a bucket — no `S2_SERVER_BUCKETS` entry needed.

> **Note:** s2 records a bucket's creation time under `.buckets/` when it creates the bucket. A bind-mounted directory, or a bucket created by an older s2, uses its `.keep` file's modification time instead, and the current time without one (cosmetic only).

## Install

### Install server

```sh
go install github.com/mojatter/s2/cmd/s2-server@latest
```

### Install library

```sh
go get github.com/mojatter/s2
```

Cloud backends live in separate modules — install only what you need:

```sh
go get github.com/mojatter/s2/s3     # AWS S3
go get github.com/mojatter/s2/gcs    # Google Cloud Storage
go get github.com/mojatter/s2/azblob # Azure Blob Storage
```

> **Note:** If your code already imports a backend package (e.g. `_ "github.com/mojatter/s2/s3"`), `go mod tidy` will add the required module automatically.

## Quick Start

### As a local S3 server

Start the server:

```sh
# via go install
s2-server

# via Docker
docker run --rm -p 9000:9000 -p 9001:9001 -v $(pwd)/data:/var/lib/s2 mojatter/s2-server
```

Then access it with any S3 client:

```go
package main

import (
	"context"
	"fmt"

	"github.com/mojatter/s2"
	_ "github.com/mojatter/s2/s3" // registers s3 backend
)

func main() {
	ctx := context.Background()
	strg, err := s2.NewStorage(ctx, s2.Config{
		Type: s2.TypeS3,
		Root: "my-bucket",
		S3: &s2.S3Config{
			EndpointURL: "http://localhost:9000",
		},
	})
	if err != nil {
		panic(err)
	}
	res, err := strg.List(ctx, s2.ListOptions{Limit: 1000})
	if err != nil {
		panic(err)
	}
	fmt.Printf("%v\n", res.Objects)
}
```

Or use the AWS CLI:

```sh
aws --endpoint-url http://localhost:9000 s3 ls
aws --endpoint-url http://localhost:9000 s3 cp ./file.txt s3://my-bucket/file.txt
```

### As a library

Define your storages in a JSON file (`s2.json`):

```json
{
  "assets": { "type": "osfs", "root": "/var/data/assets" },
  "backups": { "type": "s3", "root": "my-backup-bucket" }
}
```

Then load and use them with `s2env` (`go get github.com/mojatter/s2/s2env`):

```go
package main

import (
	"context"

	"github.com/mojatter/s2"
	"github.com/mojatter/s2/s2env"
)

func main() {
	ctx := context.Background()
	storages, err := s2env.Load(ctx, "s2.json")
	if err != nil {
		panic(err)
	}
	assets := storages["assets"]

	obj := s2.NewObjectBytes("hello.txt", []byte("Hello, S2!"))
	if err := assets.Put(ctx, obj); err != nil {
		panic(err)
	}
}
```

For per-backend configuration fields, multi-backend examples, and an explicit-import alternative (`s2.LoadConfigsFile`), see [docs/backends.md](docs/backends.md).

### In tests

For tests, swap any backend for `memfs` to get an isolated, in-process storage with no Docker, no temp directories, and no cleanup. The same `s2.Storage` interface is used in production and tests.

```go
package mypkg_test

import (
	"context"
	"testing"

	"github.com/mojatter/s2"
	_ "github.com/mojatter/s2/fs" // registers osfs + memfs
)

func TestUploadAvatar(t *testing.T) {
	ctx := context.Background()
	strg, err := s2.NewStorage(ctx, s2.Config{Type: s2.TypeMemFS})
	if err != nil {
		t.Fatal(err)
	}

	if err := UploadAvatar(ctx, strg, "user-1", []byte("...")); err != nil {
		t.Fatal(err)
	}
	// assert via strg.Get / strg.List ...
}
```

[`s2test.StorageDelegator`](https://pkg.go.dev/github.com/mojatter/s2/s2test#StorageDelegator) is a test double for `s2.Storage` where each method delegates to a `*Func` field — useful for injecting errors or capturing calls without writing a full mock.

## Storage Backends

Each cloud backend is a separate Go module with its own dependencies, so `go get github.com/mojatter/s2` alone does not pull in any cloud SDK.

| Type | Import | Description |
|------|--------|-------------|
| `osfs` | `github.com/mojatter/s2/fs` | Local filesystem storage |
| `memfs` | `github.com/mojatter/s2/fs` | In-memory filesystem (great for testing) |
| `s3` | `github.com/mojatter/s2/s3` | AWS S3 (and any S3-compatible service) |
| `gcs` | `github.com/mojatter/s2/gcs` | Google Cloud Storage |
| `azblob` | `github.com/mojatter/s2/azblob` | Azure Blob Storage |

Backends outside this repository: [s2-gdrive](https://github.com/mojatter/s2-gdrive) (Google Drive) and [s2-sql](https://github.com/mojatter/s2-sql) (SQLite, PostgreSQL).

Backends are registered via blank imports. Import only what you need:

```go
import (
	_ "github.com/mojatter/s2/fs"     // osfs + memfs
	_ "github.com/mojatter/s2/s3"     // AWS S3
	_ "github.com/mojatter/s2/gcs"    // Google Cloud Storage
	_ "github.com/mojatter/s2/azblob" // Azure Blob Storage
)
```

## Backend Configuration

Each backend has its own configuration and authentication options. See [docs/backends.md](docs/backends.md) for details:

- [osfs](docs/backends.md#osfs) — Local filesystem
- [memfs](docs/backends.md#memfs) — In-memory (for tests)
- [S3](docs/backends.md#s3) — AWS S3 and any S3-compatible endpoint
- [GCS](docs/backends.md#gcs) — Google Cloud Storage
- [Azure Blob Storage](docs/backends.md#azure-blob-storage)

## Storage Interface

```go
type Storage interface {
	Type() Type
	URI() string
	Sub(ctx context.Context, prefix string) (Storage, error)
	List(ctx context.Context, opts ListOptions) (ListResult, error)
	Get(ctx context.Context, name string) (Object, error)
	Exists(ctx context.Context, name string) (bool, error)
	Put(ctx context.Context, obj Object) error
	PutMetadata(ctx context.Context, name string, metadata Metadata) error
	Copy(ctx context.Context, src, dst string) error
	Delete(ctx context.Context, name string) error
	DeleteRecursive(ctx context.Context, prefix string) error
	SignedURL(ctx context.Context, opts SignedURLOptions) (string, error)
}

// One List method covers flat and recursive listings, with explicit
// pagination via continuation token.
type ListOptions struct {
	Prefix     string
	After      string // opaque continuation token; empty = first page
	StartAfter string // caller-chosen key to resume after; ignored when After is set
	Limit      int    // 0 = backend default
	Recursive  bool
}

type ListResult struct {
	Objects        []Object
	CommonPrefixes []string // each ends in "/"; empty when Recursive == true
	NextAfter      string   // empty when exhausted
}

// SignedURL is method-aware so backends can issue both download and upload URLs.
type SignedURLOptions struct {
	Name   string
	Method SignedURLMethod // SignedURLGet (default) or SignedURLPut
	TTL    time.Duration
}
```

An object carries its content type and entity tag as attributes rather than as metadata keys, so a backend can answer them from whatever it stores natively:

```go
type Object interface {
	Name() string
	Open() (io.ReadCloser, error)
	OpenRange(offset, length uint64) (io.ReadCloser, error)
	Length() uint64
	LastModified() time.Time
	Metadata() Metadata     // user metadata only
	ContentType() string    // "" when unknown
	ETag() string           // quoted, "" when unknown
}
```

`Metadata` holds only what the caller put there. What each backend stores and reports — including the one name s2-server still reserves on `s3` and `gcs` roots until v1.0.0 — is in [docs/backends.md](docs/backends.md#content-type-and-etag).

Move is a free function rather than a method so backends do not have to implement two near-identical operations. Backends that can do better than `Copy + Delete` (e.g. `osfs` via filesystem rename) satisfy the optional `s2.Mover` interface, which `s2.Move` discovers via type assertion:

```go
err := s2.Move(ctx, strg, "src.txt", "dst.txt")
```

`Put` reports nothing about what it stored, so a caller that needs the ETag would have to read the object back. `s2.Upload` avoids that: backends that can report it — all four bundled ones do — satisfy the optional `s2.Uploader` interface, and the free function falls back to `Put` followed by `Get` for those that do not.

```go
res, err := s2.Upload(ctx, strg, obj, s2.UploadOptions{})
// res.ETag is what a later Get reports.
```

`s2.Count` counts the objects whose names begin with a prefix, at any depth, as a recursive `List` would. `osfs` and `memfs` satisfy the optional `s2.Counter` interface and count in one pruned walk; elsewhere the free function pages through `List`, which on `s3`, `gcs` and `azblob` costs one request per 1000 objects. `UpTo` stops the count once it is passed:

```go
res, err := s2.Count(ctx, strg, s2.CountOptions{Prefix: "images/image-20260929", UpTo: 1000})
// res.Objects is exact, or 1000 with res.Truncated set when more exist.
```

`Get` fetches an object's attributes before its body can be opened, which on `s3`, `gcs` and `azblob` is a request of its own. `s2.Open` opens a body by name in one: all four bundled backends satisfy the optional `s2.Opener` interface, and the free function falls back to `Get` followed by `Object.Open` for those that do not. An `Opener` pins no version, so it never fails with `ErrModified`, and `ctx` must stay live until the reader is closed. The fallback reads the version `Get` saw, so a `Put` between the two still fails it with `ErrModified`, and `ctx` reaches only its `Get`:

```go
rc, err := s2.Open(ctx, strg, "images/a.jpg")
if err != nil {
	return err
}
defer rc.Close()
```

Errors that report a missing object wrap [`s2.ErrNotExist`](https://pkg.go.dev/github.com/mojatter/s2#pkg-variables); detect them with `errors.Is`:

```go
if _, err := strg.Get(ctx, "missing.txt"); errors.Is(err, s2.ErrNotExist) {
	// handle not found
}
```

## Server Configuration

### Environment variables

| Variable | Default | Description |
|----------|---------|-------------|
| `S2_SERVER_CONFIG` | — | Path to JSON config file |
| `S2_SERVER_LISTEN` | `:9000` | S3 API listen address |
| `S2_SERVER_CONSOLE_LISTEN` | `:9001` | Web Console listen address (set empty to disable the console listener) |
| `S2_SERVER_HEALTH_PATH` | `/healthz` | Health check path served on the S3 listener (set empty to disable) |
| `S2_SERVER_TYPE` | `osfs` | Storage backend type |
| `S2_SERVER_ROOT` | `/var/lib/s2` | Root directory for bucket data |
| `S2_SERVER_OSFS` | — | JSON `osfs` section, e.g. `{"confined_root": true}` (see [docs/backends.md](docs/backends.md#osfs)) |
| `S2_SERVER_S3` | — | JSON `s3` section (see [docs/backends.md](docs/backends.md#s3)) |
| `S2_SERVER_GCS` | — | JSON `gcs` section (see [docs/backends.md](docs/backends.md#gcs)) |
| `S2_SERVER_AZBLOB` | — | JSON `azblob` section (see [docs/backends.md](docs/backends.md#azure-blob-storage)) |
| `S2_SERVER_EXTRA` | — | JSON settings for a backend registered outside s2, replacing the config file's `extra` as a whole (see [docs/backends.md](docs/backends.md#backends-registered-outside-s2)) |
| `S2_SERVER_USER` | — | Username for authentication (disables auth if empty) |
| `S2_SERVER_PASSWORD` | — | Password for authentication |
| `S2_SERVER_BUCKETS` | — | Comma-separated list of buckets to create on startup |
| `S2_SERVER_DOMAINS` | — | Comma-separated host names under which `<bucket>.<domain>` serves virtual-hosted-style requests (see [Virtual-hosted-style requests](#virtual-hosted-style-requests)) |
| `S2_SERVER_MAX_UPLOAD_SIZE` | `5368709120` (`16777216` on `memfs`) | Largest object in bytes accepted by PutObject, UploadPart (and the range an UploadPartCopy copies) and a console upload |
| `S2_SERVER_MAX_PREVIEW_SIZE` | `10485760` | Largest text file in bytes the console previews (0 or negative uses the default) |
| `S2_SERVER_MULTIPART_MAX_AGE` | `86400` | Seconds an unfinished multipart upload stays usable; past it the upload is refused and its parts are reclaimed (negative keeps uploads forever) |
| `S2_SERVER_LOG_LEVEL` | `info` | Lowest level logged: `debug`, `info`, `warn` or `error`; `debug` adds one line per S3 API request and the detail of 4xx error responses |

Environment variables take precedence over the config file. The JSON variables (`S2_SERVER_OSFS`, `S2_SERVER_S3`, `S2_SERVER_GCS`, `S2_SERVER_AZBLOB` and `S2_SERVER_EXTRA`) replace the file's section as a whole rather than merging into it, `null` clears it, and a value that is not valid JSON, or for the four section variables one that does not decode into the section (an array, or a field of the wrong type), fails startup with `invalid S2_SERVER_<NAME>`, while a key the section does not know is ignored, as in the config file. Empty `s3` and `gcs` fields fall back to each SDK's own defaults, so credentials can stay in the SDK's environment variables instead; `azblob` needs at least `account_name` or `connection_string`, and with `account_name` alone takes credentials from DefaultAzureCredential.

```sh
S2_SERVER_OSFS='{"confined_root": true}' s2-server
```

### Build tags

The server supports `osfs` and `memfs` backends by default. The official release binaries and Docker images include these two only. To enable cloud backends, install with the corresponding tags:

```sh
# Single backend
go install -tags server_gcs github.com/mojatter/s2/cmd/s2-server@latest

# All cloud backends
go install -tags server_s3,server_gcs,server_azblob github.com/mojatter/s2/cmd/s2-server@latest
```

The available tags are `server_s3`, `server_gcs`, `server_azblob`. Combine them with comma to enable multiple backends in one binary.

### Authentication

Authentication is disabled by default (`S2_SERVER_USER` empty). When set, the server requires credentials on all routes:

- **Web Console** — HTTP Basic Auth
- **S3 API** — AWS Signature Version 4 (`S2_SERVER_USER` as the Access Key ID, `S2_SERVER_PASSWORD` as the Secret Access Key)

```sh
S2_SERVER_USER=myuser S2_SERVER_PASSWORD=mypassword s2-server
```

Using the AWS CLI:

```sh
AWS_ACCESS_KEY_ID=myuser AWS_SECRET_ACCESS_KEY=mypassword \
  aws --endpoint-url http://localhost:9000 s3 ls
```

Or via a named profile in `~/.aws/config`:

```ini
[profile s2]
endpoint_url = http://localhost:9000
aws_access_key_id = myuser
aws_secret_access_key = mypassword
```

```sh
aws --profile s2 s3 ls
```

**Presigned URLs** — S2 verifies AWS SigV4 signatures passed in the query string (`X-Amz-Algorithm=AWS4-HMAC-SHA256`, `X-Amz-Signature`, …), so URLs produced by `s3.NewPresignClient` (Go) or `s3.getSignedUrl` (JavaScript) work for GET and PUT. The body of a presigned PUT is treated as `UNSIGNED-PAYLOAD`.

**Multiple principals with scoped, IAM-style policies** — beyond the single `user`/`password` pair above, the config file can define a `users` list, each with its own credentials and an optional AWS-IAM-shaped `Policy` restricting which buckets/keys/actions it may use. See [docs/users-policy.md](docs/users-policy.md).

### Virtual-hosted-style requests

By default the S3 API is path-style only: `http://localhost:9000/<bucket>/<key>`. A client that puts the bucket in the host name, `http://<bucket>.s2.example:9000/<key>`, needs that domain in `S2_SERVER_DOMAINS` (or `domains` in the config file); without it s2 reads the first segment of the key as the bucket. A PutObject of `hello.txt` becomes a CreateBucket, refused with `400 MalformedXML`, or creating a bucket named `hello.txt` when the body is empty; a PutObject of `dir/hello.txt` writes `hello.txt` into bucket `dir` if that bucket exists, whatever bucket the client meant. Alternatively, switch the client to path style (`UsePathStyle` in Go, `forcePathStyle` in JavaScript, `addressing_style = path` for boto3 and the AWS CLI).

```sh
S2_SERVER_DOMAINS=s2.example s2-server
```

- A request whose `Host` is `<bucket>.<domain>` is served as `/<bucket><path>`, and the port is ignored. A `Host` equal to a domain, or any other host such as `localhost`, stays path-style, so both styles work side by side.
- Entries are host names only, with no scheme, port or wildcard. When several match, the longest wins.
- Each bucket host must resolve to the server: a wildcard DNS record, or `/etc/hosts` entries or Docker network aliases for local work.
- On a bucket host the health path is an object key; the health check answers on the domain itself.
- With authentication on, a signature must cover the `host` header, since on a bucket host it names the bucket; a request or presigned URL that leaves it out answers `403 SignatureDoesNotMatch` on either style. AWS SDKs and the AWS CLI always sign it.
- CompleteMultipartUpload answers with the object's absolute URL in the style of the request, with the scheme from `X-Forwarded-Proto` when it is `http` or `https`, otherwise `http`.
- The Web Console is unaffected.

### Config file

```json
{
  "listen": ":9000",
  "console_listen": ":9001",
  "health_path": "/healthz",
  "type": "osfs",
  "root": "/var/lib/s2",
  "user": "myuser",
  "password": "mypassword",
  "buckets": ["assets", "uploads"]
}
```

```sh
s2-server -f config.json
```

A backend registered outside s2 reads its own settings from `extra`, a JSON value s2 passes through as is; see [docs/backends.md](docs/backends.md#backends-registered-outside-s2).

`-f` takes precedence over `S2_SERVER_CONFIG`.

### S3 API endpoints

| Method | Path | Operation |
|--------|------|-----------|
| GET | `/` | ListBuckets |
| PUT | `/{bucket}` | CreateBucket |
| HEAD | `/{bucket}` | HeadBucket |
| DELETE | `/{bucket}` | DeleteBucket |
| GET | `/{bucket}?location` | GetBucketLocation |
| GET | `/{bucket}` | ListObjectsV2 |
| GET | `/{bucket}/{key...}` | GetObject (Range supported) |
| HEAD | `/{bucket}/{key...}` | HeadObject |
| GET | `/{bucket}/{key...}?tagging` | GetObjectTagging (always an empty tag set; s2 keeps no tags) |
| PUT | `/{bucket}/{key...}` | PutObject / CopyObject |
| DELETE | `/{bucket}/{key...}` | DeleteObject |
| POST | `/{bucket}?delete` | DeleteObjects |
| POST | `/{bucket}/{key...}?uploads` | CreateMultipartUpload |
| PUT | `/{bucket}/{key...}?uploadId&partNumber` | UploadPart / UploadPartCopy (`x-amz-copy-source-range` supported) |
| POST | `/{bucket}/{key...}?uploadId` | CompleteMultipartUpload |
| DELETE | `/{bucket}/{key...}?uploadId` | AbortMultipartUpload |
| GET | `/{bucket}?uploads` | ListMultipartUploads |
| GET | `/{bucket}/{key...}?uploadId` | ListParts |
| GET, HEAD | `/healthz` | Health check (configurable via `S2_SERVER_HEALTH_PATH`) |

`DeleteBucket` refuses a bucket that still holds objects with `409 BucketNotEmpty`. A directory marker counts, as on AWS, and so does a console folder, which is one since v0.33.0. `.keep` files, which S3 listings hide (the bucket marker and console folders made before v0.33.0), do not count, and unfinished multipart uploads do not block it. The console's delete removes the contents.

Custom metadata is supported via `x-amz-meta-*` headers on PutObject/CopyObject and returned on GetObject/HeadObject. `Content-Type` and `ETag` are not metadata: they are attributes the backend owns, described in [docs/backends.md](docs/backends.md#content-type-and-etag).

## Benchmarks

Two complementary benchmark harnesses ship with S2:

- **`make bench`** runs Go-native `testing.B` benchmarks against the storage layer (`fs` package) and the HTTP handler (`server/handlers/s3api` package). Good for catching regressions in a unit-test-style loop — no external binary needed.
- **`make bench-warp`** drives a fresh in-process s2-server end-to-end with [`minio/warp`](https://github.com/minio/warp). Good for SDK-level throughput numbers that exercise the whole stack (connection pooling, SigV4 streaming, chunked bodies, real wire HTTP). Install warp first with `go install github.com/minio/warp@latest`.

Numbers below are local runs on an Apple M4 (`darwin/arm64`, single process). Treat them as sanity checks, not competitive rankings — the most useful number is the one you get on your own hardware.

### Go-native microbenchmarks

1 KiB payload, `osfs` backend rooted at `b.TempDir()`, 2-second bench time. `make bench` runs the full set.

| Benchmark | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| `BenchmarkPutObject` (osfs) | 17,879,516 | 9,208 | 107 |
| `BenchmarkPutObjectNoSync` (osfs, `no_sync`) | 393,080 | 7,900 | 88 |
| `BenchmarkGetObject` (osfs) | 81,746 | 3,033 | 33 |
| `BenchmarkPutObjectMemFS` | 6,305 | 7,152 | 131 |
| `BenchmarkGetObjectMemFS` | 1,411 | 2,192 | 35 |
| `BenchmarkHTTPPutObject` (osfs) | 17,278,564 | 21,149 | 239 |
| `BenchmarkHTTPGetObject` (osfs) | 141,921 | 16,118 | 191 |
| `BenchmarkHTTPPutObjectMemFS` | 102,672 | 16,077 | 222 |
| `BenchmarkHTTPGetObjectMemFS` | 56,211 | 14,662 | 176 |

An `osfs` PUT into an existing directory fsyncs four times: the object and its metadata file before renaming each into place, then the two directories holding them; one that creates directories also syncs the parent of each. The four are roughly **17.5 ms of the 17.9 ms per storage-layer PUT** on this machine (macOS, where Go's `Sync` is `F_FULLFSYNC`). Setting `osfs.no_sync` (`fs.WithoutSync()`) skips them all, as `BenchmarkPutObjectNoSync` shows, at the cost described in [docs/backends.md](docs/backends.md#skipping-fsync). For apples-to-apples comparisons against benchmarks from other S3-compatible servers, make sure they are running with fsync enabled as well. Many default to write-through-page-cache and will look proportionally faster until you flip the fsync switch on.

The `memfs` columns exist because S2 ships an in-memory backend specifically for tests. Running on `memfs` makes `GetObject` about **60x faster** and `PutObject` over **1000x faster** than `osfs` on the same hardware. That speedup is what makes `memfs` worth reaching for in unit tests that need an S3-compatible target without Docker or a temp directory.

#### Listing

Listing a 1000-object page of one-byte objects with `Limit: 1000`, 2-second bench time. The ETag rows also read every object's metadata file, one after another or through `s2.PrefetchMetadata` as `ListObjectsV2` does. `make bench` runs these too.

| Benchmark | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| `BenchmarkList` (osfs) | 1,936,912 | 709,842 | 6,022 |
| `BenchmarkListETag` (osfs) | 47,032,704 | 2,483,269 | 26,031 |
| `BenchmarkListETagPrefetch` (osfs) | 14,723,591 | 2,512,974 | 26,045 |
| `BenchmarkListMemFS` | 86,924 | 343,512 | 2,023 |
| `BenchmarkListETagMemFS` | 1,171,072 | 1,890,304 | 23,027 |

### End-to-end benchmark with warp

Captured with the default `make bench-warp` settings (1 MiB objects, 8 concurrent clients, 30 seconds, `warp mixed`), `osfs` backend.

| Operation | Throughput | p50 latency | p99 latency |
|---|---|---|---|
| **PUT** | 133.53 MiB/s (133.53 obj/s) | 53.6 ms | 73.4 ms |
| **GET** | 401.30 MiB/s (401.30 obj/s) | 0.5 ms | 7.7 ms |
| **STAT** | 267.93 obj/s | 0.2 ms | 5.5 ms |
| **DELETE** | 89.08 obj/s | 4.3 ms | 14.8 ms |
| **Total** | **534.83 MiB/s, 891.83 obj/s** | — | — |

You can run any other warp workload by overriding the Makefile variables, e.g. larger objects:

```sh
make bench-warp BENCH_OBJSIZE=10MiB BENCH_OBJECTS=50 BENCH_CONC=16 BENCH_TIME=60s
```

## S3 Compatibility

S2 Server is designed to drop-in replace MinIO for:

- ✅ Local development against `aws-sdk-go`, `boto3`, `@aws-sdk/client-s3`, and other S3 SDKs
- ✅ CI/test environments using S3 via testcontainers or docker-compose
- ✅ Small-scale production for static assets, uploads, and backups
- ✅ Presigned URL workflows (browser uploads/downloads)
- ✅ Multipart uploads for large objects

It is **not** a replacement for AWS S3 in scenarios requiring versioning, server-side encryption, bucket-level ACLs, lifecycle management, or multi-node replication. See [Limitations](#limitations) for details.

## Limitations

S2 aims to cover the parts of the S3 API that matter for local development and lightweight production use. Some features are intentionally **not** implemented:

- **Object versioning** — `VersionId`, version listing, and `s3:GetObjectVersion` are not supported. Buckets behave as if versioning is permanently disabled.
- **ListObjectsV2 only** — The legacy `ListObjects` (V1) API is not implemented. Most modern SDKs use V2 by default; older clients may need configuration changes.
- **Server-side encryption (SSE-S3 / SSE-KMS / SSE-C)** — Not implemented. Use full-disk encryption at the OS level if needed.
- **Bucket ACLs, S3 bucket-policy JSON on individual buckets** — Not implemented. S2 does support multiple principals with IAM-style `Policy` documents scoped by bucket/key/action (see [docs/users-policy.md](docs/users-policy.md)), but there is no per-bucket ACL or bucket-attached policy document as AWS has; access control is entirely principal-side.
- **Replication, lifecycle rules, object lock** — Not implemented.
- **Subresources** — `PUT` and `DELETE` naming a subresource such as `?tagging`, `?acl`, `?policy` or `?versioning`, on a bucket or an object, answer `501 NotImplemented` rather than touching it; so does `DELETE` with `?versionId`, and an `x-amz-copy-source` naming a `?versionId` other than `null`, since s2 keeps no versions.

If your use case needs any of the above, S2 is probably not the right tool — consider AWS S3, Ceph RGW, or SeaweedFS.

## License

MIT

## Credits

The header image was generated with [Google Gemini](https://gemini.google.com/).
It includes the Go Gopher mascot, originally designed by [Renée French](https://reneefrench.blogspot.com/) and licensed under [CC BY 3.0](https://creativecommons.org/licenses/by/3.0/).
