# Backend Configuration

Configuration options and authentication details for each backend. Each backend is configured via `s2.Config`; the JSON examples below show what that struct looks like encoded.

To load multiple named backends from a single JSON file, use [`s2env`](https://pkg.go.dev/github.com/mojatter/s2/s2env) — its top-level object maps storage names to `s2.Config` values.

## OSFS

Local filesystem storage.

```go
strg, err := s2.NewStorage(ctx, s2.Config{
    Type: s2.TypeOSFS,
    Root: "/var/data/my-bucket",
    OSFS: &s2.OSFSConfig{
        ConfinedRoot: true,
    },
})
```

As JSON:

```json
{
  "type": "osfs",
  "root": "/var/data/my-bucket",
  "osfs": {
    "confined_root": true
  }
}
```

| Field | Description |
|-------|-------------|
| `root` | Filesystem path under which objects are stored |
| `osfs.confined_root` | Keep every path inside `root`, as [Confined root](#confined-root) describes (default `false`) |
| `osfs.no_sync` | Skip every fsync, as [Skipping fsync](#skipping-fsync) describes (default `false`) |
| `signed_url` | Base URL that `SignedURL` joins the object name to, as [URLs on osfs and memfs](#urls-on-osfs-and-memfs) describes (default empty) |

Access control is governed by filesystem permissions.

s2-server takes this section from the `osfs` key of its config file or from `S2_SERVER_OSFS`, which replaces the file's section as a whole, so it must repeat a `confined_root` or `no_sync` the file sets.

### Skipping fsync

On `osfs`, a write fsyncs the object and its metadata file before renaming each into place, then the directories holding them and the parent of each directory it created, and a delete or `s2.Move` fsyncs the directories it changed, so an acknowledged change survives a power loss or kernel crash. Setting `osfs.no_sync` (`s2.Config.OSFS.NoSync`, for s2-server in the `S2_SERVER_CONFIG` file or `S2_SERVER_OSFS`, or `fs.WithoutSync()` on `fs.NewStorageDir` and `fs.NewStorageFS`) skips every one of them; a 1 KiB `Put` then takes about 0.4 ms instead of 17.7 ms on macOS ([Benchmarks](../README.md#benchmarks)), and about 0.05 ms instead of 5.2 ms in a one-off run on Linux (EC2 m7i.large, EBS gp3, xfs).

A write still goes through a temp file and a rename, so a failed write leaves the previous object, and a crash of the s2-server process alone loses nothing the kernel has accepted. An OS crash or power loss, however, can undo recently acknowledged writes and deletes, and an object written shortly before may be left empty or truncated. So may its metadata file, and reading the object then fails (`500 InternalError` over S3) until it is written again or deleted. s2-server keeps each bucket's state under `.buckets/` in the same storage, so the same can happen to it: multipart requests on that bucket then fail with `500 InternalError` until the bucket is deleted and created again, or `.buckets/.meta/<bucket>` under the root is removed by hand. A storage on the same root without the setting syncs only what it writes itself, not a directory a `no_sync` storage created earlier. Use it for data that can be regenerated, such as a cache or a bulk import whose source is kept elsewhere, and for test or development runs.

Without the setting, the directory guarantee still does not hold on Windows, where no directory sync is attempted; for a directory whose sync fails with `EINVAL`, `ENOTSUP` or `EOPNOTSUPP`, or that the process has no permission to read, where the failure is ignored and the write goes on; and for the root itself, which is not synced into its parent when the storage creates it, so create it beforehand. Nor does it hold for a new directory, such as a new prefix or bucket, that a write finds already made by a request still creating it, or by one that was killed or whose sync failed: the later write syncs nothing for that directory and can be acknowledged before the directory lasts a crash. Nor does it hold for a change whose directory sync failed: the call returns an error with the change in place, and a repeat that finds it in place, such as a `Delete` of the key now gone, syncs nothing and returns nil.

## MEMFS

In-memory storage designed for **tests and local development** — nothing is persisted. Swap in `memfs` where you would otherwise start a Docker container or create a temp directory for tests.

```go
strg, err := s2.NewStorage(ctx, s2.Config{
    Type: s2.TypeMemFS,
})
```

As JSON:

```json
{ "type": "memfs" }
```

`memfs` takes only `signed_url`, as [URLs on osfs and memfs](#urls-on-osfs-and-memfs) describes.

**Production caveats** — `memfs` holds every object body in process memory. It is **not** intended for production workloads:

- All objects live in RAM for the lifetime of the process; nothing is persisted.
- The default upload limit is **16 MiB** (vs. 5 GiB for `osfs`/`s3`) to protect the host from accidental OOM. Set `S2_SERVER_MAX_UPLOAD_SIZE` (or `Config.MaxUploadSize`) to raise it if you genuinely need larger uploads against memfs.
- There is no total-memory budget or backpressure across concurrent uploads.

If you need to handle large files, use `osfs` or `s3` instead.

### URLs on osfs and memfs

`SignedURL` on `osfs` and `memfs` signs nothing: it returns `signed_url` joined with the escaped object name, or the escaped name alone when `signed_url` is empty, and ignores `TTL`. The URL never expires and grants no access by itself, so whatever serves `signed_url` decides who can read it; use it for public assets, or for tests that stand in `memfs` for a backend that presigns. Only `GET` is supported, and a missing object returns `s2.ErrNotExist`.

## S3

When using the `s3` backend, you can provide S3-specific settings via `S3Config`. Any field left empty falls back to the AWS SDK defaults (environment variables, `~/.aws/config`, IAM roles, etc.).

```go
strg, err := s2.NewStorage(ctx, s2.Config{
    Type: s2.TypeS3,
    Root: "my-bucket/optional-prefix",
    S3: &s2.S3Config{
        EndpointURL:    "http://localhost:9000",
        Region:         "ap-northeast-1",
        AccessKeyID:    "s2user",
        SecretAccessKey: "s2password",
    },
})
```

As JSON:

```json
{
  "type": "s3",
  "root": "my-bucket/optional-prefix",
  "s3": {
    "endpoint_url": "http://localhost:9000",
    "region": "ap-northeast-1",
    "access_key_id": "s2user",
    "secret_access_key": "s2password"
  }
}
```

| Field | Description |
|-------|-------------|
| `endpoint_url` | Custom S3-compatible endpoint URL |
| `region` | AWS region (e.g. `ap-northeast-1`) |
| `access_key_id` | AWS access key ID |
| `secret_access_key` | AWS secret access key |

When `S3Config` is nil or all fields are empty, the standard AWS SDK credential chain is used.

s2-server takes this section from the `s3` key of its config file or from `S2_SERVER_S3`, in a build with the `server_s3` tag ([Build tags](../README.md#build-tags)).

`Open` and `OpenRange` read only the version `Get` or `List` saw: they send its ETag as If-Match and compare the ETag of the response, so a key replaced since then fails with `s2.ErrModified` rather than serving another body. A metadata update that gives the object a new ETag fails them too, which happens for an object whose ETag is not the MD5 of its body, such as one uploaded in parts or stored with SSE-KMS or SSE-C.

`Copy`, `Move` and `PutMetadata` each send one CopyObject. When the provider refuses it for a source above 5 GiB, as AWS S3 does, they copy the source as a multipart upload instead, in 1 GiB UploadPartCopy ranges sent five at a time, each pinned to the source's ETag; a source replaced meanwhile fails the call with `s2.ErrModified`. The copy gets a multipart ETag (`"<hex>-N"`), keeps the source's tags, and needs `s3:GetObjectTagging` on AWS even when the source has none, since HEAD does not tell a caller without it whether any exist: without it the copy fails with AccessDenied, which a single CopyObject answers only for a tagged source. A tagged source also needs `s3:PutObjectTagging`, and every copy needs `s3:AbortMultipartUpload` to clean up after a failure. `PutMetadata` completes that upload with If-Match on the source's ETag, so a write landing during the copy is not overwritten; an endpoint that ignores If-Match there can put the old bytes over it. s2-server's CopyObject is not affected: it streams the source through `Upload`, so the s3 backend pointed at it keeps sending one CopyObject.

A body of 16 MiB or more goes up as a multipart upload, and so does a copy above 5 GiB; s2 aborts either when it fails. One that dies before the Abort, with the process, leaves its parts on the provider, billed until removed; a lifecycle rule that aborts incomplete multipart uploads (`AbortIncompleteMultipartUpload` on AWS) cleans them up.

## GCS

When using the `gcs` backend, authentication uses [Application Default Credentials](https://cloud.google.com/docs/authentication/application-default-credentials) by default. Run `gcloud auth application-default login` for local development.

```go
strg, err := s2.NewStorage(ctx, s2.Config{
    Type: s2.TypeGCS,
    Root: "my-bucket/optional-prefix",
    // GCS: nil — ADC is used automatically
})
```

To use a service account key file:

```go
strg, err := s2.NewStorage(ctx, s2.Config{
    Type: s2.TypeGCS,
    Root: "my-bucket",
    GCS: &s2.GCSConfig{
        CredentialsFile: "/path/to/service-account.json",
    },
})
```

As JSON:

```json
{
  "type": "gcs",
  "root": "my-bucket/assets",
  "gcs": {
    "credentials_file": "/path/to/service-account.json"
  }
}
```

| Field | Description |
|-------|-------------|
| `credentials_file` | Path to a service account JSON key file |

s2-server takes this section from the `gcs` key of its config file or from `S2_SERVER_GCS`, in a build with the `server_gcs` tag ([Build tags](../README.md#build-tags)).

`Open` and `OpenRange` read only the generation `Get` or `List` saw, so a key replaced since then fails with `s2.ErrModified` rather than serving another body. A metadata update keeps the generation and does not affect them.

## Azure Blob Storage

When using the `azblob` backend, you can authenticate with a connection string, shared key, or [DefaultAzureCredential](https://learn.microsoft.com/en-us/azure/developer/go/azure-sdk-authentication).

```go
// Shared key authentication
strg, err := s2.NewStorage(ctx, s2.Config{
    Type: s2.TypeAzblob,
    Root: "my-container/optional-prefix",
    Azblob: &s2.AzblobConfig{
        AccountName: "mystorageaccount",
        AccountKey:  "base64-encoded-key",
    },
})
```

As JSON:

```json
{
  "type": "azblob",
  "root": "my-container",
  "azblob": {
    "account_name": "mystorageaccount",
    "account_key": "base64-encoded-key"
  }
}
```

| Field | Description |
|-------|-------------|
| `account_name` | Azure storage account name |
| `account_key` | Shared key for the storage account |
| `connection_string` | Full Azure Storage connection string (takes precedence over name+key) |

Authentication priority: `connection_string` > `account_name`+`account_key` > DefaultAzureCredential.

s2-server takes this section from the `azblob` key of its config file or from `S2_SERVER_AZBLOB`, in a build with the `server_azblob` tag ([Build tags](../README.md#build-tags)).

`Open` and `OpenRange` read only the version `Get` or `List` saw, by its native ETag, so a blob replaced since then fails with `s2.ErrModified` rather than serving another body. Azure gives a blob a new ETag on every metadata update, so one since `Get` or `List` fails them too.

## Object names

Every name a `Storage` method takes is used as written: it must satisfy [`fs.ValidPath`](https://pkg.go.dev/io/fs#ValidPath) and not be `"."`, optionally followed by one `/`, which names a directory marker (below). A name that only resolves after cleaning — `../x`, `/x`, `./x`, `a//b`, `x//` — is rejected rather than folded, so the name a caller authorizes is the name the backend reads and writes. Rejections wrap `s2.ErrInvalidName`; s2-server answers them with `400 InvalidArgument`.

`ListOptions.Prefix`, `ListOptions.StartAfter`, `DeleteRecursive` and `Sub` select objects rather than name one, so they also take `""`.

A recursive `List` matches `ListOptions.Prefix` against names by string, so `report` reaches both `report.txt` and `report/2024.pdf`; only a non-recursive one reads it as a directory, so `report.txt`, naming an object and no directory, selects an empty page rather than an error. `s2test.TestStorageListRecursivePrefix` checks the recursive rule, and `s2test.TestStorageList` the empty page for an expected name that is no directory.

On `s3`, `gcs` and `azblob`, `Exists("")` is the one exception: it reports the storage root, which exists by construction, without a round trip. `"/"` is a spelling of the same thing and is refused like any other non-canonical name.

`fs.ValidPath` requires valid UTF-8, which means a key holding raw bytes that are not UTF-8 is refused even on `s3`, `gcs` and `azblob`, where the provider itself would store it.

A name ending in `/`, such as `photos/`, is a directory marker: the object the AWS console, rclone or s3fs writes for a folder, and s2-server's console too since v0.33.0. It is an object of its own on every backend, as on S3, so `photos`, `photos/` and `photos/a.jpg` are three keys. `Delete("photos/")` removes the marker alone, and `DeleteRecursive("photos/")` removes it with the keys under it. A non-recursive `List` of `photos/` returns the marker before the keys under it, and one level up folds it into the common prefix `photos/`. A `Sub` of `photos` cannot name the marker of its own prefix, which would be `""` there, so its `List` leaves that one out; on `s3`, `gcs` and `azblob` a page it would empty is refilled. `s2test.TestStorageDirMarker` checks these rules, and `s2test.TestStorageDirMarkerBesideObject` that `x` and `x/` stay apart on a backend that can hold both. Before v0.33.0 a marker was refused by name on every backend and left out of `List` on `s3`, `gcs` and `azblob`.

A key an `s3`, `gcs` or `azblob` root already holds in a non-canonical form — `a//b`, a zero-byte `logs//` or `/`, which v0.32.0 left out of `List`, or a key holding bytes that are not UTF-8 — is still listed, but `Get`, `Delete`, `Copy` and `SignedURL` refuse it; `Open` and `OpenRange` on the listed object read it as spelled. Joined with the storage prefix, `a//b` would name the neighbouring object `a/b`, so the refusal replaces a wrong answer with an error. Removing one takes `DeleteRecursive` over the enclosing prefix, or a tool that speaks the provider's API directly. Through s2-server that is the console's bucket delete, or its folder delete unless a user policy applies; a user with a policy deletes each listed object by name, so such a key fails that delete and stays, along with its prefix. The S3 API's `DeleteObjects` reports such a key as an `InvalidArgument` error entry, and `DeleteBucket` answers `409 BucketNotEmpty` while one remains.

On `osfs` and `memfs` a key is stored at its path, so the tree adds two constraints the key space does not have: a key cannot be both an object and a directory, and nothing can live under an object. With `a.txt` and `dir/x.txt` stored, `Put`, `Copy` and `Move` refuse `a.txt/sub` and `dir` as a destination with `s2.ErrInvalidName`, which s2-server answers with `400 InvalidArgument`. `Get`, `Exists`, `PutMetadata`, `Delete` and `List` treat a path under an object as holding no key (`ErrNotExist`, `false`, `nil`, an empty page), the same answer `s3`, `gcs` and `azblob` give. A directory marker adds two more: `x` and `x/` cannot both be stored, so a write of either beside the other is refused the same way, and a marker holds no body, so a `Put` of `x/` with one fails with `s2.ErrInvalidName` before anything is written. Through s2-server, a multipart upload to `x/` with a body is refused only at CompleteMultipartUpload, with `400 InvalidArgument` after its parts are stored, as is one whose key the tree cannot hold. A marker is a metadata file alone (below), so it keeps its directory after the last key under it is deleted.

A third-party `Storage` should call `s2.ValidateName` and `s2.ValidatePrefix` at the entry of every method that takes a name or a prefix; `s2test.TestStorageNameEscape` checks that it does.

### Metadata files on osfs and memfs

`osfs` and `memfs` keep each object's Content-Type, ETag and metadata in a JSON metadata file. Its layout follows these rules:

- The metadata file of `<dir>/<name>` is `<dir>/.meta/<name>`, and that of a top-level `<name>` is `.meta/<name>`.
- A directory marker `<dir>/` has no body, only a metadata file at `<dir>/.meta/.meta`: no object's metadata file can take that name, since `.meta` is reserved.
- Its location depends on the object's path alone, never on the view that wrote it: the root, any `Sub` of it and a `DirFS` opened on a subdirectory answer the same ETag, Content-Type and metadata for an object, whichever of them wrote it. `s2test.TestStorageSubConsistency` checks the `Sub` half on every bundled backend.
- `.meta` is reserved at every depth: neither `.meta/a.txt` nor `docs/.meta/a.txt` is an object name, every listing hides the directory, and `Sub` refuses a prefix holding it. s2-server keeps its own per-bucket state in `.buckets/`, an ordinary prefix on every backend, rather than reaching in.
- The temp files of a write in progress live in the same `.meta`, so an object may carry any other name, `.s2tmp-` prefixed ones included.
- A regular file where `.meta` must be a directory, or a directory holding files where the metadata file goes, fails the write with `fs.ErrMetaBlocked` and leaves the object unchanged; an empty directory there gives way, and a stray file at the metadata file's path is replaced by it.

### Metadata files written before v0.20.0

Before v0.20.0 a nested object's metadata file lived under the `.meta` of the storage that wrote it, so `docs/a.txt` written through the root was described by `.meta/docs/a.txt` and a `Sub` of `docs` did not see it. `fs.MigrateMeta` moves every such metadata file beside its object in one walk: it treats any directory inside a `.meta` as the old layout, since the new one holds only files there, and keeps the newer of two for the same object. A file under a `.meta` whose object is gone stays where it is, as do one for a key holding `.meta` and one that does not parse as a metadata file: either may be a key a pre-v0.18.1 server stored rather than a metadata file, and s2 cannot tell them apart. A directory kept this way under the root's `.meta`, such as `.meta/photos/`, takes the place of the metadata file a top-level object `photos` would need, so writing that object fails, without changing anything, until the directory is removed. A directory at an object's new location, which another view can leave behind, is removed when empty and otherwise left alone and reported like a blocking file. Run it while nothing writes to the storage; it is safe to rerun. Until a root is migrated, a storage still reads the metadata files it wrote itself under the old layout, and its next write to the object moves them; only a metadata file written through a different view, such as the root reading what a `Sub` wrote, stays invisible until `MigrateMeta` runs. That fallback is removed in v1.0.0. s2-server reaches every bucket through one `Sub`, so its buckets keep reading through the fallback without a migration; a migration command ships before v1.0.0.

A regular file named `.meta` — a key a pre-v0.18.1 server could store — takes the place of the directory its neighbours' metadata files need. The objects beside it stay readable, through the old metadata files `MigrateMeta` leaves in place, but a write to one fails before touching the object. `MigrateMeta` reports them as `fs.ErrMetaBlocked` after migrating everything else, and a later run moves them once the file is gone. Removing the file, on `osfs` from the root directory, clears it. A key a pre-v0.18.1 server stored as `docs/.meta/a.txt` is now read as the metadata file of `docs/a.txt`, as `.meta/a.txt` already was for `a.txt`. When it does not parse as one, reading `docs/a.txt` fails with an error naming `docs/.meta/a.txt`. `MigrateMeta` reports it with `fs.ErrMetaBlocked` only when a legacy metadata file for `docs/a.txt` is waiting to move there, and then touches neither file; with nothing to move, only the read error names it. Either way, fixing or removing the file clears it. A write to `docs/a.txt` replaces such a file with its metadata file, as a write through a `Sub` of `docs` already did before v0.20.0, so move it away first if it matters.

An `osfs` or `memfs` root may already hold a key under `.meta`: nothing refused the name before v0.18.1, so an s2-server of that vintage stored one on request. Such a key is refused now, and no listing ever reported it. It cannot be read back, because s2 cannot tell it apart from the sidecar of the object beside it — that indistinguishability is what the reservation closes. Removing one takes `DeleteRecursive` over the enclosing folder, deleting the bucket, or, on `osfs`, deleting the file from the root directory.

## Concurrent writes on osfs and memfs

An `osfs` or `memfs` object is two files, its body and its metadata file, each replaced by a rename. Every change to the tree runs under a lock, so the body, ETag and Content-Type read after a write all come from that write. A write — creating its temp files, publishing a body and its metadata file, deleting, moving — holds the storage root shared and its key exclusively, so writes to different keys run side by side. Removing the directories a delete leaves empty holds the root exclusively, and only when a directory did empty. Bodies are received and synced outside the lock. A filesystem passed to `fs.NewStorageFS` may lack `Rename` (`wfs.RenameFS`) or `RemoveFile` (`wfs.RemoveFileFS`); below, those two names refer to these interfaces.

- The lock is shared by every storage opened on the same directory in one process, whatever path spells it, symlinks and case included, and by every `Sub` of them. It is not shared by nested roots (`/data` and `/data/b`), by a wrapped filesystem or an `fs.Sub` passed to `fs.NewStorageFS`, or by other processes. To coordinate a wrapped filesystem or other processes, give each storage the same `fs.NameLocker`, such as one backed by `flock`, with `fs.WithNameLocker`; nested roots and an `fs.Sub` see different names for one file, so a locker shared across them must not implement `SLock`; a storage built by `s2.NewStorage` gets one when its type is registered again with `s2.RegisterNewStorageFunc`.
- A `NameLocker` sees names relative to the storage it was given to, a `Sub` adding its prefix, with case folded; share one only among storages of the same root. One that also implements `fs.SharedNameLocker` gets the per-key scheme above; one that does not is only asked for `"."`, which then serializes every write.
- Keys that differ only in case lock as one, on every filesystem. Keys that differ only in Unicode normalization (a composed and a decomposed `é`) or in full case folding (`ß` and `SS`) lock separately, although a case- or normalization-insensitive filesystem such as APFS stores each pair as one file. With `Rename`, a `Move` between two such keys leaves the spelling to the filesystem (`osfs` on APFS respells it as the destination). Without `Rename`, it keeps the object under the spelling it was stored with: when both keys open one operating-system file (`os.SameFile`), the `Move` leaves it untouched, modification time included; otherwise it treats the two keys as one file when a file already exists under the destination with the source's length and modification time before the copy and, after it, the source has the destination's, and then leaves the source in place. Distinct files pass only when an existing destination matched the source that way and the source was written within the filesystem's modification-time granularity of the copy, so a filesystem that reports the same or a zero modification time for every file keeps the source on every move onto an existing key of the same length: a duplicate, not a loss. When a stat the check needs fails, the `Move` returns an error and keeps the source, with the destination written if the copy ran.
- `Get` holds its key shared, so its length, modification time, ETag and Content-Type come from one version; it does not take the root, so it never waits behind a prune or the directory removals of a `DeleteRecursive`, only behind a write holding its own key, which a `DeleteRecursive` takes for each object in turn, and a `Get` racing a `DeleteRecursive` of its own directory can still report a body without its metadata. With a `NameLocker` without `SLock` it takes no lock, and a `Get` racing a `Put` can mix two versions. `List` and the other reads take no lock, so an object `List` returned can report another version's ETag or Content-Type. Once a `Put` has replaced the body, `Open` and `OpenRange` on the object `Get` returned fail with `s2.ErrModified` rather than serve another body, and a `Delete` since `Get` makes them fail with `s2.ErrNotExist`; a replacement of the same length within the filesystem's modification-time granularity goes unnoticed. On a filesystem without `Rename`, a body is read in full into a temp file and then copied over the key, so a read racing the copy can see a body still being written, and a copy that fails once it has begun removes the key rather than leave a partial body, the previous body included; a `Move` between two keys the filesystem stores as one, when it cannot tell them apart by `os.SameFile`, rewrites that one file, which gives it a new modification time (its ETag, the body's MD5, stays), so such a failure loses the object, and a failed write of the metadata file after the copy leaves that one object without one.
- A `Put` racing a `DeleteRecursive` of its directory fails or lands, depending on which reaches the directory first.
- Writing `a` and `a/x` at once leaves one of them; the other fails with `s2.ErrInvalidName`.
- `Delete` of a name that is a directory, a prefix rather than a key, removes nothing and succeeds.
- `PutMetadata` syncs the metadata file under its key's lock, and on a filesystem without `Rename` a write holds its key while it streams, so a `Get` of that key waits for the whole body.
- `Copy` holds its source shared, so a `Get` or another `Copy` of it runs alongside and only a write of the source waits for it; on a filesystem without `Rename` that section lasts while the body streams.
- A write (`Put`, `Upload`, `Copy`, `PutMetadata`, `MigrateMeta`, and `Move` without `Rename`) needs `wfs.WriteFileFS` plus `Rename` or `RemoveFile`, and fails with `wfs.ErrNotImplemented` on a filesystem with neither, where it could only write in place and a key copied onto itself would end up empty. `Delete` needs `RemoveFile`. Nothing is checked when the storage is created.
- `fs.MigrateMeta` takes no lock; run it while nothing writes.
- A symlinked directory inside a bucket is listed as the directory it leads to, wherever a listing starts, while a recursive delete reaches into it only through a prefix inside it and otherwise removes the link alone, as `rm -r` does; [Symlinks on osfs](#symlinks-on-osfs) has the details and what stays unsupported. Keeping the link needs [`fs.ReadLinkFS`](https://pkg.go.dev/io/fs#ReadLinkFS), which `osfs` implements; without it the check follows the link and a delete can still remove it.

### What a NameLocker is asked for

Each row is one or more sections; within a section the root is taken first, then names in byte order, and a holder of `Lock(".")` takes no names. Names are relative to the storage the locker was given to, case-folded.

| Operation | Calls |
|---|---|
| `Put`, `Upload` | `SLock(".")` + `Lock(name)`, once to create the temp files and once to publish them |
| `Copy` | `SLock(".")` + `SLock(src)` and `Lock(dst)` (`Lock` once when they fold to one name), then `SLock(".")` + `Lock(dst)` to publish |
| `PutMetadata`, `Delete` | `SLock(".")` + `Lock(name)` |
| `Move` | `SLock(".")` + `Lock(src)` and `Lock(dst)` (`Lock` once when they fold to one name) |
| `DeleteRecursive` | `SLock(".")` + `Lock(name)` per object, then `Lock(".")` per directory and once more to prune |
| Pruning after `Delete`, `Move` or a failed write, when a directory emptied | `Lock(".")` |
| A failed write's cleanup | `SLock(".")` + `Lock(name)` |
| `Get` | `SLock(name)`; nothing for a `NameLocker` without `SLock` |
| `Exists`, `List`, `Count`, `SignedURL` | nothing |

On a filesystem without `Rename`, `Put`, `Upload`, `Copy` and `Move` write in their first section and take no second. A `NameLocker` without `SLock` gets `Lock(".")` alone in place of every write's calls.

## Symlinks on osfs

A symlinked directory inside a bucket, such as `ln -s /mnt/external-disk "$S2_SERVER_ROOT/<bucket>/ext"` to add a disk, is listed as the directory it leads to: listings show it as the common prefix `ext/`, and listings, `Count` and requests reach into it wherever they start. A recursive delete reaches into it only through a prefix inside it, such as `ext/2024/`; one whose scope holds the link's name removes the link alone and leaves the target's objects, as `rm -r` does. Other uses of a symlink are not supported: what this section says about them describes what `osfs` does, not a guarantee, it is not exhaustive, and a later release may change it. `memfs` has no symlinks.

Take a root, for s2-server a bucket's directory under `$S2_SERVER_ROOT`, holding `ext`, a symlink to a directory that may lie outside the root.

- **Listings:** a listing with prefix `""` shows `ext/` as a common prefix, and a recursive listing or `Count` descends into the target whether it starts above the link or inside it, so the keys agree with what a listing under `ext/` returns. A link leading back to a directory on its path from the root the storage was created on, for s2-server `$S2_SERVER_ROOT`, such as `ln -s . loop` or a link to `$S2_SERVER_ROOT` itself, is left out of listings, as a link leading nowhere is, and no listing or `Count` descends into it from above; a listing that starts inside it, such as one with prefix `loop/`, lists what it leads to. A link to a directory above that root, such as `/`, is descended once, until the listing meets the link again, so its keys repeat, unless the storage is [confined to its root](#confined-root). A link leading nowhere, to itself or through a file, or to a directory that cannot be read, is not listed, while a link whose target fails to stat for another reason, such as an I/O error, fails the listing, and a directory inside the target that cannot be read fails a listing as one inside the bucket does. A delete whose scope holds the name of a link to a directory that cannot be read removes it as any link, but no delete naming one leading nowhere, to itself or through a file, or one whose target cannot be reached because a directory on the way cannot be searched, removes it; a recursive delete whose prefix is such a link's, `priv/`, fails with the error reaching the target gave, so the console's folder delete answers `500`, unless the link leads to a missing path, where it does nothing. A recursive delete of a folder or bucket above it removes it with that folder. Two links to one target list its objects under both keys, and `Count` counts them twice. `fs.MigrateMeta` does not follow a link.
- **Writes and moves:** a PutObject under `ext/` writes into the target. `s2.Move` between the link and the rest of the bucket uses `os.Rename`, and when the target is on another filesystem, where that fails with `EXDEV`, copies the object and then deletes the source under the same locks, as on a filesystem without `Rename`; no s3api request or console action moves an object.
- **Deletes inside the link keep it:** a delete by key, and a recursive delete whose prefix lies inside the link, such as `ext/2024/`, remove the target's objects and leave the link, even when they empty the target, so a later PutObject under `ext/` writes into the target again. `aws s3 rm --recursive` and the console's folder delete under a user policy delete each key a listing returns, so from above the link they remove the target's objects too, and keep the link. DeleteBucket counts the target's objects, answering `409 BucketNotEmpty` while any is left, and once the link is empty deletes the bucket with it.
- **A delete whose scope holds the link's name:** a recursive delete whose prefix is the link's or a part of its name, `ext/`, `ext` or `e`, or a folder above it, `dir/` for `dir/ext`, removes the link and leaves the target's objects on disk, where nothing lists them any more; so do the console's folder delete when no user policy applies and its bucket delete. Delete by key first, such as `aws s3 rm --recursive s3://<bucket>/ext/`, when the objects should go too. After the link is gone, a PutObject under `ext/` creates a directory in the bucket.
- **A bucket that is itself a symlink** in `$S2_SERVER_ROOT` (not supported) is listed by ListBuckets and the console, and requests into it act on the target. Deletes by key never remove the link, so `aws s3 rm --recursive` removes every object of the target. The console's bucket delete removes the link and leaves the target's objects, and so does DeleteBucket when the target holds nothing but `.keep`, which otherwise answers `409 BucketNotEmpty`.
- **A symlink to a file** (not supported) is listed as an object with the target's size, modification time and ETag, as GetObject and HeadObject answer it. DeleteObject removes only the link, and PutObject to its key replaces the link with a regular file.

To find links under a server root, run `find -H "${S2_SERVER_ROOT:?}" -type l` (`-H` makes `find` descend when the root itself is a link), and remove each with `rm`; to keep what a link serves, then move its target to the link's path.

### Confined root

Setting `osfs.confined_root` (`s2.Config.OSFS.ConfinedRoot`, for s2-server in the `S2_SERVER_CONFIG` file or `S2_SERVER_OSFS`, or `fs.WithConfinedRoot()` on `fs.NewStorageDir` and on `fs.NewStorageFS` over an `osfs` directory) makes `osfs` resolve every path through [`os.Root`](https://pkg.go.dev/os#Root), so no request reaches outside the root the storage was created on, for s2-server `$S2_SERVER_ROOT`, even through a link placed by mistake. It is off by default, since it also stops a symlink from adding a disk.

- **Links that stay inside keep working:** a relative link whose target lies under the root and whose `..` never climbs above it on the way, such as `ln -s inner "$S2_SERVER_ROOT/<bucket>/in"` or `../<other-bucket>/dir`, behaves as described above. `os.Root` reads `..` by name, so one that climbs above the root and comes back, such as `../../root/<bucket>/inner` for a root named `root`, leads nowhere as a link leading outside does. A PutObject below a link whose target is missing fails and creates nothing, as without `confined_root`, rather than creating the target, such as a deleted bucket. `os.Root` follows at most 8 links in one lookup, fewer than the kernel, so a path crossing more is treated as a link to itself: left out of listings, and a request below it fails. Listing a directory stats each of its entries, so a very large directory lists more slowly than without `confined_root`.
- **Links leading outside, and every absolute link, lead nowhere:** a link whose target lies outside the root, or that is absolute, even when it points inside, is treated as a link leading nowhere. Listings and `Count` leave it out, a GetObject or HeadObject below it answers `404 NoSuchKey`, and a DeleteObject below it succeeds and removes nothing. A PutObject or `s2.Move` below it fails and writes nothing to the target; PutObject answers `500 InternalError`, as it does below a link leading nowhere without `confined_root`. A PutObject or `s2.Move` to the link's own key replaces the link with the object and leaves the target alone, as for a link leading nowhere without `confined_root`. No delete naming the link removes it: a recursive delete whose prefix is the link's, `out/`, or a part of its name does nothing, as for a link leading to a missing path, while a recursive delete of a folder or bucket above it, and DeleteBucket, remove it with that directory and leave the target's objects.
- **A bucket that is itself such a link** is left out of ListBuckets and answers `404 NoSuchBucket`; a CreateBucket of its name answers `500 InternalError`.
- Opening the root creates it when it is missing. When opening fails, as when `root` is a file, `s2.NewStorage`, and so s2-server at startup, returns that error, while a storage built with `fs.WithConfinedRoot()` fails every call with it.
- `os.Root` opens each directory on the way, so one that can be searched but not read, such as mode `0711`, fails every request below it with permission denied (`500 InternalError`) where plain `osfs` serves it; a root directory of that mode fails `s2.NewStorage`, and so s2-server at startup.
- The storage holds the root directory open, not its path, so the directory must stay in place while the storage is in use. One removed meanwhile makes every write fail, and one renamed away, such as by `mv` before restoring a backup in its place, keeps receiving reads and writes under its new name; either lasts until the storage is created again, for s2-server until a restart. A recursive delete of everything on the root storage empties the directory and keeps it.

## Content-Type and ETag

Both are attributes of `s2.Object`, not entries in `Metadata()`. Each backend answers them from what it stores natively, and a `List` result carries the ETag without extra requests. Content-Type is different: S3's listing does not return it, so on an `s3` root every listed object reports `""` and only `Get` has the real value.

| Backend | Content-Type when the caller supplies one | Content-Type when the caller supplies none | ETag |
|-------|-------------|-------------|-------------|
| `osfs`, `memfs` | Stored in the JSON sidecar | Nothing is stored; `ContentType()` is `""` | MD5 of the body, computed on `Put`; `"<mtime hex>-<size hex>"` when no sidecar holds one |
| `s3` | Stored as the object's `Content-Type` | The provider's own default, `binary/octet-stream` | The provider's `ETag` |
| `gcs` | Stored as the object's `contentType` | Nothing is stored; `ContentType()` is `""` | The MD5 attribute as quoted hex, else the provider's opaque `Etag` |
| `azblob` | Stored as the blob's `Content-Type` | The provider's own default, `application/octet-stream` | The `Content-MD5` s2 sets on upload, else the provider's opaque `ETag` |

When `ContentType()` is `""`, s2-server guesses from the key's extension and falls back to `binary/octet-stream`. Stored objects answer `""` only on `osfs`, `memfs` and `gcs`, so the same body uploaded to an `s3` or `azblob` root answers that provider's default and never reaches the guess.

The console's upload form is the one place that guesses before storing: it keeps the type the browser sent, unless that is missing or `application/octet-stream`, in which case it stores the extension's type — and nothing at all when the key's extension says nothing. The S3 API stores only what the client sent, so the same key can end up with a stored type through the console and none through `PutObject`.

`ETag` values are quoted, as S3 returns them. s2 never assembles the composite `md5-of-md5s-N` form for multipart uploads; the ETag is whatever the backend stored for the whole assembled body. An `s3` root uploads a body of 16 MiB or more to the provider in parts of 8 MiB, larger above 78 GiB so that no upload passes 10,000 parts, so that ETag takes the provider's `"<hex>-N"` form, where N counts those parts, not the client's. On an `s3` root with SSE-KMS or SSE-C the provider's ETag is not the body's MD5, and s2 passes it through unchanged. Pass `s2test.WithOpaqueETag` when running the conformance suite against such a root, or its ETag assertions fail on a correct implementation.

All four backends satisfy the optional `s2.Uploader` interface, so `s2.Upload` reports the stored ETag without a read-back: the provider's own value on `s3` and `gcs`, and on `azblob` the `Content-MD5` s2 computes while streaming and sends with the blob, which is what a later read derives its ETag from. `osfs` and `memfs` report the MD5 they just wrote to the sidecar. s2-server uses it for PutObject, CopyObject, UploadPart and CompleteMultipartUpload, which is why those now answer the same ETag a later HEAD does, even where the provider does not derive it from the body. A backend that does not implement `Uploader` still gets the right answer: the free function falls back to `Put` followed by `Get`.

A pre-v0.18.0 s2-server kept both values as `s2-etag` and `s2-content-type` metadata keys. Those objects are still read: `osfs` and `memfs` recognise the older flat sidecar, and `s3` and `gcs` lift the two keys into the attributes and hide them from `Metadata()`.

On `s3` and `gcs` that lift happens only for an object carrying `s2-etag`, which makes the name reserved on those roots. s2-server drops an incoming `x-amz-meta-s2-etag` header so a client cannot trigger it, but a library caller that writes the key itself gets its object read as a pre-v0.18.0 write, with `s2-content-type` promoted to `ContentType()`. All of this is scheduled for removal in v1.0.0 ([#247](https://github.com/mojatter/s2/issues/247)).

### Conditional writes

`s2.UploadOptions` carries `IfMatch`, an ETag in the quoted form `Object.ETag` reports, and `IfNoneMatch`, which takes only `"*"`; at most one of them is set. `IfMatch: "*"` and both conditions together wrap `errors.ErrUnsupported` before the key is read, as AWS S3 answers `501 NotImplemented` to them. `Upload` then writes only while the key still holds that ETag, or no object; a failed condition wraps `s2.ErrPreconditionFailed` and `IfMatch` on a missing key wraps `s2.ErrNotExist`, leaving the key as it was. `osfs` and `memfs` check the condition under the name's lock in both write sections (in the single one, on a filesystem without `Rename`), so a write that lands while the body streams fails the conditional one. `s3` passes the condition to PutObject and relies on the endpoint to hold it; an S3-compatible endpoint that ignores `If-Match` and `If-None-Match` writes unconditionally and answers 200, which s2 cannot tell. This was checked against AWS S3 only. `gcs` and `azblob` judge `IfMatch` against the ETag s2 reports, which is the body's MD5 rather than the provider's own tag, and then hold it with the provider's precondition on the version they read: the generation on `gcs`, Azure's ETag on `azblob`. A write or delete landing in between fails the call with `s2.ErrPreconditionFailed`, even a delete that S3 would answer with 404, and on `azblob` a metadata update does too, since it moves Azure's ETag but not the MD5 (checked on Azurite). Like `s3`, `gcs` relies on the endpoint to hold the generation precondition on the write. `IfNoneMatch` maps to `DoesNotExist` on `gcs` and `If-None-Match: *` on `azblob`. The `Put`-and-`Get` fallback answers `errors.ErrUnsupported`, since it cannot hold a condition until the write lands.

s2-server passes `If-Match` and `If-None-Match` on PutObject, CopyObject and CompleteMultipartUpload, as S3 does, answering `412 PreconditionFailed` when the condition fails, `404 NoSuchKey` for `If-Match` on a missing key, and `501 NotImplemented` when the backend cannot hold the condition, for `If-Match: *`, for both headers together, and when `If-None-Match` is anything but `*`. A refused CompleteMultipartUpload keeps the upload, so the client can retry it.

### Metadata names on azblob

Azure accepts only metadata names that are valid C# identifiers — letters, digits and `_`, not starting with a digit. A name containing `-` or `.` is rejected with `400 InvalidMetadata`, so `x-amz-meta-my-key` fails on an `azblob` root where it succeeds elsewhere ([#246](https://github.com/mojatter/s2/issues/246)). s2 passes names through unchanged rather than encoding them.

## Combining backends with s2env

To manage several named storages from a single JSON file, use [`s2env`](https://pkg.go.dev/github.com/mojatter/s2/s2env). Its top-level object is a map of storage name → `s2.Config`, so each entry takes the same shape as the per-backend examples above:

```json
{
  "assets": {
    "type": "osfs",
    "root": "/var/data/assets"
  },
  "tests": {
    "type": "memfs"
  },
  "uploads": {
    "type": "s3",
    "root": "uploads-bucket",
    "s3": {
      "region": "ap-northeast-1"
    }
  },
  "backups": {
    "type": "gcs",
    "root": "my-backups",
    "gcs": {
      "credentials_file": "/etc/s2/sa.json"
    }
  }
}
```

Load and access them by name:

```go
storages, err := s2env.Load(ctx, "s2.json")
if err != nil {
    panic(err)
}
assets := storages["assets"]
```

`s2env` registers all built-in backends automatically — no blank imports required.

## Cherry-picking backends with s2.LoadConfigsFile

`s2env` is convenient because it auto-registers every built-in backend, but that pulls in the AWS, GCS, and Azure SDKs as transitive dependencies. If you want to control which backends — and which SDKs — your binary depends on, use `s2.LoadConfigsFile` from the main package and blank-import only the backends you need:

```go
import (
    "github.com/mojatter/s2"
    _ "github.com/mojatter/s2/fs" // osfs + memfs only — no cloud SDKs pulled in
    _ "github.com/mojatter/s2/s3" // add only what you actually use
)

// ...
configs, err := s2.LoadConfigsFile("s2.json")
if err != nil {
    panic(err)
}
storages, err := configs.Storages(ctx)
if err != nil {
    panic(err)
}
assets := storages["assets"]
```

Any backend type referenced in the JSON that has not been blank-imported will fail at `Storages(ctx)` time.

## Backends registered outside s2

A backend in another module registers itself with `s2.RegisterNewStorageFunc` under its own `Type`, and is selected by setting `type` to it. Its settings go under `extra`, which s2 does not interpret: the backend's `NewStorageFunc` decodes `cfg.Extra` itself, and treats an empty `Extra` as no settings. `s2.NewStorage` passes a JSON `null` as an empty `Extra`.

```json
{
  "type": "example",
  "root": "my-folder",
  "extra": {"credentials_file": "/etc/example/credentials.json"}
}
```

s2-server takes `extra` from its config file or from `S2_SERVER_EXTRA`, which replaces the file's `extra` as a whole (`S2_SERVER_EXTRA=null` clears it); a value that is not valid JSON fails startup with `invalid S2_SERVER_EXTRA`.

```sh
S2_SERVER_TYPE=example S2_SERVER_EXTRA='{"credentials_file": "/etc/example/credentials.json"}' s2-server
```

An object the backend lists but cannot read as stored, such as a document that can only be exported, makes `Get` return an error wrapping `errors.ErrUnsupported`: `CopyStorage` skips it and counts it in `Unsupported`, and s2-server answers a GetObject or copy of it with `403 InvalidObjectState`, as S3 answers a GET of an archived object. HeadObject answers `200` with the object's attributes when the backend implements `s2.Stater` and reports `GLACIER`, `DEEP_ARCHIVE` or an archive status for it, the classes S3 clients treat as archived, as `s3` and `azblob` do, and a bare `403` otherwise, since a HEAD carries no body. GetObjectTagging, which reads nothing from the object, answers its empty tag set. The console's view and preview answer `403` with "object cannot be read as stored", and its meta does too unless the backend implements `s2.Stater`. The bundled backends return it for an archived object: `s3` for `GLACIER`, `DEEP_ARCHIVE` and an Intelligent-Tiering archive tier until a restore finishes, and `azblob` for the Archive tier until rehydration finishes. Both also return it from the body reads of such an object, from `OpenRange` with a length of 0, and from `Copy` with it as source, so `CopyStorage` counts it on one storage as well. `s2.Stat` returns such an object with its attributes, and `s2.StorageClassOf` reports its storage class on the object `Stat`, `Get` or `List` returns, and its restore state only on the one `Stat` or `Get` returns, since a listed `s3` object carries the class name alone; `Stat` an object to tell whether it can be read: `s3` reports the class S3 names (none for `STANDARD`), while `azblob` reports the Archive tier as `DEEP_ARCHIVE`, marking a blob that must be rehydrated before reading rather than any match in pricing or retention, and no other tier. s2-server sends the storage class and restore state as S3 does: `x-amz-storage-class` (none for `STANDARD`), `x-amz-restore` and `x-amz-archive-status` on GetObject and HeadObject, `<StorageClass>` in the body of a GetObject it answers with `InvalidObjectState` when the object reports `GLACIER`, `DEEP_ARCHIVE` or an archive status, and the class in ListObjects, `STANDARD` when the backend reports none. Through an s2-server whose HeadObject answers such an object with a bare `403`, as v0.37 does and a backend that reports none of those through `s2.Stater` still does, the `s3` backend sends one ranged GetObject after a 403 to tell `InvalidObjectState` from `AccessDenied`. Keep s2-server's own state under `.buckets/` and `.multipart/` out of any rule that archives objects: an archived `.buckets/<name>` fails every multipart request on that bucket with `500 InternalError` until it is restored or rehydrated.

s2-server compiles its backends in by import, so serving a backend from another module needs a main package of its own: a copy of [cmd/s2-server/main.go](../cmd/s2-server/main.go) that also imports the backend's package.

For example, [s2-gdrive](https://github.com/mojatter/s2-gdrive) is a Google Drive backend in its own module, with a main package of its own: `s2-gdrive server` runs s2-server on Google Drive. [s2-sql](https://github.com/mojatter/s2-sql) does the same for SQLite and PostgreSQL: `s2-sql server` runs s2-server on a SQL database.
