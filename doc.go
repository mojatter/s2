// Package s2 is a lightweight object storage abstraction with multiple
// backends and an embeddable S3-compatible server.
//
// # Overview
//
// s2 provides a single Storage interface that all backends implement, and
// a small set of value types ([Object], [Metadata], [Config]) for moving
// data through it. The same interface drives a local-filesystem backend
// (osfs), an in-memory backend (memfs), and an AWS S3 / S3-compatible
// backend (s3). Backends register themselves via blank import:
//
//	import (
//	    _ "github.com/mojatter/s2/fs" // osfs + memfs
//	    _ "github.com/mojatter/s2/s3" // AWS S3
//	)
//
//	strg, err := s2.NewStorage(ctx, s2.Config{Type: s2.TypeOSFS, Root: "/var/data"})
//
// # Errors
//
// Operations that report a missing object wrap the sentinel [ErrNotExist].
// Detect them with errors.Is:
//
//	if _, err := strg.Get(ctx, "foo.txt"); errors.Is(err, s2.ErrNotExist) {
//	    // not found
//	}
//
// [NewStorage] wraps [ErrUnknownType] when the requested backend has not
// been registered.
//
// # Concurrency
//
// All Storage implementations shipped with s2 are safe for concurrent use
// by multiple goroutines. Methods that mutate state (Put, Delete, Copy,
// ...) are independently atomic per object: a single Put is either fully
// visible to subsequent reads or not visible at all. Multiple
// concurrent Puts to the same object resolve to one of the writes — there
// is no defined ordering — but no torn writes are exposed.
//
// An Object's attribute accessors — Name, Length, LastModified, Metadata,
// ContentType and ETag, and StorageClass where the Object has one — are safe
// for concurrent use by multiple goroutines, on an Object returned by Get or
// List as much as on one you built, and Put leaves them alone. A backend that
// resolves an attribute lazily on first call must synchronize that itself;
// the fs backend reads its sidecar under a sync.Once.
// s2test.TestStorageObjectConcurrency checks this when run with -race.
//
// Open and OpenRange differ by how the Object was made. One from
// [NewObjectReader] or [NewObjectBytes] wraps a single reader and hands the
// same one to every caller, so its body can be read — and therefore stored
// with Put — only once. One from Get, List or [NewObjectFromFile] opens a new
// reader per call.
//
// Writing to the map [Object.Metadata] returns changes the in-memory Object
// and never the stored object, and must not be done while the Object is shared
// between goroutines. [WithMetadata] keeps the caller's map by reference, so
// every Object built from one map shares it — and so does the caller; pass a
// [Metadata.Clone] to hand over an independent copy. Get returns a writable map
// even for an object that carries no metadata. A List result reports whatever
// the backend holds, which may be nil: reads are safe on a nil map, writes to
// one panic.
//
// PutMetadata is NOT atomic with Put. Calling Put followed by PutMetadata
// leaves a window during which the object exists with whatever metadata
// Put itself wrote.
//
// PutMetadata takes two requests on the s3 backend, so a Put between them
// loses its Content-Type; on gcs the write is one request, which fails
// when the object changed since it was read. See each backend's
// PutMetadata.
//
// # Atomicity per backend
//
// The following table summarizes the atomicity guarantees of each
// operation across the bundled backends.
//
//	Operation             | osfs                  | memfs                 | s3
//	----------------------|-----------------------|-----------------------|-----------------------
//	Put                   | atomic (temp+rename)  | atomic                | atomic (server-side)
//	Copy                  | atomic per dst        | atomic per dst        | atomic (server-side)
//	Move (via [Move])     | atomic (rename)       | non-atomic            | non-atomic
//	Delete                | atomic                | atomic                | atomic
//	DeleteRecursive       | best-effort, partial  | best-effort, partial  | best-effort, partial
//
// "Best-effort, partial" means the operation deletes objects one at a time
// (or in pages, for s3) and may leave some objects behind on error.
//
// # Stability
//
// s2 follows semantic versioning. Until v1.0.0 the public API may change
// between minor versions; breaking changes are documented in the release
// notes. After v1.0.0, the package will only break compatibility on a
// major-version bump.
package s2
