package fs

import (
	"bytes"
	"context"
	"crypto/md5" // #nosec G501 -- MD5 is required for S3-compatible ETag
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/mojatter/s2"
	"github.com/mojatter/wfs"
	"github.com/mojatter/wfs/memfs"
	"github.com/mojatter/wfs/osfs"
)

func init() {
	s2.RegisterNewStorageFunc(s2.TypeOSFS, NewStorage)
	s2.RegisterNewStorageFunc(s2.TypeMemFS, NewStorage)
}

func NewStorage(_ context.Context, cfg s2.Config) (s2.Storage, error) {
	if cfg.Type == s2.TypeMemFS {
		return NewStorageMem(cfg), nil
	}
	if cfg.Root == "" {
		return nil, s2.ErrRequiredConfigRoot
	}
	var opts []Option
	if cfg.OSFS != nil && cfg.OSFS.ConfinedRoot {
		opts = append(opts, WithConfinedRoot())
	}
	if cfg.OSFS != nil && cfg.OSFS.NoSync {
		opts = append(opts, WithoutSync())
	}
	s := newStorageFS(cfg, osfs.DirFS(cfg.Root), opts...)
	// Fails at startup what would otherwise fail every call.
	if r, ok := s.fsys.(*rootFS); ok && r.err != nil {
		return nil, r.err
	}
	return s, nil
}

// Option configures a storage.
type Option func(*storage)

// NewStorageFS serves fs; an osfs one shares its lock with every storage on the same directory.
// cfg.Root and cfg.OSFS describe fs and are not applied; pass WithConfinedRoot or WithoutSync for those settings.
// A looping symlink is left out of listings only when fs's FileInfo is one os.SameFile recognizes, as osfs's is.
// Writing needs wfs.WriteFileFS plus wfs.RenameFS or wfs.RemoveFileFS; otherwise a write fails with wfs.ErrNotImplemented.
func NewStorageFS(cfg s2.Config, fs fs.FS, opts ...Option) s2.Storage {
	return newStorageFS(cfg, fs, opts...)
}

func newStorageFS(cfg s2.Config, fs fs.FS, opts ...Option) *storage {
	s := &storage{
		cfg:  cfg,
		fsys: fs,
		typ:  cfg.Type,
	}
	if o, ok := fs.(*osfs.OSFS); ok {
		s.lk = dirLockerFor(o.Dir)
		s.uri = fileURI(o.Dir)
	} else {
		s.lk = newNameLocker()
	}
	return s.with(opts)
}

func NewStorageMem(cfg s2.Config, opts ...Option) s2.Storage {
	s := &storage{
		cfg:  cfg,
		fsys: memfs.New(),
		typ:  s2.TypeMemFS,
		lk:   newNameLocker(),
		uri:  (&url.URL{Scheme: "mem", Host: strconv.FormatUint(memIDs.Add(1), 10), Path: "/"}).String(),
	}
	return s.with(opts)
}

// memIDs numbers the memfs storages, each its own URI host.
var memIDs atomic.Uint64

// fileURI returns the file URI of dir, as rootKey resolves it.
func fileURI(dir string) string {
	return s2.JoinURI((&url.URL{Scheme: "file", Path: "/"}).String(), filepath.ToSlash(rootKey(dir)))
}

func NewStorageDir(dir string, opts ...Option) s2.Storage {
	s := &storage{
		fsys: osfs.DirFS(dir),
		typ:  s2.TypeOSFS,
		lk:   dirLockerFor(dir),
		uri:  fileURI(dir),
	}
	return s.with(opts)
}

func (s *storage) with(opts []Option) *storage {
	for _, opt := range opts {
		opt(s)
	}
	return s
}

type storage struct {
	cfg    s2.Config
	fsys   fs.FS
	typ    s2.Type
	lk     NameLocker
	prefix string // of this storage under the lock root
	root   fs.FS  // the lock root, nil when fsys is it
	noSync bool   // set by WithoutSync
	uri    string // empty when unknown
}

// rootFS is the filesystem the storage was created on, which a Sub's prefix lies under.
func (s *storage) rootFS() fs.FS {
	if s.root != nil {
		return s.root
	}
	return s.fsys
}

func (s *storage) Type() s2.Type {
	if s.typ == "" {
		if _, ok := s.fsys.(*memfs.MemFS); ok {
			s.typ = s2.TypeMemFS
		} else {
			s.typ = s2.TypeOSFS
		}
	}
	return s.typ
}

// URI returns where s stores objects: "file:///dir/prefix/" on osfs, "mem://n/prefix/" on memfs, empty otherwise.
func (s *storage) URI() string {
	return s.uri
}

func (s *storage) Sub(ctx context.Context, prefix string) (s2.Storage, error) {
	if err := validatePrefix(prefix); err != nil {
		return nil, err
	}
	return s.sub(prefix)
}

// SubSidecar scopes strg to its root .meta, holding top-level objects' metadata files; ok is false otherwise.
//
// Deprecated: it reaches past the name contract and only an osfs or memfs
// storage itself, never a wrapper, satisfies it. Removed in v1.0.0.
func SubSidecar(strg s2.Storage) (sub s2.Storage, ok bool) {
	s, is := strg.(*storage)
	if !is {
		return nil, false
	}
	sub, err := s.sub(metaDir)
	if err != nil {
		return nil, false
	}
	return sub, true
}

// sub scopes the storage to prefix, which the caller has already vetted.
func (s *storage) sub(prefix string) (s2.Storage, error) {
	// A prefix selects rather than names, so it may be empty or end in "/";
	// io/fs.Sub takes neither.
	prefix = strings.TrimSuffix(prefix, "/")
	if prefix == "" {
		return &storage{cfg: s.cfg, fsys: s.fsys, typ: s.typ, lk: s.lk, prefix: s.prefix, root: s.root, noSync: s.noSync, uri: s.uri}, nil
	}
	sub, err := fs.Sub(s.fsys, prefix)
	if err != nil {
		return nil, fmt.Errorf("failed to sub %q: %w", prefix, err)
	}
	return &storage{
		cfg:    s.cfg,
		fsys:   sub,
		typ:    s.typ,
		lk:     s.lk,
		prefix: path.Join(s.prefix, prefix),
		root:   s.rootFS(),
		noSync: s.noSync,
		uri:    s2.JoinURI(s.uri, prefix),
	}, nil
}

// isMetaDir reports whether a directory entry is the internal metadata directory.
// metaDir holds the JSON sidecar of every object beside it.
const metaDir = ".meta"

func isMetaDir(name string) bool {
	return name == metaDir
}

// validateName is [s2.ValidateName] plus the metadata directory: ".meta/x" is the metadata file of the object "x", not an object of its own.
func validateName(name string) error {
	if err := s2.ValidateName(name); err != nil {
		return err
	}
	return rejectReserved(name)
}

// validatePrefix is [s2.ValidatePrefix] with the same exclusion.
func validatePrefix(prefix string) error {
	if err := s2.ValidatePrefix(prefix); err != nil {
		return err
	}
	return rejectReserved(prefix)
}

// rejectReserved rejects a name holding a reserved element, the metadata directory, at any depth: every directory keeps its metadata files in one, hidden from both listings.
func rejectReserved(name string) error {
	for elem := range strings.SplitSeq(name, "/") {
		if isMetaDir(elem) {
			return fmt.Errorf("%w: %s is reserved for object metadata", s2.ErrInvalidName, name)
		}
	}
	return nil
}

// defaultListLimit caps a List call when ListOptions.Limit is unset (0).
// It mirrors S3's default ListObjectsV2 page size.
const defaultListLimit = 1000

func (s *storage) List(ctx context.Context, opts s2.ListOptions) (s2.ListResult, error) {
	if err := validatePrefix(opts.Prefix); err != nil {
		return s2.ListResult{}, err
	}
	// StartAfter is a key, and every backend joins it with the storage prefix.
	if err := validatePrefix(opts.StartAfter); err != nil {
		return s2.ListResult{}, err
	}
	limit := opts.Limit
	if limit <= 0 {
		limit = defaultListLimit
	}
	// Both cursors are plain key names here, so they collapse into one
	// comparison; After wins.
	after := opts.After
	if after == "" {
		after = opts.StartAfter
	}
	if opts.Recursive {
		return s.listRecursive(opts.Prefix, after, limit)
	}
	return s.listFlat(opts.Prefix, after, limit)
}

// keyedEntry is a directory entry under its key: a directory d as "d/". A symlink's entry describes its target.
type keyedEntry struct {
	key   string
	entry fs.DirEntry
}

// keyEntries keys dir's entries, minus the metadata directory and symlinks leading nowhere or back on their path, and sorts them by key.
func (s *storage) keyEntries(dir string, entries []fs.DirEntry) ([]keyedEntry, error) {
	// ReadDir sorts by name, but "d-x" and "d.txt" sort before the prefix "d/".
	keyed := make([]keyedEntry, 0, len(entries))
	for _, entry := range entries {
		if isMetaDir(entry.Name()) {
			continue
		}
		key := entry.Name()
		if dir != "." {
			key = path.Join(dir, key)
		}
		if entry.Type()&fs.ModeSymlink != 0 {
			target, err := resolveLink(s.fsys, key)
			if err != nil {
				return nil, err
			}
			if target == nil {
				continue
			}
			// A looping link would list the same keys under ever longer prefixes, so it goes before paging, as one leading nowhere does.
			if info, _ := target.Info(); target.IsDir() && s.loops(key, info) {
				continue
			}
			entry = target
		}
		if entry.IsDir() {
			key += "/"
		}
		keyed = append(keyed, keyedEntry{key: key, entry: entry})
	}
	slices.SortFunc(keyed, func(a, b keyedEntry) int { return strings.Compare(a.key, b.key) })
	return keyed, nil
}

// resolveLink describes what the symlink name leads to; nil when it leads nowhere or to a directory that cannot be read, and an error when reaching it failed otherwise.
func resolveLink(fsys fs.FS, name string) (fs.DirEntry, error) {
	info, err := fs.Stat(fsys, name)
	if err == nil && info.IsDir() {
		// Stat passes a directory its mode keeps from being read.
		var f fs.File
		if f, err = fsys.Open(name); err == nil {
			_ = f.Close()
		}
	}
	if err != nil {
		if leadsNowhere(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to resolve link %q: %w", name, err)
	}
	return fs.FileInfoToDirEntry(info), nil
}

// leadsNowhere reports whether err says a link has no target to list, rather than that reaching one failed, as an I/O error does.
func leadsNowhere(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, fs.ErrPermission) ||
		errors.Is(err, syscall.ENOTDIR) || errors.Is(err, syscall.ELOOP)
}

// isLinkedDir reports whether name is a symlink to a directory.
func isLinkedDir(fsys fs.FS, name string) bool {
	info, err := fs.Lstat(fsys, name)
	if err != nil || info.Mode()&fs.ModeSymlink == 0 {
		return false
	}
	info, err = fs.Stat(fsys, name)
	return err == nil && info.IsDir()
}

// loops reports whether dir, a symlinked directory leading to target, leads back to a directory on its path from the lock root.
func (s *storage) loops(dir string, target fs.FileInfo) bool {
	for d := path.Dir(path.Join(s.prefix, dir)); ; d = path.Dir(d) {
		if info, err := fs.Stat(s.rootFS(), d); err == nil && os.SameFile(info, target) {
			return true
		}
		if d == "." {
			return false
		}
	}
}

// walk is fs.WalkDir entering a symlinked directory too when follow is set, unless it loops; fn sees a symlink as what it leads to and never sees one leading nowhere or, following, looping.
func (s *storage) walk(root string, follow bool, fn fs.WalkDirFunc) error {
	return fs.WalkDir(s.fsys, root, func(name string, d fs.DirEntry, err error) error {
		if err != nil || d.Type()&fs.ModeSymlink == 0 {
			return fn(name, d, err)
		}
		target, err := s.linkTarget(name, follow)
		if err != nil {
			return fn(name, d, err)
		}
		if target == nil {
			return nil
		}
		// A link's entry holds the target's FileInfo, so Info never fails; a looping one is left out before fn, as keyEntries leaves it out of List.
		if info, _ := target.Info(); follow && target.IsDir() && s.loops(name, info) {
			return nil
		}
		err = fn(name, target, nil)
		// fs.WalkDir sees the link as a file, where SkipDir would skip its siblings.
		if errors.Is(err, fs.SkipDir) || (err == nil && (!target.IsDir() || !follow)) {
			return nil
		}
		if err != nil {
			return err
		}
		// fs.WalkDir answers nil for SkipAll, so carry it out of the nested walk.
		skipAll := false
		err = s.walk(name, follow, func(sub string, d fs.DirEntry, err error) error {
			if sub == name && err == nil {
				return nil // fn has seen the link
			}
			err = fn(sub, d, err)
			skipAll = errors.Is(err, fs.SkipAll)
			return err
		})
		if skipAll {
			return fs.SkipAll
		}
		return err
	})
}

// linkTarget is what the symlink name leads to; a walk that does not follow needs no readable target, as RemoveAll removes the link alone.
// Not following, it skips a link whatever keeps it from being stat'd, so no error turns into a delete.
func (s *storage) linkTarget(name string, follow bool) (fs.DirEntry, error) {
	if follow {
		return resolveLink(s.fsys, name)
	}
	info, err := fs.Stat(s.fsys, name)
	if err != nil {
		return nil, nil
	}
	return fs.FileInfoToDirEntry(info), nil
}

// belowObject reports whether dir is an object or lies under one, which is why
// reading it failed. The walk bottoms out at the storage root.
func belowObject(fsys fs.FS, dir string) bool {
	for dir != "." {
		info, err := fs.Stat(fsys, dir)
		switch {
		case err == nil:
			return !info.IsDir()
		case errors.Is(err, fs.ErrNotExist):
			// Deleted since the read failed: nothing to select either way.
			return true
		}
		dir = path.Dir(dir)
	}
	return false
}

// noKey reports whether err, from reading under dir, means the tree holds no key there.
func (s *storage) noKey(dir string, err error) bool {
	return errors.Is(err, fs.ErrNotExist) || belowObject(s.fsys, dir)
}

// checkTree refuses a write the tree cannot hold: a key cannot be both an object and a directory, nor sit under an object. Callers hold name's lock.
func (s *storage) checkTree(name string) error {
	info, err := fs.Stat(s.fsys, name)
	switch {
	case err == nil && info.IsDir():
		return fmt.Errorf("%w: %s is a directory", s2.ErrInvalidName, name)
	case err != nil && !errors.Is(err, fs.ErrNotExist) && belowObject(s.fsys, path.Dir(name)):
		return fmt.Errorf("%w: %s lies under an object", s2.ErrInvalidName, name)
	}
	return nil
}

func (s *storage) listFlat(prefix, after string, limit int) (s2.ListResult, error) {
	// Normalize prefix into a directory path acceptable to fs.ReadDir.
	// S3 callers commonly pass a trailing slash (e.g. "dir/"), which fs.ValidPath rejects.
	dir := strings.TrimSuffix(prefix, "/")
	if dir == "" {
		dir = "."
	}
	entries, err := fs.ReadDir(s.fsys, dir)
	if err != nil {
		// A prefix that selects nothing is not an error in S3 semantics: it
		// may name no entry at all, or an object, which holds no key below it.
		if s.noKey(dir, err) {
			return s2.ListResult{}, nil
		}
		return s2.ListResult{}, fmt.Errorf("failed to read dir: %w", err)
	}
	keyed, err := s.keyEntries(dir, entries)
	if err != nil {
		return s2.ListResult{}, err
	}
	res := s2.ListResult{
		Objects:        make([]s2.Object, 0, min(len(keyed), limit)),
		CommonPrefixes: make([]string, 0),
	}
	last := ""
	// The listed directory's own marker sorts before every key in it.
	if dir != "." {
		obj, err := s.listedMarker(dir)
		if err != nil {
			return s2.ListResult{}, err
		}
		if obj != nil && obj.name > after {
			res.Objects = append(res.Objects, obj)
			last = obj.name
		}
	}
	for _, e := range keyed {
		if e.key <= after {
			continue
		}
		if len(res.Objects)+len(res.CommonPrefixes) == limit {
			res.NextAfter = last
			break
		}
		if e.entry.IsDir() {
			res.CommonPrefixes = append(res.CommonPrefixes, e.key)
		} else {
			info, err := e.entry.Info()
			if errors.Is(err, fs.ErrNotExist) {
				continue // deleted since ReadDir
			}
			if err != nil {
				return s2.ListResult{}, fmt.Errorf("failed to get info: %w", err)
			}
			res.Objects = append(res.Objects, newObjectFileInfo(s.fsys, e.key, info))
		}
		last = e.key
	}
	return res, nil
}

func (s *storage) listRecursive(prefix, after string, limit int) (s2.ListResult, error) {
	// The walk visits keys in order from the prefix's directory, so it stops at the first object past the page.
	var objs []s2.Object
	if err := s.walkKeys(path.Dir(prefix), prefix, after, limit+1, &objs); err != nil {
		return s2.ListResult{}, err
	}
	res := s2.ListResult{Objects: objs}
	if len(objs) > limit {
		res.Objects = objs[:limit]
		res.NextAfter = res.Objects[limit-1].Name()
	}
	return res, nil
}

// walkKeys appends the objects under dir past after and matching prefix to objs, in key order, until it holds n.
func (s *storage) walkKeys(dir, prefix, after string, n int, objs *[]s2.Object) error {
	entries, err := fs.ReadDir(s.fsys, dir)
	if err != nil {
		// A directory deleted since its parent was read, a missing root, or an object in the prefix's path holds nothing to list.
		if s.noKey(dir, err) {
			return nil
		}
		return err
	}
	keyed, err := s.keyEntries(dir, entries)
	if err != nil {
		return err
	}
	// dir's own marker sorts before every key in it.
	if key := dir + "/"; dir != "." && key > after && strings.HasPrefix(key, prefix) && len(*objs) < n {
		obj, err := s.listedMarker(dir)
		if err != nil {
			return err
		}
		if obj != nil {
			*objs = append(*objs, obj)
		}
	}
	for _, e := range keyed {
		if len(*objs) == n {
			return nil
		}
		if e.entry.IsDir() {
			// Every key below a directory starts with its key, so skip one the prefix or the cursor rules out.
			if !strings.HasPrefix(e.key, prefix) {
				continue
			}
			if e.key <= after && !strings.HasPrefix(after, e.key) {
				continue
			}
			if err := s.walkKeys(strings.TrimSuffix(e.key, "/"), prefix, after, n, objs); err != nil {
				return err
			}
			continue
		}
		if e.key <= after || !strings.HasPrefix(e.key, prefix) {
			continue
		}
		info, err := e.entry.Info()
		if errors.Is(err, fs.ErrNotExist) {
			continue // deleted since its directory was read
		}
		if err != nil {
			return fmt.Errorf("failed to get info: %w", err)
		}
		if info.IsDir() {
			continue
		}
		*objs = append(*objs, newObjectFileInfo(s.fsys, e.key, info))
	}
	return nil
}

var _ s2.Counter = (*storage)(nil)

// Count walks once from the prefix's directory, entering only directories that match the prefix, without the stat and sort a List page costs.
func (s *storage) Count(ctx context.Context, opts s2.CountOptions) (s2.CountResult, error) {
	prefix := opts.Prefix
	if err := validatePrefix(prefix); err != nil {
		return s2.CountResult{}, err
	}
	var res s2.CountResult
	add := func() error {
		res.Objects++
		if opts.UpTo > 0 && res.Objects > opts.UpTo {
			res.Truncated = true
			return fs.SkipAll
		}
		return nil
	}
	// Every key under prefix lies in its directory.
	root := path.Dir(prefix)
	err := s.walk(root, true, func(name string, d fs.DirEntry, err error) error {
		if err != nil {
			// A directory deleted since its parent was read, a missing root, or an object in the prefix's path holds nothing to count.
			if s.noKey(name, err) {
				return nil
			}
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		// Not the walk root, which memfs names ".meta" in a Sub of one.
		if name != root && isMetaDir(d.Name()) {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			// Enter a directory that matches the prefix.
			if name != root && !strings.HasPrefix(name, prefix) {
				return fs.SkipDir
			}
			// Its marker, if any, is a key too.
			if name == "." || !strings.HasPrefix(name+"/", prefix) {
				return nil
			}
			info, err := s.markerInfo(name)
			if info == nil || err != nil {
				return err
			}
			return add()
		}
		if !strings.HasPrefix(name, prefix) {
			return nil
		}
		return add()
	})
	if err != nil {
		return s2.CountResult{}, err
	}
	if res.Truncated {
		res.Objects = opts.UpTo
	}
	return res, nil
}

func (s *storage) Get(ctx context.Context, name string) (s2.Object, error) {
	if err := validateName(name); err != nil {
		return nil, err
	}
	// The shared lock keeps a Put from landing between the stat and the metadata read.
	var obj *object
	if err := s.slockName(ctx, name, func() (err error) {
		obj, err = s.get(name)
		return err
	}); err != nil {
		return nil, err
	}
	return obj, nil
}

func (s *storage) get(name string) (*object, error) {
	info, ok, err := s.statKey(name)
	if err != nil {
		return nil, err
	}
	if !ok || info.IsDir() {
		return nil, fmt.Errorf("%w: %s", s2.ErrNotExist, name)
	}
	obj := newObjectFileInfo(s.fsys, name, info)
	if err := obj.load(); err != nil {
		return nil, err
	}
	if obj.m.Metadata == nil {
		obj.m.Metadata = make(s2.Metadata)
	}
	return obj, nil
}

var _ s2.Opener = (*storage)(nil)

// Open implements s2.Opener: it finds name as Get does, under the same lock, and opens the body without reading the metadata file.
func (s *storage) Open(ctx context.Context, name string) (io.ReadCloser, error) {
	if err := validateName(name); err != nil {
		return nil, err
	}
	var rc io.ReadCloser
	if err := s.slockName(ctx, name, func() error {
		info, ok, err := s.statKey(name)
		if err != nil {
			return err
		}
		if !ok || info.IsDir() {
			return fmt.Errorf("%w: %s", s2.ErrNotExist, name)
		}
		rc, err = newObjectFileInfo(s.fsys, name, info).open(false)
		return err
	}); err != nil {
		return nil, err
	}
	return rc, nil
}

// Exists reports whether name is an object or a directory, or, for a name ending in "/", a stored marker.
func (s *storage) Exists(ctx context.Context, name string) (bool, error) {
	if err := validateName(name); err != nil {
		return false, err
	}
	_, ok, err := s.statKey(name)
	return ok, err
}

var _ s2.Uploader = (*storage)(nil)

func (s *storage) Put(ctx context.Context, obj s2.Object) error {
	_, err := s.Upload(ctx, obj, s2.UploadOptions{})
	return err
}

// Upload implements s2.Uploader. The ETag is the body MD5 this call computes.
func (s *storage) Upload(ctx context.Context, obj s2.Object, opts s2.UploadOptions) (s2.UploadResult, error) {
	name := obj.Name()
	if err := validateName(name); err != nil {
		return s2.UploadResult{}, err
	}
	// Before the lock, as the other backends refuse before any request.
	if err := opts.Validate(); err != nil {
		return s2.UploadResult{}, err
	}
	rc, err := obj.Open()
	if err != nil {
		return s2.UploadResult{}, err
	}
	defer func() { _ = rc.Close() }()

	// Before the lock, which a body still arriving would otherwise hold.
	if isMarker(name) {
		if err := emptyBody(name, obj.Length(), rc); err != nil {
			return s2.UploadResult{}, err
		}
	}
	var check func() error
	if opts.Conditional() {
		check = func() error { return s.checkUpload(name, opts) }
	}
	m := meta{ContentType: obj.ContentType(), Metadata: obj.Metadata()}
	etag, err := s.write(ctx, nil, name, check, func() (io.Reader, meta, error) { return rc, m, nil })
	return s2.UploadResult{ETag: etag}, err
}

// checkUpload judges opts against the object now at name. Callers hold name's lock.
func (s *storage) checkUpload(name string, opts s2.UploadOptions) error {
	obj, err := s.get(name)
	if errors.Is(err, s2.ErrNotExist) {
		return opts.Check(name, "", false)
	}
	if err != nil {
		return err
	}
	return opts.Check(name, obj.ETag(), true)
}

// write stores what open yields under name; open runs inside the first section, which also holds reads shared.
// check, when non-nil, runs in the first section and again in the one that publishes the write.
func (s *storage) write(ctx context.Context, reads []string, name string, check func() error, open func() (io.Reader, meta, error)) (string, error) {
	if check == nil {
		check = func() error { return nil }
	}
	if isMarker(name) {
		return s.writeMarker(ctx, reads, name, check, open)
	}
	if _, ok := s.fsys.(wfs.RenameFS); !ok {
		var (
			etag string
			ran  bool
		)
		err := s.lockReading(ctx, reads, []string{name}, func() error {
			if err := check(); err != nil {
				return err
			}
			src, m, err := open()
			if err != nil {
				return err
			}
			ran = true
			etag, err = s.uploadDirect(name, src, m)
			return err
		})
		// Like abandon, prune only after a write that may have made directories.
		if err != nil && ran {
			s.pruneIfEmpty(ctx, name)
		}
		return etag, err
	}
	var (
		src io.Reader
		m   meta
		p   *pending
	)
	err := s.lockReading(ctx, reads, []string{name}, func() (err error) {
		if err = check(); err != nil {
			return err
		}
		if src, m, err = open(); err != nil {
			return err
		}
		p, err = s.begin(name)
		return err
	})
	var etag string
	if err == nil {
		etag, err = p.stream(src, m)
	}
	if err == nil {
		err = s.lockNames(ctx, []string{name}, func() error {
			if err := check(); err != nil {
				return err
			}
			return s.commit(p)
		})
	}
	if err != nil {
		s.abandon(ctx, p)
		return "", err
	}
	return etag, nil
}

// uploadDirect stores name through atomicWrite's fallback for a filesystem without rename or a Move that cannot rename. Callers hold name's lock.
func (s *storage) uploadDirect(name string, src io.Reader, m meta) (string, error) {
	// Before checkTree and prepareMeta, which may create directories this filesystem cannot remove.
	if err := writable(s.fsys, name); err != nil {
		return "", err
	}
	if err := s.checkTree(name); err != nil {
		return "", err
	}
	if err := s.prepareMeta(name); err != nil {
		return "", err
	}
	h := md5.New() // #nosec G401 -- MD5 is required for S3-compatible ETag
	if err := atomicWrite(s.fsys, name, io.TeeReader(src, h), !s.noSync); err != nil {
		if errors.Is(err, errTruncated) {
			// The body is gone, so a stale metadata file must not describe it.
			s.dropMeta(name)
		}
		return "", err
	}
	m.ETag = quotedMD5(h)
	if err := saveMeta(s.fsys, name, m, !s.noSync); err != nil {
		// A stale metadata file would describe the previous body; without one the ETag falls back to the synthetic form.
		s.dropMeta(name)
		return "", err
	}
	if err := s.syncObject(name); err != nil {
		return "", err
	}
	return m.ETag, nil
}

// dropMeta removes name's metadata files, ignoring errors. Callers hold name's lock.
func (s *storage) dropMeta(name string) {
	_ = wfs.RemoveFile(s.fsys, metaPath(name))
	removeLegacyMeta(s.fsys, name)
}

// pending is what a writer's first section created; commit publishes it, abandon removes it.
type pending struct {
	name       string
	body, meta *tempFile
}

// begin vets name and creates both temp files, returning what it created even on error. Callers hold name's lock.
func (s *storage) begin(name string) (*pending, error) {
	if err := s.checkTree(name); err != nil {
		return nil, err
	}
	p := &pending{name: name}
	// prepareMeta may have made directories before failing, which abandon prunes.
	if err := s.prepareMeta(name); err != nil {
		return p, s.refused(name, err)
	}
	var err error
	if p.body, err = createTemp(s.fsys, name, !s.noSync); err != nil {
		return p, s.refused(name, err)
	}
	p.meta, err = createTemp(s.fsys, metaPath(name), !s.noSync)
	return p, err
}

// refused answers with checkTree's refusal when the tree changed under err, which stands otherwise.
func (s *storage) refused(name string, err error) error {
	if treeErr := s.checkTree(name); treeErr != nil {
		return treeErr
	}
	return err
}

// stream fills the body, then the metadata file with the body's ETag, outside the lock.
func (p *pending) stream(src io.Reader, m meta) (string, error) {
	h := md5.New() // #nosec G401 -- MD5 is required for S3-compatible ETag
	if err := p.body.write(io.TeeReader(src, h)); err != nil {
		return "", err
	}
	m.ETag = quotedMD5(h)
	data, err := encodeMeta(m)
	if err != nil {
		return "", err
	}
	return m.ETag, p.meta.write(bytes.NewReader(data))
}

// commit publishes the body, then its metadata file, and syncs their directories. Callers hold name's lock.
func (s *storage) commit(p *pending) error {
	// A directory may have taken the name since begin.
	if err := s.checkTree(p.name); err != nil {
		return err
	}
	if err := p.body.publish(); err != nil {
		return s.refused(p.name, err)
	}
	if err := p.meta.publish(); err != nil {
		// A stale metadata file would describe the previous body; dropped here, as a later section could hit another writer's.
		s.dropMeta(p.name)
		return err
	}
	removeLegacyMeta(s.fsys, p.name)
	return s.syncObject(p.name)
}

// abandon removes what p left unpublished in a section of its own; a cancelled ctx may be why the write failed.
func (s *storage) abandon(ctx context.Context, p *pending) {
	if p == nil {
		return
	}
	ctx = context.WithoutCancel(ctx)
	_ = s.lockNames(ctx, []string{p.name}, func() error {
		if p.body != nil {
			p.body.discard()
		}
		if p.meta != nil {
			p.meta.discard()
		}
		return nil
	})
	s.pruneIfEmpty(ctx, p.name)
}

// pruneIfEmpty removes the directories that removing name left empty, excluding every writer meanwhile; the removal stands either way.
func (s *storage) pruneIfEmpty(ctx context.Context, name string) {
	if !emptied(s.fsys, path.Dir(name)) {
		return
	}
	var left string
	_ = s.lockRoot(context.WithoutCancel(ctx), func() error {
		left = pruneEmptyParents(s.fsys, name)
		return nil
	})
	// Outside the lock, so writers never wait on a sync; ignored as a failed removal is, since an empty directory that comes back holds no key.
	if left != "" && !s.noSync {
		_ = syncDir(s.fsys, left)
	}
}

// emptied reports whether dir holds nothing but perhaps a .meta without its marker, without reading it whole.
func emptied(fsys fs.FS, dir string) bool {
	if dir == "." {
		return false
	}
	entries, err := readSome(fsys, dir, 2)
	if err != nil {
		return false
	}
	if len(entries) == 0 {
		return true
	}
	if len(entries) > 1 || !isMetaDir(entries[0].Name()) {
		return false
	}
	// A .meta holding dir's marker keeps dir.
	_, err = fs.Stat(fsys, metaPath(dir+"/"))
	return err != nil
}

// readSome reads up to n entries of dir.
func readSome(fsys fs.FS, dir string, n int) ([]fs.DirEntry, error) {
	f, err := fsys.Open(dir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	rd, ok := f.(fs.ReadDirFile)
	if !ok {
		return fs.ReadDir(fsys, dir)
	}
	entries, err := rd.ReadDir(n)
	if err == io.EOF {
		err = nil
	}
	return entries, err
}

// PutMetadata replaces the user metadata and keeps the ETag and content type.
func (s *storage) PutMetadata(ctx context.Context, name string, metadata s2.Metadata) error {
	if err := validateName(name); err != nil {
		return err
	}
	return s.lockNames(ctx, []string{name}, func() error {
		obj, err := s.get(name)
		if err != nil {
			return err
		}
		if err := writable(s.fsys, name); err != nil {
			return err
		}
		if err := s.prepareMeta(name); err != nil {
			return err
		}
		m := obj.m
		m.Metadata = metadata
		if err := saveMeta(s.fsys, name, m, !s.noSync); err != nil {
			return err
		}
		return s.syncObject(name)
	})
}

func (s *storage) Copy(ctx context.Context, src, dst string) error {
	for _, name := range []string{src, dst} {
		if err := validateName(name); err != nil {
			return err
		}
	}
	// The source's metadata file and body are read in one section, the source held shared; the open handle keeps that body.
	var rc io.ReadCloser
	defer func() {
		if rc != nil {
			_ = rc.Close()
		}
	}()

	_, err := s.write(ctx, []string{src}, dst, nil, func() (io.Reader, meta, error) {
		srcObj, body, err := s.openSource(src)
		if err != nil {
			return nil, meta{}, err
		}
		rc = body
		return rc, srcObj.m, nil
	})
	return err
}

// openSource gets src and opens its body, so both come from one version. Callers hold src's lock, shared or not.
func (s *storage) openSource(src string) (*object, io.ReadCloser, error) {
	srcObj, err := s.get(src)
	if err != nil {
		return nil, nil, err
	}
	rc, err := srcObj.Open()
	if err != nil {
		return nil, nil, err
	}
	return srcObj, rc, nil
}

func (s *storage) Move(ctx context.Context, src, dst string) error {
	for _, name := range []string{src, dst} {
		if err := validateName(name); err != nil {
			return err
		}
	}
	if isMarker(src) || isMarker(dst) {
		return s.moveMarker(ctx, src, dst)
	}
	// Prefer a direct rename on filesystems that support it: it's atomic and
	// avoids reading the object body twice.
	if _, ok := s.fsys.(wfs.RenameFS); ok {
		var ran bool
		err := s.lockNames(ctx, []string{src, dst}, func() error {
			err := s.rename(src, dst, &ran)
			if errors.Is(err, errCrossDevice) {
				return s.moveDirect(src, dst, &ran)
			}
			return err
		})
		if err != nil {
			if ran {
				s.pruneIfEmpty(ctx, dst)
				s.pruneIfEmpty(ctx, src)
			}
			return err
		}
		s.pruneIfEmpty(ctx, src)
		return nil
	}
	// Copy then Delete would delete a key moved onto itself (#449).
	if src == dst {
		if _, err := s.Get(ctx, src); err != nil {
			return err
		}
		return writable(s.fsys, dst)
	}
	var ran bool
	if err := s.lockNames(ctx, []string{src, dst}, func() error { return s.moveDirect(src, dst, &ran) }); err != nil {
		// Like write, prune only after a move that may have made directories.
		if ran {
			s.pruneIfEmpty(ctx, dst)
			s.pruneIfEmpty(ctx, src)
		}
		return err
	}
	s.pruneIfEmpty(ctx, src)
	return nil
}

// moveDirect copies src to dst without Rename, then removes src unless both names turned out to be one file (#456). Callers hold both names' locks.
func (s *storage) moveDirect(src, dst string, ran *bool) error {
	srcObj, body, err := s.openSource(src)
	if err != nil {
		return err
	}
	*ran = true
	// One file under both names exists before the copy and stats as src does.
	before, berr := fs.Stat(s.fsys, dst)
	if berr != nil && !s.noKey(path.Dir(dst), berr) {
		// Guessing would remove the one file both names may share.
		_ = body.Close()
		return fmt.Errorf("failed to stat %q: %w", dst, berr)
	}
	if berr == nil {
		// Both names opening one OS file need no copy, which would only rewrite it; rename(2) would leave it as is too.
		if f, ok := body.(interface{ Stat() (fs.FileInfo, error) }); ok {
			if si, err := f.Stat(); err == nil && os.SameFile(si, before) {
				_ = body.Close()
				// Refused as every write is where it could only write in place (#449).
				return writable(s.fsys, dst)
			}
		}
	}
	maybeOne := berr == nil && sameStat(before, srcObj.length, srcObj.lastModified)
	_, err = s.uploadDirect(dst, body, srcObj.m)
	// Closed before src is removed, which some filesystems refuse while it is open.
	_ = body.Close()
	if err != nil {
		return err
	}
	if maybeOne {
		// The copy rewrote that one file, so src stats as dst does; distinct files differ unless src was written in the same tick.
		si, serr := fs.Stat(s.fsys, src)
		di, derr := fs.Stat(s.fsys, dst)
		if serr != nil || derr != nil {
			// src stays: removing it could remove the one file.
			return fmt.Errorf("cannot tell whether %q and %q are one file; %q is written and %q stays: %w", src, dst, dst, src, errors.Join(serr, derr))
		}
		if sameStat(si, s2.MustUint64(di.Size()), di.ModTime()) {
			return nil
		}
	}
	// The body goes first, so a failed removal leaves src with its metadata file.
	if err := wfs.RemoveFile(s.fsys, src); err != nil {
		return fmt.Errorf("failed to delete %q: %w", src, err)
	}
	s.dropMeta(src)
	// src may have had no .meta directory, for which syncDirs climbs to src's, already synced.
	return s.syncDirs(objectDirs(src))
}

// sameStat reports whether info has the given length and modification time.
func sameStat(info fs.FileInfo, length uint64, modTime time.Time) bool {
	return s2.MustUint64(info.Size()) == length && info.ModTime().Equal(modTime)
}

// errCrossDevice is rename's answer when the body cannot be renamed across filesystems.
var errCrossDevice = errors.New("cross-device rename")

// rename moves src and its metadata file to dst, setting ran once it may have made directories or moved src. Callers hold both names' locks.
func (s *storage) rename(src, dst string, ran *bool) error {
	if _, err := s.get(src); err != nil {
		return err
	}
	if err := s.checkTree(dst); err != nil {
		return err
	}
	srcMeta, hasMeta, err := s.findMeta(src)
	if err != nil {
		return err
	}
	dstMeta := metaPath(dst)
	*ran = true
	// Create the parents first so a missing or blocked one fails before anything moves.
	if err := s.mkdirParent(dst); err != nil {
		return s.refused(dst, err)
	}
	if hasMeta {
		if err := s.prepareMeta(dst); err != nil {
			return s.refused(dst, err)
		}
	}
	if err := wfs.Rename(s.fsys, src, dst); err != nil {
		if errors.Is(err, syscall.EXDEV) {
			// Nothing moved yet, so Move can copy instead, such as into a symlinked directory on another disk (#503).
			return errCrossDevice
		}
		return s.refused(dst, fmt.Errorf("failed to rename %q to %q: %w", src, dst, err))
	}
	// Move the sidecar too; a source without one must not inherit dst's.
	metaChanged := hasMeta
	if hasMeta {
		if err := wfs.Rename(s.fsys, srcMeta, dstMeta); err != nil {
			// dst's metadata file would describe its previous body.
			s.dropMeta(dst)
			return fmt.Errorf("failed to rename metadata for %q: %w", src, err)
		}
		if srcMeta != metaPath(src) {
			pruneLegacyDirs(s.fsys, src)
		}
	} else if info, err := fs.Stat(s.fsys, dstMeta); err == nil && !info.IsDir() {
		// Only a file: a directory there is no metadata file and can stay.
		if err := wfs.RemoveFile(s.fsys, dstMeta); err != nil && !isMissingMeta(err) {
			return fmt.Errorf("failed to remove metadata for %q: %w", dst, err)
		}
		metaChanged = true
	}
	removeLegacyMeta(s.fsys, src)
	removeLegacyMeta(s.fsys, dst)
	// dst's first: should src's removal not last a crash, src comes back beside a complete dst rather than neither lasting.
	dirs := []string{path.Dir(dst)}
	if metaChanged {
		dirs = append(dirs, path.Dir(dstMeta))
	}
	dirs = append(dirs, path.Dir(src))
	// A legacy metadata file's removal is not synced, as in every write.
	if hasMeta && srcMeta == metaPath(src) {
		dirs = append(dirs, path.Dir(srcMeta))
	}
	return s.syncDirs(dirs)
}

// prepareMeta makes room for name's metadata file before its body is written, so a blocked one leaves the object untouched. Callers hold name's lock.
func (s *storage) prepareMeta(name string) error {
	p := metaPath(name)
	if info, err := fs.Stat(s.fsys, path.Dir(p)); err == nil && !info.IsDir() {
		return fmt.Errorf("%w: %q needs %s as a directory, but it is a file, a key stored before v0.18.1; remove it to write this object", ErrMetaBlocked, name, path.Dir(p))
	}
	if err := s.mkdirParent(p); err != nil {
		return err
	}
	// A leftover directory of empty ones gives way; one holding files s2 keeps blocks.
	if info, err := fs.Stat(s.fsys, p); err == nil && info.IsDir() && removeEmptyTree(s.fsys, p) != nil {
		return fmt.Errorf("%w: %q needs %s, a directory an older s2 left; remove it to write this object", ErrMetaBlocked, name, p)
	}
	return nil
}

// removeEmptyTree removes dir and the empty directories under it, deepest first; a file anywhere keeps it, another remover's work counts as done.
func removeEmptyTree(fsys fs.FS, dir string) error {
	entries, err := fs.ReadDir(fsys, dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !e.IsDir() {
			return fs.ErrExist
		}
		if err := removeEmptyTree(fsys, path.Join(dir, e.Name())); err != nil {
			return err
		}
	}
	if err := wfs.RemoveFile(fsys, dir); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// findMeta locates name's metadata file, falling back to the legacy location as loadMeta does.
func (s *storage) findMeta(name string) (string, bool, error) {
	f, p, err := openMeta(s.fsys, name)
	if isMissingMeta(err) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("failed to open metadata for %q: %w", name, err)
	}
	_ = f.Close()
	return p, true, nil
}

// mkdirParent creates name's parent directory for a write, syncing the directories it created as makeParent does. Callers hold name's lock.
func (s *storage) mkdirParent(name string) error {
	return s.makeParent(name, true)
}

// makeParent creates name's parent directory, which Rename does not; with sync, it syncs the parent of each directory it created, up to the root the storage was created on.
// A writer finding a directory another is creating, or left unsynced when killed, failing to sync or created by a WithoutSync storage, syncs nothing for it, so its write may be acknowledged before that directory lasts a crash.
func (s *storage) makeParent(name string, sync bool) error {
	dir := path.Dir(name)
	// Skip MkdirAll when the parent exists so a RenameFS without WriteFileFS still moves.
	if info, err := fs.Stat(s.fsys, dir); err == nil && info.IsDir() {
		return nil
	}
	// Walked on the root, so a Sub's own directory, such as a new bucket's, lasts too.
	root := s.rootFS()
	var missing []string
	if sync && !s.noSync {
		for d := path.Join(s.prefix, dir); d != "."; d = path.Dir(d) {
			if _, err := fs.Stat(root, d); err == nil {
				break
			}
			missing = append(missing, d)
		}
	}
	if err := wfs.MkdirAll(s.fsys, dir, fs.ModePerm); err != nil {
		return fmt.Errorf("failed to create directory for %q: %w", name, err)
	}
	for _, d := range missing {
		if err := syncDir(root, path.Dir(d)); err != nil {
			return err
		}
	}
	return nil
}

func (s *storage) Delete(ctx context.Context, name string) error {
	if err := validateName(name); err != nil {
		return err
	}
	var deleted bool
	err := s.lockNames(ctx, []string{name}, func() error {
		var changed []string
		if err := s.delete(name, &changed); err != nil {
			return err
		}
		deleted = true
		return s.syncDirs(changed)
	})
	// A failed sync leaves name deleted, which may have emptied its directory; a failed delete, or a lock never taken, changed nothing.
	if deleted {
		s.pruneIfEmpty(ctx, name)
	}
	return err
}

// delete removes name's metadata files, then its body, adding the directories it changed to changed; a directory is a prefix, not a key, and stays. Callers hold name's lock.
func (s *storage) delete(name string, changed *[]string) error {
	if isMarker(name) {
		return s.deleteMarker(name, changed)
	}
	s.dropMeta(name)
	info, err := fs.Stat(s.fsys, name)
	switch {
	case err != nil && s.noKey(path.Dir(name), err):
		return nil
	case err != nil:
		return fmt.Errorf("failed to stat %q: %w", name, err)
	case info.IsDir():
		return nil
	}
	if err := wfs.RemoveFile(s.fsys, name); err != nil {
		return fmt.Errorf("failed to delete %q: %w", name, err)
	}
	// Skipped after a key of the same directory, so a walk adds each directory about once, not each key.
	dirs := objectDirs(name)
	if n := len(*changed); n < 2 || (*changed)[n-2] != dirs[0] || (*changed)[n-1] != dirs[1] {
		*changed = append(*changed, dirs...)
	}
	return nil
}

func (s *storage) DeleteRecursive(ctx context.Context, prefix string) error {
	if err := validatePrefix(prefix); err != nil {
		return err
	}
	dirName := strings.TrimSuffix(prefix, "/")
	// Every key under prefix lies in its directory, as in Count.
	root := path.Dir(prefix)
	if root == dirName && isLinkedDir(s.fsys, root) {
		// Named as the prefix, a symlinked directory goes as rm -r takes it: the link alone, its target untouched.
		removed := false
		var left string
		err := s.lockRoot(ctx, func() error {
			// What replaced the link meanwhile is deleted below as any directory, or left as an object the prefix does not select.
			if !isLinkedDir(s.fsys, root) {
				return nil
			}
			// A concurrent delete may have removed it already.
			if err := wfs.RemoveFile(s.fsys, root); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return fmt.Errorf("failed to remove link %q: %w", root, err)
			}
			removed = true
			left = pruneEmptyParents(s.fsys, dirName)
			return nil
		})
		if err != nil {
			return err
		}
		if removed {
			dirs := []string{path.Dir(root)}
			if left != "" {
				dirs = append(dirs, left)
			}
			return s.syncChanged(dirs)
		}
	}
	var dirs, changed []string
	// A symlinked directory met on the way is removed as a link, never walked, so a delete reaches no further than its prefix names.
	err := s.walk(root, false, func(name string, d fs.DirEntry, err error) error {
		// A nil entry means the root could not be stat'd; a missing one, or one in an object's path, is a no-op.
		if d == nil {
			if s.noKey(name, err) {
				return nil
			}
			return err
		}
		// A .meta holds metadata files at any depth, so it goes with its directory, never by a prefix like ".met".
		// By base name, as SkipDir on a file skips its siblings; not the walk root, which memfs names ".meta" in a Sub of one.
		if d.IsDir() && name != root && isMetaDir(d.Name()) {
			if prefix == "" || strings.HasPrefix(path.Dir(name)+"/", prefix) {
				dirs = append(dirs, name)
			}
			return fs.SkipDir
		}
		// Every key below a directory starts with its key, so skip one the prefix rules out, as Count does.
		if d.IsDir() && name != root && !strings.HasPrefix(name, prefix) {
			return fs.SkipDir
		}
		if prefix != "" && !strings.HasPrefix(name, prefix) && (name != dirName || !d.IsDir()) {
			return nil
		}
		if d.IsDir() {
			dirs = append(dirs, name)
			return nil
		}
		// These names came from the walk, so they are whatever the filesystem
		// already holds; validating them here would leave the rest behind.
		return s.lockNames(ctx, []string{name}, func() error { return s.delete(name, &changed) })
	})
	// A failed run still syncs what it deleted, first, so that never waits on the prune's root lock.
	fail := func(err error) error {
		_ = s.syncChanged(changed)
		s.pruneEmptied(ctx, dirs, dirName)
		return err
	}
	if err != nil {
		return fail(err)
	}
	// Deepest first, one exclusive section each, so writers are never held for the whole run.
	for _, dir := range slices.Backward(dirs) {
		if err := s.lockRoot(ctx, func() error { return s.removeDir(dir, prefix, &changed) }); err != nil {
			return fail(err)
		}
	}
	err = s.lockRoot(ctx, func() error {
		if left := pruneEmptyParents(s.fsys, dirName); left != "" {
			// Counted, unlike pruneIfEmpty's: the keys' own directories are gone by now, so this sync is what makes their deletion last.
			changed = append(changed, left)
		}
		return nil
	})
	if err != nil {
		return fail(err)
	}
	// Once at the end, so a directory is synced once however many keys it held.
	return s.syncChanged(changed)
}

// syncChanged syncs dirs on the root, so a Sub whose own directory a run removed syncs what held it.
func (s *storage) syncChanged(dirs []string) error {
	if s.noSync {
		return nil
	}
	root := make([]string, len(dirs))
	for i, dir := range dirs {
		root[i] = path.Join(s.prefix, dir)
	}
	return syncDirs(s.rootFS(), root)
}

// pruneEmptied removes the directories left empty inside a failed run's prefix; the prefix's own stays until a run succeeds.
func (s *storage) pruneEmptied(ctx context.Context, dirs []string, dirName string) {
	if !slices.ContainsFunc(dirs, func(dir string) bool { return dir != dirName && emptied(s.fsys, dir) }) {
		return
	}
	_ = s.lockRoot(context.WithoutCancel(ctx), func() error {
		for _, dir := range slices.Backward(dirs) {
			if dir != dirName {
				pruneEmptyDir(s.fsys, dir)
			}
		}
		return nil
	})
}

// removeDir removes dir as the walk saw it, which may be gone or an object by now, adding the directories it changed to changed. Callers hold the root exclusively.
func (s *storage) removeDir(dir, prefix string, changed *[]string) error {
	// A symlink goes as a link whatever its target's state, since a delete of the target first leaves it dangling.
	if li, err := fs.Lstat(s.fsys, dir); err == nil && li.Mode()&fs.ModeSymlink != 0 && strings.HasPrefix(dir, prefix) {
		if err := wfs.RemoveFile(s.fsys, dir); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("failed to remove link %q: %w", dir, err)
		}
		*changed = append(*changed, path.Dir(dir))
		return nil
	}
	info, err := fs.Stat(s.fsys, dir)
	switch {
	case isMissingMeta(err):
		return nil
	case err != nil:
		return fmt.Errorf("failed to stat %q: %w", dir, err)
	case !info.IsDir():
		if !strings.HasPrefix(dir, prefix) {
			return nil // the prefix's own name, now an object, which a prefix ending in "/" does not select
		}
		return s.delete(dir, changed)
	}
	if err := wfs.RemoveAll(s.fsys, dir); err != nil {
		return fmt.Errorf("failed to remove dir %q: %w", dir, err)
	}
	*changed = append(*changed, path.Dir(dir))
	return nil
}

// SignedURL joins Config.SignedURL with the name; nothing is signed and TTL is ignored.
func (s *storage) SignedURL(_ context.Context, opts s2.SignedURLOptions) (string, error) {
	if err := validateName(opts.Name); err != nil {
		return "", err
	}
	if opts.Method != "" && opts.Method != s2.SignedURLGet {
		return "", fmt.Errorf("fs storage: unsupported signed URL method %q", opts.Method)
	}
	// Only existence matters here, so the unlocked get serves.
	if _, err := s.get(opts.Name); err != nil {
		return "", err
	}
	// JoinPath reads its elements as escaped, so a "%" in the name must be escaped first.
	segs := strings.Split(opts.Name, "/")
	for i, seg := range segs {
		segs[i] = url.PathEscape(seg)
	}
	return url.JoinPath(s.cfg.SignedURL, strings.Join(segs, "/"))
}
