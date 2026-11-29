package s2test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mojatter/s2"
	_ "github.com/mojatter/s2/fs" // registers memfs
)

// etagStorage wraps a real Storage and replaces the ETag every Object reports,
// standing in for a backend whose ETag is not the body MD5. etag is evaluated
// on each ETag() call, like a real Object that reads its body on demand.
type etagStorage struct {
	s2.Storage
	etag func(obj s2.Object, gen int) string
	gen  int // bumped by PutMetadata, for a backend that rotates the ETag
}

func (s *etagStorage) Get(ctx context.Context, name string) (s2.Object, error) {
	obj, err := s.Storage.Get(ctx, name)
	if err != nil {
		return nil, err
	}
	return etagObject{obj, s}, nil
}

func (s *etagStorage) List(ctx context.Context, opts s2.ListOptions) (s2.ListResult, error) {
	res, err := s.Storage.List(ctx, opts)
	if err != nil {
		return res, err
	}
	for i, obj := range res.Objects {
		res.Objects[i] = etagObject{obj, s}
	}
	return res, nil
}

func (s *etagStorage) PutMetadata(ctx context.Context, name string, md s2.Metadata) error {
	s.gen++
	return s.Storage.PutMetadata(ctx, name, md)
}

type etagObject struct {
	s2.Object
	strg *etagStorage
}

func (o etagObject) ETag() string { return o.strg.etag(o.Object, o.strg.gen) }

// opaqueETag derives the ETag from the body, as a real opaque ETag does, but
// not as its MD5.
func opaqueETag(obj s2.Object, _ int) string {
	rc, err := obj.Open()
	if err != nil {
		return ""
	}
	defer func() { _ = rc.Close() }()

	h := sha256.New()
	if _, err := io.Copy(h, rc); err != nil {
		return ""
	}
	return `"opaque-` + hex.EncodeToString(h.Sum(nil)) + `"`
}

// constantETag answers one value for every object. It is quoted, non-empty and
// consistent between Get and List, so only the overwrite check rejects it.
func constantETag(s2.Object, int) string { return `"constant"` }

func emptyETag(s2.Object, int) string { return "" }

// quotedEmptyETag is syntactically a quoted tag with nothing in it.
func quotedEmptyETag(s2.Object, int) string { return `""` }

// unquotedETag reaches the client verbatim in the ETag header, where it is not
// a valid RFC 7232 entity tag.
func unquotedETag(obj s2.Object, gen int) string {
	return strings.Trim(opaqueETag(obj, gen), `"`)
}

// innerQuoteETag is quoted at both ends but carries a DQUOTE inside, which
// etagc excludes; a client truncates it there.
func innerQuoteETag(obj s2.Object, gen int) string {
	return `"a"` + strings.Trim(opaqueETag(obj, gen), `"`) + `"`
}

// rotatingETag mints a new ETag on each PutMetadata, as azblob's SetMetadata
// and s3's self-CopyObject do, and reports the backend's own until the first.
func rotatingETag(obj s2.Object, gen int) string {
	if gen == 0 {
		return obj.ETag()
	}
	return `"gen-` + strconv.Itoa(gen) + "-" + obj.Name() + `"`
}

func newMemFS(t *testing.T) s2.Storage {
	t.Helper()
	strg, err := s2.NewStorage(t.Context(), s2.Config{Type: s2.TypeMemFS})
	if err != nil {
		t.Fatal(err)
	}
	return strg
}

func newETagFS(t *testing.T, etag func(s2.Object, int) string) s2.Storage {
	t.Helper()
	return &etagStorage{Storage: newMemFS(t), etag: etag}
}

func TestWithOpaqueETag(t *testing.T) {
	testCases := []struct {
		caseName string
		run      func(ctx context.Context, strg s2.Storage, opts ...Option) error
	}{
		{caseName: "TestStorageGetPut", run: TestStorageGetPut},
		{caseName: "TestStoragePutMetadata", run: TestStoragePutMetadata},
	}
	for _, tc := range testCases {
		t.Run(tc.caseName, func(t *testing.T) {
			ctx := t.Context()
			if err := tc.run(ctx, newMemFS(t)); err != nil {
				t.Errorf("a body-MD5 backend must pass without options: %v", err)
			}
			if err := tc.run(ctx, newETagFS(t, opaqueETag)); err == nil {
				t.Error("an opaque-ETag backend must fail without WithOpaqueETag")
			}
			if err := tc.run(ctx, newETagFS(t, opaqueETag), WithOpaqueETag()); err != nil {
				t.Errorf("WithOpaqueETag: %v", err)
			}
		})
	}
}

// WithOpaqueETag relaxes the ETag's form, not the guarantee that there is one.
func TestWithOpaqueETagRejects(t *testing.T) {
	type rejectCase struct {
		caseName string
		run      func(ctx context.Context, strg s2.Storage, opts ...Option) error
		etag     func(s2.Object, int) string
		wantErr  string
	}

	// The form assertions both helpers share.
	formCases := []rejectCase{
		{caseName: "empty", etag: emptyETag, wantErr: "ETag() is empty"},
		{caseName: "quoted but empty", etag: quotedEmptyETag, wantErr: "want a non-empty quoted entity tag"},
		{caseName: "unquoted", etag: unquotedETag, wantErr: "want a non-empty quoted entity tag"},
		{caseName: "quote inside", etag: innerQuoteETag, wantErr: "want no quote inside the entity tag"},
	}
	helpers := []rejectCase{
		{caseName: "TestStorageGetPut", run: TestStorageGetPut},
		{caseName: "TestStoragePutMetadata", run: TestStoragePutMetadata},
	}

	// Only TestStorageGetPut overwrites an existing key.
	testCases := []rejectCase{
		{
			caseName: "TestStorageGetPut/one value for every object",
			run:      TestStorageGetPut,
			etag:     constantETag,
			wantErr:  "after overwriting with a different body",
		},
	}
	for _, h := range helpers {
		for _, f := range formCases {
			testCases = append(testCases, rejectCase{h.caseName + "/" + f.caseName, h.run, f.etag, f.wantErr})
		}
	}

	for _, tc := range testCases {
		t.Run(tc.caseName, func(t *testing.T) {
			err := tc.run(t.Context(), newETagFS(t, tc.etag), WithOpaqueETag())
			if err == nil {
				t.Fatal("WithOpaqueETag must not accept this backend")
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("want an error containing %q, got: %v", tc.wantErr, err)
			}
		})
	}
}

func TestWithOpaqueETagAllowsRotationOnPutMetadata(t *testing.T) {
	if err := TestStoragePutMetadata(t.Context(), newETagFS(t, rotatingETag), WithOpaqueETag()); err != nil {
		t.Errorf("PutMetadata may rotate an opaque ETag: %v", err)
	}
	err := TestStoragePutMetadata(t.Context(), newETagFS(t, rotatingETag))
	if err == nil {
		t.Fatal("a rotated ETag must fail without WithOpaqueETag")
	}
	if !strings.Contains(err.Error(), "after PutMetadata") {
		t.Errorf("want the stability error, got: %v", err)
	}
}

// failedPutStorage reads a Put's body itself and hands a failed one to onFail, standing in for a backend that is not atomic per object.
type failedPutStorage struct {
	s2.Storage
	onFail func(ctx context.Context, strg s2.Storage, name string, read []byte, err error) error
}

func (s *failedPutStorage) Put(ctx context.Context, obj s2.Object) error {
	rc, err := obj.Open()
	if err != nil {
		return err
	}
	defer func() { _ = rc.Close() }()

	b, err := io.ReadAll(rc)
	if err != nil {
		return s.onFail(ctx, s.Storage, obj.Name(), b, err)
	}
	return s.Storage.Put(ctx, s2.NewObjectBytes(obj.Name(), b, s2.WithContentType(obj.ContentType()), s2.WithMetadata(obj.Metadata())))
}

func TestStorageGetPutRejectsAFailedPut(t *testing.T) {
	testCases := []struct {
		caseName string
		onFail   func(ctx context.Context, strg s2.Storage, name string, read []byte, err error) error
		wantErr  string
	}{
		{
			caseName: "stores the bytes read",
			onFail: func(ctx context.Context, strg s2.Storage, name string, read []byte, err error) error {
				return errors.Join(err, strg.Put(ctx, s2.NewObjectBytes(name, read)))
			},
			wantErr: `after a failed Put = "part"`,
		},
		{
			caseName: "removes the existing object",
			onFail: func(ctx context.Context, strg s2.Storage, name string, read []byte, err error) error {
				return errors.Join(err, strg.Delete(ctx, name))
			},
			wantErr: "after a failed Put: s2: object not exist",
		},
		{
			caseName: "drops the metadata",
			onFail: func(ctx context.Context, strg s2.Storage, name string, read []byte, err error) error {
				obj, gerr := strg.Get(ctx, name)
				if gerr != nil {
					return err
				}
				prev, gerr := readBody(obj)
				if gerr != nil {
					return err
				}
				return errors.Join(err, strg.Put(ctx, s2.NewObjectBytes(name, []byte(prev))))
			},
			wantErr: "ContentType() after a failed Put",
		},
		{
			caseName: "drops the body's error",
			onFail: func(ctx context.Context, strg s2.Storage, name string, read []byte, err error) error {
				return errors.New("failed")
			},
			wantErr: "want an error wrapping the body's",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.caseName, func(t *testing.T) {
			err := TestStorageGetPut(t.Context(), &failedPutStorage{Storage: newMemFS(t), onFail: tc.onFail})
			if err == nil {
				t.Fatal("a Put that is not atomic per object must fail")
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("want an error containing %q, got: %v", tc.wantErr, err)
			}
		})
	}
}

// cyclingStorage ignores After and hands out a fresh token on every page, so a walk by NextAfter never ends on its own.
// With emptyTail, a page resumed by a token is empty instead. A prefixed List passes through uncounted.
type cyclingStorage struct {
	s2.Storage
	emptyTail bool
	calls     int
}

func (s *cyclingStorage) List(ctx context.Context, opts s2.ListOptions) (s2.ListResult, error) {
	if opts.Prefix != "" {
		return s.Storage.List(ctx, opts)
	}
	s.calls++
	next := "token" + strconv.Itoa(s.calls)
	if s.emptyTail && opts.After != "" {
		return s2.ListResult{NextAfter: next}, nil
	}
	opts.After = ""
	res, err := s.Storage.List(ctx, opts)
	res.NextAfter = next
	return res, err
}

func TestStorageListStopsOnCyclingTokens(t *testing.T) {
	testCases := []struct {
		caseName  string
		names     []string
		expected  []string
		emptyTail bool
		wantErr   string
	}{
		{caseName: "an object repeats", names: []string{"a.txt"}, expected: []string{"a.txt"}, wantErr: "more objects than the 1 expected"},
		{caseName: "a prefix repeats", names: []string{"d/x"}, wantErr: `repeated prefix "d/"`},
		{caseName: "an empty page follows a token", names: []string{"a.txt"}, expected: []string{"a.txt"}, emptyTail: true, wantErr: `NextAfter "token2" was followed by no entry`},
	}
	for _, tc := range testCases {
		t.Run(tc.caseName, func(t *testing.T) {
			ctx := t.Context()
			strg := &cyclingStorage{Storage: newMemFS(t), emptyTail: tc.emptyTail}
			for _, name := range tc.names {
				if err := strg.Put(ctx, s2.NewObjectBytes(name, []byte("x"))); err != nil {
					t.Fatal(err)
				}
			}
			err := TestStorageList(ctx, strg, "", tc.expected...)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("want an error containing %q, got: %v", tc.wantErr, err)
			}
			if err != nil && strings.Contains(err.Error(), "does not advance") {
				t.Errorf("an advancing token reported as stuck: %v", err)
			}
			if strg.calls > 3 {
				t.Errorf("List called %d times; the walk must stop at the repeat", strg.calls)
			}
		})
	}
}

// objectPrefixStorage misanswers a non-recursive List whose prefix names an object: with an error, a token or that object.
// dirs are added to the first page of the root, as if those directories existed.
type objectPrefixStorage struct {
	s2.Storage
	fails bool
	next  string
	dirs  []string
}

func (s *objectPrefixStorage) List(ctx context.Context, opts s2.ListOptions) (s2.ListResult, error) {
	name := strings.TrimSuffix(opts.Prefix, "/")
	if name == "" && opts.Limit == 0 && opts.StartAfter == "" {
		res, err := s.Storage.List(ctx, opts)
		res.CommonPrefixes = append(res.CommonPrefixes, s.dirs...)
		return res, err
	}
	if name == "" || opts.Recursive {
		return s.Storage.List(ctx, opts)
	}
	if ok, err := s.Exists(ctx, name); err != nil || !ok {
		return s.Storage.List(ctx, opts)
	}
	if s.fails {
		return s2.ListResult{}, errors.New("not a directory")
	}
	if s.next != "" {
		return s2.ListResult{NextAfter: s.next}, nil
	}
	obj, err := s.Get(ctx, name)
	return s2.ListResult{Objects: []s2.Object{obj}}, err
}

func TestStorageListObjectPrefix(t *testing.T) {
	testCases := []struct {
		caseName string
		fails    bool
		next     string
		dirs     []string
		wantErrs []string
		notWant  string
	}{
		{caseName: "an error", fails: true, wantErrs: []string{
			`List(prefix="a.txt") naming an object failed: not a directory`,
			`List(prefix="a.txt/") naming an object failed: not a directory`,
		}},
		{caseName: "the object", wantErrs: []string{
			`List(prefix="a.txt") naming an object returned 1 entries, expected none`,
			`List(prefix="a.txt/") naming an object returned 1 entries, expected none`,
		}},
		{caseName: "a token", next: "tok", wantErrs: []string{
			`List(prefix="a.txt") naming an object returned an empty page with NextAfter "tok"`,
			`List(prefix="a.txt/") naming an object returned an empty page with NextAfter "tok"`,
		}},
		{caseName: "a directory too", fails: true, dirs: []string{"a.txt/"}, wantErrs: []string{
			`List(prefix="b.txt") naming an object failed: not a directory`,
			`List(prefix="b.txt/") naming an object failed: not a directory`,
		}, notWant: `prefix="a.txt`},
		{caseName: "every name a directory", fails: true, dirs: []string{"a.txt/", "b.txt/"}},
	}
	for _, tc := range testCases {
		t.Run(tc.caseName, func(t *testing.T) {
			ctx := t.Context()
			strg := &objectPrefixStorage{Storage: newMemFS(t), fails: tc.fails, next: tc.next, dirs: tc.dirs}
			for _, name := range []string{"a.txt", "b.txt"} {
				if err := strg.Put(ctx, s2.NewObjectBytes(name, []byte("x"))); err != nil {
					t.Fatal(err)
				}
			}
			err := TestStorageList(ctx, strg, "", "a.txt", "b.txt")
			if len(tc.wantErrs) == 0 {
				if err != nil {
					t.Fatalf("no name left to probe, got: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("a misanswered prefix naming an object must fail")
			}
			for _, want := range tc.wantErrs {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("want an error containing %q, got: %v", want, err)
				}
			}
			if tc.notWant != "" && strings.Contains(err.Error(), tc.notWant) {
				t.Errorf("want no error containing %q, got: %v", tc.notWant, err)
			}
		})
	}
}

// partialConditionStorage holds one condition but answers ErrUnsupported to refuses, writing anyway when writes is set.
type partialConditionStorage struct {
	s2.Storage
	refuses string // "IfMatch" or "IfNoneMatch"
	writes  bool
}

func (s *partialConditionStorage) Upload(ctx context.Context, obj s2.Object, opts s2.UploadOptions) (s2.UploadResult, error) {
	refused := s.refuses == "IfMatch" && opts.IfMatch != "" || s.refuses == "IfNoneMatch" && opts.IfNoneMatch != ""
	if !refused {
		return s2.Upload(ctx, s.Storage, obj, opts)
	}
	if s.writes {
		if err := s.Put(ctx, obj); err != nil {
			return s2.UploadResult{}, err
		}
	}
	return s2.UploadResult{}, fmt.Errorf("partial: %s: %w", s.refuses, errors.ErrUnsupported)
}

func TestStorageUploadConditionsPartialSupport(t *testing.T) {
	testCases := []struct {
		caseName string
		refuses  string
		writes   bool
		wantErr  string
	}{
		{caseName: "refuses IfMatch only", refuses: "IfMatch"},
		{caseName: "refuses IfMatch but writes", refuses: "IfMatch", writes: true, wantErr: "holds"},
		{caseName: "refuses IfNoneMatch only", refuses: "IfNoneMatch"},
		{caseName: "refuses IfNoneMatch but writes over an object", refuses: "IfNoneMatch", writes: true, wantErr: "holds"},
		{caseName: "refuses IfNoneMatch but writes over no object", refuses: "IfNoneMatch", writes: true, wantErr: "exists after an unsupported Upload"},
	}
	for _, tc := range testCases {
		t.Run(tc.caseName, func(t *testing.T) {
			err := TestStorageUploadConditions(t.Context(), &partialConditionStorage{Storage: newMemFS(t), refuses: tc.refuses, writes: tc.writes})
			if tc.wantErr == "" {
				if err != nil {
					t.Errorf("want no error, got: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("want an error containing %q, got: %v", tc.wantErr, err)
			}
		})
	}
}

// subStorage answers Sub with view applied to the parent's own Sub.
type subStorage struct {
	s2.Storage
	view func(s2.Storage) s2.Storage
	uri  string // overrides the root's URI when set
}

func (s *subStorage) URI() string {
	if s.uri != "" {
		return s.uri
	}
	return s.Storage.URI()
}

func (s *subStorage) Sub(ctx context.Context, prefix string) (s2.Storage, error) {
	sub, err := s.Storage.Sub(ctx, prefix)
	if err != nil {
		return nil, err
	}
	return s.view(sub), nil
}

// driftView answers Get with its own ETag, or with no Content-Type and metadata, List with listETag, Delete without deleting when noDelete is set, and URI with uri.
type driftView struct {
	s2.Storage
	etag     string
	dropMeta bool
	listETag string
	noDelete bool
	uri      string
}

func (s *driftView) URI() string {
	if s.uri != "" {
		return s.uri
	}
	return s.Storage.URI()
}

func (s *driftView) List(ctx context.Context, opts s2.ListOptions) (s2.ListResult, error) {
	res, err := s.Storage.List(ctx, opts)
	if err != nil || s.listETag == "" {
		return res, err
	}
	for i, o := range res.Objects {
		res.Objects[i] = driftObject{Object: o, view: &driftView{etag: s.listETag}}
	}
	return res, nil
}

func (s *driftView) Delete(ctx context.Context, name string) error {
	if s.noDelete {
		return nil
	}
	return s.Storage.Delete(ctx, name)
}

func (s *driftView) Get(ctx context.Context, name string) (s2.Object, error) {
	obj, err := s.Storage.Get(ctx, name)
	if err != nil {
		return nil, err
	}
	return driftObject{Object: obj, view: s}, nil
}

type driftObject struct {
	s2.Object
	view *driftView
}

func (o driftObject) ETag() string {
	if o.view.etag != "" {
		return o.view.etag
	}
	return o.Object.ETag()
}

func (o driftObject) ContentType() string {
	if o.view.dropMeta {
		return ""
	}
	return o.Object.ContentType()
}

func (o driftObject) Metadata() s2.Metadata {
	if o.view.dropMeta {
		return s2.Metadata{}
	}
	return o.Object.Metadata()
}

func TestStorageSubConsistencyRejects(t *testing.T) {
	testCases := []struct {
		caseName string
		view     func(t *testing.T) func(s2.Storage) s2.Storage
		rootURI  string
		wantErrs []string
	}{
		{caseName: "a view", view: func(*testing.T) func(s2.Storage) s2.Storage { return func(sub s2.Storage) s2.Storage { return sub } }},
		{caseName: "a copy", view: func(t *testing.T) func(s2.Storage) s2.Storage {
			cp := newMemFS(t)
			return func(s2.Storage) s2.Storage { return cp }
		}, wantErrs: []string{`Put: Sub("s2test-sub").Get("a.txt") failed`, `Put: root.Get("s2test-sub/b.txt") failed`}},
		{caseName: "another ETag", view: func(*testing.T) func(s2.Storage) s2.Storage {
			return func(sub s2.Storage) s2.Storage { return &driftView{Storage: sub, etag: `"other"`} }
		}, wantErrs: []string{`Put: Sub("s2test-sub").Get("a.txt").ETag() = "\"other\""`, `PutMetadata: root.Get("s2test-sub/a.txt").ETag()`}},
		{caseName: "no metadata", view: func(*testing.T) func(s2.Storage) s2.Storage {
			return func(sub s2.Storage) s2.Storage { return &driftView{Storage: sub, dropMeta: true} }
		}, wantErrs: []string{`Sub("s2test-sub").Get("a.txt").ContentType() = ""`, `Sub("s2test-sub").Get("a.txt").Metadata() = map[]`}},
		{caseName: "another ETag in List", view: func(*testing.T) func(s2.Storage) s2.Storage {
			return func(sub s2.Storage) s2.Storage { return &driftView{Storage: sub, listETag: `"other"`} }
		}, wantErrs: []string{`List: root answers ETag`}},
		{caseName: "a URI not extending the parent's", view: func(*testing.T) func(s2.Storage) s2.Storage {
			return func(sub s2.Storage) s2.Storage { return &driftView{Storage: sub, uri: "mem://elsewhere/"} }
		}, wantErrs: []string{`Sub("s2test-sub").URI() = "mem://elsewhere/" under root URI`}},
		{caseName: "a root URI without a trailing slash", view: func(*testing.T) func(s2.Storage) s2.Storage {
			return func(sub s2.Storage) s2.Storage { return sub }
		}, rootURI: "mem://x", wantErrs: []string{`URI() = "mem://x", want a trailing "/"`}},
		{caseName: "Delete does nothing", view: func(*testing.T) func(s2.Storage) s2.Storage {
			return func(sub s2.Storage) s2.Storage { return &driftView{Storage: sub, noDelete: true} }
		}, wantErrs: []string{`root.Exists("s2test-sub/a.txt") after Sub("s2test-sub").Delete = true`}},
	}
	for _, tc := range testCases {
		t.Run(tc.caseName, func(t *testing.T) {
			err := TestStorageSubConsistency(t.Context(), &subStorage{Storage: newMemFS(t), view: tc.view(t), uri: tc.rootURI})
			if len(tc.wantErrs) == 0 {
				if err != nil {
					t.Errorf("want no error, got: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("a Sub that is not a view of its parent must fail")
			}
			for _, want := range tc.wantErrs {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("want an error containing %q, got: %v", want, err)
				}
			}
		})
	}
}

// classView reports getClass on objects from Get and statClass on those from Stat.
type classView struct {
	s2.Storage
	getClass, statClass s2.StorageClass
}

type classedObject struct {
	s2.Object
	class s2.StorageClass
}

func (o classedObject) StorageClass() s2.StorageClass { return o.class }

func (v *classView) Get(ctx context.Context, name string) (s2.Object, error) {
	obj, err := v.Storage.Get(ctx, name)
	if err != nil {
		return nil, err
	}
	return classedObject{Object: obj, class: v.getClass}, nil
}

func (v *classView) Stat(ctx context.Context, name string) (s2.Object, error) {
	obj, err := v.Storage.Get(ctx, name)
	if err != nil {
		return nil, err
	}
	return classedObject{Object: obj, class: v.statClass}, nil
}

func TestStorageStatComparesClass(t *testing.T) {
	until := time.Date(2026, 11, 26, 0, 0, 0, 0, time.UTC)
	restored := s2.StorageClass{Name: "GLACIER", Restored: true, RestoredUntil: until}
	testCases := []struct {
		caseName  string
		statClass s2.StorageClass
		wantErr   bool
	}{
		{caseName: "same instant in another zone", statClass: s2.StorageClass{Name: "GLACIER", Restored: true, RestoredUntil: until.In(time.FixedZone("JST", 9*60*60))}},
		{caseName: "another instant", statClass: s2.StorageClass{Name: "GLACIER", Restored: true, RestoredUntil: until.Add(time.Second)}, wantErr: true},
		{caseName: "another name", statClass: s2.StorageClass{Name: "DEEP_ARCHIVE", Restored: true, RestoredUntil: until}, wantErr: true},
	}
	for _, tc := range testCases {
		t.Run(tc.caseName, func(t *testing.T) {
			err := TestStorageStat(t.Context(), &classView{Storage: newMemFS(t), getClass: restored, statClass: tc.statClass})
			if (err != nil) != tc.wantErr {
				t.Errorf("TestStorageStat error = %v, want error %v", err, tc.wantErr)
			}
		})
	}
}

// driftingView answers Get, List or Stat, as drift selects, with objects whose Metadata changes on every call.
type driftingView struct {
	s2.Storage
	drift string
}

type driftingObject struct {
	s2.Object
	calls *atomic.Int64
}

func (o driftingObject) Metadata() s2.Metadata {
	return s2.Metadata{"call": strconv.FormatInt(o.calls.Add(1), 10)}
}

func (v driftingView) Get(ctx context.Context, name string) (s2.Object, error) {
	obj, err := v.Storage.Get(ctx, name)
	if err != nil || v.drift != "Get" {
		return obj, err
	}
	return driftingObject{Object: obj, calls: new(atomic.Int64)}, nil
}

func (v driftingView) Stat(ctx context.Context, name string) (s2.Object, error) {
	obj, err := s2.Stat(ctx, v.Storage, name)
	if err != nil || v.drift != "Stat" {
		return obj, err
	}
	return driftingObject{Object: obj, calls: new(atomic.Int64)}, nil
}

func (v driftingView) List(ctx context.Context, opts s2.ListOptions) (s2.ListResult, error) {
	res, err := v.Storage.List(ctx, opts)
	if err != nil || v.drift != "List" {
		return res, err
	}
	for i, obj := range res.Objects {
		res.Objects[i] = driftingObject{Object: obj, calls: new(atomic.Int64)}
	}
	return res, nil
}

func TestStorageObjectConcurrencyReportsDrift(t *testing.T) {
	testCases := []struct {
		caseName string
		drift    string
		wantErr  string
	}{
		{caseName: "memfs"},
		{caseName: "Get drifts", drift: "Get", wantErr: `Get("`},
		{caseName: "List drifts", drift: "List", wantErr: `List "`},
		{caseName: "Stat drifts", drift: "Stat", wantErr: `Stat("`},
	}
	for _, tc := range testCases {
		t.Run(tc.caseName, func(t *testing.T) {
			err := TestStorageObjectConcurrency(t.Context(), driftingView{Storage: newMemFS(t), drift: tc.drift})
			if tc.wantErr == "" {
				if err != nil {
					t.Errorf("TestStorageObjectConcurrency error = %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("TestStorageObjectConcurrency error = %v, want one naming %s", err, tc.wantErr)
			}
		})
	}
}
