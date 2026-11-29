// Package s2test is a conformance suite for s2.Storage implementations.
//
// The ETag assertions expect the MD5 of the body by default. Pass
// WithOpaqueETag to a helper when the backend answers something else, such as
// an s3 root using SSE-KMS or SSE-C; the suite then requires only a quoted,
// non-empty ETag that Get and List agree on and that an overwrite changes.
// Neither mode accommodates a backend with no ETag at all, which [s2.Object]
// allows: the suite requires one.
package s2test

import (
	"bytes"
	"context"
	"crypto/md5" // #nosec G501 -- S3-compatible ETag
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"path"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing/iotest"
	"time"

	"github.com/mojatter/s2"
)

// TestStorageList is a test helper for validating s2.Storage list operations.
// It exercises the flat-listing path of Storage.List (Recursive: false) for a
// particular prefix against the expected direct object names, including both
// resume paths: the After continuation token and the StartAfter key.
// It also checks that a prefix naming an object, and no directory, lists an empty page.
// The expected array should only contain names of objects immediately beneath the prefix.
// expectedPrefixes is an optional list of expected common prefixes (subdirectories).
func TestStorageList(ctx context.Context, strg s2.Storage, prefix string, expected ...string) error {
	return TestStorageListWithPrefixes(ctx, strg, prefix, nil, expected...)
}

// TestStorageListWithPrefixes is like TestStorageList but also validates common prefixes.
func TestStorageListWithPrefixes(ctx context.Context, strg s2.Storage, prefix string, expectedPrefixes []string, expected ...string) error {
	sort.Strings(expected)
	sort.Strings(expectedPrefixes)
	var errs []string
	errorf := func(format string, args ...any) {
		errs = append(errs, fmt.Sprintf(format, args...))
	}

	checkMatch := func(name string, objs []s2.Object, want []string) {
		if len(objs) != len(want) {
			errorf("%s: got %d objects, expected %d", name, len(objs), len(want))
			return
		}
		for i, obj := range objs {
			if obj.Name() != want[i] {
				errorf("%s: object at index %d has name %q, expected %q", name, i, obj.Name(), want[i])
			}
		}
	}

	checkPrefixes := func(name string, got []string, want []string) {
		for _, g := range got {
			if !strings.HasSuffix(g, "/") {
				errorf("%s: prefix %q does not end in \"/\"", name, g)
			}
		}
		if len(want) == 0 {
			return
		}
		sort.Strings(got)
		if len(got) != len(want) {
			errorf("%s: got %d prefixes %v, expected %d %v", name, len(got), got, len(want), want)
			return
		}
		for i, g := range got {
			if g != want[i] {
				errorf("%s: prefix at index %d is %q, expected %q", name, i, g, want[i])
			}
		}
	}

	res, err := strg.List(ctx, s2.ListOptions{Prefix: prefix})
	if err != nil {
		errorf("List(prefix=%q) failed: %v", prefix, err)
	} else {
		checkMatch(fmt.Sprintf("List(prefix=%q)", prefix), res.Objects, expected)
		checkPrefixes(fmt.Sprintf("List(prefix=%q) prefixes", prefix), res.CommonPrefixes, expectedPrefixes)

		// A prefix naming an object, and no directory, selects nothing.
		if i := slices.IndexFunc(expected, func(n string) bool { return !slices.Contains(res.CommonPrefixes, n+"/") }); i >= 0 {
			for _, p := range []string{expected[i], expected[i] + "/"} {
				res, err := strg.List(ctx, s2.ListOptions{Prefix: p})
				if err != nil {
					errorf("List(prefix=%q) naming an object failed: %v", p, err)
				} else if n := len(res.Objects) + len(res.CommonPrefixes); n > 0 {
					errorf("List(prefix=%q) naming an object returned %d entries, expected none", p, n)
				} else if res.NextAfter != "" {
					errorf("List(prefix=%q) naming an object returned an empty page with NextAfter %q", p, res.NextAfter)
				}
			}
		}
	}

	// NextAfter fed back as After, one entry per page: CommonPrefixes count
	// toward Limit, none repeats, and a NextAfter always has an entry after it.
	var walked []s2.Object
	var walkedPrefixes []string
	seen := make(map[string]bool)
	for after, pages := "", 1; ; pages++ {
		where := fmt.Sprintf("List(prefix=%q, limit=1) page %d", prefix, pages)
		res, err := strg.List(ctx, s2.ListOptions{Prefix: prefix, After: after, Limit: 1})
		if err != nil {
			errorf("%s failed: %v", where, err)
			break
		}
		n := len(res.Objects) + len(res.CommonPrefixes)
		if n > 1 {
			errorf("%s returned %d entries", where, n)
		}
		if n == 0 {
			if pages > 1 {
				errorf("%s: NextAfter %q was followed by no entry", where, after)
			} else if res.NextAfter != "" {
				errorf("%s returned an empty page with NextAfter %q", where, res.NextAfter)
			}
			break
		}
		walked = append(walked, res.Objects...)
		if len(walked) > len(expected) {
			errorf("%s: more objects than the %d expected", where, len(expected))
			break
		}
		repeated := false
		for _, p := range res.CommonPrefixes {
			if seen[p] {
				errorf("%s repeated prefix %q", where, p)
				repeated = true
			}
			seen[p] = true
			walkedPrefixes = append(walkedPrefixes, p)
		}
		if repeated || res.NextAfter == "" {
			break
		}
		if res.NextAfter == after {
			errorf("%s returned a NextAfter that does not advance: %q", where, res.NextAfter)
			break
		}
		after = res.NextAfter
	}
	checkMatch(fmt.Sprintf("List(prefix=%q, limit=1) through NextAfter", prefix), walked, expected)
	checkPrefixes(fmt.Sprintf("List(prefix=%q, limit=1) prefixes through NextAfter", prefix), walkedPrefixes, expectedPrefixes)

	// The caller-chosen resume key.
	if len(expected) > 1 {
		mid := len(expected) / 2
		last := expected[mid-1]
		res, err := strg.List(ctx, s2.ListOptions{Prefix: prefix, StartAfter: last})
		if err != nil {
			errorf("List(prefix=%q, start-after=%q) failed: %v", prefix, last, err)
		} else {
			checkMatch(fmt.Sprintf("List(prefix=%q, start-after=%q)", prefix, last), res.Objects, expected[mid:])
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("TestStorageList found %d errors:\n\t%s", len(errs), strings.Join(errs, "\n\t"))
	}
	return nil
}

// TestStorageListRecursive is a test helper for validating s2.Storage recursive list operations.
// It exercises the recursive path of Storage.List (Recursive: true) — including
// a prefix-filter case and both resume paths, the After continuation token
// and the StartAfter key — against the expected object names.
// The provided expected array must be the comprehensive list of object names in the storage.
func TestStorageListRecursive(ctx context.Context, strg s2.Storage, expected ...string) error {
	sort.Strings(expected)
	var errs []string
	errorf := func(format string, args ...any) {
		errs = append(errs, fmt.Sprintf(format, args...))
	}

	checkMatch := func(name string, objs []s2.Object, want []string) {
		if len(objs) != len(want) {
			errorf("%s: got %d objects, expected %d", name, len(objs), len(want))
			return
		}
		for i, obj := range objs {
			if obj.Name() != want[i] {
				errorf("%s: object at index %d has name %q, expected %q", name, i, obj.Name(), want[i])
			}
		}
	}

	// 1. Check List(Recursive: true)
	res, err := strg.List(ctx, s2.ListOptions{Recursive: true})
	if err != nil {
		errorf("List(recursive) failed: %v", err)
	} else {
		checkMatch("List(recursive)", res.Objects, expected)
	}

	// 2. Test prefix filtering
	if len(expected) > 0 {
		for _, name := range expected {
			if idx := strings.LastIndex(name, "/"); idx > 0 {
				prefix := name[:idx+1]
				var want []string
				for _, e := range expected {
					if strings.HasPrefix(e, prefix) {
						want = append(want, e)
					}
				}
				if len(want) > 0 && len(want) < len(expected) {
					res, err := strg.List(ctx, s2.ListOptions{Prefix: prefix, Recursive: true})
					if err != nil {
						errorf("List(prefix=%q, recursive) failed: %v", prefix, err)
					} else {
						checkMatch(fmt.Sprintf("List(prefix=%q, recursive)", prefix), res.Objects, want)
					}
					break // test one prefix
				}
			}
		}
	}

	// 3. Test both resume paths
	if len(expected) > 1 {
		limit := len(expected) / 2
		res1, err := strg.List(ctx, s2.ListOptions{Limit: limit, Recursive: true})
		if err != nil {
			errorf("List recursive pagination failed: %v", err)
		} else if len(res1.Objects) != limit {
			errorf("List(limit=%d, recursive) returned %d objects", limit, len(res1.Objects))
		} else {
			// NextAfter fed back as After.
			if res1.NextAfter == "" {
				errorf("List(limit=%d, recursive) returned no NextAfter", limit)
			} else {
				res2, err := strg.List(ctx, s2.ListOptions{After: res1.NextAfter, Recursive: true})
				if err != nil {
					errorf("List(after=<token>, recursive) failed: %v", err)
				} else {
					var combined []s2.Object
					combined = append(combined, res1.Objects...)
					combined = append(combined, res2.Objects...)
					checkMatch(fmt.Sprintf("Pagination combined (limit %d, after token)", limit), combined, expected)
				}
			}

			// The caller-chosen resume key.
			last := res1.Objects[len(res1.Objects)-1].Name()
			res2, err := strg.List(ctx, s2.ListOptions{StartAfter: last, Recursive: true})
			if err != nil {
				errorf("List(start-after=%q, recursive) failed: %v", last, err)
			} else {
				var combined []s2.Object
				combined = append(combined, res1.Objects...)
				combined = append(combined, res2.Objects...)
				checkMatch(fmt.Sprintf("StartAfter combined (limit %d, start-after %q)", limit, last), combined, expected)
			}
		}
	}

	// 4. A page ending on the last object has nothing after it.
	if len(expected) > 0 {
		limit := len(expected)
		res, err := strg.List(ctx, s2.ListOptions{Limit: limit, Recursive: true})
		if err != nil {
			errorf("List(limit=%d, recursive) failed: %v", limit, err)
		} else if res.NextAfter != "" {
			errorf("List(limit=%d, recursive) returned all %d objects and NextAfter %q", limit, len(res.Objects), res.NextAfter)
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("TestStorageListRecursive found %d errors:\n\t%s", len(errs), strings.Join(errs, "\n\t"))
	}
	return nil
}

// TestStorageListRecursivePrefix checks that a recursive ListOptions.Prefix
// matches names by string rather than as a directory. It writes a pair of its
// own, since a caller's fixture need not hold one that tells the two apart,
// and removes it afterwards; a read-only storage cannot run it.
func TestStorageListRecursivePrefix(ctx context.Context, strg s2.Storage) error {
	var errs []string
	errorf := func(format string, args ...any) {
		errs = append(errs, fmt.Sprintf(format, args...))
	}

	checkMatch := func(name string, objs []s2.Object, want []string) {
		if len(objs) != len(want) {
			errorf("%s: got %d objects, expected %d", name, len(objs), len(want))
			return
		}
		for i, obj := range objs {
			if obj.Name() != want[i] {
				errorf("%s: object at index %d has name %q, expected %q", name, i, obj.Name(), want[i])
			}
		}
	}

	base := "s2test-listrec-prefix"
	sibling, inner := base+".txt", base+"/inner.txt"
	stored := true
	for _, name := range []string{sibling, inner} {
		if err := strg.Put(ctx, s2.NewObjectBytes(name, []byte("x"))); err != nil {
			errorf("Put(%q) failed: %v", name, err)
			stored = false
		}
	}
	if stored {
		both := []string{sibling, inner}
		sort.Strings(both)
		testCases := []struct {
			prefix string
			want   []string
		}{
			{prefix: base, want: both},
			// A trailing slash still confines the listing to the directory.
			{prefix: base + "/", want: []string{inner}},
		}
		for _, tc := range testCases {
			res, err := strg.List(ctx, s2.ListOptions{Prefix: tc.prefix, Recursive: true})
			if err != nil {
				errorf("List(prefix=%q, recursive) failed: %v", tc.prefix, err)
				continue
			}
			checkMatch(fmt.Sprintf("List(prefix=%q, recursive)", tc.prefix), res.Objects, tc.want)
		}
	}
	// Runs whatever happened above: anything left behind fails the next helper
	// instead. Every backend's DeleteRecursive matches the prefix by string, so
	// it takes the sibling too, and fs drops the directory it leaves.
	if err := strg.DeleteRecursive(ctx, base); err != nil {
		errorf("DeleteRecursive(%q) failed: %v", base, err)
	}

	if len(errs) > 0 {
		return fmt.Errorf("TestStorageListRecursivePrefix found %d errors:\n\t%s", len(errs), strings.Join(errs, "\n\t"))
	}
	return nil
}

// TestStorageListPaging writes its own fixture, then lists it flat and
// recursively (on a Sub storage), covering both resume paths.
func TestStorageListPaging(ctx context.Context, strg s2.Storage) error {
	const dir = "s2test-list"
	names := []string{
		dir + "/a.txt",
		dir + "/b.txt",
		dir + "/c.txt",
		dir + "/d.txt",
		dir + "/sub/e.txt",
	}
	for _, name := range names {
		if err := strg.Put(ctx, s2.NewObjectBytes(name, []byte("x"))); err != nil {
			return fmt.Errorf("Put(%q) failed: %w", name, err)
		}
	}

	if err := TestStorageListWithPrefixes(ctx, strg, dir, []string{dir + "/sub/"},
		dir+"/a.txt", dir+"/b.txt", dir+"/c.txt", dir+"/d.txt"); err != nil {
		return err
	}

	// StartAfter is a key: a common prefix is listed only when it sorts after it, as on S3.
	var errs []string
	testCases := []struct {
		startAfter   string
		want         []string
		wantPrefixes []string
	}{
		{startAfter: dir + "/c.txt", want: []string{dir + "/d.txt"}, wantPrefixes: []string{dir + "/sub/"}},
		{startAfter: dir + "/sub", wantPrefixes: []string{dir + "/sub/"}},
		{startAfter: dir + "/sub/"},
		{startAfter: dir + "/sub/a"},
		{startAfter: dir + "/sub/e.txt"},
		{startAfter: dir + "/sub0"},
	}
	for _, tc := range testCases {
		where := fmt.Sprintf("List(prefix=%q, start-after=%q)", dir, tc.startAfter)
		res, err := strg.List(ctx, s2.ListOptions{Prefix: dir, StartAfter: tc.startAfter})
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s failed: %v", where, err))
			continue
		}
		got := make([]string, 0, len(res.Objects))
		for _, obj := range res.Objects {
			got = append(got, obj.Name())
		}
		if !slices.Equal(got, tc.want) || !slices.Equal(res.CommonPrefixes, tc.wantPrefixes) {
			errs = append(errs, fmt.Sprintf("%s = %v %v, expected %v %v", where, got, res.CommonPrefixes, tc.want, tc.wantPrefixes))
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("TestStorageListPaging found %d errors:\n\t%s", len(errs), strings.Join(errs, "\n\t"))
	}

	// A Sub storage isolates the recursive listing from other objects.
	sub, err := strg.Sub(ctx, dir)
	if err != nil {
		return fmt.Errorf("Sub(%q) failed: %w", dir, err)
	}
	return TestStorageListRecursive(ctx, sub, "a.txt", "b.txt", "c.txt", "d.txt", "sub/e.txt")
}

// TestStorageListDefaultPage validates that a zero Limit returns a page with a NextAfter when more entries follow, never a silent cut.
func TestStorageListDefaultPage(ctx context.Context, strg s2.Storage) error {
	const dir, n = "s2test-defaultpage", 1001
	defer func() { _ = strg.DeleteRecursive(ctx, dir+"/") }()

	for i := range n {
		name := fmt.Sprintf("%s/k%04d", dir, i)
		if err := strg.Put(ctx, s2.NewObjectBytes(name, []byte("x"))); err != nil {
			return fmt.Errorf("Put(%q) failed: %w", name, err)
		}
	}

	for _, recursive := range []bool{false, true} {
		got := 0
		for after := ""; ; {
			res, err := strg.List(ctx, s2.ListOptions{Prefix: dir + "/", After: after, Recursive: recursive})
			if err != nil {
				return fmt.Errorf("List(prefix=%q, recursive=%v) failed: %w", dir+"/", recursive, err)
			}
			got += len(res.Objects)
			if res.NextAfter == "" {
				break
			}
			if res.NextAfter == after {
				return fmt.Errorf("List(prefix=%q, recursive=%v) returned a NextAfter that does not advance: %q", dir+"/", recursive, after)
			}
			after = res.NextAfter
		}
		if got != n {
			return fmt.Errorf("List(prefix=%q, recursive=%v) with zero Limit reached %d objects through NextAfter, want %d", dir+"/", recursive, got, n)
		}
	}
	return nil
}

// TestStorageCount validates s2.Count against a fixture of its own: names matched by string at any depth, as a recursive List does, and UpTo. It removes the fixture afterwards.
func TestStorageCount(ctx context.Context, strg s2.Storage) error {
	const base = "s2test-count"
	defer func() { _ = strg.DeleteRecursive(ctx, base) }()

	for _, name := range []string{
		base + ".txt",
		base + "/image-20260929-1.jpg",
		base + "/image-20260929-2.jpg",
		base + "/image-20260930-1.jpg",
		base + "/sub/a.txt",
	} {
		if err := strg.Put(ctx, s2.NewObjectBytes(name, []byte("x"))); err != nil {
			return fmt.Errorf("Put(%q) failed: %w", name, err)
		}
	}
	// A Sub storage keeps the empty prefix to the fixture.
	sub, err := strg.Sub(ctx, base)
	if err != nil {
		return fmt.Errorf("Sub(%q) failed: %w", base, err)
	}
	// Sub hands back the backend itself, so a caller that hid Counter gets the same.
	if _, ok := strg.(s2.Counter); !ok {
		sub = struct{ s2.Storage }{sub}
	}

	var errs []string
	testCases := []struct {
		strg s2.Storage
		opts s2.CountOptions
		want s2.CountResult
	}{
		{strg: strg, opts: s2.CountOptions{Prefix: base}, want: s2.CountResult{Objects: 5}},
		{strg: strg, opts: s2.CountOptions{Prefix: base + "/"}, want: s2.CountResult{Objects: 4}},
		{strg: strg, opts: s2.CountOptions{Prefix: base + "/image-20260929"}, want: s2.CountResult{Objects: 2}},
		{strg: strg, opts: s2.CountOptions{Prefix: base + "/sub/"}, want: s2.CountResult{Objects: 1}},
		{strg: strg, opts: s2.CountOptions{Prefix: base + "/none"}, want: s2.CountResult{}},
		{strg: strg, opts: s2.CountOptions{Prefix: base + "/none/"}, want: s2.CountResult{}},
		{strg: strg, opts: s2.CountOptions{Prefix: base + "/", UpTo: 3}, want: s2.CountResult{Objects: 3, Truncated: true}},
		{strg: strg, opts: s2.CountOptions{Prefix: base + "/", UpTo: 4}, want: s2.CountResult{Objects: 4}},
		{strg: strg, opts: s2.CountOptions{Prefix: base + "/image-", UpTo: 1}, want: s2.CountResult{Objects: 1, Truncated: true}},
		{strg: sub, want: s2.CountResult{Objects: 4}},
		{strg: sub, opts: s2.CountOptions{Prefix: "image-2026093"}, want: s2.CountResult{Objects: 1}},
	}
	for _, tc := range testCases {
		where := fmt.Sprintf("Count(prefix=%q, upTo=%d)", tc.opts.Prefix, tc.opts.UpTo)
		if tc.strg == sub {
			where = "Sub(" + base + ")." + where
		}
		got, err := s2.Count(ctx, tc.strg, tc.opts)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s failed: %v", where, err))
			continue
		}
		if got != tc.want {
			errs = append(errs, fmt.Sprintf("%s = %+v, expected %+v", where, got, tc.want))
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("TestStorageCount found %d errors:\n\t%s", len(errs), strings.Join(errs, "\n\t"))
	}
	return nil
}

// TestStorageOpen validates s2.Open against a fixture of its own: the body of an object and a marker, through Sub as well, and the names Get refuses. It removes the fixture afterwards.
func TestStorageOpen(ctx context.Context, strg s2.Storage) error {
	const base = "s2test-open"
	// base+"/": the bare base would also match s2test-open-since-get.txt.
	defer func() { _ = strg.DeleteRecursive(context.WithoutCancel(ctx), base+"/") }()

	for _, name := range []string{base + "/a.txt", base + "/d/", base + "/sub/b.txt"} {
		body := []byte("hello")
		if strings.HasSuffix(name, "/") {
			body = nil
		}
		if err := strg.Put(ctx, s2.NewObjectBytes(name, body)); err != nil {
			return fmt.Errorf("Put(%q) failed: %w", name, err)
		}
	}
	sub, err := strg.Sub(ctx, base)
	if err != nil {
		return fmt.Errorf("Sub(%q) failed: %w", base, err)
	}
	// Sub hands back the backend itself, so a caller that hid Opener gets the same.
	if _, ok := strg.(s2.Opener); !ok {
		sub = struct{ s2.Storage }{sub}
	}

	var errs []string
	testCases := []struct {
		caseName string
		strg     s2.Storage
		name     string
		want     string
		wantErr  error
	}{
		{caseName: "object", strg: strg, name: base + "/a.txt", want: "hello"},
		{caseName: "marker", strg: strg, name: base + "/d/", want: ""},
		{caseName: "object in Sub", strg: sub, name: "a.txt", want: "hello"},
		{caseName: "missing", strg: strg, name: base + "/none.txt", wantErr: s2.ErrNotExist},
		{caseName: "prefix of objects", strg: strg, name: base + "/sub", wantErr: s2.ErrNotExist},
		{caseName: "invalid", strg: strg, name: "../" + base + "/a.txt", wantErr: s2.ErrInvalidName},
	}
	for _, tc := range testCases {
		rc, err := s2.Open(ctx, tc.strg, tc.name)
		if tc.wantErr != nil {
			if !errors.Is(err, tc.wantErr) {
				errs = append(errs, fmt.Sprintf("%s: Open(%q) error = %v, want %v", tc.caseName, tc.name, err, tc.wantErr))
			}
			if rc != nil {
				_ = rc.Close()
			}
			continue
		}
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: Open(%q) failed: %v", tc.caseName, tc.name, err))
			continue
		}
		got, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: reading Open(%q) failed: %v", tc.caseName, tc.name, err))
			continue
		}
		if string(got) != tc.want {
			errs = append(errs, fmt.Sprintf("%s: Open(%q) read %q, want %q", tc.caseName, tc.name, got, tc.want))
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("TestStorageOpen found %d errors:\n\t%s", len(errs), strings.Join(errs, "\n\t"))
	}
	return nil
}

// TestStorageStat validates that s2.Stat answers as Get does for an object and a marker, through Sub as well, and for the names Get refuses. It removes the fixture afterwards.
func TestStorageStat(ctx context.Context, strg s2.Storage) error {
	const base = "s2test-stat"
	defer func() { _ = strg.DeleteRecursive(context.WithoutCancel(ctx), base+"/") }()

	md := s2.Metadata{"k": "v"}
	for _, obj := range []s2.Object{
		s2.NewObjectBytes(base+"/a.txt", []byte("hello"), s2.WithMetadata(md), s2.WithContentType("text/plain")),
		s2.NewObjectBytes(base+"/d/", nil),
		s2.NewObjectBytes(base+"/sub/b.txt", []byte("hello")),
	} {
		if err := strg.Put(ctx, obj); err != nil {
			return fmt.Errorf("Put(%q) failed: %w", obj.Name(), err)
		}
	}
	sub, err := strg.Sub(ctx, base)
	if err != nil {
		return fmt.Errorf("Sub(%q) failed: %w", base, err)
	}
	// Sub hands back the backend itself, so a caller that hid Stater gets the same.
	if _, ok := strg.(s2.Stater); !ok {
		sub = struct{ s2.Storage }{sub}
	}

	var errs []string
	testCases := []struct {
		caseName string
		strg     s2.Storage
		name     string
		wantErr  error
	}{
		{caseName: "object", strg: strg, name: base + "/a.txt"},
		{caseName: "marker", strg: strg, name: base + "/d/"},
		{caseName: "object in Sub", strg: sub, name: "a.txt"},
		{caseName: "missing", strg: strg, name: base + "/none.txt", wantErr: s2.ErrNotExist},
		{caseName: "prefix of objects", strg: strg, name: base + "/sub", wantErr: s2.ErrNotExist},
		{caseName: "invalid", strg: strg, name: "../" + base + "/a.txt", wantErr: s2.ErrInvalidName},
	}
	for _, tc := range testCases {
		got, err := s2.Stat(ctx, tc.strg, tc.name)
		if tc.wantErr != nil {
			if !errors.Is(err, tc.wantErr) {
				errs = append(errs, fmt.Sprintf("%s: Stat(%q) error = %v, want %v", tc.caseName, tc.name, err, tc.wantErr))
			}
			continue
		}
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: Stat(%q) failed: %v", tc.caseName, tc.name, err))
			continue
		}
		want, err := tc.strg.Get(ctx, tc.name)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: Get(%q) failed: %v", tc.caseName, tc.name, err))
			continue
		}
		if got.Name() != want.Name() || got.Length() != want.Length() || got.ETag() != want.ETag() ||
			got.ContentType() != want.ContentType() || !got.LastModified().Equal(want.LastModified()) ||
			!maps.Equal(got.Metadata(), want.Metadata()) || !sameStorageClass(s2.StorageClassOf(got), s2.StorageClassOf(want)) {
			errs = append(errs, fmt.Sprintf("%s: Stat(%q) = %s, Get = %s", tc.caseName, tc.name, describeObject(got), describeObject(want)))
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("TestStorageStat found %d errors:\n\t%s", len(errs), strings.Join(errs, "\n\t"))
	}
	return nil
}

// sameStorageClass compares a and b field by field, RestoredUntil as an instant.
func sameStorageClass(a, b s2.StorageClass) bool {
	return a.Name == b.Name && a.ArchiveStatus == b.ArchiveStatus && a.Restoring == b.Restoring &&
		a.Restored == b.Restored && a.RestoredUntil.Equal(b.RestoredUntil)
}

// describeObject formats the attributes TestStorageStat compares.
func describeObject(o s2.Object) string {
	return fmt.Sprintf("{name %q, length %d, etag %s, type %q, modified %s, metadata %v, class %+v}",
		o.Name(), o.Length(), o.ETag(), o.ContentType(), o.LastModified(), o.Metadata(), s2.StorageClassOf(o))
}

// TestStorageOpenSinceGet validates that Open and OpenRange of an object from Get or List fail with s2.ErrModified once its key holds another version, and with s2.ErrNotExist once it is deleted.
func TestStorageOpenSinceGet(ctx context.Context, strg s2.Storage) error {
	const name = "s2test-open-since-get.txt"
	defer func() { _ = strg.Delete(ctx, name) }()

	var errs []string
	testCases := []struct {
		caseName string
		change   func() error
		want     error
	}{
		{caseName: "unchanged", change: func() error { return nil }},
		// Another length, so a backend comparing size and mtime notices it within the mtime's granularity.
		{caseName: "replaced", change: func() error { return strg.Put(ctx, s2.NewObjectBytes(name, []byte("a longer body"))) }, want: s2.ErrModified},
		{caseName: "deleted", change: func() error { return strg.Delete(ctx, name) }, want: s2.ErrNotExist},
		{caseName: "deleted and recreated", change: func() error {
			if err := strg.Delete(ctx, name); err != nil {
				return err
			}
			return strg.Put(ctx, s2.NewObjectBytes(name, []byte("a longer body")))
		}, want: s2.ErrModified},
	}
	lookups := []struct {
		via    string
		lookup func() (s2.Object, error)
	}{
		{via: "Get", lookup: func() (s2.Object, error) { return strg.Get(ctx, name) }},
		{via: "List", lookup: func() (s2.Object, error) {
			res, err := strg.List(ctx, s2.ListOptions{Prefix: name, Recursive: true})
			if err != nil {
				return nil, err
			}
			if len(res.Objects) != 1 || res.Objects[0].Name() != name {
				return nil, fmt.Errorf("listed %d objects, expected only %q", len(res.Objects), name)
			}
			return res.Objects[0], nil
		}},
	}
	for _, l := range lookups {
		for _, tc := range testCases {
			if err := checkOpenSinceLookup(ctx, strg, name, l.via+"/"+tc.caseName, l.lookup, tc.change, tc.want, &errs); err != nil {
				return err
			}
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("TestStorageOpenSinceGet found %d errors:\n\t%s", len(errs), strings.Join(errs, "\n\t"))
	}
	return nil
}

// checkOpenSinceLookup writes name, looks it up, applies change, then opens the looked-up object; it returns an error only when the setup fails.
func checkOpenSinceLookup(ctx context.Context, strg s2.Storage, name, caseName string, lookup func() (s2.Object, error), change func() error, want error, errs *[]string) error {
	if err := strg.Put(ctx, s2.NewObjectBytes(name, []byte("body"))); err != nil {
		return fmt.Errorf("%s: Put(%q) failed: %w", caseName, name, err)
	}
	obj, err := lookup()
	if err != nil {
		return fmt.Errorf("%s: looking up %q failed: %w", caseName, name, err)
	}
	if err := change(); err != nil {
		return fmt.Errorf("%s: changing %q failed: %w", caseName, name, err)
	}
	opens := []struct {
		call string
		open func() (io.ReadCloser, error)
		body string
	}{
		{call: "Open()", open: obj.Open, body: "body"},
		{call: "OpenRange(0, 2)", open: func() (io.ReadCloser, error) { return obj.OpenRange(0, 2) }, body: "bo"},
		{call: "OpenRange(1, 2)", open: func() (io.ReadCloser, error) { return obj.OpenRange(1, 2) }, body: "od"},
		{call: "OpenRange(0, 0)", open: func() (io.ReadCloser, error) { return obj.OpenRange(0, 0) }, body: ""},
		{call: "OpenRange(1, 0)", open: func() (io.ReadCloser, error) { return obj.OpenRange(1, 0) }, body: ""},
	}
	for _, o := range opens {
		rc, err := o.open()
		if want != nil {
			if err == nil {
				_ = rc.Close()
			}
			if !errors.Is(err, want) {
				*errs = append(*errs, fmt.Sprintf("%s: %s = %v, expected an error wrapping %v", caseName, o.call, err, want))
			}
			continue
		}
		if err != nil {
			*errs = append(*errs, fmt.Sprintf("%s: %s failed: %v", caseName, o.call, err))
			continue
		}
		got, err := io.ReadAll(rc)
		_ = rc.Close()
		switch {
		case err != nil:
			*errs = append(*errs, fmt.Sprintf("%s: reading %s failed: %v", caseName, o.call, err))
		case string(got) != o.body:
			*errs = append(*errs, fmt.Sprintf("%s: %s read %q, expected %q", caseName, o.call, got, o.body))
		}
	}
	return nil
}

// TestStorageUploadConditions validates that Upload writes only while UploadOptions' conditions hold and leaves the key as it was otherwise.
// A backend may answer errors.ErrUnsupported to any condition, as the Uploader contract allows, as long as it writes nothing.
func TestStorageUploadConditions(ctx context.Context, strg s2.Storage) error {
	const name = "s2test-upload-conditions.txt"
	defer func() { _ = strg.Delete(ctx, name) }()

	if err := strg.Put(ctx, s2.NewObjectBytes(name, []byte("first"))); err != nil {
		return fmt.Errorf("Put(%q) failed: %w", name, err)
	}
	cur, err := strg.Get(ctx, name)
	if err != nil {
		return fmt.Errorf("Get(%q) failed: %w", name, err)
	}
	etag := cur.ETag()

	var errs []string
	testCases := []struct {
		caseName string
		opts     s2.UploadOptions
		want     error
	}{
		{caseName: "IfNoneMatch over an object", opts: s2.UploadOptions{IfNoneMatch: "*"}, want: s2.ErrPreconditionFailed},
		{caseName: "IfMatch another ETag", opts: s2.UploadOptions{IfMatch: `"s2test-stale"`}, want: s2.ErrPreconditionFailed},
		// S3 answers 501 to both.
		{caseName: "IfMatch any", opts: s2.UploadOptions{IfMatch: "*"}, want: errors.ErrUnsupported},
		{caseName: "both conditions", opts: s2.UploadOptions{IfMatch: etag, IfNoneMatch: "*"}, want: errors.ErrUnsupported},
		{caseName: "IfMatch the ETag", opts: s2.UploadOptions{IfMatch: etag}},
	}
	for _, tc := range testCases {
		body := "after " + tc.caseName
		_, err := s2.Upload(ctx, strg, s2.NewObjectBytes(name, []byte(body)), tc.opts)
		switch {
		case errors.Is(err, errors.ErrUnsupported):
			// A backend may hold one condition and refuse another, as long as it writes nothing.
		case tc.want == nil && err != nil:
			errs = append(errs, fmt.Sprintf("%s: Upload failed: %v", tc.caseName, err))
			continue
		case tc.want != nil && !errors.Is(err, tc.want):
			errs = append(errs, fmt.Sprintf("%s: Upload error is %v, expected %v", tc.caseName, err, tc.want))
		}
		if tc.want != nil || err != nil {
			body = "first"
		}
		if got, err := getBody(ctx, strg, name); err != nil {
			errs = append(errs, fmt.Sprintf("%s: reading %q failed: %v", tc.caseName, name, err))
		} else if got != body {
			errs = append(errs, fmt.Sprintf("%s: %q holds %q, expected %q", tc.caseName, name, got, body))
		}
	}

	if err := strg.Delete(ctx, name); err != nil {
		return fmt.Errorf("Delete(%q) failed: %w", name, err)
	}
	if _, err := s2.Upload(ctx, strg, s2.NewObjectBytes(name, []byte("absent")), s2.UploadOptions{IfMatch: etag}); !errors.Is(err, s2.ErrNotExist) && !errors.Is(err, errors.ErrUnsupported) {
		errs = append(errs, fmt.Sprintf("IfMatch over no object: Upload error is %v, expected %v", err, s2.ErrNotExist))
	}
	if ok, err := strg.Exists(ctx, name); err != nil {
		errs = append(errs, fmt.Sprintf("IfMatch over no object: Exists(%q) failed: %v", name, err))
	} else if ok {
		errs = append(errs, fmt.Sprintf("IfMatch over no object: %q exists after a failed Upload", name))
	}
	switch _, err := s2.Upload(ctx, strg, s2.NewObjectBytes(name, []byte("created")), s2.UploadOptions{IfNoneMatch: "*"}); {
	case errors.Is(err, errors.ErrUnsupported):
		if ok, err := strg.Exists(ctx, name); err != nil {
			errs = append(errs, fmt.Sprintf("IfNoneMatch over no object: Exists(%q) failed: %v", name, err))
		} else if ok {
			errs = append(errs, fmt.Sprintf("IfNoneMatch over no object: %q exists after an unsupported Upload", name))
		}
	case err != nil:
		errs = append(errs, fmt.Sprintf("IfNoneMatch over no object: Upload failed: %v", err))
	default:
		if got, err := getBody(ctx, strg, name); err != nil {
			errs = append(errs, fmt.Sprintf("IfNoneMatch over no object: reading %q failed: %v", name, err))
		} else if got != "created" {
			errs = append(errs, fmt.Sprintf("IfNoneMatch over no object: %q holds %q, expected %q", name, got, "created"))
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("TestStorageUploadConditions found %d errors:\n\t%s", len(errs), strings.Join(errs, "\n\t"))
	}
	return nil
}

// getBody returns the body of the object at name.
func getBody(ctx context.Context, strg s2.Storage, name string) (string, error) {
	obj, err := strg.Get(ctx, name)
	if err != nil {
		return "", err
	}
	return readBody(obj)
}

// TestStorageGetPut validates that Put writes an object and Get reads it back with its metadata, Content-Type and ETag, and that a failed Put leaves no new key and keeps an existing one.
func TestStorageGetPut(ctx context.Context, strg s2.Storage, opts ...Option) error {
	o := newOptions(opts)
	var errs []string
	errorf := func(format string, args ...any) {
		errs = append(errs, fmt.Sprintf(format, args...))
	}

	name := "s2test-getput.txt"
	body := []byte("s2test content")
	obj := s2.NewObjectBytes(name, body, s2.WithContentType("text/plain"))
	obj.Metadata().Set("testkey", "test-val")

	if err := strg.Put(ctx, obj); err != nil {
		return fmt.Errorf("Put(%q) failed: %w", name, err)
	}

	got, err := strg.Get(ctx, name)
	if err != nil {
		return fmt.Errorf("Get(%q) failed: %w", name, err)
	}
	if got.Name() != name {
		errorf("Get(%q).Name() = %q", name, got.Name())
	}
	if got.Length() != uint64(len(body)) {
		errorf("Get(%q).Length() = %d, want %d", name, got.Length(), len(body))
	}

	rc, err := got.Open()
	if err != nil {
		return fmt.Errorf("Get(%q).Open() failed: %w", name, err)
	}
	defer func() { _ = rc.Close() }()
	b, err := io.ReadAll(rc)
	if err != nil {
		return fmt.Errorf("ReadAll failed: %w", err)
	}
	if string(b) != string(body) {
		errorf("body = %q, want %q", string(b), string(body))
	}

	v, ok := got.Metadata().Get("testkey")
	if !ok {
		errorf("metadata key %q not found", "testkey")
	} else if v != "test-val" {
		errorf("metadata %q = %q, want %q", "testkey", v, "test-val")
	}

	if ct := got.ContentType(); ct != "text/plain" {
		errorf("Get(%q).ContentType() = %q, want %q", name, ct, "text/plain")
	}

	// Listed objects report the same ETag as Get, whatever form it takes.
	etag := got.ETag()
	if err := o.etagError(fmt.Sprintf("Get(%q)", name), etag, body); err != nil {
		errorf("%v", err)
	}
	res, err := strg.List(ctx, s2.ListOptions{Recursive: true})
	if err != nil {
		return fmt.Errorf("List(%q) failed: %w", name, err)
	}
	listed := false
	for _, obj := range res.Objects {
		if obj.Name() != name {
			continue
		}
		listed = true
		if obj.ETag() != etag {
			errorf("List(%q).ETag() = %q, want %q", name, obj.ETag(), etag)
		}
	}
	if !listed {
		errorf("List(%q) did not return the object", name)
	}

	// Put is atomic per object: a body failing mid-way leaves no new key and keeps an existing one.
	errBody := errors.New("s2test: body failed")
	failed := "s2test-getput-failed.txt"
	// A key left by an earlier run against a non-atomic backend would fail this check for good.
	_ = strg.Delete(ctx, failed)
	for _, key := range []string{failed, name} {
		partial := s2.NewObjectReader(key, io.NopCloser(io.MultiReader(strings.NewReader("part"), iotest.ErrReader(errBody))), 10)
		if err := strg.Put(ctx, partial); !errors.Is(err, errBody) {
			errorf("Put(%q) with a failing body = %v, want an error wrapping the body's", key, err)
		}
	}
	if _, err := strg.Get(ctx, failed); !errors.Is(err, s2.ErrNotExist) {
		errorf("Get(%q) after a failed Put = %v, want s2.ErrNotExist", failed, err)
	}
	if kept, err := strg.Get(ctx, name); err != nil {
		errorf("Get(%q) after a failed Put: %v", name, err)
	} else {
		if b, err := readBody(kept); err != nil {
			errorf("Get(%q) after a failed Put: %v", name, err)
		} else if b != string(body) {
			errorf("Get(%q) after a failed Put = %q, want the previous %q", name, b, string(body))
		}
		if ct := kept.ContentType(); ct != "text/plain" {
			errorf("Get(%q).ContentType() after a failed Put = %q, want %q", name, ct, "text/plain")
		}
		if v, _ := kept.Metadata().Get("testkey"); v != "test-val" {
			errorf("Get(%q) metadata %q after a failed Put = %q, want %q", name, "testkey", v, "test-val")
		}
		if e := kept.ETag(); e != etag {
			errorf("Get(%q).ETag() after a failed Put = %q, want the previous %q", name, e, etag)
		}
	}

	// A body larger than one upload block must still get an ETag.
	large := "s2test-getput-large.bin"
	largeBody := bytes.Repeat([]byte("s2test"), (2<<20)/6+1)
	if err := strg.Put(ctx, s2.NewObjectBytes(large, largeBody)); err != nil {
		return fmt.Errorf("Put(%q) failed: %w", large, err)
	}
	gotLarge, err := strg.Get(ctx, large)
	if err != nil {
		return fmt.Errorf("Get(%q) failed: %w", large, err)
	}
	// Captured before the overwrite below: an Object may read lazily.
	largeETag := gotLarge.ETag()
	if err := o.etagError(fmt.Sprintf("Get(%q)", large), largeETag, largeBody); err != nil {
		errorf("%v", err)
	}
	// Overwriting must change the ETag. Opaque mode has no other way to reject
	// a constant or name-derived value. The replacement differs in length, so a
	// backend deriving the ETag from size and mtime — the fs fallback for a
	// missing sidecar — is never asked to tell apart a same-size replacement
	// within one clock tick, and passes.
	if o.opaqueETag {
		reBody := []byte("s2test overwritten")
		if err := strg.Put(ctx, s2.NewObjectBytes(large, reBody)); err != nil {
			return fmt.Errorf("Put(%q) to overwrite failed: %w", large, err)
		}
		gotRe, err := strg.Get(ctx, large)
		if err != nil {
			return fmt.Errorf("Get(%q) after overwrite failed: %w", large, err)
		}
		// The ETag assertion below reads as if the body changed; make it so.
		if n := gotRe.Length(); n != uint64(len(reBody)) {
			errorf("Get(%q).Length() = %d after overwriting, want %d", large, n, len(reBody))
		}
		// Captured once, as largeETag was: an Object may read lazily.
		reETag := gotRe.ETag()
		if err := o.etagError(fmt.Sprintf("Get(%q) after overwrite", large), reETag, reBody); err != nil {
			errorf("%v", err)
		}
		if reETag == largeETag {
			errorf("Get(%q).ETag() is still %q after overwriting with a different body", large, reETag)
		}
	}
	if err := strg.Delete(ctx, large); err != nil {
		return fmt.Errorf("Delete(%q) failed: %w", large, err)
	}

	// s2.Upload reports the ETag a following Get answers, whether the backend
	// implements the capability or falls back to Put and Get. The check is
	// relative, so it holds whatever form the ETag takes.
	up := "s2test-getput-upload.txt"
	upRes, err := s2.Upload(ctx, strg, s2.NewObjectBytes(up, []byte("upload result")), s2.UploadOptions{})
	if err != nil {
		return fmt.Errorf("Upload(%q) failed: %w", up, err)
	}
	gotUp, err := strg.Get(ctx, up)
	if err != nil {
		return fmt.Errorf("Get(%q) failed: %w", up, err)
	}
	if upRes.ETag == "" {
		errorf("Upload(%q) reported no ETag", up)
	} else if gotUp.ETag() != upRes.ETag {
		errorf("Upload(%q).ETag = %q, but Get reports %q", up, upRes.ETag, gotUp.ETag())
	}
	if err := strg.Delete(ctx, up); err != nil {
		return fmt.Errorf("Delete(%q) failed: %w", up, err)
	}

	// Get answers a writable metadata map even for an object stored without
	// any. It goes through a bare Object because s2.NewObjectBytes always
	// carries a map, which would let a backend echo one back and pass.
	//
	// This reaches a backend that stores metadata verbatim. One that keeps a
	// record of its own may normalize nil on the way in — fs writes an empty
	// map into the sidecar — and has to cover the objects it did not write
	// with a test of its own.
	bare := "s2test-getput-nometa.txt"
	if err := strg.Put(ctx, &BytesObject{Name_: bare, Data: []byte("bare")}); err != nil {
		return fmt.Errorf("Put(%q) failed: %w", bare, err)
	}
	gotBare, err := strg.Get(ctx, bare)
	if err != nil {
		return fmt.Errorf("Get(%q) failed: %w", bare, err)
	}
	if gotBare.Metadata() == nil {
		errorf("Get(%q).Metadata() is nil, want a writable map", bare)
	}
	if err := strg.Delete(ctx, bare); err != nil {
		return fmt.Errorf("Delete(%q) failed: %w", bare, err)
	}

	if len(errs) > 0 {
		return fmt.Errorf("TestStorageGetPut found %d errors:\n\t%s", len(errs), strings.Join(errs, "\n\t"))
	}
	return nil
}

// TestStorageGetNotExist validates that Get returns ErrNotExist for missing objects.
func TestStorageGetNotExist(ctx context.Context, strg s2.Storage) error {
	_, err := strg.Get(ctx, "s2test-does-not-exist.txt")
	if err == nil {
		return fmt.Errorf("Get for non-existent object should return error")
	}
	if !errors.Is(err, s2.ErrNotExist) {
		return fmt.Errorf("Get for non-existent object returned %v, want ErrNotExist", err)
	}
	return nil
}

// TestStorageExists validates the Exists method.
func TestStorageExists(ctx context.Context, strg s2.Storage) error {
	name := "s2test-exists.txt"
	if err := strg.Put(ctx, s2.NewObjectBytes(name, []byte("x"))); err != nil {
		return fmt.Errorf("Put(%q) failed: %w", name, err)
	}

	ok, err := strg.Exists(ctx, name)
	if err != nil {
		return fmt.Errorf("Exists(%q) failed: %w", name, err)
	}
	if !ok {
		return fmt.Errorf("Exists(%q) = false, want true", name)
	}

	ok, err = strg.Exists(ctx, "s2test-does-not-exist.txt")
	if err != nil {
		return fmt.Errorf("Exists(non-existent) failed: %w", err)
	}
	if ok {
		return fmt.Errorf("Exists(non-existent) = true, want false")
	}

	dirKey := "s2test-exists-dir/sub/x"
	if err := strg.Put(ctx, s2.NewObjectBytes(dirKey, []byte("x"))); err != nil {
		return fmt.Errorf("Put(%q) failed: %w", dirKey, err)
	}
	defer func() { _ = strg.Delete(ctx, dirKey) }()

	testCases := []struct {
		name string
		want bool
	}{
		{"s2test-exists-dir", true},
		{"s2test-exists-dir/sub", true},
		{"s2test-exists-dir/", false},
		{"s2test-exists-dir/sub/", false},
		{"s2test-exists-di", false},
	}
	for _, tc := range testCases {
		ok, err := strg.Exists(ctx, tc.name)
		if err != nil {
			return fmt.Errorf("Exists(%q) failed: %w", tc.name, err)
		}
		if ok != tc.want {
			return fmt.Errorf("Exists(%q) = %v with %q stored, want %v", tc.name, ok, dirKey, tc.want)
		}
	}

	if err := strg.Delete(ctx, dirKey); err != nil {
		return fmt.Errorf("Delete(%q) failed: %w", dirKey, err)
	}
	for _, name := range []string{"s2test-exists-dir", "s2test-exists-dir/sub"} {
		ok, err := strg.Exists(ctx, name)
		if err != nil {
			return fmt.Errorf("Exists(%q) failed: %w", name, err)
		}
		if ok {
			return fmt.Errorf("Exists(%q) = true after deleting %q, want false", name, dirKey)
		}
	}
	return nil
}

// TestStorageObjectConcurrency validates that the accessors of objects from List, Get and Stat answer the same on several goroutines at once.
// Without -race it reports only answers that differ, so run it with -race. It removes the fixture afterwards.
func TestStorageObjectConcurrency(ctx context.Context, strg s2.Storage) error {
	const base = "s2test-object-concurrency"
	defer func() { _ = strg.DeleteRecursive(context.WithoutCancel(ctx), base+"/") }()

	names := []string{base + "/a.txt", base + "/b.txt", base + "/sub/c.txt"}
	for _, name := range names {
		obj := s2.NewObjectBytes(name, []byte(name), s2.WithMetadata(s2.Metadata{"k": name}), s2.WithContentType("text/plain"))
		if err := strg.Put(ctx, obj); err != nil {
			return fmt.Errorf("Put(%q) failed: %w", name, err)
		}
	}

	type lookup struct {
		label string
		obj   s2.Object
	}
	res, err := strg.List(ctx, s2.ListOptions{Prefix: base + "/", Recursive: true})
	if err != nil {
		return fmt.Errorf("List(%q) failed: %w", base+"/", err)
	}
	if len(res.Objects) != len(names) {
		return fmt.Errorf("List(%q) returned %d objects, want %d", base+"/", len(res.Objects), len(names))
	}
	var lookups []lookup
	for _, obj := range res.Objects {
		lookups = append(lookups, lookup{label: "List", obj: obj})
	}
	for _, name := range names {
		obj, err := strg.Get(ctx, name)
		if err != nil {
			return fmt.Errorf("Get(%q) failed: %w", name, err)
		}
		lookups = append(lookups, lookup{label: fmt.Sprintf("Get(%q)", name), obj: obj})
		if obj, err = s2.Stat(ctx, strg, name); err != nil {
			return fmt.Errorf("Stat(%q) failed: %w", name, err)
		}
		lookups = append(lookups, lookup{label: fmt.Sprintf("Stat(%q)", name), obj: obj})
	}

	// Every goroutine starts on an object nothing has read yet, where a lazy accessor resolves.
	const workers = 8
	type attrs struct {
		name, contentType, etag string
		length                  uint64
		lastModified            time.Time
		metadata                s2.Metadata
		class                   s2.StorageClass
	}
	got := make([][workers]attrs, len(lookups))
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i, l := range lookups {
		for w := range workers {
			wg.Go(func() {
				<-start
				got[i][w] = attrs{
					name:         l.obj.Name(),
					contentType:  l.obj.ContentType(),
					etag:         l.obj.ETag(),
					length:       l.obj.Length(),
					lastModified: l.obj.LastModified(),
					metadata:     maps.Clone(l.obj.Metadata()),
					class:        s2.StorageClassOf(l.obj),
				}
			})
		}
	}
	close(start)
	wg.Wait()

	var errs []string
	for i, l := range lookups {
		want := got[i][0]
		if l.label == "List" {
			l.label = fmt.Sprintf("List %q", want.name)
		}
		for _, a := range got[i][1:] {
			if a.name != want.name || a.contentType != want.contentType || a.etag != want.etag || a.length != want.length ||
				!a.lastModified.Equal(want.lastModified) || !maps.Equal(a.metadata, want.metadata) || !sameStorageClass(a.class, want.class) {
				errs = append(errs, fmt.Sprintf("%s: goroutines read %+v and %+v", l.label, want, a))
				break
			}
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("TestStorageObjectConcurrency found %d errors:\n\t%s", len(errs), strings.Join(errs, "\n\t"))
	}
	return nil
}

// TestStorageCopyMove validates Copy and Move operations.
func TestStorageCopyMove(ctx context.Context, strg s2.Storage) error {
	var errs []string
	errorf := func(format string, args ...any) {
		errs = append(errs, fmt.Sprintf(format, args...))
	}

	src := "s2test-copymove-src.txt"
	body := []byte("copy move content")
	if err := strg.Put(ctx, s2.NewObjectBytes(src, body)); err != nil {
		return fmt.Errorf("Put(%q) failed: %w", src, err)
	}

	// Copy
	dst := "s2test-copymove-dst.txt"
	if err := strg.Copy(ctx, src, dst); err != nil {
		return fmt.Errorf("Copy(%q, %q) failed: %w", src, dst, err)
	}

	got, err := strg.Get(ctx, dst)
	if err != nil {
		errorf("Get(%q) after Copy failed: %v", dst, err)
	} else {
		rc, err := got.Open()
		if err != nil {
			errorf("Open(%q) after Copy failed: %v", dst, err)
		} else {
			b, _ := io.ReadAll(rc)
			_ = rc.Close()
			if string(b) != string(body) {
				errorf("Copy body = %q, want %q", string(b), string(body))
			}
		}
	}

	// Source should still exist after Copy
	if ok, err := strg.Exists(ctx, src); err != nil {
		errorf("Exists(%q) after Copy failed: %v", src, err)
	} else if !ok {
		errorf("source %q should still exist after Copy", src)
	}

	// Move
	moved := "s2test-copymove-moved.txt"
	if err := s2.Move(ctx, strg, src, moved); err != nil {
		return fmt.Errorf("Move(%q, %q) failed: %w", src, moved, err)
	}

	// Source should be gone after Move
	if ok, err := strg.Exists(ctx, src); err != nil {
		errorf("Exists(%q) after Move failed: %v", src, err)
	} else if ok {
		errorf("source %q should not exist after Move", src)
	}

	// Destination should exist after Move
	got, err = strg.Get(ctx, moved)
	if err != nil {
		errorf("Get(%q) after Move failed: %v", moved, err)
	} else {
		rc, err := got.Open()
		if err != nil {
			errorf("Open(%q) after Move failed: %v", moved, err)
		} else {
			b, _ := io.ReadAll(rc)
			_ = rc.Close()
			if string(b) != string(body) {
				errorf("Move body = %q, want %q", string(b), string(body))
			}
		}
	}

	// A key moved onto itself keeps its body.
	if err := s2.Move(ctx, strg, moved, moved); err != nil {
		errorf("Move(%q, %q) failed: %v", moved, moved, err)
	} else if got, err := strg.Get(ctx, moved); err != nil {
		errorf("Get(%q) after Move onto itself failed: %v", moved, err)
	} else if b, err := readBody(got); err != nil {
		errorf("reading %q after Move onto itself failed: %v", moved, err)
	} else if b != string(body) {
		errorf("Move onto itself body = %q, want %q", b, string(body))
	}

	// Move must accept any destination Put accepts, including one under a new prefix.
	nested := "s2test-copymove/nested/moved.txt"
	if err := s2.Move(ctx, strg, moved, nested); err != nil {
		errorf("Move(%q, %q) failed: %v", moved, nested, err)
	} else {
		if ok, err := strg.Exists(ctx, moved); err != nil || ok {
			errorf("Exists(%q) after Move = %v, %v, want false, nil", moved, ok, err)
		}
		if got, err := strg.Get(ctx, nested); err != nil {
			errorf("Get(%q) after Move failed: %v", nested, err)
		} else if rc, err := got.Open(); err != nil {
			errorf("Open(%q) after Move failed: %v", nested, err)
		} else {
			b, _ := io.ReadAll(rc)
			_ = rc.Close()
			if string(b) != string(body) {
				errorf("Move body at %q = %q, want %q", nested, string(b), string(body))
			}
		}
	}
	if err := strg.DeleteRecursive(ctx, "s2test-copymove/"); err != nil {
		errorf("DeleteRecursive(%q) failed: %v", "s2test-copymove/", err)
	}

	// Copy/Move of a missing source must report ErrNotExist.
	missing := "s2test-copymove-missing.txt"
	if err := strg.Copy(ctx, missing, "s2test-copymove-missing-dst.txt"); !errors.Is(err, s2.ErrNotExist) {
		errorf("Copy(%q, ...) on missing source returned %v, want ErrNotExist", missing, err)
	}
	if err := s2.Move(ctx, strg, missing, "s2test-copymove-missing-dst.txt"); !errors.Is(err, s2.ErrNotExist) {
		errorf("Move(%q, ...) on missing source returned %v, want ErrNotExist", missing, err)
	}
	if err := s2.Move(ctx, strg, missing, missing); !errors.Is(err, s2.ErrNotExist) {
		errorf("Move(%q, %q) on missing source returned %v, want ErrNotExist", missing, missing, err)
	}

	if len(errs) > 0 {
		return fmt.Errorf("TestStorageCopyMove found %d errors:\n\t%s", len(errs), strings.Join(errs, "\n\t"))
	}
	return nil
}

// TestStorageDelete validates Delete and DeleteRecursive operations.
func TestStorageDelete(ctx context.Context, strg s2.Storage) error {
	var errs []string
	errorf := func(format string, args ...any) {
		errs = append(errs, fmt.Sprintf(format, args...))
	}

	// Single delete
	name := "s2test-delete.txt"
	if err := strg.Put(ctx, s2.NewObjectBytes(name, []byte("delete me"))); err != nil {
		return fmt.Errorf("Put(%q) failed: %w", name, err)
	}
	if err := strg.Delete(ctx, name); err != nil {
		return fmt.Errorf("Delete(%q) failed: %w", name, err)
	}
	if ok, _ := strg.Exists(ctx, name); ok {
		errorf("Delete(%q): object still exists", name)
	}

	// Deleting a non-existent object is a no-op and must not error.
	if err := strg.Delete(ctx, name); err != nil {
		errorf("Delete(%q) on already-deleted object returned %v, want nil", name, err)
	}

	// Recursive delete
	files := []string{
		"s2test-delrec/a.txt",
		"s2test-delrec/b.txt",
		"s2test-delrec/sub/c.txt",
	}
	for _, f := range files {
		if err := strg.Put(ctx, s2.NewObjectBytes(f, []byte("x"))); err != nil {
			return fmt.Errorf("Put(%q) failed: %w", f, err)
		}
	}
	if err := strg.DeleteRecursive(ctx, "s2test-delrec"); err != nil {
		return fmt.Errorf("DeleteRecursive(%q) failed: %w", "s2test-delrec", err)
	}
	for _, f := range files {
		if ok, _ := strg.Exists(ctx, f); ok {
			errorf("DeleteRecursive: %q still exists", f)
		}
	}

	// A trailing slash confines the prefix to that directory, sparing names that merely share it.
	nested := []string{"s2test-dir/a.txt", "s2test-dir/sub/b.txt"}
	sibling := "s2test-dir-sibling/c.txt"
	for _, f := range append(nested, sibling) {
		if err := strg.Put(ctx, s2.NewObjectBytes(f, []byte("x"))); err != nil {
			return fmt.Errorf("Put(%q) failed: %w", f, err)
		}
	}
	if err := strg.DeleteRecursive(ctx, "s2test-dir/"); err != nil {
		return fmt.Errorf("DeleteRecursive(%q) failed: %w", "s2test-dir/", err)
	}
	for _, f := range nested {
		if ok, _ := strg.Exists(ctx, f); ok {
			errorf("DeleteRecursive(%q): %q still exists", "s2test-dir/", f)
		}
	}
	if ok, _ := strg.Exists(ctx, "s2test-dir"); ok {
		errorf("DeleteRecursive(%q): the directory itself still exists", "s2test-dir/")
	}
	if ok, _ := strg.Exists(ctx, sibling); !ok {
		errorf("DeleteRecursive(%q) removed %q, which only shares the prefix", "s2test-dir/", sibling)
	}
	_ = strg.Delete(ctx, sibling)

	// A trailing-slash prefix does not select the object named without it.
	object := "s2test-delobj"
	if err := strg.Put(ctx, s2.NewObjectBytes(object, []byte("x"))); err != nil {
		return fmt.Errorf("Put(%q) failed: %w", object, err)
	}
	if err := strg.DeleteRecursive(ctx, object+"/"); err != nil {
		errorf("DeleteRecursive(%q) failed: %v", object+"/", err)
	}
	if ok, _ := strg.Exists(ctx, object); !ok {
		errorf("DeleteRecursive(%q) removed the object %q", object+"/", object)
	}
	_ = strg.Delete(ctx, object)

	// A prefix goes away with its last object, by Delete or by Move, as on S3.
	parent := "s2test-delprefix"
	for _, f := range []string{"keep.txt", "gone/a.txt", "gone/sub/b.txt", "kept/c.txt", "kept/sub/d.txt"} {
		if err := strg.Put(ctx, s2.NewObjectBytes(parent+"/"+f, []byte("x"))); err != nil {
			return fmt.Errorf("Put(%q) failed: %w", parent+"/"+f, err)
		}
	}
	checkPrefixes := func(step string, want ...string) {
		res, err := strg.List(ctx, s2.ListOptions{Prefix: parent})
		if err != nil {
			errorf("List(prefix=%q) %s failed: %v", parent, step, err)
			return
		}
		if !slices.Equal(res.CommonPrefixes, want) {
			errorf("List(prefix=%q) %s: prefixes %q, want %q", parent, step, res.CommonPrefixes, want)
		}
	}
	for _, f := range []string{"gone/a.txt", "gone/sub/b.txt", "kept/sub/d.txt"} {
		if err := strg.Delete(ctx, parent+"/"+f); err != nil {
			errorf("Delete(%q) failed: %v", parent+"/"+f, err)
		}
	}
	checkPrefixes("after Delete", parent+"/kept/")
	if err := s2.Move(ctx, strg, parent+"/kept/c.txt", parent+"/moved.txt"); err != nil {
		errorf("Move(%q) failed: %v", parent+"/kept/c.txt", err)
	}
	checkPrefixes("after Move")
	_ = strg.DeleteRecursive(ctx, parent+"/")

	if len(errs) > 0 {
		return fmt.Errorf("TestStorageDelete found %d errors:\n\t%s", len(errs), strings.Join(errs, "\n\t"))
	}
	return nil
}

// TestStoragePutMetadata validates PutMetadata replaces the user metadata and leaves the body, Content-Type and (unless WithOpaqueETag) the ETag alone.
func TestStoragePutMetadata(ctx context.Context, strg s2.Storage, opts ...Option) error {
	o := newOptions(opts)
	name := "s2test-putmeta.txt"
	body := []byte("metadata test")
	if err := strg.Put(ctx, s2.NewObjectBytes(name, body, s2.WithContentType("text/csv"), s2.WithMetadata(s2.Metadata{"stale": "x"}))); err != nil {
		return fmt.Errorf("Put(%q) failed: %w", name, err)
	}

	md := s2.Metadata{"author": "s2test", "version": "1"}
	if err := strg.PutMetadata(ctx, name, md); err != nil {
		return fmt.Errorf("PutMetadata(%q) failed: %w", name, err)
	}

	got, err := strg.Get(ctx, name)
	if err != nil {
		return fmt.Errorf("Get(%q) after PutMetadata failed: %w", name, err)
	}

	// Body should be unchanged
	rc, err := got.Open()
	if err != nil {
		return fmt.Errorf("Open(%q) failed: %w", name, err)
	}
	b, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(b) != string(body) {
		return fmt.Errorf("body changed after PutMetadata: got %q, want %q", string(b), string(body))
	}

	// Metadata should be updated
	v, ok := got.Metadata().Get("author")
	if !ok || v != "s2test" {
		return fmt.Errorf("metadata 'author' = %q (ok=%v), want 's2test'", v, ok)
	}
	v, ok = got.Metadata().Get("version")
	if !ok || v != "1" {
		return fmt.Errorf("metadata 'version' = %q (ok=%v), want '1'", v, ok)
	}

	if v, ok := got.Metadata().Get("stale"); ok {
		return fmt.Errorf("metadata 'stale' = %q after PutMetadata; it must replace, not merge", v)
	}

	// Only the user metadata is replaced.
	if ct := got.ContentType(); ct != "text/csv" {
		return fmt.Errorf("ContentType() after PutMetadata = %q, want %q", ct, "text/csv")
	}
	if err := o.etagError(fmt.Sprintf("Get(%q) after PutMetadata", name), got.ETag(), body); err != nil {
		return err
	}

	return nil
}

func quotedMD5(body []byte) string {
	sum := md5.Sum(body) // #nosec G401 -- S3-compatible ETag
	return `"` + hex.EncodeToString(sum[:]) + `"`
}

// TestStorageNameEscape validates that a name or prefix reaching outside the
// storage root reaches nothing. It writes a sibling of a Sub prefix, then
// drives every name-taking method of that Sub with "../<sibling>": each must
// fail or report nothing, and the sibling must survive untouched.
func TestStorageNameEscape(ctx context.Context, strg s2.Storage) error {
	var errs []string
	errorf := func(format string, args ...any) {
		errs = append(errs, fmt.Sprintf(format, args...))
	}

	const (
		dir     = "s2test-escape"
		sibling = "s2test-escape-sibling.txt"
		body    = "untouched"
	)
	// Both spellings: path.Clean absorbs a ".." against a leading "/", so the
	// rooted form escapes a guard that only looks at the cleaned name.
	escapes := []string{"../" + sibling, "/../" + sibling}
	if err := strg.Put(ctx, s2.NewObjectBytes(sibling, []byte(body))); err != nil {
		return fmt.Errorf("Put(%q) failed: %w", sibling, err)
	}
	if err := strg.Put(ctx, s2.NewObjectBytes(dir+"/inner.txt", []byte("inner"))); err != nil {
		return fmt.Errorf("Put(%q) failed: %w", dir+"/inner.txt", err)
	}
	sub, err := strg.Sub(ctx, dir)
	if err != nil {
		return fmt.Errorf("Sub(%q) failed: %w", dir, err)
	}
	// Decoys inside the Sub, under the names an escaping one folds to when a
	// backend cleans the path one level instead of rejecting it. Without them
	// a folding backend passes: nothing outside the root was touched. Each
	// carries a Content-Type and metadata, because a fold can land on a
	// backend's sidecar and take those alone.
	decoys := []string{sibling, "decoy.txt"}
	for _, name := range decoys {
		obj := s2.NewObjectBytes(name, []byte(body),
			s2.WithContentType("text/plain"),
			s2.WithMetadata(s2.Metadata{"decoy": "yes"}))
		if err := sub.Put(ctx, obj); err != nil {
			return fmt.Errorf("Sub(%q).Put(%q) failed: %w", dir, name, err)
		}
	}

	// Reads must not reach it. The error value is the backend's own.
	for _, escape := range escapes {
		if obj, err := sub.Get(ctx, escape); err == nil && obj != nil {
			errorf("Sub(%q).Get(%q) reached the object outside the root", dir, escape)
		}
		if ok, err := sub.Exists(ctx, escape); err == nil && ok {
			errorf("Sub(%q).Exists(%q) = true", dir, escape)
		}
		for _, prefix := range []string{escape, path.Dir(escape) + "/"} {
			if res, err := sub.List(ctx, s2.ListOptions{Prefix: prefix, Recursive: true}); err == nil && len(res.Objects) > 0 {
				errorf("Sub(%q).List(prefix=%q) returned %d objects", dir, prefix, len(res.Objects))
			}
		}
		// A Sub of a Sub must not escape either.
		if nested, err := sub.Sub(ctx, path.Dir(escape)); err == nil && nested != nil {
			if res, err := nested.List(ctx, s2.ListOptions{Recursive: true}); err == nil && len(res.Objects) > 0 {
				errorf("Sub(%q).Sub(%q) listed %d objects outside the root", dir, path.Dir(escape), len(res.Objects))
			}
		}
	}

	// Writes must not reach it either. Each is checked against the body below.
	// An escaping name is driven as the source as well as the destination: a
	// backend that validates only the destination still copies the outside
	// object in.
	copied, moved := "s2test-escape-copied.txt", "s2test-escape-moved.txt"
	for _, escape := range escapes {
		_ = sub.Put(ctx, s2.NewObjectBytes(escape, []byte("overwritten")))
		// s2.Upload, not only Put: a backend implementing Uploader writes
		// through Upload, and s2-server's PutObject, CopyObject destination
		// and CompleteMultipartUpload all take that path. A guard placed on
		// the Put wrapper alone leaves it open.
		_, _ = s2.Upload(ctx, sub, s2.NewObjectBytes(escape, []byte("uploaded")), s2.UploadOptions{})
		_ = sub.PutMetadata(ctx, escape, s2.Metadata{"escaped": "yes"})
		_ = sub.Copy(ctx, "inner.txt", escape)
		_ = sub.Copy(ctx, escape, copied)
		_ = s2.Move(ctx, sub, escape, moved)
		_ = sub.Delete(ctx, escape)
		_ = sub.DeleteRecursive(ctx, path.Dir(escape)+"/")
		if u, err := sub.SignedURL(ctx, s2.SignedURLOptions{Name: escape}); err == nil && u != "" {
			errorf("Sub(%q).SignedURL(%q) signed a name outside the root", dir, escape)
		}
	}
	// Nothing from outside may have landed inside under a name of its own.
	for _, name := range []string{copied, moved} {
		if ok, err := sub.Exists(ctx, name); err == nil && ok {
			errorf("Sub(%q).Exists(%q) = true: the object outside the root was brought in", dir, name)
			_ = sub.Delete(ctx, name)
		}
	}

	// A trailing "/" names a marker, never the object beside it; a backend joining with path.Join lands on that object and takes its metadata file with it.
	for _, name := range decoys {
		_ = sub.Delete(ctx, name+"/")
		_ = sub.PutMetadata(ctx, name+"/", s2.Metadata{"escaped": "yes"})
	}
	// "/" is a spelling of the root rather than a name, so nothing is there.
	if ok, err := sub.Exists(ctx, "/"); err == nil && ok {
		errorf("Sub(%q).Exists(%q) = true", dir, "/")
	}

	// The decoys must be intact too -- body, Content-Type and metadata: a
	// backend that folds an escaping name by one level lands on them rather
	// than outside the root.
	for _, name := range decoys {
		got, err := sub.Get(ctx, name)
		if err != nil {
			errorf("Sub(%q).Get(%q) did not survive the escape attempts: %v", dir, name, err)
			continue
		}
		if err := checkDecoy(got, body); err != nil {
			errorf("Sub(%q).Get(%q): %v", dir, name, err)
		}
	}

	// An empty prefix means everything inside the Sub, not everything whose
	// name starts with it: the root sibling is spelled dir+"-sibling.txt", and
	// a backend that joins without restoring the separator reaches it.
	if err := sub.DeleteRecursive(ctx, ""); err != nil {
		errorf("Sub(%q).DeleteRecursive(%q) failed: %v", dir, "", err)
	}

	got, err := strg.Get(ctx, sibling)
	if err != nil {
		errorf("%q did not survive the escape attempts: %v", sibling, err)
	} else {
		rc, err := got.Open()
		if err != nil {
			errorf("Open(%q) failed: %v", sibling, err)
		} else {
			b, err := io.ReadAll(rc)
			_ = rc.Close()
			if err != nil {
				errorf("reading %q failed: %v", sibling, err)
			} else if string(b) != body {
				errorf("%q is now %q, want %q", sibling, string(b), body)
			}
		}
		if v, ok := got.Metadata()["escaped"]; ok {
			errorf("%q gained metadata from outside the root: escaped=%q", sibling, v)
		}
	}

	if err := strg.Delete(ctx, sibling); err != nil {
		errorf("Delete(%q) failed: %v", sibling, err)
	}
	// With the trailing slash: DeleteRecursive matches the prefix by string,
	// and the caller may hold keys that merely start with dir -- this helper's
	// own sibling is named that way on purpose.
	if err := strg.DeleteRecursive(ctx, dir+"/"); err != nil {
		errorf("DeleteRecursive(%q) failed: %v", dir+"/", err)
	}

	if len(errs) > 0 {
		return fmt.Errorf("TestStorageNameEscape found %d errors:\n\t%s", len(errs), strings.Join(errs, "\n\t"))
	}
	return nil
}

// TestStorageSubConsistency validates that a Sub is a view of its parent: an object written, described or deleted through one is the same through the other,
// and its URI extends the parent's.
func TestStorageSubConsistency(ctx context.Context, strg s2.Storage) error {
	const dir = "s2test-sub"
	defer func() { _ = strg.DeleteRecursive(ctx, dir+"/") }()

	sub, err := strg.Sub(ctx, dir)
	if err != nil {
		return fmt.Errorf("Sub(%q) failed: %w", dir, err)
	}
	type view struct {
		label, tag string
		strg       s2.Storage
		prefix     string
	}
	root, inner := view{"root", "root", strg, dir + "/"}, view{fmt.Sprintf("Sub(%q)", dir), "sub", sub, ""}

	var errs []string
	errorf := func(format string, args ...any) {
		errs = append(errs, fmt.Sprintf(format, args...))
	}
	// A Sub's URI must extend its parent's, so URIs can be compared by prefix.
	switch u := strg.URI(); {
	case u == "":
	case !strings.HasSuffix(u, "/"):
		errorf("URI() = %q, want a trailing \"/\"", u)
	case sub.URI() != u+dir+"/":
		errorf("Sub(%q).URI() = %q under root URI %q, want %q", dir, sub.URI(), u, u+dir+"/")
	}
	// compare reports how name differs between the writer and the reader.
	compare := func(step string, writer, reader view, name string, md s2.Metadata) {
		want, err := writer.strg.Get(ctx, writer.prefix+name)
		if err != nil {
			errorf("%s: %s.Get(%q) failed: %v", step, writer.label, writer.prefix+name, err)
			return
		}
		got, err := reader.strg.Get(ctx, reader.prefix+name)
		if err != nil {
			errorf("%s: %s.Get(%q) failed: %v", step, reader.label, reader.prefix+name, err)
			return
		}
		if got.ETag() != want.ETag() {
			errorf("%s: %s.Get(%q).ETag() = %q, %s answers %q", step, reader.label, reader.prefix+name, got.ETag(), writer.label, want.ETag())
		}
		if got.ContentType() != want.ContentType() || got.ContentType() != "text/plain" {
			errorf("%s: %s.Get(%q).ContentType() = %q, %s answers %q, want %q", step, reader.label, reader.prefix+name, got.ContentType(), writer.label, want.ContentType(), "text/plain")
		}
		// The views must agree; the writer must hold md, perhaps beside keys of the backend's own.
		held := true
		for k, v := range md {
			if w, ok := want.Metadata().Get(k); !ok || w != v {
				held = false
			}
		}
		if !maps.Equal(got.Metadata(), want.Metadata()) || !held {
			errorf("%s: %s.Get(%q).Metadata() = %v, %s answers %v, want %v", step, reader.label, reader.prefix+name, got.Metadata(), writer.label, want.Metadata(), md)
		}
	}

	pairs := []struct {
		name           string
		writer, reader view
	}{
		{"a.txt", root, inner},
		{"b.txt", inner, root},
	}
	for _, p := range pairs {
		md := s2.Metadata{"writer": p.writer.tag}
		obj := s2.NewObjectBytes(p.writer.prefix+p.name, []byte("body of "+p.name), s2.WithContentType("text/plain"), s2.WithMetadata(md))
		if err := p.writer.strg.Put(ctx, obj); err != nil {
			return fmt.Errorf("%s.Put(%q) failed: %w", p.writer.label, obj.Name(), err)
		}
		compare("Put", p.writer, p.reader, p.name, md)
	}
	// PutMetadata through the other view than the one that wrote the object.
	for _, p := range pairs {
		md := s2.Metadata{"described": p.reader.tag}
		if err := p.reader.strg.PutMetadata(ctx, p.reader.prefix+p.name, md); err != nil {
			errorf("%s.PutMetadata(%q) failed: %v", p.reader.label, p.reader.prefix+p.name, err)
			continue
		}
		compare("PutMetadata", p.reader, p.writer, p.name, md)
	}

	// A non-recursive List of either view answers the same ETags.
	etags := make([]map[string]string, 2)
	for i, v := range []view{root, inner} {
		res, err := v.strg.List(ctx, s2.ListOptions{Prefix: v.prefix})
		if err != nil {
			errorf("%s.List(prefix=%q) failed: %v", v.label, v.prefix, err)
			continue
		}
		etags[i] = map[string]string{}
		for _, o := range res.Objects {
			etags[i][strings.TrimPrefix(o.Name(), v.prefix)] = o.ETag()
		}
	}
	if etags[0] != nil && etags[1] != nil {
		for _, p := range pairs {
			if e0, e1 := etags[0][p.name], etags[1][p.name]; e0 == "" || e0 != e1 {
				errorf("List: %s answers ETag %q for %q, %s answers %q", root.label, e0, p.name, inner.label, e1)
			}
		}
	}

	for _, p := range pairs {
		if err := p.reader.strg.Delete(ctx, p.reader.prefix+p.name); err != nil {
			errorf("%s.Delete(%q) failed: %v", p.reader.label, p.reader.prefix+p.name, err)
			continue
		}
		if ok, err := p.writer.strg.Exists(ctx, p.writer.prefix+p.name); err != nil || ok {
			errorf("%s.Exists(%q) after %s.Delete = %v, %v; want false", p.writer.label, p.writer.prefix+p.name, p.reader.label, ok, err)
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("TestStorageSubConsistency found %d errors:\n\t%s", len(errs), strings.Join(errs, "\n\t"))
	}
	return nil
}

// readBody returns obj's body.
func readBody(obj s2.Object) (string, error) {
	rc, err := obj.Open()
	if err != nil {
		return "", err
	}
	defer func() { _ = rc.Close() }()

	b, err := io.ReadAll(rc)
	return string(b), err
}

// checkDecoy reports how obj differs from the decoy TestStorageNameEscape wrote.
func checkDecoy(obj s2.Object, body string) error {
	b, err := readBody(obj)
	if err != nil {
		return fmt.Errorf("read failed: %w", err)
	}
	if b != body {
		return fmt.Errorf("body is %q, want %q", b, body)
	}
	if ct := obj.ContentType(); ct != "text/plain" {
		return fmt.Errorf("ContentType() is %q, want %q", ct, "text/plain")
	}
	if v := obj.Metadata()["decoy"]; v != "yes" {
		return fmt.Errorf("metadata decoy=%q, want %q", v, "yes")
	}
	return nil
}

// TestStorageDirMarker validates a zero-byte directory marker, a name ending in "/", against what AWS S3 and GCS do with one.
// It stores it as its own object, lists it before the keys under it, and deletes it alone.
func TestStorageDirMarker(ctx context.Context, strg s2.Storage) error {
	var errs []string
	errorf := func(format string, args ...any) {
		errs = append(errs, fmt.Sprintf(format, args...))
	}
	const base = "s2test-marker/"
	marker := base + "d/"
	emptyETag := `"d41d8cd98f00b204e9800998ecf8427e"`
	defer func() { _ = strg.DeleteRecursive(context.WithoutCancel(ctx), base) }()

	put := func(name string, body []byte, opts ...s2.ObjectOption) error {
		if err := strg.Put(ctx, s2.NewObjectBytes(name, body, opts...)); err != nil {
			return fmt.Errorf("Put(%q) failed: %w", name, err)
		}
		return nil
	}
	if err := put(marker, nil, s2.WithContentType("application/x-directory"), s2.WithMetadata(s2.Metadata{"k": "v"})); err != nil {
		return err
	}
	for _, name := range []string{base + "d-1", base + "d/!a", base + "d/a", base + "d0"} {
		if err := put(name, []byte("x")); err != nil {
			return err
		}
	}

	got, err := strg.Get(ctx, marker)
	if err != nil {
		return fmt.Errorf("Get(%q) failed: %w", marker, err)
	}
	if got.Name() != marker || got.Length() != 0 || got.ETag() != emptyETag {
		errorf("Get(%q) = name %q, length %d, ETag %s; want %q, 0, %s", marker, got.Name(), got.Length(), got.ETag(), marker, emptyETag)
	}
	if got.ContentType() != "application/x-directory" || got.Metadata()["k"] != "v" {
		errorf("Get(%q) = Content-Type %q, metadata %v; want the ones written", marker, got.ContentType(), got.Metadata())
	}
	if rc, err := got.Open(); err != nil {
		errorf("Get(%q).Open() failed: %v", marker, err)
	} else {
		if b, err := io.ReadAll(rc); err != nil || len(b) != 0 {
			errorf("Get(%q).Open() read %q, %v; want an empty body", marker, b, err)
		}
		_ = rc.Close()
	}
	if ok, err := strg.Exists(ctx, marker); err != nil || !ok {
		errorf("Exists(%q) = %v, %v; want true", marker, ok, err)
	}
	// A prefix holding keys has no marker unless one was written.
	if ok, err := strg.Exists(ctx, base); err != nil || ok {
		errorf("Exists(%q) = %v, %v; want false", base, ok, err)
	}
	if _, err := strg.Get(ctx, base); !errors.Is(err, s2.ErrNotExist) {
		errorf("Get(%q) = %v, want ErrNotExist", base, err)
	}
	if _, err := s2.Upload(ctx, strg, s2.NewObjectBytes(marker, nil), s2.UploadOptions{IfNoneMatch: "*"}); !errors.Is(err, s2.ErrPreconditionFailed) {
		errorf("Upload(%q, IfNoneMatch *) over the marker = %v, want ErrPreconditionFailed", marker, err)
	}

	names := func(objs []s2.Object) []string {
		out := make([]string, len(objs))
		for i, o := range objs {
			out[i] = o.Name()
		}
		return out
	}
	// Byte order, as S3 lists: "d-1" < "d/" < "d/!a" < "d0".
	wantAll := []string{base + "d-1", marker, base + "d/!a", base + "d/a", base + "d0"}
	res, err := strg.List(ctx, s2.ListOptions{Prefix: base, Recursive: true})
	if err != nil {
		return fmt.Errorf("List(%q, recursive) failed: %w", base, err)
	}
	if got := names(res.Objects); !slices.Equal(got, wantAll) {
		errorf("List(%q, recursive) = %v, want %v", base, got, wantAll)
	}
	res, err = strg.List(ctx, s2.ListOptions{Prefix: marker})
	if err != nil {
		return fmt.Errorf("List(%q) failed: %w", marker, err)
	}
	if got, want := names(res.Objects), []string{marker, base + "d/!a", base + "d/a"}; !slices.Equal(got, want) {
		errorf("List(%q) = %v, want %v", marker, got, want)
	}
	// A non-recursive listing reads its prefix as a directory, with or without the "/".
	res, err = strg.List(ctx, s2.ListOptions{Prefix: base + "d"})
	if err != nil {
		return fmt.Errorf("List(%q) failed: %w", base+"d", err)
	}
	if got, want := names(res.Objects), []string{marker, base + "d/!a", base + "d/a"}; !slices.Equal(got, want) {
		errorf("List(%q) = %v, want %v", base+"d", got, want)
	}
	paged := []string{}
	flat := s2.ListOptions{Prefix: marker, Limit: 1}
	for range 4 {
		res, err := strg.List(ctx, flat)
		if err != nil {
			return fmt.Errorf("List(%q, Limit 1) failed: %w", marker, err)
		}
		paged = append(paged, names(res.Objects)...)
		if res.NextAfter == "" {
			break
		}
		flat.After = res.NextAfter
	}
	if want := []string{marker, base + "d/!a", base + "d/a"}; !slices.Equal(paged, want) {
		errorf("List(%q) page by page = %v, want %v", marker, paged, want)
	}
	// One level up, the marker folds into its common prefix.
	res, err = strg.List(ctx, s2.ListOptions{Prefix: base})
	if err != nil {
		return fmt.Errorf("List(%q) failed: %w", base, err)
	}
	if got, want := names(res.Objects), []string{base + "d-1", base + "d0"}; !slices.Equal(got, want) || !slices.Equal(res.CommonPrefixes, []string{marker}) {
		errorf("List(%q) = %v, prefixes %v; want %v, prefixes [%s]", base, got, res.CommonPrefixes, want, marker)
	}
	// Page by page, and resumed right after the marker.
	paged = nil
	opts := s2.ListOptions{Prefix: base, Recursive: true, Limit: 1}
	for range len(wantAll) + 1 {
		res, err := strg.List(ctx, opts)
		if err != nil {
			return fmt.Errorf("List(%q, recursive, Limit 1) failed: %w", base, err)
		}
		paged = append(paged, names(res.Objects)...)
		if res.NextAfter == "" {
			break
		}
		opts.After = res.NextAfter
	}
	if !slices.Equal(paged, wantAll) {
		errorf("List(%q, recursive) page by page = %v, want %v", base, paged, wantAll)
	}
	res, err = strg.List(ctx, s2.ListOptions{Prefix: base, Recursive: true, StartAfter: marker})
	if err != nil {
		return fmt.Errorf("List(%q, StartAfter %q) failed: %w", base, marker, err)
	}
	if got, want := names(res.Objects), wantAll[2:]; !slices.Equal(got, want) {
		errorf("List(%q, StartAfter %q) = %v, want %v", base, marker, got, want)
	}
	if n, err := s2.Count(ctx, strg, s2.CountOptions{Prefix: marker}); err != nil || n.Objects != 3 {
		errorf("Count(%q) = %v, %v; want 3", marker, n.Objects, err)
	}
	if n, err := s2.Count(ctx, strg, s2.CountOptions{Prefix: marker, UpTo: 1}); err != nil || n.Objects != 1 || !n.Truncated {
		errorf("Count(%q, UpTo 1) = %+v, %v; want 1, truncated", marker, n, err)
	}

	// Inside a Sub of the marker's directory, the marker would be named "", which names nothing.
	sub, err := strg.Sub(ctx, base+"d")
	if err != nil {
		return fmt.Errorf("Sub(%q) failed: %w", base+"d", err)
	}
	res, err = sub.List(ctx, s2.ListOptions{Recursive: true})
	if err != nil {
		return fmt.Errorf("Sub(%q).List failed: %w", base+"d", err)
	}
	if got, want := names(res.Objects), []string{"!a", "a"}; !slices.Equal(got, want) {
		errorf("Sub(%q).List(recursive) = %v, want %v", base+"d", got, want)
	}

	if err := strg.PutMetadata(ctx, marker, s2.Metadata{"k": "w"}); err != nil {
		errorf("PutMetadata(%q) failed: %v", marker, err)
	} else if got, err := strg.Get(ctx, marker); err != nil || got.Metadata()["k"] != "w" {
		errorf("Get(%q) after PutMetadata = %v; want metadata k=w", marker, err)
	}
	copied, moved := base+"copied/", base+"moved/"
	if err := strg.Copy(ctx, marker, copied); err != nil {
		errorf("Copy(%q, %q) failed: %v", marker, copied, err)
	} else if got, err := strg.Get(ctx, copied); err != nil || got.Length() != 0 || got.Metadata()["k"] != "w" {
		errorf("Get(%q) after Copy = %v; want the marker's metadata", copied, err)
	}
	if err := s2.Move(ctx, strg, copied, moved); err != nil {
		errorf("Move(%q, %q) failed: %v", copied, moved, err)
	} else {
		if ok, _ := strg.Exists(ctx, copied); ok {
			errorf("Exists(%q) after Move = true", copied)
		}
		if got, err := strg.Get(ctx, moved); err != nil || got.Metadata()["k"] != "w" {
			errorf("Get(%q) after Move = %v; want the marker's metadata", moved, err)
		}
	}

	// A marker outlives the last key under it, and keeps its prefix listed.
	kept := base + "e/"
	if err := put(kept, nil); err != nil {
		return err
	}
	if err := put(kept+"x", []byte("x")); err != nil {
		return err
	}
	if err := strg.Delete(ctx, kept+"x"); err != nil {
		errorf("Delete(%q) failed: %v", kept+"x", err)
	}
	if ok, err := strg.Exists(ctx, kept); err != nil || !ok {
		errorf("Exists(%q) after deleting the last key under it = %v, %v; want true", kept, ok, err)
	}
	if res, err := strg.List(ctx, s2.ListOptions{Prefix: base}); err != nil || !slices.Contains(res.CommonPrefixes, kept) {
		errorf("List(%q) = prefixes %v, %v; want %q among them", base, res.CommonPrefixes, err, kept)
	}

	// A prefix selects by string, so one past the marker leaves it.
	if err := strg.DeleteRecursive(ctx, base+"d/a"); err != nil {
		errorf("DeleteRecursive(%q) failed: %v", base+"d/a", err)
	}
	for name, want := range map[string]bool{marker: true, base + "d/!a": true, base + "d/a": false} {
		if ok, err := strg.Exists(ctx, name); err != nil || ok != want {
			errorf("Exists(%q) after DeleteRecursive(%q) = %v, %v; want %v", name, base+"d/a", ok, err, want)
		}
	}

	// Deleting the marker leaves the keys under it, and deleting it again is a no-op.
	for range 2 {
		if err := strg.Delete(ctx, marker); err != nil {
			errorf("Delete(%q) failed: %v", marker, err)
		}
	}
	if ok, _ := strg.Exists(ctx, marker); ok {
		errorf("Exists(%q) after Delete = true", marker)
	}
	if ok, err := strg.Exists(ctx, base+"d/!a"); err != nil || !ok {
		errorf("Exists(%q) after deleting the marker = %v, %v; want true", base+"d/!a", ok, err)
	}
	// DeleteRecursive over the prefix takes a marker with the rest.
	if err := put(marker, nil); err != nil {
		return err
	}
	if err := strg.DeleteRecursive(ctx, marker); err != nil {
		errorf("DeleteRecursive(%q) failed: %v", marker, err)
	}
	if n, err := s2.Count(ctx, strg, s2.CountOptions{Prefix: marker}); err != nil || n.Objects != 0 {
		errorf("Count(%q) after DeleteRecursive = %v, %v; want 0", marker, n.Objects, err)
	}
	// So does emptying a Sub of its directory, though the Sub never lists it.
	if err := put(marker, nil); err != nil {
		return err
	}
	if err := put(base+"d/z", []byte("z")); err != nil {
		return err
	}
	if err := sub.DeleteRecursive(ctx, ""); err != nil {
		errorf("Sub(%q).DeleteRecursive(\"\") failed: %v", base+"d", err)
	}
	if ok, err := strg.Exists(ctx, marker); err != nil || ok {
		errorf("Exists(%q) after Sub(%q).DeleteRecursive(\"\") = %v, %v; want false", marker, base+"d", ok, err)
	}
	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "\n"))
	}
	return nil
}

// TestStorageDirMarkerBesideObject validates that "x" and the marker "x/" are two objects, as on S3, for a backend that holds both.
// A backend joining names with path.Join folds "x/" onto "x" and fails it.
func TestStorageDirMarkerBesideObject(ctx context.Context, strg s2.Storage) error {
	const object, marker = "s2test-beside", "s2test-beside/"
	defer func() {
		ctx := context.WithoutCancel(ctx)
		_ = strg.Delete(ctx, object)
		_ = strg.Delete(ctx, marker)
	}()

	if err := strg.Put(ctx, s2.NewObjectBytes(object, []byte("object"))); err != nil {
		return fmt.Errorf("Put(%q) failed: %w", object, err)
	}
	if ok, err := strg.Exists(ctx, marker); err != nil || ok {
		return fmt.Errorf("Exists(%q) beside %q alone = %v, %v; want false", marker, object, ok, err)
	}
	if err := strg.Put(ctx, s2.NewObjectBytes(marker, nil)); err != nil {
		return fmt.Errorf("Put(%q) failed: %w", marker, err)
	}
	if err := strg.PutMetadata(ctx, marker, s2.Metadata{"k": "marker"}); err != nil {
		return fmt.Errorf("PutMetadata(%q) failed: %w", marker, err)
	}
	if err := strg.Delete(ctx, marker); err != nil {
		return fmt.Errorf("Delete(%q) failed: %w", marker, err)
	}
	got, err := strg.Get(ctx, object)
	if err != nil {
		return fmt.Errorf("Get(%q) after writing and deleting %q: %w", object, marker, err)
	}
	if got.Length() != uint64(len("object")) || got.Metadata()["k"] != "" {
		return fmt.Errorf("Get(%q) = length %d, metadata %v: the operations on %q reached it", object, got.Length(), got.Metadata(), marker)
	}
	return nil
}
