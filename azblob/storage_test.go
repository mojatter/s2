package azblob

import (
	"bytes"
	"context"
	"crypto/md5" // #nosec G501 -- mirrors sdkClient's Content-MD5
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"

	"github.com/mojatter/s2"
	"github.com/mojatter/s2/s2test"
	"github.com/stretchr/testify/suite"
)

// --- mock ---

type mockBlob struct {
	container   string
	key         string
	body        []byte
	modified    time.Time
	metadata    map[string]*string
	etag        string
	contentType string
	contentMD5  []byte
	// accessTier "Archive" answers a download, or a copy from the blob, with BlobArchived.
	accessTier string
	// pendingCopy answers a copy from or onto the blob with PendingCopyOperation, as a rehydration or a copy in flight does.
	pendingCopy bool
	// archiveStatus is what the properties and a listing report while the blob rehydrates.
	archiveStatus string
}

type mockAzblobClient struct {
	mu     sync.RWMutex
	blobs  map[string]*mockBlob // keyed by "container/key"
	svcURL string
	// onProperties runs after reading properties, to simulate a racing writer.
	onProperties func()
	// stuckMarker hands a continued listing back its own marker, as a broken endpoint might.
	stuckMarker bool
	// omitETag reports properties without Azure's ETag, as an endpoint that lacks one would.
	omitETag bool
	// etags counts writes, so no two writes share an ETag whatever the clock's resolution.
	etags atomic.Uint64
	// preconditionOnMissing answers If-Match on a missing blob with 412, as Azurite does.
	preconditionOnMissing bool
}

func newMockAzblobClient() *mockAzblobClient {
	return &mockAzblobClient{
		blobs:  make(map[string]*mockBlob),
		svcURL: "https://mockaccount.blob.core.windows.net/",
	}
}

func (m *mockAzblobClient) blobKey(container, key string) string {
	return container + "/" + key
}

func (m *mockAzblobClient) put(container, key string, body []byte, metadata map[string]*string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.blobs[m.blobKey(container, key)] = &mockBlob{
		container: container,
		key:       key,
		body:      body,
		modified:  time.Now(),
		metadata:  metadata,
		etag:      m.nextETag(),
	}
}

func (m *mockAzblobClient) nextETag() string {
	return fmt.Sprintf("0x%X", m.etags.Add(1))
}

func (m *mockAzblobClient) get(container, key string) (*mockBlob, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	b, ok := m.blobs[m.blobKey(container, key)]
	return b, ok
}

func (m *mockAzblobClient) del(container, key string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.blobs, m.blobKey(container, key))
}

func (m *mockAzblobClient) serviceURL() string {
	return m.svcURL
}

func (m *mockAzblobClient) getProperties(_ context.Context, container, blobName string) (blobProps, error) {
	b, ok := m.get(container, blobName)
	if m.onProperties != nil {
		m.onProperties()
	}
	if !ok {
		return blobProps{}, newBlobNotFoundError()
	}
	// The service quotes the ETag here and not in a listing.
	etag := `"` + b.etag + `"`
	if m.omitETag {
		etag = ""
	}
	return blobProps{
		contentLength: int64(len(b.body)),
		lastModified:  b.modified,
		metadata:      b.metadata,
		etag:          etag,
		contentType:   b.contentType,
		contentMD5:    b.contentMD5,
		accessTier:    b.accessTier,
		archiveStatus: b.archiveStatus,
	}, nil
}

func (m *mockAzblobClient) downloadStream(_ context.Context, container, blobName string, offset, count int64, ifMatch string) (io.ReadCloser, error) {
	b, ok := m.get(container, blobName)
	if !ok && ifMatch != "" && m.preconditionOnMissing {
		return nil, &azcore.ResponseError{ErrorCode: string(bloberror.ConditionNotMet), StatusCode: http.StatusPreconditionFailed}
	}
	if !ok {
		return nil, newBlobNotFoundError()
	}
	if ifMatch != "" && strings.Trim(ifMatch, `"`) != b.etag {
		return nil, &azcore.ResponseError{ErrorCode: string(bloberror.ConditionNotMet), StatusCode: http.StatusPreconditionFailed}
	}
	if b.accessTier == "Archive" {
		return nil, newBlobArchivedError()
	}
	body := b.body
	if offset > 0 || count > 0 {
		end := offset + count
		if int(end) > len(body) {
			end = int64(len(body))
		}
		body = body[offset:end]
	}
	return io.NopCloser(bytes.NewReader(body)), nil
}

func (m *mockAzblobClient) upload(_ context.Context, container, blobName string, body io.Reader, metadata map[string]*string, contentType string, ifMatch, ifNoneMatch string) (string, error) {
	data, err := io.ReadAll(body)
	if err != nil {
		return "", err
	}
	// The service judges the access conditions when the upload commits.
	cur, exists := m.get(container, blobName)
	if ifNoneMatch == "*" && exists {
		return "", &azcore.ResponseError{ErrorCode: string(bloberror.BlobAlreadyExists), StatusCode: http.StatusConflict}
	}
	// Azurite answers a missing blob under If-Match with ConditionNotMet; the service may say BlobNotFound.
	if ifMatch != "" && !exists && !m.preconditionOnMissing {
		return "", &azcore.ResponseError{ErrorCode: string(bloberror.BlobNotFound), StatusCode: http.StatusNotFound}
	}
	if ifMatch != "" && (!exists || strings.Trim(ifMatch, `"`) != cur.etag) {
		return "", &azcore.ResponseError{ErrorCode: string(bloberror.ConditionNotMet), StatusCode: http.StatusPreconditionFailed}
	}
	m.put(container, blobName, data, metadata)
	b, _ := m.get(container, blobName)
	sum := md5.Sum(data) // #nosec G401 -- mirrors sdkClient's Content-MD5
	b.contentType, b.contentMD5 = contentType, sum[:]
	return blobETag(sum[:], ""), nil
}

func (m *mockAzblobClient) deleteBlob(_ context.Context, container, blobName string) error {
	_, ok := m.get(container, blobName)
	if !ok {
		return newBlobNotFoundError()
	}
	m.del(container, blobName)
	return nil
}

func (m *mockAzblobClient) setMetadata(_ context.Context, container, blobName string, metadata map[string]*string) error {
	b, ok := m.get(container, blobName)
	if !ok {
		return newBlobNotFoundError()
	}
	b.metadata = metadata
	b.etag = m.nextETag()
	return nil
}

func (m *mockAzblobClient) copyBlob(_ context.Context, container, src, dst string) error {
	b, ok := m.get(container, src)
	if !ok {
		return newBlobNotFoundError()
	}
	if d, ok := m.get(container, dst); b.pendingCopy || ok && d.pendingCopy {
		return &azcore.ResponseError{ErrorCode: string(bloberror.PendingCopyOperation), StatusCode: http.StatusConflict}
	}
	if b.accessTier == "Archive" {
		return newBlobArchivedError()
	}
	body := make([]byte, len(b.body))
	copy(body, b.body)
	var meta map[string]*string
	if b.metadata != nil {
		meta = make(map[string]*string, len(b.metadata))
		for k, v := range b.metadata {
			v := *v
			meta[k] = &v
		}
	}
	m.put(container, dst, body, meta)
	d, _ := m.get(container, dst)
	d.contentType, d.contentMD5 = b.contentType, b.contentMD5
	return nil
}

// mockMarkerPrefix marks the mock's markers. Azure's are opaque, so the mock
// rejects anything it did not hand out itself.
const mockMarkerPrefix = "mock-marker:"

func (m *mockAzblobClient) listBlobs(_ context.Context, ctr, prefix string, maxResults int32, marker string) (listBlobsResult, error) {
	return m.doList(ctr, prefix, "", maxResults, marker)
}

func (m *mockAzblobClient) listBlobsHierarchy(_ context.Context, ctr, prefix, delimiter string, maxResults int32, marker string) (listBlobsResult, error) {
	return m.doList(ctr, prefix, delimiter, maxResults, marker)
}

func (m *mockAzblobClient) doList(ctr, prefix, delimiter string, maxResults int32, marker string) (listBlobsResult, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	// The marker names the page's first key, inclusive.
	from := ""
	if marker != "" {
		key, ok := strings.CutPrefix(marker, mockMarkerPrefix)
		if !ok {
			return listBlobsResult{}, fmt.Errorf("invalid marker %q", marker)
		}
		from = key
	}

	var keys []string
	for k := range m.blobs {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	// Blob prefixes count toward maxresults, as in the real service.
	var result listBlobsResult
	var n int32
	last := ""
	for _, objPath := range keys {
		b := m.blobs[objPath]
		if b.container != ctr {
			continue
		}
		if !strings.HasPrefix(b.key, prefix) {
			continue
		}
		if from != "" && b.key < from {
			continue
		}

		// A key with the delimiter past the prefix rolls up, even one ending at it, as in the real service.
		entry, rolled := b.key, false
		if delimiter != "" {
			if idx := strings.Index(b.key[len(prefix):], delimiter); idx >= 0 {
				entry, rolled = b.key[:len(prefix)+idx+len(delimiter)], true
			}
		}
		if entry == last {
			continue
		}
		if n >= maxResults {
			result.nextMarker = mockMarkerPrefix + entry
			if m.stuckMarker && marker != "" {
				result.nextMarker = marker
			}
			break
		}
		n++
		last = entry
		if rolled {
			result.prefixes = append(result.prefixes, entry)
			continue
		}

		result.items = append(result.items, blobItem{
			name:          b.key,
			contentLength: int64(len(b.body)),
			lastModified:  b.modified,
			metadata:      b.metadata,
			etag:          b.etag,
			contentType:   b.contentType,
			contentMD5:    b.contentMD5,
			accessTier:    b.accessTier,
			archiveStatus: b.archiveStatus,
		})
	}
	return result, nil
}

func (m *mockAzblobClient) signedURL(container, blobName string, _ string, _ time.Time) (string, error) {
	return fmt.Sprintf("https://mockaccount.blob.core.windows.net/%s/%s?signed", container, blobName), nil
}

// newBlobNotFoundError returns an error that bloberror.HasCode recognizes as BlobNotFound.
// bloberror.HasCode checks for *azcore.ResponseError via errors.As.
func newBlobNotFoundError() error {
	return &azcore.ResponseError{ErrorCode: "BlobNotFound"}
}

func newBlobArchivedError() error {
	return &azcore.ResponseError{ErrorCode: string(bloberror.BlobArchived), StatusCode: http.StatusConflict}
}

// --- test suite ---

type StorageTestSuite struct {
	suite.Suite
}

func TestStorageTestSuite(t *testing.T) {
	suite.Run(t, &StorageTestSuite{})
}

func (s *StorageTestSuite) testMockStorage() (*mockAzblobClient, s2.Storage) {
	m := newMockAzblobClient()
	files := map[string][]byte{
		"a.txt":     []byte("a"),
		"b.txt":     []byte("b"),
		"cc/c1.txt": []byte("c1"),
		"cc/c2.txt": []byte("c2"),
	}
	for key, b := range files {
		m.put("mycontainer", key, b, nil)
	}
	return m, &azblobStorage{
		client:    m,
		container: "mycontainer",
		uri:       s2.JoinURI(m.serviceURL(), "mycontainer"),
	}
}

func objectNames(objs []s2.Object) []string {
	names := make([]string, 0, len(objs))
	for _, obj := range objs {
		names = append(names, obj.Name())
	}
	return names
}

// A recursive listing matches the caller's prefix by string, but the storage
// prefix must still confine it to its own directory.
func (s *StorageTestSuite) TestListRecursivePrefixIsNotADirectory() {
	testCases := []struct {
		caseName    string
		storePrefix string
		optsPrefix  string
		want        []string
	}{
		{
			caseName:   "the caller's prefix reaches a sibling",
			optsPrefix: "cc",
			want:       []string{"cc.txt", "cc/c1.txt", "cc/c2.txt"},
		},
		{
			caseName:   "a trailing slash confines it",
			optsPrefix: "cc/",
			want:       []string{"cc/c1.txt", "cc/c2.txt"},
		},
		{
			caseName:    "the storage prefix never reaches a sibling",
			storePrefix: "cc",
			want:        []string{"c1.txt", "c2.txt"},
		},
	}
	for _, tc := range testCases {
		s.Run(tc.caseName, func() {
			m, strg := s.testMockStorage()
			m.put("mycontainer", "cc.txt", []byte("sibling"), nil)
			strg.(*azblobStorage).prefix = tc.storePrefix
			ctx := context.Background()

			res, err := strg.List(ctx, s2.ListOptions{Prefix: tc.optsPrefix, Recursive: true})
			s.Require().NoError(err)
			s.Equal(tc.want, objectNames(res.Objects))
		})
	}
}

func (s *StorageTestSuite) TestNewStorageError() {
	s.Run("empty root", func() {
		_, err := NewStorage(context.Background(), s2.Config{})
		s.Require().ErrorIs(err, ErrRequiredConfigRoot)
	})

	s.Run("no account name or connection string", func() {
		_, err := NewStorage(context.Background(), s2.Config{
			Type:   s2.TypeAzblob,
			Root:   "my-container",
			Azblob: &s2.AzblobConfig{},
		})
		s.Require().ErrorIs(err, ErrRequiredAccountName)
	})
}

func (s *StorageTestSuite) TestNewStorage() {
	testCases := []struct {
		caseName      string
		cfg           s2.Config
		wantContainer string
		wantPrefix    string
		wantURI       string
	}{
		{
			caseName: "container only",
			cfg: s2.Config{
				Type:   s2.TypeAzblob,
				Root:   "my-container",
				Azblob: &s2.AzblobConfig{AccountName: "test", AccountKey: "dGVzdA=="},
			},
			wantContainer: "my-container",
			wantPrefix:    "",
			wantURI:       "https://test.blob.core.windows.net/my-container/",
		},
		{
			caseName: "container with prefix",
			cfg: s2.Config{
				Type:   s2.TypeAzblob,
				Root:   "my-container/some/prefix",
				Azblob: &s2.AzblobConfig{AccountName: "test", AccountKey: "dGVzdA=="},
			},
			wantContainer: "my-container",
			wantPrefix:    "some/prefix",
			wantURI:       "https://test.blob.core.windows.net/my-container/some/prefix/",
		},
		{
			caseName: "connection string drops its key",
			cfg: s2.Config{
				Type:   s2.TypeAzblob,
				Root:   "my-container",
				Azblob: &s2.AzblobConfig{ConnectionString: "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=dGVzdA==;BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;"},
			},
			wantContainer: "my-container",
			wantURI:       "http://127.0.0.1:10000/devstoreaccount1/my-container/",
		},
		{
			caseName: "root with slashes trimmed",
			cfg: s2.Config{
				Type:   s2.TypeAzblob,
				Root:   "/my-container/pfx/",
				Azblob: &s2.AzblobConfig{AccountName: "test", AccountKey: "dGVzdA=="},
			},
			wantContainer: "my-container",
			wantPrefix:    "pfx",
			wantURI:       "https://test.blob.core.windows.net/my-container/pfx/",
		},
	}

	for _, tc := range testCases {
		s.Run(tc.caseName, func() {
			strg, err := NewStorage(context.Background(), tc.cfg)
			s.Require().NoError(err)

			st := strg.(*azblobStorage)
			s.Equal(tc.wantContainer, st.container)
			s.Equal(tc.wantPrefix, st.prefix)
			s.NotNil(st.client)
			s.Equal(tc.wantURI, st.URI())
		})
	}
}

func (s *StorageTestSuite) TestS2TestList() {
	_, strg := s.testMockStorage()
	ctx := context.Background()

	err := s2test.TestStorageListRecursive(ctx, strg, "a.txt", "b.txt", "cc/c1.txt", "cc/c2.txt")
	s.Require().NoError(err)

	err = s2test.TestStorageListRecursivePrefix(ctx, strg)
	s.Require().NoError(err)

	err = s2test.TestStorageList(ctx, strg, "", "a.txt", "b.txt")
	s.Require().NoError(err)

	err = s2test.TestStorageList(ctx, strg, "cc", "cc/c1.txt", "cc/c2.txt")
	s.Require().NoError(err)

	s.Require().NoError(s2test.TestStorageListDefaultPage(ctx, strg))

	s.Require().NoError(s2test.TestStorageCount(ctx, strg))

	s.Require().NoError(s2test.TestStorageOpen(ctx, strg))
	// Hiding Opener runs the same checks through the Get fallback.
	s.Require().NoError(s2test.TestStorageOpen(ctx, struct{ s2.Storage }{strg}))

	s.Require().NoError(s2test.TestStorageStat(ctx, strg))
	// Hiding Stater runs the same checks through the Get fallback.
	s.Require().NoError(s2test.TestStorageStat(ctx, struct{ s2.Storage }{strg}))
}

// TestListStartAfter covers the emulated start-after: the backend pages from
// the start and drops the names before the key.
func (s *StorageTestSuite) TestListStartAfter() {
	testCases := []struct {
		caseName     string
		prefix       string
		after        string
		startAfter   string
		limit        int
		flat         bool
		want         []string
		wantPrefixes []string
	}{
		{
			caseName:   "skips names up to the key",
			startAfter: "a.txt",
			want:       []string{"b.txt", "cc/c1.txt", "cc/c2.txt"},
		},
		{
			caseName:   "pages past a fully skipped page",
			startAfter: "b.txt",
			limit:      1,
			want:       []string{"cc/c1.txt"},
		},
		{
			caseName:   "resolves the key against the storage prefix",
			prefix:     "cc",
			startAfter: "c1.txt",
			want:       []string{"c2.txt"},
		},
		{
			caseName:   "after wins over start after",
			after:      mockMarkerPrefix + "b.txt",
			startAfter: "cc/c2.txt",
			want:       []string{"b.txt", "cc/c1.txt", "cc/c2.txt"},
		},
		{
			caseName:     "drops the prefix holding the key",
			startAfter:   "cc/c1.txt",
			flat:         true,
			want:         []string{},
			wantPrefixes: []string{},
		},
		{
			caseName:     "keeps a prefix sorting after the key",
			startAfter:   "cc",
			flat:         true,
			want:         []string{},
			wantPrefixes: []string{"cc/"},
		},
	}
	for _, tc := range testCases {
		s.Run(tc.caseName, func() {
			_, strg := s.testMockStorage()
			strg.(*azblobStorage).prefix = tc.prefix

			res, err := strg.List(context.Background(), s2.ListOptions{
				After:      tc.after,
				StartAfter: tc.startAfter,
				Limit:      tc.limit,
				Recursive:  !tc.flat,
			})
			s.Require().NoError(err)
			got := make([]string, 0, len(res.Objects))
			for _, obj := range res.Objects {
				got = append(got, obj.Name())
			}
			s.Equal(tc.want, got)
			if tc.wantPrefixes != nil {
				s.Equal(tc.wantPrefixes, res.CommonPrefixes)
			}
		})
	}
}

// TestListPrefixesAreRelative pins that CommonPrefixes drop the storage
// prefix, as object names do.
func (s *StorageTestSuite) TestListPrefixesAreRelative() {
	m, strg := s.testMockStorage()
	m.put("mycontainer", "cc/dd/x.txt", []byte("x"), nil)
	strg.(*azblobStorage).prefix = "cc"

	res, err := strg.List(context.Background(), s2.ListOptions{})
	s.Require().NoError(err)
	s.Equal([]string{"dd/"}, res.CommonPrefixes)
}

// A key ending in "/" is a directory marker, listed as any key; only the storage prefix's own is hidden, as its name would be "".
func (s *StorageTestSuite) TestListDirMarkers() {
	testCases := []struct {
		caseName     string
		prefix       string
		keys         map[string]string
		opts         s2.ListOptions
		stuck        bool
		want         []string
		wantPrefixes []string
		wantErr      string
	}{
		{caseName: "zero-byte marker", keys: map[string]string{"photos/": "", "photos/a.jpg": "a"}, opts: s2.ListOptions{Recursive: true}, want: []string{"photos/", "photos/a.jpg"}},
		{caseName: "marker with a body", keys: map[string]string{"photos/": "DATA"}, opts: s2.ListOptions{Recursive: true}, want: []string{"photos/"}},
		{caseName: "delimited listing of the marked prefix", keys: map[string]string{"photos/": "", "photos/a.jpg": "a"}, opts: s2.ListOptions{Prefix: "photos/"}, want: []string{"photos/", "photos/a.jpg"}},
		{caseName: "storage prefix's own marker", prefix: "b1", keys: map[string]string{"b1/": "", "b1/a.txt": "a"}, opts: s2.ListOptions{Recursive: true}, want: []string{"a.txt"}},
		{caseName: "page of the own marker only", prefix: "b1", keys: map[string]string{"b1/": "", "b1/a.txt": "a"}, opts: s2.ListOptions{Recursive: true, Limit: 1}, want: []string{"a.txt"}},
		{caseName: "markers across pages", keys: map[string]string{"a/": "", "b/": "", "c.txt": "c"}, opts: s2.ListOptions{Recursive: true, Limit: 1}, want: []string{"a/", "b/", "c.txt"}},
		{caseName: "marker-only prefix lists as a common prefix", keys: map[string]string{"photos/": ""}, want: []string{}, wantPrefixes: []string{"photos/"}},
		{caseName: "marker beside the object of its name", keys: map[string]string{"photos": "n", "photos/": ""}, opts: s2.ListOptions{Recursive: true}, want: []string{"photos", "photos/"}},
		{caseName: "token that does not advance", prefix: "b1", keys: map[string]string{"b1/": "", "b1/c.txt": "c"}, opts: s2.ListOptions{Recursive: true, Limit: 1, After: mockMarkerPrefix + "b1/"}, stuck: true, wantErr: "does not advance"},
	}
	for _, tc := range testCases {
		s.Run(tc.caseName, func() {
			m := newMockAzblobClient()
			m.stuckMarker = tc.stuck
			for k, v := range tc.keys {
				m.put("mycontainer", k, []byte(v), nil)
			}
			strg := &azblobStorage{client: m, container: "mycontainer", prefix: tc.prefix}
			ctx := context.Background()

			got, prefixes := []string{}, []string{}
			opts := tc.opts
			for {
				res, err := strg.List(ctx, opts)
				if tc.wantErr != "" && err != nil {
					s.ErrorContains(err, tc.wantErr)
					return
				}
				s.Require().NoError(err)
				got = append(got, objectNames(res.Objects)...)
				prefixes = append(prefixes, res.CommonPrefixes...)
				if res.NextAfter == "" {
					break
				}
				s.NotEmpty(res.Objects, "a page with NextAfter is empty")
				opts.After = res.NextAfter
			}
			s.Empty(tc.wantErr, "List did not fail")
			s.Equal(tc.want, got)
			if tc.wantPrefixes != nil {
				s.Equal(tc.wantPrefixes, prefixes)
			}
		})
	}
	s.Run("DeleteRecursive removes a marker", func() {
		m := newMockAzblobClient()
		m.put("mycontainer", "photos/", nil, nil)
		m.put("mycontainer", "photos/a.jpg", []byte("a"), nil)
		strg := &azblobStorage{client: m, container: "mycontainer"}

		s.Require().NoError(strg.DeleteRecursive(context.Background(), "photos"))
		s.Empty(m.blobs)
	})
}

func (s *StorageTestSuite) TestS2TestGetPut() {
	_, strg := s.testMockStorage()
	s.Require().NoError(s2test.TestStorageGetPut(context.Background(), strg))
}

func (s *StorageTestSuite) TestS2TestOpenSinceGet() {
	_, strg := s.testMockStorage()
	s.Require().NoError(s2test.TestStorageOpenSinceGet(context.Background(), strg))
}

func (s *StorageTestSuite) TestS2TestUploadConditions() {
	_, strg := s.testMockStorage()
	s.Require().NoError(s2test.TestStorageUploadConditions(context.Background(), strg))
}

// An IfMatch read that reports no ETag cannot hold the commit, so it is refused rather than written unconditionally.
func (s *StorageTestSuite) TestUploadIfMatchRefusesWithoutVersion() {
	m, strg := s.testMockStorage()
	ctx := context.Background()
	res, err := s2.Upload(ctx, strg, s2.NewObjectBytes("k.txt", []byte("first")), s2.UploadOptions{})
	s.Require().NoError(err)
	m.omitETag = true

	_, err = s2.Upload(ctx, strg, s2.NewObjectBytes("k.txt", []byte("mine")), s2.UploadOptions{IfMatch: res.ETag})

	s.ErrorIs(err, errors.ErrUnsupported)
	b, _ := m.get("mycontainer", "k.txt")
	s.Equal("first", string(b.body))
}

// A write landing between the ETag check and the commit fails the conditional Upload instead of being overwritten.
func (s *StorageTestSuite) TestUploadConditionsDetectConcurrentWrite() {
	testCases := []struct {
		caseName              string
		race                  func(m *mockAzblobClient)
		preconditionOnMissing bool
	}{
		{caseName: "overwritten", race: func(m *mockAzblobClient) { m.put("mycontainer", "k.txt", []byte("raced"), nil) }},
		{caseName: "deleted, answered BlobNotFound", race: func(m *mockAzblobClient) { m.del("mycontainer", "k.txt") }},
		{caseName: "deleted, answered ConditionNotMet as Azurite does", race: func(m *mockAzblobClient) { m.del("mycontainer", "k.txt") }, preconditionOnMissing: true},
	}
	for _, tc := range testCases {
		s.Run(tc.caseName, func() {
			m, strg := s.testMockStorage()
			m.preconditionOnMissing = tc.preconditionOnMissing
			ctx := context.Background()
			res, err := s2.Upload(ctx, strg, s2.NewObjectBytes("k.txt", []byte("first")), s2.UploadOptions{})
			s.Require().NoError(err)
			m.onProperties = func() {
				m.onProperties = nil
				tc.race(m)
			}

			_, err = s2.Upload(ctx, strg, s2.NewObjectBytes("k.txt", []byte("mine")), s2.UploadOptions{IfMatch: res.ETag})

			s.ErrorIs(err, s2.ErrPreconditionFailed)
			if b, ok := m.get("mycontainer", "k.txt"); ok {
				s.Equal("raced", string(b.body))
			}
		})
	}
}

func (s *StorageTestSuite) TestS2TestGetNotExist() {
	_, strg := s.testMockStorage()
	s.Require().NoError(s2test.TestStorageGetNotExist(context.Background(), strg))
}

func (s *StorageTestSuite) TestS2TestExists() {
	_, strg := s.testMockStorage()
	s.Require().NoError(s2test.TestStorageExists(context.Background(), strg))
}

func (s *StorageTestSuite) TestS2TestObjectConcurrency() {
	_, strg := s.testMockStorage()
	s.Require().NoError(s2test.TestStorageObjectConcurrency(context.Background(), strg))
}

func (s *StorageTestSuite) TestS2TestCopyMove() {
	_, strg := s.testMockStorage()
	s.Require().NoError(s2test.TestStorageCopyMove(context.Background(), strg))
}

func (s *StorageTestSuite) TestS2TestDelete() {
	testCases := []struct {
		caseName string
		prefix   string
	}{
		{caseName: "no prefix"},
		{caseName: "with prefix", prefix: "pfx"},
	}
	for _, tc := range testCases {
		s.Run(tc.caseName, func() {
			_, strg := s.testMockStorage()
			strg.(*azblobStorage).prefix = tc.prefix
			s.Require().NoError(s2test.TestStorageDelete(context.Background(), strg))
		})
	}
}

func (s *StorageTestSuite) TestS2TestNameEscape() {
	testCases := []struct {
		caseName string
		prefix   string
	}{
		{caseName: "no prefix"},
		{caseName: "with prefix", prefix: "pfx"},
	}
	for _, tc := range testCases {
		s.Run(tc.caseName, func() {
			_, strg := s.testMockStorage()
			strg.(*azblobStorage).prefix = tc.prefix
			s.Require().NoError(s2test.TestStorageNameEscape(context.Background(), strg))
		})
	}
}

func (s *StorageTestSuite) TestS2TestDirMarker() {
	testCases := []struct {
		caseName string
		prefix   string
	}{
		{caseName: "no prefix"},
		{caseName: "with prefix", prefix: "pfx"},
	}
	for _, tc := range testCases {
		s.Run(tc.caseName, func() {
			_, strg := s.testMockStorage()
			strg.(*azblobStorage).prefix = tc.prefix
			s.Require().NoError(s2test.TestStorageDirMarker(context.Background(), strg))
		})
	}
}

func (s *StorageTestSuite) TestS2TestDirMarkerBesideObject() {
	testCases := []struct {
		caseName string
		prefix   string
	}{
		{caseName: "no prefix"},
		{caseName: "with prefix", prefix: "pfx"},
	}
	for _, tc := range testCases {
		s.Run(tc.caseName, func() {
			_, strg := s.testMockStorage()
			strg.(*azblobStorage).prefix = tc.prefix
			s.Require().NoError(s2test.TestStorageDirMarkerBesideObject(context.Background(), strg))
		})
	}
}

func (s *StorageTestSuite) TestS2TestSubConsistency() {
	testCases := []struct {
		caseName string
		prefix   string
	}{
		{caseName: "no prefix"},
		{caseName: "with prefix", prefix: "pfx"},
	}
	for _, tc := range testCases {
		s.Run(tc.caseName, func() {
			_, strg := s.testMockStorage()
			strg.(*azblobStorage).prefix = tc.prefix
			s.Require().NoError(s2test.TestStorageSubConsistency(context.Background(), strg))
		})
	}
}

func (s *StorageTestSuite) TestS2TestPutMetadata() {
	_, strg := s.testMockStorage()
	s.Require().NoError(s2test.TestStoragePutMetadata(context.Background(), strg))
}

func (s *StorageTestSuite) TestType() {
	_, strg := s.testMockStorage()
	s.Equal(s2.TypeAzblob, strg.Type())
}

func (s *StorageTestSuite) TestGet() {
	testCases := []struct {
		caseName string
		name     string
		wantErr  string
	}{
		{
			caseName: "found",
			name:     "a.txt",
		},
		{
			caseName: "not found",
			name:     "not-found.txt",
			wantErr:  "not exist: not-found.txt",
		},
	}
	for _, tc := range testCases {
		s.Run(tc.caseName, func() {
			_, strg := s.testMockStorage()
			ctx := context.Background()

			got, err := strg.Get(ctx, tc.name)
			if tc.wantErr != "" {
				s.ErrorContains(err, tc.wantErr)
				return
			}
			s.Require().NoError(err)
			s.Equal(tc.name, got.Name())

			rc, err := got.Open()
			s.Require().NoError(err)
			defer rc.Close()

			b, _ := io.ReadAll(rc)
			s.Equal("a", string(b))
		})
	}
	s.Run("open-error", func() {
		m := newMockAzblobClient()
		obj := &object{
			client:    m,
			container: "mycontainer",
			name:      "not-found.txt",
		}
		_, err := obj.Open()
		s.Error(err)
		s.ErrorIs(err, s2.ErrNotExist)
	})
}

func (s *StorageTestSuite) TestArchived() {
	testCases := []struct {
		caseName      string
		accessTier    string
		archiveStatus string
		pendingCopy   bool
		want          error
		wantClass     s2.StorageClass
	}{
		{caseName: "Archive", accessTier: "Archive", want: errors.ErrUnsupported, wantClass: s2.StorageClass{Name: "DEEP_ARCHIVE"}},
		{caseName: "rehydrating", accessTier: "Archive", archiveStatus: "rehydrate-pending-to-hot", pendingCopy: true, want: errors.ErrUnsupported, wantClass: s2.StorageClass{Name: "DEEP_ARCHIVE", Restoring: true}},
		{caseName: "Cold", accessTier: "Cold"},
		{caseName: "Cool", accessTier: "Cool"},
		{caseName: "Hot", accessTier: "Hot"},
	}
	for _, tc := range testCases {
		s.Run(tc.caseName, func() {
			m, strg := s.testMockStorage()
			b, _ := m.get("mycontainer", "a.txt")
			b.accessTier, b.archiveStatus, b.pendingCopy = tc.accessTier, tc.archiveStatus, tc.pendingCopy
			listed := &object{client: m, container: "mycontainer", name: "a.txt", version: b.etag}
			ctx := context.Background()

			_, err := strg.Get(ctx, "a.txt")
			s.ErrorIs(err, tc.want, "Get")
			stat, err := s2.Stat(ctx, strg, "a.txt")
			s.Require().NoError(err, "Stat")
			s.Equal(tc.wantClass, s2.StorageClassOf(stat), "Stat class")
			res, err := strg.List(ctx, s2.ListOptions{})
			s.Require().NoError(err, "List")
			found := false
			for _, o := range res.Objects {
				if o.Name() == "a.txt" {
					found = true
					s.Equal(tc.wantClass, s2.StorageClassOf(o), "List class")
				}
			}
			s.True(found, "List a.txt")
			for _, open := range []func() (io.ReadCloser, error){
				listed.Open,
				func() (io.ReadCloser, error) { return listed.OpenRange(0, 1) },
				func() (io.ReadCloser, error) { return listed.OpenRange(0, 0) },
				func() (io.ReadCloser, error) { return s2.Open(ctx, strg, "a.txt") },
				stat.Open,
				func() (io.ReadCloser, error) { return stat.OpenRange(0, 0) },
			} {
				rc, err := open()
				if err == nil {
					rc.Close()
				}
				s.ErrorIs(err, tc.want, "open")
			}
			s.ErrorIs(strg.Copy(ctx, "a.txt", "dst.txt"), tc.want, "Copy")
		})
	}
}

func (s *StorageTestSuite) TestPut() {
	_, strg := s.testMockStorage()
	ctx := context.Background()

	obj := func() s2.Object {
		o := s2.NewObjectBytes("new.txt", []byte("new content"))
		o.Metadata().Set("key", "val")
		return o
	}()

	err := strg.Put(ctx, obj)
	s.Require().NoError(err)

	got, err := strg.Get(ctx, obj.Name())
	s.Require().NoError(err)

	rc, err := got.Open()
	s.Require().NoError(err)
	defer rc.Close()

	body, _ := io.ReadAll(rc)
	s.Equal("new content", string(body))
}

func (s *StorageTestSuite) TestDelete() {
	_, strg := s.testMockStorage()
	ctx := context.Background()

	err := strg.Delete(ctx, "a.txt")
	s.Require().NoError(err)

	_, err = strg.Get(ctx, "a.txt")
	s.Error(err)
}

func (s *StorageTestSuite) TestDeleteRecursive() {
	_, strg := s.testMockStorage()
	ctx := context.Background()

	err := strg.DeleteRecursive(ctx, "cc")
	s.Require().NoError(err)

	res, err := strg.List(ctx, s2.ListOptions{Limit: 10, Recursive: true})
	s.Require().NoError(err)
	s.Equal(2, len(res.Objects))
	s.Equal("a.txt", res.Objects[0].Name())
	s.Equal("b.txt", res.Objects[1].Name())
}

func (s *StorageTestSuite) TestSub() {
	_, strg := s.testMockStorage()
	ctx := context.Background()

	sub, err := strg.Sub(ctx, "cc")
	s.Require().NoError(err)
	s.Equal(s2.TypeAzblob, sub.Type())
	s.Equal("https://mockaccount.blob.core.windows.net/mycontainer/", strg.URI())
	s.Equal("https://mockaccount.blob.core.windows.net/mycontainer/cc/", sub.URI())

	res, err := sub.List(ctx, s2.ListOptions{Limit: 10, Recursive: true})
	s.Require().NoError(err)
	s.Len(res.Objects, 2)
}

func (s *StorageTestSuite) TestExists() {
	testCases := []struct {
		caseName string
		name     string
		want     bool
		wantErr  bool
	}{
		{caseName: "leaf object", name: "a.txt", want: true},
		{caseName: "leaf object missing", name: "not-found.txt", want: false},
		{caseName: "non-empty prefix", name: "cc", want: true},
		{caseName: "missing prefix", name: "no-such", want: false},
		{caseName: "storage root", name: "", want: true},
		// "/" spells the same root, but a name is used as written.
		{caseName: "storage root slash", name: "/", wantErr: true},
	}
	for _, tc := range testCases {
		s.Run(tc.caseName, func() {
			_, strg := s.testMockStorage()
			got, err := strg.Exists(context.Background(), tc.name)
			if tc.wantErr {
				s.Require().ErrorIs(err, s2.ErrInvalidName)
				return
			}
			s.Require().NoError(err)
			s.Equal(tc.want, got)
		})
	}
}

func (s *StorageTestSuite) TestPutMetadata() {
	_, strg := s.testMockStorage()
	ctx := context.Background()

	err := strg.PutMetadata(ctx, "a.txt", s2.Metadata{"new-key": "new-val"})
	s.Require().NoError(err)

	obj, err := strg.Get(ctx, "a.txt")
	s.Require().NoError(err)
	v, ok := obj.Metadata().Get("new-key")
	s.True(ok)
	s.Equal("new-val", v)
}

func (s *StorageTestSuite) TestCopy() {
	s.Run("typical", func() {
		_, strg := s.testMockStorage()
		ctx := context.Background()

		err := strg.Copy(ctx, "a.txt", "a-copy.txt")
		s.Require().NoError(err)

		got, err := strg.Get(ctx, "a-copy.txt")
		s.Require().NoError(err)
		rc, err := got.Open()
		s.Require().NoError(err)
		defer rc.Close()

		body, _ := io.ReadAll(rc)
		s.Equal("a", string(body))
	})

	s.Run("not found", func() {
		_, strg := s.testMockStorage()
		err := strg.Copy(context.Background(), "not-found.txt", "dst.txt")
		s.True(errors.Is(err, s2.ErrNotExist), "got %v, want s2.ErrNotExist", err)
	})

	s.Run("copy pending onto dst", func() {
		m, strg := s.testMockStorage()
		b, _ := m.get("mycontainer", "b.txt")
		b.pendingCopy = true
		err := strg.Copy(context.Background(), "a.txt", "b.txt")
		s.True(bloberror.HasCode(err, bloberror.PendingCopyOperation), "got %v, want PendingCopyOperation", err)
		s.False(errors.Is(err, errors.ErrUnsupported), "got %v, want no errors.ErrUnsupported", err)
	})
}

func (s *StorageTestSuite) TestMove() {
	_, strg := s.testMockStorage()
	ctx := context.Background()

	err := s2.Move(ctx, strg, "a.txt", "moved.txt")
	s.Require().NoError(err)

	_, err = strg.Get(ctx, "a.txt")
	s.Error(err)

	got, err := strg.Get(ctx, "moved.txt")
	s.Require().NoError(err)
	rc, err := got.Open()
	s.Require().NoError(err)
	defer rc.Close()

	body, _ := io.ReadAll(rc)
	s.Equal("a", string(body))
}

func (s *StorageTestSuite) TestSignedURL() {
	_, strg := s.testMockStorage()
	ctx := context.Background()

	url, err := strg.SignedURL(ctx, s2.SignedURLOptions{
		Name: "a.txt",
		TTL:  time.Hour,
	})
	s.Require().NoError(err)
	s.Contains(url, "mycontainer")
	s.Contains(url, "a.txt")
}
