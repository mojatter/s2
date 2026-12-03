package s3api

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mojatter/s2"
	"github.com/mojatter/s2/server"
	"github.com/mojatter/s2/server/middleware"
)

// newUploadID generates a 16-byte upload ID: 4 bytes of Unix seconds, so IDs sort by initiation, then 12 random bytes.
func newUploadID() (string, error) {
	b := make([]byte, 16)
	binary.BigEndian.PutUint32(b[:4], uint32(time.Now().Unix())) //nolint:gosec // G115 -- fits until 2106
	if _, err := rand.Read(b[4:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// validUploadID reports whether id could have come from newUploadID.
func validUploadID(id string) bool {
	b, err := hex.DecodeString(id)
	return err == nil && len(b) == 16
}

// bucketGeneration returns the bucket's generation; false once an error is written.
func bucketGeneration(s *server.Server, w http.ResponseWriter, r *http.Request, bucket string) (int64, bool) {
	gen, err := s.Buckets.Generation(r.Context(), bucket)
	if err != nil {
		writeS2Error(w, r, err)
		return 0, false
	}
	return gen, true
}

func handleCreateMultipartUpload(s *server.Server, w http.ResponseWriter, r *http.Request) {
	server.SetS3Operation(r, "CreateMultipartUpload")
	ctx := r.Context()
	bucketName := r.PathValue("bucket")
	key := r.PathValue("key")

	strg, err := s.Buckets.Get(ctx, bucketName)
	if err != nil {
		writeS2Error(w, r, err)
		return
	}
	// The key is not written until Complete, so ask the backend now whether it
	// would take it, rather than after the client has uploaded every part.
	// Only a refused name stops us; a stat that fails for any other reason is
	// the write's problem, not the initiate's.
	if _, err := strg.Exists(ctx, key); errors.Is(err, s2.ErrInvalidName) {
		writeS2Error(w, r, err)
		return
	}
	gen, ok := bucketGeneration(s, w, r, bucketName)
	if !ok {
		return
	}

	uploadID, err := newUploadID()
	if err != nil {
		writeError(w, r, "InternalError", "Failed to generate upload ID", http.StatusInternalServerError)
		return
	}

	// S3 takes the object's headers from the initiate request.
	if err := s.Multipart.Create(ctx, uploadID, bucketName, key, gen, parseMetadataHeaders(r), requestContentType(r)); err != nil {
		writeS2Error(w, r, err)
		return
	}
	writeXML(w, http.StatusOK, InitiateMultipartUploadResult{
		Bucket:   bucketName,
		Key:      key,
		UploadID: uploadID,
	})
}

func handleUploadPart(s *server.Server, w http.ResponseWriter, r *http.Request) {
	copySource := r.Header.Get(copySourceHeader)
	if copySource != "" {
		server.SetS3Operation(r, "UploadPartCopy", "upload_id", r.URL.Query().Get("uploadId"), "part_number", r.URL.Query().Get("partNumber"), "copy_source", copySource)
	} else {
		server.SetS3Operation(r, "UploadPart", "upload_id", r.URL.Query().Get("uploadId"), "part_number", r.URL.Query().Get("partNumber"))
	}
	ctx := r.Context()
	bucketName := r.PathValue("bucket")
	key := r.PathValue("key")

	uploadID := r.URL.Query().Get("uploadId")
	partNumberStr := r.URL.Query().Get("partNumber")
	if uploadID == "" || partNumberStr == "" {
		writeError(w, r, "InvalidArgument", "Missing uploadId or partNumber", http.StatusBadRequest)
		return
	}
	if !validUploadID(uploadID) {
		writeError(w, r, "NoSuchUpload", msgNoSuchUpload, http.StatusNotFound)
		return
	}
	partNumber, err := strconv.Atoi(partNumberStr)
	if err != nil || partNumber < 1 || partNumber > maxUploadParts {
		writeError(w, r, "InvalidArgument", "Part number must be between 1 and 10000", http.StatusBadRequest)
		return
	}

	if _, err := s.Buckets.Get(ctx, bucketName); err != nil {
		writeS2Error(w, r, err)
		return
	}
	gen, ok := bucketGeneration(s, w, r, bucketName)
	if !ok {
		return
	}
	if _, _, err := s.Multipart.Metadata(ctx, uploadID, bucketName, key, gen); err != nil {
		writeS2Error(w, r, err)
		return
	}

	maxSize := s.Config.EffectiveMaxUploadSize()
	// UploadPartCopy sends no body; the part is the source's range.
	if copySource != "" {
		uploadPartCopy(s, w, r, uploadID, partNumber, copySource, maxSize)
		return
	}
	body, length, ok := uploadBody(w, r, maxSize)
	if !ok {
		return
	}
	etag, err := s.Multipart.PutPart(ctx, uploadID, partNumber, body, s2.MustUint64(length))
	if tooLarge := (*http.MaxBytesError)(nil); errors.As(err, &tooLarge) {
		writeEntityTooLarge(w, r, maxSize)
		return
	}
	if err != nil {
		writeUploadError(w, r, err)
		return
	}

	if etag != "" {
		// As in handlePutObject: no header beats an empty, invalid one.
		w.Header().Set("ETag", etag)
	}
	w.WriteHeader(http.StatusOK)
}

// uploadPartCopy stores the source, or the range x-amz-copy-source-range names, as part n.
func uploadPartCopy(s *server.Server, w http.ResponseWriter, r *http.Request, uploadID string, n int, copySource string, maxSize int64) {
	srcBucket, srcKey, ok := parseCopySource(w, r, copySource)
	if !ok {
		return
	}
	srcObj, ok := copySourceObject(s, w, r, srcBucket, srcKey)
	if !ok {
		return
	}
	start, length := uint64(0), srcObj.Length()
	h := r.Header.Get("x-amz-copy-source-range")
	if h != "" {
		first, last, ok := parseCopySourceRange(h)
		if !ok {
			writeError(w, r, "InvalidArgument", "The x-amz-copy-source-range value must be of the form bytes=first-last where first and last are the zero-based offsets of the first and last bytes to copy", http.StatusBadRequest)
			return
		}
		if last >= length {
			writeError(w, r, "InvalidArgument", fmt.Sprintf("Range specified is not valid for source object of size: %d", length), http.StatusBadRequest)
			return
		}
		start, length = first, last-first+1
	}
	if length > s2.MustUint64(maxSize) {
		writeError(w, r, "InvalidRequest", fmt.Sprintf("The specified copy source is larger than the maximum allowable size for a copy source: %d", maxSize), http.StatusBadRequest)
		return
	}

	// Without a range the whole body is opened.
	var rc io.ReadCloser
	var err error
	if h != "" {
		rc, err = srcObj.OpenRange(start, length)
	} else {
		rc, err = srcObj.Open()
	}
	if err != nil {
		writeGetError(w, r, err)
		return
	}
	defer func() { _ = rc.Close() }()

	etag, err := s.Multipart.PutPart(r.Context(), uploadID, n, rc, length)
	if err != nil {
		writeUploadError(w, r, err)
		return
	}
	writeXML(w, http.StatusOK, CopyPartResult{LastModified: time.Now().UTC(), ETag: etag})
}

// parseCopySourceRange reads bytes=first-last, both offsets given and first <= last, as S3 requires.
func parseCopySourceRange(h string) (first, last uint64, ok bool) {
	spec, ok := strings.CutPrefix(h, "bytes=")
	if !ok {
		return 0, 0, false
	}
	a, b, ok := strings.Cut(spec, "-")
	if !ok {
		return 0, 0, false
	}
	first, err := strconv.ParseUint(a, 10, 64)
	if err != nil {
		return 0, 0, false
	}
	last, err = strconv.ParseUint(b, 10, 64)
	if err != nil || first > last {
		return 0, 0, false
	}
	return first, last, true
}

func handleCompleteMultipartUpload(s *server.Server, w http.ResponseWriter, r *http.Request) {
	server.SetS3Operation(r, "CompleteMultipartUpload", "upload_id", r.URL.Query().Get("uploadId"))
	ctx := r.Context()
	bucketName := r.PathValue("bucket")
	key := r.PathValue("key")

	uploadID := r.URL.Query().Get("uploadId")
	if uploadID == "" {
		writeError(w, r, "InvalidArgument", "Missing uploadId", http.StatusBadRequest)
		return
	}
	if !validUploadID(uploadID) {
		writeError(w, r, "NoSuchUpload", msgNoSuchUpload, http.StatusNotFound)
		return
	}

	var req CompleteMultipartUploadRequest
	if !decodeXMLBody(w, r, &req) {
		return
	}

	strg, err := s.Buckets.Get(ctx, bucketName)
	if err != nil {
		writeS2Error(w, r, err)
		return
	}

	// An empty list would Put a zero-byte object, truncating the key.
	if len(req.Parts) == 0 {
		writeError(w, r, "InvalidRequest", "You must specify at least one part", http.StatusBadRequest)
		return
	}

	// S3 rejects an unordered parts list rather than sorting it; sorting also
	// hides a repeated part number, which assembles that part many times over.
	for i, p := range req.Parts {
		if p.PartNumber < 1 || p.PartNumber > maxUploadParts {
			writeError(w, r, "InvalidArgument", "Part number must be between 1 and 10000", http.StatusBadRequest)
			return
		}
		if i > 0 && p.PartNumber <= req.Parts[i-1].PartNumber {
			writeError(w, r, "InvalidPartOrder", "The list of parts was not in ascending order. Parts list must be specified in order by part number.", http.StatusBadRequest)
			return
		}
	}

	// Complete carries no metadata headers; they were recorded at initiate time.
	gen, ok := bucketGeneration(s, w, r, bucketName)
	if !ok {
		return
	}
	md, contentType, err := s.Multipart.Metadata(ctx, uploadID, bucketName, key, gen)
	if err != nil {
		writeS2Error(w, r, err)
		return
	}

	// Stat parts up front for length and ETag; bodies stream below.
	partObjs := make([]s2.Object, len(req.Parts))
	var totalLen uint64
	for i, p := range req.Parts {
		obj, err := s.Multipart.Part(ctx, uploadID, p.PartNumber)
		if errors.Is(err, s2.ErrNotExist) {
			writeError(w, r, "InvalidPart", fmt.Sprintf("Part %d not found", p.PartNumber), http.StatusBadRequest)
			return
		}
		if err != nil {
			writeS2Error(w, r, err)
			return
		}
		partETag := strings.Trim(obj.ETag(), `"`)
		if partETag == "" {
			writeError(w, r, "InvalidPart", fmt.Sprintf("Part %d has no ETag", p.PartNumber), http.StatusBadRequest)
			return
		}
		if !strings.EqualFold(strings.Trim(strings.TrimSpace(p.ETag), `"`), partETag) {
			writeError(w, r, "InvalidPart", fmt.Sprintf("Part %d: the specified ETag did not match the uploaded part's ETag", p.PartNumber), http.StatusBadRequest)
			return
		}
		partObjs[i] = obj
		totalLen += obj.Length()
	}

	// The object's ETag is whatever the backend stored, not S3's md5-of-md5s-N form.
	pr := &partsReader{parts: partObjs}
	res, err := s2.Upload(ctx, strg, s2.NewObjectReader(key, pr, totalLen, s2.WithMetadata(md), s2.WithContentType(contentType)), uploadConditions(r))
	if err != nil {
		_ = pr.Close()
		writeUploadError(w, r, err)
		return
	}
	_ = s.Multipart.Remove(ctx, uploadID)

	writeXML(w, http.StatusOK, CompleteMultipartUploadResult{
		Location: objectLocation(r, bucketName, key),
		Bucket:   bucketName,
		Key:      key,
		ETag:     res.ETag,
	})
}

// objectLocation is the object's absolute URL in the style the client addressed it, as MinIO answers.
func objectLocation(r *http.Request, bucket, key string) string {
	scheme := "http"
	if p := r.Header.Get("X-Forwarded-Proto"); p == "http" || p == "https" {
		scheme = p
	}
	p := "/" + bucket + "/" + key
	if server.SignedPath(r) != r.URL.Path {
		p = "/" + key
	}
	return (&url.URL{Scheme: scheme, Host: r.Host, Path: p}).String()
}

func handleAbortMultipartUpload(s *server.Server, w http.ResponseWriter, r *http.Request) {
	server.SetS3Operation(r, "AbortMultipartUpload", "upload_id", r.URL.Query().Get("uploadId"))
	ctx := r.Context()
	bucketName := r.PathValue("bucket")
	key := r.PathValue("key")

	uploadID := r.URL.Query().Get("uploadId")
	if uploadID == "" {
		writeError(w, r, "InvalidArgument", "Missing uploadId", http.StatusBadRequest)
		return
	}
	if !validUploadID(uploadID) {
		writeError(w, r, "NoSuchUpload", msgNoSuchUpload, http.StatusNotFound)
		return
	}

	if _, err := s.Buckets.Get(ctx, bucketName); err != nil {
		writeS2Error(w, r, err)
		return
	}
	gen, ok := bucketGeneration(s, w, r, bucketName)
	if !ok {
		return
	}
	if err := s.Multipart.Abort(ctx, uploadID, bucketName, key, gen); err != nil {
		writeS2Error(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// parseListLimit reads a max-uploads/max-parts value, capped at maxObjectKeys as S3 does.
func parseListLimit(r *http.Request, name string) (int, bool) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return maxObjectKeys, true
	}
	n, err := strconv.ParseInt(v, 10, 32)
	if err != nil || n < 0 {
		return 0, false
	}
	return min(int(n), maxObjectKeys), true
}

var s2Owner = Owner{ID: s2OwnerID, DisplayName: s2OwnerDisplayName}

func handleListMultipartUploads(s *server.Server, w http.ResponseWriter, r *http.Request) {
	server.SetS3Operation(r, "ListMultipartUploads")
	ctx := r.Context()
	bucketName := r.PathValue("bucket")
	q := r.URL.Query()
	prefix, delimiter := q.Get("prefix"), q.Get("delimiter")
	keyMarker, uploadIDMarker := q.Get("key-marker"), q.Get("upload-id-marker")
	maxUploads, ok := parseListLimit(r, "max-uploads")
	if !ok {
		writeError(w, r, "InvalidArgument", "max-uploads must be an integer between 0 and 2147483647", http.StatusBadRequest)
		return
	}

	if _, err := s.Buckets.Get(ctx, bucketName); err != nil {
		writeS2Error(w, r, err)
		return
	}
	gen, ok := bucketGeneration(s, w, r, bucketName)
	if !ok {
		return
	}
	all, err := s.Multipart.Uploads(ctx)
	if err != nil {
		writeS2Error(w, r, err)
		return
	}

	var uploads []server.Upload
	for _, u := range all {
		if u.Bucket != bucketName || u.Generation != gen || !strings.HasPrefix(u.Key, prefix) {
			continue
		}
		// S3 resumes after key-marker, or within it after upload-id-marker, by plain comparison.
		if keyMarker != "" && (u.Key < keyMarker || u.Key == keyMarker && (uploadIDMarker == "" || u.ID <= uploadIDMarker)) {
			continue
		}
		uploads = append(uploads, u)
	}
	// IDs lead with Unix seconds, so ID order within a key is initiation order.
	slices.SortFunc(uploads, func(a, b server.Upload) int {
		if c := strings.Compare(a.Key, b.Key); c != 0 {
			return c
		}
		return strings.Compare(a.ID, b.ID)
	})

	result := ListMultipartUploadsResult{
		Bucket:         bucketName,
		KeyMarker:      keyMarker,
		UploadIDMarker: uploadIDMarker,
		Prefix:         prefix,
		Delimiter:      delimiter,
		MaxUploads:     maxUploads,
	}
	seen := map[string]bool{}
	entries := 0
	for _, u := range uploads {
		common := ""
		if delimiter != "" {
			if i := strings.Index(u.Key[len(prefix):], delimiter); i >= 0 {
				common = u.Key[:len(prefix)+i+len(delimiter)]
			}
		}
		if common != "" && (seen[common] || common <= keyMarker) {
			continue
		}
		if entries == maxUploads {
			result.IsTruncated = maxUploads > 0
			break
		}
		entries++
		if common != "" {
			seen[common] = true
			result.CommonPrefixes = append(result.CommonPrefixes, CommonPrefix{Prefix: common})
			result.NextKeyMarker, result.NextUploadIDMarker = common, ""
			continue
		}
		result.Uploads = append(result.Uploads, MultipartUpload{
			Key:          u.Key,
			UploadID:     u.ID,
			Initiator:    s2Owner,
			Owner:        s2Owner,
			StorageClass: "STANDARD",
			Initiated:    u.Initiated.UTC(),
		})
		result.NextKeyMarker, result.NextUploadIDMarker = u.Key, u.ID
	}
	if !result.IsTruncated {
		result.NextKeyMarker, result.NextUploadIDMarker = "", ""
	}
	writeXML(w, http.StatusOK, result)
}

func handleListParts(s *server.Server, w http.ResponseWriter, r *http.Request) {
	server.SetS3Operation(r, "ListParts", "upload_id", r.URL.Query().Get("uploadId"))
	ctx := r.Context()
	bucketName := r.PathValue("bucket")
	key := r.PathValue("key")
	uploadID := r.URL.Query().Get("uploadId")
	if !validUploadID(uploadID) {
		writeError(w, r, "NoSuchUpload", msgNoSuchUpload, http.StatusNotFound)
		return
	}
	marker := 0
	if v := r.URL.Query().Get("part-number-marker"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			writeError(w, r, "InvalidArgument", "part-number-marker must be a non-negative integer", http.StatusBadRequest)
			return
		}
		marker = n
	}
	maxParts, ok := parseListLimit(r, "max-parts")
	if !ok {
		writeError(w, r, "InvalidArgument", "max-parts must be an integer between 0 and 2147483647", http.StatusBadRequest)
		return
	}

	if _, err := s.Buckets.Get(ctx, bucketName); err != nil {
		writeS2Error(w, r, err)
		return
	}
	gen, ok := bucketGeneration(s, w, r, bucketName)
	if !ok {
		return
	}
	if _, _, err := s.Multipart.Metadata(ctx, uploadID, bucketName, key, gen); err != nil {
		writeS2Error(w, r, err)
		return
	}
	parts, err := s.Multipart.Parts(ctx, uploadID)
	if err != nil {
		writeS2Error(w, r, err)
		return
	}

	result := ListPartsResult{
		Bucket:           bucketName,
		Key:              key,
		UploadID:         uploadID,
		PartNumberMarker: marker,
		MaxParts:         maxParts,
		Initiator:        s2Owner,
		Owner:            s2Owner,
		StorageClass:     "STANDARD",
	}
	for _, p := range parts {
		if p.Number <= marker {
			continue
		}
		if len(result.Parts) == maxParts {
			result.IsTruncated = maxParts > 0
			break
		}
		result.Parts = append(result.Parts, Part{PartNumber: p.Number, LastModified: p.LastModified.UTC(), ETag: p.ETag, Size: p.Size})
	}
	if result.IsTruncated && len(result.Parts) > 0 {
		result.NextPartNumberMarker = result.Parts[len(result.Parts)-1].PartNumber
	}
	writeXML(w, http.StatusOK, result)
}

// partsReader concatenates the bodies of parts, opening each one lazily.
type partsReader struct {
	parts   []s2.Object
	idx     int
	current io.ReadCloser
}

func (p *partsReader) Read(buf []byte) (int, error) {
	for {
		if p.current == nil {
			if p.idx >= len(p.parts) {
				return 0, io.EOF
			}
			rc, err := p.parts[p.idx].Open()
			// A part gone since Part was read: an Abort or sweep took the upload, so it is not the key that is missing.
			if errors.Is(err, s2.ErrNotExist) {
				return 0, fmt.Errorf("%w: %v", server.ErrNoSuchUpload, err)
			}
			if err != nil {
				return 0, err
			}
			p.current = rc
		}
		n, err := p.current.Read(buf)
		if err == io.EOF {
			_ = p.current.Close()
			p.current = nil
			p.idx++
			if n > 0 {
				return n, nil
			}
			continue
		}
		return n, err
	}
}

func (p *partsReader) Close() error {
	if p.current != nil {
		err := p.current.Close()
		p.current = nil
		return err
	}
	return nil
}

func handleObjectPOST(s *server.Server, w http.ResponseWriter, r *http.Request) {
	// A trailing-slash bucket request (e.g. "POST /my-bucket/?delete")
	// routes to this pattern with an empty key. Delegate to the
	// bucket-level POST handler so DeleteObjects continues to work.
	if r.PathValue("key") == "" {
		handleBucketPOST(s, w, r)
		return
	}

	q := r.URL.Query()
	if _, ok := q["uploads"]; ok {
		handleCreateMultipartUpload(s, w, r)
		return
	}
	if q.Get("uploadId") != "" {
		handleCompleteMultipartUpload(s, w, r)
		return
	}
	writeError(w, r, "NotImplemented", "This operation is not implemented", http.StatusNotImplemented)
}

func init() {
	server.RegisterS3HandleFunc("POST /{bucket}/{key...}", middleware.SigV4(handleObjectPOST))
}
