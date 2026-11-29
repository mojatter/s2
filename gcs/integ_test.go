//go:build integtest

package gcs

import (
	"context"
	"os"
	"testing"

	"github.com/mojatter/s2"
	"github.com/mojatter/s2/s2test"
	"github.com/stretchr/testify/suite"
)

// Run: S2_TEST_GCS_BUCKET=my-bucket go test -tags integtest -run TestGCSIntegration ./gcs/...
//
// Authentication uses Application Default Credentials (gcloud auth application-default login).
// Optional environment variables:
//   - S2_TEST_GCS_CREDENTIALS_FILE: path to a service account JSON key file

type GCSIntegrationSuite struct {
	suite.Suite
	strg s2.Storage
}

func TestGCSIntegration(t *testing.T) {
	suite.Run(t, &GCSIntegrationSuite{})
}

func (s *GCSIntegrationSuite) SetupSuite() {
	bucket := os.Getenv("S2_TEST_GCS_BUCKET")
	if bucket == "" {
		s.T().Fatal("S2_TEST_GCS_BUCKET is required")
	}

	cfg := s2.Config{
		Type: s2.TypeGCS,
		Root: bucket + "/s2-integ-test",
	}
	if cf := os.Getenv("S2_TEST_GCS_CREDENTIALS_FILE"); cf != "" {
		cfg.GCS = &s2.GCSConfig{CredentialsFile: cf}
	}

	strg, err := NewStorage(context.Background(), cfg)
	s.Require().NoError(err)
	s.strg = strg
}

func (s *GCSIntegrationSuite) TearDownSuite() {
	if s.strg != nil {
		_ = s.strg.DeleteRecursive(context.Background(), "")
	}
}

func (s *GCSIntegrationSuite) TestGetPut() {
	s.Require().NoError(s2test.TestStorageGetPut(context.Background(), s.strg))
}

func (s *GCSIntegrationSuite) TestList() {
	s.Require().NoError(s2test.TestStorageListPaging(context.Background(), s.strg))
}

func (s *GCSIntegrationSuite) TestCount() {
	s.Require().NoError(s2test.TestStorageCount(context.Background(), s.strg))
}

func (s *GCSIntegrationSuite) TestOpen() {
	s.Require().NoError(s2test.TestStorageOpen(context.Background(), s.strg))
}

func (s *GCSIntegrationSuite) TestStat() {
	s.Require().NoError(s2test.TestStorageStat(context.Background(), s.strg))
}

func (s *GCSIntegrationSuite) TestOpenSinceGet() {
	s.Require().NoError(s2test.TestStorageOpenSinceGet(context.Background(), s.strg))
}

func (s *GCSIntegrationSuite) TestUploadConditions() {
	ctx := context.Background()
	s.Require().NoError(s2test.TestStorageUploadConditions(ctx, s.strg))

	// The suite accepts ErrUnsupported; the provider must hold the conditions itself.
	const name = "integ-upload-conditions.txt"
	defer func() { _ = s.strg.Delete(ctx, name) }()

	res, err := s2.Upload(ctx, s.strg, s2.NewObjectBytes(name, []byte("first")), s2.UploadOptions{IfNoneMatch: "*"})
	s.Require().NoError(err)
	_, err = s2.Upload(ctx, s.strg, s2.NewObjectBytes(name, []byte("second")), s2.UploadOptions{IfNoneMatch: "*"})
	s.Require().ErrorIs(err, s2.ErrPreconditionFailed)
	_, err = s2.Upload(ctx, s.strg, s2.NewObjectBytes(name, []byte("third")), s2.UploadOptions{IfMatch: res.ETag})
	s.Require().NoError(err)
	_, err = s2.Upload(ctx, s.strg, s2.NewObjectBytes(name, []byte("fourth")), s2.UploadOptions{IfMatch: res.ETag})
	s.Require().ErrorIs(err, s2.ErrPreconditionFailed)
	s.Require().NoError(s.strg.Delete(ctx, name))
	_, err = s2.Upload(ctx, s.strg, s2.NewObjectBytes(name, []byte("fifth")), s2.UploadOptions{IfMatch: res.ETag})
	s.Require().ErrorIs(err, s2.ErrNotExist)
}

func (s *GCSIntegrationSuite) TestGetNotExist() {
	s.Require().NoError(s2test.TestStorageGetNotExist(context.Background(), s.strg))
}

func (s *GCSIntegrationSuite) TestExists() {
	s.Require().NoError(s2test.TestStorageExists(context.Background(), s.strg))
}

func (s *GCSIntegrationSuite) TestObjectConcurrency() {
	s.Require().NoError(s2test.TestStorageObjectConcurrency(context.Background(), s.strg))
}

func (s *GCSIntegrationSuite) TestCopyMove() {
	s.Require().NoError(s2test.TestStorageCopyMove(context.Background(), s.strg))
}

func (s *GCSIntegrationSuite) TestDelete() {
	s.Require().NoError(s2test.TestStorageDelete(context.Background(), s.strg))
}

func (s *GCSIntegrationSuite) TestPutMetadata() {
	s.Require().NoError(s2test.TestStoragePutMetadata(context.Background(), s.strg))
}

// A pre-v0.18 object keeps the type the SDK sniffed for it; PutMetadata clears it, which only a real bucket can confirm.
func (s *GCSIntegrationSuite) TestPutMetadataClearsASniffedContentType() {
	ctx := context.Background()
	obj := s2.NewObjectBytes("legacy.txt", []byte("<!DOCTYPE html><html></html>"),
		s2.WithContentType("text/html"), s2.WithMetadata(s2.Metadata{"s2-etag": `"x"`, "author": "uz"}))
	s.Require().NoError(s.strg.Put(ctx, obj))

	s.Require().NoError(s.strg.PutMetadata(ctx, "legacy.txt", s2.Metadata{"author": "s2"}))

	got, err := s.strg.Get(ctx, "legacy.txt")
	s.Require().NoError(err)
	// s2-etag is gone, so the object is no longer read as a legacy write and its own type shows.
	s.Empty(got.ContentType())
	s.Equal(s2.Metadata{"author": "s2"}, got.Metadata())
}

// A body that looks like HTML under a .txt name must not be stored as text/html.
func (s *GCSIntegrationSuite) TestPutWithoutContentType() {
	ctx := context.Background()
	s.Require().NoError(s.strg.Put(ctx, s2.NewObjectBytes("notes.txt", []byte("<!DOCTYPE html><html><body>hi</body></html>"))))

	got, err := s.strg.Get(ctx, "notes.txt")
	s.Require().NoError(err)
	s.Empty(got.ContentType())
}
