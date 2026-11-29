//go:build integtest

package azblob

import (
	"context"
	"os"
	"testing"

	"github.com/mojatter/s2"
	"github.com/mojatter/s2/s2test"
	"github.com/stretchr/testify/suite"
)

// Run: S2_TEST_AZBLOB_ACCOUNT_NAME=xxx S2_TEST_AZBLOB_ACCOUNT_KEY=yyy S2_TEST_AZBLOB_CONTAINER=zzz \
//   go test -tags integtest -run TestAzblobIntegration ./azblob/...
//
// Environment variables:
//   - S2_TEST_AZBLOB_CONTAINER: container name (required)
//   - S2_TEST_AZBLOB_ACCOUNT_NAME: storage account name
//   - S2_TEST_AZBLOB_ACCOUNT_KEY: shared key
//   - S2_TEST_AZBLOB_CONNECTION_STRING: full connection string (alternative to name+key)

type AzblobIntegrationSuite struct {
	suite.Suite
	strg s2.Storage
}

func TestAzblobIntegration(t *testing.T) {
	suite.Run(t, &AzblobIntegrationSuite{})
}

func (s *AzblobIntegrationSuite) SetupSuite() {
	ctr := os.Getenv("S2_TEST_AZBLOB_CONTAINER")
	if ctr == "" {
		s.T().Fatal("S2_TEST_AZBLOB_CONTAINER is required")
	}

	cfg := s2.Config{
		Type: s2.TypeAzblob,
		Root: ctr + "/s2-integ-test",
		Azblob: &s2.AzblobConfig{
			AccountName:      os.Getenv("S2_TEST_AZBLOB_ACCOUNT_NAME"),
			AccountKey:       os.Getenv("S2_TEST_AZBLOB_ACCOUNT_KEY"),
			ConnectionString: os.Getenv("S2_TEST_AZBLOB_CONNECTION_STRING"),
		},
	}

	strg, err := NewStorage(context.Background(), cfg)
	s.Require().NoError(err)
	s.strg = strg
}

func (s *AzblobIntegrationSuite) TearDownSuite() {
	if s.strg != nil {
		_ = s.strg.DeleteRecursive(context.Background(), "")
	}
}

func (s *AzblobIntegrationSuite) TestGetPut() {
	s.Require().NoError(s2test.TestStorageGetPut(context.Background(), s.strg))
}

func (s *AzblobIntegrationSuite) TestList() {
	s.Require().NoError(s2test.TestStorageListPaging(context.Background(), s.strg))
}

func (s *AzblobIntegrationSuite) TestCount() {
	s.Require().NoError(s2test.TestStorageCount(context.Background(), s.strg))
}

func (s *AzblobIntegrationSuite) TestOpen() {
	s.Require().NoError(s2test.TestStorageOpen(context.Background(), s.strg))
}

func (s *AzblobIntegrationSuite) TestStat() {
	s.Require().NoError(s2test.TestStorageStat(context.Background(), s.strg))
}

func (s *AzblobIntegrationSuite) TestOpenSinceGet() {
	s.Require().NoError(s2test.TestStorageOpenSinceGet(context.Background(), s.strg))
}

func (s *AzblobIntegrationSuite) TestUploadConditions() {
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

func (s *AzblobIntegrationSuite) TestGetNotExist() {
	s.Require().NoError(s2test.TestStorageGetNotExist(context.Background(), s.strg))
}

func (s *AzblobIntegrationSuite) TestExists() {
	s.Require().NoError(s2test.TestStorageExists(context.Background(), s.strg))
}

func (s *AzblobIntegrationSuite) TestObjectConcurrency() {
	s.Require().NoError(s2test.TestStorageObjectConcurrency(context.Background(), s.strg))
}

func (s *AzblobIntegrationSuite) TestCopyMove() {
	s.Require().NoError(s2test.TestStorageCopyMove(context.Background(), s.strg))
}

func (s *AzblobIntegrationSuite) TestDelete() {
	s.Require().NoError(s2test.TestStorageDelete(context.Background(), s.strg))
}

func (s *AzblobIntegrationSuite) TestPutMetadata() {
	s.Require().NoError(s2test.TestStoragePutMetadata(context.Background(), s.strg))
}
