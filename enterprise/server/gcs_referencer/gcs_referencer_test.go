package gcs_referencer_test

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/filestore"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/gcs_referencer"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/mockgcs"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testauth"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testdigest"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/util/compression"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"

	refpb "github.com/buildbuddy-io/buildbuddy/proto/reference"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rspb "github.com/buildbuddy-io/buildbuddy/proto/resource"
)

const (
	bucket       = "test-bucket"
	ttlDays      = 1
	minSizeBytes = 100
)

func newReferencer(t *testing.T, clock clockwork.Clock, partitionID func(string, string) string) *gcs_referencer.Referencer {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, map[string]interfaces.UserInfo{}))
	mockGCS := mockgcs.New(clock)
	require.NoError(t, mockGCS.SetBucketCustomTimeTTL(context.Background(), ttlDays))
	return gcs_referencer.New(te, gcs_referencer.Options{
		Name:                        "test",
		Bucket:                      bucket,
		Store:                       filestore.New(filestore.WithGCSBlobstore(mockGCS, "app-name"), filestore.WithClock(clock)),
		Transcoder:                  filestore.NewTranscoder(te, clock, "test", ttlDays, 4e6),
		MinSizeBytes:                minSizeBytes,
		MinBytesAutoZstdCompression: 1000,
		PartitionID:                 partitionID,
	})
}

func createReference(t *testing.T, ctx context.Context, r *gcs_referencer.Referencer, rn *rspb.ResourceName, buf []byte) *refpb.Reference {
	w, err := r.CreateReference(ctx, rn)
	require.NoError(t, err)
	defer w.Close()
	_, err = w.Write(buf)
	require.NoError(t, err)
	ref, err := w.Commit()
	require.NoError(t, err)
	return ref
}

func dereference(t *testing.T, ctx context.Context, r *gcs_referencer.Referencer, ref *refpb.Reference, rn *rspb.ResourceName) []byte {
	rc, err := r.Dereference(ctx, ref, rn, 0, 0)
	require.NoError(t, err)
	defer rc.Close()
	buf, err := io.ReadAll(rc)
	require.NoError(t, err)
	return buf
}

func TestCreateAndDereference(t *testing.T) {
	ctx := context.Background()
	clock := clockwork.NewFakeClock()
	r := newReferencer(t, clock, func(remoteInstanceName, groupID string) string { return "part" })

	rn, buf := testdigest.RandomCASResourceBuf(t, minSizeBytes)
	require.True(t, r.IsReferenceable(ctx, rn))
	ref := createReference(t, ctx, r, rn, buf)

	require.Equal(t, rn.GetDigest().GetHash(), ref.GetResource().GetDigest().GetHash())
	require.Equal(t, repb.Compressor_IDENTITY, ref.GetResource().GetCompressor())
	require.Equal(t, int64(len(buf)), ref.GetStoredSizeBytes())
	require.Nil(t, ref.GetEncryption())
	require.Equal(t, bucket, ref.GetGcs().GetBucket())
	require.Contains(t, ref.GetGcs().GetBlobName(), "app-name/")
	require.Contains(t, ref.GetGcs().GetBlobName(), "part")
	require.Equal(t, clock.Now().UnixMicro(), ref.GetGcs().GetLastCustomTimeUsec())
	require.Equal(t, ref.GetGcs().GetBlobName(), ref.GetMetadata().GetStorageMetadata().GetGcsMetadata().GetBlobName())

	require.Equal(t, buf, dereference(t, ctx, r, ref, rn))

	// Offsets and limits are in uncompressed bytes.
	rc, err := r.Dereference(ctx, ref, rn, 10, 20)
	require.NoError(t, err)
	got, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	require.Equal(t, buf[10:30], got)
}

func TestCompression(t *testing.T) {
	ctx := context.Background()
	r := newReferencer(t, clockwork.NewFakeClock(), nil)

	// Large uncompressed resources are compressed when stored.
	rn, buf := testdigest.RandomCASResourceBuf(t, 5000)
	ref := createReference(t, ctx, r, rn, buf)
	require.Equal(t, repb.Compressor_ZSTD, ref.GetResource().GetCompressor())
	require.Equal(t, repb.Compressor_IDENTITY, rn.GetCompressor(), "the caller's resource name should not be modified")
	require.Equal(t, buf, dereference(t, ctx, r, ref, rn))

	zstdRN := rn.CloneVT()
	zstdRN.Compressor = repb.Compressor_ZSTD
	compressed := dereference(t, ctx, r, ref, zstdRN)
	decompressed, err := compression.DecompressZstd(nil, compressed)
	require.NoError(t, err)
	require.Equal(t, buf, decompressed)

	// Resources written compressed are stored as written.
	rn2, buf2 := testdigest.RandomCASResourceBuf(t, 5000)
	zstdRN2 := rn2.CloneVT()
	zstdRN2.Compressor = repb.Compressor_ZSTD
	compressed2 := compression.CompressZstd(nil, buf2)
	ref2 := createReference(t, ctx, r, zstdRN2, compressed2)
	require.Equal(t, repb.Compressor_ZSTD, ref2.GetResource().GetCompressor())
	require.Equal(t, int64(len(compressed2)), ref2.GetStoredSizeBytes())
	require.Equal(t, buf2, dereference(t, ctx, r, ref2, rn2))
}

func TestTooSmall(t *testing.T) {
	ctx := context.Background()
	r := newReferencer(t, clockwork.NewFakeClock(), nil)

	rn, _ := testdigest.RandomCASResourceBuf(t, minSizeBytes-1)
	require.False(t, r.IsReferenceable(ctx, rn))
	_, err := r.CreateReference(ctx, rn)
	require.True(t, status.IsNotFoundError(err), "expected NotFound, got %v", err)
}

func TestDereferenceRejectsBadReferences(t *testing.T) {
	ctx := context.Background()
	clock := clockwork.NewFakeClock()
	r := newReferencer(t, clock, nil)

	rn, buf := testdigest.RandomCASResourceBuf(t, minSizeBytes)
	ref := createReference(t, ctx, r, rn, buf)

	noBlobName := ref.CloneVT()
	noBlobName.Metadata.StorageMetadata.GcsMetadata.BlobName = ""
	_, err := r.Dereference(ctx, noBlobName, rn, 0, 0)
	require.True(t, status.IsInvalidArgumentError(err), "expected InvalidArgument, got %v", err)

	missing := ref.CloneVT()
	missing.Metadata.StorageMetadata.GcsMetadata.BlobName = "app-name/missing"
	_, err = r.Dereference(ctx, missing, rn, 0, 0)
	require.True(t, status.IsNotFoundError(err), "expected NotFound, got %v", err)

	// A reference whose blob may have been deleted by the bucket's lifecycle
	// rule is not served.
	clock.Advance(ttlDays * 24 * time.Hour)
	_, err = r.Dereference(ctx, ref, rn, 0, 0)
	require.True(t, status.IsNotFoundError(err), "expected NotFound, got %v", err)
}
