package content_addressable_storage_server_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/clientidentity"
	"github.com/buildbuddy-io/buildbuddy/server/backends/memory_cache"
	"github.com/buildbuddy-io/buildbuddy/server/backends/memory_metrics_collector"
	"github.com/buildbuddy-io/buildbuddy/server/cache/dirtools"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/byte_stream_server"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/cachetools"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/chunking"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/content_addressable_storage_server"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/hit_tracker"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/cas"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testauth"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testcompression"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testdigest"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testmetrics"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/bazel_request"
	"github.com/buildbuddy-io/buildbuddy/server/util/cdc"
	"github.com/buildbuddy-io/buildbuddy/server/util/compression"
	"github.com/buildbuddy-io/buildbuddy/server/util/prefix"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/buildbuddy-io/fastcdc2020/fastcdc"
	"github.com/google/uuid"
	"github.com/jonboulle/clockwork"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	bspb "github.com/buildbuddy-io/buildbuddy/proto/bytestream"
	capb "github.com/buildbuddy-io/buildbuddy/proto/cache"
	cappb "github.com/buildbuddy-io/buildbuddy/proto/capability"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rspb "github.com/buildbuddy-io/buildbuddy/proto/resource"
	gcodes "google.golang.org/grpc/codes"
	gstatus "google.golang.org/grpc/status"
)

func runCASServer(ctx context.Context, t *testing.T, env *testenv.TestEnv) *grpc.ClientConn {
	casServer, err := content_addressable_storage_server.NewContentAddressableStorageServer(env)
	if err != nil {
		t.Error(err)
	}
	byteStreamServer, err := byte_stream_server.NewByteStreamServer(env)
	if err != nil {
		t.Error(err)
	}

	grpcServer, runFunc, lis := testenv.RegisterLocalGRPCServer(t, env)
	repb.RegisterContentAddressableStorageServer(grpcServer, casServer)
	bspb.RegisterByteStreamServer(grpcServer, byteStreamServer)
	go runFunc()

	clientConn, err := testenv.LocalGRPCConn(t, ctx, lis)
	if err != nil {
		t.Error(err)
	}

	return clientConn
}

type evilCache struct {
	interfaces.Cache
}

func (e *evilCache) GetMulti(ctx context.Context, resources []*rspb.ResourceName) (map[*repb.Digest][]byte, error) {
	rsp, err := e.Cache.GetMulti(ctx, resources)
	for d := range rsp {
		rsp[d] = []byte{}
	}
	return rsp, err
}

type casCompressionCache struct {
	interfaces.Cache
}

func (c *casCompressionCache) Get(ctx context.Context, r *rspb.ResourceName) ([]byte, error) {
	if r.GetCacheType() != rspb.CacheType_CAS {
		return c.Cache.Get(ctx, r)
	}
	return (&testcompression.CompressionCache{Cache: c.Cache}).Get(ctx, r)
}

func (c *casCompressionCache) GetMulti(ctx context.Context, resources []*rspb.ResourceName) (map[*repb.Digest][]byte, error) {
	foundMap := make(map[*repb.Digest][]byte, len(resources))
	for _, r := range resources {
		data, err := c.Get(ctx, r)
		if status.IsNotFoundError(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		foundMap[r.GetDigest()] = data
	}
	return foundMap, nil
}

func (c *casCompressionCache) SupportsCompressor(compressor repb.Compressor_Value) bool {
	switch compressor {
	case repb.Compressor_IDENTITY, repb.Compressor_ZSTD:
		return true
	default:
		return false
	}
}

func TestBatchUpdateBlobs(t *testing.T) {
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
	if err != nil {
		t.Errorf("error attaching user prefix: %v", err)
	}

	clientConn := runCASServer(ctx, t, te)
	casClient := repb.NewContentAddressableStorageClient(clientConn)

	var digests []*repb.Digest
	req := &repb.BatchUpdateBlobsRequest{}
	for range 100 {
		rn, buf := testdigest.RandomCASResourceBuf(t, 100)
		req.Requests = append(req.Requests, &repb.BatchUpdateBlobsRequest_Request{
			Digest: rn.GetDigest(),
			Data:   buf,
		})
		digests = append(digests, rn.GetDigest())
	}
	rsp, err := casClient.BatchUpdateBlobs(ctx, req)
	require.NoError(t, err)
	require.Equal(t, 100, len(rsp.GetResponses()))
	for _, singleRsp := range rsp.GetResponses() {
		assert.Equal(t, int32(gcodes.OK), singleRsp.GetStatus().GetCode())
	}

	digests = append(digests[:10], append([]*repb.Digest{{Hash: digest.EmptySha256}}, digests[10:]...)...)
	readReq := &repb.BatchReadBlobsRequest{
		Digests: digests,
	}
	_, err = casClient.BatchReadBlobs(ctx, readReq)
	require.NoError(t, err)
}

func TestBlackholeAnonymousCacheRequests(t *testing.T) {
	flags.Set(t, "auth.blackhole_anonymous_cache_requests", false)

	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1"))
	te.SetAuthenticator(auth)
	clientConn := runCASServer(ctx, t, te)
	casClient := repb.NewContentAddressableStorageClient(clientConn)
	bsClient := bspb.NewByteStreamClient(clientConn)

	storedRN, storedData := testdigest.RandomCASResourceBuf(t, 10)
	_, err := casClient.BatchUpdateBlobs(ctx, &repb.BatchUpdateBlobsRequest{
		Requests: []*repb.BatchUpdateBlobsRequest_Request{{Digest: storedRN.GetDigest(), Data: storedData}},
	})
	require.NoError(t, err)

	flags.Set(t, "auth.blackhole_anonymous_cache_requests", true)
	emptyDigest := &repb.Digest{Hash: digest.EmptySha256}
	findRsp, err := casClient.FindMissingBlobs(ctx, &repb.FindMissingBlobsRequest{
		BlobDigests: []*repb.Digest{storedRN.GetDigest(), emptyDigest},
	})
	require.NoError(t, err)
	require.Equal(t, digestStrings(storedRN.GetDigest()), digestStrings(findRsp.GetMissingBlobDigests()...))

	readRsp, err := casClient.BatchReadBlobs(ctx, &repb.BatchReadBlobsRequest{
		Digests: []*repb.Digest{storedRN.GetDigest(), emptyDigest},
	})
	require.NoError(t, err)
	require.Len(t, readRsp.GetResponses(), 2)
	require.Equal(t, int32(gcodes.NotFound), readRsp.GetResponses()[0].GetStatus().GetCode())
	require.Equal(t, int32(gcodes.OK), readRsp.GetResponses()[1].GetStatus().GetCode())

	batchWriteRN, batchWriteData := testdigest.RandomCASResourceBuf(t, 10)
	updateRsp, err := casClient.BatchUpdateBlobs(ctx, &repb.BatchUpdateBlobsRequest{
		Requests: []*repb.BatchUpdateBlobsRequest_Request{{Digest: batchWriteRN.GetDigest(), Data: batchWriteData}},
	})
	require.NoError(t, err)
	require.Equal(t, int32(gcodes.OK), updateRsp.GetResponses()[0].GetStatus().GetCode())

	readStream, err := bsClient.Read(ctx, &bspb.ReadRequest{ResourceName: digest.NewCASResourceName(storedRN.GetDigest(), "", repb.DigestFunction_SHA256).DownloadString()})
	require.NoError(t, err)
	_, err = readStream.Recv()
	require.True(t, status.IsNotFoundError(err), "expected cache miss, got %v", err)

	byteStreamWriteDigest, err := cachetools.UploadBlobToCAS(ctx, bsClient, "", repb.DigestFunction_SHA256, []byte("discard me"))
	require.NoError(t, err)
	_, err = bsClient.QueryWriteStatus(ctx, &bspb.QueryWriteStatusRequest{
		ResourceName: digest.NewCASResourceName(byteStreamWriteDigest, "", repb.DigestFunction_SHA256).NewUploadString(),
	})
	require.True(t, status.IsNotFoundError(err), "expected missing upload, got %v", err)

	treeStream, err := casClient.GetTree(ctx, &repb.GetTreeRequest{RootDigest: storedRN.GetDigest(), DigestFunction: repb.DigestFunction_SHA256})
	require.NoError(t, err)
	_, err = treeStream.Recv()
	require.True(t, status.IsNotFoundError(err), "expected cache miss, got %v", err)

	_, err = casClient.SplitBlob(ctx, &repb.SplitBlobRequest{BlobDigest: storedRN.GetDigest(), DigestFunction: repb.DigestFunction_SHA256})
	require.True(t, status.IsNotFoundError(err), "expected cache miss, got %v", err)
	spliceRsp, err := casClient.SpliceBlob(ctx, &repb.SpliceBlobRequest{BlobDigest: storedRN.GetDigest()})
	require.NoError(t, err)
	require.Equal(t, storedRN.GetDigest(), spliceRsp.GetBlobDigest())

	authCtx, err := auth.WithAuthenticatedUser(ctx, "US1")
	require.NoError(t, err)
	authenticatedRN, authenticatedData := testdigest.RandomCASResourceBuf(t, 10)
	_, err = casClient.BatchUpdateBlobs(authCtx, &repb.BatchUpdateBlobsRequest{
		Requests: []*repb.BatchUpdateBlobsRequest_Request{{Digest: authenticatedRN.GetDigest(), Data: authenticatedData}},
	})
	require.NoError(t, err)
	authenticatedReadRsp, err := casClient.BatchReadBlobs(authCtx, &repb.BatchReadBlobsRequest{Digests: []*repb.Digest{authenticatedRN.GetDigest()}})
	require.NoError(t, err)
	require.Equal(t, int32(gcodes.OK), authenticatedReadRsp.GetResponses()[0].GetStatus().GetCode())
	require.Equal(t, authenticatedData, authenticatedReadRsp.GetResponses()[0].GetData())

	flags.Set(t, "auth.blackhole_anonymous_cache_requests", false)
	findRsp, err = casClient.FindMissingBlobs(ctx, &repb.FindMissingBlobsRequest{
		BlobDigests: []*repb.Digest{storedRN.GetDigest(), batchWriteRN.GetDigest(), byteStreamWriteDigest},
	})
	require.NoError(t, err)
	require.ElementsMatch(t, digestStrings(batchWriteRN.GetDigest(), byteStreamWriteDigest), digestStrings(findRsp.GetMissingBlobDigests()...))
}

func TestBatchUpdateAndReadCompressedBlobs(t *testing.T) {
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	flags.Set(t, "cache.zstd_transcoding_enabled", true)
	flags.Set(t, "cache.detailed_stats_enabled", true)
	mc, err := memory_metrics_collector.NewMemoryMetricsCollector()
	require.NoError(t, err)
	te.SetMetricsCollector(mc)
	clientConn := runCASServer(ctx, t, te)
	casClient := repb.NewContentAddressableStorageClient(clientConn)

	blob := []byte("AAAAAAAAAAAAAAAAAAAAAAAAA")
	compressedBlob := compression.CompressZstd(nil, blob)

	// Note: Digest is of uncompressed contents
	d, err := digest.Compute(bytes.NewReader(blob), repb.DigestFunction_SHA256)
	require.NoError(t, err)

	// FindMissingBlobs should report that the blob is missing, initially.
	missingResp, err := casClient.FindMissingBlobs(ctx, &repb.FindMissingBlobsRequest{
		BlobDigests: []*repb.Digest{d},
	})

	require.NoError(t, err)
	require.Equal(t, digestStrings(d), digestStrings(missingResp.MissingBlobDigests...))

	// Upload compressed blob via BatchUpdate.
	// Use an invocation context scoped just to this request.
	{
		iid, err := uuid.NewRandom()
		require.NoError(t, err)
		rmd := &repb.RequestMetadata{ToolInvocationId: iid.String(), ActionMnemonic: "GoCompile"}
		ctx, err := bazel_request.WithRequestMetadata(ctx, rmd)
		require.NoError(t, err)
		batchUpdateResp, err := casClient.BatchUpdateBlobs(ctx, &repb.BatchUpdateBlobsRequest{
			Requests: []*repb.BatchUpdateBlobsRequest_Request{
				{Digest: d, Data: compressedBlob, Compressor: repb.Compressor_ZSTD},
			},
		})
		require.NoError(t, err)
		for i, resp := range batchUpdateResp.Responses {
			require.Equal(t, "", resp.Status.Message)
			require.Equal(t, int32(gcodes.OK), resp.Status.Code, "BatchUpdateResponse[%d].Status != OK", i)
		}
		sc := hit_tracker.ScoreCard(ctx, te, iid.String())
		require.Len(t, sc.Results, 1)
		assert.Equal(t, repb.Compressor_ZSTD, sc.Results[0].Compressor)
		assert.Equal(t, int64(len(compressedBlob)), sc.Results[0].TransferredSizeBytes)
	}

	// FindMissingBlobs should not report the blob missing after uploading.
	missingResp, err = casClient.FindMissingBlobs(ctx, &repb.FindMissingBlobsRequest{
		BlobDigests: []*repb.Digest{d},
	})

	require.NoError(t, err)
	require.Equal(
		t, []string{}, digestStrings(missingResp.MissingBlobDigests...),
		"uncompressed digest should not be missing after uploading compressed blob")

	// Read back the blob we just uploaded, indicating that we accept zstd.
	// After decompressing, should get back the original blob contents.
	// Use a new invocation context to get a new cache scorecard.
	iid, err := uuid.NewRandom()
	require.NoError(t, err)
	rmd := &repb.RequestMetadata{ToolInvocationId: iid.String(), ActionMnemonic: "GoCompile"}
	ctx, err = bazel_request.WithRequestMetadata(ctx, rmd)
	require.NoError(t, err)
	readResp, err := casClient.BatchReadBlobs(ctx, &repb.BatchReadBlobsRequest{
		Digests:               []*repb.Digest{d},
		AcceptableCompressors: []repb.Compressor_Value{repb.Compressor_IDENTITY, repb.Compressor_ZSTD},
	})

	require.NoError(t, err)
	sc := hit_tracker.ScoreCard(ctx, te, iid.String())
	require.Len(t, sc.Results, len(readResp.Responses))
	decompressedBlobs := make([][]byte, len(readResp.Responses))
	for i, resp := range readResp.Responses {
		require.Equal(t, int32(gcodes.OK), resp.Status.Code, "BatchReadResponse[%d].Status != OK", i)
		assert.Equal(t, int64(len(resp.Data)), sc.Results[i].TransferredSizeBytes)
		decompressedBlobs[i] = zstdDecompress(t, resp.Data)
	}
	require.Equal(t, [][]byte{blob}, decompressedBlobs)

	// Now try reading back again, this time not accepting zstd.
	readResp, err = casClient.BatchReadBlobs(ctx, &repb.BatchReadBlobsRequest{
		Digests:               []*repb.Digest{d},
		AcceptableCompressors: []repb.Compressor_Value{repb.Compressor_IDENTITY},
	})

	require.NoError(t, err)
	blobs := make([][]byte, len(readResp.Responses))
	for i, resp := range readResp.Responses {
		require.Equal(t, int32(gcodes.OK), resp.Status.Code, "BatchReadResponse[%d].Status != OK", i)
		blobs[i] = resp.Data
	}
	require.Equal(t, [][]byte{blob}, blobs)
}

func TestBatchUpdateRejectsCompressedBlobsIfCompressionDisabled(t *testing.T) {
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	flags.Set(t, "cache.zstd_transcoding_enabled", false)
	clientConn := runCASServer(ctx, t, te)
	casClient := repb.NewContentAddressableStorageClient(clientConn)

	blob := []byte("AAAAAAAAAAAAAAAAAAAAAAAAA")
	compressedBlob := compression.CompressZstd(nil, blob)

	// Note: Digest is of uncompressed contents
	d, err := digest.Compute(bytes.NewReader(blob), repb.DigestFunction_SHA256)
	require.NoError(t, err)

	// Upload compressed blob via BatchUpdate.
	batchUpdateResp, err := casClient.BatchUpdateBlobs(ctx, &repb.BatchUpdateBlobsRequest{
		Requests: []*repb.BatchUpdateBlobsRequest_Request{
			{Digest: d, Data: compressedBlob, Compressor: repb.Compressor_ZSTD},
		},
	})
	require.NoError(t, err)
	for i, resp := range batchUpdateResp.Responses {
		require.Equal(t, int32(gcodes.Unimplemented), resp.Status.Code, "BatchUpdateResponse[%d].Status != Unimplemented", i)
	}
}

func TestBatchUpdateRejectCorruptBlobs(t *testing.T) {
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
	if err != nil {
		t.Errorf("error attaching user prefix: %v", err)
	}

	clientConn := runCASServer(ctx, t, te)
	casClient := repb.NewContentAddressableStorageClient(clientConn)

	req := &repb.BatchUpdateBlobsRequest{}
	rn, buf := testdigest.RandomCASResourceBuf(t, 100)
	buf[0] = ^buf[0] // corrupt the data in buf
	req.Requests = append(req.Requests, &repb.BatchUpdateBlobsRequest_Request{
		Digest: rn.GetDigest(),
		Data:   buf,
	})

	rn2, buf := testdigest.RandomCASResourceBuf(t, 100)
	rn2.Digest.SizeBytes += 1 // corrupt the payload size of d2
	req.Requests = append(req.Requests, &repb.BatchUpdateBlobsRequest_Request{
		Digest: rn2.GetDigest(),
		Data:   buf,
	})

	rn3, buf := testdigest.RandomCASResourceBuf(t, 100)
	req.Requests = append(req.Requests, &repb.BatchUpdateBlobsRequest_Request{
		Digest: rn3.GetDigest(),
		Data:   buf,
	})

	rsp, err := casClient.BatchUpdateBlobs(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	assert.Equal(t, 3, len(rsp.GetResponses()))
	assert.Equal(t, int32(gcodes.InvalidArgument), rsp.GetResponses()[0].GetStatus().GetCode())
	assert.Equal(t, int32(gcodes.InvalidArgument), rsp.GetResponses()[1].GetStatus().GetCode())
	assert.Equal(t, int32(gcodes.OK), rsp.GetResponses()[2].GetStatus().GetCode())
}

func TestBatchUpdateAndRead_CacheHandlesCompression(t *testing.T) {
	blob := []byte("AAAAAAAAAAAAAAAAAAAAAAAAA")
	compressedBlob := compression.CompressZstd(nil, blob)

	testCases := []struct {
		name                string
		uploadCompression   repb.Compressor_Value
		downloadCompression repb.Compressor_Value
	}{
		{
			name:                "Write compressed, read compressed",
			uploadCompression:   repb.Compressor_ZSTD,
			downloadCompression: repb.Compressor_ZSTD,
		},
		{
			name:                "Write compressed, read decompressed",
			uploadCompression:   repb.Compressor_ZSTD,
			downloadCompression: repb.Compressor_IDENTITY,
		},
		{
			name:                "Write decompressed, read decompressed",
			uploadCompression:   repb.Compressor_IDENTITY,
			downloadCompression: repb.Compressor_IDENTITY,
		},
		{
			name:                "Write decompressed, read compressed",
			uploadCompression:   repb.Compressor_IDENTITY,
			downloadCompression: repb.Compressor_ZSTD,
		},
	}

	for _, tc := range testCases {
		{
			ctx := context.Background()
			te := testenv.GetTestEnv(t)
			te.SetCache(&testcompression.CompressionCache{Cache: te.GetCache()})
			flags.Set(t, "cache.zstd_transcoding_enabled", true)
			flags.Set(t, "cache.detailed_stats_enabled", true)
			mc, err := memory_metrics_collector.NewMemoryMetricsCollector()
			require.NoError(t, err)
			te.SetMetricsCollector(mc)
			clientConn := runCASServer(ctx, t, te)
			casClient := repb.NewContentAddressableStorageClient(clientConn)

			uploadBlob := blob
			if tc.uploadCompression == repb.Compressor_ZSTD {
				uploadBlob = compressedBlob
			}
			expectedDownloadBlob := blob
			if tc.downloadCompression == repb.Compressor_ZSTD {
				expectedDownloadBlob = compressedBlob
			}

			// Note: Digest is of uncompressed contents
			d, err := digest.Compute(bytes.NewReader(blob), repb.DigestFunction_SHA256)
			require.NoError(t, err, tc.name)

			// FindMissingBlobs should report that the blob is missing, initially.
			missingResp, err := casClient.FindMissingBlobs(ctx, &repb.FindMissingBlobsRequest{
				BlobDigests: []*repb.Digest{d},
			})
			require.NoError(t, err, tc.name)
			require.Equal(t, digestStrings(d), digestStrings(missingResp.MissingBlobDigests...), tc.name)

			// Upload blob via BatchUpdate.
			// Use an invocation context scoped just to this request.
			{
				iid, err := uuid.NewRandom()
				require.NoError(t, err, tc.name)
				rmd := &repb.RequestMetadata{ToolInvocationId: iid.String(), ActionMnemonic: "GoCompile"}
				ctx, err := bazel_request.WithRequestMetadata(ctx, rmd)
				require.NoError(t, err, tc.name)
				batchUpdateResp, err := casClient.BatchUpdateBlobs(ctx, &repb.BatchUpdateBlobsRequest{
					Requests: []*repb.BatchUpdateBlobsRequest_Request{
						{Digest: d, Data: uploadBlob, Compressor: tc.uploadCompression},
					},
				})
				require.NoError(t, err, tc.name)
				for i, resp := range batchUpdateResp.Responses {
					require.Equal(t, "", resp.Status.Message, tc.name)
					require.Equal(t, int32(gcodes.OK), resp.Status.Code, "BatchUpdateResponse[%d].Status != OK", i, tc.name)
				}
				sc := hit_tracker.ScoreCard(ctx, te, iid.String())
				require.Len(t, sc.Results, 1, tc.name)
				assert.Equal(t, tc.uploadCompression, sc.Results[0].Compressor, tc.name)
				assert.Equal(t, int64(len(uploadBlob)), sc.Results[0].TransferredSizeBytes, tc.name)
			}

			// Read back the blob we just uploaded
			// Use a new invocation context to get a new cache scorecard.
			iid, err := uuid.NewRandom()
			require.NoError(t, err, tc.name)
			rmd := &repb.RequestMetadata{ToolInvocationId: iid.String(), ActionMnemonic: "GoCompile"}
			ctx, err = bazel_request.WithRequestMetadata(ctx, rmd)
			require.NoError(t, err, tc.name)
			readResp, err := casClient.BatchReadBlobs(ctx, &repb.BatchReadBlobsRequest{
				Digests:               []*repb.Digest{d},
				AcceptableCompressors: []repb.Compressor_Value{tc.downloadCompression},
			})

			require.NoError(t, err, tc.name)
			sc := hit_tracker.ScoreCard(ctx, te, iid.String())
			require.Len(t, sc.Results, len(readResp.Responses), tc.name)
			downloadedBlobs := make([][]byte, len(readResp.Responses))
			for i, resp := range readResp.Responses {
				require.Equal(t, int32(gcodes.OK), resp.Status.Code, "BatchReadResponse[%d].Status != OK", i, tc.name)
				assert.Equal(t, int64(len(resp.Data)), sc.Results[i].TransferredSizeBytes, tc.name)
				downloadedBlobs[i] = resp.Data
			}
			require.Equal(t, [][]byte{expectedDownloadBlob}, downloadedBlobs, tc.name)
		}
	}
}

func TestMalevolentCache(t *testing.T) {
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
	if err != nil {
		t.Errorf("error attaching user prefix: %v", err)
	}

	c, err := memory_cache.NewMemoryCache(1000000)
	if err != nil {
		t.Fatal(err)
	}
	te.SetCache(&evilCache{c})
	clientConn := runCASServer(ctx, t, te)
	casClient := repb.NewContentAddressableStorageClient(clientConn)

	rn, buf := testdigest.RandomCASResourceBuf(t, 100)
	set, err := casClient.BatchUpdateBlobs(ctx, &repb.BatchUpdateBlobsRequest{
		Requests: []*repb.BatchUpdateBlobsRequest_Request{
			{
				Digest: rn.GetDigest(),
				Data:   buf,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	assert.Equal(t, 1, len(set.GetResponses()))
	assert.Equal(t, rn.GetDigest().GetHash(), set.GetResponses()[0].GetDigest().GetHash())
	assert.Equal(t, int32(gcodes.OK), set.GetResponses()[0].GetStatus().GetCode())
}

func digestStrings(digests ...*repb.Digest) []string {
	out := make([]string, len(digests))
	for i, d := range digests {
		out[i] = fmt.Sprintf("%s/%d", d.Hash, d.SizeBytes)
	}
	return out
}

func zstdDecompress(t *testing.T, b []byte) []byte {
	out, err := compression.DecompressZstd(nil, b)
	require.NoError(t, err, "failed to decompress blob")
	return out
}

func testGetTree(t *testing.T) {
	instanceName := ""
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
	if err != nil {
		t.Errorf("error attaching user prefix: %v", err)
	}

	clientConn := runCASServer(ctx, t, te)
	bsClient := bspb.NewByteStreamClient(clientConn)
	casClient := repb.NewContentAddressableStorageClient(clientConn)

	// Upload a dir containing fileCount files, and return the file
	// names and directory digest.
	uploadDirWithFiles := func(depth, branchingFactor int) (*repb.Digest, []string) {
		return cas.MakeTree(ctx, t, bsClient, instanceName, depth, branchingFactor)
	}

	child1Digest, child1Files := uploadDirWithFiles(2, 1)
	child2Digest, child2Files := uploadDirWithFiles(2, 1)

	// Upload a root directory containing both child directories.
	rootDir := &repb.Directory{
		Directories: []*repb.DirectoryNode{
			{
				Name:   "child1",
				Digest: child1Digest,
			},
			{
				Name:   "child2",
				Digest: child2Digest,
			},
		},
	}
	rootDigest, err := cachetools.UploadProto(ctx, bsClient, instanceName, repb.DigestFunction_SHA256, rootDir)
	assert.Nil(t, err)

	allFiles := append(child1Files, child2Files...)
	allFiles = append(allFiles, "child1", "child2")
	treeFiles := cas.ReadTree(ctx, t, casClient, instanceName, rootDigest)
	assert.ElementsMatch(t, allFiles, treeFiles)
}

// Tree cache writes are asynchronous, so reads until one is served from the
// tree cache, checking the files each time.
func readTreeUntilCacheHit(ctx context.Context, t *testing.T, casClient repb.ContentAddressableStorageClient, instanceName string, root *repb.Digest, wantFiles []string) {
	treeCacheHits := func() float64 {
		return testmetrics.CounterValueForLabels(t, metrics.TreeCacheLookupCount, prometheus.Labels{
			metrics.TreeCacheLookupStatus: "hit",
			metrics.TreeCacheLookupLevel:  "1",
		})
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		before := treeCacheHits()
		files := cas.ReadTree(ctx, t, casClient, instanceName, root)
		assert.ElementsMatch(t, wantFiles, files)
		if treeCacheHits() > before {
			return
		}
		require.True(t, time.Now().Before(deadline), "no tree cache hit")
	}
}

func testGetTreeCaching(t *testing.T) {
	flags.Set(t, "cache.tree_cache_write_probability", 1.0)
	instanceName := ""
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
	if err != nil {
		t.Errorf("error attaching user prefix: %v", err)
	}

	clientConn := runCASServer(ctx, t, te)
	bsClient := bspb.NewByteStreamClient(clientConn)
	casClient := repb.NewContentAddressableStorageClient(clientConn)

	uploadDirWithFiles := func(depth, branchingFactor int) (*repb.Digest, []string) {
		return cas.MakeTree(ctx, t, bsClient, instanceName, depth, branchingFactor)
	}

	child1Digest, child1Files := uploadDirWithFiles(10, 2)
	child2Digest, child2Files := uploadDirWithFiles(10, 2)
	child3Digest, child3Files := uploadDirWithFiles(1, 1)

	// Upload a root directory containing both child directories.
	rootDir1 := &repb.Directory{
		Directories: []*repb.DirectoryNode{
			{
				Name:   "child1",
				Digest: child1Digest,
			},
			{
				Name:   "child2",
				Digest: child2Digest,
			},
		},
	}
	rootDigest1, err := cachetools.UploadProto(ctx, bsClient, instanceName, repb.DigestFunction_SHA256, rootDir1)
	assert.Nil(t, err)

	rootDir2 := &repb.Directory{
		Directories: []*repb.DirectoryNode{
			{
				Name:   "child2",
				Digest: child2Digest,
			},
			{
				Name:   "child3",
				Digest: child3Digest,
			},
		},
	}
	rootDigest2, err := cachetools.UploadProto(ctx, bsClient, instanceName, repb.DigestFunction_SHA256, rootDir2)
	assert.Nil(t, err)

	uploadedFiles1 := append(child1Files, child2Files...)
	uploadedFiles1 = append(uploadedFiles1, "child1", "child2")

	treeFiles1 := cas.ReadTree(ctx, t, casClient, instanceName, rootDigest1)

	assert.ElementsMatch(t, uploadedFiles1, treeFiles1)

	uploadedFiles2 := append(child2Files, child3Files...)
	uploadedFiles2 = append(uploadedFiles2, "child2", "child3")
	readTreeUntilCacheHit(ctx, t, casClient, instanceName, rootDigest2, uploadedFiles2)
}

// Reads cached trees whose TreeCaches are too small for the buffer pool, fit
// in it, and are bigger than its biggest buffers.
func testGetTreeCachingTreeCacheSizes(t *testing.T) {
	for _, tc := range []struct {
		name string
		// The TreeCache is about numDirs * fileNameLen bytes.
		numDirs, fileNameLen int
	}{
		{name: "too_small_for_pool", numDirs: 3, fileNameLen: 100},
		{name: "pooled", numDirs: 3, fileNameLen: 1 << 20},
		{name: "bigger_than_pool_max", numDirs: 70, fileNameLen: 1 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags.Set(t, "cache.tree_cache_write_probability", 1.0)
			instanceName := ""
			ctx := context.Background()
			te := testenv.GetTestEnv(t)
			ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
			require.NoError(t, err)

			clientConn := runCASServer(ctx, t, te)
			bsClient := bspb.NewByteStreamClient(clientConn)
			casClient := repb.NewContentAddressableStorageClient(clientConn)

			upload := func(dir *repb.Directory) *repb.Digest {
				d, err := cachetools.UploadProto(ctx, bsClient, instanceName, repb.DigestFunction_SHA256, dir)
				require.NoError(t, err)
				return d
			}
			// The root isn't cached, so the tree is root/child/dir-N. Long
			// file names make the TreeCache big without many uploads.
			fileRN, _ := testdigest.RandomCASResourceBuf(t, 100)
			child := &repb.Directory{}
			wantNames := []string{"child"}
			for i := range tc.numDirs {
				dirName := fmt.Sprintf("dir-%d", i)
				fileName := fmt.Sprintf("%d-%s", i, strings.Repeat("a", tc.fileNameLen))
				dirDigest := upload(&repb.Directory{
					Files: []*repb.FileNode{{Name: fileName, Digest: fileRN.GetDigest()}},
				})
				child.Directories = append(child.Directories, &repb.DirectoryNode{Name: dirName, Digest: dirDigest})
				wantNames = append(wantNames, dirName, fileName)
			}
			rootDigest := upload(&repb.Directory{
				Directories: []*repb.DirectoryNode{{Name: "child", Digest: upload(child)}},
			})
			slices.Sort(wantNames)

			readTree := func() {
				names := cas.ReadTree(ctx, t, casClient, instanceName, rootDigest)
				slices.Sort(names)
				// ElementsMatch would print the long names if it failed.
				require.True(t, slices.Equal(wantNames, names), "GetTree returned the wrong names")
			}
			treeCacheHits := func() float64 {
				return testmetrics.CounterValueForLabels(t, metrics.TreeCacheLookupCount, prometheus.Labels{
					metrics.TreeCacheLookupStatus: "hit",
					metrics.TreeCacheLookupLevel:  "1",
				})
			}

			// Fill the tree cache.
			readTree()

			// Tree cache writes are asynchronous, so retry until there's a hit.
			hitsBefore := treeCacheHits()
			for i := 0; i < 100 && treeCacheHits() == hitsBefore; i++ {
				readTree()
			}
			require.Greater(t, treeCacheHits(), hitsBefore)
		})
	}
}

func NestForTest(t *testing.T, ctx context.Context, bsClient bspb.ByteStreamClient, instanceName string, dirToNest *repb.Directory, prefix string, levels int) (*repb.Digest, []string) {
	outFiles := make([]string, 0)
	rootDir := dirToNest
	rootDigest, err := cachetools.UploadProto(ctx, bsClient, instanceName, repb.DigestFunction_SHA256, rootDir)
	assert.Nil(t, err)
	for i := range levels {
		name := fmt.Sprintf("%s-%d", prefix, i)
		outFiles = append(outFiles, name)
		rootDir = &repb.Directory{
			Directories: []*repb.DirectoryNode{
				{
					Name:   name,
					Digest: rootDigest,
				},
			},
		}
		rootDigest, err = cachetools.UploadProto(ctx, bsClient, instanceName, repb.DigestFunction_SHA256, rootDir)
		assert.Nil(t, err)
	}
	return rootDigest, outFiles
}

func testGetTreeCachingWithSplitting(t *testing.T) {
	flags.Set(t, "cache.tree_cache_write_probability", 1.0)
	flags.Set(t, "cache.tree_cache_splitting_min_size", 1000)

	instanceName := ""
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
	if err != nil {
		t.Errorf("error attaching user prefix: %v", err)
	}

	clientConn := runCASServer(ctx, t, te)
	bsClient := bspb.NewByteStreamClient(clientConn)
	casClient := repb.NewContentAddressableStorageClient(clientConn)

	uploadDirWithFiles := func(depth, branchingFactor int) (*repb.Digest, []string) {
		return cas.MakeTree(ctx, t, bsClient, instanceName, depth, branchingFactor)
	}

	child1Digest, child1Files := uploadDirWithFiles(10, 2)
	nodeModulesDigest, nodeModulesFiles := uploadDirWithFiles(10, 2)
	child3Digest, child3Files := uploadDirWithFiles(1, 1)

	// Upload a root directory containing both child directories.
	rootDir1 := &repb.Directory{
		Directories: []*repb.DirectoryNode{
			{
				Name:   "child1",
				Digest: child1Digest,
			},
			{
				Name:   "node_modules",
				Digest: nodeModulesDigest,
			},
		},
	}
	rootDigest1, extraFiles1 := NestForTest(t, ctx, bsClient, instanceName, rootDir1, "dir1", 5)

	rootDir2 := &repb.Directory{
		Directories: []*repb.DirectoryNode{
			{
				Name:   "node_modules",
				Digest: nodeModulesDigest,
			},
			{
				Name:   "child3",
				Digest: child3Digest,
			},
		},
	}
	rootDigest2, extraFiles2 := NestForTest(t, ctx, bsClient, instanceName, rootDir2, "dir2", 5)

	uploadedFiles1 := append(child1Files, nodeModulesFiles...)
	uploadedFiles1 = append(uploadedFiles1, "child1", "node_modules")
	uploadedFiles1 = append(uploadedFiles1, extraFiles1...)

	treeFiles1 := cas.ReadTree(ctx, t, casClient, instanceName, rootDigest1)

	assert.ElementsMatch(t, uploadedFiles1, treeFiles1)

	uploadedFiles2 := append(nodeModulesFiles, child3Files...)
	uploadedFiles2 = append(uploadedFiles2, "node_modules", "child3")
	uploadedFiles2 = append(uploadedFiles2, extraFiles2...)
	readTreeUntilCacheHit(ctx, t, casClient, instanceName, rootDigest2, uploadedFiles2)
}

func testGetTreeWithSubtrees(t *testing.T) {
	flags.Set(t, "cache.tree_cache_write_probability", 1.0)

	instanceName := ""
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
	if err != nil {
		t.Errorf("error attaching user prefix: %v", err)
	}

	clientConn := runCASServer(ctx, t, te)
	bsClient := bspb.NewByteStreamClient(clientConn)
	casClient := repb.NewContentAddressableStorageClient(clientConn)

	uploadDirWithFiles := func(depth, branchingFactor int) (*repb.Digest, []string) {
		return cas.MakeTree(ctx, t, bsClient, instanceName, depth, branchingFactor)
	}

	child1Digest, child1Files := uploadDirWithFiles(10, 2)
	nodeModulesDigest, nodeModulesFiles := uploadDirWithFiles(10, 2)
	child3Digest, child3Files := uploadDirWithFiles(1, 1)

	// Upload a root directory containing both child directories.
	rootDir1 := &repb.Directory{
		Directories: []*repb.DirectoryNode{
			{
				Name:   "child1",
				Digest: child1Digest,
			},
			{
				Name:   "node_modules",
				Digest: nodeModulesDigest,
			},
		},
	}
	rootDigest1, extraFiles1 := NestForTest(t, ctx, bsClient, instanceName, rootDir1, "dir1", 5)

	rootDir2 := &repb.Directory{
		Directories: []*repb.DirectoryNode{
			{
				Name:   "node_modules",
				Digest: nodeModulesDigest,
			},
			{
				Name:   "child3",
				Digest: child3Digest,
			},
		},
	}
	rootDigest2, extraFiles2 := NestForTest(t, ctx, bsClient, instanceName, rootDir2, "dir2", 5)

	uploadedFiles1 := append(child1Files, nodeModulesFiles...)
	uploadedFiles1 = append(uploadedFiles1, "child1", "node_modules")
	uploadedFiles1 = append(uploadedFiles1, extraFiles1...)

	// Stuff cache.
	treeFiles1 := cas.ReadTree(ctx, t, casClient, instanceName, rootDigest1)

	assert.ElementsMatch(t, uploadedFiles1, treeFiles1)

	// Now read with subtrees..
	stream, err := casClient.GetTree(ctx, &repb.GetTreeRequest{
		InstanceName:             instanceName,
		RootDigest:               rootDigest2,
		SendCachedSubtreeDigests: true,
	})
	assert.Nil(t, err)

	treeFiles2 := make([]string, 0)
	subtrees := make([]*repb.SubtreeResourceName, 0)
	directoryCount := 0

	for {
		rsp, err := stream.Recv()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		directoryCount += len(rsp.GetDirectories())
		for _, dir := range rsp.GetDirectories() {
			for _, file := range dir.GetFiles() {
				treeFiles2 = append(treeFiles2, file.GetName())
			}
			for _, subdir := range dir.GetDirectories() {
				treeFiles2 = append(treeFiles2, subdir.GetName())
			}
		}
		subtrees = append(subtrees, rsp.GetSubtrees()...)
	}

	assert.Equal(t, 8, directoryCount)
	assert.Equal(t, 1, len(subtrees))

	subtree := &capb.TreeCache{}
	rn := digest.NewCASResourceName(subtrees[0].GetDigest(), instanceName, subtrees[0].GetDigestFunction())
	rn.SetCompressor(subtrees[0].GetCompressor())
	err = cachetools.GetBlobAsProto(ctx, bsClient, rn, subtree)
	assert.NoError(t, err)

	uploadedFiles2 := append(nodeModulesFiles, child3Files...)
	uploadedFiles2 = append(uploadedFiles2, "node_modules", "child3")
	uploadedFiles2 = append(uploadedFiles2, extraFiles2...)
	assert.Equal(t, 2047, len(subtree.GetChildren()))
	for _, child := range subtree.GetChildren() {
		for _, file := range child.GetDirectory().GetFiles() {
			treeFiles2 = append(treeFiles2, file.GetName())
		}
		for _, subdir := range child.GetDirectory().GetDirectories() {
			treeFiles2 = append(treeFiles2, subdir.GetName())
		}
	}

	assert.ElementsMatch(t, uploadedFiles2, treeFiles2)
}

func hasMissingDigestError(err error) bool {
	st := gstatus.Convert(err)
	for _, detail := range st.Details() {
		switch detail := detail.(type) {
		case *errdetails.PreconditionFailure:
			if len(detail.Violations) > 0 && detail.Violations[0].GetType() == "MISSING" {
				return true
			}
		}
	}
	return false
}

func TestGetTreeMissingRoot(t *testing.T) {
	instanceName := ""
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
	if err != nil {
		t.Errorf("error attaching user prefix: %v", err)
	}

	clientConn := runCASServer(ctx, t, te)
	bsClient := bspb.NewByteStreamClient(clientConn)
	casClient := repb.NewContentAddressableStorageClient(clientConn)

	// Upload a dir containing fileCount files, and return the file
	// names and directory digest.
	uploadDirWithFiles := func(depth, branchingFactor int) (*repb.Digest, []string) {
		return cas.MakeTree(ctx, t, bsClient, instanceName, depth, branchingFactor)
	}

	child1Digest, _ := uploadDirWithFiles(2, 1)
	child2Digest, _ := uploadDirWithFiles(2, 1)

	// Upload a root directory containing both child directories.
	rootDir := &repb.Directory{
		Directories: []*repb.DirectoryNode{
			{
				Name:   "child11",
				Digest: child1Digest,
			},
			{
				Name:   "child2",
				Digest: child2Digest,
			},
		},
	}
	rootDigest, err := cachetools.UploadProto(ctx, bsClient, instanceName, repb.DigestFunction_SHA256, rootDir)
	assert.Nil(t, err)

	rootRN := digest.NewResourceName(rootDigest, instanceName, rspb.CacheType_CAS, repb.DigestFunction_SHA256)
	require.NoError(t, te.GetCache().Delete(ctx, rootRN.ToProto()))

	stream, err := casClient.GetTree(ctx, &repb.GetTreeRequest{
		InstanceName: instanceName,
		RootDigest:   rootDigest,
	})
	assert.Nil(t, err)

	_, err = stream.Recv()
	require.Error(t, err)
	require.True(t, hasMissingDigestError(err))
}

func TestSpliceAndSplitBlob(t *testing.T) {
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
	require.NoError(t, err)

	clientConn := runCASServer(ctx, t, te)
	casClient := repb.NewContentAddressableStorageClient(clientConn)

	testFile := "testdata/server_notification.a"
	fileData, err := os.ReadFile(testFile)
	require.NoError(t, err)
	require.Greater(t, len(fileData), 0)

	avgChunkSize := 64 << 10 // 64KB
	chunker, err := fastcdc.NewChunker(bytes.NewReader(fileData), avgChunkSize)
	require.NoError(t, err)

	var chunks [][]byte
	var chunkDigests []*repb.Digest

	for {
		chunk, err := chunker.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)

		chunkData := make([]byte, len(chunk.Data))
		copy(chunkData, chunk.Data)
		chunks = append(chunks, chunkData)

		chunkDigest, err := digest.Compute(bytes.NewReader(chunkData), repb.DigestFunction_BLAKE3)
		require.NoError(t, err)
		chunkDigests = append(chunkDigests, chunkDigest)
	}

	require.Equal(t, len(chunks), 10)
	batchReq := &repb.BatchUpdateBlobsRequest{
		Requests:       make([]*repb.BatchUpdateBlobsRequest_Request, len(chunks)),
		DigestFunction: repb.DigestFunction_BLAKE3,
	}
	for i, chunk := range chunks {
		batchReq.Requests[i] = &repb.BatchUpdateBlobsRequest_Request{
			Digest: chunkDigests[i],
			Data:   chunk,
		}
	}

	blobDigest, err := digest.Compute(bytes.NewReader(fileData), repb.DigestFunction_BLAKE3)
	require.NoError(t, err)

	spliceReq := &repb.SpliceBlobRequest{
		BlobDigest:     blobDigest,
		ChunkDigests:   chunkDigests,
		DigestFunction: repb.DigestFunction_BLAKE3,
	}

	// First, show that SpliceBlob fails if the chunks are not yet uploaded.
	_, err = casClient.SpliceBlob(ctx, spliceReq)
	require.Error(t, err)
	require.True(t, status.IsInvalidArgumentError(err))

	// Upload the chunks, then show successful SpliceBlob and SplitBlob.
	_, err = casClient.BatchUpdateBlobs(ctx, batchReq)
	require.NoError(t, err)

	spliceResp, err := casClient.SpliceBlob(ctx, spliceReq)
	require.NoError(t, err)
	require.Equal(t, blobDigest.Hash, spliceResp.BlobDigest.Hash)
	require.Equal(t, blobDigest.SizeBytes, spliceResp.BlobDigest.SizeBytes)

	splitReq := &repb.SplitBlobRequest{
		BlobDigest:     blobDigest,
		DigestFunction: repb.DigestFunction_BLAKE3,
	}

	splitResp, err := casClient.SplitBlob(ctx, splitReq)
	require.NoError(t, err)
	require.Equal(t, len(chunkDigests), len(splitResp.ChunkDigests))

	for i, expectedDigest := range chunkDigests {
		actualDigest := splitResp.ChunkDigests[i]
		assert.Equal(t, expectedDigest.Hash, actualDigest.Hash)
		assert.Equal(t, expectedDigest.SizeBytes, actualDigest.SizeBytes)
	}
}

func TestSpliceBlobWithoutValidation(t *testing.T) {
	for _, tc := range []struct {
		name              string
		groupID           string
		clientIdentity    string
		noIdentityService bool
		sendHeader        bool
		missingChunk      bool
		wrongBlobSize     bool
		wantSuccess       bool
		wantValidation    string
	}{
		{
			name:           "trusted executor",
			groupID:        "GR1",
			clientIdentity: interfaces.ClientIdentityExecutor,
			sendHeader:     true,
			wantSuccess:    true,
			wantValidation: metrics.SpliceBlobValidationSkipped,
		},
		{
			name:           "trusted cache proxy forwards header",
			groupID:        "GR1",
			clientIdentity: interfaces.ClientIdentityCacheProxy,
			sendHeader:     true,
			wantSuccess:    true,
			wantValidation: metrics.SpliceBlobValidationSkipped,
		},
		{
			name:           "trusted executor without header",
			groupID:        "GR1",
			clientIdentity: interfaces.ClientIdentityExecutor,
			wantValidation: metrics.SpliceBlobValidationFull,
		},
		{
			name:           "trusted executor cannot reference a missing chunk",
			groupID:        "GR1",
			clientIdentity: interfaces.ClientIdentityExecutor,
			sendHeader:     true,
			missingChunk:   true,
			wantValidation: metrics.SpliceBlobValidationSkipped,
		},
		{
			name:           "trusted executor cannot claim wrong blob size",
			groupID:        "GR1",
			clientIdentity: interfaces.ClientIdentityExecutor,
			sendHeader:     true,
			wrongBlobSize:  true,
			wantValidation: metrics.SpliceBlobValidationSkipped,
		},
		{
			name:              "server without client identity service",
			groupID:           "GR1",
			noIdentityService: true,
			sendHeader:        true,
			wantValidation:    metrics.SpliceBlobValidationFull,
		},
		{
			name:           "untrusted caller cannot spoof header",
			groupID:        "GR1",
			sendHeader:     true,
			wantValidation: metrics.SpliceBlobValidationFull,
		},
		{
			name:           "app identity cannot skip validation",
			groupID:        "GR1",
			clientIdentity: interfaces.ClientIdentityApp,
			sendHeader:     true,
			wantValidation: metrics.SpliceBlobValidationFull,
		},
		{
			name:           "signed unknown client cannot spoof header",
			groupID:        "GR1",
			clientIdentity: "unknown-client",
			sendHeader:     true,
			wantValidation: metrics.SpliceBlobValidationFull,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := testenv.GetTestEnv(t)
			user := testauth.User("US1", tc.groupID)
			env.SetAuthenticator(testauth.NewTestAuthenticator(t, map[string]interfaces.UserInfo{
				user.GetUserID(): user,
			}))

			var identityService *clientidentity.Service
			if !tc.noIdentityService {
				flags.Set(t, "app.client_identity.key", "test-client-identity-key")
				var err error
				identityService, err = clientidentity.New(env.GetClock())
				require.NoError(t, err)
				env.SetClientIdentityService(identityService)
			}

			ctx := testauth.WithAuthenticatedUserInfo(t.Context(), user)
			ctx, err := prefix.AttachUserPrefixToContext(ctx, env.GetAuthenticator())
			require.NoError(t, err)
			if tc.sendHeader {
				ctx = cdc.ContextWithSpliceWithoutValidation(ctx)
			}
			if tc.clientIdentity != "" {
				identityHeader, err := identityService.NewIdentityHeader(&interfaces.ClientIdentity{
					Origin: interfaces.ClientIdentityInternalOrigin,
					Client: tc.clientIdentity,
				}, clientidentity.DefaultExpiration)
				require.NoError(t, err)
				ctx = metadata.AppendToOutgoingContext(ctx, authutil.ClientIdentityHeaderName, identityHeader)
			}

			chunks := [][]byte{[]byte("chunk one"), []byte("chunk two")}
			chunkDigests := make([]*repb.Digest, 0, len(chunks))
			var blobSize int
			for _, chunk := range chunks {
				d, err := digest.Compute(bytes.NewReader(chunk), repb.DigestFunction_SHA256)
				require.NoError(t, err)
				chunkDigests = append(chunkDigests, d)
				blobSize += len(chunk)
				if !tc.missingChunk {
					rn := digest.NewCASResourceName(d, "", repb.DigestFunction_SHA256)
					require.NoError(t, env.GetCache().Set(ctx, rn.ToProto(), chunk))
				}
			}
			if tc.wrongBlobSize {
				blobSize++
			}
			blobDigest, err := digest.Compute(strings.NewReader(strings.Repeat("x", blobSize)), repb.DigestFunction_SHA256)
			require.NoError(t, err)

			clientConn := runCASServer(ctx, t, env)
			t.Cleanup(func() { clientConn.Close() })
			client := repb.NewContentAddressableStorageClient(clientConn)
			metrics.SpliceBlobCount.Reset()
			_, err = client.SpliceBlob(ctx, &repb.SpliceBlobRequest{
				BlobDigest:     blobDigest,
				ChunkDigests:   chunkDigests,
				DigestFunction: repb.DigestFunction_SHA256,
			})
			assert.Equal(t, float64(1), testmetrics.CounterValueForLabels(t, metrics.SpliceBlobCount, prometheus.Labels{
				metrics.SpliceBlobValidation: tc.wantValidation,
				metrics.GroupID:              tc.groupID,
			}))
			if !tc.wantSuccess {
				require.Error(t, err)
				require.True(t, status.IsInvalidArgumentError(err), "expected InvalidArgumentError, got %v", err)
				return
			}
			require.NoError(t, err)

			manifest, err := chunking.LoadManifest(ctx, env.GetCache(), blobDigest, "", repb.DigestFunction_SHA256)
			require.NoError(t, err)
			require.Equal(t, chunkDigests, manifest.ChunkDigests)
		})
	}
}

func TestSplitBlobNotFound(t *testing.T) {
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
	require.NoError(t, err)

	clientConn := runCASServer(ctx, t, te)
	casClient := repb.NewContentAddressableStorageClient(clientConn)

	// Create a digest for a blob that has never been spliced
	blobDigest := &repb.Digest{
		Hash:      strings.Repeat("a", 64),
		SizeBytes: 12345,
	}

	splitReq := &repb.SplitBlobRequest{
		BlobDigest:     blobDigest,
		DigestFunction: repb.DigestFunction_BLAKE3,
	}

	_, err = casClient.SplitBlob(ctx, splitReq)
	require.Error(t, err)
	require.True(t, status.IsNotFoundError(err), "expected NotFoundError, got: %v", err)
}

func TestSplitBlobRejectsLayeredManifest(t *testing.T) {
	flags.Set(t, "cache.avg_chunk_size_bytes", 1024*1024)
	flags.Set(t, "cache.min_chunked_read_fallback_size_bytes", 2*1024*1024)

	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
	require.NoError(t, err)

	clientConn := runCASServer(ctx, t, te)
	casClient := repb.NewContentAddressableStorageClient(clientConn)
	cache := te.GetCache()

	leaf1RN, leaf1 := testdigest.RandomCASResourceBuf(t, 1024*1024)
	leaf2RN, leaf2 := testdigest.RandomCASResourceBuf(t, 1024*1024)
	leaf3RN, leaf3 := testdigest.RandomCASResourceBuf(t, 1024*1024)
	nestedData := bytes.Join([][]byte{leaf1, leaf2, leaf3}, nil)
	nestedDigest, err := digest.Compute(bytes.NewReader(nestedData), repb.DigestFunction_SHA256)
	require.NoError(t, err)
	for i, leaf := range []struct {
		rn   *rspb.ResourceName
		data []byte
	}{
		{leaf1RN, leaf1},
		{leaf2RN, leaf2},
		{leaf3RN, leaf3},
	} {
		require.NoError(t, cache.Set(ctx, leaf.rn, leaf.data), "store leaf %d", i)
	}
	require.NoError(t, (&chunking.Manifest{
		BlobDigest:     nestedDigest,
		ChunkDigests:   []*repb.Digest{leaf1RN.GetDigest(), leaf2RN.GetDigest(), leaf3RN.GetDigest()},
		DigestFunction: repb.DigestFunction_SHA256,
	}).Store(ctx, cache))

	directRN, directData := testdigest.RandomCASResourceBuf(t, 2*1024*1024)
	require.NoError(t, cache.Set(ctx, directRN, directData))
	parentData := bytes.Join([][]byte{nestedData, directData}, nil)
	parentDigest, err := digest.Compute(bytes.NewReader(parentData), repb.DigestFunction_SHA256)
	require.NoError(t, err)

	// Inject a legacy layered manifest directly. Normal manifest storage rejects
	// this because nestedDigest is not itself present in the CAS.
	require.NoError(t, (&chunking.Manifest{
		BlobDigest:     parentDigest,
		ChunkDigests:   []*repb.Digest{nestedDigest, directRN.GetDigest()},
		DigestFunction: repb.DigestFunction_SHA256,
	}).StoreWithoutVerification(ctx, cache))

	_, err = casClient.SplitBlob(ctx, &repb.SplitBlobRequest{
		BlobDigest:     parentDigest,
		DigestFunction: repb.DigestFunction_SHA256,
	})
	require.Error(t, err)
	require.True(t, status.IsNotFoundError(err), "expected NotFoundError, got: %v", err)
}

func TestSpliceBlobSingleChunk(t *testing.T) {
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
	require.NoError(t, err)

	clientConn := runCASServer(ctx, t, te)
	casClient := repb.NewContentAddressableStorageClient(clientConn)

	// Upload a single chunk. This is not supported by the server.
	chunkData := []byte("this is a single chunk of data")
	chunkDigest, err := digest.Compute(bytes.NewReader(chunkData), repb.DigestFunction_BLAKE3)
	require.NoError(t, err)

	batchReq := &repb.BatchUpdateBlobsRequest{
		Requests: []*repb.BatchUpdateBlobsRequest_Request{
			{
				Digest: chunkDigest,
				Data:   chunkData,
			},
		},
		DigestFunction: repb.DigestFunction_BLAKE3,
	}
	_, err = casClient.BatchUpdateBlobs(ctx, batchReq)
	require.NoError(t, err)

	blobDigest := chunkDigest

	spliceReq := &repb.SpliceBlobRequest{
		BlobDigest:     blobDigest,
		ChunkDigests:   []*repb.Digest{chunkDigest},
		DigestFunction: repb.DigestFunction_BLAKE3,
	}

	_, err = casClient.SpliceBlob(ctx, spliceReq)
	require.Error(t, err)
	require.True(t, status.IsUnimplementedError(err), "expected UnimplementedError, got: %v", err)
}

func TestFindMissingBlobsWithChunkedBlob(t *testing.T) {
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
	require.NoError(t, err)

	clientConn := runCASServer(ctx, t, te)
	casClient := repb.NewContentAddressableStorageClient(clientConn)
	cache := te.GetCache()

	chunk1RN, chunk1 := testdigest.RandomCASResourceBuf(t, 1024*1024)
	chunk2RN, chunk2 := testdigest.RandomCASResourceBuf(t, 1024*1024)
	chunk3RN, chunk3 := testdigest.RandomCASResourceBuf(t, 1024*1024)
	chunk4RN, chunk4 := testdigest.RandomCASResourceBuf(t, 1024*1024)
	chunk5RN, chunk5 := testdigest.RandomCASResourceBuf(t, 1024*1024)
	fullBlob := bytes.Join([][]byte{chunk1, chunk2, chunk3, chunk4, chunk5}, nil)

	blobDigest, err := digest.Compute(bytes.NewReader(fullBlob), repb.DigestFunction_SHA256)
	require.NoError(t, err)

	require.NoError(t, cache.Set(ctx, chunk1RN, chunk1))
	require.NoError(t, cache.Set(ctx, chunk2RN, chunk2))
	require.NoError(t, cache.Set(ctx, chunk3RN, chunk3))
	require.NoError(t, cache.Set(ctx, chunk4RN, chunk4))
	require.NoError(t, cache.Set(ctx, chunk5RN, chunk5))

	manifest := &chunking.Manifest{
		BlobDigest: blobDigest,
		ChunkDigests: []*repb.Digest{
			chunk1RN.GetDigest(), chunk2RN.GetDigest(), chunk3RN.GetDigest(),
			chunk4RN.GetDigest(), chunk5RN.GetDigest(),
		},
		InstanceName:   "",
		DigestFunction: repb.DigestFunction_SHA256,
	}
	require.NoError(t, manifest.Store(ctx, cache))

	regularBlob := []byte("small")
	regularDigest, err := digest.Compute(bytes.NewReader(regularBlob), repb.DigestFunction_SHA256)
	require.NoError(t, err)

	rsp, err := casClient.FindMissingBlobs(ctx, &repb.FindMissingBlobsRequest{
		BlobDigests: []*repb.Digest{blobDigest, regularDigest},
	})
	require.NoError(t, err)

	require.Len(t, rsp.MissingBlobDigests, 1)
	require.Equal(t, regularDigest.GetHash(), rsp.MissingBlobDigests[0].GetHash())

	rsp, err = casClient.FindMissingBlobs(cdc.ContextWithChunked(ctx), &repb.FindMissingBlobsRequest{
		BlobDigests: []*repb.Digest{blobDigest, regularDigest},
	})
	require.NoError(t, err)
	require.ElementsMatch(t, digestStrings(blobDigest, regularDigest), digestStrings(rsp.MissingBlobDigests...))
}

func TestChunkedBlobAtCurrentWriteThresholdIsMissingButReadable(t *testing.T) {
	flags.Set(t, "cache.avg_chunk_size_bytes", 1024*1024)
	flags.Set(t, "cache.min_chunked_read_fallback_size_bytes", 2*1024*1024)

	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
	require.NoError(t, err)

	clientConn := runCASServer(ctx, t, te)
	casClient := repb.NewContentAddressableStorageClient(clientConn)
	bsClient := bspb.NewByteStreamClient(clientConn)
	cache := te.GetCache()

	chunk1RN, chunk1 := testdigest.RandomCASResourceBuf(t, 1024*1024)
	chunk2RN, chunk2 := testdigest.RandomCASResourceBuf(t, 1024*1024)
	chunk3RN, chunk3 := testdigest.RandomCASResourceBuf(t, 1024*1024)
	chunk4RN, chunk4 := testdigest.RandomCASResourceBuf(t, 1024*1024)
	fullBlob := bytes.Join([][]byte{chunk1, chunk2, chunk3, chunk4}, nil)

	blobDigest, err := digest.Compute(bytes.NewReader(fullBlob), repb.DigestFunction_SHA256)
	require.NoError(t, err)

	require.NoError(t, cache.Set(ctx, chunk1RN, chunk1))
	require.NoError(t, cache.Set(ctx, chunk2RN, chunk2))
	require.NoError(t, cache.Set(ctx, chunk3RN, chunk3))
	require.NoError(t, cache.Set(ctx, chunk4RN, chunk4))

	manifest := &chunking.Manifest{
		BlobDigest:     blobDigest,
		ChunkDigests:   []*repb.Digest{chunk1RN.GetDigest(), chunk2RN.GetDigest(), chunk3RN.GetDigest(), chunk4RN.GetDigest()},
		InstanceName:   "",
		DigestFunction: repb.DigestFunction_SHA256,
	}
	require.NoError(t, manifest.Store(ctx, cache))

	rsp, err := casClient.FindMissingBlobs(ctx, &repb.FindMissingBlobsRequest{
		BlobDigests: []*repb.Digest{blobDigest},
	})
	require.NoError(t, err)
	require.Len(t, rsp.MissingBlobDigests, 1)
	require.Equal(t, blobDigest.GetHash(), rsp.MissingBlobDigests[0].GetHash())

	var downloaded bytes.Buffer
	rn := digest.NewCASResourceName(blobDigest, "", repb.DigestFunction_SHA256)
	require.NoError(t, cachetools.GetBlob(ctx, bsClient, rn, &downloaded))
	require.Equal(t, fullBlob, downloaded.Bytes())
}

func TestBatchReadBlobsWithChunkedBlob(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		acceptableCompressors []repb.Compressor_Value
		wantCompressor        repb.Compressor_Value
		useCompressionCache   bool
	}{
		{
			name:           "Identity",
			wantCompressor: repb.Compressor_IDENTITY,
		},
		{
			name:                  "Zstd",
			acceptableCompressors: []repb.Compressor_Value{repb.Compressor_ZSTD},
			wantCompressor:        repb.Compressor_ZSTD,
			useCompressionCache:   true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			te := testenv.GetTestEnv(t)
			if tc.useCompressionCache {
				flags.Set(t, "cache.zstd_transcoding_enabled", true)
				te.SetCache(&casCompressionCache{Cache: te.GetCache()})
			}

			ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
			require.NoError(t, err)

			clientConn := runCASServer(ctx, t, te)
			casClient := repb.NewContentAddressableStorageClient(clientConn)
			cache := te.GetCache()

			regularBlob := []byte("regular blob")
			regularDigest, err := digest.Compute(bytes.NewReader(regularBlob), repb.DigestFunction_SHA256)
			require.NoError(t, err)
			require.NoError(t, cache.Set(ctx, digest.NewCASResourceName(regularDigest, "", repb.DigestFunction_SHA256).ToProto(), regularBlob))

			chunk1RN, chunk1 := testdigest.RandomCASResourceBuf(t, 1024*1024)
			chunk2RN, chunk2 := testdigest.RandomCASResourceBuf(t, 1024*1024)
			chunk3RN, chunk3 := testdigest.RandomCASResourceBuf(t, 1024*1024)
			chunkedBlob := append(append(chunk1, chunk2...), chunk3...)

			chunkedBlobDigest, err := digest.Compute(bytes.NewReader(chunkedBlob), repb.DigestFunction_SHA256)
			require.NoError(t, err)

			require.NoError(t, cache.Set(ctx, chunk1RN, chunk1))
			require.NoError(t, cache.Set(ctx, chunk2RN, chunk2))
			require.NoError(t, cache.Set(ctx, chunk3RN, chunk3))

			manifest := &chunking.Manifest{
				BlobDigest:     chunkedBlobDigest,
				ChunkDigests:   []*repb.Digest{chunk1RN.GetDigest(), chunk2RN.GetDigest(), chunk3RN.GetDigest()},
				InstanceName:   "",
				DigestFunction: repb.DigestFunction_SHA256,
			}
			require.NoError(t, manifest.Store(ctx, cache))

			wantByDigest := map[string][]byte{
				regularDigest.GetHash():     regularBlob,
				chunkedBlobDigest.GetHash(): chunkedBlob,
			}

			readResp, err := casClient.BatchReadBlobs(ctx, &repb.BatchReadBlobsRequest{
				Digests:               []*repb.Digest{regularDigest, chunkedBlobDigest},
				AcceptableCompressors: tc.acceptableCompressors,
			})
			require.NoError(t, err)
			require.Len(t, readResp.GetResponses(), len(wantByDigest))

			for _, resp := range readResp.GetResponses() {
				require.Equal(t, int32(gcodes.OK), resp.GetStatus().GetCode())
				require.Equal(t, tc.wantCompressor, resp.GetCompressor())

				wantBlob, ok := wantByDigest[resp.GetDigest().GetHash()]
				require.True(t, ok, "unexpected digest %s", resp.GetDigest().GetHash())
				if tc.wantCompressor == repb.Compressor_ZSTD {
					require.Equal(t, wantBlob, zstdDecompress(t, resp.GetData()))
				} else {
					require.Equal(t, wantBlob, resp.GetData())
				}
			}
		})
	}
}

func TestBatchReadBlobsWithMismatchedChunkedManifest(t *testing.T) {
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
	require.NoError(t, err)

	clientConn := runCASServer(ctx, t, te)
	casClient := repb.NewContentAddressableStorageClient(clientConn)
	cache := te.GetCache()

	chunkRN, chunk := testdigest.RandomCASResourceBuf(t, 1024)
	require.NoError(t, cache.Set(ctx, chunkRN, chunk))

	corruptDigest, _ := testdigest.NewReader(t, 3*1024*1024)
	manifest := &chunking.Manifest{
		BlobDigest:     corruptDigest,
		ChunkDigests:   []*repb.Digest{chunkRN.GetDigest()},
		InstanceName:   "",
		DigestFunction: repb.DigestFunction_SHA256,
	}
	require.NoError(t, manifest.StoreWithoutVerification(ctx, cache))

	readResp, err := casClient.BatchReadBlobs(ctx, &repb.BatchReadBlobsRequest{
		Digests: []*repb.Digest{corruptDigest},
	})
	require.NoError(t, err)
	require.Len(t, readResp.GetResponses(), 1)
	require.Equal(t, int32(gcodes.NotFound), readResp.GetResponses()[0].GetStatus().GetCode())
}

func TestBatchReadBlobsRejectsOversizedRequest(t *testing.T) {
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	clientConn := runCASServer(ctx, t, te)
	casClient := repb.NewContentAddressableStorageClient(clientConn)

	_, err := casClient.BatchReadBlobs(ctx, &repb.BatchReadBlobsRequest{
		Digests: []*repb.Digest{
			{Hash: strings.Repeat("a", 64), SizeBytes: 3 * 1000 * 1000},
			{Hash: strings.Repeat("b", 64), SizeBytes: 2 * 1000 * 1000},
		},
	})
	require.Error(t, err)
	require.Equal(t, gcodes.InvalidArgument, gstatus.Code(err))
}

func TestSpliceBlobReadOnlyKey(t *testing.T) {
	ctx := context.Background()
	te := testenv.GetTestEnv(t)

	readOnlyUser := &testauth.TestUser{
		UserID:       "US1",
		GroupID:      "GR1",
		Capabilities: []cappb.Capability{},
	}
	ta := testauth.NewTestAuthenticator(t, map[string]interfaces.UserInfo{readOnlyUser.UserID: readOnlyUser})
	te.SetAuthenticator(ta)

	ctx = testauth.WithAuthenticatedUserInfo(ctx, readOnlyUser)

	clientConn := runCASServer(ctx, t, te)
	casClient := repb.NewContentAddressableStorageClient(clientConn)

	spliceReq := &repb.SpliceBlobRequest{
		BlobDigest:     &repb.Digest{Hash: "abc123", SizeBytes: 100},
		ChunkDigests:   []*repb.Digest{{Hash: "chunk1", SizeBytes: 50}, {Hash: "chunk2", SizeBytes: 50}},
		DigestFunction: repb.DigestFunction_BLAKE3,
	}

	_, err := casClient.SpliceBlob(ctx, spliceReq)
	require.NoError(t, err)
}

func TestStreamingChunkMappingRPCsUnimplemented(t *testing.T) {
	ctx := context.Background()
	clientConn := runCASServer(ctx, t, testenv.GetTestEnv(t))
	casClient := repb.NewContentAddressableStorageClient(clientConn)

	getStream, err := casClient.GetChunkMapping(ctx, &repb.GetChunkMappingRequest{})
	require.NoError(t, err)
	_, err = getStream.Recv()
	require.Equal(t, gcodes.Unimplemented, gstatus.Code(err))

	registerStream, err := casClient.RegisterChunkMapping(ctx)
	require.NoError(t, err)
	_, err = registerStream.CloseAndRecv()
	require.Equal(t, gcodes.Unimplemented, gstatus.Code(err))
}

// treeCacheSpy records tree cache traffic. Tree cache entries are identified
// by their instance name.
type treeCacheSpy struct {
	interfaces.Cache

	mu           sync.Mutex
	blobGets     int
	findMissing  int
	pointers     []*capb.TreeCachePointer // in write order
	pointerRNs   []*rspb.ResourceName
	blobWrites   []*capb.TreeCache
	blobWriteRNs []*rspb.ResourceName
}

func isTreeCacheRN(rn *rspb.ResourceName) bool {
	return strings.HasPrefix(rn.GetInstanceName(), digest.TreeCacheRemoteInstanceName)
}

func (c *treeCacheSpy) Get(ctx context.Context, rn *rspb.ResourceName) ([]byte, error) {
	if isTreeCacheRN(rn) && rn.GetCacheType() == rspb.CacheType_CAS {
		c.mu.Lock()
		c.blobGets++
		c.mu.Unlock()
	}
	return c.Cache.Get(ctx, rn)
}

// Big TreeCaches are read with Reader instead of Get.
func (c *treeCacheSpy) Reader(ctx context.Context, rn *rspb.ResourceName, uncompressedOffset, limit int64) (io.ReadCloser, error) {
	if isTreeCacheRN(rn) && rn.GetCacheType() == rspb.CacheType_CAS {
		c.mu.Lock()
		c.blobGets++
		c.mu.Unlock()
	}
	return c.Cache.Reader(ctx, rn, uncompressedOffset, limit)
}

func (c *treeCacheSpy) FindMissing(ctx context.Context, rns []*rspb.ResourceName) ([]*repb.Digest, error) {
	c.mu.Lock()
	c.findMissing++
	c.mu.Unlock()
	return c.Cache.FindMissing(ctx, rns)
}

func (c *treeCacheSpy) Set(ctx context.Context, rn *rspb.ResourceName, data []byte) error {
	if !isTreeCacheRN(rn) {
		return c.Cache.Set(ctx, rn, data)
	}
	ptr := &capb.TreeCachePointer{}
	tc := &capb.TreeCache{}
	isPointer := rn.GetCacheType() == rspb.CacheType_AC
	if isPointer {
		_ = proto.Unmarshal(data, ptr)
	} else {
		_ = proto.Unmarshal(data, tc)
	}
	if err := c.Cache.Set(ctx, rn, data); err != nil {
		return err
	}
	// Recorded only once readable so that waitForPointers is a reliable signal.
	c.mu.Lock()
	defer c.mu.Unlock()
	if isPointer {
		c.pointers = append(c.pointers, ptr)
		c.pointerRNs = append(c.pointerRNs, rn)
	} else {
		c.blobWrites = append(c.blobWrites, tc)
		c.blobWriteRNs = append(c.blobWriteRNs, rn)
	}
	return nil
}

func (c *treeCacheSpy) resetCounts() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.blobGets = 0
	c.findMissing = 0
}

func (c *treeCacheSpy) counts() (blobGets, findMissing int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.blobGets, c.findMissing
}

func (c *treeCacheSpy) waitForPointers(t *testing.T, n int) {
	require.Eventually(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return len(c.pointers) >= n
	}, 30*time.Second, 10*time.Millisecond)
}

func (c *treeCacheSpy) blobRN(i int) *rspb.ResourceName {
	c.mu.Lock()
	defer c.mu.Unlock()
	rn := c.pointerRNs[i]
	return digest.NewResourceName(c.pointers[i].GetTreeCacheDigest(), rn.GetInstanceName(), rspb.CacheType_CAS, rn.GetDigestFunction()).ToProto()
}

type treeResult struct {
	dirs     map[string]int  // digests of directories sent inline, with counts
	subtrees map[string]bool // digests of cached subtree blobs sent
}

func getTreeWithSubtrees(ctx context.Context, t *testing.T, casClient repb.ContentAddressableStorageClient, rootDigest *repb.Digest) treeResult {
	return getTree(ctx, t, casClient, rootDigest, true)
}

func getTree(ctx context.Context, t *testing.T, casClient repb.ContentAddressableStorageClient, rootDigest *repb.Digest, sendSubtrees bool) treeResult {
	stream, err := casClient.GetTree(ctx, &repb.GetTreeRequest{
		RootDigest:               rootDigest,
		SendCachedSubtreeDigests: sendSubtrees,
	})
	require.NoError(t, err)
	res := treeResult{dirs: map[string]int{}, subtrees: map[string]bool{}}
	for {
		rsp, err := stream.Recv()
		if err == io.EOF {
			return res
		}
		require.NoError(t, err)
		for _, dir := range rsp.GetDirectories() {
			d, err := digest.ComputeForMessage(dir, repb.DigestFunction_SHA256)
			require.NoError(t, err)
			res.dirs[d.GetHash()]++
		}
		for _, st := range rsp.GetSubtrees() {
			res.subtrees[st.GetDigest().GetHash()] = true
		}
	}
}

func (c *treeCacheSpy) subtreeDirCount(t *testing.T, blobHash string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, ptr := range c.pointers {
		if ptr.GetTreeCacheDigest().GetHash() == blobHash {
			return int(ptr.GetDirCount())
		}
	}
	require.FailNow(t, "no pointer for subtree", blobHash)
	return 0
}

// assertCompleteTree checks that got, together with the subtrees it points to,
// covers exactly the directories of the full tree under root.
func (f *skipFetchFixture) assertCompleteTree(t *testing.T, root *repb.Digest, got treeResult) {
	full := getTree(f.ctx, t, f.casClient, root, false)
	require.Empty(t, full.subtrees)
	n := len(got.dirs)
	for h := range got.subtrees {
		n += f.spy.subtreeDirCount(t, h)
	}
	assert.Equal(t, len(full.dirs), n)
	for d := range got.dirs {
		assert.Contains(t, full.dirs, d)
	}
}

type skipFetchFixture struct {
	ctx       context.Context
	spy       *treeCacheSpy
	cache     interfaces.Cache
	casClient repb.ContentAddressableStorageClient
	// Reading rootDigest1 caches child1 and child2; rootDigest2 contains a
	// cached child2 and an uncached child3.
	rootDigest1, rootDigest2 *repb.Digest
	// Contains rootDigest2.
	nestedRoot *repb.Digest

	// For the splitting fixture: the cached subtree whose root TreeCache
	// references a split child, and that split child.
	splitRootBlob, splitChildBlob *rspb.ResourceName
}

// makePointersLegacy replaces every pointer with what older servers wrote.
func (c *treeCacheSpy) makePointersLegacy(ctx context.Context, t *testing.T) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, rn := range c.pointerRNs {
		buf, err := proto.Marshal(&repb.ActionResult{
			OutputFiles: []*repb.OutputFile{{Path: digest.TreeCacheRemoteInstanceName, Digest: c.pointers[i].GetTreeCacheDigest()}},
		})
		require.NoError(t, err)
		require.NoError(t, c.Cache.Set(ctx, rn, buf))
	}
}

func (c *treeCacheSpy) blobWrite(i int) *capb.TreeCache {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.blobWrites[i]
}

func setupSkipFetch(t *testing.T) *skipFetchFixture {
	flags.Set(t, "cache.tree_cache_write_probability", 1.0)
	// Only the roots of the depth-10 trees are large enough to be cached.
	flags.Set(t, "cache.tree_cache_min_descendents", 2000)

	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(context.Background(), te.GetAuthenticator())
	require.NoError(t, err)
	c, err := memory_cache.NewMemoryCache(1000000000)
	require.NoError(t, err)
	spy := &treeCacheSpy{Cache: c}
	te.SetCache(spy)
	clientConn := runCASServer(ctx, t, te)
	bsClient := bspb.NewByteStreamClient(clientConn)
	casClient := repb.NewContentAddressableStorageClient(clientConn)

	child1, _ := cas.MakeTree(ctx, t, bsClient, "", 10, 2)
	child2, _ := cas.MakeTree(ctx, t, bsClient, "", 10, 2)
	child3, _ := cas.MakeTree(ctx, t, bsClient, "", 1, 1)
	rootDigest1, err := cachetools.UploadProto(ctx, bsClient, "", repb.DigestFunction_SHA256, &repb.Directory{
		Directories: []*repb.DirectoryNode{{Name: "child1", Digest: child1}, {Name: "child2", Digest: child2}},
	})
	require.NoError(t, err)
	rootDigest2, err := cachetools.UploadProto(ctx, bsClient, "", repb.DigestFunction_SHA256, &repb.Directory{
		Directories: []*repb.DirectoryNode{{Name: "child2", Digest: child2}, {Name: "child3", Digest: child3}},
	})
	require.NoError(t, err)

	nestedRoot, err := cachetools.UploadProto(ctx, bsClient, "", repb.DigestFunction_SHA256, &repb.Directory{
		Directories: []*repb.DirectoryNode{{Name: "nested", Digest: rootDigest2}},
	})
	require.NoError(t, err)

	cas.ReadTree(ctx, t, casClient, "", rootDigest1)
	spy.waitForPointers(t, 2)
	// From here on, only read; don't write tree cache entries.
	flags.Set(t, "cache.tree_cache_write_probability", 0.0)
	return &skipFetchFixture{ctx: ctx, spy: spy, cache: c, casClient: casClient, rootDigest1: rootDigest1, rootDigest2: rootDigest2, nestedRoot: nestedRoot}
}

func testGetTreeSkipCachedSubtreeFetch(t *testing.T) {
	f := setupSkipFetch(t)

	flags.Set(t, "cache.get_tree_skip_cached_subtree_fetch", false)
	f.spy.resetCounts()
	want := getTreeWithSubtrees(f.ctx, t, f.casClient, f.rootDigest2)
	gets, findMissing := f.spy.counts()
	require.Len(t, want.subtrees, 1)
	assert.Positive(t, gets)
	assert.Zero(t, findMissing)

	flags.Set(t, "cache.get_tree_skip_cached_subtree_fetch", true)
	f.spy.resetCounts()
	got := getTreeWithSubtrees(f.ctx, t, f.casClient, f.rootDigest2)
	gets, findMissing = f.spy.counts()
	assert.Equal(t, want, got)
	assert.Zero(t, gets)
	assert.Positive(t, findMissing)
}

func testGetTreeSkipCachedSubtreeFetch_SubtreeBelowMinDirCountIsSentInline(t *testing.T) {
	f := setupSkipFetch(t)
	flags.Set(t, "cache.get_tree_subtree_min_dir_count", 100000)

	flags.Set(t, "cache.get_tree_skip_cached_subtree_fetch", false)
	want := getTreeWithSubtrees(f.ctx, t, f.casClient, f.rootDigest2)
	require.Empty(t, want.subtrees)

	flags.Set(t, "cache.get_tree_skip_cached_subtree_fetch", true)
	f.spy.resetCounts()
	got := getTreeWithSubtrees(f.ctx, t, f.casClient, f.rootDigest2)
	gets, _ := f.spy.counts()
	assert.Equal(t, want, got)
	assert.Positive(t, gets)
	f.assertCompleteTree(t, f.rootDigest2, got)
}

func testGetTreeSkipCachedSubtreeFetch_LegacyActionResultPointer(t *testing.T) {
	f := setupSkipFetch(t)
	flags.Set(t, "cache.get_tree_skip_cached_subtree_fetch", false)
	want := getTreeWithSubtrees(f.ctx, t, f.casClient, f.rootDigest2)
	require.Len(t, want.subtrees, 1)

	f.spy.makePointersLegacy(f.ctx, t)
	flags.Set(t, "cache.get_tree_skip_cached_subtree_fetch", true)

	f.spy.resetCounts()
	pointers := f.spy.pointerCount()
	got := getTreeWithSubtrees(f.ctx, t, f.casClient, f.rootDigest2)
	gets, findMissing := f.spy.counts()
	assert.Equal(t, want, got)
	assert.Positive(t, gets)
	assert.Zero(t, findMissing)
	assert.Equal(t, pointers, f.spy.pointerCount(), "legacy pointers are not rewritten")
}

func testGetTree_RewritesLegacyTreeCacheEntry(t *testing.T) {
	for _, tc := range []struct {
		name             string
		splittingMinSize int
		setup            func(t *testing.T) *skipFetchFixture
	}{
		{"unsplit", 10000, setupSkipFetch},
		{"split", 1000, setupSplitSkipFetch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags.Set(t, "cache.tree_cache_splitting_min_size", tc.splittingMinSize)
			f := tc.setup(t)
			flags.Set(t, "cache.get_tree_skip_cached_subtree_fetch", true)
			flags.Set(t, "cache.tree_cache_dedupe_entries", true)
			f.spy.makePointersLegacy(f.ctx, t)

			flags.Set(t, "cache.tree_cache_legacy_rewrite_probability", 1.0)
			pointers := f.spy.pointerCount()
			legacyHits := testmetrics.CounterValue(t, metrics.TreeCacheLegacyHitCount)
			legacy := getTreeWithSubtrees(f.ctx, t, f.casClient, f.rootDigest2)
			require.Len(t, legacy.subtrees, 1)
			assert.Equal(t, 1.0, testmetrics.CounterValue(t, metrics.TreeCacheLegacyHitCount)-legacyHits)
			f.spy.waitForPointers(t, pointers+1)

			// The rewritten entry can be skipped, isn't rewritten again, and is complete.
			f.spy.resetCounts()
			got := getTreeWithSubtrees(f.ctx, t, f.casClient, f.rootDigest2)
			gets, findMissing := f.spy.counts()
			require.Len(t, got.subtrees, 1)
			assert.Zero(t, gets)
			assert.Positive(t, findMissing)
			assert.Equal(t, 1.0, testmetrics.CounterValue(t, metrics.TreeCacheLegacyHitCount)-legacyHits)
			f.assertCompleteTree(t, f.rootDigest2, got)
		})
	}
}

func testGetTree_RewriteOfLegacyTreeCacheEntryDedupes(t *testing.T) {
	flags.Set(t, "cache.tree_cache_write_probability", 1.0)
	flags.Set(t, "cache.tree_cache_dedupe_entries", false)
	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(context.Background(), te.GetAuthenticator())
	require.NoError(t, err)
	mc, err := memory_cache.NewMemoryCache(1000000000)
	require.NoError(t, err)
	spy := &treeCacheSpy{Cache: mc}
	te.SetCache(spy)
	clientConn := runCASServer(ctx, t, te)
	bsClient := bspb.NewByteStreamClient(clientConn)
	casClient := repb.NewContentAddressableStorageClient(clientConn)

	shared, _ := cas.MakeTree(ctx, t, bsClient, "", 1, 1)
	n := uploadDirOf(ctx, t, bsClient, dirNode("a", shared), dirNode("b", shared))
	top := uploadDirOf(ctx, t, bsClient, dirNode("n", n))
	want := readTreeHashes(ctx, t, casClient, top)
	spy.waitForPointers(t, 1)
	require.Len(t, spy.blobWrite(0).GetChildren(), 5)
	spy.makePointersLegacy(ctx, t)

	flags.Set(t, "cache.tree_cache_write_probability", 0.0)
	flags.Set(t, "cache.tree_cache_dedupe_entries", true)
	flags.Set(t, "cache.tree_cache_legacy_rewrite_probability", 1.0)
	assert.Equal(t, want, readTreeHashes(ctx, t, casClient, top))
	spy.waitForPointers(t, 2)
	assert.Len(t, spy.blobWrite(1).GetChildren(), 3)
	assert.Equal(t, distinct(want), readTreeHashes(ctx, t, casClient, top))
}

// Tests a rollback scenario where newer servers have written TreeCachePointer protos, but
// an older server tries to read them as ActionResult protos.
// This test reproduces the old code path in GetTree that reads the ActionResults - it's the best we
// can do to simulate the rollback scenario. This test can be deleted when the ActionResult path is
// removed.
func testTreeCachePointer_RollbackOldServerSeesMiss(t *testing.T) {
	f := setupSkipFetch(t)

	f.spy.mu.Lock()
	rns := slices.Clone(f.spy.pointerRNs)
	f.spy.mu.Unlock()
	require.NotEmpty(t, rns)
	for _, rn := range rns {
		buf, err := f.cache.Get(f.ctx, rn)
		require.NoError(t, err)
		ar := &repb.ActionResult{}
		if err := proto.Unmarshal(buf, ar); err != nil {
			continue
		}
		hit := len(ar.OutputFiles) >= 1 && ar.OutputFiles[0].Path == digest.TreeCacheRemoteInstanceName
		assert.False(t, hit)
	}
}

func testGetTreeSkipCachedSubtreeFetch_MissingBlobFallsBackToWalk(t *testing.T) {
	f := setupSkipFetch(t)
	flags.Set(t, "cache.get_tree_skip_cached_subtree_fetch", false)
	full := getTree(f.ctx, t, f.casClient, f.rootDigest2, false)

	// Evict the blobs of both cached subtrees (child1 and child2).
	for i := range 2 {
		require.NoError(t, f.cache.Delete(f.ctx, f.spy.blobRN(i)))
	}

	flags.Set(t, "cache.get_tree_skip_cached_subtree_fetch", true)
	got := getTreeWithSubtrees(f.ctx, t, f.casClient, f.rootDigest2)
	assert.Empty(t, got.subtrees)
	assert.Equal(t, full.dirs, got.dirs)
}

func testGetTreeSkipCachedSubtreeFetch_MissingSplitChildFallsBackToWalk(t *testing.T) {
	flags.Set(t, "cache.tree_cache_splitting_min_size", 1000)
	f := setupSplitSkipFetch(t)

	flags.Set(t, "cache.get_tree_skip_cached_subtree_fetch", true)
	f.spy.resetCounts()
	got := getTreeWithSubtrees(f.ctx, t, f.casClient, f.rootDigest2)
	gets, findMissing := f.spy.counts()
	require.Contains(t, got.subtrees, f.splitRootBlob.GetDigest().GetHash())
	assert.Zero(t, gets)
	assert.Positive(t, findMissing)
	f.assertCompleteTree(t, f.rootDigest2, got)

	require.NoError(t, f.cache.Delete(f.ctx, f.splitChildBlob))
	got = getTreeWithSubtrees(f.ctx, t, f.casClient, f.rootDigest2)
	assert.NotContains(t, got.subtrees, f.splitRootBlob.GetDigest().GetHash())
	f.assertCompleteTree(t, f.rootDigest2, got)
}

func testGetTreeSkipCachedSubtreeFetch_WriteAboveCachedSubtreeIncludesContents(t *testing.T) {
	f := setupSkipFetch(t)
	flags.Set(t, "cache.get_tree_skip_cached_subtree_fetch", true)
	flags.Set(t, "cache.tree_cache_write_probability", 1.0)

	// The directory at level 1 contains the cached child2 and child3, so it is written.
	f.spy.mu.Lock()
	before := len(f.spy.blobWrites)
	f.spy.mu.Unlock()
	f.spy.resetCounts()
	getTreeWithSubtrees(f.ctx, t, f.casClient, f.nestedRoot)
	gets, _ := f.spy.counts()
	assert.Positive(t, gets, "contents of the cached subtree are needed for the write")

	require.Eventually(t, func() bool {
		f.spy.mu.Lock()
		defer f.spy.mu.Unlock()
		for _, tc := range f.spy.blobWrites[before:] {
			// child2 (2047 dirs) + child3 (2 dirs) + the nested dir itself.
			if len(tc.GetChildren()) >= 2050 {
				return true
			}
		}
		return false
	}, 30*time.Second, 10*time.Millisecond)
}

func setupSplitSkipFetch(t *testing.T) *skipFetchFixture {
	flags.Set(t, "cache.tree_cache_write_probability", 1.0)
	flags.Set(t, "cache.tree_cache_min_descendents", 2000)
	const seed = "split-skip-fetch-test"
	flags.Set(t, "cache.tree_cache_seed", seed)

	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(context.Background(), te.GetAuthenticator())
	require.NoError(t, err)
	c, err := memory_cache.NewMemoryCache(1000000000)
	require.NoError(t, err)
	spy := &treeCacheSpy{Cache: c}
	te.SetCache(spy)
	clientConn := runCASServer(ctx, t, te)
	bsClient := bspb.NewByteStreamClient(clientConn)
	casClient := repb.NewContentAddressableStorageClient(clientConn)

	nodeModules, _ := cas.MakeTree(ctx, t, bsClient, "", 10, 2)
	child3, _ := cas.MakeTree(ctx, t, bsClient, "", 1, 1)
	// Distinct from child3 so that no directory appears both inline and in a subtree.
	child4, _ := cas.MakeTree(ctx, t, bsClient, "", 1, 1)
	upload := func(d *repb.Directory) *repb.Digest {
		rn, err := cachetools.UploadProto(ctx, bsClient, "", repb.DigestFunction_SHA256, d)
		require.NoError(t, err)
		return rn
	}
	inner := upload(&repb.Directory{Directories: []*repb.DirectoryNode{{Name: "node_modules", Digest: nodeModules}, {Name: "child3", Digest: child3}}})
	w := upload(&repb.Directory{Directories: []*repb.DirectoryNode{{Name: "inner", Digest: inner}}})
	x := upload(&repb.Directory{Directories: []*repb.DirectoryNode{{Name: "w", Digest: w}}})
	y := upload(&repb.Directory{Directories: []*repb.DirectoryNode{{Name: "w", Digest: w}, {Name: "child4", Digest: child4}}})

	// Caches w, inner and node_modules.
	cas.ReadTree(ctx, t, casClient, "", x)
	spy.waitForPointers(t, 3)
	flags.Set(t, "cache.tree_cache_write_probability", 0.0)

	f := &skipFetchFixture{ctx: ctx, spy: spy, cache: c, casClient: casClient, rootDigest2: y}
	// The split entry is w's: it is the one reached from y as a cached subtree.
	wPointer, err := digest.Compute(strings.NewReader(w.GetHash()+seed), repb.DigestFunction_SHA256)
	require.NoError(t, err)
	spy.mu.Lock()
	idx := slices.IndexFunc(spy.pointerRNs, func(rn *rspb.ResourceName) bool {
		return rn.GetCacheType() == rspb.CacheType_AC && rn.GetDigest().GetHash() == wPointer.GetHash()
	})
	var ptr *capb.TreeCachePointer
	if idx >= 0 {
		ptr = spy.pointers[idx]
	}
	spy.mu.Unlock()
	require.GreaterOrEqual(t, idx, 0, "expected a tree cache pointer for w")
	require.NotEmpty(t, ptr.GetTreeCacheChildren(), "expected w's entry to be split")
	f.splitRootBlob = spy.blobRN(idx)
	f.splitChildBlob = ptr.GetTreeCacheChildren()[0]
	return f
}

func (c *treeCacheSpy) lastPointer(t *testing.T, dirHash, seed string) *capb.TreeCachePointer {
	key, err := digest.Compute(strings.NewReader(dirHash+seed), repb.DigestFunction_SHA256)
	require.NoError(t, err)
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, ptr := range slices.Backward(c.pointers) {
		if c.pointerRNs[i].GetDigest().GetHash() == key.GetHash() {
			return ptr
		}
	}
	require.FailNow(t, "no pointer for directory", dirHash)
	return nil
}

func (c *treeCacheSpy) waitForPointerWrites(t *testing.T, dirHash, seed string, n int) {
	ptr, err := digest.Compute(strings.NewReader(dirHash+seed), repb.DigestFunction_SHA256)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		writes := 0
		for _, rn := range c.pointerRNs {
			if rn.GetDigest().GetHash() == ptr.GetHash() {
				writes++
			}
		}
		return writes >= n
	}, 30*time.Second, 10*time.Millisecond)
}

func (c *treeCacheSpy) pointerCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.pointers)
}

// Counts the number of directories in a tree, including duplicates.
func countTreeDirs(ctx context.Context, t *testing.T, casClient repb.ContentAddressableStorageClient, rootDigest *repb.Digest) int {
	stream, err := casClient.GetTree(ctx, &repb.GetTreeRequest{RootDigest: rootDigest})
	require.NoError(t, err)
	n := 0
	for {
		rsp, err := stream.Recv()
		if err == io.EOF {
			return n
		}
		require.NoError(t, err)
		n += len(rsp.GetDirectories())
	}
}

// setupSharedSplitTree reads a tree whose cached directory "top" contains the
// same split node_modules under two paths, and returns the root and top.
func setupSharedSplitTree(t *testing.T) (ctx context.Context, spy *treeCacheSpy, casClient repb.ContentAddressableStorageClient, root, top *repb.Digest, seed string) {
	flags.Set(t, "cache.tree_cache_write_probability", 1.0)
	flags.Set(t, "cache.tree_cache_min_descendents", 3000)
	flags.Set(t, "cache.tree_cache_splitting_min_size", 1000)
	seed = "shared-split-test"
	flags.Set(t, "cache.tree_cache_seed", seed)

	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(context.Background(), te.GetAuthenticator())
	require.NoError(t, err)
	c, err := memory_cache.NewMemoryCache(1000000000)
	require.NoError(t, err)
	spy = &treeCacheSpy{Cache: c}
	te.SetCache(spy)
	clientConn := runCASServer(ctx, t, te)
	bsClient := bspb.NewByteStreamClient(clientConn)
	casClient = repb.NewContentAddressableStorageClient(clientConn)

	nodeModules, _ := cas.MakeTree(ctx, t, bsClient, "", 10, 2)
	child3, _ := cas.MakeTree(ctx, t, bsClient, "", 1, 1)
	child4, _ := cas.MakeTree(ctx, t, bsClient, "", 1, 1)
	upload := func(d *repb.Directory) *repb.Digest {
		rn, err := cachetools.UploadProto(ctx, bsClient, "", repb.DigestFunction_SHA256, d)
		require.NoError(t, err)
		return rn
	}
	a := upload(&repb.Directory{Directories: []*repb.DirectoryNode{{Name: "node_modules", Digest: nodeModules}, {Name: "child3", Digest: child3}}})
	b := upload(&repb.Directory{Directories: []*repb.DirectoryNode{{Name: "node_modules", Digest: nodeModules}, {Name: "child4", Digest: child4}}})
	top = upload(&repb.Directory{Directories: []*repb.DirectoryNode{{Name: "a", Digest: a}, {Name: "b", Digest: b}}})
	root = upload(&repb.Directory{Directories: []*repb.DirectoryNode{{Name: "top", Digest: top}}})

	// Only top (~4100 dirs) is big enough to cache, so its pointer write is the
	// last background write; a, b and node_modules (~2050 each) are not cached.
	cas.ReadTree(ctx, t, casClient, "", root)
	spy.waitForPointerWrites(t, top.GetHash(), seed, 1)
	flags.Set(t, "cache.tree_cache_write_probability", 0.0)
	return
}

func testTreeCachePointerDirCount_SharedSplitChildCountedOnce(t *testing.T) {
	ctx, spy, casClient, root, top, seed := setupSharedSplitTree(t)

	ptr := spy.lastPointer(t, top.GetHash(), seed)
	require.Len(t, ptr.GetTreeCacheChildren(), 1, "the split child appears under two paths but is stored once")
	// The root directory is not part of the cached entry.
	assert.Equal(t, countTreeDirs(ctx, t, casClient, root)-1, int(ptr.GetDirCount()))
}

// dedupeSpy records tree cache entries and counts directory fetches.
type dedupeSpy struct {
	interfaces.Cache
	mu       sync.Mutex
	blobs    map[string][]byte
	pointers []string // hashes of the tree cache blobs the pointers refer to
	// multiGets counts GetMulti calls, which GetTree makes to fetch the
	// directories under each node it doesn't find in the tree cache.
	multiGets int
}

func (c *dedupeSpy) GetMulti(ctx context.Context, resources []*rspb.ResourceName) (map[*repb.Digest][]byte, error) {
	c.mu.Lock()
	c.multiGets++
	c.mu.Unlock()
	return c.Cache.GetMulti(ctx, resources)
}

func (c *dedupeSpy) getMultiCalls() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.multiGets
}

func (c *dedupeSpy) treeCacheBlob(t *testing.T, hash string) *capb.TreeCache {
	c.mu.Lock()
	defer c.mu.Unlock()
	tc := &capb.TreeCache{}
	require.NoError(t, proto.Unmarshal(c.blobs[hash], tc))
	return tc
}

func (c *dedupeSpy) Set(ctx context.Context, r *rspb.ResourceName, data []byte) error {
	isCAS := r.GetCacheType() == rspb.CacheType_CAS
	if isCAS {
		c.mu.Lock()
		c.blobs[r.GetDigest().GetHash()] = slices.Clone(data)
		c.mu.Unlock()
	}
	if err := c.Cache.Set(ctx, r, data); err != nil {
		return err
	}
	// Record the pointer only once it is readable.
	if !isCAS {
		ptr := &capb.TreeCachePointer{}
		if err := proto.Unmarshal(data, ptr); err == nil && ptr.GetTreeCacheDigest() != nil {
			c.mu.Lock()
			c.pointers = append(c.pointers, ptr.GetTreeCacheDigest().GetHash())
			c.mu.Unlock()
		}
	}
	return nil
}

// treeCaches waits for n tree cache pointers and returns the entries they refer to.
func (c *dedupeSpy) treeCaches(t *testing.T, n int) []*capb.TreeCache {
	require.Eventually(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return len(c.pointers) >= n
	}, 30*time.Second, 10*time.Millisecond)
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*capb.TreeCache
	for _, h := range c.pointers {
		tc := &capb.TreeCache{}
		require.NoError(t, proto.Unmarshal(c.blobs[h], tc))
		out = append(out, tc)
	}
	return out
}

func newTreeCacheSpyServer(t *testing.T) (context.Context, *dedupeSpy, bspb.ByteStreamClient, repb.ContentAddressableStorageClient) {
	return newTreeCacheSpyServerWithEnv(t, testenv.GetTestEnv(t))
}

func newTreeCacheSpyServerWithEnv(t *testing.T, te *testenv.TestEnv) (context.Context, *dedupeSpy, bspb.ByteStreamClient, repb.ContentAddressableStorageClient) {
	ctx := context.Background()
	ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
	require.NoError(t, err)
	mc, err := memory_cache.NewMemoryCache(1000000000)
	require.NoError(t, err)
	spy := &dedupeSpy{Cache: mc, blobs: map[string][]byte{}}
	te.SetCache(spy)
	clientConn := runCASServer(ctx, t, te)
	return ctx, spy, bspb.NewByteStreamClient(clientConn), repb.NewContentAddressableStorageClient(clientConn)
}

// mapFileCache is the part of an executor's file cache that tree cache
// subtrees use.
type mapFileCache struct {
	interfaces.FileCache
	files map[string][]byte
}

func (c *mapFileCache) Read(ctx context.Context, node *repb.FileNode) ([]byte, error) {
	b, ok := c.files[node.GetDigest().GetHash()]
	if !ok {
		return nil, status.NotFoundError("not in file cache")
	}
	return b, nil
}

func (c *mapFileCache) Write(ctx context.Context, node *repb.FileNode, b []byte) (int, error) {
	c.files[node.GetDigest().GetHash()] = b
	return len(b), nil
}

func dirNode(name string, d *repb.Digest) *repb.DirectoryNode {
	return &repb.DirectoryNode{Name: name, Digest: d}
}

func (c *dedupeSpy) pointerCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.pointers)
}

// chainOf uploads a chain of n nested directories and returns the outermost.
func chainOf(ctx context.Context, t *testing.T, bsClient bspb.ByteStreamClient, n int) *repb.Digest {
	d := uploadDirOf(ctx, t, bsClient)
	for range n - 1 {
		d = uploadDirOf(ctx, t, bsClient, dirNode("d", d))
	}
	return d
}

func testGetTreeCachingAdmitOnSecondWalk(t *testing.T) {
	flags.Set(t, "cache.tree_cache_write_probability", 0.0)
	flags.Set(t, "cache.tree_cache_admit_on_second_walk", true)
	ctx, spy, bsClient, casClient := newTreeCacheSpyServer(t)

	// A chain of directories below the root, each of which could be cached.
	root := uploadDirOf(ctx, t, bsClient, dirNode("n", chainOf(ctx, t, bsClient, 4)))

	want := readTreeHashes(ctx, t, casClient, root)
	assert.Equal(t, 0, spy.pointerCount(), "the first walk writes nothing")

	assert.Equal(t, want, readTreeHashes(ctx, t, casClient, root))
	entries := spy.treeCaches(t, 1)
	require.Len(t, entries, 1)
	// The entry is the top directory's: everything except the root.
	wantBelowRoot := slices.DeleteFunc(slices.Clone(want), func(h string) bool { return h == root.GetHash() })
	assert.Equal(t, wantBelowRoot, entryHashes(entries[0]))

	// The third walk reads the highest entry: only the root's children are fetched.
	fetchesBefore := spy.getMultiCalls()
	assert.Equal(t, want, readTreeHashes(ctx, t, casClient, root))
	assert.Equal(t, 1, spy.getMultiCalls()-fetchesBefore)
	assert.Equal(t, 1, spy.pointerCount(), "only the highest directory is written")
}

func testGetTreeCachingAdmitOnSecondWalkIgnoresWriteProbability(t *testing.T) {
	flags.Set(t, "cache.tree_cache_write_probability", 1.0)
	flags.Set(t, "cache.tree_cache_admit_on_second_walk", true)
	ctx, spy, bsClient, casClient := newTreeCacheSpyServer(t)

	root := uploadDirOf(ctx, t, bsClient, dirNode("n", chainOf(ctx, t, bsClient, 4)))
	readTreeHashes(ctx, t, casClient, root)
	assert.Equal(t, 0, spy.pointerCount())
}

func testGetTreeCachingAdmitOnSecondWalkIsPerGroup(t *testing.T) {
	flags.Set(t, "cache.tree_cache_write_probability", 0.0)
	flags.Set(t, "cache.tree_cache_admit_on_second_walk", true)
	te := testenv.GetTestEnv(t)
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1", "US2", "GR2"))
	te.SetAuthenticator(auth)
	_, spy, bsClient, casClient := newTreeCacheSpyServerWithEnv(t, te)

	// The same tree in two groups, walked once by each.
	for _, user := range []string{"US1", "US2"} {
		ctx, err := auth.WithAuthenticatedUser(context.Background(), user)
		require.NoError(t, err)
		root := uploadDirOf(ctx, t, bsClient, dirNode("n", chainOf(ctx, t, bsClient, 4)))
		readTreeHashes(ctx, t, casClient, root)
	}
	assert.Equal(t, 0, spy.pointerCount())
}

func testGetTreeCachingAdmitOnSecondWalkRecordsWalksBelowAWrite(t *testing.T) {
	flags.Set(t, "cache.tree_cache_write_probability", 0.0)
	flags.Set(t, "cache.tree_cache_admit_on_second_walk", true)
	te := testenv.GetTestEnv(t)
	clock := clockwork.NewFakeClock()
	te.SetClock(clock)
	ctx, spy, bsClient, casClient := newTreeCacheSpyServerWithEnv(t, te)
	const rotation = 30 * time.Minute

	shared := chainOf(ctx, t, bsClient, 5)
	rootA := uploadDirOf(ctx, t, bsClient, dirNode("a", uploadDirOf(ctx, t, bsClient, dirNode("x", shared))))
	readTreeHashes(ctx, t, casClient, rootA)

	// The second walk writes the top entry, so shared is walked below a write
	// and recorded only in the filter that is current now.
	clock.Advance(rotation + time.Minute)
	readTreeHashes(ctx, t, casClient, rootA)
	require.Len(t, spy.treeCaches(t, 1), 1)

	// The first walk's filter is gone, leaving only the second walk's record.
	// shared is admitted on its first walk under a different parent.
	clock.Advance(rotation)
	rootB := uploadDirOf(ctx, t, bsClient, dirNode("b", shared))
	readTreeHashes(ctx, t, casClient, rootB)
	entries := spy.treeCaches(t, 2)
	require.Len(t, entries, 2)
	assert.Equal(t, readTreeHashes(ctx, t, casClient, shared), entryHashes(entries[1]))
}

func testGetTreeCachingAdmitOnSecondWalkWindow(t *testing.T) {
	for _, tc := range []struct {
		name      string
		sinceWalk time.Duration
		wantWrite bool
	}{
		{name: "within the first rotation", sinceWalk: 10 * time.Minute, wantWrite: true},
		{name: "after one rotation", sinceWalk: 40 * time.Minute, wantWrite: true},
		{name: "after two rotations", sinceWalk: 2 * time.Hour, wantWrite: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags.Set(t, "cache.tree_cache_write_probability", 0.0)
			flags.Set(t, "cache.tree_cache_admit_on_second_walk", true)
			te := testenv.GetTestEnv(t)
			clock := clockwork.NewFakeClock()
			te.SetClock(clock)
			ctx, spy, bsClient, casClient := newTreeCacheSpyServerWithEnv(t, te)

			root := uploadDirOf(ctx, t, bsClient, dirNode("n", chainOf(ctx, t, bsClient, 4)))
			readTreeHashes(ctx, t, casClient, root)
			clock.Advance(tc.sinceWalk)
			readTreeHashes(ctx, t, casClient, root)
			if tc.wantWrite {
				spy.treeCaches(t, 1)
			}
			assert.Equal(t, boolToInt(tc.wantWrite), spy.pointerCount())
		})
	}
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func uploadDirOf(ctx context.Context, t *testing.T, bsClient bspb.ByteStreamClient, nodes ...*repb.DirectoryNode) *repb.Digest {
	d, err := cachetools.UploadProto(ctx, bsClient, "", repb.DigestFunction_SHA256, &repb.Directory{Directories: nodes})
	require.NoError(t, err)
	return d
}

// readTreeHashes returns the sorted hashes of the directories GetTree returns.
func readTreeHashes(ctx context.Context, t *testing.T, casClient repb.ContentAddressableStorageClient, root *repb.Digest) []string {
	stream, err := casClient.GetTree(ctx, &repb.GetTreeRequest{RootDigest: root})
	require.NoError(t, err)
	var hashes []string
	for {
		rsp, err := stream.Recv()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		for _, dir := range rsp.GetDirectories() {
			d, err := digest.ComputeForMessage(dir, repb.DigestFunction_SHA256)
			require.NoError(t, err)
			hashes = append(hashes, d.GetHash())
		}
	}
	slices.Sort(hashes)
	return hashes
}

func distinct(sorted []string) []string {
	return slices.Compact(slices.Clone(sorted))
}

func entryHashes(tc *capb.TreeCache) []string {
	var hashes []string
	for _, d := range tc.GetChildren() {
		hashes = append(hashes, d.GetResourceName().GetDigest().GetHash())
	}
	slices.Sort(hashes)
	return hashes
}

// entryContaining returns the one entry that has the directory in it.
func entryContaining(t *testing.T, entries []*capb.TreeCache, dir *repb.Digest) *capb.TreeCache {
	var found []*capb.TreeCache
	for _, e := range entries {
		if slices.Contains(entryHashes(e), dir.GetHash()) {
			found = append(found, e)
		}
	}
	require.Len(t, found, 1)
	return found[0]
}

func testGetTreeCachingDedupeEntries(t *testing.T) {
	for _, dedupe := range []bool{false, true} {
		t.Run(fmt.Sprintf("dedupe=%v", dedupe), func(t *testing.T) {
			flags.Set(t, "cache.tree_cache_write_probability", 1.0)
			flags.Set(t, "cache.tree_cache_dedupe_entries", dedupe)
			ctx, spy, bsClient, casClient := newTreeCacheSpyServer(t)

			// top/n has the same directory (and its child) at two paths.
			shared, _ := cas.MakeTree(ctx, t, bsClient, "", 1, 1)
			n := uploadDirOf(ctx, t, bsClient, dirNode("a", shared), dirNode("b", shared))
			top := uploadDirOf(ctx, t, bsClient, dirNode("n", n))

			// An uncached read returns a directory at every path.
			want := readTreeHashes(ctx, t, casClient, top)
			require.Greater(t, len(want), len(distinct(want)))
			entries := spy.treeCaches(t, 1)
			// n, shared and shared's child; twice each without dedupe.
			if dedupe {
				assert.Len(t, entries[0].GetChildren(), 3)
			} else {
				assert.Len(t, entries[0].GetChildren(), 5)
			}

			// The second read is served from the tree cache: only the root's
			// children are fetched. A deduped hit returns a repeated
			// directory once.
			flags.Set(t, "cache.tree_cache_write_probability", 0.0)
			fetchesBefore := spy.getMultiCalls()
			got := readTreeHashes(ctx, t, casClient, top)
			assert.Equal(t, 1, spy.getMultiCalls()-fetchesBefore)
			if dedupe {
				assert.Equal(t, distinct(want), got)
			} else {
				assert.Equal(t, want, got)
			}
		})
	}
}

// uploadRepeatedDirs uploads root/wrap/{child,other}, where child/n/{a,b} and
// other/s are the same directory. Reading pre caches the entries for child
// (level 1) and n.
func uploadRepeatedDirs(ctx context.Context, t *testing.T, bsClient bspb.ByteStreamClient) (pre, root, wrap *repb.Digest) {
	shared, _ := cas.MakeTree(ctx, t, bsClient, "", 1, 1)
	n := uploadDirOf(ctx, t, bsClient, dirNode("a", shared), dirNode("b", shared))
	child := uploadDirOf(ctx, t, bsClient, dirNode("n", n))
	other := uploadDirOf(ctx, t, bsClient, dirNode("s", shared))
	wrap = uploadDirOf(ctx, t, bsClient, dirNode("child", child), dirNode("other", other))
	root = uploadDirOf(ctx, t, bsClient, dirNode("wrap", wrap))
	pre = uploadDirOf(ctx, t, bsClient, dirNode("c", child))
	return pre, root, wrap
}

func testGetTreeCachingDedupeEntriesCopiedIntoParent(t *testing.T) {
	for _, dedupe := range []bool{false, true} {
		t.Run(fmt.Sprintf("dedupe=%v", dedupe), func(t *testing.T) {
			flags.Set(t, "cache.tree_cache_write_probability", 1.0)
			flags.Set(t, "cache.tree_cache_dedupe_entries", dedupe)
			ctx, spy, bsClient, casClient := newTreeCacheSpyServer(t)
			pre, root, wrap := uploadRepeatedDirs(ctx, t, bsClient)

			readTreeHashes(ctx, t, casClient, pre)
			spy.treeCaches(t, 2)

			// wrap (level 1) merges child's cached contents with other's
			// directories; shared is in both.
			want := readTreeHashes(ctx, t, casClient, root)
			// The entries for n and child, then wrap and other.
			wrapEntry := entryContaining(t, spy.treeCaches(t, 4), wrap)
			got := entryHashes(wrapEntry)
			// wrap, child, n, shared, shared's child and other.
			require.Len(t, distinct(got), 6)
			if dedupe {
				assert.Equal(t, distinct(got), got)
			} else {
				assert.Len(t, got, 10)
			}

			flags.Set(t, "cache.tree_cache_write_probability", 0.0)
			fetchesBefore := spy.getMultiCalls()
			hit := readTreeHashes(ctx, t, casClient, root)
			assert.Equal(t, 1, spy.getMultiCalls()-fetchesBefore)
			if dedupe {
				assert.Equal(t, distinct(want), hit)
			} else {
				assert.Equal(t, want, hit)
			}
		})
	}
}

func testGetTreeCachingDedupeEntriesSplitChildren(t *testing.T) {
	for _, dedupe := range []bool{false, true} {
		t.Run(fmt.Sprintf("dedupe=%v", dedupe), func(t *testing.T) {
			flags.Set(t, "cache.tree_cache_write_probability", 1.0)
			flags.Set(t, "cache.tree_cache_splitting_min_size", 3)
			flags.Set(t, "cache.tree_cache_dedupe_entries", dedupe)
			ctx, spy, bsClient, casClient := newTreeCacheSpyServer(t)

			shared, _ := cas.MakeTree(ctx, t, bsClient, "", 1, 1)
			nodeModules := uploadDirOf(ctx, t, bsClient, dirNode("a", shared), dirNode("b", shared))
			pkg := uploadDirOf(ctx, t, bsClient, dirNode("node_modules", nodeModules))
			top := uploadDirOf(ctx, t, bsClient, dirNode("pkg", pkg))

			want := readTreeHashes(ctx, t, casClient, top)
			// pkg's entry, with node_modules split out, and node_modules' own.
			var split *capb.TreeCache
			for _, e := range spy.treeCaches(t, 2) {
				if len(e.GetTreeCacheChildren()) > 0 {
					split = e
				}
			}
			require.NotNil(t, split)
			require.Len(t, split.GetTreeCacheChildren(), 1)
			child := spy.treeCacheBlob(t, split.GetTreeCacheChildren()[0].GetDigest().GetHash())
			got := entryHashes(child)
			// node_modules, shared and shared's child.
			require.Len(t, distinct(got), 3)
			if dedupe {
				assert.Equal(t, distinct(got), got)
			} else {
				assert.Len(t, got, 5)
			}

			flags.Set(t, "cache.tree_cache_write_probability", 0.0)
			fetchesBefore := spy.getMultiCalls()
			hit := readTreeHashes(ctx, t, casClient, top)
			assert.Equal(t, 1, spy.getMultiCalls()-fetchesBefore)
			if dedupe {
				assert.Equal(t, distinct(want), hit)
			} else {
				assert.Equal(t, want, hit)
			}
		})
	}
}

// Executors read cached subtrees by reference; the directories they get must
// be the same as an inline GetTree returns.
func testGetTreeCachingDedupeEntriesExecutorPath(t *testing.T) {
	for _, dedupe := range []bool{false, true} {
		t.Run(fmt.Sprintf("dedupe=%v", dedupe), func(t *testing.T) {
			flags.Set(t, "cache.tree_cache_write_probability", 1.0)
			flags.Set(t, "cache.tree_cache_dedupe_entries", dedupe)
			flags.Set(t, "cache.request_cached_subtree_digests", true)
			flags.Set(t, "cache.get_tree_subtree_min_dir_count", 2)
			ctx, spy, bsClient, casClient := newTreeCacheSpyServer(t)
			pre, root, wrap := uploadRepeatedDirs(ctx, t, bsClient)
			rootRN := digest.NewCASResourceName(root, "", repb.DigestFunction_SHA256)

			fc := &mapFileCache{files: map[string][]byte{}}

			readTreeHashes(ctx, t, casClient, pre)
			spy.treeCaches(t, 2)

			readExecutorTree := func() map[digest.Key]*repb.Directory {
				written := testmetrics.CounterValue(t, metrics.GetTreeFilecacheTreesWritten)
				tree, err := cachetools.GetAndMaybeCacheTreeFromRootDirectoryDigest(ctx, casClient, rootRN, fc, bsClient)
				require.NoError(t, err)
				assert.Greater(t, testmetrics.CounterValue(t, metrics.GetTreeFilecacheTreesWritten), written, "no subtree was read by reference")
				_, dirMap, err := dirtools.DirMapFromTree(tree, repb.DigestFunction_SHA256)
				require.NoError(t, err)
				return dirMap
			}
			assertMatchesInline := func(got map[digest.Key]*repb.Directory) {
				tree, err := cachetools.GetTreeFromRootDirectoryDigest(ctx, casClient, rootRN)
				require.NoError(t, err)
				_, want, err := dirtools.DirMapFromTree(tree, repb.DigestFunction_SHA256)
				require.NoError(t, err)
				require.Len(t, want, 7) // root, wrap, child, n, shared, its child, other
				assert.Len(t, got, len(want))
				for k := range want {
					assert.Contains(t, got, k)
				}
			}

			// Wrap's entry isn't written yet, so this read gets child as a
			// cached subtree and writes wrap's entry from its contents and
			// other's directories.
			assertMatchesInline(readExecutorTree())

			wrapEntry := entryHashes(entryContaining(t, spy.treeCaches(t, 4), wrap))
			if dedupe {
				assert.Equal(t, distinct(wrapEntry), wrapEntry)
			} else {
				assert.NotEqual(t, distinct(wrapEntry), wrapEntry)
			}

			// Now all of wrap is a cached subtree.
			assertMatchesInline(readExecutorTree())
		})
	}
}

func testGetTreeCachingEntryOrderIsDeterministic(t *testing.T) {
	flags.Set(t, "cache.tree_cache_write_probability", 1.0)
	ctx, spy, bsClient, casClient := newTreeCacheSpyServer(t)

	// Siblings with nested children of differing depth, so completion order
	// differs from child order.
	var kids []*repb.DirectoryNode
	for i := range 16 {
		leaf, _ := cas.MakeTree(ctx, t, bsClient, "", 1, i+1)
		mid := uploadDirOf(ctx, t, bsClient, dirNode("m", leaf))
		kids = append(kids, dirNode(fmt.Sprintf("k%02d", i), mid))
	}
	top := uploadDirOf(ctx, t, bsClient, kids...)
	// The root (level 0) is never cached; top is level 1.
	root := uploadDirOf(ctx, t, bsClient, dirNode("top", top))

	want := []string{top.GetHash()}
	var preorder func(d *repb.Digest)
	preorder = func(d *repb.Digest) {
		dir := &repb.Directory{}
		require.NoError(t, cachetools.GetBlobAsProto(ctx, bsClient, digest.NewCASResourceName(d, "", repb.DigestFunction_SHA256), dir))
		for _, n := range dir.GetDirectories() {
			want = append(want, n.GetDigest().GetHash())
			preorder(n.GetDigest())
		}
	}
	preorder(top)

	readTreeHashes(ctx, t, casClient, root)
	var got []string
	require.Eventually(t, func() bool {
		spy.mu.Lock()
		n := len(spy.pointers)
		spy.mu.Unlock()
		for _, e := range spy.treeCaches(t, n) {
			if e.GetChildren()[0].GetResourceName().GetDigest().GetHash() == top.GetHash() {
				got = got[:0]
				for _, c := range e.GetChildren() {
					got = append(got, c.GetResourceName().GetDigest().GetHash())
				}
				return true
			}
		}
		return false
	}, 30*time.Second, 10*time.Millisecond)
	assert.Equal(t, want, got)
}

func TestRawTreeCacheMessagesAreWireCompatible(t *testing.T) {
	rn := &rspb.ResourceName{
		Digest:         &repb.Digest{Hash: strings.Repeat("a", 64), SizeBytes: 42},
		InstanceName:   "inst",
		DigestFunction: repb.DigestFunction_SHA256,
		CacheType:      rspb.CacheType_CAS,
	}
	dir := &repb.Directory{
		Files:       []*repb.FileNode{{Name: "f", Digest: rn.GetDigest(), IsExecutable: true}},
		Directories: []*repb.DirectoryNode{{Name: "d", Digest: rn.GetDigest()}},
		Symlinks:    []*repb.SymlinkNode{{Name: "s", Target: "f"}},
	}
	dirBytes, err := proto.Marshal(dir)
	require.NoError(t, err)

	typed := &capb.TreeCache{
		Children:          []*capb.DirectoryWithDigest{{Directory: dir, ResourceName: rn}, {Directory: dir, ResourceName: rn}},
		TreeCacheChildren: []*rspb.ResourceName{rn},
	}
	raw := &capb.RawTreeCache{
		Children:          []*capb.RawDirectoryWithDigest{{Directory: dirBytes, ResourceName: rn}, {Directory: dirBytes, ResourceName: rn}},
		TreeCacheChildren: []*rspb.ResourceName{rn},
	}
	assertSameBytes(t, typed, raw)

	subtrees := []*repb.SubtreeResourceName{{Digest: rn.GetDigest(), InstanceName: "inst", DigestFunction: repb.DigestFunction_SHA256}}
	assertSameBytes(t,
		&repb.GetTreeResponse{Directories: []*repb.Directory{dir, dir}, NextPageToken: "tok", Subtrees: subtrees},
		&capb.RawGetTreeResponse{Directories: [][]byte{dirBytes, dirBytes}, NextPageToken: "tok", Subtrees: subtrees})
}

func assertSameBytes(t *testing.T, a, b proto.Message) {
	aBytes, err := proto.Marshal(a)
	require.NoError(t, err)
	bBytes, err := proto.Marshal(b)
	require.NoError(t, err)
	assert.Equal(t, aBytes, bBytes)
}

func TestGetTreeRawDirectories(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T) *skipFetchFixture
		root  func(f *skipFetchFixture) *repb.Digest
	}{
		{"unsplit", setupSkipFetch, func(f *skipFetchFixture) *repb.Digest { return f.rootDigest2 }},
		// The root is read from the CAS and its child comes from the tree cache.
		{"mixed_cached_and_uncached", setupSkipFetch, func(f *skipFetchFixture) *repb.Digest { return f.nestedRoot }},
		{"split", setupSplitSkipFetch, func(f *skipFetchFixture) *repb.Digest { return f.rootDigest2 }},
	} {
		for _, minDirCount := range []int{10, 100000} {
			t.Run(fmt.Sprintf("%s/min_dir_count_%d", tc.name, minDirCount), func(t *testing.T) {
				flags.Set(t, "cache.tree_cache_splitting_min_size", 1000)
				f := tc.setup(t)
				flags.Set(t, "cache.get_tree_subtree_min_dir_count", minDirCount)
				flags.Set(t, "cache.get_tree_skip_cached_subtree_fetch", true)
				root := tc.root(f)

				flags.Set(t, "cache.get_tree_raw_directories", false)
				want := getTreeWithSubtrees(f.ctx, t, f.casClient, root)
				flags.Set(t, "cache.get_tree_raw_directories", true)
				got := getTreeWithSubtrees(f.ctx, t, f.casClient, root)
				assert.Equal(t, want, got)
				f.assertCompleteTree(t, root, got)

				// Not sending subtrees reads every entry.
				flags.Set(t, "cache.get_tree_raw_directories", false)
				want = getTree(f.ctx, t, f.casClient, root, false)
				flags.Set(t, "cache.get_tree_raw_directories", true)
				assert.Equal(t, want, getTree(f.ctx, t, f.casClient, root, false))
			})
		}
	}
}

// Stored directories aren't decoded, so a corrupt one reaches the client
// instead of turning the entry into a miss.
func TestGetTreeRawDirectories_StoredBytesArePassedThrough(t *testing.T) {
	f := setupSkipFetch(t)
	flags.Set(t, "cache.get_tree_subtree_min_dir_count", 100000)
	corrupt, err := proto.Marshal(&capb.RawTreeCache{Children: []*capb.RawDirectoryWithDigest{{
		Directory:    []byte{0xff},
		ResourceName: &rspb.ResourceName{Digest: &repb.Digest{Hash: strings.Repeat("a", 64), SizeBytes: 1}},
	}}})
	require.NoError(t, err)
	for i := 0; i < f.spy.pointerCount(); i++ {
		require.NoError(t, f.cache.Set(f.ctx, f.spy.blobRN(i), corrupt))
	}

	flags.Set(t, "cache.get_tree_raw_directories", false)
	f.assertCompleteTree(t, f.rootDigest2, getTreeWithSubtrees(f.ctx, t, f.casClient, f.rootDigest2))

	flags.Set(t, "cache.get_tree_raw_directories", true)
	stream, err := f.casClient.GetTree(f.ctx, &repb.GetTreeRequest{RootDigest: f.rootDigest2})
	require.NoError(t, err)
	for err == nil {
		_, err = stream.Recv()
	}
	// The client fails to unmarshal the corrupt directory.
	assert.Equal(t, gcodes.Internal, gstatus.Code(err), "%v", err)
}

// Entries written in raw mode must read back identically with the flag off
// (rollback, or old servers during a deploy).
func TestGetTreeRawDirectories_EntriesWrittenInRawModeReadBackTyped(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T) *skipFetchFixture
	}{
		{"unsplit", setupSkipFetch},
		{"split", setupSplitSkipFetch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags.Set(t, "cache.tree_cache_splitting_min_size", 1000)
			flags.Set(t, "cache.get_tree_raw_directories", true)
			f := tc.setup(t)
			flags.Set(t, "cache.get_tree_raw_directories", false)
			flags.Set(t, "cache.get_tree_skip_cached_subtree_fetch", true)

			hits := testmetrics.CounterValueForLabels(t, metrics.TreeCacheLookupCount, prometheus.Labels{
				metrics.TreeCacheLookupStatus: "hit",
				metrics.TreeCacheLookupLevel:  "1",
			})
			got := getTree(f.ctx, t, f.casClient, f.rootDigest2, false)
			require.Greater(t, testmetrics.CounterValueForLabels(t, metrics.TreeCacheLookupCount, prometheus.Labels{
				metrics.TreeCacheLookupStatus: "hit",
				metrics.TreeCacheLookupLevel:  "1",
			}), hits, "expected the raw entries to be read")
			f.assertCompleteTree(t, f.rootDigest2, getTreeWithSubtrees(f.ctx, t, f.casClient, f.rootDigest2))

			// A different seed ignores every entry, giving the typed-only tree.
			flags.Set(t, "cache.tree_cache_seed", "cold")
			assert.Equal(t, getTree(f.ctx, t, f.casClient, f.rootDigest2, false), got)
		})
	}
}

// Runs fn with GetTree's typed path and with its raw path.
func forEachGetTreeMode(t *testing.T, fn func(t *testing.T)) {
	for _, raw := range []bool{false, true} {
		t.Run(fmt.Sprintf("raw_directories_%t", raw), func(t *testing.T) {
			flags.Set(t, "cache.get_tree_raw_directories", raw)
			fn(t)
		})
	}
}

func TestGetTree(t *testing.T) { forEachGetTreeMode(t, testGetTree) }

func TestGetTreeCachingAdmitOnSecondWalk(t *testing.T) {
	forEachGetTreeMode(t, testGetTreeCachingAdmitOnSecondWalk)
}

func TestGetTreeCachingAdmitOnSecondWalkIgnoresWriteProbability(t *testing.T) {
	forEachGetTreeMode(t, testGetTreeCachingAdmitOnSecondWalkIgnoresWriteProbability)
}

func TestGetTreeCachingAdmitOnSecondWalkIsPerGroup(t *testing.T) {
	forEachGetTreeMode(t, testGetTreeCachingAdmitOnSecondWalkIsPerGroup)
}

func TestGetTreeCachingAdmitOnSecondWalkRecordsWalksBelowAWrite(t *testing.T) {
	forEachGetTreeMode(t, testGetTreeCachingAdmitOnSecondWalkRecordsWalksBelowAWrite)
}

func TestGetTreeCachingAdmitOnSecondWalkWindow(t *testing.T) {
	forEachGetTreeMode(t, testGetTreeCachingAdmitOnSecondWalkWindow)
}

func TestGetTreeCachingEntryOrderIsDeterministic(t *testing.T) {
	forEachGetTreeMode(t, testGetTreeCachingEntryOrderIsDeterministic)
}

func TestGetTreeCaching(t *testing.T) { forEachGetTreeMode(t, testGetTreeCaching) }

func TestGetTreeCachingTreeCacheSizes(t *testing.T) {
	forEachGetTreeMode(t, testGetTreeCachingTreeCacheSizes)
}

func TestGetTreeCachingWithSplitting(t *testing.T) {
	forEachGetTreeMode(t, testGetTreeCachingWithSplitting)
}

func TestGetTreeWithSubtrees(t *testing.T) { forEachGetTreeMode(t, testGetTreeWithSubtrees) }

func TestGetTreeSkipCachedSubtreeFetch(t *testing.T) {
	forEachGetTreeMode(t, testGetTreeSkipCachedSubtreeFetch)
}

func TestGetTreeSkipCachedSubtreeFetch_SubtreeBelowMinDirCountIsSentInline(t *testing.T) {
	forEachGetTreeMode(t, testGetTreeSkipCachedSubtreeFetch_SubtreeBelowMinDirCountIsSentInline)
}

func TestGetTreeSkipCachedSubtreeFetch_LegacyActionResultPointer(t *testing.T) {
	forEachGetTreeMode(t, testGetTreeSkipCachedSubtreeFetch_LegacyActionResultPointer)
}

func TestGetTree_RewritesLegacyTreeCacheEntry(t *testing.T) {
	forEachGetTreeMode(t, testGetTree_RewritesLegacyTreeCacheEntry)
}

func TestGetTree_RewriteOfLegacyTreeCacheEntryDedupes(t *testing.T) {
	forEachGetTreeMode(t, testGetTree_RewriteOfLegacyTreeCacheEntryDedupes)
}

func TestTreeCachePointer_RollbackOldServerSeesMiss(t *testing.T) {
	forEachGetTreeMode(t, testTreeCachePointer_RollbackOldServerSeesMiss)
}

func TestGetTreeSkipCachedSubtreeFetch_MissingBlobFallsBackToWalk(t *testing.T) {
	forEachGetTreeMode(t, testGetTreeSkipCachedSubtreeFetch_MissingBlobFallsBackToWalk)
}

func TestGetTreeSkipCachedSubtreeFetch_MissingSplitChildFallsBackToWalk(t *testing.T) {
	forEachGetTreeMode(t, testGetTreeSkipCachedSubtreeFetch_MissingSplitChildFallsBackToWalk)
}

func TestGetTreeSkipCachedSubtreeFetch_WriteAboveCachedSubtreeIncludesContents(t *testing.T) {
	forEachGetTreeMode(t, testGetTreeSkipCachedSubtreeFetch_WriteAboveCachedSubtreeIncludesContents)
}

func TestTreeCachePointerDirCount_SharedSplitChildCountedOnce(t *testing.T) {
	forEachGetTreeMode(t, testTreeCachePointerDirCount_SharedSplitChildCountedOnce)
}

func TestGetTreeCachingDedupeEntries(t *testing.T) {
	forEachGetTreeMode(t, testGetTreeCachingDedupeEntries)
}

func TestGetTreeCachingDedupeEntriesCopiedIntoParent(t *testing.T) {
	forEachGetTreeMode(t, testGetTreeCachingDedupeEntriesCopiedIntoParent)
}

func TestGetTreeCachingDedupeEntriesSplitChildren(t *testing.T) {
	forEachGetTreeMode(t, testGetTreeCachingDedupeEntriesSplitChildren)
}

func TestGetTreeCachingDedupeEntriesExecutorPath(t *testing.T) {
	forEachGetTreeMode(t, testGetTreeCachingDedupeEntriesExecutorPath)
}
