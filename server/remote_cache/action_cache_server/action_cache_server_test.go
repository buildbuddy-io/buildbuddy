package action_cache_server_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/backends/memory_metrics_collector"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/action_cache_server"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/byte_stream_server"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/cachetools"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/chunking"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/content_addressable_storage_server"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/hit_tracker"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testauth"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testdigest"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testgrpc"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testmetrics"
	"github.com/buildbuddy-io/buildbuddy/server/util/bazel_request"
	"github.com/buildbuddy-io/buildbuddy/server/util/claims"
	"github.com/buildbuddy-io/buildbuddy/server/util/prefix"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/google/go-cmp/cmp"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/timestamppb"

	bspb "github.com/buildbuddy-io/buildbuddy/proto/bytestream"
	capb "github.com/buildbuddy-io/buildbuddy/proto/cache"
	cappb "github.com/buildbuddy-io/buildbuddy/proto/capability"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rspb "github.com/buildbuddy-io/buildbuddy/proto/resource"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	gcodes "google.golang.org/grpc/codes"
)

type getErrorCache struct {
	interfaces.Cache
	match func(*rspb.ResourceName) bool
	err   error
}

func (c *getErrorCache) Get(ctx context.Context, r *rspb.ResourceName) ([]byte, error) {
	if c.match(r) {
		return nil, c.err
	}
	return c.Cache.Get(ctx, r)
}

func storeChunkedBlob(t testing.TB, ctx context.Context, cache interfaces.Cache, data []byte, digestFunction repb.DigestFunction_Value) (*repb.Digest, []*rspb.ResourceName) {
	t.Helper()
	blobDigest, err := digest.Compute(bytes.NewReader(data), digestFunction)
	require.NoError(t, err)

	split := len(data) / 2
	chunkData := [][]byte{data[:split], data[split:]}
	chunkRNs := make([]*rspb.ResourceName, 0, len(chunkData))
	for _, data := range chunkData {
		d, err := digest.Compute(bytes.NewReader(data), digestFunction)
		require.NoError(t, err)
		rn := digest.NewCASResourceName(d, "", digestFunction).ToProto()
		require.NoError(t, cache.Set(ctx, rn, data))
		chunkRNs = append(chunkRNs, rn)
	}
	require.NoError(t, (&chunking.Manifest{
		BlobDigest:     blobDigest,
		ChunkDigests:   []*repb.Digest{chunkRNs[0].GetDigest(), chunkRNs[1].GetDigest()},
		DigestFunction: digestFunction,
	}).Store(ctx, cache))
	return blobDigest, chunkRNs
}

func TestInlineSingleFile(t *testing.T) {
	resetMetrics()

	ctx := context.Background()
	te := testenv.GetTestEnv(t)

	clientConn := runACServer(ctx, t, te)
	acClient := repb.NewActionCacheClient(clientConn)
	bsClient := bspb.NewByteStreamClient(clientConn)

	digestA, err := cachetools.UploadBlobToCAS(ctx, bsClient, "", repb.DigestFunction_SHA256, []byte("hello world"))
	require.NoError(t, err)

	update(t, ctx, acClient, []*repb.OutputFile{
		{
			Path:   "my/pkg/file",
			Digest: digestA,
		},
	})

	actionResult := getWithInlining(t, ctx, acClient, []string{"my/pkg/file"}, nil)
	require.Len(t, actionResult.OutputFiles, 1)
	assert.Equal(t, "my/pkg/file", actionResult.OutputFiles[0].Path)
	assert.Equal(t, digestA, actionResult.OutputFiles[0].Digest)
	assert.Equal(t, []byte("hello world"), actionResult.OutputFiles[0].Contents)

	testmetrics.AssertHistogramSamples(t, metrics.CacheRequestedInlineSizeBytes, float64(len("hello world")))
	assert.Equal(t, float64(1), testutil.ToFloat64(metrics.CacheEvents.With(
		prometheus.Labels{
			metrics.CacheTypeLabel:      "action_cache",
			metrics.CacheEventTypeLabel: "hit",
			metrics.GroupID:             interfaces.AuthAnonymousUser,
			metrics.UsageTracked:        "true",
		},
	)))
	assert.Equal(t, float64(1), testutil.ToFloat64(metrics.CacheEvents.With(
		prometheus.Labels{
			metrics.CacheTypeLabel:      "cas",
			metrics.CacheEventTypeLabel: "hit",
			metrics.GroupID:             interfaces.AuthAnonymousUser,
			metrics.UsageTracked:        "true",
		},
	)))
}

func TestInlineCompression(t *testing.T) {
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	recorder := &testgrpc.EncodingRecorder{}
	clientConn := runACServer(ctx, t, te, grpc.WithStatsHandler(recorder))
	acClient := repb.NewActionCacheClient(clientConn)
	bsClient := bspb.NewByteStreamClient(clientConn)

	var outputs []*repb.OutputFile
	for _, size := range []int{99, 100} {
		d, err := cachetools.UploadBlobToCAS(ctx, bsClient, "", repb.DigestFunction_SHA256, bytes.Repeat([]byte("a"), size))
		require.NoError(t, err)
		outputs = append(outputs, &repb.OutputFile{Path: fmt.Sprint(size), Digest: d})
	}
	update(t, ctx, acClient, outputs)

	getWithInlining(t, ctx, acClient, nil, nil)
	assert.Equal(t, "", recorder.Encoding)

	getWithInlining(t, ctx, acClient, []string{"99"}, nil)
	assert.Equal(t, "", recorder.Encoding)

	getWithInlining(t, ctx, acClient, []string{"100"}, nil)
	assert.Equal(t, "zstd", recorder.Encoding)
}

func TestInlineSingleFileTooLarge(t *testing.T) {
	resetMetrics()

	ctx := context.Background()
	te := testenv.GetTestEnv(t)

	clientConn := runACServer(ctx, t, te)
	acClient := repb.NewActionCacheClient(clientConn)
	bsClient := bspb.NewByteStreamClient(clientConn)

	// Choose a size that is just under the limit to verify that the proto size is factored in.
	size := 4*1024*1024 - 1
	digestA, err := cachetools.UploadBlobToCAS(ctx, bsClient, "", repb.DigestFunction_SHA256, []byte(strings.Repeat("a", size)))
	require.NoError(t, err)

	update(t, ctx, acClient, []*repb.OutputFile{
		{
			Path:   "my/pkg/file",
			Digest: digestA,
		},
	})

	actionResult := getWithInlining(t, ctx, acClient, []string{"my/pkg/file"}, nil)
	require.Len(t, actionResult.OutputFiles, 1)
	assert.Equal(t, "my/pkg/file", actionResult.OutputFiles[0].Path)
	assert.Equal(t, digestA, actionResult.OutputFiles[0].Digest)
	assert.Empty(t, actionResult.OutputFiles[0].Contents)

	// Shouldn't count any data at all: file isn't included in output.
	testmetrics.AssertHistogramSamples(t, metrics.CacheRequestedInlineSizeBytes, 0)
	assert.Equal(t, float64(1), testutil.ToFloat64(metrics.CacheEvents.With(
		prometheus.Labels{
			metrics.CacheTypeLabel:      "action_cache",
			metrics.CacheEventTypeLabel: "hit",
			metrics.GroupID:             interfaces.AuthAnonymousUser,
			metrics.UsageTracked:        "true",
		},
	)))
	assert.Equal(t, float64(0), testutil.ToFloat64(metrics.CacheEvents.With(
		prometheus.Labels{
			metrics.CacheTypeLabel:      "cas",
			metrics.CacheEventTypeLabel: "hit",
			metrics.GroupID:             interfaces.AuthAnonymousUser,
			metrics.UsageTracked:        "true",
		},
	)))
}

func TestInlineMultipleFiles(t *testing.T) {
	resetMetrics()

	ctx := context.Background()
	te := testenv.GetTestEnv(t)

	clientConn := runACServer(ctx, t, te)
	acClient := repb.NewActionCacheClient(clientConn)
	bsClient := bspb.NewByteStreamClient(clientConn)

	digestA, err := cachetools.UploadBlobToCAS(ctx, bsClient, "", repb.DigestFunction_SHA256, []byte("hello world"))
	require.NoError(t, err)
	digestB, err := cachetools.UploadBlobToCAS(ctx, bsClient, "", repb.DigestFunction_SHA256, []byte("hello bb"))
	require.NoError(t, err)
	digestC, err := cachetools.UploadBlobToCAS(ctx, bsClient, "", repb.DigestFunction_SHA256, []byte(strings.Repeat("a", 4*1024*1024-1)))
	require.NoError(t, err)

	update(t, ctx, acClient, []*repb.OutputFile{
		{
			Path:   "my/pkg/file",
			Digest: digestA,
		},
		{
			Path:   "my/pkg/file2",
			Digest: digestB,
		},
		{
			Path:   "my/pkg/file3",
			Digest: digestC,
		},
	})

	actionResult := getWithInlining(t, ctx, acClient, []string{"my/pkg/file", "my/pkg/file2", "my/pkg/file3"}, nil)
	require.Len(t, actionResult.OutputFiles, 3)
	assert.Equal(t, "my/pkg/file", actionResult.OutputFiles[0].Path)
	assert.Equal(t, digestA, actionResult.OutputFiles[0].Digest)
	assert.Equal(t, []byte("hello world"), actionResult.OutputFiles[0].Contents)
	assert.Equal(t, "my/pkg/file2", actionResult.OutputFiles[1].Path)
	assert.Equal(t, digestB, actionResult.OutputFiles[1].Digest)
	assert.Equal(t, []byte("hello bb"), actionResult.OutputFiles[1].Contents)
	assert.Equal(t, "my/pkg/file3", actionResult.OutputFiles[2].Path)
	assert.Equal(t, digestC, actionResult.OutputFiles[2].Digest)
	assert.Empty(t, actionResult.OutputFiles[2].Contents)

	testmetrics.AssertHistogramSamples(t, metrics.CacheRequestedInlineSizeBytes, float64(len("hello world")))
	assert.Equal(t, 1, testutil.CollectAndCount(metrics.CacheRequestedInlineSizeBytes))
	assert.Equal(t, float64(1), testutil.ToFloat64(metrics.CacheEvents.With(
		prometheus.Labels{
			metrics.CacheTypeLabel:      "action_cache",
			metrics.CacheEventTypeLabel: "hit",
			metrics.GroupID:             interfaces.AuthAnonymousUser,
			metrics.UsageTracked:        "true",
		},
	)))
	assert.Equal(t, float64(2), testutil.ToFloat64(metrics.CacheEvents.With(
		prometheus.Labels{
			metrics.CacheTypeLabel:      "cas",
			metrics.CacheEventTypeLabel: "hit",
			metrics.GroupID:             interfaces.AuthAnonymousUser,
			metrics.UsageTracked:        "true",
		},
	)))
}

func TestInlineWithClientSideCacheMatch(t *testing.T) {
	flags.Set(t, "cache.check_client_action_result_digests", true)
	resetMetrics()

	ctx := context.Background()
	te := testenv.GetTestEnv(t)

	clientConn := runACServer(ctx, t, te)
	acClient := repb.NewActionCacheClient(clientConn)
	bsClient := bspb.NewByteStreamClient(clientConn)

	digestA, err := cachetools.UploadBlobToCAS(ctx, bsClient, "", repb.DigestFunction_SHA256, []byte("hello world"))
	require.NoError(t, err)

	update(t, ctx, acClient, []*repb.OutputFile{
		{
			Path:   "my/pkg/file",
			Digest: digestA,
		},
	})

	cachedDigest := &repb.Digest{
		Hash:      "fa613038f1cff5cfa9abba1a924b33713d8685d72ee1efe6d9758e58584f2c77",
		SizeBytes: 138,
	}

	// Client-side cache hit: ONLY action_result_digest should be set.
	actionResult := getWithInlining(t, ctx, acClient, []string{"my/pkg/file"}, cachedDigest)
	assert.Equal(t, &repb.ActionResult{
		ActionResultDigest: cachedDigest,
	}, actionResult)

	// All hit tracking should behave the same.
	testmetrics.AssertHistogramSamples(t, metrics.CacheRequestedInlineSizeBytes, float64(len("hello world")))
	assert.Equal(t, 1, testutil.CollectAndCount(metrics.CacheRequestedInlineSizeBytes))
	assert.Equal(t, float64(1), testutil.ToFloat64(metrics.CacheEvents.With(
		prometheus.Labels{
			metrics.CacheTypeLabel:      "action_cache",
			metrics.CacheEventTypeLabel: "hit",
			metrics.GroupID:             interfaces.AuthAnonymousUser,
			metrics.UsageTracked:        "true",
		},
	)))
	assert.Equal(t, float64(1), testutil.ToFloat64(metrics.CacheEvents.With(
		prometheus.Labels{
			metrics.CacheTypeLabel:      "cas",
			metrics.CacheEventTypeLabel: "hit",
			metrics.GroupID:             interfaces.AuthAnonymousUser,
			metrics.UsageTracked:        "true",
		},
	)))
}

func TestInlineWithClientSideCacheMismatch(t *testing.T) {
	flags.Set(t, "cache.check_client_action_result_digests", true)
	resetMetrics()

	ctx := context.Background()
	te := testenv.GetTestEnv(t)

	clientConn := runACServer(ctx, t, te)
	acClient := repb.NewActionCacheClient(clientConn)
	bsClient := bspb.NewByteStreamClient(clientConn)

	digestA, err := cachetools.UploadBlobToCAS(ctx, bsClient, "", repb.DigestFunction_SHA256, []byte("hello world"))
	require.NoError(t, err)

	update(t, ctx, acClient, []*repb.OutputFile{
		{
			Path:   "my/pkg/file",
			Digest: digestA,
		},
	})

	cachedDigest := &repb.Digest{
		Hash:      "abcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcd",
		SizeBytes: 222,
	}
	actionResult := getWithInlining(t, ctx, acClient, []string{"my/pkg/file"}, cachedDigest)

	// Client-side cache miss: the full response should be sent, with no action_result_digest.
	assert.Nil(t, actionResult.GetActionResultDigest())
	require.Len(t, actionResult.OutputFiles, 1)
	assert.Equal(t, "my/pkg/file", actionResult.OutputFiles[0].Path)
	assert.Equal(t, digestA, actionResult.OutputFiles[0].Digest)
	assert.Equal(t, []byte("hello world"), actionResult.OutputFiles[0].Contents)

	testmetrics.AssertHistogramSamples(t, metrics.CacheRequestedInlineSizeBytes, float64(len("hello world")))
	assert.Equal(t, 1, testutil.CollectAndCount(metrics.CacheRequestedInlineSizeBytes))
	assert.Equal(t, float64(1), testutil.ToFloat64(metrics.CacheEvents.With(
		prometheus.Labels{
			metrics.CacheTypeLabel:      "action_cache",
			metrics.CacheEventTypeLabel: "hit",
			metrics.GroupID:             interfaces.AuthAnonymousUser,
			metrics.UsageTracked:        "true",
		},
	)))
	assert.Equal(t, float64(1), testutil.ToFloat64(metrics.CacheEvents.With(
		prometheus.Labels{
			metrics.CacheTypeLabel:      "cas",
			metrics.CacheEventTypeLabel: "hit",
			metrics.GroupID:             interfaces.AuthAnonymousUser,
			metrics.UsageTracked:        "true",
		},
	)))
}

func TestInlineStdoutAndStderr(t *testing.T) {
	resetMetrics()

	ctx := context.Background()
	te := testenv.GetTestEnv(t)

	clientConn := runACServer(ctx, t, te)
	acClient := repb.NewActionCacheClient(clientConn)
	bsClient := bspb.NewByteStreamClient(clientConn)

	stdoutDigest, err := cachetools.UploadBlobToCAS(ctx, bsClient, "", repb.DigestFunction_SHA256, []byte("hello stdout"))
	require.NoError(t, err)
	stderrDigest, err := cachetools.UploadBlobToCAS(ctx, bsClient, "", repb.DigestFunction_SHA256, []byte("hello stderr"))
	require.NoError(t, err)
	fileDigest, err := cachetools.UploadBlobToCAS(ctx, bsClient, "", repb.DigestFunction_SHA256, []byte("hello world"))
	require.NoError(t, err)

	updateActionResult(t, ctx, acClient, &repb.ActionResult{
		StdoutDigest: stdoutDigest,
		StderrDigest: stderrDigest,
		OutputFiles: []*repb.OutputFile{
			{
				Path:   "my/pkg/file",
				Digest: fileDigest,
			},
		},
	})

	// Nothing is inlined unless requested.
	actionResult := get(t, ctx, acClient, &repb.GetActionResultRequest{})
	assert.Equal(t, stdoutDigest, actionResult.GetStdoutDigest())
	assert.Empty(t, actionResult.GetStdoutRaw())
	assert.Equal(t, stderrDigest, actionResult.GetStderrDigest())
	assert.Empty(t, actionResult.GetStderrRaw())
	require.Len(t, actionResult.GetOutputFiles(), 1)
	assert.Empty(t, actionResult.GetOutputFiles()[0].GetContents())

	actionResult = get(t, ctx, acClient, &repb.GetActionResultRequest{InlineStdout: true})
	assert.Equal(t, stdoutDigest, actionResult.GetStdoutDigest())
	assert.Equal(t, []byte("hello stdout"), actionResult.GetStdoutRaw())
	assert.Equal(t, stderrDigest, actionResult.GetStderrDigest())
	assert.Empty(t, actionResult.GetStderrRaw())
	require.Len(t, actionResult.GetOutputFiles(), 1)
	assert.Empty(t, actionResult.GetOutputFiles()[0].GetContents())

	actionResult = get(t, ctx, acClient, &repb.GetActionResultRequest{InlineStderr: true})
	assert.Equal(t, stdoutDigest, actionResult.GetStdoutDigest())
	assert.Empty(t, actionResult.GetStdoutRaw())
	assert.Equal(t, stderrDigest, actionResult.GetStderrDigest())
	assert.Equal(t, []byte("hello stderr"), actionResult.GetStderrRaw())
	require.Len(t, actionResult.GetOutputFiles(), 1)
	assert.Empty(t, actionResult.GetOutputFiles()[0].GetContents())

	resetMetrics()
	actionResult = get(t, ctx, acClient, &repb.GetActionResultRequest{
		InlineStdout:      true,
		InlineStderr:      true,
		InlineOutputFiles: []string{"my/pkg/file"},
	})
	assert.Equal(t, stdoutDigest, actionResult.GetStdoutDigest())
	assert.Equal(t, []byte("hello stdout"), actionResult.GetStdoutRaw())
	assert.Equal(t, stderrDigest, actionResult.GetStderrDigest())
	assert.Equal(t, []byte("hello stderr"), actionResult.GetStderrRaw())
	require.Len(t, actionResult.GetOutputFiles(), 1)
	assert.Equal(t, fileDigest, actionResult.GetOutputFiles()[0].GetDigest())
	assert.Equal(t, []byte("hello world"), actionResult.GetOutputFiles()[0].GetContents())

	testmetrics.AssertHistogramSamples(t, metrics.CacheRequestedInlineSizeBytes, float64(len("hello stdout")+len("hello stderr")+len("hello world")))
	assert.Equal(t, float64(1), testutil.ToFloat64(metrics.CacheEvents.With(
		prometheus.Labels{
			metrics.CacheTypeLabel:      "action_cache",
			metrics.CacheEventTypeLabel: "hit",
			metrics.GroupID:             interfaces.AuthAnonymousUser,
			metrics.UsageTracked:        "true",
		},
	)))
	assert.Equal(t, float64(3), testutil.ToFloat64(metrics.CacheEvents.With(
		prometheus.Labels{
			metrics.CacheTypeLabel:      "cas",
			metrics.CacheEventTypeLabel: "hit",
			metrics.GroupID:             interfaces.AuthAnonymousUser,
			metrics.UsageTracked:        "true",
		},
	)))
}

func TestInlineStdoutAndStderrCompression(t *testing.T) {
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	recorder := &testgrpc.EncodingRecorder{}
	clientConn := runACServer(ctx, t, te, grpc.WithStatsHandler(recorder))
	acClient := repb.NewActionCacheClient(clientConn)
	bsClient := bspb.NewByteStreamClient(clientConn)

	stdoutDigest, err := cachetools.UploadBlobToCAS(ctx, bsClient, "", repb.DigestFunction_SHA256, bytes.Repeat([]byte("o"), 60))
	require.NoError(t, err)
	stderrDigest, err := cachetools.UploadBlobToCAS(ctx, bsClient, "", repb.DigestFunction_SHA256, bytes.Repeat([]byte("e"), 40))
	require.NoError(t, err)
	updateActionResult(t, ctx, acClient, &repb.ActionResult{
		StdoutDigest: stdoutDigest,
		StderrDigest: stderrDigest,
	})

	get(t, ctx, acClient, &repb.GetActionResultRequest{})
	assert.Equal(t, "", recorder.Encoding)

	get(t, ctx, acClient, &repb.GetActionResultRequest{InlineStdout: true})
	assert.Equal(t, "", recorder.Encoding)

	get(t, ctx, acClient, &repb.GetActionResultRequest{InlineStderr: true})
	assert.Equal(t, "", recorder.Encoding)

	// Inlined stdout and stderr together reach the threshold.
	get(t, ctx, acClient, &repb.GetActionResultRequest{InlineStdout: true, InlineStderr: true})
	assert.Equal(t, "zstd", recorder.Encoding)
}

func TestInlineStdoutAndStderrShareBudgetWithOutputFiles(t *testing.T) {
	resetMetrics()

	ctx := context.Background()
	te := testenv.GetTestEnv(t)

	clientConn := runACServer(ctx, t, te)
	acClient := repb.NewActionCacheClient(clientConn)
	bsClient := bspb.NewByteStreamClient(clientConn)

	stdout := []byte(strings.Repeat("o", 3*1024*1024))
	stdoutDigest, err := cachetools.UploadBlobToCAS(ctx, bsClient, "", repb.DigestFunction_SHA256, stdout)
	require.NoError(t, err)
	stderrDigest, err := cachetools.UploadBlobToCAS(ctx, bsClient, "", repb.DigestFunction_SHA256, []byte(strings.Repeat("e", 2*1024*1024)))
	require.NoError(t, err)
	fileDigest, err := cachetools.UploadBlobToCAS(ctx, bsClient, "", repb.DigestFunction_SHA256, []byte("hello world"))
	require.NoError(t, err)

	updateActionResult(t, ctx, acClient, &repb.ActionResult{
		StdoutDigest: stdoutDigest,
		StderrDigest: stderrDigest,
		OutputFiles: []*repb.OutputFile{
			{
				Path:   "my/pkg/file",
				Digest: fileDigest,
			},
		},
	})

	// Stdout is inlined first, which leaves too little room for stderr, but
	// enough for the small output file.
	actionResult := get(t, ctx, acClient, &repb.GetActionResultRequest{
		InlineStdout:      true,
		InlineStderr:      true,
		InlineOutputFiles: []string{"my/pkg/file"},
	})
	assert.Equal(t, stdout, actionResult.GetStdoutRaw())
	assert.Empty(t, actionResult.GetStderrRaw())
	assert.Equal(t, stderrDigest, actionResult.GetStderrDigest())
	require.Len(t, actionResult.GetOutputFiles(), 1)
	assert.Equal(t, []byte("hello world"), actionResult.GetOutputFiles()[0].GetContents())
	assert.LessOrEqual(t, proto.Size(actionResult), 4*1024*1024)

	testmetrics.AssertHistogramSamples(t, metrics.CacheRequestedInlineSizeBytes, float64(len(stdout)+len("hello world")))
}

// TestInlineRespectsMaxResultSizeExactly verifies that inlined contents are
// accounted for precisely, including the growth of length prefixes of
// embedded messages, by checking the largest blob that still fits as well as
// the smallest that doesn't.
func TestInlineRespectsMaxResultSizeExactly(t *testing.T) {
	const maxResultSize = 4 * 1024 * 1024
	for _, test := range []struct {
		name string
		// Returns an action result referencing a blob with the given digest.
		actionResult func(d *repb.Digest) *repb.ActionResult
		// Sets the given contents as inlined on the given action result.
		inline  func(ar *repb.ActionResult, contents []byte)
		request *repb.GetActionResultRequest
		// Returns the inlined contents of the given action result.
		inlined func(ar *repb.ActionResult) []byte
	}{
		{
			name: "Stdout",
			actionResult: func(d *repb.Digest) *repb.ActionResult {
				return &repb.ActionResult{StdoutDigest: d}
			},
			inline: func(ar *repb.ActionResult, contents []byte) {
				ar.StdoutRaw = contents
			},
			request: &repb.GetActionResultRequest{InlineStdout: true},
			inlined: func(ar *repb.ActionResult) []byte {
				return ar.GetStdoutRaw()
			},
		},
		{
			name: "Stderr",
			actionResult: func(d *repb.Digest) *repb.ActionResult {
				return &repb.ActionResult{StderrDigest: d}
			},
			inline: func(ar *repb.ActionResult, contents []byte) {
				ar.StderrRaw = contents
			},
			request: &repb.GetActionResultRequest{InlineStderr: true},
			inlined: func(ar *repb.ActionResult) []byte {
				return ar.GetStderrRaw()
			},
		},
		{
			name: "OutputFile",
			actionResult: func(d *repb.Digest) *repb.ActionResult {
				return &repb.ActionResult{OutputFiles: []*repb.OutputFile{{Path: "my/pkg/file", Digest: d}}}
			},
			inline: func(ar *repb.ActionResult, contents []byte) {
				ar.GetOutputFiles()[0].Contents = contents
			},
			request: &repb.GetActionResultRequest{InlineOutputFiles: []string{"my/pkg/file"}},
			inlined: func(ar *repb.ActionResult) []byte {
				return ar.GetOutputFiles()[0].GetContents()
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			te := testenv.GetTestEnv(t)

			clientConn := runACServer(ctx, t, te)
			acClient := repb.NewActionCacheClient(clientConn)
			bsClient := bspb.NewByteStreamClient(clientConn)

			// Find the largest blob size for which the action result with
			// inlined contents doesn't exceed the limit. The serialized size
			// only depends on the length of the hash, not its value.
			contents := bytes.Repeat([]byte("a"), maxResultSize)
			fitsSize := func(size int) bool {
				ar := test.actionResult(&repb.Digest{Hash: strings.Repeat("a", 64), SizeBytes: int64(size)})
				ar.ExecutionMetadata = testExecutionMetadata()
				test.inline(ar, contents[:size])
				return proto.Size(ar) <= maxResultSize
			}
			maxSize := maxResultSize
			for !fitsSize(maxSize) {
				maxSize--
			}

			for _, size := range []int{maxSize, maxSize + 1} {
				d, err := cachetools.UploadBlobToCAS(ctx, bsClient, "", repb.DigestFunction_SHA256, contents[:size])
				require.NoError(t, err)
				updateActionResult(t, ctx, acClient, test.actionResult(d))

				actionResult := get(t, ctx, acClient, test.request.CloneVT())
				if size == maxSize {
					assert.Equal(t, contents[:size], test.inlined(actionResult), "size %d should be inlined", size)
					assert.LessOrEqual(t, proto.Size(actionResult), maxResultSize)
				} else {
					assert.Empty(t, test.inlined(actionResult), "size %d should not be inlined", size)
				}
			}
		})
	}
}

func TestHitTracking(t *testing.T) {
	for _, test := range []struct {
		name                     string
		actionResultProtoPresent bool
		outputsPresent           bool
		expectHit                bool
		clientActionResultDigest *repb.Digest
		expectCachedDigestMatch  bool
	}{
		{
			name:                     "MissingProto_CacheMiss",
			actionResultProtoPresent: false,
			outputsPresent:           true,
			expectHit:                false,
		},
		{
			name:                     "MissingOutputs_CacheMiss",
			actionResultProtoPresent: true,
			outputsPresent:           false,
			expectHit:                false,
		},
		{
			name:                     "ProtoAndOutputsPresent_CacheHit",
			actionResultProtoPresent: true,
			outputsPresent:           true,
			expectHit:                true,
		},
		{
			name:                     "ProtoAndOutputsPresent_CacheHitWithMatchingDigest",
			actionResultProtoPresent: true,
			outputsPresent:           true,
			expectHit:                true,
			clientActionResultDigest: &repb.Digest{Hash: "282b248376e4acff972ac4595dd38d8ce4234437f43aee62c726806a797e5eff", SizeBytes: 146},
			expectCachedDigestMatch:  true,
		},
		{
			name:                     "ProtoAndOutputsPresent_CacheHitWithNonmatchingDigest",
			actionResultProtoPresent: true,
			outputsPresent:           true,
			expectHit:                true,
			clientActionResultDigest: &repb.Digest{Hash: "badbadbad", SizeBytes: 222},
			expectCachedDigestMatch:  false,
		},
		{
			name:                     "ProtoAndOutputsPresent_CacheMissWithClientDigest",
			actionResultProtoPresent: true,
			outputsPresent:           false,
			expectHit:                false,
			clientActionResultDigest: &repb.Digest{Hash: "badbadbad", SizeBytes: 222},
			expectCachedDigestMatch:  false,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			flags.Set(t, "cache.detailed_stats_enabled", true)
			flags.Set(t, "cache.check_client_action_result_digests", true)
			resetMetrics()

			ctx := context.Background()
			te := testenv.GetTestEnv(t)
			clientConn := runACServer(ctx, t, te)
			acClient := repb.NewActionCacheClient(clientConn)
			bsClient := bspb.NewByteStreamClient(clientConn)
			metricsCollector, err := memory_metrics_collector.NewMemoryMetricsCollector()
			require.NoError(t, err)
			te.SetMetricsCollector(metricsCollector)

			actionDigest := &repb.Digest{Hash: strings.Repeat("a", 64), SizeBytes: 1}
			invocationID := "f5b5e1f7-7e91-4e3f-88f6-2f925e521aa0"
			// Upload action result and/or the referenced output file as
			// applicable
			instanceName := "test"
			digestFn := repb.DigestFunction_SHA256
			outputDigest, err := digest.Compute(strings.NewReader("hello world"), digestFn)
			require.NoError(t, err)
			uploadedActionResult := &repb.ActionResult{
				OutputFiles: []*repb.OutputFile{
					{
						Path:   "hello.txt",
						Digest: outputDigest,
					},
				},
				ExecutionMetadata: &repb.ExecutedActionMetadata{
					Worker:                  "this value doesnt matter, just defining it to be stable",
					ExecutionStartTimestamp: timestamppb.New(time.Unix(20, 0)),
				},
			}
			if test.actionResultProtoPresent {
				_, err := acClient.UpdateActionResult(ctx, &repb.UpdateActionResultRequest{
					InstanceName:   instanceName,
					DigestFunction: digestFn,
					ActionDigest:   actionDigest,
					ActionResult:   uploadedActionResult,
				})
				require.NoError(t, err)
			}
			if test.outputsPresent {
				_, err := cachetools.UploadBlobToCAS(ctx, bsClient, "", repb.DigestFunction_SHA256, []byte("hello world"))
				require.NoError(t, err)
			}

			// Make an AC request, setting request metadata for hit tracking
			acCtx, err := bazel_request.WithRequestMetadata(ctx, &repb.RequestMetadata{
				ActionId:         actionDigest.GetHash(),
				ToolInvocationId: invocationID,
			})
			require.NoError(t, err)
			actionResult, err := acClient.GetActionResult(acCtx, &repb.GetActionResultRequest{
				InstanceName:             instanceName,
				DigestFunction:           digestFn,
				ActionDigest:             actionDigest,
				CachedActionResultDigest: test.clientActionResultDigest,
			})
			var expectedTransferSize = proto.Size(actionResult)
			if test.expectHit {
				if test.expectCachedDigestMatch {
					expectedTransferSize = proto.Size(uploadedActionResult)
					require.True(t, proto.Equal(actionResult, &repb.ActionResult{
						ActionResultDigest: test.clientActionResultDigest,
					}))
				}
				require.NoError(t, err)
			} else {
				require.True(t, status.IsNotFoundError(err), "expected NotFound, got %T", err)
			}
			scorecard := hit_tracker.ScoreCard(ctx, te, invocationID)
			expectedStatus := &statuspb.Status{Code: int32(gcodes.NotFound)}
			var startTimestamp *timestamppb.Timestamp = nil
			if test.expectHit {
				expectedStatus = &statuspb.Status{Code: int32(gcodes.OK)}
				startTimestamp = timestamppb.New(time.Unix(20, 0))
			}
			expectedResults := []*capb.ScoreCard_Result{
				{
					ActionId:                actionDigest.GetHash(),
					CacheType:               rspb.CacheType_AC,
					Digest:                  actionDigest,
					RequestType:             capb.RequestType_READ,
					Status:                  expectedStatus,
					TransferredSizeBytes:    int64(expectedTransferSize),
					ExecutionStartTimestamp: startTimestamp,
				},
			}
			assert.Empty(t, cmp.Diff(
				expectedResults,
				scorecard.GetResults(),
				protocmp.Transform(),
				protocmp.IgnoreFields(
					&capb.ScoreCard_Result{},
					"start_time",
					"duration",
				),
			))
		})
	}
}

// Inlined output files are tracked as separate CAS downloads, so the
// ActionResult download must not count their bytes again.
func TestInlineHitTrackingDoesNotDoubleCountInlinedBytes(t *testing.T) {
	flags.Set(t, "cache.detailed_stats_enabled", true)
	resetMetrics()

	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	clientConn := runACServer(ctx, t, te)
	acClient := repb.NewActionCacheClient(clientConn)
	bsClient := bspb.NewByteStreamClient(clientConn)
	metricsCollector, err := memory_metrics_collector.NewMemoryMetricsCollector()
	require.NoError(t, err)
	te.SetMetricsCollector(metricsCollector)

	contents := []byte("hello world")
	outputDigest, err := cachetools.UploadBlobToCAS(ctx, bsClient, "", repb.DigestFunction_SHA256, contents)
	require.NoError(t, err)
	update(t, ctx, acClient, []*repb.OutputFile{
		{
			Path:   "my/pkg/file",
			Digest: outputDigest,
		},
	})

	invocationID := "f5b5e1f7-7e91-4e3f-88f6-2f925e521aa0"
	acCtx, err := bazel_request.WithRequestMetadata(ctx, &repb.RequestMetadata{
		ToolInvocationId: invocationID,
		ActionId:         strings.Repeat("a", 64),
		ActionMnemonic:   "GoCompile",
		TargetId:         "//my/pkg:file",
	})
	require.NoError(t, err)
	actionResult := getWithInlining(t, acCtx, acClient, []string{"my/pkg/file"}, nil)
	require.Len(t, actionResult.OutputFiles, 1)
	require.Equal(t, contents, actionResult.OutputFiles[0].Contents)

	// The ActionResult download should be charged for the response without the
	// inlined contents, which are charged to the CAS download below.
	withoutContents := proto.Clone(actionResult).(*repb.ActionResult)
	withoutContents.OutputFiles[0].Contents = nil
	expectedACTransferSize := int64(proto.Size(withoutContents))

	results := hit_tracker.ScoreCard(ctx, te, invocationID).GetResults()
	require.Len(t, results, 2)
	byCacheType := map[rspb.CacheType]*capb.ScoreCard_Result{}
	for _, r := range results {
		byCacheType[r.GetCacheType()] = r
	}
	ac, ok := byCacheType[rspb.CacheType_AC]
	require.True(t, ok, "missing AC result in scorecard: %v", results)
	assert.Equal(t, int32(gcodes.OK), ac.GetStatus().GetCode())
	assert.Equal(t, expectedACTransferSize, ac.GetTransferredSizeBytes())
	cas, ok := byCacheType[rspb.CacheType_CAS]
	require.True(t, ok, "missing CAS result in scorecard: %v", results)
	assert.Equal(t, int32(gcodes.OK), cas.GetStatus().GetCode())
	assert.Empty(t, cmp.Diff(outputDigest, cas.GetDigest(), protocmp.Transform()))
	assert.Equal(t, int64(len(contents)), cas.GetTransferredSizeBytes())
}

func update(t *testing.T, ctx context.Context, client repb.ActionCacheClient, outputFiles []*repb.OutputFile) {
	updateActionResult(t, ctx, client, &repb.ActionResult{OutputFiles: outputFiles})
}

func testExecutionMetadata() *repb.ExecutedActionMetadata {
	return &repb.ExecutedActionMetadata{
		Worker: "c089b1ff-48c4-4464-b956-ad40a3d9c217",
	}
}

func updateActionResult(t *testing.T, ctx context.Context, client repb.ActionCacheClient, ar *repb.ActionResult) {
	ar.ExecutionMetadata = testExecutionMetadata()
	req := repb.UpdateActionResultRequest{
		ActionDigest: &repb.Digest{
			Hash:      strings.Repeat("a", 64),
			SizeBytes: 1024,
		},
		DigestFunction: repb.DigestFunction_SHA256,
		ActionResult:   ar,
	}
	_, err := client.UpdateActionResult(ctx, &req)
	require.NoError(t, err)
}

func getWithInlining(t *testing.T, ctx context.Context, client repb.ActionCacheClient, inline []string, cachedDigest *repb.Digest) *repb.ActionResult {
	return get(t, ctx, client, &repb.GetActionResultRequest{
		InlineOutputFiles:        inline,
		CachedActionResultDigest: cachedDigest,
	})
}

// get fetches the action result written by update or updateActionResult with
// the options set on req.
func get(t *testing.T, ctx context.Context, client repb.ActionCacheClient, req *repb.GetActionResultRequest) *repb.ActionResult {
	req.ActionDigest = &repb.Digest{
		Hash:      strings.Repeat("a", 64),
		SizeBytes: 1024,
	}
	req.DigestFunction = repb.DigestFunction_SHA256
	resp, err := client.GetActionResult(ctx, req)
	require.NoError(t, err)
	return resp
}

func TestBlackholeAnonymousCacheRequests(t *testing.T) {
	flags.Set(t, "auth.blackhole_anonymous_cache_requests", false)

	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	clientConn := runACServer(ctx, t, te)
	client := repb.NewActionCacheClient(clientConn)
	actionDigest := &repb.Digest{Hash: strings.Repeat("a", 64), SizeBytes: 1}
	getReq := &repb.GetActionResultRequest{
		ActionDigest:   actionDigest,
		DigestFunction: repb.DigestFunction_SHA256,
	}
	updateReq := &repb.UpdateActionResultRequest{
		ActionDigest:   actionDigest,
		DigestFunction: repb.DigestFunction_SHA256,
		ActionResult:   &repb.ActionResult{ExitCode: 1},
	}
	_, err := client.UpdateActionResult(ctx, updateReq)
	require.NoError(t, err)

	flags.Set(t, "auth.blackhole_anonymous_cache_requests", true)
	_, err = client.GetActionResult(ctx, getReq)
	require.True(t, status.IsNotFoundError(err), "expected cache miss, got %v", err)

	updateReq.ActionResult = &repb.ActionResult{ExitCode: 2}
	rsp, err := client.UpdateActionResult(ctx, updateReq)
	require.NoError(t, err)
	require.Equal(t, int32(2), rsp.GetExitCode())

	flags.Set(t, "auth.blackhole_anonymous_cache_requests", false)
	rsp, err = client.GetActionResult(ctx, getReq)
	require.NoError(t, err)
	require.Equal(t, int32(1), rsp.GetExitCode())
}

// TestUserPrefixIsolatesGroups confirms an AC entry written under one group
// is not visible to another group at the same action digest.
func TestUserPrefixIsolatesGroups(t *testing.T) {
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, nil))

	clientConn := runACServer(ctx, t, te)
	acClient := repb.NewActionCacheClient(clientConn)
	bsClient := bspb.NewByteStreamClient(clientConn)

	caps := []cappb.Capability{cappb.Capability_CACHE_WRITE}
	ctxA := testauth.WithAuthenticatedUserInfo(ctx, &claims.Claims{
		UserID: "US-A", GroupID: "GR-A", AllowedGroups: []string{"GR-A"},
		Capabilities: caps,
	})
	ctxB := testauth.WithAuthenticatedUserInfo(ctx, &claims.Claims{
		UserID: "US-B", GroupID: "GR-B", AllowedGroups: []string{"GR-B"},
		Capabilities: caps,
	})

	payloadDigest, err := cachetools.UploadBlobToCAS(ctxA, bsClient, "", repb.DigestFunction_SHA256, []byte("group A data"))
	require.NoError(t, err)
	actionDigest := &repb.Digest{Hash: strings.Repeat("a", 64), SizeBytes: 1024}
	updateReq := &repb.UpdateActionResultRequest{
		ActionDigest:   actionDigest,
		DigestFunction: repb.DigestFunction_SHA256,
		ActionResult: &repb.ActionResult{
			OutputFiles: []*repb.OutputFile{{Path: "f", Digest: payloadDigest}},
		},
	}
	_, err = acClient.UpdateActionResult(ctxA, updateReq)
	require.NoError(t, err)

	getReq := &repb.GetActionResultRequest{ActionDigest: actionDigest, DigestFunction: repb.DigestFunction_SHA256}
	_, err = acClient.GetActionResult(ctxA, getReq)
	require.NoError(t, err, "group A must see its own AC entry")

	_, err = acClient.GetActionResult(ctxB, getReq)
	require.True(t, status.IsNotFoundError(err), "group B must not see group A's AC entry; got: %v", err)
}

func TestGetActionResult_EvictedStdoutOrStderr(t *testing.T) {
	// Empty blobs are never uploaded, so an empty stdout or stderr must not
	// make the result a miss.
	emptyDigest := &repb.Digest{Hash: digest.EmptySha256, SizeBytes: 0}
	for _, test := range []struct {
		name          string
		evictedDigest func(*repb.ActionResult) *repb.Digest
		setDigests    func(ar *repb.ActionResult, d *repb.Digest)
	}{
		{
			name:          "stdout",
			evictedDigest: (*repb.ActionResult).GetStdoutDigest,
			setDigests: func(ar *repb.ActionResult, d *repb.Digest) {
				ar.StdoutDigest = d
				ar.StderrDigest = emptyDigest
			},
		},
		{
			name:          "stderr",
			evictedDigest: (*repb.ActionResult).GetStderrDigest,
			setDigests: func(ar *repb.ActionResult, d *repb.Digest) {
				ar.StdoutDigest = emptyDigest
				ar.StderrDigest = d
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			te := testenv.GetTestEnv(t)
			clientConn := runACServer(ctx, t, te)
			acClient := repb.NewActionCacheClient(clientConn)
			bsClient := bspb.NewByteStreamClient(clientConn)

			outputDigest, err := cachetools.UploadBlobToCAS(ctx, bsClient, "", repb.DigestFunction_SHA256, []byte("output"))
			require.NoError(t, err)
			ar := &repb.ActionResult{}
			test.setDigests(ar, outputDigest)
			actionDigest := &repb.Digest{Hash: strings.Repeat("a", 64), SizeBytes: 1024}
			_, err = acClient.UpdateActionResult(ctx, &repb.UpdateActionResultRequest{
				ActionDigest:   actionDigest,
				DigestFunction: repb.DigestFunction_SHA256,
				ActionResult:   ar,
			})
			require.NoError(t, err)

			getReq := &repb.GetActionResultRequest{ActionDigest: actionDigest, DigestFunction: repb.DigestFunction_SHA256}
			got, err := acClient.GetActionResult(ctx, getReq)
			require.NoError(t, err)
			require.Empty(t, cmp.Diff(outputDigest, test.evictedDigest(got), protocmp.Transform()))

			cacheCtx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
			require.NoError(t, err)
			require.NoError(t, te.GetCache().Delete(cacheCtx, digest.NewCASResourceName(outputDigest, "", repb.DigestFunction_SHA256).ToProto()))

			_, err = acClient.GetActionResult(ctx, getReq)
			require.True(t, status.IsNotFoundError(err), "expected NotFound after evicting %s, got: %v", test.name, err)
		})
	}
}

func runACServer(ctx context.Context, t *testing.T, env *testenv.TestEnv, opts ...grpc.DialOption) *grpc.ClientConn {
	casServer, err := content_addressable_storage_server.NewContentAddressableStorageServer(env)
	if err != nil {
		t.Error(err)
	}
	acServer, err := action_cache_server.NewActionCacheServer(env)
	if err != nil {
		t.Error(err)
	}
	byteStreamServer, err := byte_stream_server.NewByteStreamServer(env)
	if err != nil {
		t.Error(err)
	}

	grpcServer, runFunc, lis := testenv.RegisterLocalGRPCServer(t, env)
	repb.RegisterContentAddressableStorageServer(grpcServer, casServer)
	repb.RegisterActionCacheServer(grpcServer, acServer)
	bspb.RegisterByteStreamServer(grpcServer, byteStreamServer)
	go runFunc()

	clientConn, err := testenv.LocalGRPCConn(t, ctx, lis, opts...)
	if err != nil {
		t.Error(err)
	}

	return clientConn
}

func resetMetrics() {
	metrics.CacheRequestedInlineSizeBytes.Reset()
	metrics.CacheEvents.Reset()
}

func TestRecordOrigin(t *testing.T) {
	flags.Set(t, "cache.record_action_result_origin", true)

	// Setup clients
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	clientConn := runACServer(ctx, t, te)
	acClient := repb.NewActionCacheClient(clientConn)
	bsClient := bspb.NewByteStreamClient(clientConn)

	// Output file should be uploaded first
	outputDigest, err := cachetools.UploadBlobToCAS(ctx, bsClient, "", repb.DigestFunction_SHA256, []byte("hello world"))
	require.NoError(t, err)

	// Make an AC request, setting request metadata for hit tracking
	actionDigest := &repb.Digest{Hash: strings.Repeat("a", 64), SizeBytes: 1}
	invocationID := "f5b5e1f7-7e91-4e3f-88f6-aaaaaaaaaaaa"
	invCtx1, err := bazel_request.WithRequestMetadata(ctx, &repb.RequestMetadata{
		ActionId:         actionDigest.GetHash(),
		ToolInvocationId: invocationID,
	})
	require.NoError(t, err)

	// Upload action result
	instanceName := "test"
	digestFn := repb.DigestFunction_SHA256
	require.NoError(t, err)
	uploadedActionResult := &repb.ActionResult{
		OutputFiles: []*repb.OutputFile{
			{
				Path:   "hello.txt",
				Digest: outputDigest,
			},
		},
		ExecutionMetadata: &repb.ExecutedActionMetadata{
			Worker:                  "this value doesnt matter, just defining it to be stable",
			ExecutionStartTimestamp: timestamppb.New(time.Unix(20, 0)),
		},
	}
	updatedActionResult, err := acClient.UpdateActionResult(invCtx1, &repb.UpdateActionResultRequest{
		InstanceName:   instanceName,
		DigestFunction: digestFn,
		ActionDigest:   actionDigest,
		ActionResult:   uploadedActionResult,
	})
	require.NoError(t, err)

	// Assert that the uploaded AR has the OriginMetadata
	require.NotNil(t, updatedActionResult)
	am := updatedActionResult.GetExecutionMetadata().GetAuxiliaryMetadata()
	require.Len(t, am, 1)
	om := &repb.OriginMetadata{}
	require.True(t, am[0].MessageIs(om))
	err = am[0].UnmarshalTo(om)
	require.NoError(t, err)
	require.Equal(t, om.GetInvocationId(), invocationID)

	// Assert that the GetActionResult from a different invocation context also has the same OriginMetadata
	invocationID2 := "f5b5e1f7-7e91-4e3f-88f6-bbbbbbbbbbbb"
	invCtx2, err := bazel_request.WithRequestMetadata(ctx, &repb.RequestMetadata{
		ActionId:         actionDigest.GetHash(),
		ToolInvocationId: invocationID2,
	})
	require.NoError(t, err)
	got, err := acClient.GetActionResult(invCtx2, &repb.GetActionResultRequest{
		InstanceName:   instanceName,
		DigestFunction: digestFn,
		ActionDigest:   actionDigest,
	})
	require.NoError(t, err)
	require.NotNil(t, got)
	am = updatedActionResult.GetExecutionMetadata().GetAuxiliaryMetadata()
	require.Len(t, am, 1)
	om2 := &repb.OriginMetadata{}
	require.True(t, am[0].MessageIs(om2))
	err = am[0].UnmarshalTo(om2)
	require.NoError(t, err)
	require.Equal(t, om2.GetInvocationId(), invocationID)
}

func TestValidateActionResult_ChunkedOutputFile(t *testing.T) {
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
	require.NoError(t, err)
	cache := te.GetCache()

	chunk1RN, chunk1Data := testdigest.RandomCASResourceBuf(t, 3*1024*1024)
	chunk2RN, chunk2Data := testdigest.RandomCASResourceBuf(t, 2*1024*1024)
	require.NoError(t, cache.Set(ctx, chunk1RN, chunk1Data))
	require.NoError(t, cache.Set(ctx, chunk2RN, chunk2Data))

	allData := append(chunk1Data, chunk2Data...)
	blobDigest, err := digest.Compute(bytes.NewReader(allData), repb.DigestFunction_SHA256)
	require.NoError(t, err)

	cm := &chunking.Manifest{
		BlobDigest:     blobDigest,
		ChunkDigests:   []*repb.Digest{chunk1RN.GetDigest(), chunk2RN.GetDigest()},
		InstanceName:   "",
		DigestFunction: repb.DigestFunction_SHA256,
	}
	require.NoError(t, cm.Store(ctx, cache))

	ar := &repb.ActionResult{
		OutputFiles: []*repb.OutputFile{
			{Path: "output.bin", Digest: blobDigest},
		},
	}

	require.NoError(t, action_cache_server.ValidateActionResult(ctx, cache, "", repb.DigestFunction_SHA256, ar))
}

func TestValidateActionResult_ChunkedOutputDirectoryTree(t *testing.T) {
	flags.Set(t, "cache.avg_chunk_size_bytes", 1024)

	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
	require.NoError(t, err)
	cache := te.GetCache()

	outputRN, outputData := testdigest.RandomCASResourceBuf(t, 128)
	require.NoError(t, cache.Set(ctx, outputRN, outputData))
	tree := &repb.Tree{
		Root: &repb.Directory{
			Files: []*repb.FileNode{
				{Name: strings.Repeat("x", 5*1024), Digest: outputRN.GetDigest()},
			},
		},
	}
	treeData, err := proto.Marshal(tree)
	require.NoError(t, err)
	split := len(treeData) / 2
	chunkData := [][]byte{treeData[:split], treeData[split:]}
	treeDigest, chunkRNs := storeChunkedBlob(t, ctx, cache, treeData, repb.DigestFunction_SHA256)

	ar := &repb.ActionResult{
		OutputDirectories: []*repb.OutputDirectory{
			{Path: "output", TreeDigest: treeDigest},
		},
	}
	require.NoError(t, action_cache_server.ValidateActionResult(ctx, cache, "", repb.DigestFunction_SHA256, ar))
	require.NoError(t, action_cache_server.ValidateActionResult(ctx, &getErrorCache{
		Cache: cache,
		match: func(r *rspb.ResourceName) bool {
			return r.GetCacheType() == rspb.CacheType_CAS && digest.Equal(r.GetDigest(), treeDigest)
		},
		err: os.ErrNotExist,
	}, "", repb.DigestFunction_SHA256, ar))

	tree.Root.Files[0].Name = "y" + tree.Root.Files[0].GetName()[1:]
	corruptTreeData, err := proto.Marshal(tree)
	require.NoError(t, err)
	require.Len(t, corruptTreeData, len(treeData))
	corruptChunkData := [][]byte{corruptTreeData[:split], corruptTreeData[split:]}
	for i, data := range corruptChunkData {
		require.NoError(t, cache.Set(ctx, chunkRNs[i], data))
	}
	err = action_cache_server.ValidateActionResult(ctx, cache, "", repb.DigestFunction_SHA256, ar)
	require.Error(t, err)
	require.True(t, status.IsDataLossError(err), "expected DataLoss, got %s", err)

	for i, data := range chunkData {
		require.NoError(t, cache.Set(ctx, chunkRNs[i], data))
	}
	require.NoError(t, cache.Delete(ctx, chunkRNs[1]))
	err = action_cache_server.ValidateActionResult(ctx, cache, "", repb.DigestFunction_SHA256, ar)
	require.Error(t, err)
	assert.True(t, status.IsNotFoundError(err))
}

func TestValidateActionResult_ChunkedOutputDirectoryTreeInfersDigestFunction(t *testing.T) {
	flags.Set(t, "cache.avg_chunk_size_bytes", 1024)

	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
	require.NoError(t, err)
	cache := te.GetCache()

	treeData, err := proto.Marshal(&repb.Tree{Root: &repb.Directory{
		Files: []*repb.FileNode{{Name: strings.Repeat("x", 5*1024)}},
	}})
	require.NoError(t, err)
	treeDigest, _ := storeChunkedBlob(t, ctx, cache, treeData, repb.DigestFunction_SHA1)
	ar := &repb.ActionResult{OutputDirectories: []*repb.OutputDirectory{{TreeDigest: treeDigest}}}

	require.NoError(t, action_cache_server.ValidateActionResult(ctx, cache, "", repb.DigestFunction_UNKNOWN, ar))
}

func TestValidateActionResult_ChunkedOutputDirectoryTreeAboveDefaultChunkThreshold(t *testing.T) {
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
	require.NoError(t, err)
	cache := te.GetCache()

	// Only Trees larger than MaxChunkSizeBytes are stored chunked, and with
	// the default chunk size that is also larger than GRPCMaxSizeBytes.
	nameSizeBytes := int(chunking.MaxChunkSizeBytes()) + 1024
	require.Greater(t, int64(nameSizeBytes), rpcutil.GRPCMaxSizeBytes)
	treeData, err := proto.Marshal(&repb.Tree{Root: &repb.Directory{
		Files: []*repb.FileNode{{Name: strings.Repeat("x", nameSizeBytes)}},
	}})
	require.NoError(t, err)
	treeDigest, _ := storeChunkedBlob(t, ctx, cache, treeData, repb.DigestFunction_SHA256)
	ar := &repb.ActionResult{OutputDirectories: []*repb.OutputDirectory{{TreeDigest: treeDigest}}}

	require.NoError(t, action_cache_server.ValidateActionResult(ctx, cache, "", repb.DigestFunction_SHA256, ar))
}

func TestValidateActionResult_DoesNotReconstructOversizedOutputDirectoryTree(t *testing.T) {
	const maxTreeSizeBytes = 8 * 1024 * 1024

	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
	require.NoError(t, err)
	cache := &getErrorCache{
		Cache: te.GetCache(),
		match: func(r *rspb.ResourceName) bool {
			return r.GetCacheType() == rspb.CacheType_AC
		},
		err: status.InternalError("unexpected manifest read"),
	}
	ar := &repb.ActionResult{OutputDirectories: []*repb.OutputDirectory{{TreeDigest: &repb.Digest{
		Hash:      strings.Repeat("a", 64),
		SizeBytes: maxTreeSizeBytes + 1,
	}}}}

	err = action_cache_server.ValidateActionResult(ctx, cache, "", repb.DigestFunction_SHA256, ar)
	require.Error(t, err)
	assert.True(t, status.IsNotFoundError(err))
}

func TestValidateActionResult_ManyChunkedOutputFiles(t *testing.T) {
	flags.Set(t, "cache.avg_chunk_size_bytes", 1024)

	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
	require.NoError(t, err)
	cache := te.GetCache()

	ar := &repb.ActionResult{}
	var lastChunkRN *rspb.ResourceName
	for i := range 20 {
		chunk1RN, chunk1Data := testdigest.RandomCASResourceBuf(t, 4*1024)
		chunk2RN, chunk2Data := testdigest.RandomCASResourceBuf(t, 4*1024)
		require.NoError(t, cache.Set(ctx, chunk1RN, chunk1Data))
		require.NoError(t, cache.Set(ctx, chunk2RN, chunk2Data))

		blobDigest, err := digest.Compute(bytes.NewReader(append(chunk1Data, chunk2Data...)), repb.DigestFunction_SHA256)
		require.NoError(t, err)
		cm := &chunking.Manifest{
			BlobDigest:     blobDigest,
			ChunkDigests:   []*repb.Digest{chunk1RN.GetDigest(), chunk2RN.GetDigest()},
			InstanceName:   "",
			DigestFunction: repb.DigestFunction_SHA256,
		}
		require.NoError(t, cm.Store(ctx, cache))

		ar.OutputFiles = append(ar.OutputFiles, &repb.OutputFile{
			Path:   fmt.Sprintf("output_%d.bin", i),
			Digest: blobDigest,
		})
		lastChunkRN = chunk2RN
	}

	require.NoError(t, action_cache_server.ValidateActionResult(ctx, cache, "", repb.DigestFunction_SHA256, ar))

	// Deleting a single chunk should make validation fail with NotFound.
	require.NoError(t, cache.Delete(ctx, lastChunkRN))
	err = action_cache_server.ValidateActionResult(ctx, cache, "", repb.DigestFunction_SHA256, ar)
	require.Error(t, err)
	assert.True(t, status.IsNotFoundError(err))
}

func TestValidateActionResult_DiscardsChunkedOutputFileBelowCurrentWriteThreshold(t *testing.T) {
	flags.Set(t, "cache.avg_chunk_size_bytes", 1024*1024)
	flags.Set(t, "cache.min_chunked_read_fallback_size_bytes", 2*1024*1024)

	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	ctx, err := prefix.AttachUserPrefixToContext(ctx, te.GetAuthenticator())
	require.NoError(t, err)
	cache := te.GetCache()

	chunk1RN, chunk1Data := testdigest.RandomCASResourceBuf(t, 1024*1024)
	chunk2RN, chunk2Data := testdigest.RandomCASResourceBuf(t, 1024*1024)
	chunk3RN, chunk3Data := testdigest.RandomCASResourceBuf(t, 1024*1024)
	require.NoError(t, cache.Set(ctx, chunk1RN, chunk1Data))
	require.NoError(t, cache.Set(ctx, chunk2RN, chunk2Data))
	require.NoError(t, cache.Set(ctx, chunk3RN, chunk3Data))

	allData := append(append(chunk1Data, chunk2Data...), chunk3Data...)
	blobDigest, err := digest.Compute(bytes.NewReader(allData), repb.DigestFunction_SHA256)
	require.NoError(t, err)

	cm := &chunking.Manifest{
		BlobDigest:     blobDigest,
		ChunkDigests:   []*repb.Digest{chunk1RN.GetDigest(), chunk2RN.GetDigest(), chunk3RN.GetDigest()},
		InstanceName:   "",
		DigestFunction: repb.DigestFunction_SHA256,
	}
	require.NoError(t, cm.Store(ctx, cache))

	ar := &repb.ActionResult{
		OutputFiles: []*repb.OutputFile{
			{Path: "output.bin", Digest: blobDigest},
		},
	}

	err = action_cache_server.ValidateActionResult(ctx, cache, "", repb.DigestFunction_SHA256, ar)
	require.Error(t, err)
	assert.True(t, status.IsNotFoundError(err))
}

func TestRecordOriginScorecard(t *testing.T) {
	flags.Set(t, "cache.record_action_result_origin", true)
	flags.Set(t, "cache.detailed_stats_enabled", true)
	resetMetrics()

	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	metricsCollector, err := memory_metrics_collector.NewMemoryMetricsCollector()
	require.NoError(t, err)
	te.SetMetricsCollector(metricsCollector)
	clientConn := runACServer(ctx, t, te)
	acClient := repb.NewActionCacheClient(clientConn)
	bsClient := bspb.NewByteStreamClient(clientConn)

	outputDigest, err := cachetools.UploadBlobToCAS(ctx, bsClient, "", repb.DigestFunction_SHA256, []byte("hello world"))
	require.NoError(t, err)

	actionDigest := &repb.Digest{Hash: strings.Repeat("a", 64), SizeBytes: 1}
	originInvocationID := "f5b5e1f7-7e91-4e3f-88f6-aaaaaaaaaaaa"
	uploadCtx, err := bazel_request.WithRequestMetadata(ctx, &repb.RequestMetadata{
		ActionId:         actionDigest.GetHash(),
		ToolInvocationId: originInvocationID,
	})
	require.NoError(t, err)

	instanceName := "test"
	digestFn := repb.DigestFunction_SHA256
	uploadedActionResult := &repb.ActionResult{
		OutputFiles: []*repb.OutputFile{
			{
				Path:   "hello.txt",
				Digest: outputDigest,
			},
		},
		ExecutionMetadata: &repb.ExecutedActionMetadata{
			Worker:                      "worker-1",
			ExecutionStartTimestamp:     timestamppb.New(time.Unix(20, 0)),
			ExecutionCompletedTimestamp: timestamppb.New(time.Unix(25, 0)),
		},
	}
	_, err = acClient.UpdateActionResult(uploadCtx, &repb.UpdateActionResultRequest{
		InstanceName:   instanceName,
		DigestFunction: digestFn,
		ActionDigest:   actionDigest,
		ActionResult:   uploadedActionResult,
	})
	require.NoError(t, err)

	hitInvocationID := "f5b5e1f7-7e91-4e3f-88f6-bbbbbbbbbbbb"
	hitCtx, err := bazel_request.WithRequestMetadata(ctx, &repb.RequestMetadata{
		ActionId:         actionDigest.GetHash(),
		ToolInvocationId: hitInvocationID,
	})
	require.NoError(t, err)
	_, err = acClient.GetActionResult(hitCtx, &repb.GetActionResultRequest{
		InstanceName:   instanceName,
		DigestFunction: digestFn,
		ActionDigest:   actionDigest,
	})
	require.NoError(t, err)

	scorecard := hit_tracker.ScoreCard(ctx, te, hitInvocationID)
	require.Len(t, scorecard.GetResults(), 1)
	result := scorecard.GetResults()[0]
	assert.Equal(t, actionDigest.GetHash(), result.GetActionId())
	assert.Equal(t, originInvocationID, result.GetOriginInvocationId())
}
