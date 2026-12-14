package content_addressable_storage_server_proxy

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/atime_updater"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/byte_stream_server_proxy"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/proxy_util"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/byte_stream_server"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/cachetools"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/content_addressable_storage_server"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/cas"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testauth"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/cdc"
	"github.com/buildbuddy-io/buildbuddy/server/util/findmissing"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/buildbuddy-io/buildbuddy/server/util/uuid"
	"github.com/jonboulle/clockwork"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	bspb "github.com/buildbuddy-io/buildbuddy/proto/bytestream"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rspb "github.com/buildbuddy-io/buildbuddy/proto/resource"
)

const (
	fooDigest   = "2c26b46b68ffc68ff99b453c1d30413413422d706483bfa0f98a5e886266e7ae"
	foofDigest  = "ecebed81d223de4ccfbcf9cee4e19e1872165b8a142c2d6ee6fb1d29617d0e8e"
	barDigest   = "fcde2b2edba56bf408601fb721fe9b5c338d10ee429ea04fae5511b68fbf8fb9"
	barrDigest  = "8fa319f9b487d6ae32862c952d708b192a999b2f96bda081e8a49a0c3fb99265"
	barrrDigest = "39938f9489bc9b0f9d7308be111b90a615942ebc4530f0bf5c98e6083af29ee8"
	bazDigest   = "baa5a0964d3320fbc0c6a922140453c8513ea24ab8fd0577034804a967248096"
	quxDigest   = "21f58d27f827d295ffcd860c65045685e3baf1ad4506caa0140113b316647534"

	atimeUpdatePeriod = time.Minute
)

func requestCountingUnaryInterceptor(count *atomic.Int32) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		count.Add(1)
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

func requestCountingStreamInterceptor(count *atomic.Int32) grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		count.Add(1)
		return streamer(ctx, desc, cc, method, opts...)
	}
}

func runRemoteCASS(ctx context.Context, env *testenv.TestEnv, t testing.TB) (*grpc.ClientConn, *atomic.Int32, *atomic.Int32) {
	casServer, err := content_addressable_storage_server.NewContentAddressableStorageServer(env)
	require.NoError(t, err)
	bsServer, err := byte_stream_server.NewByteStreamServer(env)
	require.NoError(t, err)
	grpcServer, runFunc, lis := testenv.RegisterLocalGRPCServer(t, env)
	repb.RegisterContentAddressableStorageServer(grpcServer, casServer)
	bspb.RegisterByteStreamServer(grpcServer, bsServer)
	go runFunc()
	unaryRequestCounter := atomic.Int32{}
	streamRequestCounter := atomic.Int32{}
	conn, err := testenv.LocalGRPCConn(t, ctx, lis,
		grpc.WithUnaryInterceptor(requestCountingUnaryInterceptor(&unaryRequestCounter)),
		grpc.WithStreamInterceptor(requestCountingStreamInterceptor(&streamRequestCounter)))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return conn, &unaryRequestCounter, &streamRequestCounter
}

func runLocalCASS(ctx context.Context, env *testenv.TestEnv, t testing.TB) repb.ContentAddressableStorageServer {
	cas, err := content_addressable_storage_server.NewContentAddressableStorageServer(env)
	require.NoError(t, err)
	return cas
}

func runCASProxy(ctx context.Context, clientConn *grpc.ClientConn, env *testenv.TestEnv, t testing.TB) *grpc.ClientConn {
	return runCASProxyWithShadowHook(ctx, clientConn, env, t, nil)
}

func runCASProxyWithShadowHook(ctx context.Context, clientConn *grpc.ClientConn, env *testenv.TestEnv, t testing.TB, shadowDone func()) *grpc.ClientConn {
	env.SetByteStreamClient(bspb.NewByteStreamClient(clientConn))
	env.SetContentAddressableStorageClient(repb.NewContentAddressableStorageClient(clientConn))
	bss, err := byte_stream_server.NewByteStreamServer(env)
	require.NoError(t, err)
	env.SetLocalByteStreamServer(bss)
	cas, err := content_addressable_storage_server.NewContentAddressableStorageServer(env)
	require.NoError(t, err)
	env.SetLocalCASServer(cas)
	casServer, err := New(env)
	require.NoError(t, err)
	casServer.SetGetTreeShadowDoneHook(shadowDone)
	bsServer, err := byte_stream_server_proxy.New(env)
	require.NoError(t, err)
	grpcServer, runFunc, lis := testenv.RegisterLocalGRPCServer(t, env)
	repb.RegisterContentAddressableStorageServer(grpcServer, casServer)
	bspb.RegisterByteStreamServer(grpcServer, bsServer)
	go runFunc()
	conn, err := testenv.LocalGRPCConn(t, ctx, lis, grpc.WithDefaultCallOptions())
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return conn
}

func digestProto(hash string, size int64) *repb.Digest {
	return &repb.Digest{Hash: hash, SizeBytes: size}
}

func findMissingBlobsRequest(digests []*repb.Digest) *repb.FindMissingBlobsRequest {
	return &repb.FindMissingBlobsRequest{
		BlobDigests:    digests,
		DigestFunction: repb.DigestFunction_SHA256,
	}
}

func readBlobsRequest(digests []*repb.Digest) *repb.BatchReadBlobsRequest {
	return &repb.BatchReadBlobsRequest{
		Digests:               digests,
		AcceptableCompressors: []repb.Compressor_Value{repb.Compressor_IDENTITY},
		DigestFunction:        repb.DigestFunction_SHA256,
	}
}

func updateBlobsRequest(blobs map[*repb.Digest]string) *repb.BatchUpdateBlobsRequest {
	request := repb.BatchUpdateBlobsRequest{DigestFunction: repb.DigestFunction_SHA256}
	for digest, data := range blobs {
		request.Requests = append(request.Requests, &repb.BatchUpdateBlobsRequest_Request{
			Digest: digest,
			Data:   []byte(data),
		})
	}
	return &request
}

func findMissing(ctx context.Context, client repb.ContentAddressableStorageClient, digests []*repb.Digest, missing []*repb.Digest, t *testing.T) {
	resp, err := client.FindMissingBlobs(ctx, findMissingBlobsRequest(digests))
	require.NoError(t, err)
	require.Equal(t, len(missing), len(resp.MissingBlobDigests))
	for i := range missing {
		require.Equal(t, missing[i].Hash, resp.MissingBlobDigests[i].Hash)
		require.Equal(t, missing[i].SizeBytes, resp.MissingBlobDigests[0].SizeBytes)
	}
}

func read(ctx context.Context, client repb.ContentAddressableStorageClient, digests []*repb.Digest, blobs map[string]string, t *testing.T) {
	resp, err := client.BatchReadBlobs(ctx, readBlobsRequest(digests))
	require.NoError(t, err)
	require.Equal(t, len(digests), len(resp.Responses))
	expectedCount := map[string]int{}
	for _, digest := range digests {
		if _, ok := expectedCount[digest.Hash]; ok {
			expectedCount[digest.Hash] = expectedCount[digest.Hash] + 1
		} else {
			expectedCount[digest.Hash] = 1
		}
	}
	actualCount := map[string]int{}
	for _, response := range resp.Responses {
		hash := response.Digest.Hash
		if _, ok := actualCount[hash]; ok {
			actualCount[hash] = actualCount[hash] + 1
		} else {
			actualCount[hash] = 1
		}
		if _, ok := blobs[hash]; ok {
			require.Equal(t, int32(codes.OK), response.Status.Code)
			require.Equal(t, blobs[hash], string(response.Data))
		} else {
			require.Equal(t, int32(codes.NotFound), response.Status.Code)
		}
	}
	require.Equal(t, expectedCount, actualCount)
}

func update(ctx context.Context, client repb.ContentAddressableStorageClient, blobs map[*repb.Digest]string, t testing.TB) {
	resp, err := client.BatchUpdateBlobs(ctx, updateBlobsRequest(blobs))
	require.NoError(t, err)
	require.Equal(t, len(blobs), len(resp.Responses))
	for i := 0; i < len(blobs); i++ {
		require.Equal(t, int32(codes.OK), resp.Responses[i].Status.Code)
	}
}

func TestBatchUpdateBlobsCompressorMetricsLabelsAreBounded(t *testing.T) {
	cm := newCacheMetrics().addUpdateMetrics([]*repb.BatchUpdateBlobsRequest_Request{
		{Compressor: repb.Compressor_IDENTITY, Data: []byte("a")},
		{Compressor: repb.Compressor_ZSTD, Data: []byte("bb")},
		{Compressor: repb.Compressor_Value(123), Data: []byte("ccc")},
		{Compressor: repb.Compressor_Value(456), Data: []byte("dddd")},
	})

	gotDigests := map[string]int{}
	gotBytes := map[string]int{}
	for _, byCompressor := range cm.digestsPerStatusAndCompressor {
		maps.Copy(gotDigests, byCompressor)
	}
	for _, byCompressor := range cm.bytesPerStatusAndCompressor {
		maps.Copy(gotBytes, byCompressor)
	}
	require.Equal(t, map[string]int{"IDENTITY": 1, "ZSTD": 1, "unknown": 2}, gotDigests)
	require.Equal(t, map[string]int{"IDENTITY": 1, "ZSTD": 2, "unknown": 7}, gotBytes)
}

func expectAtimeUpdate(t *testing.T, clock *clockwork.FakeClock, requestCount *atomic.Int32) {
	requestCount.Store(0)
	wait := time.Millisecond
	for range 10 {
		// The read that enqueued this atime update is processed asynchronously
		// by the batcher goroutine, so the pending batch may not be ready when
		// the sender's flush fires. Advance the clock on every iteration (rather
		// than only once up front) so that a later tick still flushes the update
		// once the batcher has caught up.
		clock.Advance(atimeUpdatePeriod + time.Second)
		time.Sleep(wait)
		wait = wait * 2
		// A single read can enqueue multiple digests (e.g. read(foo, baz)
		// updates the atime of both). If the batcher splits them across
		// pending batches, they may flush on separate ticks, so more than one
		// update RPC can be observed here. Accept >= 1 rather than == 1 so we
		// don't spuriously fail when a second flush has already landed.
		if requestCount.Load() >= 1 {
			requestCount.Store(0)
			return
		}
	}
	t.Fatal("Timed out waiting for remote atime update")
}

func expectNoAtimeUpdate(t *testing.T, clock *clockwork.FakeClock, requestCount *atomic.Int32) {
	requestCount.Store(0)
	for range 10 {
		clock.Advance(atimeUpdatePeriod + time.Second)
		time.Sleep(5 * time.Millisecond)
	}
	require.Equal(t, int32(0), requestCount.Load())
}

func testContext() context.Context {
	return metadata.NewOutgoingContext(context.Background(), metadata.Pairs(authutil.ClientIdentityHeaderName, "fakeheader"))
}

func TestFindMissingBlobs(t *testing.T) {
	ctx := testContext()
	conn, requestCount, _ := runRemoteCASS(ctx, testenv.GetTestEnv(t), t)
	proxyEnv := testenv.GetTestEnv(t)
	clock := clockwork.NewFakeClock()
	proxyEnv.SetClock(clock)
	proxyEnv.SetContentAddressableStorageClient(repb.NewContentAddressableStorageClient(conn))
	flags.Set(t, "cache_proxy.remote_atime_update_interval", atimeUpdatePeriod)
	require.NoError(t, atime_updater.Register(proxyEnv))
	proxyConn := runCASProxy(ctx, conn, proxyEnv, t)
	proxy := repb.NewContentAddressableStorageClient(proxyConn)

	fooDigestProto := digestProto(fooDigest, 3)
	barDigestProto := digestProto(barDigest, 3)

	for i := 1; i < 10; i++ {
		findMissing(ctx, proxy, []*repb.Digest{fooDigestProto}, []*repb.Digest{fooDigestProto}, t)
		require.Equal(t, int32(i), requestCount.Load())
	}
	expectNoAtimeUpdate(t, clock, requestCount)

	update(ctx, proxy, map[*repb.Digest]string{barDigestProto: "bar"}, t)

	requestCount.Store(0)
	for i := 1; i < 10; i++ {
		findMissing(ctx, proxy, []*repb.Digest{barDigestProto}, []*repb.Digest{}, t)
		require.Equal(t, int32(i), requestCount.Load())
	}
	expectNoAtimeUpdate(t, clock, requestCount)

	requestCount.Store(0)
	for i := 1; i < 10; i++ {
		findMissing(ctx, proxy, []*repb.Digest{fooDigestProto, barDigestProto}, []*repb.Digest{fooDigestProto}, t)
		require.Equal(t, int32(i), requestCount.Load())
	}
	expectNoAtimeUpdate(t, clock, requestCount)
}

func TestFindMissingBlobs_SkipRemote(t *testing.T) {
	ctx := testContext()
	remoteConn, _, _ := runRemoteCASS(ctx, testenv.GetTestEnv(t), t)
	proxyEnv := testenv.GetTestEnv(t)
	proxyEnv.SetContentAddressableStorageClient(repb.NewContentAddressableStorageClient(remoteConn))
	require.NoError(t, atime_updater.Register(proxyEnv))
	proxyConn := runCASProxy(ctx, remoteConn, proxyEnv, t)
	proxy := repb.NewContentAddressableStorageClient(proxyConn)

	digestA := digestProto(fooDigest, 3)
	digestB := digestProto(foofDigest, 4)
	digestC := digestProto(barDigest, 3)

	// Write digests A and B to the remote cache
	remote := proxyEnv.GetContentAddressableStorageClient()
	_, err := remote.BatchUpdateBlobs(ctx, updateBlobsRequest(map[*repb.Digest]string{digestA: "foo", digestB: "foof"}))
	require.NoError(t, err)

	// Write digests B and C to the local cache
	local := proxyEnv.GetLocalCASServer()
	_, err = local.BatchUpdateBlobs(ctx, updateBlobsRequest(map[*repb.Digest]string{digestB: "foof", digestC: "bar"}))
	require.NoError(t, err)

	// If hitting the remote cache, FindMissing(A, C) should return digest C
	req := findMissingBlobsRequest([]*repb.Digest{digestA, digestC})
	rsp, err := proxy.FindMissingBlobs(ctx, req)
	require.NoError(t, err)
	require.Equal(t, 1, len(rsp.MissingBlobDigests))
	require.Equal(t, digestC.GetHash(), rsp.MissingBlobDigests[0].Hash)

	// If only hitting the local proxy cache, FindMissing(A, C) should return digest A
	skipRemoteCtx := metadata.AppendToOutgoingContext(ctx, proxy_util.SkipRemoteKey, "true")
	rsp, err = proxy.FindMissingBlobs(skipRemoteCtx, req)
	require.NoError(t, err)
	require.Equal(t, 1, len(rsp.MissingBlobDigests))
	require.Equal(t, digestA.GetHash(), rsp.MissingBlobDigests[0].Hash)
}

func TestFindMissingBlobs_Caching(t *testing.T) {
	ttl := 30 * time.Second
	flags.Set(t, "cache_proxy.find_missing_blobs_cache_ttl", ttl)
	ctx := testContext()
	conn, requestCount, _ := runRemoteCASS(ctx, testenv.GetTestEnv(t), t)
	proxyEnv := testenv.GetTestEnv(t)
	clock := clockwork.NewFakeClock()
	proxyEnv.SetClock(clock)
	proxyEnv.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))
	proxyEnv.SetContentAddressableStorageClient(repb.NewContentAddressableStorageClient(conn))
	flags.Set(t, "cache_proxy.remote_atime_update_interval", atimeUpdatePeriod)
	require.NoError(t, atime_updater.Register(proxyEnv))
	proxyConn := runCASProxy(ctx, conn, proxyEnv, t)
	proxy := repb.NewContentAddressableStorageClient(proxyConn)

	// The FindMissingBlobs cache is only used for authenticated requests.
	ctx = metadata.AppendToOutgoingContext(ctx, authutil.APIKeyHeader, "US1")

	fooDigestProto := digestProto(fooDigest, 3)
	barDigestProto := digestProto(barDigest, 3)

	update(ctx, proxy, map[*repb.Digest]string{barDigestProto: "bar"}, t)
	requestCount.Store(0)

	// The first check for a present blob goes to the remote; repeat checks
	// within the TTL are served from the local cache.
	findMissing(ctx, proxy, []*repb.Digest{barDigestProto}, []*repb.Digest{}, t)
	require.Equal(t, int32(1), requestCount.Load())
	for range 5 {
		findMissing(ctx, proxy, []*repb.Digest{barDigestProto}, []*repb.Digest{}, t)
	}
	require.Equal(t, int32(1), requestCount.Load())

	// Missing blobs are never cached.
	for i := 1; i <= 3; i++ {
		findMissing(ctx, proxy, []*repb.Digest{fooDigestProto}, []*repb.Digest{fooDigestProto}, t)
		require.Equal(t, int32(1+i), requestCount.Load())
	}

	// Mixed requests are partially served from the cache.
	findMissing(ctx, proxy, []*repb.Digest{fooDigestProto, barDigestProto}, []*repb.Digest{fooDigestProto}, t)
	require.Equal(t, int32(5), requestCount.Load())

	// Once the TTL expires, cached blobs are re-checked against the remote.
	clock.Advance(ttl + time.Second)
	findMissing(ctx, proxy, []*repb.Digest{barDigestProto}, []*repb.Digest{}, t)
	require.Equal(t, int32(6), requestCount.Load())
	findMissing(ctx, proxy, []*repb.Digest{barDigestProto}, []*repb.Digest{}, t)
	require.Equal(t, int32(6), requestCount.Load())

	// Empty requests are served without a remote call.
	findMissing(ctx, proxy, []*repb.Digest{}, []*repb.Digest{}, t)
	require.Equal(t, int32(6), requestCount.Load())
}

func TestFindMissingBlobs_CachingSeparatesChunksAndBlobs(t *testing.T) {
	flags.Set(t, "cache_proxy.find_missing_blobs_cache_ttl", 30*time.Second)
	ctx := testContext()
	conn, requestCount, _ := runRemoteCASS(ctx, testenv.GetTestEnv(t), t)
	proxyEnv := testenv.GetTestEnv(t)
	proxyEnv.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))
	proxyEnv.SetContentAddressableStorageClient(repb.NewContentAddressableStorageClient(conn))
	require.NoError(t, atime_updater.Register(proxyEnv))
	proxyConn := runCASProxy(ctx, conn, proxyEnv, t)
	proxy := repb.NewContentAddressableStorageClient(proxyConn)

	fooDigestProto := digestProto(fooDigest, 3)
	barDigestProto := digestProto(barDigest, 3)
	remote := repb.NewContentAddressableStorageClient(conn)
	update(ctx, remote, map[*repb.Digest]string{fooDigestProto: "foo", barDigestProto: "bar"}, t)
	requestCount.Store(0)

	blobCtx := metadata.AppendToOutgoingContext(ctx, authutil.APIKeyHeader, "US1")
	chunkCtx := cdc.ContextWithChunked(blobCtx)

	findMissing(blobCtx, proxy, []*repb.Digest{fooDigestProto}, []*repb.Digest{}, t)
	require.Equal(t, int32(1), requestCount.Load())
	findMissing(blobCtx, proxy, []*repb.Digest{fooDigestProto}, []*repb.Digest{}, t)
	require.Equal(t, int32(1), requestCount.Load())

	// A whole-blob cache entry cannot satisfy a chunk lookup.
	findMissing(chunkCtx, proxy, []*repb.Digest{fooDigestProto}, []*repb.Digest{}, t)
	require.Equal(t, int32(2), requestCount.Load())
	findMissing(chunkCtx, proxy, []*repb.Digest{fooDigestProto}, []*repb.Digest{}, t)
	require.Equal(t, int32(2), requestCount.Load())

	findMissing(chunkCtx, proxy, []*repb.Digest{barDigestProto}, []*repb.Digest{}, t)
	require.Equal(t, int32(3), requestCount.Load())

	// A whole-blob lookup falls back to the chunk cache.
	chunkFallbackCounter := findMissingBlobsCacheLookups(metrics.HitStatusLabel, false, "chunk_cache")
	chunkFallbackHitsBefore := testutil.ToFloat64(chunkFallbackCounter)
	findMissing(blobCtx, proxy, []*repb.Digest{barDigestProto}, []*repb.Digest{}, t)
	require.Equal(t, int32(3), requestCount.Load())
	require.Equal(t, 1.0, testutil.ToFloat64(chunkFallbackCounter)-chunkFallbackHitsBefore)
}

func TestFindMissingBlobs_BypassCache(t *testing.T) {
	flags.Set(t, "cache_proxy.find_missing_blobs_cache_ttl", 30*time.Second)
	flags.Set(t, "cache_proxy.bypass_find_missing_cache", true)
	ctx := testContext()
	conn, requestCount, _ := runRemoteCASS(ctx, testenv.GetTestEnv(t), t)
	proxyEnv := testenv.GetTestEnv(t)
	proxyEnv.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))
	proxyEnv.SetContentAddressableStorageClient(repb.NewContentAddressableStorageClient(conn))
	require.NoError(t, atime_updater.Register(proxyEnv))
	proxyConn := runCASProxy(ctx, conn, proxyEnv, t)
	proxy := repb.NewContentAddressableStorageClient(proxyConn)
	ctx = metadata.AppendToOutgoingContext(ctx, authutil.APIKeyHeader, "US1")

	barDigestProto := digestProto(barDigest, 3)
	update(ctx, proxy, map[*repb.Digest]string{barDigestProto: "bar"}, t)
	requestCount.Store(0)

	findMissing(ctx, proxy, []*repb.Digest{barDigestProto}, []*repb.Digest{}, t)
	findMissing(ctx, proxy, []*repb.Digest{barDigestProto}, []*repb.Digest{}, t)
	require.Equal(t, int32(2), requestCount.Load())
}

func TestFindMissingBlobs_CachingIsolatedByGroup(t *testing.T) {
	flags.Set(t, "cache_proxy.find_missing_blobs_cache_ttl", 30*time.Second)
	ctx := testContext()
	conn, requestCount, _ := runRemoteCASS(ctx, testenv.GetTestEnv(t), t)
	proxyEnv := testenv.GetTestEnv(t)
	clock := clockwork.NewFakeClock()
	proxyEnv.SetClock(clock)
	proxyEnv.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1", "US2", "GR2")))
	proxyEnv.SetContentAddressableStorageClient(repb.NewContentAddressableStorageClient(conn))
	flags.Set(t, "cache_proxy.remote_atime_update_interval", atimeUpdatePeriod)
	require.NoError(t, atime_updater.Register(proxyEnv))
	proxyConn := runCASProxy(ctx, conn, proxyEnv, t)
	proxy := repb.NewContentAddressableStorageClient(proxyConn)

	group1Ctx := metadata.AppendToOutgoingContext(ctx, authutil.APIKeyHeader, "US1")
	group2Ctx := metadata.AppendToOutgoingContext(ctx, authutil.APIKeyHeader, "US2")

	// Write the blob directly to the remote cache so FindMissingBlobs reports
	// it as present for every group.
	barDigestProto := digestProto(barDigest, 3)
	remote := repb.NewContentAddressableStorageClient(conn)
	_, err := remote.BatchUpdateBlobs(ctx, updateBlobsRequest(map[*repb.Digest]string{barDigestProto: "bar"}))
	require.NoError(t, err)
	requestCount.Store(0)

	// Group 1's first check goes to the remote and populates its cache entry.
	findMissing(group1Ctx, proxy, []*repb.Digest{barDigestProto}, []*repb.Digest{}, t)
	require.Equal(t, int32(1), requestCount.Load())
	findMissing(group1Ctx, proxy, []*repb.Digest{barDigestProto}, []*repb.Digest{}, t)
	require.Equal(t, int32(1), requestCount.Load())

	// Group 2's first check for the same digest must go to the remote:
	// group 1's cache entry must not be shared across groups.
	findMissing(group2Ctx, proxy, []*repb.Digest{barDigestProto}, []*repb.Digest{}, t)
	require.Equal(t, int32(2), requestCount.Load())
	findMissing(group2Ctx, proxy, []*repb.Digest{barDigestProto}, []*repb.Digest{}, t)
	require.Equal(t, int32(2), requestCount.Load())

	// ANON requests go in their own cache partition.
	findMissing(ctx, proxy, []*repb.Digest{barDigestProto}, []*repb.Digest{}, t)
	require.Equal(t, int32(3), requestCount.Load())
	findMissing(ctx, proxy, []*repb.Digest{barDigestProto}, []*repb.Digest{}, t)
	require.Equal(t, int32(3), requestCount.Load())
}

func TestReadUpdateBlobs(t *testing.T) {
	ctx := testContext()
	conn, requestCount, _ := runRemoteCASS(ctx, testenv.GetTestEnv(t), t)
	casClient := repb.NewContentAddressableStorageClient(conn)
	proxyEnv := testenv.GetTestEnv(t)
	clock := clockwork.NewFakeClock()
	proxyEnv.SetClock(clock)
	proxyEnv.SetContentAddressableStorageClient(repb.NewContentAddressableStorageClient(conn))
	flags.Set(t, "cache_proxy.remote_atime_update_interval", atimeUpdatePeriod)
	require.NoError(t, atime_updater.Register(proxyEnv))
	proxyConn := runCASProxy(ctx, conn, proxyEnv, t)
	proxy := repb.NewContentAddressableStorageClient(proxyConn)

	fooDigestProto := digestProto(fooDigest, 3)
	foofDigestProto := digestProto(foofDigest, 4)
	barDigestProto := digestProto(barDigest, 3)
	barrDigestProto := digestProto(barrDigest, 4)
	barrrDigestProto := digestProto(barrrDigest, 5)
	bazDigestProto := digestProto(bazDigest, 3)
	quxDigestProto := digestProto(quxDigest, 3)

	read(ctx, proxy, []*repb.Digest{fooDigestProto, foofDigestProto, barDigestProto}, map[string]string{}, t)
	require.Equal(t, int32(1), requestCount.Load())
	expectNoAtimeUpdate(t, clock, requestCount)

	update(ctx, proxy, map[*repb.Digest]string{fooDigestProto: "foo"}, t)
	require.Equal(t, int32(1), requestCount.Load())
	expectNoAtimeUpdate(t, clock, requestCount)

	read(ctx, casClient, []*repb.Digest{fooDigestProto}, map[string]string{fooDigest: "foo"}, t)
	requestCount.Store(0)
	read(ctx, proxy, []*repb.Digest{fooDigestProto}, map[string]string{fooDigest: "foo"}, t)
	require.Equal(t, int32(0), requestCount.Load())
	expectAtimeUpdate(t, clock, requestCount)
	read(ctx, proxy, []*repb.Digest{fooDigestProto, fooDigestProto}, map[string]string{fooDigest: "foo"}, t)
	require.Equal(t, int32(0), requestCount.Load())
	expectAtimeUpdate(t, clock, requestCount)

	read(ctx, proxy, []*repb.Digest{barrDigestProto, barrrDigestProto, bazDigestProto}, map[string]string{}, t)
	require.Equal(t, int32(1), requestCount.Load())
	expectNoAtimeUpdate(t, clock, requestCount)
	update(ctx, casClient, map[*repb.Digest]string{bazDigestProto: "baz"}, t)
	require.Equal(t, int32(1), requestCount.Load())
	expectNoAtimeUpdate(t, clock, requestCount)

	read(ctx, proxy, []*repb.Digest{barrDigestProto, barrrDigestProto, bazDigestProto}, map[string]string{bazDigest: "baz"}, t)
	require.Equal(t, int32(1), requestCount.Load())
	expectNoAtimeUpdate(t, clock, requestCount)
	read(ctx, proxy, []*repb.Digest{fooDigestProto, bazDigestProto}, map[string]string{fooDigest: "foo", bazDigest: "baz"}, t)
	expectAtimeUpdate(t, clock, requestCount)

	update(ctx, casClient, map[*repb.Digest]string{quxDigestProto: "qux"}, t)
	read(ctx, proxy, []*repb.Digest{quxDigestProto, quxDigestProto}, map[string]string{quxDigest: "qux"}, t)
	expectNoAtimeUpdate(t, clock, requestCount)
}

func makeTree(ctx context.Context, client bspb.ByteStreamClient, t testing.TB) (*repb.Digest, []string) {
	child1 := uuid.New()
	digest1, files1 := cas.MakeTree(ctx, t, client, "", 2, 2)
	child2 := uuid.New()
	digest2, files2 := cas.MakeTree(ctx, t, client, "", 2, 2)

	// Upload a root directory containing both child directories.
	root := &repb.Directory{
		Directories: []*repb.DirectoryNode{
			&repb.DirectoryNode{
				Name:   child1,
				Digest: digest1,
			},
			&repb.DirectoryNode{
				Name:   child2,
				Digest: digest2,
			},
		},
	}
	rootDigest, err := cachetools.UploadProto(ctx, client, "", repb.DigestFunction_SHA256, root)
	require.NoError(t, err)
	children := append(files1, files2...)
	children = append(children, child1, child2)
	return rootDigest, children
}

func TestGetTree(t *testing.T) {
	testGetTree(t, true /* = withCaching */)
	testGetTree(t, false /* = withCaching */)
}

func testGetTree(t *testing.T, withCaching bool) {
	flags.Set(t, "cache_proxy.enable_get_tree_caching", withCaching)
	ctx := testContext()
	conn, unaryRequests, streamRequests := runRemoteCASS(ctx, testenv.GetTestEnv(t), t)
	casClient := repb.NewContentAddressableStorageClient(conn)
	bsClient := bspb.NewByteStreamClient(conn)
	proxyEnv := testenv.GetTestEnv(t)
	proxyConn := runCASProxy(ctx, conn, proxyEnv, t)
	casProxy := repb.NewContentAddressableStorageClient(proxyConn)
	bsProxy := bspb.NewByteStreamClient(proxyConn)

	// Full tree written to the remote.
	rootDigest, files := makeTree(ctx, bsClient, t)
	treeFiles := cas.ReadTree(ctx, t, casClient, "", rootDigest)
	require.ElementsMatch(t, files, treeFiles)
	unaryRequests.Store(0)
	streamRequests.Store(0)
	treeFiles = cas.ReadTree(ctx, t, casProxy, "", rootDigest)
	require.ElementsMatch(t, files, treeFiles)
	if withCaching {
		// The tree has 4 levels, so expect 4 unary requests.
		require.Equal(t, int32(4), unaryRequests.Load())
		require.Equal(t, int32(0), streamRequests.Load())
	} else {
		require.Equal(t, int32(0), unaryRequests.Load())
		require.Equal(t, int32(1), streamRequests.Load())
	}
	unaryRequests.Store(0)
	streamRequests.Store(0)
	treeFiles = cas.ReadTree(ctx, t, casProxy, "", rootDigest)
	require.ElementsMatch(t, files, treeFiles)
	require.Equal(t, int32(0), unaryRequests.Load())
	if withCaching {
		require.Equal(t, int32(0), streamRequests.Load())
	} else {
		require.Equal(t, int32(1), streamRequests.Load())
	}

	// Full tree written to the proxy.
	rootDigest, files = makeTree(ctx, bsProxy, t)
	treeFiles = cas.ReadTree(ctx, t, casClient, "", rootDigest)
	require.ElementsMatch(t, files, treeFiles)
	unaryRequests.Store(0)
	streamRequests.Store(0)
	treeFiles = cas.ReadTree(ctx, t, casProxy, "", rootDigest)
	require.ElementsMatch(t, files, treeFiles)
	require.Equal(t, int32(0), unaryRequests.Load())
	if withCaching {
		require.Equal(t, int32(0), streamRequests.Load())
	} else {
		require.Equal(t, int32(1), streamRequests.Load())
	}

	// Write two subtrees to the proxy and a root node to the remote.
	firstTreeRoot, firstTreeFiles := makeTree(ctx, bsProxy, t)
	secondTreeRoot, secondTreeFiles := makeTree(ctx, bsProxy, t)
	root := &repb.Directory{
		Directories: []*repb.DirectoryNode{
			&repb.DirectoryNode{
				Name:   "first",
				Digest: firstTreeRoot,
			},
			&repb.DirectoryNode{
				Name:   "second",
				Digest: secondTreeRoot,
			},
		},
	}
	rootDigest, err := cachetools.UploadProto(ctx, bsClient, "", repb.DigestFunction_SHA256, root)
	files = []string{"first", "second"}
	files = append(files, firstTreeFiles...)
	files = append(files, secondTreeFiles...)
	require.NoError(t, err)
	treeFiles = cas.ReadTree(ctx, t, casClient, "", rootDigest)
	require.ElementsMatch(t, files, treeFiles)
	unaryRequests.Store(0)
	streamRequests.Store(0)
	treeFiles = cas.ReadTree(ctx, t, casProxy, "", rootDigest)
	require.ElementsMatch(t, files, treeFiles)
	if withCaching {
		// Only the root note should be read from the remote.
		require.Equal(t, int32(1), unaryRequests.Load())
		require.Equal(t, int32(0), streamRequests.Load())
	} else {
		require.Equal(t, int32(0), unaryRequests.Load())
		require.Equal(t, int32(1), streamRequests.Load())
	}

	// Write two subtrees to the remote and a root node to the proxy.
	firstTreeRoot, firstTreeFiles = makeTree(ctx, bsClient, t)
	secondTreeRoot, secondTreeFiles = makeTree(ctx, bsClient, t)
	root = &repb.Directory{
		Directories: []*repb.DirectoryNode{
			&repb.DirectoryNode{
				Name:   "first",
				Digest: firstTreeRoot,
			},
			&repb.DirectoryNode{
				Name:   "second",
				Digest: secondTreeRoot,
			},
		},
	}
	rootDigest, err = cachetools.UploadProto(ctx, bsProxy, "", repb.DigestFunction_SHA256, root)
	files = []string{"first", "second"}
	files = append(files, firstTreeFiles...)
	files = append(files, secondTreeFiles...)
	require.NoError(t, err)
	treeFiles = cas.ReadTree(ctx, t, casClient, "", rootDigest)
	require.ElementsMatch(t, files, treeFiles)
	unaryRequests.Store(0)
	streamRequests.Store(0)
	treeFiles = cas.ReadTree(ctx, t, casProxy, "", rootDigest)
	require.ElementsMatch(t, files, treeFiles)
	if withCaching {
		// The subtrees but not root should be read from the remote.
		require.Equal(t, int32(4), unaryRequests.Load())
		require.Equal(t, int32(0), streamRequests.Load())
	} else {
		require.Equal(t, int32(0), unaryRequests.Load())
		require.Equal(t, int32(1), streamRequests.Load())
	}
}

// gatedCache blocks reads while a gate is installed, so tests can hold a
// shadow walk open. Only reads with a deadline are held: shadow walks have one,
// and requests from the test client don't.
type gatedCache struct {
	interfaces.Cache
	gate atomic.Pointer[chan struct{}]
}

func (c *gatedCache) wait(ctx context.Context) error {
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		return ctx.Err()
	}
	if g := c.gate.Load(); g != nil {
		<-*g
	}
	return ctx.Err()
}

func (c *gatedCache) Get(ctx context.Context, r *rspb.ResourceName) ([]byte, error) {
	if err := c.wait(ctx); err != nil {
		return nil, err
	}
	return c.Cache.Get(ctx, r)
}

func (c *gatedCache) GetMulti(ctx context.Context, rs []*rspb.ResourceName) (map[*repb.Digest][]byte, error) {
	if err := c.wait(ctx); err != nil {
		return nil, err
	}
	return c.Cache.GetMulti(ctx, rs)
}

type shadowTest struct {
	ctx        context.Context
	remoteBS   bspb.ByteStreamClient
	proxyBS    bspb.ByteStreamClient
	proxyCAS   repb.ContentAddressableStorageClient
	remoteCAS  repb.ContentAddressableStorageClient
	cache      *gatedCache
	shadowDone chan struct{}
}

func newShadowTest(t *testing.T, mode string, sampleRate float64, encrypted bool) *shadowTest {
	flags.Set(t, "cache_proxy.get_tree_mode", mode)
	flags.Set(t, "cache_proxy.get_tree_shadow_sample_rate", sampleRate)
	ctx := testContext()
	conn, _, _ := runRemoteCASS(ctx, testenv.GetTestEnv(t), t)
	proxyEnv := testenv.GetTestEnv(t)
	cache := &gatedCache{Cache: proxyEnv.GetCache()}
	proxyEnv.SetCache(cache)
	users := testauth.TestUsers("US1", "GR1")
	users["US1"].(*testauth.TestUser).CacheEncryptionEnabled = encrypted
	proxyEnv.SetAuthenticator(testauth.NewTestAuthenticator(t, users))
	st := &shadowTest{
		ctx:        metadata.AppendToOutgoingContext(ctx, authutil.APIKeyHeader, "US1"),
		cache:      cache,
		shadowDone: make(chan struct{}, 16),
	}
	proxyConn := runCASProxyWithShadowHook(ctx, conn, proxyEnv, t, func() { st.shadowDone <- struct{}{} })
	st.remoteBS = bspb.NewByteStreamClient(conn)
	st.remoteCAS = repb.NewContentAddressableStorageClient(conn)
	st.proxyBS = bspb.NewByteStreamClient(proxyConn)
	st.proxyCAS = repb.NewContentAddressableStorageClient(proxyConn)
	return st
}

func (st *shadowTest) waitForShadow(t *testing.T) {
	select {
	case <-st.shadowDone:
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for the shadow walk to finish")
	}
}

// holdShadowWalks blocks local cache reads until the test ends, so a shadow
// walk that wrongly starts stays in flight.
func (st *shadowTest) holdShadowWalks(t *testing.T) {
	gate := make(chan struct{})
	var closeGate sync.Once
	t.Cleanup(func() { closeGate.Do(func() { close(gate) }) })
	st.cache.gate.Store(&gate)
}

func shadowWalksInFlight() float64 {
	return testutil.ToFloat64(metrics.ProxyGetTreeShadowWalksInFlight)
}

// expectNoShadow reads the tree and checks that no shadow walk was started.
// The gauge is incremented before the request is forwarded, and a started walk
// is held by the gate, so it would still be counted when ReadTree returns.
func (st *shadowTest) expectNoShadow(t *testing.T, root *repb.Digest, files []string) {
	st.holdShadowWalks(t)
	before := shadowWalksInFlight()
	require.ElementsMatch(t, files, cas.ReadTree(st.ctx, t, st.proxyCAS, "", root))
	require.Equal(t, before, shadowWalksInFlight())
}

func shadowOutcomeCount(outcome string) float64 {
	return testutil.ToFloat64(metrics.ProxyGetTreeShadowOutcomes.WithLabelValues(outcome))
}

func shadowOutcomeTotal() float64 {
	total := 0.0
	for _, o := range []string{"would_serve", "missing_root", "missing_below_root", "other_error", "timeout"} {
		total += shadowOutcomeCount(o)
	}
	return total
}

func TestGetTreeShadow(t *testing.T) {
	// A tree with the root and a subtree on the proxy, and another subtree
	// only on the remote.
	makeSplitTree := func(st *shadowTest) (*repb.Digest, []string) {
		first, firstFiles := makeTree(st.ctx, st.proxyBS, t)
		second, secondFiles := makeTree(st.ctx, st.remoteBS, t)
		root := &repb.Directory{Directories: []*repb.DirectoryNode{
			{Name: "first", Digest: first},
			{Name: "second", Digest: second},
		}}
		rootDigest, err := cachetools.UploadProto(st.ctx, st.proxyBS, "", repb.DigestFunction_SHA256, root)
		require.NoError(t, err)
		files := append([]string{"first", "second"}, firstFiles...)
		return rootDigest, append(files, secondFiles...)
	}

	tests := []struct {
		name    string
		outcome string
		setup   func(t *testing.T, st *shadowTest) (*repb.Digest, []string)
	}{
		{
			name:    "all local",
			outcome: "would_serve",
			setup: func(t *testing.T, st *shadowTest) (*repb.Digest, []string) {
				return makeTree(st.ctx, st.proxyBS, t)
			},
		},
		{
			name:    "missing root",
			outcome: "missing_root",
			setup: func(t *testing.T, st *shadowTest) (*repb.Digest, []string) {
				return makeTree(st.ctx, st.remoteBS, t)
			},
		},
		{
			name:    "missing below root",
			outcome: "missing_below_root",
			setup: func(t *testing.T, st *shadowTest) (*repb.Digest, []string) {
				return makeSplitTree(st)
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st := newShadowTest(t, "shadow", 1, false)
			root, files := tc.setup(t, st)
			before := shadowOutcomeCount(tc.outcome)
			bytesBefore := testutil.ToFloat64(metrics.ProxyGetTreeShadowForwardedBytes.WithLabelValues(tc.outcome))

			require.ElementsMatch(t, files, cas.ReadTree(st.ctx, t, st.proxyCAS, "", root))
			st.waitForShadow(t)

			require.Equal(t, before+1, shadowOutcomeCount(tc.outcome))
			require.Greater(t, testutil.ToFloat64(metrics.ProxyGetTreeShadowForwardedBytes.WithLabelValues(tc.outcome)), bytesBefore)
		})
	}

	t.Run("all local records the directory count", func(t *testing.T) {
		st := newShadowTest(t, "shadow", 1, false)
		root, _ := makeTree(st.ctx, st.proxyBS, t)
		sampleSum := func() float64 {
			m := &dto.Metric{}
			h := metrics.ProxyGetTreeShadowLocalDirectories.WithLabelValues("would_serve").(prometheus.Metric)
			require.NoError(t, h.Write(m))
			return m.GetHistogram().GetSampleSum()
		}
		before := sampleSum()
		durationCount := func(h *prometheus.HistogramVec) uint64 {
			m := &dto.Metric{}
			require.NoError(t, h.WithLabelValues("would_serve").(prometheus.Metric).Write(m))
			return m.GetHistogram().GetSampleCount()
		}
		localBefore := durationCount(metrics.ProxyGetTreeShadowLocalDurationUsec)
		forwardBefore := durationCount(metrics.ProxyGetTreeShadowForwardDurationUsec)

		stream, err := st.proxyCAS.GetTree(st.ctx, &repb.GetTreeRequest{RootDigest: root, DigestFunction: repb.DigestFunction_SHA256})
		require.NoError(t, err)
		directories := 0
		for {
			rsp, err := stream.Recv()
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			directories += len(rsp.GetDirectories())
		}
		st.waitForShadow(t)

		require.Greater(t, directories, 0)
		require.Equal(t, float64(directories), sampleSum()-before)
		require.Equal(t, localBefore+1, durationCount(metrics.ProxyGetTreeShadowLocalDurationUsec))
		require.Equal(t, forwardBefore+1, durationCount(metrics.ProxyGetTreeShadowForwardDurationUsec))
	})

	t.Run("sample rate 0", func(t *testing.T) {
		st := newShadowTest(t, "shadow", 0, false)
		root, files := makeTree(st.ctx, st.proxyBS, t)
		st.expectNoShadow(t, root, files)
	})

	t.Run("mode off", func(t *testing.T) {
		st := newShadowTest(t, "off", 1, false)
		root, files := makeTree(st.ctx, st.proxyBS, t)
		st.expectNoShadow(t, root, files)
	})

	t.Run("shadow walk survives request completion", func(t *testing.T) {
		st := newShadowTest(t, "shadow", 1, false)
		root, files := makeTree(st.ctx, st.proxyBS, t)
		before := shadowOutcomeCount("would_serve")

		// Deterministic: grpc-go cancels the server stream's context
		// (http2Server.finishStream calls s.cancel()) before queuing trailers,
		// so ReadTree returns only after the handler's context is canceled.
		gate := make(chan struct{})
		var closeGate sync.Once
		release := func() { closeGate.Do(func() { close(gate) }) }
		t.Cleanup(release)
		st.cache.gate.Store(&gate)
		require.ElementsMatch(t, files, cas.ReadTree(st.ctx, t, st.proxyCAS, "", root))
		release()
		st.waitForShadow(t)

		require.Equal(t, before+1, shadowOutcomeCount("would_serve"))
	})

	t.Run("in-flight gauge covers the walk's lifetime", func(t *testing.T) {
		st := newShadowTest(t, "shadow", 1, false)
		root, files := makeTree(st.ctx, st.proxyBS, t)
		inFlight := func() float64 { return testutil.ToFloat64(metrics.ProxyGetTreeShadowWalksInFlight) }
		before := inFlight()

		gate := make(chan struct{})
		var closeGate sync.Once
		release := func() { closeGate.Do(func() { close(gate) }) }
		t.Cleanup(release)
		st.cache.gate.Store(&gate)
		require.ElementsMatch(t, files, cas.ReadTree(st.ctx, t, st.proxyCAS, "", root))
		require.Equal(t, before+1, inFlight())

		release()
		st.waitForShadow(t)
		require.Equal(t, before, inFlight())
	})

	t.Run("encrypted group without proxy encryption support", func(t *testing.T) {
		st := newShadowTest(t, "shadow", 1, true)
		root, files := makeTree(st.ctx, st.proxyBS, t)
		st.expectNoShadow(t, root, files)
	})

	t.Run("get tree caching enabled", func(t *testing.T) {
		flags.Set(t, "cache_proxy.enable_get_tree_caching", true)
		st := newShadowTest(t, "shadow", 1, false)
		root, files := makeTree(st.ctx, st.proxyBS, t)
		st.expectNoShadow(t, root, files)
	})
}

func BenchmarkFindMissingBlobs(b *testing.B) {
	ctx := testContext()
	conn, _, _ := runRemoteCASS(ctx, testenv.GetTestEnv(b), b)
	proxyEnv := testenv.GetTestEnv(b)
	clock := clockwork.NewFakeClock()
	proxyEnv.SetClock(clock)
	proxyEnv.SetContentAddressableStorageClient(repb.NewContentAddressableStorageClient(conn))
	require.NoError(b, atime_updater.Register(proxyEnv))
	proxyConn := runCASProxy(ctx, conn, proxyEnv, b)
	proxy := repb.NewContentAddressableStorageClient(proxyConn)

	fooDigestProto := digestProto(fooDigest, 3)
	foofDigestProto := digestProto(foofDigest, 4)
	barDigestProto := digestProto(barDigest, 3)
	barrDigestProto := digestProto(barrDigest, 4)
	barrrDigestProto := digestProto(barrrDigest, 5)
	bazDigestProto := digestProto(bazDigest, 3)
	quxDigestProto := digestProto(quxDigest, 3)
	update(ctx, proxy, map[*repb.Digest]string{
		fooDigestProto: "foo",
		barDigestProto: "bar",
		bazDigestProto: "baz",
		quxDigestProto: "qux",
	}, b)
	req := findMissingBlobsRequest([]*repb.Digest{
		fooDigestProto,
		foofDigestProto,
		barDigestProto,
		barrDigestProto,
		barrrDigestProto,
		bazDigestProto,
		quxDigestProto,
	})

	expected := []*repb.Digest{
		foofDigestProto,
		barrDigestProto,
		barrrDigestProto,
	}

	b.ReportAllocs()

	for b.Loop() {
		resp, err := proxy.FindMissingBlobs(ctx, req)
		require.NoError(b, err)
		require.ElementsMatch(b, expected, resp.GetMissingBlobDigests())
	}
}

func BenchmarkBatchReadBlobs(b *testing.B) {
	ctx := testContext()
	conn, _, _ := runRemoteCASS(ctx, testenv.GetTestEnv(b), b)
	proxyEnv := testenv.GetTestEnv(b)
	clock := clockwork.NewFakeClock()
	proxyEnv.SetClock(clock)
	proxyEnv.SetContentAddressableStorageClient(repb.NewContentAddressableStorageClient(conn))
	require.NoError(b, atime_updater.Register(proxyEnv))
	proxyConn := runCASProxy(ctx, conn, proxyEnv, b)
	proxy := repb.NewContentAddressableStorageClient(proxyConn)

	fooDigestProto := digestProto(fooDigest, 3)
	foofDigestProto := digestProto(foofDigest, 4)
	barDigestProto := digestProto(barDigest, 3)
	barrDigestProto := digestProto(barrDigest, 4)
	barrrDigestProto := digestProto(barrrDigest, 5)
	bazDigestProto := digestProto(bazDigest, 3)
	quxDigestProto := digestProto(quxDigest, 3)
	blobs := map[*repb.Digest]string{
		fooDigestProto:   "foo",
		foofDigestProto:  "foof",
		barDigestProto:   "bar",
		barrDigestProto:  "barr",
		barrrDigestProto: "barrr",
		bazDigestProto:   "baz",
		quxDigestProto:   "qux",
	}

	update(ctx, proxy, blobs, b)
	req := readBlobsRequest(slices.Collect(maps.Keys(blobs)))

	b.ReportAllocs()

	for b.Loop() {
		resp, err := proxy.BatchReadBlobs(ctx, req)
		require.NoError(b, err)
		require.Equal(b, len(blobs), len(resp.GetResponses()))
	}
}

func BenchmarkBatchUpdateBlobs(b *testing.B) {
	ctx := testContext()
	conn, _, _ := runRemoteCASS(ctx, testenv.GetTestEnv(b), b)
	proxyEnv := testenv.GetTestEnv(b)
	clock := clockwork.NewFakeClock()
	proxyEnv.SetClock(clock)
	proxyEnv.SetContentAddressableStorageClient(repb.NewContentAddressableStorageClient(conn))
	require.NoError(b, atime_updater.Register(proxyEnv))
	proxyConn := runCASProxy(ctx, conn, proxyEnv, b)
	proxy := repb.NewContentAddressableStorageClient(proxyConn)

	fooDigestProto := digestProto(fooDigest, 3)
	foofDigestProto := digestProto(foofDigest, 4)
	barDigestProto := digestProto(barDigest, 3)
	barrDigestProto := digestProto(barrDigest, 4)
	barrrDigestProto := digestProto(barrrDigest, 5)
	bazDigestProto := digestProto(bazDigest, 3)
	quxDigestProto := digestProto(quxDigest, 3)
	blobs := map[*repb.Digest]string{
		fooDigestProto:   "foo",
		foofDigestProto:  "foof",
		barDigestProto:   "bar",
		barrDigestProto:  "barr",
		barrrDigestProto: "barrr",
		bazDigestProto:   "baz",
		quxDigestProto:   "qux",
	}

	i := 0
	req := updateBlobsRequest(blobs)

	b.ReportAllocs()

	for b.Loop() {
		req.InstanceName = fmt.Sprintf("%d", i)
		resp, err := proxy.BatchUpdateBlobs(ctx, req)
		require.NoError(b, err)
		require.Equal(b, len(blobs), len(resp.Responses))
		for i := 0; i < len(blobs); i++ {
			require.Equal(b, int32(codes.OK), resp.Responses[i].Status.Code)
		}
		i++
	}
}

func TestSpliceBlob(t *testing.T) {
	ctx := testContext()
	remoteEnv := testenv.GetTestEnv(t)
	conn, requestCount, _ := runRemoteCASS(ctx, remoteEnv, t)
	proxyEnv := testenv.GetTestEnv(t)
	proxyConn := runCASProxy(ctx, conn, proxyEnv, t)
	proxy := repb.NewContentAddressableStorageClient(proxyConn)

	chunk1 := []byte("chunk1data")
	chunk2 := []byte("chunk2data")
	chunk1Digest, err := digest.Compute(bytes.NewReader(chunk1), repb.DigestFunction_SHA256)
	require.NoError(t, err)
	chunk2Digest, err := digest.Compute(bytes.NewReader(chunk2), repb.DigestFunction_SHA256)
	require.NoError(t, err)

	update(ctx, proxy, map[*repb.Digest]string{
		chunk1Digest: string(chunk1),
		chunk2Digest: string(chunk2),
	}, t)

	blobData := append(chunk1, chunk2...)
	blobDigest, err := digest.Compute(bytes.NewReader(blobData), repb.DigestFunction_SHA256)
	require.NoError(t, err)

	requestCount.Store(0)
	spliceReq := &repb.SpliceBlobRequest{
		BlobDigest:     blobDigest,
		ChunkDigests:   []*repb.Digest{chunk1Digest, chunk2Digest},
		DigestFunction: repb.DigestFunction_SHA256,
	}
	spliceResp, err := proxy.SpliceBlob(ctx, spliceReq)
	require.NoError(t, err)
	require.Equal(t, blobDigest.Hash, spliceResp.BlobDigest.Hash)
	require.Equal(t, int32(1), requestCount.Load())
}

func TestSplitBlob(t *testing.T) {
	ctx := testContext()
	remoteEnv := testenv.GetTestEnv(t)
	conn, _, _ := runRemoteCASS(ctx, remoteEnv, t)
	proxyEnv := testenv.GetTestEnv(t)
	proxyConn := runCASProxy(ctx, conn, proxyEnv, t)
	proxy := repb.NewContentAddressableStorageClient(proxyConn)
	remote := repb.NewContentAddressableStorageClient(conn)

	chunk1 := []byte("chunk1")
	chunk2 := []byte("chunk2")
	chunk1Digest, err := digest.Compute(bytes.NewReader(chunk1), repb.DigestFunction_SHA256)
	require.NoError(t, err)
	chunk2Digest, err := digest.Compute(bytes.NewReader(chunk2), repb.DigestFunction_SHA256)
	require.NoError(t, err)

	update(ctx, remote, map[*repb.Digest]string{
		chunk1Digest: string(chunk1),
		chunk2Digest: string(chunk2),
	}, t)

	blobData := append(chunk1, chunk2...)
	blobDigest, err := digest.Compute(bytes.NewReader(blobData), repb.DigestFunction_SHA256)
	require.NoError(t, err)

	_, err = remote.SpliceBlob(ctx, &repb.SpliceBlobRequest{
		BlobDigest:     blobDigest,
		ChunkDigests:   []*repb.Digest{chunk1Digest, chunk2Digest},
		DigestFunction: repb.DigestFunction_SHA256,
	})
	require.NoError(t, err)

	splitResp, err := proxy.SplitBlob(ctx, &repb.SplitBlobRequest{
		BlobDigest:     blobDigest,
		DigestFunction: repb.DigestFunction_SHA256,
	})
	require.NoError(t, err)
	require.Equal(t, 2, len(splitResp.ChunkDigests))
	require.Equal(t, chunk1Digest.Hash, splitResp.ChunkDigests[0].Hash)
	require.Equal(t, chunk2Digest.Hash, splitResp.ChunkDigests[1].Hash)
}

func TestChunkMappingRPCsForwarded(t *testing.T) {
	ctx := testContext()
	conn, _, streamRequests := runRemoteCASS(ctx, testenv.GetTestEnv(t), t)
	proxyConn := runCASProxy(ctx, conn, testenv.GetTestEnv(t), t)
	proxy := repb.NewContentAddressableStorageClient(proxyConn)

	streamRequests.Store(0)
	getStream, err := proxy.GetChunkMapping(ctx, &repb.GetChunkMappingRequest{})
	require.NoError(t, err)
	_, err = getStream.Recv()
	require.Equal(t, codes.Unimplemented, status.Code(err))
	require.Equal(t, int32(1), streamRequests.Load())

	registerStream, err := proxy.RegisterChunkMapping(ctx)
	require.NoError(t, err)
	_ = registerStream.Send(&repb.RegisterChunkMappingRequest{})
	_, err = registerStream.CloseAndRecv()
	require.Equal(t, codes.Unimplemented, status.Code(err))
	require.Equal(t, int32(2), streamRequests.Load())
}

func BenchmarkGetTree(b *testing.B) {
	flags.Set(b, "cache_proxy.enable_get_tree_caching", true)

	ctx := testContext()
	conn, unaryRequests, streamRequests := runRemoteCASS(ctx, testenv.GetTestEnv(b), b)
	proxyEnv := testenv.GetTestEnv(b)
	proxyConn := runCASProxy(ctx, conn, proxyEnv, b)
	casProxy := repb.NewContentAddressableStorageClient(proxyConn)
	bsProxy := bspb.NewByteStreamClient(proxyConn)

	// Generate a static tree to reduce benchmark variability.
	fileDigests := map[string]*repb.Digest{}
	data := []string{"a", "b", "c", "d", "e", "f", "g", "h"}
	for _, datum := range data {
		d, err := cachetools.UploadBlob(ctx, bsProxy, "", repb.DigestFunction_SHA256, bytes.NewReader([]byte(strings.Repeat(datum, 100))))
		require.NoError(b, err)
		fileDigests[datum] = d
	}

	subdirAB := &repb.Directory{
		Files: []*repb.FileNode{
			&repb.FileNode{Name: "a", Digest: fileDigests["a"]},
			&repb.FileNode{Name: "b", Digest: fileDigests["b"]},
		},
	}
	subdirCD := &repb.Directory{
		Files: []*repb.FileNode{
			&repb.FileNode{Name: "c", Digest: fileDigests["c"]},
			&repb.FileNode{Name: "d", Digest: fileDigests["d"]},
		},
	}
	subdirEF := &repb.Directory{
		Files: []*repb.FileNode{
			&repb.FileNode{Name: "e", Digest: fileDigests["e"]},
			&repb.FileNode{Name: "f", Digest: fileDigests["f"]},
		},
	}
	subdirGH := &repb.Directory{
		Files: []*repb.FileNode{
			&repb.FileNode{Name: "g", Digest: fileDigests["g"]},
			&repb.FileNode{Name: "h", Digest: fileDigests["h"]},
		},
	}
	abDigest, err := cachetools.UploadProto(ctx, bsProxy, "", repb.DigestFunction_SHA256, subdirAB)
	require.NoError(b, err)
	cdDigest, err := cachetools.UploadProto(ctx, bsProxy, "", repb.DigestFunction_SHA256, subdirCD)
	require.NoError(b, err)
	efDigest, err := cachetools.UploadProto(ctx, bsProxy, "", repb.DigestFunction_SHA256, subdirEF)
	require.NoError(b, err)
	ghDigest, err := cachetools.UploadProto(ctx, bsProxy, "", repb.DigestFunction_SHA256, subdirGH)
	require.NoError(b, err)

	subdirABCD := &repb.Directory{
		Directories: []*repb.DirectoryNode{
			&repb.DirectoryNode{Name: "ab", Digest: abDigest},
			&repb.DirectoryNode{Name: "cd", Digest: cdDigest},
		},
	}
	subdirEFGH := &repb.Directory{
		Directories: []*repb.DirectoryNode{
			&repb.DirectoryNode{Name: "ef", Digest: efDigest},
			&repb.DirectoryNode{Name: "gh", Digest: ghDigest},
		},
	}
	abcdDigest, err := cachetools.UploadProto(ctx, bsProxy, "", repb.DigestFunction_SHA256, subdirABCD)
	require.NoError(b, err)
	efghDigest, err := cachetools.UploadProto(ctx, bsProxy, "", repb.DigestFunction_SHA256, subdirEFGH)
	require.NoError(b, err)

	root := &repb.Directory{
		Directories: []*repb.DirectoryNode{
			&repb.DirectoryNode{Name: "abcd", Digest: abcdDigest},
			&repb.DirectoryNode{Name: "efgh", Digest: efghDigest},
		},
	}
	rootDigest, err := cachetools.UploadProto(ctx, bsProxy, "", repb.DigestFunction_SHA256, root)
	require.NoError(b, err)

	files := []string{"a", "b", "c", "d", "e", "f", "g", "h", "ab", "cd", "ef", "gh", "abcd", "efgh"}

	// Warm up tree cache
	treeFiles := cas.ReadTree(ctx, b, casProxy, "", rootDigest)
	require.ElementsMatch(b, files, treeFiles)
	unaryRequests.Store(0)
	streamRequests.Store(0)

	b.ReportAllocs()

	for b.Loop() {
		treeFiles := cas.ReadTree(ctx, b, casProxy, "", rootDigest)
		require.ElementsMatch(b, files, treeFiles)
		require.Equal(b, int32(0), unaryRequests.Load())
		require.Equal(b, int32(0), streamRequests.Load())
	}

}

func TestFindMissingBlobs_QuorumBypassesPresenceCache(t *testing.T) {
	flags.Set(t, "cache_proxy.find_missing_blobs_cache_ttl", 30*time.Second)
	ctx := testContext()
	conn, requestCount, _ := runRemoteCASS(ctx, testenv.GetTestEnv(t), t)
	proxyEnv := testenv.GetTestEnv(t)
	proxyEnv.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))
	proxyEnv.SetContentAddressableStorageClient(repb.NewContentAddressableStorageClient(conn))
	require.NoError(t, atime_updater.Register(proxyEnv))
	proxy := repb.NewContentAddressableStorageClient(runCASProxy(ctx, conn, proxyEnv, t))
	ctx = metadata.AppendToOutgoingContext(ctx, authutil.APIKeyHeader, "US1")
	d := digestProto(barDigest, 3)
	update(ctx, proxy, map[*repb.Digest]string{d: "bar"}, t)
	requestCount.Store(0)
	findMissing(ctx, proxy, []*repb.Digest{d}, nil, t)
	findMissing(ctx, proxy, []*repb.Digest{d}, nil, t)
	require.Equal(t, int32(1), requestCount.Load())
	// A cached presence result cannot establish or refresh replica quorum.
	for i := int32(2); i <= 4; i++ {
		findMissing(findmissing.WithQuorum(ctx), proxy, []*repb.Digest{d}, nil, t)
		require.Equal(t, i, requestCount.Load())
	}
}
