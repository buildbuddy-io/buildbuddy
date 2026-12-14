package content_addressable_storage_server_proxy

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_crypter"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/proxy_util"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	remote_cache_config "github.com/buildbuddy-io/buildbuddy/server/remote_cache/config"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/cdc"
	"github.com/buildbuddy-io/buildbuddy/server/util/expflag"
	"github.com/buildbuddy-io/buildbuddy/server/util/findmissing"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/lru"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/tracing"
	"github.com/prometheus/client_golang/prometheus"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	gstatus "google.golang.org/grpc/status"

	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
)

var (
	enableGetTreeCaching             = flag.Bool("cache_proxy.enable_get_tree_caching", false, "If true, the Cache Proxy attempts to serve GetTree requests out of the local cache. If false, GetTree requests are always proxied to the remote, authoritative cache.")
	findMissingBlobsCacheTTL         = flag.Duration("cache_proxy.find_missing_blobs_cache_ttl", 0, "If greater than 0, the proxy caches digests reported by the backing cache as 'present' locally for FindMissingBlobs requests for this long.")
	findMissingBlobsCacheSizeEntries = flag.Int64("cache_proxy.find_missing_blobs_cache_size_entries", 500*1000, "The number of digests to hold in each in-memory FindMissingBlobs digest cache. Only used if cache_proxy.find_missing_blobs_cache_ttl is greater than 0.")

	getTreeMode             = expflag.String("cache_proxy.get_tree_mode", "off", "How the Cache Proxy handles GetTree requests when cache_proxy.enable_get_tree_caching is false. 'off': forward to the remote cache. 'shadow': forward to the remote cache, and also walk a sampled fraction of requests over the local cache in the background, recording metrics without serving the result.")
	getTreeShadowSampleRate = expflag.Float64("cache_proxy.get_tree_shadow_sample_rate", 0, "The fraction of GetTree requests, between 0 and 1, to shadow-walk locally when cache_proxy.get_tree_mode is 'shadow'.")

	bypassFindMissingCache = expflag.Bool("cache_proxy.bypass_find_missing_cache", false, "If true, forward FindMissingBlobs requests to the remote cache without consulting the in-memory digest caches enabled by cache_proxy.find_missing_blobs_cache_ttl.")
)

const (
	maxConcurrentGetTreeShadowWalks = 16
	getTreeShadowWalkTimeout        = 60 * time.Second
)

type CASServerProxy struct {
	supportsEncryption bool
	authenticator      interfaces.Authenticator
	local              repb.ContentAddressableStorageServer
	remote             repb.ContentAddressableStorageClient
	localCache         interfaces.Cache

	getTreeShadowWalks chan struct{}
	getTreeShadowDone  func()

	// Local, in-memory caches for digests served in response to FindMissingBlobs
	// requests. It would be better if this could be in the backing "local"
	// cache, but that poses two problems:
	// 1. How can we control the TTL of those caches and ensure that the remote
	//    (authoritative) cache serves these requests every so often to update
	//    blob access times.
	// 2. We don't have a mechanism through which we can tell the local cache
	//    "this digest exists, even if we don't have it" which we need for the
	//    remote-return path (local cache didn't have the digest, remote cache
	//    did).
	// TODO(go/b/7780): fix those issues.
	findMissingBlobsCache             lru.LRU[struct{}]
	findMissingChunksCache            lru.LRU[struct{}]
	findMissingCacheCountersByChunked map[bool]findMissingCacheCounters
}

type findMissingCacheCounters struct {
	blobCacheHits  prometheus.Counter
	chunkCacheHits prometheus.Counter
	misses         prometheus.Counter
	uncacheable    prometheus.Counter
}

// SetGetTreeShadowDoneHook sets a function that is called each time a GetTree
// shadow walk's metrics have been recorded. For tests.
func (s *CASServerProxy) SetGetTreeShadowDoneHook(done func()) {
	s.getTreeShadowDone = done
}

func Register(env *real_environment.RealEnv) error {
	casServer, err := New(env)
	if err != nil {
		return status.InternalErrorf("Error initializing ContentAddressableStorageServerProxy: %s", err)
	}
	env.SetCASServer(casServer)
	return nil
}

func New(env environment.Env) (*CASServerProxy, error) {
	authenticator := env.GetAuthenticator()
	if authenticator == nil {
		return nil, fmt.Errorf("An Authenticator is required to enable the ContentAddressableStorageServerProxy")
	}
	local := env.GetLocalCASServer()
	if local == nil {
		return nil, fmt.Errorf("A local ContentAddressableStorageClient is required to enable the ContentAddressableStorageServerProxy")
	}
	remote := env.GetContentAddressableStorageClient()
	if remote == nil {
		return nil, fmt.Errorf("A remote ContentAddressableStorageClient is required to enable the ContentAddressableStorageServerProxy")
	}
	proxy := CASServerProxy{
		supportsEncryption: remote_crypter.SupportsEncryption(env),
		authenticator:      authenticator,
		local:              local,
		remote:             remote,
		localCache:         env.GetCache(),
		getTreeShadowWalks: make(chan struct{}, maxConcurrentGetTreeShadowWalks),
	}
	if *findMissingBlobsCacheTTL > 0 {
		newCache := func() (lru.LRU[struct{}], error) {
			return lru.New[struct{}](&lru.Config[struct{}]{
				MaxSize:    *findMissingBlobsCacheSizeEntries,
				SizeFn:     func(struct{}) int64 { return 1 },
				ThreadSafe: true,
				TTL:        *findMissingBlobsCacheTTL,
				Clock:      env.GetClock(),
			})
		}
		blobsCache, err := newCache()
		if err != nil {
			return nil, status.InvalidArgumentErrorf("Error initializing FindMissingBlobs blobs cache: %s", err)
		}
		chunksCache, err := newCache()
		if err != nil {
			return nil, status.InvalidArgumentErrorf("Error initializing FindMissingBlobs chunks cache: %s", err)
		}
		proxy.findMissingBlobsCache = blobsCache
		proxy.findMissingChunksCache = chunksCache
		proxy.findMissingCacheCountersByChunked = make(map[bool]findMissingCacheCounters, 2)
		for _, chunked := range []bool{false, true} {
			proxy.findMissingCacheCountersByChunked[chunked] = findMissingCacheCounters{
				blobCacheHits:  findMissingBlobsCacheLookups(metrics.HitStatusLabel, chunked, "blob_cache"),
				chunkCacheHits: findMissingBlobsCacheLookups(metrics.HitStatusLabel, chunked, "chunk_cache"),
				misses:         findMissingBlobsCacheLookups(metrics.MissStatusLabel, chunked, "remote"),
				uncacheable:    findMissingBlobsCacheLookups(metrics.UncacheableStatusLabel, chunked, "remote"),
			}
		}
	}
	return &proxy, nil
}

type cacheMetrics struct {
	digestsPerStatusAndCompressor map[string]map[string]int
	bytesPerStatusAndCompressor   map[string]map[string]int
}

func newCacheMetrics() *cacheMetrics {
	return &cacheMetrics{
		digestsPerStatusAndCompressor: map[string]map[string]int{
			metrics.HitStatusLabel:         map[string]int{},
			metrics.MissStatusLabel:        map[string]int{},
			metrics.UncacheableStatusLabel: map[string]int{},
		},
		bytesPerStatusAndCompressor: map[string]map[string]int{
			metrics.HitStatusLabel:         map[string]int{},
			metrics.MissStatusLabel:        map[string]int{},
			metrics.UncacheableStatusLabel: map[string]int{},
		},
	}
}

func (m *cacheMetrics) addUpdateMetrics(requests []*repb.BatchUpdateBlobsRequest_Request) *cacheMetrics {
	status := metrics.MissStatusLabel
	for _, request := range requests {
		compressor := compressorLabel(request.GetCompressor())
		m.digestsPerStatusAndCompressor[status][compressor]++
		m.bytesPerStatusAndCompressor[status][compressor] += len(request.Data)
	}
	return m
}

func (m *cacheMetrics) addReadMetrics(status string, responses []*repb.BatchReadBlobsResponse_Response) *cacheMetrics {
	for _, response := range responses {
		compressor := compressorLabel(response.GetCompressor())
		m.digestsPerStatusAndCompressor[status][compressor]++
		m.bytesPerStatusAndCompressor[status][compressor] += len(response.Data)
	}
	return m
}

func compressorLabel(compressor repb.Compressor_Value) string {
	switch compressor {
	case repb.Compressor_IDENTITY, repb.Compressor_ZSTD:
		return compressor.String()
	default:
		return "unknown"
	}
}

func (m *cacheMetrics) addGetTreeMetrics(digests, bytes int) *cacheMetrics {
	status := metrics.MissStatusLabel
	compressor := repb.Compressor_IDENTITY.String()
	m.digestsPerStatusAndCompressor[status][compressor] += digests
	m.bytesPerStatusAndCompressor[status][compressor] += bytes
	return m
}

func recordMetrics(op, status string, cm *cacheMetrics) {
	metrics.ContentAddressableStorageProxiedRequests.With(
		prometheus.Labels{
			metrics.CASOperation:       op,
			metrics.CacheHitMissStatus: status,
		}).Inc()
	for status, digestsPerCompressor := range cm.digestsPerStatusAndCompressor {
		for compressor, count := range digestsPerCompressor {
			metrics.ContentAddressableStorageProxiedDigests.With(
				prometheus.Labels{
					metrics.CASOperation:       op,
					metrics.CacheHitMissStatus: status,
					metrics.CompressionType:    compressor,
				}).Add(float64(count))
		}
	}
	for status, bytesPerCompressor := range cm.bytesPerStatusAndCompressor {
		for compressor, bytes := range bytesPerCompressor {
			metrics.ContentAddressableStorageProxiedBytes.With(
				prometheus.Labels{
					metrics.CASOperation:       op,
					metrics.CacheHitMissStatus: status,
					metrics.CompressionType:    compressor,
				}).Add(float64(bytes))
		}
	}
}

func (s *CASServerProxy) FindMissingBlobs(ctx context.Context, req *repb.FindMissingBlobsRequest) (*repb.FindMissingBlobsResponse, error) {
	if remote_cache_config.BlackholeAnonymousRequests() && authutil.IsAnonymousRequest(ctx, s.authenticator) {
		return s.local.FindMissingBlobs(ctx, req)
	}
	if proxy_util.SkipRemote(ctx) {
		return s.local.FindMissingBlobs(proxy_util.SetSkipRemoteAtimeUpdate(ctx), req)
	}

	ctx, spn := tracing.StartSpan(ctx)
	defer spn.End()
	tracing.AddStringAttributeToCurrentSpan(ctx, "requested-blobs", strconv.Itoa(len(req.BlobDigests)))

	if findmissing.RequiresQuorum(ctx) || s.findMissingBlobsCache == nil || bypassFindMissingCache.Get(ctx) {
		req.Purpose = repb.FindMissingBlobsRequest_CACHE_PROXY_CAS_PASSTHROUGH
		return s.remote.FindMissingBlobs(ctx, req)
	}

	// Construct all of the FindMissingBlobs cache keys upfront. We will need
	// all of them, some of them twice.
	user, err := s.authenticator.AuthenticatedUser(ctx)
	groupID := interfaces.AuthAnonymousUser
	if err == nil {
		groupID = user.GetGroupID()
	} else if !authutil.IsAnonymousUserError(err) {
		log.Warningf("Error authenticating user, skipping FindMissingBlobs cache: %v", err)
		req.Purpose = repb.FindMissingBlobsRequest_CACHE_PROXY_CAS_PASSTHROUGH
		return s.remote.FindMissingBlobs(ctx, req)
	}
	chunked := cdc.IsChunked(ctx)
	cacheKeys := make(map[digest.Key]string, len(req.GetBlobDigests()))
	for _, d := range req.GetBlobDigests() {
		cacheKeys[digest.NewKey(d)] = s.findMissingBlobsCacheKey(groupID, req, d)
	}

	// Consult the local FindMissingBlobs caches first to remove some digests.
	// All chunks can be a full blob, but not all full blobs can be chunks: a
	// full blob may exist on the remote only as a CDC manifest, with no raw
	// bytes stored under its digest, so blob entries cannot satisfy chunk
	// lookups.
	misses := make([]*repb.Digest, 0, len(req.GetBlobDigests()))
	blobCacheHits := 0
	chunkCacheHits := 0
	for _, d := range req.GetBlobDigests() {
		key := cacheKeys[digest.NewKey(d)]
		if !chunked && s.findMissingBlobsCache.Contains(key) {
			blobCacheHits++
			continue
		}
		if s.findMissingChunksCache.Contains(key) {
			chunkCacheHits++
			continue
		}
		misses = append(misses, d)
	}

	counters := s.findMissingCacheCountersByChunked[cdc.IsChunked(ctx)]
	counters.blobCacheHits.Add(float64(blobCacheHits))
	counters.chunkCacheHits.Add(float64(chunkCacheHits))

	// All digests were found in the FindMissingBlobs cache, return.
	if len(misses) == 0 {
		return &repb.FindMissingBlobsResponse{}, nil
	}

	remoteReq := &repb.FindMissingBlobsRequest{
		InstanceName:   req.GetInstanceName(),
		BlobDigests:    misses,
		DigestFunction: req.GetDigestFunction(),
		Purpose:        repb.FindMissingBlobsRequest_CACHE_PROXY_CAS_PASSTHROUGH,
	}
	rsp, err := s.remote.FindMissingBlobs(ctx, remoteReq)
	if err != nil {
		return rsp, err
	}

	// Cache the blobs the backing cache reported as present. We need to invert
	// the set because the remote reports what's missing, not what's present.
	missing := make(map[string]struct{}, len(rsp.GetMissingBlobDigests()))
	for _, d := range rsp.GetMissingBlobDigests() {
		missing[cacheKeys[digest.NewKey(d)]] = struct{}{}
	}
	presentRemotely := 0
	for _, d := range remoteReq.GetBlobDigests() {
		key := cacheKeys[digest.NewKey(d)]
		if _, ok := missing[key]; !ok {
			presentRemotely++
			if chunked {
				s.findMissingChunksCache.Add(key, struct{}{})
			} else {
				s.findMissingBlobsCache.Add(key, struct{}{})
			}
		}
	}
	counters.misses.Add(float64(presentRemotely))
	counters.uncacheable.Add(float64(len(remoteReq.GetBlobDigests()) - presentRemotely))
	return rsp, nil
}

func findMissingBlobsCacheLookups(status string, chunked bool, resultSource string) prometheus.Counter {
	return metrics.FindMissingBlobsCacheLookups.With(prometheus.Labels{
		metrics.CacheHitMissStatus:     status,
		metrics.ChunkedLabel:           strconv.FormatBool(chunked),
		metrics.CacheProxyResultSource: resultSource,
	})
}

func (s *CASServerProxy) findMissingBlobsCacheKey(groupID string, req *repb.FindMissingBlobsRequest, d *repb.Digest) string {
	return groupID + "/" + digest.NewCASResourceName(d, req.GetInstanceName(), req.GetDigestFunction()).DownloadString()
}

func (s *CASServerProxy) BatchUpdateBlobs(ctx context.Context, req *repb.BatchUpdateBlobsRequest) (*repb.BatchUpdateBlobsResponse, error) {
	if remote_cache_config.BlackholeAnonymousRequests() && authutil.IsAnonymousRequest(ctx, s.authenticator) {
		return s.local.BatchUpdateBlobs(ctx, req)
	}
	if proxy_util.SkipRemote(ctx) {
		return nil, status.UnimplementedError("Skip remote not implemented")
	}

	ctx, spn := tracing.StartSpan(ctx)
	defer spn.End()

	recordMetrics("BatchUpdateBlobs", metrics.MissStatusLabel, newCacheMetrics().addUpdateMetrics(req.Requests))

	if authutil.EncryptionEnabled(ctx, s.authenticator) && !s.supportsEncryption {
		return s.remote.BatchUpdateBlobs(ctx, req)
	}

	_, err := s.local.BatchUpdateBlobs(ctx, req)
	if err != nil {
		log.CtxWarningf(ctx, "Local BatchUpdateBlobs error: %s", err)
	}
	return s.remote.BatchUpdateBlobs(ctx, req)
}

func bytesInRequest(req *repb.BatchUpdateBlobsRequest) int {
	if req == nil {
		return 0
	}
	bytes := 0
	for _, req := range req.Requests {
		bytes += len(req.GetData())
	}
	return bytes
}

func bytesInResponse(resp *repb.BatchReadBlobsResponse) int {
	if resp == nil {
		return 0
	}
	bytes := 0
	for _, response := range resp.Responses {
		bytes += len(response.GetData())
	}
	return bytes
}

func (s *CASServerProxy) BatchReadBlobs(ctx context.Context, req *repb.BatchReadBlobsRequest) (*repb.BatchReadBlobsResponse, error) {
	if remote_cache_config.BlackholeAnonymousRequests() && authutil.IsAnonymousRequest(ctx, s.authenticator) {
		return s.local.BatchReadBlobs(ctx, req)
	}
	if proxy_util.SkipRemote(ctx) {
		return nil, status.UnimplementedError("Skip remote not implemented")
	}

	ctx, spn := tracing.StartSpan(ctx)
	defer spn.End()
	tracing.AddStringAttributeToCurrentSpan(ctx, "requested-blobs", strconv.Itoa(len(req.Digests)))

	// Store auth headers in context so they can be reused between the
	// atime_updater and the hit_tracker_client.
	ctx = authutil.ContextWithCachedAuthHeaders(ctx, s.authenticator)

	mergedResp := repb.BatchReadBlobsResponse{}
	mergedDigests := []*repb.Digest{}
	localResp := &repb.BatchReadBlobsResponse{}
	remoteOnly := authutil.EncryptionEnabled(ctx, s.authenticator) && !s.supportsEncryption
	if !remoteOnly {
		resp, err := s.local.BatchReadBlobs(ctx, req)
		if err != nil {
			recordMetrics(
				"BatchReadBlobs",
				metrics.MissStatusLabel,
				newCacheMetrics().addReadMetrics(metrics.MissStatusLabel, resp.GetResponses()))
			return s.batchReadBlobsRemote(ctx, req)
		}
		localResp = resp
	}
	for _, resp := range localResp.Responses {
		if resp.Status.Code == int32(codes.OK) {
			mergedResp.Responses = append(mergedResp.Responses, resp)
			mergedDigests = append(mergedDigests, resp.Digest)
		}
	}

	cacheMetrics := newCacheMetrics().addReadMetrics(metrics.HitStatusLabel, mergedResp.GetResponses())
	if len(mergedResp.Responses) == len(req.Digests) {
		recordMetrics("BatchReadBlobs", metrics.HitStatusLabel, cacheMetrics)
		return &mergedResp, nil
	}

	// digest.Diff returns a set of differences between two sets of digests,
	// but the protocol requires the server return multiple responses if the
	// same digest is requested multiple times. Count the number of client
	// requests per blob so we can duplicate responses that many times before
	// returning to the client.
	_, missing := digest.Diff(req.Digests, mergedDigests)
	cardinality := make(map[digest.Key]int)
	for _, d := range req.Digests {
		k := digest.NewKey(d)
		if _, ok := cardinality[k]; ok {
			cardinality[k] = cardinality[k] + 1
		} else {
			cardinality[k] = 1
		}
	}
	remoteReq := repb.BatchReadBlobsRequest{
		InstanceName:          req.InstanceName,
		Digests:               missing,
		AcceptableCompressors: req.AcceptableCompressors,
		DigestFunction:        req.DigestFunction,
	}
	remoteResp, err := s.batchReadBlobsRemote(ctx, &remoteReq)
	if err != nil {
		// Don't record metrics here (for now at least)
		return nil, err
	}

	// Now go through and duplicate each response as many times as the client
	// requested it.
	for _, response := range remoteResp.Responses {
		c, ok := cardinality[digest.NewKey(response.Digest)]
		if !ok {
			log.CtxWarningf(ctx, "Received unexpected digest from remote CAS.BatchReadBlobs: %s/%d", response.Digest.Hash, response.Digest.SizeBytes)
		}
		for range c {
			mergedResp.Responses = append(mergedResp.Responses, response)
		}
	}

	if remoteOnly {
		cacheMetrics.addReadMetrics(metrics.UncacheableStatusLabel, mergedResp.Responses)
		recordMetrics("BatchReadBlobs", metrics.UncacheableStatusLabel, cacheMetrics)
	} else {
		cacheMetrics.addReadMetrics(metrics.MissStatusLabel, remoteResp.Responses)
		recordMetrics("BatchReadBlobs", metrics.PartialStatusLabel, cacheMetrics)
	}
	return &mergedResp, nil
}

func (s *CASServerProxy) batchReadBlobsRemote(ctx context.Context, readReq *repb.BatchReadBlobsRequest) (*repb.BatchReadBlobsResponse, error) {
	ctx, spn := tracing.StartSpan(ctx)
	defer spn.End()
	tracing.AddStringAttributeToCurrentSpan(ctx, "requested-blobs", strconv.Itoa(len(readReq.Digests)))
	readResp, err := s.remote.BatchReadBlobs(ctx, readReq)
	if err != nil {
		return nil, err
	}
	updateReq := repb.BatchUpdateBlobsRequest{
		InstanceName:   readReq.InstanceName,
		DigestFunction: readReq.DigestFunction,
	}
	for _, response := range readResp.Responses {
		if response.Status.Code != int32(codes.OK) {
			continue
		}
		updateReq.Requests = append(updateReq.Requests, &repb.BatchUpdateBlobsRequest_Request{
			Digest:     response.Digest,
			Data:       response.Data,
			Compressor: response.Compressor,
		})
	}
	if !authutil.EncryptionEnabled(ctx, s.authenticator) || s.supportsEncryption {
		if _, err := s.local.BatchUpdateBlobs(ctx, &updateReq); err != nil {
			log.CtxWarningf(ctx, "Error locally updating blobs: %s", err)
		}
	}
	return readResp, nil
}

func (s *CASServerProxy) GetTree(req *repb.GetTreeRequest, stream repb.ContentAddressableStorage_GetTreeServer) error {
	if remote_cache_config.BlackholeAnonymousRequests() && authutil.IsAnonymousRequest(stream.Context(), s.authenticator) {
		return s.local.GetTree(req, stream)
	}
	if proxy_util.SkipRemote(stream.Context()) {
		return status.UnimplementedError("Skip remote not implemented")
	}

	if *enableGetTreeCaching {
		return s.getTree(req, stream)
	}
	ctx := stream.Context()
	if getTreeMode.Get(ctx) == "shadow" && rand.Float64() < getTreeShadowSampleRate.Get(ctx) &&
		(!authutil.EncryptionEnabled(ctx, s.authenticator) || s.supportsEncryption) {
		return s.getTreeWithShadow(req, stream)
	}
	return s.getTreeWithoutCaching(req, stream)
}

type discardingGetTreeStream struct {
	grpc.ServerStream
	ctx         context.Context
	directories int
}

func (d *discardingGetTreeStream) Context() context.Context { return d.ctx }

func (d *discardingGetTreeStream) Send(rsp *repb.GetTreeResponse) error {
	d.directories += len(rsp.GetDirectories())
	return nil
}

type countingGetTreeStream struct {
	repb.ContentAddressableStorage_GetTreeServer
	bytes int
}

func (c *countingGetTreeStream) Send(rsp *repb.GetTreeResponse) error {
	c.bytes += proto.Size(rsp)
	return c.ContentAddressableStorage_GetTreeServer.Send(rsp)
}

type forwardResult struct {
	duration time.Duration
	bytes    int
}

// getTreeWithShadow forwards the request as usual while walking the same tree
// over the local cache in the background, to measure whether the proxy could
// have served it. The walk's result is never sent to the client.
func (s *CASServerProxy) getTreeWithShadow(req *repb.GetTreeRequest, stream repb.ContentAddressableStorage_GetTreeServer) error {
	select {
	case s.getTreeShadowWalks <- struct{}{}:
	default:
		metrics.ProxyGetTreeShadowOutcomes.WithLabelValues("skipped").Inc()
		return s.getTreeWithoutCaching(req, stream)
	}

	// The shadow walk must outlive the request, which is canceled when the
	// forward returns.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(stream.Context()), getTreeShadowWalkTimeout)
	forwardDone := make(chan forwardResult, 1)
	go func() {
		defer func() { <-s.getTreeShadowWalks }()
		defer cancel()
		local := &discardingGetTreeStream{ctx: ctx}
		start := time.Now()
		err := s.local.GetTree(req, local)
		localDuration := time.Since(start)
		outcome := getTreeShadowOutcome(req.GetRootDigest(), err)
		fwd := <-forwardDone

		metrics.ProxyGetTreeShadowOutcomes.WithLabelValues(outcome).Inc()
		metrics.ProxyGetTreeShadowLocalDurationUsec.WithLabelValues(outcome).Observe(float64(localDuration.Microseconds()))
		metrics.ProxyGetTreeShadowForwardDurationUsec.WithLabelValues(outcome).Observe(float64(fwd.duration.Microseconds()))
		metrics.ProxyGetTreeShadowForwardedBytes.WithLabelValues(outcome).Add(float64(fwd.bytes))
		metrics.ProxyGetTreeShadowLocalDirectories.WithLabelValues(outcome).Observe(float64(local.directories))
		if s.getTreeShadowDone != nil {
			s.getTreeShadowDone()
		}
	}()

	fwdStream := &countingGetTreeStream{ContentAddressableStorage_GetTreeServer: stream}
	start := time.Now()
	err := s.getTreeWithoutCaching(req, fwdStream)
	forwardDone <- forwardResult{duration: time.Since(start), bytes: fwdStream.bytes}
	return err
}

func getTreeShadowOutcome(root *repb.Digest, err error) string {
	if err == nil {
		return "would_serve"
	}
	if status.IsDeadlineExceededError(err) || errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	if status.IsNotFoundError(err) && strings.Contains(err.Error(), "tree root not found") {
		return "missing_root"
	}
	if status.IsNotFoundError(err) {
		return "missing_below_root"
	}
	if status.IsFailedPreconditionError(err) {
		// Missing digests are reported as FailedPrecondition with the digest
		// as the violation subject.
		if st, ok := gstatus.FromError(err); ok {
			rootSubject := fmt.Sprintf("blobs/%s/%d", root.GetHash(), root.GetSizeBytes())
			for _, detail := range st.Details() {
				if pf, ok := detail.(*errdetails.PreconditionFailure); ok {
					for _, v := range pf.GetViolations() {
						if v.GetType() == "MISSING" && v.GetSubject() == rootSubject {
							return "missing_root"
						}
					}
				}
			}
		}
		return "missing_below_root"
	}
	return "other_error"
}

func (s *CASServerProxy) getTreeWithoutCaching(req *repb.GetTreeRequest, stream repb.ContentAddressableStorage_GetTreeServer) error {
	digests := 0
	bytes := 0
	defer func() {
		recordMetrics("GetTree", metrics.MissStatusLabel,
			newCacheMetrics().addGetTreeMetrics(digests, bytes))
	}()
	remoteStream, err := s.remote.GetTree(stream.Context(), req)
	if err != nil {
		return err
	}
	for {
		rsp, err := remoteStream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		for _, dir := range rsp.GetDirectories() {
			digests += len(dir.GetFiles())
			digests += len(dir.GetDirectories())
		}
		bytes += proto.Size(rsp)
		if err = stream.Send(rsp); err != nil {
			return err
		}
	}
	return nil
}

func (s *CASServerProxy) getTree(req *repb.GetTreeRequest, stream repb.ContentAddressableStorage_GetTreeServer) error {
	ctx, spn := tracing.StartSpan(stream.Context())
	defer spn.End()

	resp := repb.GetTreeResponse{}
	respSizeBytes := 0
	for dirsToGet := []*repb.Digest{req.RootDigest}; len(dirsToGet) > 0; {
		brbreq := repb.BatchReadBlobsRequest{
			InstanceName:   req.InstanceName,
			Digests:        dirsToGet,
			DigestFunction: req.DigestFunction,
		}
		brbresps, err := s.BatchReadBlobs(ctx, &brbreq)
		if err != nil {
			return err
		}

		dirsToGet = []*repb.Digest{}
		for _, brbresp := range brbresps.Responses {
			dir := &repb.Directory{}
			if err := proto.Unmarshal(brbresp.Data, dir); err != nil {
				return err
			}

			// Flush to the stream if adding the dir will make resp bigger than
			// the maximum gRPC frame size.
			dirSizeBytes := proto.Size(dir)
			if int64(respSizeBytes+dirSizeBytes) > rpcutil.GRPCMaxSizeBytes {
				if err := stream.Send(&resp); err != nil {
					return err
				}
				resp = repb.GetTreeResponse{}
				respSizeBytes = 0
			}

			resp.Directories = append(resp.Directories, dir)
			respSizeBytes += dirSizeBytes
			for _, subDir := range dir.Directories {
				dirsToGet = append(dirsToGet, subDir.Digest)
			}
		}
	}
	return stream.Send(&resp)
}

func (s *CASServerProxy) SpliceBlob(ctx context.Context, req *repb.SpliceBlobRequest) (*repb.SpliceBlobResponse, error) {
	if remote_cache_config.BlackholeAnonymousRequests() && authutil.IsAnonymousRequest(ctx, s.authenticator) {
		return s.local.SpliceBlob(ctx, req)
	}
	ctx, spn := tracing.StartSpan(ctx)
	defer spn.End()

	if proxy_util.SkipRemote(ctx) {
		return nil, status.UnimplementedErrorf("SpliceBlob RPC is not supported for skipping remote")
	}

	return s.remote.SpliceBlob(ctx, req)
}

func (s *CASServerProxy) SplitBlob(ctx context.Context, req *repb.SplitBlobRequest) (*repb.SplitBlobResponse, error) {
	if remote_cache_config.BlackholeAnonymousRequests() && authutil.IsAnonymousRequest(ctx, s.authenticator) {
		return s.local.SplitBlob(ctx, req)
	}
	ctx, spn := tracing.StartSpan(ctx)
	defer spn.End()

	if proxy_util.SkipRemote(ctx) {
		return nil, status.UnimplementedErrorf("SplitBlob RPC is not supported for skipping remote")
	}

	return s.remote.SplitBlob(ctx, req)
}

func (s *CASServerProxy) GetChunkMapping(req *repb.GetChunkMappingRequest, stream repb.ContentAddressableStorage_GetChunkMappingServer) error {
	remoteStream, err := s.remote.GetChunkMapping(stream.Context(), req)
	if err != nil {
		return err
	}
	for {
		rsp, err := remoteStream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if err := stream.Send(rsp); err != nil {
			return err
		}
	}
}

func (s *CASServerProxy) RegisterChunkMapping(stream repb.ContentAddressableStorage_RegisterChunkMappingServer) error {
	remoteStream, err := s.remote.RegisterChunkMapping(stream.Context())
	if err != nil {
		return err
	}
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			rsp, err := remoteStream.CloseAndRecv()
			if err != nil {
				return err
			}
			return stream.SendAndClose(rsp)
		}
		if err != nil {
			return err
		}
		if sendErr := remoteStream.Send(req); sendErr != nil {
			if _, err := remoteStream.CloseAndRecv(); err != nil {
				return err
			}
			return sendErr
		}
	}
}
