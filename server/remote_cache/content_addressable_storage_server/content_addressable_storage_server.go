package content_addressable_storage_server

import (
	"bytes"
	"context"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/chunking"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/directory_size"
	"github.com/buildbuddy-io/buildbuddy/server/usage/sku"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/background"
	"github.com/buildbuddy-io/buildbuddy/server/util/bazel_request"
	"github.com/buildbuddy-io/buildbuddy/server/util/bytebufferpool"
	"github.com/buildbuddy-io/buildbuddy/server/util/capabilities"
	"github.com/buildbuddy-io/buildbuddy/server/util/cdc"
	"github.com/buildbuddy-io/buildbuddy/server/util/compression"
	"github.com/buildbuddy-io/buildbuddy/server/util/expflag"
	"github.com/buildbuddy-io/buildbuddy/server/util/findmissing"
	"github.com/buildbuddy-io/buildbuddy/server/util/grpc_client"
	"github.com/buildbuddy-io/buildbuddy/server/util/grpc_server"
	"github.com/buildbuddy-io/buildbuddy/server/util/lib/set"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/prefix"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/quota"
	"github.com/buildbuddy-io/buildbuddy/server/util/rotatingbloom"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"

	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"

	capb "github.com/buildbuddy-io/buildbuddy/proto/cache"
	cappb "github.com/buildbuddy-io/buildbuddy/proto/capability"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rspb "github.com/buildbuddy-io/buildbuddy/proto/resource"
	remote_cache_config "github.com/buildbuddy-io/buildbuddy/server/remote_cache/config"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	gstatus "google.golang.org/grpc/status"
)

var (
	enableTreeCaching         = flag.Bool("cache.enable_tree_caching", true, "If true, cache GetTree responses (full and partial)")
	minTreeCacheLevel         = flag.Int("cache.tree_cache_min_level", 1, "The min level at which the tree may be cached. 0 is the root")
	minTreeCacheDescendents   = flag.Int("cache.tree_cache_min_descendents", 3, "The min number of descendents a node must parent in order to be cached")
	treeCacheWriteProbability = flag.Float64("cache.tree_cache_write_probability", .01, "Write to the tree cache with this probability")
	treeCacheSplittingMinSize = flag.Int("cache.tree_cache_splitting_min_size", 10000, "Minimum number of files in a subtree before we'll split it in the treecache.")
	getTreeSubtreeMinDirCount = flag.Int("cache.get_tree_subtree_min_dir_count", 10, "The minimum number of directory children a subtree must have before we're willing to tell the client to cache it (inclusive).")

	treeCacheSeed                 = flag.String("cache.tree_cache_seed", "treecache-09032024", "If set, hash this with digests before caching / reading from tree cache. Changing it starts a cold tree cache.")
	getTreeSkipCachedSubtreeFetch = expflag.Bool("cache.get_tree_skip_cached_subtree_fetch", false, "If true, GetTree doesn't read the contents of cached subtrees that it only sends to the client as a digest.")
	treeCacheLegacyRewriteProb    = expflag.Float64("cache.tree_cache_legacy_rewrite_probability", 0, "On a hit on a tree cache entry in the legacy format, rewrite it in the current format with this probability.")
	treeCacheAdmitOnSecondWalk    = expflag.Bool("cache.tree_cache_admit_on_second_walk", false, "If true, GetTree writes a tree cache entry the second time this app walks a directory (within about an hour), instead of with cache.tree_cache_write_probability. No entry is written below one being written.")
	treeCacheDedupeEntries        = expflag.Bool("cache.tree_cache_dedupe_entries", false, "If true, each tree cache entry stores a directory at most once, even if it appears at several paths.")
	// Gates the *Raw copies of the GetTree functions, each placed after its
	// typed original. After the rollout, the copies replace the originals.
	getTreeRawDirectories = expflag.Bool("cache.get_tree_raw_directories", false, "If true, GetTree sends directories as their serialized bytes and never decodes those read from the tree cache.")

	findMissingChunkFallbackConcurrency = expflag.Int64("cache.find_missing_chunk_fallback_concurrency", 8, "The maximum number of chunk manifest lookups that FindMissingBlobs performs in parallel, for missing blobs that may be stored as chunks. Values less than 1 are treated as 1.")
)

const (
	// TreeCaches of at least this size are read into pooled buffers.
	minPooledTreeCacheSizeBytes = 512 * 1024

	// The biggest pooled buffer size. Bigger TreeCaches grow their buffer.
	maxPooledTreeCacheBufSizeBytes = 64 * 1024 * 1024
)

// treeCacheBufPool holds the buffers that big TreeCaches are read into.
var treeCacheBufPool = bytebufferpool.VariableSize(maxPooledTreeCacheBufSizeBytes)

type ContentAddressableStorageServer struct {
	env   environment.Env
	cache interfaces.Cache

	// Tree cache pointers this app recently missed on.
	walked *rotatingbloom.Filter
}

func Register(env *real_environment.RealEnv) error {
	// OPTIONAL CACHE API -- only enable if configured.
	if env.GetCache() == nil {
		return nil
	}
	casServer, err := NewContentAddressableStorageServer(env)
	if err != nil {
		return status.InternalErrorf("Error initializing ContentAddressableStorageServer: %s", err)
	}
	env.SetCASServer(casServer)

	conn, err := grpc_client.DialInternalWithoutPooling(env, fmt.Sprintf("grpc://localhost:%d", grpc_server.GRPCPort()))
	casClient := repb.NewContentAddressableStorageClient(conn)
	if err != nil {
		return status.InternalErrorf("Error initializing ContentAddressableStorageClient: %s", err)
	}
	env.SetContentAddressableStorageClient(casClient)

	return nil
}

func NewContentAddressableStorageServer(env environment.Env) (*ContentAddressableStorageServer, error) {
	cache := env.GetCache()
	if cache == nil {
		return nil, fmt.Errorf("A cache is required to enable the ContentAddressableStorageServer")
	}
	return &ContentAddressableStorageServer{
		env:   env,
		cache: cache,
		walked: rotatingbloom.New(env.GetClock(), rotatingbloom.Options{
			Bits:     1 << 28, // 32 MiB per filter
			Hashes:   4,
			Rotation: 30 * time.Minute,
			Capacity: 15_000_000, // Keeps false positives capped near 0.3%.
			OnRotate: func(full bool) {
				reason := "time"
				if full {
					reason = "full"
				}
				metrics.TreeCacheSeenFilterRotationCount.With(prometheus.Labels{
					metrics.TreeCacheSeenFilterRotationReason: reason,
				}).Inc()
			},
		}),
	}, nil
}

// Determine if blobs are present in the CAS.
//
// Clients can use this API before uploading blobs to determine which ones are
// already present in the CAS and do not need to be uploaded again.
//
// There are no method-specific errors.
func (s *ContentAddressableStorageServer) FindMissingBlobs(ctx context.Context, req *repb.FindMissingBlobsRequest) (*repb.FindMissingBlobsResponse, error) {
	rsp := &repb.FindMissingBlobsResponse{}
	ctx, err := prefix.AttachUserPrefixToContext(ctx, s.env.GetAuthenticator())
	if err != nil {
		return nil, err
	}
	digestsToLookup := make([]*rspb.ResourceName, 0, len(req.GetBlobDigests()))
	for _, d := range req.GetBlobDigests() {
		rn := digest.NewResourceName(d, req.GetInstanceName(), rspb.CacheType_CAS, req.GetDigestFunction())
		if rn.IsEmpty() {
			continue
		}
		digestsToLookup = append(digestsToLookup, rn.ToProto())
	}
	if remote_cache_config.BlackholeAnonymousRequests() && authutil.IsAnonymousRequest(ctx, s.env.GetAuthenticator()) {
		for _, rn := range digestsToLookup {
			rsp.MissingBlobDigests = append(rsp.MissingBlobDigests, rn.GetDigest())
		}
		return rsp, nil
	}
	// Forward the incoming request's purpose so present/absent metrics are
	// attributed to the originating code path.
	missing, err := s.cache.FindMissing(findmissing.ContextWithPurpose(ctx, req.GetPurpose()), digestsToLookup)
	if err != nil {
		return nil, err
	}

	// The chunked-manifest fallback lookup is skipped when the caller signals
	// that these digests are individual content-defined chunks, not whole blobs.
	// Otherwise, only check manifests for blobs above the current whole-blob
	// write threshold. Blobs at or below the threshold should be uploaded as
	// whole blobs.
	if len(missing) > 0 && !cdc.IsChunked(ctx) {
		checker := chunking.NewMissingChunkChecker(s.cache, repb.FindMissingBlobsRequest_FMB_CHUNK_VALIDATION)
		maxChunkSizeBytes := chunking.MaxChunkSizeBytes()

		var mu sync.Mutex
		stillMissing := make([]*repb.Digest, 0, len(missing))
		markMissing := func(d *repb.Digest) {
			mu.Lock()
			stillMissing = append(stillMissing, d)
			mu.Unlock()
		}
		concurrency := int(findMissingChunkFallbackConcurrency.Get(ctx))
		if concurrency <= 0 {
			concurrency = 1
		}
		eg, egCtx := errgroup.WithContext(ctx)
		eg.SetLimit(concurrency)
		for _, d := range missing {
			if d.GetSizeBytes() <= maxChunkSizeBytes {
				markMissing(d)
				continue
			}
			eg.Go(func() error {
				manifest, err := chunking.LoadManifest(egCtx, s.cache, d, req.GetInstanceName(), req.GetDigestFunction())
				if err != nil {
					// Not stored as a chunked manifest, so it's genuinely missing.
					markMissing(d)
					return nil
				}
				anyMissing, err := checker.AnyChunkMissing(egCtx, manifest)
				if err != nil {
					return status.WrapErrorf(err, "missing chunks for %s", d.GetHash())
				}
				if anyMissing {
					markMissing(d)
				}
				return nil
			})
		}
		if err := eg.Wait(); err != nil {
			return nil, err
		}
		missing = stillMissing
	}

	rsp.MissingBlobDigests = missing
	return rsp, nil
}

// Upload many blobs at once.
//
// The server may enforce a limit of the combined total size of blobs
// to be uploaded using this API. This limit may be obtained using the
// [Capabilities][build.bazel.remote.execution.v2.Capabilities] API.
// Requests exceeding the limit should either be split into smaller
// chunks or uploaded using the
// [ByteStream API][google.bytestream.ByteStream], as appropriate.
//
// This request is equivalent to calling a Bytestream `Write` request
// on each individual blob, in parallel. The requests may succeed or fail
// independently.
//
// Errors:
//
//   - `INVALID_ARGUMENT`: The client attempted to upload more than the
//     server supported limit.
//
// Individual requests may return the following errors, additionally:
//
// * `RESOURCE_EXHAUSTED`: There is insufficient disk quota to store the blob.
// * `INVALID_ARGUMENT`: The
// [Digest][build.bazel.remote.execution.v2.Digest] does not match the
// provided data.
func (s *ContentAddressableStorageServer) BatchUpdateBlobs(ctx context.Context, req *repb.BatchUpdateBlobsRequest) (*repb.BatchUpdateBlobsResponse, error) {
	rsp := &repb.BatchUpdateBlobsResponse{}
	if remote_cache_config.BlackholeAnonymousRequests() && authutil.IsAnonymousRequest(ctx, s.env.GetAuthenticator()) {
		for _, uploadRequest := range req.Requests {
			rsp.Responses = append(rsp.Responses, &repb.BatchUpdateBlobsResponse_Response{
				Digest: uploadRequest.GetDigest(),
				Status: &statuspb.Status{Code: int32(codes.OK)},
			})
		}
		return rsp, nil
	}
	ctx, err := prefix.AttachUserPrefixToContext(ctx, s.env.GetAuthenticator())
	if err != nil {
		return nil, err
	}

	canWrite, err := capabilities.IsGranted(ctx, s.env.GetAuthenticator(), cappb.Capability_CACHE_WRITE|cappb.Capability_CAS_WRITE)
	if err != nil {
		return nil, err
	}
	if !canWrite {
		// For read-only API keys, pretend the write succeeded.
		for _, uploadRequest := range req.Requests {
			rsp.Responses = append(rsp.Responses, &repb.BatchUpdateBlobsResponse_Response{
				Digest: uploadRequest.GetDigest(),
				Status: &statuspb.Status{Code: int32(codes.OK)},
			})
		}
		return rsp, nil
	}

	if qm := s.env.GetQuotaManager(); qm != nil {
		totalUploadSize := int64(0)
		for _, uploadRequest := range req.Requests {
			totalUploadSize += uploadRequest.GetDigest().GetSizeBytes()
		}
		if err := qm.Allow(ctx, quota.GetSKUKey(sku.RemoteCacheCASUploadedBytes), totalUploadSize, false /* force */); err != nil {
			return nil, err
		}
	}

	rsp.Responses = make([]*repb.BatchUpdateBlobsResponse_Response, 0, len(req.Requests))

	ht := s.env.GetHitTrackerFactory().NewCASHitTracker(ctx, bazel_request.GetRequestMetadata(ctx))
	kvs := make(map[*rspb.ResourceName][]byte, len(req.Requests))
	for _, uploadRequest := range req.Requests {
		rn := digest.NewResourceName(uploadRequest.GetDigest(), req.GetInstanceName(), rspb.CacheType_CAS, req.GetDigestFunction())
		if err := rn.Validate(); err != nil {
			return nil, err
		}
		uploadTracker := ht.TrackUpload(rn.GetDigest())
		// defers are preetty cheap: https://tpaschalis.github.io/defer-internals/
		// so doing 100-1000 or so in this loop is fine.
		bytesWrittenToCache := 0
		bytesFromClient := len(uploadRequest.GetData())
		defer func() {
			if err := uploadTracker.CloseWithBytesTransferred(int64(bytesWrittenToCache), int64(bytesFromClient), uploadRequest.GetCompressor(), "cas_server"); err != nil {
				log.Debugf("BatchUpdateBlobs: upload tracker CloseWithBytesTransferred error: %s", err)
			}
		}()

		if rn.IsEmpty() {
			rsp.Responses = append(rsp.Responses, &repb.BatchUpdateBlobsResponse_Response{
				Digest: rn.GetDigest(),
				Status: &statuspb.Status{Code: int32(codes.OK)},
			})
			// Skip putting this in the kv map -- we don't want to attempt to
			// write empty files.
			continue
		}
		if !s.supportsCompressor(uploadRequest.Compressor) {
			err := status.UnimplementedErrorf("Unsupported compressor %s", uploadRequest.Compressor)
			rsp.Responses = append(rsp.Responses, &repb.BatchUpdateBlobsResponse_Response{
				Digest: rn.GetDigest(),
				Status: gstatus.Convert(err).Proto(),
			})
			continue
		}
		checksum, err := digest.HashForDigestType(rn.GetDigestFunction())
		if err != nil {
			return nil, err
		}
		decompressedData := uploadRequest.GetData()
		if uploadRequest.Compressor == repb.Compressor_ZSTD {
			decompressedData, err = zstdDecompress(uploadRequest.GetData(), uploadRequest.GetDigest().GetSizeBytes())
			if err != nil {
				rsp.Responses = append(rsp.Responses, &repb.BatchUpdateBlobsResponse_Response{
					Digest: rn.GetDigest(),
					Status: gstatus.Convert(err).Proto(),
				})
				continue
			}
		}
		checksum.Write(decompressedData)
		computedDigest := hex.EncodeToString(checksum.Sum(nil))
		if computedDigest != rn.GetDigest().GetHash() {
			err := status.InvalidArgumentErrorf("Uploaded bytes checksum (%q) did not match digest (%q).", computedDigest, rn.GetDigest().GetHash())
			rsp.Responses = append(rsp.Responses, &repb.BatchUpdateBlobsResponse_Response{
				Digest: rn.GetDigest(),
				Status: gstatus.Convert(err).Proto(),
			})
			continue
		}
		if int64(len(decompressedData)) != rn.GetDigest().GetSizeBytes() {
			err := status.InvalidArgumentErrorf("Uploaded blob size (%d) did not match expected size (%d).", len(decompressedData), rn.GetDigest().GetSizeBytes())
			rsp.Responses = append(rsp.Responses, &repb.BatchUpdateBlobsResponse_Response{
				Digest: rn.GetDigest(),
				Status: gstatus.Convert(err).Proto(),
			})
			continue
		}

		// If cache doesn't support compression type, store decompressed data
		dataToCache := decompressedData
		if s.cache.SupportsCompressor(uploadRequest.GetCompressor()) {
			rn.SetCompressor(uploadRequest.GetCompressor())
			// If cache supports saving compressed data, pass through compressed data from the request
			dataToCache = uploadRequest.GetData()
		}
		kvs[rn.ToProto()] = dataToCache
		bytesWrittenToCache = len(dataToCache)
	}

	if err := s.cache.SetMulti(ctx, kvs); err != nil {
		return nil, err
	}
	for uploadDigest := range kvs {
		rsp.Responses = append(rsp.Responses, &repb.BatchUpdateBlobsResponse_Response{
			Digest: uploadDigest.GetDigest(),
			Status: &statuspb.Status{Code: int32(codes.OK)},
		})
	}
	return rsp, nil
}

type downloadTrackerData struct {
	bytesReadFromCache      int
	bytesDownloadedToClient int
	compressor              repb.Compressor_Value
}

// Download many blobs at once.
//
// The server may enforce a limit of the combined total size of blobs
// to be downloaded using this API. This limit may be obtained using the
// [Capabilities][build.bazel.remote.execution.v2.Capabilities] API.
// Requests exceeding the limit should either be split into smaller
// chunks or downloaded using the
// [ByteStream API][google.bytestream.ByteStream], as appropriate.
//
// This request is equivalent to calling a Bytestream `Read` request
// on each individual blob, in parallel. The requests may succeed or fail
// independently.
//
// Errors:
//
//   - `INVALID_ARGUMENT`: The client attempted to read more than the
//     server supported limit.
//
// Every error on individual read will be returned in the corresponding digest
// status.
func (s *ContentAddressableStorageServer) BatchReadBlobs(ctx context.Context, req *repb.BatchReadBlobsRequest) (*repb.BatchReadBlobsResponse, error) {
	rsp := &repb.BatchReadBlobsResponse{}
	ctx, err := prefix.AttachUserPrefixToContext(ctx, s.env.GetAuthenticator())
	if err != nil {
		return nil, err
	}

	totalDownloadSize := int64(0)
	for _, readDigest := range req.GetDigests() {
		size := readDigest.GetSizeBytes()
		if size < 0 {
			return nil, status.InvalidArgumentError("Invalid (negative) digest size")
		}
		if totalDownloadSize > rpcutil.GRPCMaxSizeBytes-size {
			return nil, status.InvalidArgumentErrorf("BatchReadBlobs request exceeds server limit of %d bytes", rpcutil.GRPCMaxSizeBytes)
		}
		totalDownloadSize += size
	}
	if remote_cache_config.BlackholeAnonymousRequests() && authutil.IsAnonymousRequest(ctx, s.env.GetAuthenticator()) {
		for _, readDigest := range req.GetDigests() {
			rn := digest.NewResourceName(readDigest, req.GetInstanceName(), rspb.CacheType_CAS, req.GetDigestFunction())
			if err := rn.Validate(); err != nil {
				return nil, err
			}
			code := codes.NotFound
			if rn.IsEmpty() {
				code = codes.OK
			}
			rsp.Responses = append(rsp.Responses, &repb.BatchReadBlobsResponse_Response{
				Digest: rn.GetDigest(),
				Status: &statuspb.Status{Code: int32(code)},
			})
		}
		return rsp, nil
	}
	if qm := s.env.GetQuotaManager(); qm != nil {
		if err := qm.Allow(ctx, quota.GetSKUKey(sku.RemoteCacheCASDownloadedBytes), totalDownloadSize, false /* force */); err != nil {
			return nil, err
		}
	}

	type closeTrackerFunc func(data downloadTrackerData)
	closeTrackerFuncs := make([]closeTrackerFunc, 0, len(req.Digests))
	closeTrackerData := make([]downloadTrackerData, 0, len(req.Digests))
	ht := s.env.GetHitTrackerFactory().NewCASHitTracker(ctx, bazel_request.GetRequestMetadata(ctx))

	cacheRequest := make([]*rspb.ResourceName, 0, len(req.Digests))
	rsp.Responses = make([]*repb.BatchReadBlobsResponse_Response, 0, len(req.Digests))
	clientAcceptsZstd := remote_cache_config.ZstdTranscodingEnabled() && clientAcceptsCompressor(req.AcceptableCompressors, repb.Compressor_ZSTD)
	chunkedReadFallbackSizeBytes := chunking.MinChunkedReadFallbackSizeBytes()
	readZstd := clientAcceptsZstd && s.cache.SupportsCompressor(repb.Compressor_ZSTD)

	requestedResources := make([]*digest.ResourceName, 0, len(req.GetDigests()))
	for _, readDigest := range req.GetDigests() {
		rn := digest.NewResourceName(readDigest, req.GetInstanceName(), rspb.CacheType_CAS, req.GetDigestFunction())
		if err := rn.Validate(); err != nil {
			return nil, err
		}
		requestedResources = append(requestedResources, rn)
		downloadTracker := ht.TrackDownload(rn.GetDigest())

		if !rn.IsEmpty() {
			closeTrackerFuncs = append(closeTrackerFuncs, func(data downloadTrackerData) {
				if err := downloadTracker.CloseWithBytesTransferred(int64(data.bytesReadFromCache), int64(data.bytesDownloadedToClient), data.compressor, "cas_server"); err != nil {
					log.Debugf("BatchReadBlobs: download tracker CloseWithBytesTransferred error: %s", err)
				}
			})
			if readZstd {
				rn.SetCompressor(repb.Compressor_ZSTD)
			}
			cacheRequest = append(cacheRequest, rn.ToProto())
		}
	}
	cacheRsp, err := s.cache.GetMulti(ctx, cacheRequest)

	for _, rn := range requestedResources {
		if rn.IsEmpty() {
			rsp.Responses = append(rsp.Responses, &repb.BatchReadBlobsResponse_Response{
				Digest: rn.GetDigest(),
				Status: &statuspb.Status{Code: int32(codes.OK)},
			})
			continue
		}

		data, ok := cacheRsp[rn.GetDigest()]

		// It's unexpected, but BatchReadBlobs may be used for blobs that are
		// large enough to be chunked. If the blob was not found and it's large
		// enough to be chunked, try to reassemble it from CDC chunks.
		if (!ok || os.IsNotExist(err)) && rn.GetDigest().GetSizeBytes() > chunkedReadFallbackSizeBytes {
			if assembled, assembleErr := s.readChunkedBlob(ctx, rn.GetDigest(), req.GetInstanceName(), req.GetDigestFunction(), readZstd); assembleErr == nil {
				data = assembled
				ok = true
			}
		}

		blobRsp := &repb.BatchReadBlobsResponse_Response{
			Digest: rn.GetDigest(),
			Data:   data,
		}
		if clientAcceptsZstd {
			blobRsp.Compressor = repb.Compressor_ZSTD
		}
		bytesFromCache := len(data)
		bytesToClient := len(data)

		if !ok || os.IsNotExist(err) {
			blobRsp.Status = &statuspb.Status{Code: int32(codes.NotFound)}
		} else if rn.GetDigest().GetSizeBytes() != int64(len(data)) && !readZstd {
			// We only expect the data length to be different from the digest if we read compressed data.
			// If we weren't reading compressed data, consider the data corrupted and return that it is not found
			blobRsp.Status = &statuspb.Status{Code: int32(codes.NotFound)}
		} else if err != nil {
			blobRsp.Status = &statuspb.Status{Code: int32(codes.Internal)}
		} else {
			blobRsp.Status = &statuspb.Status{Code: int32(codes.OK)}

			// If the cache doesn't support zstd compression but the client will accept it, compress data before sending
			if clientAcceptsZstd && !s.cache.SupportsCompressor(repb.Compressor_ZSTD) {
				blobRsp.Data = compression.CompressZstd(nil, blobRsp.Data)
				blobRsp.Compressor = repb.Compressor_ZSTD
				bytesToClient = len(blobRsp.Data)
			}
		}

		rsp.Responses = append(rsp.Responses, blobRsp)
		closeTrackerData = append(closeTrackerData, downloadTrackerData{
			bytesReadFromCache:      bytesFromCache,
			bytesDownloadedToClient: bytesToClient,
			compressor:              blobRsp.GetCompressor(),
		})
	}

	for i, closeFn := range closeTrackerFuncs {
		closeFn(closeTrackerData[i])
	}

	return rsp, nil
}

func (s *ContentAddressableStorageServer) supportsCompressor(compressor repb.Compressor_Value) bool {
	return compressor == repb.Compressor_IDENTITY ||
		compressor == repb.Compressor_ZSTD && remote_cache_config.ZstdTranscodingEnabled()
}

func clientAcceptsCompressor(acceptableCompressors []repb.Compressor_Value, compressor repb.Compressor_Value) bool {
	// Per protocol, IDENTITY is always accepted.
	if compressor == repb.Compressor_IDENTITY {
		return true
	}
	return slices.Contains(acceptableCompressors, compressor)
}

func zstdDecompress(data []byte, decompressedLength int64) ([]byte, error) {
	buf := make([]byte, decompressedLength)
	out, err := compression.DecompressZstd(buf, data)
	if err != nil {
		return nil, status.InternalErrorf("Failed to decompress zstd-compressed blob: %s", err)
	}
	return out, nil
}

func (s *ContentAddressableStorageServer) fetchDir(ctx context.Context, dirName *digest.ResourceName) (*repb.Directory, error) {
	if err := dirName.Validate(); err != nil {
		return nil, err
	}
	// Fetch the "Directory" object which enumerates all the blobs in the directory
	blob, err := s.cache.Get(ctx, dirName.ToProto())
	if err != nil {
		if status.IsNotFoundError(err) {
			return nil, digest.MissingDigestError(dirName.GetDigest())
		}
		return nil, err
	}

	dir := &repb.Directory{}
	if err := proto.Unmarshal(blob, dir); err != nil {
		return nil, err
	}
	return dir, nil
}

// fetchedDir is a directory as stored, plus its decoded form. dir is nil only
// for tree cache hit contents that no tree cache write will use.
type fetchedDir struct {
	raw *capb.RawDirectoryWithDigest
	dir *repb.Directory
}

// Copy of fetchDir.
func (s *ContentAddressableStorageServer) fetchDirRaw(ctx context.Context, dirName *digest.ResourceName) (fetchedDir, error) {
	if err := dirName.Validate(); err != nil {
		return fetchedDir{}, err
	}
	blob, err := s.cache.Get(ctx, dirName.ToProto())
	if err != nil {
		if status.IsNotFoundError(err) {
			return fetchedDir{}, digest.MissingDigestError(dirName.GetDigest())
		}
		return fetchedDir{}, err
	}

	dir := &repb.Directory{}
	if err := proto.Unmarshal(blob, dir); err != nil {
		return fetchedDir{}, err
	}
	return fetchedDir{
		raw: &capb.RawDirectoryWithDigest{Directory: blob, ResourceName: dirName.ToProto()},
		dir: dir,
	}, nil
}

func makeTreeCachePointer(seed string, directoryNode *rspb.ResourceName, digestFunction repb.DigestFunction_Value) (*digest.ResourceName, error) {
	buf := strings.NewReader(directoryNode.GetDigest().GetHash() + seed)
	d, err := digest.Compute(buf, digestFunction)
	if err != nil {
		return nil, err
	}
	instanceName := digest.GetTreeCacheInstanceName(d)
	// N.B: This is a AC digest, not a CAS one like the pointer below.
	return digest.NewResourceName(d, instanceName, rspb.CacheType_AC, digestFunction), nil
}

func makeTreeCacheDigest(digestFunction repb.DigestFunction_Value, buf []byte) (*digest.ResourceName, error) {
	d, err := digest.Compute(bytes.NewReader(buf), digestFunction)
	if err != nil {
		return nil, err
	}
	instanceName := digest.GetTreeCacheInstanceName(d)
	// N.B: This is a CAS digest, not an AC one like the pointer above.
	return digest.NewResourceName(d, instanceName, rspb.CacheType_CAS, digestFunction), nil
}

func (s *ContentAddressableStorageServer) cacheTreeNode(ctx context.Context, rootDir *capb.DirectoryWithDigest, treeCachePointer *digest.ResourceName, treeCache *capb.TreeCache, dedupe bool) error {
	rootCache, childCaches, err := splitTree(rootDir, treeCache)
	if err != nil {
		return nil
	}
	if dedupe {
		rootCache.Children = dedupeDirectories(rootCache.Children)
		for _, childCache := range childCaches {
			childCache.Children = dedupeDirectories(childCache.Children)
		}
	}

	allChildren := rootCache.GetChildren()
	for _, childCache := range childCaches {
		allChildren = append(allChildren, childCache.GetChildren()...)
	}
	if !isComplete(allChildren) {
		// incomplete tree cache error will be logged by `isComplete`.
		return nil
	}

	childBytesWritten := 0
	dirCount := len(rootCache.GetChildren())
	if len(childCaches) > 0 {
		mu := &sync.Mutex{}
		countedChildren := set.Set[string]{}
		eg, egCtx := errgroup.WithContext(ctx)
		for _, childCache := range childCaches {
			eg.Go(func() error {
				childBuf, err := proto.Marshal(childCache)
				if err != nil {
					return err
				}
				childBlob, err := makeTreeCacheDigest(treeCachePointer.GetDigestFunction(), childBuf)
				if err != nil {
					return err
				}
				rn := childBlob.ToProto()
				present, err := s.cache.Contains(egCtx, rn)
				if err != nil {
					return err
				}
				if !present {
					if err := s.cache.Set(egCtx, rn, childBuf); err != nil {
						return err
					}
					metrics.TreeCacheSplitWriteCount.Inc()
				}
				mu.Lock()
				defer mu.Unlock()
				if !present {
					childBytesWritten += len(childBuf)
				}
				// A split child under several paths is stored, and read, once.
				if hash := childBlob.GetDigest().GetHash(); !countedChildren.Contains(hash) {
					countedChildren.Add(hash)
					dirCount += len(childCache.GetChildren())
				}
				rootCache.TreeCacheChildren = append(rootCache.TreeCacheChildren, childBlob.ToProto())
				return nil
			})
		}
		if err := eg.Wait(); err != nil {
			return err
		}
		// The append order above depends on goroutine return order, so sort the
		// children to keep the serialized root TreeCache (and thus its digest)
		// deterministic for identical trees.
		slices.SortFunc(rootCache.TreeCacheChildren, func(a *rspb.ResourceName, b *rspb.ResourceName) int {
			return strings.Compare(a.GetDigest().GetHash(), b.GetDigest().GetHash())
		})
		rootCache.TreeCacheChildren = slices.CompactFunc(rootCache.TreeCacheChildren, dedupeResourceProtos)
	}

	buf, err := proto.Marshal(rootCache)
	if err != nil {
		return err
	}

	// We could store the entire tree cache entry in the action result, but
	// doing so would mean potentially storing a very large action. Instead
	// we write the tree cache entry contents to the CAS, and use a pointer
	// based only on the cached directory name to find it.
	treeCacheBlob, err := makeTreeCacheDigest(treeCachePointer.GetDigestFunction(), buf)
	if err != nil {
		return err
	}
	if err := s.cache.Set(ctx, treeCacheBlob.ToProto(), buf); err != nil {
		return err
	}
	pointerBuf, err := proto.Marshal(&capb.TreeCachePointer{
		TreeCacheDigest:   treeCacheBlob.GetDigest(),
		DirCount:          int64(dirCount),
		TreeCacheChildren: rootCache.GetTreeCacheChildren(),
	})
	if err != nil {
		return err
	}

	if err = s.cache.Set(ctx, treeCachePointer.ToProto(), pointerBuf); err == nil {
		metrics.TreeCacheSetCount.With(prometheus.Labels{
			metrics.TreeCacheSetStatus: "success",
		}).Inc()
		metrics.TreeCacheBytesTransferred.With(prometheus.Labels{
			metrics.TreeCacheOperation: "write",
		}).Add(float64(len(buf) + childBytesWritten))
	} else {
		if context.Cause(ctx) != nil && context.Cause(ctx) == context.DeadlineExceeded {
			metrics.TreeCacheSetCount.With(prometheus.Labels{
				metrics.TreeCacheSetStatus: "deadline_exceeded",
			}).Inc()
			log.Debugf("Could not set treeCache blob (extended context timed out): %s. TreeCache directory count: %d, split count: %d", context.Cause(ctx), len(treeCache.Children), len(childCaches))
		} else {
			metrics.TreeCacheSetCount.With(prometheus.Labels{
				metrics.TreeCacheSetStatus: "other_error",
			}).Inc()
			log.Debugf("Could not set treeCache blob (an error was thrown):  %s. TreeCache directory count: %d, split count: %d", err, len(treeCache.Children), len(childCaches))
		}
	}
	return nil
}

// decodedDirs returns dirs in decoded form for splitting, and their bytes by
// hash.
func decodedDirs(dirs []fetchedDir) ([]*capb.DirectoryWithDigest, map[string][]byte, error) {
	decoded := make([]*capb.DirectoryWithDigest, 0, len(dirs))
	rawByHash := make(map[string][]byte, len(dirs))
	for _, d := range dirs {
		if d.dir == nil {
			return nil, nil, status.InternalErrorf("directory %s was not decoded", d.raw.GetResourceName().GetDigest().GetHash())
		}
		decoded = append(decoded, &capb.DirectoryWithDigest{Directory: d.dir, ResourceName: d.raw.GetResourceName()})
		rawByHash[d.raw.GetResourceName().GetDigest().GetHash()] = d.raw.GetDirectory()
	}
	return decoded, rawByHash, nil
}

// toRawTreeCache re-attaches the stored bytes of tc's directories, so that
// writing a tree cache entry never re-encodes a Directory.
func toRawTreeCache(tc *capb.TreeCache, rawByHash map[string][]byte) (*capb.RawTreeCache, error) {
	out := &capb.RawTreeCache{
		Children:          make([]*capb.RawDirectoryWithDigest, 0, len(tc.GetChildren())),
		TreeCacheChildren: tc.GetTreeCacheChildren(),
	}
	for _, child := range tc.GetChildren() {
		raw, ok := rawByHash[child.GetResourceName().GetDigest().GetHash()]
		if !ok {
			return nil, status.InternalErrorf("no bytes for directory %s", child.GetResourceName().GetDigest().GetHash())
		}
		out.Children = append(out.Children, &capb.RawDirectoryWithDigest{Directory: raw, ResourceName: child.GetResourceName()})
	}
	return out, nil
}

// Copy of cacheTreeNode. The tree is split using the decoded directories; the
// entries are written from the original bytes.
func (s *ContentAddressableStorageServer) cacheRawTreeNode(ctx context.Context, rootDir fetchedDir, treeCachePointer *digest.ResourceName, dirs []fetchedDir, dedupe bool) error {
	decoded, rawByHash, err := decodedDirs(append([]fetchedDir{rootDir}, dirs...))
	if err != nil {
		return err
	}
	rootCache, childCaches, err := splitTree(decoded[0], &capb.TreeCache{Children: decoded[1:]})
	if err != nil {
		return nil
	}
	if dedupe {
		rootCache.Children = dedupeDirectories(rootCache.Children)
		for _, childCache := range childCaches {
			childCache.Children = dedupeDirectories(childCache.Children)
		}
	}

	allChildren := rootCache.GetChildren()
	for _, childCache := range childCaches {
		allChildren = append(allChildren, childCache.GetChildren()...)
	}
	if !isComplete(allChildren) {
		// incomplete tree cache error will be logged by `isComplete`.
		return nil
	}

	childBytesWritten := 0
	dirCount := len(rootCache.GetChildren())
	if len(childCaches) > 0 {
		mu := &sync.Mutex{}
		countedChildren := set.Set[string]{}
		eg, egCtx := errgroup.WithContext(ctx)
		for _, childCache := range childCaches {
			eg.Go(func() error {
				rawChildCache, err := toRawTreeCache(childCache, rawByHash)
				if err != nil {
					return err
				}
				childBuf, err := proto.Marshal(rawChildCache)
				if err != nil {
					return err
				}
				childBlob, err := makeTreeCacheDigest(treeCachePointer.GetDigestFunction(), childBuf)
				if err != nil {
					return err
				}
				rn := childBlob.ToProto()
				present, err := s.cache.Contains(egCtx, rn)
				if err != nil {
					return err
				}
				if !present {
					if err := s.cache.Set(egCtx, rn, childBuf); err != nil {
						return err
					}
					metrics.TreeCacheSplitWriteCount.Inc()
				}
				mu.Lock()
				defer mu.Unlock()
				if !present {
					childBytesWritten += len(childBuf)
				}
				// A split child under several paths is stored, and read, once.
				if hash := childBlob.GetDigest().GetHash(); !countedChildren.Contains(hash) {
					countedChildren.Add(hash)
					dirCount += len(childCache.GetChildren())
				}
				rootCache.TreeCacheChildren = append(rootCache.TreeCacheChildren, childBlob.ToProto())
				return nil
			})
		}
		if err := eg.Wait(); err != nil {
			return err
		}
		// The append order above depends on goroutine return order, so sort the
		// children to keep the serialized root TreeCache (and thus its digest)
		// deterministic for identical trees.
		slices.SortFunc(rootCache.TreeCacheChildren, func(a *rspb.ResourceName, b *rspb.ResourceName) int {
			return strings.Compare(a.GetDigest().GetHash(), b.GetDigest().GetHash())
		})
		rootCache.TreeCacheChildren = slices.CompactFunc(rootCache.TreeCacheChildren, dedupeResourceProtos)
	}

	rawRootCache, err := toRawTreeCache(rootCache, rawByHash)
	if err != nil {
		return err
	}
	buf, err := proto.Marshal(rawRootCache)
	if err != nil {
		return err
	}

	treeCacheBlob, err := makeTreeCacheDigest(treeCachePointer.GetDigestFunction(), buf)
	if err != nil {
		return err
	}
	if err := s.cache.Set(ctx, treeCacheBlob.ToProto(), buf); err != nil {
		return err
	}
	pointerBuf, err := proto.Marshal(&capb.TreeCachePointer{
		TreeCacheDigest:   treeCacheBlob.GetDigest(),
		DirCount:          int64(dirCount),
		TreeCacheChildren: rootCache.GetTreeCacheChildren(),
	})
	if err != nil {
		return err
	}

	if err = s.cache.Set(ctx, treeCachePointer.ToProto(), pointerBuf); err == nil {
		metrics.TreeCacheSetCount.With(prometheus.Labels{
			metrics.TreeCacheSetStatus: "success",
		}).Inc()
		metrics.TreeCacheBytesTransferred.With(prometheus.Labels{
			metrics.TreeCacheOperation: "write",
		}).Add(float64(len(buf) + childBytesWritten))
	} else {
		if context.Cause(ctx) != nil && context.Cause(ctx) == context.DeadlineExceeded {
			metrics.TreeCacheSetCount.With(prometheus.Labels{
				metrics.TreeCacheSetStatus: "deadline_exceeded",
			}).Inc()
			log.Debugf("Could not set treeCache blob (extended context timed out): %s. TreeCache directory count: %d, split count: %d", context.Cause(ctx), len(dirs), len(childCaches))
		} else {
			metrics.TreeCacheSetCount.With(prometheus.Labels{
				metrics.TreeCacheSetStatus: "other_error",
			}).Inc()
			log.Debugf("Could not set treeCache blob (an error was thrown):  %s. TreeCache directory count: %d, split count: %d", err, len(dirs), len(childCaches))
		}
	}
	return nil
}

// readTreeCache returns the TreeCache stored under rn and its serialized size.
func (s *ContentAddressableStorageServer) readTreeCache(ctx context.Context, rn *rspb.ResourceName) (*capb.TreeCache, int, error) {
	if rn.GetDigest().GetSizeBytes() < minPooledTreeCacheSizeBytes {
		// If the tree is small, a unary call is faster than a streaming one.
		data, err := s.cache.Get(ctx, rn)
		if err != nil {
			return nil, 0, err
		}
		return unmarshalTreeCache(data)
	}

	rc, err := s.cache.Reader(ctx, rn, 0, 0)
	if err != nil {
		return nil, 0, err
	}
	defer rc.Close()

	// Unmarshaling copies, so the buffer can be pooled. bytes.MinRead of
	// spare capacity lets io.Copy see EOF without growing the buffer.
	bufSize := digest.SafeBufferSize(rn, maxPooledTreeCacheBufSizeBytes) + bytes.MinRead
	pooled := treeCacheBufPool.Get(int64(bufSize))
	defer treeCacheBufPool.Put(pooled)
	buf := bytes.NewBuffer(pooled[:0])

	if _, err := io.Copy(buf, rc); err != nil {
		return nil, 0, err
	}
	return unmarshalTreeCache(buf.Bytes())
}

func unmarshalTreeCache(data []byte) (*capb.TreeCache, int, error) {
	treeCache := &capb.TreeCache{}
	if err := proto.Unmarshal(data, treeCache); err != nil {
		return nil, 0, err
	}
	return treeCache, len(data), nil
}

// Copy of readTreeCache.
func (s *ContentAddressableStorageServer) readRawTreeCache(ctx context.Context, rn *rspb.ResourceName) (*capb.RawTreeCache, int, error) {
	if rn.GetDigest().GetSizeBytes() < minPooledTreeCacheSizeBytes {
		data, err := s.cache.Get(ctx, rn)
		if err != nil {
			return nil, 0, err
		}
		return unmarshalRawTreeCache(data)
	}

	rc, err := s.cache.Reader(ctx, rn, 0, 0)
	if err != nil {
		return nil, 0, err
	}
	defer rc.Close()

	// Unmarshaling copies, so the buffer can be pooled. bytes.MinRead of
	// spare capacity lets io.Copy see EOF without growing the buffer.
	bufSize := digest.SafeBufferSize(rn, maxPooledTreeCacheBufSizeBytes) + bytes.MinRead
	pooled := treeCacheBufPool.Get(int64(bufSize))
	defer treeCacheBufPool.Put(pooled)
	buf := bytes.NewBuffer(pooled[:0])

	if _, err := io.Copy(buf, rc); err != nil {
		return nil, 0, err
	}
	return unmarshalRawTreeCache(buf.Bytes())
}

func unmarshalRawTreeCache(data []byte) (*capb.RawTreeCache, int, error) {
	treeCache := &capb.RawTreeCache{}
	if err := proto.Unmarshal(data, treeCache); err != nil {
		return nil, 0, err
	}
	return treeCache, len(data), nil
}

func (s *ContentAddressableStorageServer) readTreeCacheContents(ctx context.Context, treeCacheRN *digest.ResourceName) ([]*capb.DirectoryWithDigest, int, error) {
	treeCache, bytesRead, err := s.readTreeCache(ctx, treeCacheRN.ToProto())
	if err != nil {
		return nil, 0, status.NotFoundErrorf("tree-cache-not-found")
	}

	// If we split out any directories, we need to also fetch all of those.
	if len(treeCache.GetTreeCacheChildren()) > 0 {
		mu := &sync.Mutex{}
		eg, egCtx := errgroup.WithContext(ctx)
		for _, childTreeCache := range treeCache.GetTreeCacheChildren() {
			childRN := digest.ResourceNameFromProto(childTreeCache)
			eg.Go(func() error {
				extraKids, extraBytes, err := s.readTreeCacheContents(egCtx, childRN)
				if err != nil {
					if status.IsNotFoundError(err) {
						metrics.TreeCacheSplitLookupCount.With(prometheus.Labels{
							metrics.TreeCacheSplitLookupStatus: "miss",
						}).Inc()
					} else {
						metrics.TreeCacheSplitLookupCount.With(prometheus.Labels{
							metrics.TreeCacheSplitLookupStatus: "failure",
						}).Inc()
					}

					return err
				}
				metrics.TreeCacheSplitLookupCount.With(prometheus.Labels{
					metrics.TreeCacheSplitLookupStatus: "hit",
				}).Inc()
				mu.Lock()
				defer mu.Unlock()
				treeCache.Children = append(treeCache.Children, extraKids...)
				bytesRead += extraBytes
				return nil
			})
		}
		if err := eg.Wait(); err != nil {
			return nil, 0, err
		}
	}
	return treeCache.GetChildren(), bytesRead, nil
}

// Copy of readTreeCacheContents.
func (s *ContentAddressableStorageServer) readRawTreeCacheContents(ctx context.Context, treeCacheRN *digest.ResourceName) ([]*capb.RawDirectoryWithDigest, int, error) {
	treeCache, bytesRead, err := s.readRawTreeCache(ctx, treeCacheRN.ToProto())
	if err != nil {
		return nil, 0, status.NotFoundErrorf("tree-cache-not-found")
	}

	if len(treeCache.GetTreeCacheChildren()) > 0 {
		mu := &sync.Mutex{}
		eg, egCtx := errgroup.WithContext(ctx)
		for _, childTreeCache := range treeCache.GetTreeCacheChildren() {
			childRN := digest.ResourceNameFromProto(childTreeCache)
			eg.Go(func() error {
				extraKids, extraBytes, err := s.readRawTreeCacheContents(egCtx, childRN)
				if err != nil {
					if status.IsNotFoundError(err) {
						metrics.TreeCacheSplitLookupCount.With(prometheus.Labels{
							metrics.TreeCacheSplitLookupStatus: "miss",
						}).Inc()
					} else {
						metrics.TreeCacheSplitLookupCount.With(prometheus.Labels{
							metrics.TreeCacheSplitLookupStatus: "failure",
						}).Inc()
					}

					return err
				}
				metrics.TreeCacheSplitLookupCount.With(prometheus.Labels{
					metrics.TreeCacheSplitLookupStatus: "hit",
				}).Inc()
				mu.Lock()
				defer mu.Unlock()
				treeCache.Children = append(treeCache.Children, extraKids...)
				bytesRead += extraBytes
				return nil
			})
		}
		if err := eg.Wait(); err != nil {
			return nil, 0, err
		}
	}
	return treeCache.GetChildren(), bytesRead, nil
}

type treeCacheHit struct {
	rn           *digest.ResourceName
	sendAsDigest bool
	// nil if the contents weren't read, which only happens when sendAsDigest is set.
	dirs []*capb.DirectoryWithDigest
	// Whether the pointer is a legacy ActionResult. Implies that dirs is set.
	legacy bool
}

// Copy of treeCacheHit.
type rawTreeCacheHit struct {
	rn           *digest.ResourceName
	sendAsDigest bool
	// nil if the contents weren't read, which only happens when sendAsDigest is set.
	dirs []*capb.RawDirectoryWithDigest
	// Whether the pointer is a legacy ActionResult. Implies that dirs is set.
	legacy bool
}

func worthSendingAsDigest(dirCount int) bool {
	return dirCount >= *getTreeSubtreeMinDirCount
}

// Checks that the tree cache blob and all of its children exist.
// They can be evicted independently; if any is missing the entire tree cache is considered missing.
func (s *ContentAddressableStorageServer) checkTreeCacheBlobsExist(ctx context.Context, treeCacheRN *digest.ResourceName, ptr *capb.TreeCachePointer) error {
	rns := make([]*rspb.ResourceName, 0, 1+len(ptr.GetTreeCacheChildren()))
	rns = append(rns, treeCacheRN.ToProto())
	rns = append(rns, ptr.GetTreeCacheChildren()...)
	missing, err := s.cache.FindMissing(ctx, rns)
	if err != nil {
		return err
	}
	if len(missing) > 0 {
		return status.NotFoundErrorf("tree-cache-not-found")
	}
	return nil
}

// Reads a pointer (TreeCachePointer proto) from the cache.
// Currently contains a fallback for legacy cache entries, which were stored as ActionResults.
func (s *ContentAddressableStorageServer) readTreeCachePointer(ctx context.Context, treeCachePointer *digest.ResourceName) (*digest.ResourceName, *capb.TreeCachePointer, error) {
	pointerBuf, err := s.cache.Get(ctx, treeCachePointer.ToProto())
	if err != nil {
		return nil, nil, err
	}
	ptr := &capb.TreeCachePointer{}
	if err := proto.Unmarshal(pointerBuf, ptr); err == nil && ptr.GetTreeCacheDigest() != nil {
		treeCacheRN := digest.NewResourceName(ptr.GetTreeCacheDigest(), treeCachePointer.GetInstanceName(), rspb.CacheType_CAS, treeCachePointer.GetDigestFunction())
		return treeCacheRN, ptr, nil
	}
	// Pointers written by older servers are ActionResults. Remove this fallback
	// once the legacy rewrite has turned them over.
	ar := &repb.ActionResult{}
	if err := proto.Unmarshal(pointerBuf, ar); err != nil {
		return nil, nil, err
	}
	if len(ar.OutputFiles) == 0 || ar.OutputFiles[0].Path != digest.TreeCacheRemoteInstanceName {
		return nil, nil, status.NotFoundErrorf("tree-cache-not-found")
	}
	treeCacheRN := digest.NewResourceName(ar.OutputFiles[0].Digest, treeCachePointer.GetInstanceName(), rspb.CacheType_CAS, treeCachePointer.GetDigestFunction())
	return treeCacheRN, nil, nil
}

// Fetches a tree cache entry, returning a treeCacheHit if it (and all of its children) exist.
// If allowed (by skipReadAllowed), and if the cached directory is large enough, the contents are
// not actually read, and a digest is returned instead. Otherwise, the blob is read and returned in
// the hit.
func (s *ContentAddressableStorageServer) lookupCachedTreeNode(ctx context.Context, level int, treeCachePointer *digest.ResourceName, digestAllowed, skipReadAllowed bool) (*treeCacheHit, error) {
	levelLabel := fmt.Sprintf("%d", min(level, 12))
	miss := func() (*treeCacheHit, error) {
		metrics.TreeCacheLookupCount.With(prometheus.Labels{
			metrics.TreeCacheLookupStatus: "miss",
			metrics.TreeCacheLookupLevel:  levelLabel,
		}).Inc()
		return nil, status.NotFoundErrorf("tree-cache-not-found")
	}

	treeCacheRN, ptr, err := s.readTreeCachePointer(ctx, treeCachePointer)
	if err != nil {
		return miss()
	}
	hit := &treeCacheHit{rn: treeCacheRN, legacy: ptr == nil}
	bytesRead := 0
	contentsStatus := "skipped"

	// Fast path: we can skip reading, and this is large enough to return as a digest. Check for
	// existence and, if all blobs exist, return without actually reading the blob.
	if ptr != nil && skipReadAllowed && worthSendingAsDigest(int(ptr.GetDirCount())) {
		if err := s.checkTreeCacheBlobsExist(ctx, treeCacheRN, ptr); err != nil {
			return miss()
		}
		hit.sendAsDigest = true
	} else {
		// Slow path: read the full blob - either it is too small to use a digest, or the caller
		// has required a read.
		if hit.dirs, bytesRead, err = s.readTreeCacheContents(ctx, treeCacheRN); err != nil {
			return miss()
		}
		hit.sendAsDigest = digestAllowed && worthSendingAsDigest(len(hit.dirs))
		contentsStatus = "read"

		if ptr == nil && skipReadAllowed && hit.sendAsDigest {
			contentsStatus = "read_no_metadata"
		}
	}

	if hit.legacy {
		metrics.TreeCacheLegacyHitCount.Inc()
	}
	metrics.TreeCacheHitContentsCount.With(prometheus.Labels{
		metrics.TreeCacheContentsStatus: contentsStatus,
	}).Inc()
	metrics.TreeCacheLookupCount.With(prometheus.Labels{
		metrics.TreeCacheLookupStatus: "hit",
		metrics.TreeCacheLookupLevel:  levelLabel,
	}).Inc()
	metrics.TreeCacheBytesTransferred.With(prometheus.Labels{
		metrics.TreeCacheOperation: "read",
	}).Add(float64(bytesRead))
	return hit, nil
}

// Copy of lookupCachedTreeNode.
func (s *ContentAddressableStorageServer) lookupCachedRawTreeNode(ctx context.Context, level int, treeCachePointer *digest.ResourceName, digestAllowed, skipReadAllowed bool) (*rawTreeCacheHit, error) {
	levelLabel := fmt.Sprintf("%d", min(level, 12))
	miss := func() (*rawTreeCacheHit, error) {
		metrics.TreeCacheLookupCount.With(prometheus.Labels{
			metrics.TreeCacheLookupStatus: "miss",
			metrics.TreeCacheLookupLevel:  levelLabel,
		}).Inc()
		return nil, status.NotFoundErrorf("tree-cache-not-found")
	}

	treeCacheRN, ptr, err := s.readTreeCachePointer(ctx, treeCachePointer)
	if err != nil {
		return miss()
	}
	hit := &rawTreeCacheHit{rn: treeCacheRN, legacy: ptr == nil}
	bytesRead := 0
	contentsStatus := "skipped"

	if ptr != nil && skipReadAllowed && worthSendingAsDigest(int(ptr.GetDirCount())) {
		if err := s.checkTreeCacheBlobsExist(ctx, treeCacheRN, ptr); err != nil {
			return miss()
		}
		hit.sendAsDigest = true
	} else {
		if hit.dirs, bytesRead, err = s.readRawTreeCacheContents(ctx, treeCacheRN); err != nil {
			return miss()
		}
		hit.sendAsDigest = digestAllowed && worthSendingAsDigest(len(hit.dirs))
		contentsStatus = "read"

		if ptr == nil && skipReadAllowed && hit.sendAsDigest {
			contentsStatus = "read_no_metadata"
		}
	}

	if hit.legacy {
		metrics.TreeCacheLegacyHitCount.Inc()
	}
	metrics.TreeCacheHitContentsCount.With(prometheus.Labels{
		metrics.TreeCacheContentsStatus: contentsStatus,
	}).Inc()
	metrics.TreeCacheLookupCount.With(prometheus.Labels{
		metrics.TreeCacheLookupStatus: "hit",
		metrics.TreeCacheLookupLevel:  levelLabel,
	}).Inc()
	metrics.TreeCacheBytesTransferred.With(prometheus.Labels{
		metrics.TreeCacheOperation: "read",
	}).Add(float64(bytesRead))
	return hit, nil
}

func (s *ContentAddressableStorageServer) fetchDirectory(ctx context.Context, remoteInstanceName string, digestFunction repb.DigestFunction_Value, dd *capb.DirectoryWithDigest) ([]*capb.DirectoryWithDigest, error) {
	dir := dd.Directory
	if len(dir.Directories) == 0 {
		return nil, nil
	}
	subdirDigests := make([]*rspb.ResourceName, 0, len(dir.Directories))
	for _, dirNode := range dir.Directories {
		rn := digest.NewResourceName(dirNode.GetDigest(), remoteInstanceName, rspb.CacheType_CAS, digestFunction)
		if rn.IsEmpty() {
			continue
		}
		subdirDigests = append(subdirDigests, rn.ToProto())
	}
	rspMap, err := s.cache.GetMulti(ctx, subdirDigests)
	if err != nil {
		return nil, err
	}

	children := make([]*capb.DirectoryWithDigest, 0, len(subdirDigests))
	for _, rn := range subdirDigests {
		d := rn.GetDigest()
		blob, ok := rspMap[d]
		if !ok {
			return nil, digest.MissingDigestError(d)
		}
		subDir := &repb.Directory{}
		if err := proto.Unmarshal(blob, subDir); err != nil {
			return nil, err
		}
		if len(subDir.Directories) == 0 && len(subDir.Files) == 0 && len(subDir.Symlinks) == 0 {
			log.Warningf("Found empty directory for digest: %s blob: [%+v]", d.GetHash(), blob)
			return nil, status.NotFoundErrorf("Found empty directory for digest %s.", d.GetHash())
		}
		children = append(children, &capb.DirectoryWithDigest{Directory: subDir, ResourceName: rn})
	}
	return children, nil
}

// hitFetchedDirs wraps the contents of a tree cache hit, decoding them if
// decode is set.
func hitFetchedDirs(raws []*capb.RawDirectoryWithDigest, decode bool) ([]fetchedDir, error) {
	out := make([]fetchedDir, len(raws))
	for i, raw := range raws {
		out[i].raw = raw
		if decode {
			out[i].dir = &repb.Directory{}
			if err := proto.Unmarshal(raw.GetDirectory(), out[i].dir); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

// Copy of fetchDirectory.
func (s *ContentAddressableStorageServer) fetchDirectoryRaw(ctx context.Context, remoteInstanceName string, digestFunction repb.DigestFunction_Value, dd fetchedDir) ([]fetchedDir, error) {
	dir := dd.dir
	if len(dir.Directories) == 0 {
		return nil, nil
	}
	subdirDigests := make([]*rspb.ResourceName, 0, len(dir.Directories))
	for _, dirNode := range dir.Directories {
		rn := digest.NewResourceName(dirNode.GetDigest(), remoteInstanceName, rspb.CacheType_CAS, digestFunction)
		if rn.IsEmpty() {
			continue
		}
		subdirDigests = append(subdirDigests, rn.ToProto())
	}
	rspMap, err := s.cache.GetMulti(ctx, subdirDigests)
	if err != nil {
		return nil, err
	}

	children := make([]fetchedDir, 0, len(subdirDigests))
	for _, rn := range subdirDigests {
		d := rn.GetDigest()
		blob, ok := rspMap[d]
		if !ok {
			return nil, digest.MissingDigestError(d)
		}
		subDir := &repb.Directory{}
		if err := proto.Unmarshal(blob, subDir); err != nil {
			return nil, err
		}
		if len(subDir.Directories) == 0 && len(subDir.Files) == 0 && len(subDir.Symlinks) == 0 {
			log.Warningf("Found empty directory for digest: %s blob: [%+v]", d.GetHash(), blob)
			return nil, status.NotFoundErrorf("Found empty directory for digest %s.", d.GetHash())
		}
		children = append(children, fetchedDir{
			raw: &capb.RawDirectoryWithDigest{Directory: blob, ResourceName: rn},
			dir: subDir,
		})
	}
	return children, nil
}

func compareSubtrees(a *digest.ResourceName, b *digest.ResourceName) int {
	if hashCompare := strings.Compare(a.GetDigest().GetHash(), b.GetDigest().GetHash()); hashCompare != 0 {
		return hashCompare
	}
	aSize := a.GetDigest().GetSizeBytes()
	bSize := b.GetDigest().GetSizeBytes()
	if aSize == bSize {
		return 0
	} else if aSize > bSize {
		return 1
	} else {
		return -1
	}
}

func dedupeResources(a *digest.ResourceName, b *digest.ResourceName) bool {
	return a.GetDigest().GetHash() == b.GetDigest().GetHash() && a.GetDigest().GetSizeBytes() == b.GetDigest().GetSizeBytes()
}

func dedupeResourceProtos(a *rspb.ResourceName, b *rspb.ResourceName) bool {
	return a.GetDigest().GetHash() == b.GetDigest().GetHash() && a.GetDigest().GetSizeBytes() == b.GetDigest().GetSizeBytes()
}

// GetTree fetches the entire directory tree rooted at a node.
//
// This request must be targeted at a
// [Directory][build.bazel.remote.execution.v2.Directory] stored in the
// [ContentAddressableStorage][build.bazel.remote.execution.v2.ContentAddressableStorage]
// (CAS). The server will enumerate the `Directory` tree recursively and
// return every node descended from the root.
//
// The exact traversal order is unspecified and, unless retrieving subsequent
// pages from an earlier request, is not guaranteed to be stable across
// multiple invocations of `GetTree`.
//
// If part of the tree is missing from the CAS, the server will return the
// portion present and omit the rest.
//
// GetTree is called by the remote executors to download the list of all
// directories that are inputs to an action. For some actions with tens of
// thousands of inputs (think of a node_modules directory at a big company),
// this can be a significant number of directories. To do this as fast as
// possible, GetTree recursively walks the directory tree, spawning new
// goroutines on each branch. When downloading all of the directories within
// a directory, GetMulti is used to make one parallel request to the cache.
//
// Errors:
//
// * `NOT_FOUND`: The requested tree root is not present in the CAS.
func (s *ContentAddressableStorageServer) GetTree(req *repb.GetTreeRequest, stream repb.ContentAddressableStorage_GetTreeServer) error {
	rpcStart := time.Now()
	if req.RootDigest == nil {
		return status.InvalidArgumentError("RootDigest is required to GetTree")
	}
	rootDirRN := digest.NewResourceName(req.GetRootDigest(), req.GetInstanceName(), rspb.CacheType_CAS, req.GetDigestFunction())
	if rootDirRN.IsEmpty() {
		return nil
	}
	if remote_cache_config.BlackholeAnonymousRequests() && authutil.IsAnonymousRequest(stream.Context(), s.env.GetAuthenticator()) {
		return status.NotFoundError("tree root not found")
	}

	ctx, err := prefix.AttachUserPrefixToContext(stream.Context(), s.env.GetAuthenticator())
	if err != nil {
		return err
	}
	if getTreeRawDirectories.Get(ctx) {
		return s.getTreeRaw(ctx, req, stream, rootDirRN, rpcStart)
	}
	rootDir, err := s.fetchDir(ctx, rootDirRN)
	if err != nil {
		return err
	}

	mu := &sync.Mutex{}
	rsp := &repb.GetTreeResponse{}
	rspSizeBytes := int64(0)
	dirCount := 0
	fetchCount := 0
	fetchDuration := time.Duration(0)

	finishDir := func(dirWithDigest *capb.DirectoryWithDigest) error {
		mu.Lock()
		defer mu.Unlock()

		dir := dirWithDigest.Directory
		size := dirWithDigest.GetResourceName().GetDigest().GetSizeBytes()

		if rspSizeBytes+size > rpcutil.GRPCMaxSizeBytes {
			if err := stream.Send(rsp); err != nil {
				return err
			}
			rsp = &repb.GetTreeResponse{}
			rspSizeBytes = 0
		}
		rspSizeBytes += size
		rsp.Directories = append(rsp.Directories, dir)
		dirCount += 1
		return nil
	}

	cacheCtx, cacheCancel := background.ExtendContextForFinalization(ctx, 1*time.Second)
	cacheEG, cacheEGCtx := errgroup.WithContext(cacheCtx)
	// Finalize tree cache sets; but don't wait forever.
	defer func() {
		go func() {
			cacheEG.Wait()
			cacheCancel()
		}()
	}()

	type fetchResult struct {
		// If the root node of the tree was found in the TreeCache, this value
		// will be non-nil and contain the CAS RN of the whole tree.
		cachedRoot   *digest.ResourceName
		sendAsDigest bool
		// The trees that should be sent directly to the client (they are not
		// part of a cached subtree).  Note that when cachedRoot is set, this
		// slice will contain the entire tree, or be empty if its contents
		// were not read.
		mainDirectories []*capb.DirectoryWithDigest
		// Resource names pointing to subtrees that were found in the cache and
		// are considered big enough to be worth caching on the client side.
		cachedSubtrees []*digest.ResourceName
		// The directories contained in cachedSubtrees, kept for ancestor tree
		// cache writes. Every subtree is read if an ancestor in this request
		// writes a tree cache entry; otherwise skipped reads leave their
		// subtrees out.
		subtreeDirectories []*capb.DirectoryWithDigest
	}

	subtreesRequested := req.GetSendCachedSubtreeDigests()
	skipSubtreeFetch := subtreesRequested && getTreeSkipCachedSubtreeFetch.Get(ctx)
	seed := *treeCacheSeed
	legacyRewriteProbability := treeCacheLegacyRewriteProb.Get(ctx)
	admitOnSecondWalk := treeCacheAdmitOnSecondWalk.Get(ctx)
	var groupPrefix string
	if admitOnSecondWalk {
		if groupPrefix, err = prefix.UserPrefixFromContext(ctx); err != nil {
			return err
		}
	}

	var fetch func(ctx context.Context, dirWithDigest *capb.DirectoryWithDigest, level int, contentsNeeded bool) (*fetchResult, error)
	fetch = func(ctx context.Context, dirWithDigest *capb.DirectoryWithDigest, level int, contentsNeeded bool) (*fetchResult, error) {
		if len(dirWithDigest.GetDirectory().GetDirectories()) == 0 {
			return &fetchResult{
				mainDirectories: []*capb.DirectoryWithDigest{dirWithDigest},
			}, nil
		}

		treeCachePointer, err := makeTreeCachePointer(seed, dirWithDigest.GetResourceName(), req.GetDigestFunction())
		if err != nil {
			return nil, err
		}
		if *enableTreeCaching && level >= *minTreeCacheLevel {
			// The root is never sent as a digest.
			digestAllowed := subtreesRequested && level > 0
			skipReadAllowed := digestAllowed && skipSubtreeFetch && !contentsNeeded
			if hit, err := s.lookupCachedTreeNode(ctx, level, treeCachePointer, digestAllowed, skipReadAllowed); err == nil {
				if hit.legacy && rand.Float64() < legacyRewriteProbability {
					treeCache := &capb.TreeCache{Children: hit.dirs}
					dedupe := treeCacheDedupeEntries.Get(ctx)
					cacheEG.Go(func() error {
						return s.cacheTreeNode(cacheEGCtx, dirWithDigest, treeCachePointer, treeCache, dedupe)
					})
				}
				return &fetchResult{
					mainDirectories: hit.dirs,
					cachedRoot:      hit.rn,
					sendAsDigest:    hit.sendAsDigest,
				}, nil
			}
		}

		writeTreeCache := *enableTreeCaching && level >= *minTreeCacheLevel
		if writeTreeCache {
			if admitOnSecondWalk {
				var keyBuf [128]byte
				key := append(append(keyBuf[:0], groupPrefix...), treeCachePointer.GetDigest().GetHash()...)
				walkedBefore := s.walked.TestAndAdd(key)
				// If contentsNeeded is true, it means an ancestor is being written.
				// We don't cache children in the same request as an ancestor.
				writeTreeCache = walkedBefore && !contentsNeeded
			} else {
				writeTreeCache = rand.Float64() <= *treeCacheWriteProbability
			}
		}
		childContentsNeeded := contentsNeeded || writeTreeCache

		start := time.Now()
		children, err := s.fetchDirectory(ctx, req.GetInstanceName(), req.GetDigestFunction(), dirWithDigest)
		if err != nil {
			return nil, err
		}
		mu.Lock()
		fetchDuration += time.Since(start)
		fetchCount += 1
		mu.Unlock()

		allDescendents := make([]*capb.DirectoryWithDigest, 0, len(children))
		allDescendents = append(allDescendents, dirWithDigest)
		allCachedSubtrees := make([]*digest.ResourceName, 0)
		allCachedSubtreeContents := make([]*capb.DirectoryWithDigest, 0)

		leaves := children[:0]
		eg, egCtx := errgroup.WithContext(ctx)
		for _, childDirWithDigest := range children {
			if len(childDirWithDigest.GetDirectory().GetDirectories()) == 0 {
				leaves = append(leaves, childDirWithDigest)
				continue
			}
			l := level
			eg.Go(func() error {
				grandchild, err := fetch(egCtx, childDirWithDigest, l+1, childContentsNeeded)
				if err != nil {
					return err
				}
				mu.Lock()
				defer mu.Unlock()
				if grandchild.sendAsDigest {
					// This grandchild was cached--we are guaranteed that cachedSubtrees
					// will be empty (TreeCache entries are always complete), so we
					// record the subtree root for our response.  The contents (nil
					// unless read) are kept for ancestor tree cache writes.
					allCachedSubtrees = append(allCachedSubtrees, grandchild.cachedRoot)
					allCachedSubtreeContents = append(allCachedSubtreeContents, grandchild.mainDirectories...)
				} else {
					// Three possibilities here:
					// 0.  Subtrees aren't being requested; all contents will be in
					//     mainDirectories and we copy up.
					// 1.  The grandchild is cached, but small: all directories will be in
					//     mainDirectories, and cachedSubtrees will be empty.  We copy its
					//     contents to our response instead of sending it as a subtree.
					// 2.  The grandchild is not cached, but some of its own children might
					//     have been cached, so we will happily send those subtree RNs back
					//     to the client--we copy those upward (recursively) in addition to
					//     all of the uncached content in mainDirectories.
					allDescendents = append(allDescendents, grandchild.mainDirectories...)
					if len(grandchild.cachedSubtrees) > 0 {
						allCachedSubtrees = append(allCachedSubtrees, grandchild.cachedSubtrees...)
						allCachedSubtreeContents = append(allCachedSubtreeContents, grandchild.subtreeDirectories...)
					}
				}
				return nil
			})
		}
		if err := eg.Wait(); err != nil {
			return nil, err
		}
		allDescendents = append(allDescendents, leaves...)

		if writeTreeCache && (len(allDescendents)+len(allCachedSubtreeContents)) >= *minTreeCacheDescendents {
			treeCache := &capb.TreeCache{
				Children: slices.Concat(allDescendents, allCachedSubtreeContents),
			}
			dedupe := treeCacheDedupeEntries.Get(ctx)
			cacheEG.Go(func() error {
				return s.cacheTreeNode(cacheEGCtx, dirWithDigest, treeCachePointer, treeCache, dedupe)
			})
		}
		return &fetchResult{
			cachedRoot:         nil,
			mainDirectories:    allDescendents,
			cachedSubtrees:     allCachedSubtrees,
			subtreeDirectories: allCachedSubtreeContents,
		}, nil
	}

	// We can't send back a "subtree" for the root element, so there's no use in
	// checking if it was cached or not--and the tree is guaranteed to have all
	// nodes in it in that case as well.  This is a bit of a weird edge: we
	// don't optimize anything if the caller is requesting an identical tree to
	// a previous run, which can actually happen in cases like
	// `runs_per_test=100`.
	// TODO(jdhollen): find a decent workaround for the above comment.
	result, err := fetch(ctx, &capb.DirectoryWithDigest{
		Directory:    rootDir,
		ResourceName: rootDirRN.ToProto(),
	}, 0, false)
	if err != nil {
		return err
	}
	for _, dir := range result.mainDirectories {
		if err := finishDir(dir); err != nil {
			return err
		}
	}

	if len(result.cachedSubtrees) > 0 {
		// Sort and dedupe cached subtrees in case we ever want to cache this response somewhere.
		slices.SortFunc(result.cachedSubtrees, compareSubtrees)
		result.cachedSubtrees = slices.CompactFunc(result.cachedSubtrees, dedupeResources)
		rsp.Subtrees = make([]*repb.SubtreeResourceName, 0, len(result.cachedSubtrees))
		for _, st := range result.cachedSubtrees {
			rsp.Subtrees = append(rsp.Subtrees, &repb.SubtreeResourceName{
				Digest:         st.GetDigest(),
				InstanceName:   st.GetInstanceName(),
				DigestFunction: st.GetDigestFunction(),
				Compressor:     st.GetCompressor(),
			})
		}
		// Make sure we send all subtree data below.
		rspSizeBytes = 1
	}

	log.Debugf("GetTree sent %d dirs inline and %d cached subtrees, fetched across %d calls in cumulative %s (total time: %s)", dirCount, len(result.cachedSubtrees), fetchCount, fetchDuration, time.Since(rpcStart))
	if rspSizeBytes > 0 {
		return stream.Send(rsp)
	}
	return nil
}

// Copy of GetTree that sends capb.RawGetTreeResponse with SendMsg.
func (s *ContentAddressableStorageServer) getTreeRaw(ctx context.Context, req *repb.GetTreeRequest, stream repb.ContentAddressableStorage_GetTreeServer, rootDirRN *digest.ResourceName, rpcStart time.Time) error {
	rootDir, err := s.fetchDirRaw(ctx, rootDirRN)
	if err != nil {
		return err
	}

	mu := &sync.Mutex{}
	rsp := &capb.RawGetTreeResponse{}
	rspSizeBytes := int64(0)
	dirCount := 0
	fetchCount := 0
	fetchDuration := time.Duration(0)

	finishDir := func(dirWithDigest fetchedDir) error {
		mu.Lock()
		defer mu.Unlock()

		size := dirWithDigest.raw.GetResourceName().GetDigest().GetSizeBytes()

		if rspSizeBytes+size > rpcutil.GRPCMaxSizeBytes {
			if err := stream.SendMsg(rsp); err != nil {
				return err
			}
			rsp = &capb.RawGetTreeResponse{}
			rspSizeBytes = 0
		}
		rspSizeBytes += size
		rsp.Directories = append(rsp.Directories, dirWithDigest.raw.GetDirectory())
		dirCount += 1
		return nil
	}

	cacheCtx, cacheCancel := background.ExtendContextForFinalization(ctx, 1*time.Second)
	cacheEG, cacheEGCtx := errgroup.WithContext(cacheCtx)
	// Finalize tree cache sets; but don't wait forever.
	defer func() {
		go func() {
			cacheEG.Wait()
			cacheCancel()
		}()
	}()

	type fetchResult struct {
		// If the root node of the tree was found in the TreeCache, this value
		// will be non-nil and contain the CAS RN of the whole tree.
		cachedRoot   *digest.ResourceName
		sendAsDigest bool
		// The trees that should be sent directly to the client (they are not
		// part of a cached subtree).  Note that when cachedRoot is set, this
		// slice will contain the entire tree, or be empty if its contents
		// were not read.
		mainDirectories []fetchedDir
		// Resource names pointing to subtrees that were found in the cache and
		// are considered big enough to be worth caching on the client side.
		cachedSubtrees []*digest.ResourceName
		// The directories contained in cachedSubtrees, kept for ancestor tree
		// cache writes. Every subtree is read if an ancestor in this request
		// writes a tree cache entry; otherwise skipped reads leave their
		// subtrees out.
		subtreeDirectories []fetchedDir
	}

	subtreesRequested := req.GetSendCachedSubtreeDigests()
	skipSubtreeFetch := subtreesRequested && getTreeSkipCachedSubtreeFetch.Get(ctx)
	seed := *treeCacheSeed
	legacyRewriteProbability := treeCacheLegacyRewriteProb.Get(ctx)
	admitOnSecondWalk := treeCacheAdmitOnSecondWalk.Get(ctx)
	var groupPrefix string
	if admitOnSecondWalk {
		if groupPrefix, err = prefix.UserPrefixFromContext(ctx); err != nil {
			return err
		}
	}

	var fetch func(ctx context.Context, dirWithDigest fetchedDir, level int, contentsNeeded bool) (*fetchResult, error)
	fetch = func(ctx context.Context, dirWithDigest fetchedDir, level int, contentsNeeded bool) (*fetchResult, error) {
		if len(dirWithDigest.dir.GetDirectories()) == 0 {
			return &fetchResult{
				mainDirectories: []fetchedDir{dirWithDigest},
			}, nil
		}

		treeCachePointer, err := makeTreeCachePointer(seed, dirWithDigest.raw.GetResourceName(), req.GetDigestFunction())
		if err != nil {
			return nil, err
		}
		if *enableTreeCaching && level >= *minTreeCacheLevel {
			// The root is never sent as a digest.
			digestAllowed := subtreesRequested && level > 0
			skipReadAllowed := digestAllowed && skipSubtreeFetch && !contentsNeeded
			if hit, err := s.lookupCachedRawTreeNode(ctx, level, treeCachePointer, digestAllowed, skipReadAllowed); err == nil {
				rewrite := hit.legacy && rand.Float64() < legacyRewriteProbability
				// contentsNeeded means an ancestor writes a tree cache entry,
				// which needs these decoded.
				hitDirs, err := hitFetchedDirs(hit.dirs, contentsNeeded || rewrite)
				if err != nil {
					return nil, err
				}
				if rewrite {
					dedupe := treeCacheDedupeEntries.Get(ctx)
					cacheEG.Go(func() error {
						return s.cacheRawTreeNode(cacheEGCtx, dirWithDigest, treeCachePointer, hitDirs, dedupe)
					})
				}
				return &fetchResult{
					mainDirectories: hitDirs,
					cachedRoot:      hit.rn,
					sendAsDigest:    hit.sendAsDigest,
				}, nil
			}
		}

		writeTreeCache := *enableTreeCaching && level >= *minTreeCacheLevel
		if writeTreeCache {
			if admitOnSecondWalk {
				var keyBuf [128]byte
				key := append(append(keyBuf[:0], groupPrefix...), treeCachePointer.GetDigest().GetHash()...)
				walkedBefore := s.walked.TestAndAdd(key)
				// If contentsNeeded is true, it means an ancestor is being written.
				// We don't cache children in the same request as an ancestor.
				writeTreeCache = walkedBefore && !contentsNeeded
			} else {
				writeTreeCache = rand.Float64() <= *treeCacheWriteProbability
			}
		}
		childContentsNeeded := contentsNeeded || writeTreeCache

		start := time.Now()
		children, err := s.fetchDirectoryRaw(ctx, req.GetInstanceName(), req.GetDigestFunction(), dirWithDigest)
		if err != nil {
			return nil, err
		}
		mu.Lock()
		fetchDuration += time.Since(start)
		fetchCount += 1
		mu.Unlock()

		allDescendents := make([]fetchedDir, 0, len(children))
		allDescendents = append(allDescendents, dirWithDigest)
		allCachedSubtrees := make([]*digest.ResourceName, 0)
		allCachedSubtreeContents := make([]fetchedDir, 0)

		leaves := make([]fetchedDir, 0, len(children))
		eg, egCtx := errgroup.WithContext(ctx)
		for _, childDirWithDigest := range children {
			if len(childDirWithDigest.dir.GetDirectories()) == 0 {
				leaves = append(leaves, childDirWithDigest)
				continue
			}
			l := level
			eg.Go(func() error {
				grandchild, err := fetch(egCtx, childDirWithDigest, l+1, childContentsNeeded)
				if err != nil {
					return err
				}
				mu.Lock()
				defer mu.Unlock()
				if grandchild.sendAsDigest {
					// This grandchild was cached--we are guaranteed that cachedSubtrees
					// will be empty (TreeCache entries are always complete), so we
					// record the subtree root for our response.  The contents (nil
					// unless read) are kept for ancestor tree cache writes.
					allCachedSubtrees = append(allCachedSubtrees, grandchild.cachedRoot)
					allCachedSubtreeContents = append(allCachedSubtreeContents, grandchild.mainDirectories...)
				} else {
					// Three possibilities here:
					// 0.  Subtrees aren't being requested; all contents will be in
					//     mainDirectories and we copy up.
					// 1.  The grandchild is cached, but small: all directories will be in
					//     mainDirectories, and cachedSubtrees will be empty.  We copy its
					//     contents to our response instead of sending it as a subtree.
					// 2.  The grandchild is not cached, but some of its own children might
					//     have been cached, so we will happily send those subtree RNs back
					//     to the client--we copy those upward (recursively) in addition to
					//     all of the uncached content in mainDirectories.
					allDescendents = append(allDescendents, grandchild.mainDirectories...)
					if len(grandchild.cachedSubtrees) > 0 {
						allCachedSubtrees = append(allCachedSubtrees, grandchild.cachedSubtrees...)
						allCachedSubtreeContents = append(allCachedSubtreeContents, grandchild.subtreeDirectories...)
					}
				}
				return nil
			})
		}
		if err := eg.Wait(); err != nil {
			return nil, err
		}
		allDescendents = append(allDescendents, leaves...)

		if writeTreeCache && (len(allDescendents)+len(allCachedSubtreeContents)) >= *minTreeCacheDescendents {
			dirs := slices.Concat(allDescendents, allCachedSubtreeContents)
			dedupe := treeCacheDedupeEntries.Get(ctx)
			cacheEG.Go(func() error {
				return s.cacheRawTreeNode(cacheEGCtx, dirWithDigest, treeCachePointer, dirs, dedupe)
			})
		}
		return &fetchResult{
			cachedRoot:         nil,
			mainDirectories:    allDescendents,
			cachedSubtrees:     allCachedSubtrees,
			subtreeDirectories: allCachedSubtreeContents,
		}, nil
	}

	// We can't send back a "subtree" for the root element, so there's no use in
	// checking if it was cached or not--and the tree is guaranteed to have all
	// nodes in it in that case as well.
	result, err := fetch(ctx, rootDir, 0, false)
	if err != nil {
		return err
	}
	for _, dir := range result.mainDirectories {
		if err := finishDir(dir); err != nil {
			return err
		}
	}

	if len(result.cachedSubtrees) > 0 {
		// Sort and dedupe cached subtrees in case we ever want to cache this response somewhere.
		slices.SortFunc(result.cachedSubtrees, compareSubtrees)
		result.cachedSubtrees = slices.CompactFunc(result.cachedSubtrees, dedupeResources)
		rsp.Subtrees = make([]*repb.SubtreeResourceName, 0, len(result.cachedSubtrees))
		for _, st := range result.cachedSubtrees {
			rsp.Subtrees = append(rsp.Subtrees, &repb.SubtreeResourceName{
				Digest:         st.GetDigest(),
				InstanceName:   st.GetInstanceName(),
				DigestFunction: st.GetDigestFunction(),
				Compressor:     st.GetCompressor(),
			})
		}
		// Make sure we send all subtree data below.
		rspSizeBytes = 1
	}

	log.Debugf("GetTree sent %d dirs inline and %d cached subtrees, fetched across %d calls in cumulative %s (total time: %s)", dirCount, len(result.cachedSubtrees), fetchCount, fetchDuration, time.Since(rpcStart))
	if rspSizeBytes > 0 {
		return stream.SendMsg(rsp)
	}
	return nil
}

type FileCountHelper interface {
	GetChildCount(string) int64
}

func isEligibleForSplitting(dir *capb.DirectoryWithDigest, name string, fch FileCountHelper) bool {
	rn := dir.GetResourceName()
	if digest.IsEmptyHash(rn.GetDigest(), rn.GetDigestFunction()) {
		return false
	}
	return name == "node_modules" && fch.GetChildCount(dir.GetResourceName().GetDigest().GetHash()) > int64(*treeCacheSplittingMinSize)
}

// dedupeDirectories drops repeated digests in place, keeping the first
// occurrence and the order.
func dedupeDirectories(dirs []*capb.DirectoryWithDigest) []*capb.DirectoryWithDigest {
	seen := make(map[string]struct{}, len(dirs))
	return slices.DeleteFunc(dirs, func(d *capb.DirectoryWithDigest) bool {
		h := d.GetResourceName().GetDigest().GetHash()
		if _, ok := seen[h]; ok {
			return true
		}
		seen[h] = struct{}{}
		return false
	})
}

func makeTreeCacheFromSubtree(root *capb.DirectoryWithDigest, allDigests map[string]*capb.DirectoryWithDigest) (*capb.TreeCache, error) {
	out := &capb.TreeCache{}

	var traverse func(current *capb.DirectoryWithDigest) error
	traverse = func(current *capb.DirectoryWithDigest) error {
		rn := current.GetResourceName()
		if digest.IsEmptyHash(rn.GetDigest(), rn.GetDigestFunction()) {
			return nil
		}
		out.Children = append(out.Children, current)

		for _, child := range current.GetDirectory().GetDirectories() {
			if digest.IsEmptyHash(child.GetDigest(), rn.GetDigestFunction()) {
				continue
			}
			childDir, ok := allDigests[child.GetDigest().GetHash()]
			if !ok {
				return status.NotFoundError("incomplete subtree")
			}
			err := traverse(childDir)
			if err != nil {
				return err
			}
		}
		return nil
	}

	if err := traverse(root); err != nil {
		return nil, err
	}

	slices.SortFunc(out.Children, func(a *capb.DirectoryWithDigest, b *capb.DirectoryWithDigest) int {
		return strings.Compare(a.GetResourceName().GetDigest().GetHash(), b.GetResourceName().GetDigest().GetHash())
	})
	return out, nil
}

func splitTree(rootDir *capb.DirectoryWithDigest, cache *capb.TreeCache) (*capb.TreeCache, []*capb.TreeCache, error) {
	allDigests := make(map[string]*capb.DirectoryWithDigest, len(cache.GetChildren()))
	counter := directory_size.NewDirectorySizeCounter(rootDir.GetResourceName().GetDigestFunction())
	for _, child := range cache.GetChildren() {
		rn := child.GetResourceName()
		if digest.IsEmptyHash(rn.GetDigest(), rn.GetDigestFunction()) {
			continue
		}
		allDigests[rn.GetDigest().GetHash()] = child
		counter.AddDirWithDigest(child.GetResourceName().GetDigest(), child.GetDirectory())
	}

	rootTree := &capb.TreeCache{Children: []*capb.DirectoryWithDigest{rootDir}}
	childTrees := make([]*capb.TreeCache, 0)

	var traverseForSplitting func(current *capb.DirectoryWithDigest, name string) error
	traverseForSplitting = func(current *capb.DirectoryWithDigest, name string) error {
		if isEligibleForSplitting(current, name, counter) {
			childTree, err := makeTreeCacheFromSubtree(current, allDigests)
			if err != nil {
				return err
			}
			childTrees = append(childTrees, childTree)
			return nil
		} else {
			rn := current.GetResourceName()
			if digest.IsEmptyHash(rn.GetDigest(), rn.GetDigestFunction()) {
				return nil
			}
			rootTree.Children = append(rootTree.Children, current)
			for _, childDirNode := range current.GetDirectory().GetDirectories() {
				if digest.IsEmptyHash(childDirNode.GetDigest(), current.GetResourceName().GetDigestFunction()) {
					continue
				}
				childDir, ok := allDigests[childDirNode.GetDigest().GetHash()]
				if !ok {
					return status.NotFoundError("incomplete subtree")
				}
				if err := traverseForSplitting(childDir, childDirNode.GetName()); err != nil {
					return err
				}
			}
			return nil
		}
	}

	for _, childDirNode := range rootDir.GetDirectory().GetDirectories() {
		if digest.IsEmptyHash(childDirNode.GetDigest(), rootDir.GetResourceName().GetDigestFunction()) {
			continue
		}
		childDir, ok := allDigests[childDirNode.GetDigest().GetHash()]
		if !ok {
			return nil, nil, status.NotFoundError("incomplete subtree")
		}

		if err := traverseForSplitting(childDir, childDirNode.GetName()); err != nil {
			return nil, nil, err
		}
	}

	// TODO(jdhollen): Track split out digests + avoid re-splitting

	return rootTree, childTrees, nil
}

func isComplete(children []*capb.DirectoryWithDigest) bool {
	allDigests := make(map[string]*capb.DirectoryWithDigest, len(children))
	for _, child := range children {
		rn := child.GetResourceName()
		if digest.IsEmptyHash(rn.GetDigest(), rn.GetDigestFunction()) {
			continue
		}
		allDigests[rn.GetDigest().GetHash()] = child
	}
	for _, child := range allDigests {
		dir := child.Directory
		rn := child.GetResourceName()
		if len(dir.Directories) == 0 && len(dir.Files) == 0 && len(dir.Symlinks) == 0 {
			log.Warningf("corrupted tree: empty dir: %+v, digest: %q", dir, rn.GetDigest().GetHash())
			return false
		}
		for _, dirNode := range child.GetDirectory().GetDirectories() {
			if digest.IsEmptyHash(dirNode.GetDigest(), rn.GetDigestFunction()) {
				continue
			}
			if _, ok := allDigests[dirNode.GetDigest().GetHash()]; !ok {
				log.Warningf("incomplete tree: (missing digest: %q), allDigests: %+v", dirNode.GetDigest().GetHash(), allDigests)
				return false
			}
		}
	}
	return true
}

// SpliceBlob is used to tell the server how it can assemble a blob from a list of CAS digests.
// The server will verify the chunks assembled from the digests match the expected blob digest.
func (s *ContentAddressableStorageServer) SpliceBlob(ctx context.Context, req *repb.SpliceBlobRequest) (*repb.SpliceBlobResponse, error) {
	start := time.Now()
	rsp, err := s.spliceBlob(ctx, req)
	if err != nil {
		log.CtxInfof(ctx, "SpliceBlob failed: %v", err)
	}
	metrics.SpliceBlobDurationUsec.With(prometheus.Labels{
		metrics.StatusHumanReadableLabel: status.MetricsLabel(err),
	}).Observe(float64(time.Since(start).Microseconds()))
	return rsp, err
}

func (s *ContentAddressableStorageServer) spliceBlob(ctx context.Context, req *repb.SpliceBlobRequest) (*repb.SpliceBlobResponse, error) {
	if remote_cache_config.BlackholeAnonymousRequests() && authutil.IsAnonymousRequest(ctx, s.env.GetAuthenticator()) {
		return &repb.SpliceBlobResponse{
			BlobDigest: req.GetBlobDigest(),
		}, nil
	}
	ctx, err := prefix.AttachUserPrefixToContext(ctx, s.env.GetAuthenticator())
	if err != nil {
		return nil, err
	}

	canWrite, err := capabilities.IsGranted(ctx, s.env.GetAuthenticator(), cappb.Capability_CACHE_WRITE|cappb.Capability_CAS_WRITE)
	if err != nil {
		return nil, err
	}
	if !canWrite {
		// For read-only API keys, behave like a no-op success to be consistent with
		// other write methods (e.g. UpdateActionResult, BatchUpdateBlobs) and avoid
		// breaking builds that rely on read-only credentials.
		return &repb.SpliceBlobResponse{
			BlobDigest: req.GetBlobDigest(),
		}, nil
	}

	if cf := req.GetChunkingFunction(); cf != repb.ChunkingFunction_UNKNOWN && cf != repb.ChunkingFunction_FAST_CDC_2020 {
		return nil, status.InvalidArgumentErrorf("unsupported chunking function %v in request %s", cf, req)
	}

	if req.GetBlobDigest() == nil {
		return nil, status.UnimplementedErrorf("SpliceBlob with no blob_digest is not supported. Request: %s", req)
	}
	if nDigests := len(req.GetChunkDigests()); nDigests == 0 {
		return nil, status.InvalidArgumentErrorf("chunk_digests cannot be empty in request %s", req)
	} else if nDigests == 1 {
		return nil, status.UnimplementedErrorf("SpliceBlob with only one chunk is not supported. Request: %s", req)
	}

	manifest := &chunking.Manifest{
		BlobDigest:     req.GetBlobDigest(),
		ChunkDigests:   req.GetChunkDigests(),
		InstanceName:   req.GetInstanceName(),
		DigestFunction: req.GetDigestFunction(),
	}

	skipValidation := cdc.IsSpliceWithoutValidation(ctx) && s.isTrustedSpliceClient(ctx)

	validation := metrics.SpliceBlobValidationFull
	if skipValidation {
		validation = metrics.SpliceBlobValidationSkipped
	}
	metrics.SpliceBlobCount.With(prometheus.Labels{
		metrics.SpliceBlobValidation: validation,
		metrics.GroupID:              s.groupIDForMetrics(ctx),
	}).Inc()

	if skipValidation {
		err = manifest.StoreWithoutContentVerification(ctx, s.cache)
	} else {
		err = manifest.Store(ctx, s.cache)
	}
	if err != nil {
		return nil, err
	}

	return &repb.SpliceBlobResponse{
		BlobDigest: req.GetBlobDigest(),
	}, nil
}

func (s *ContentAddressableStorageServer) groupIDForMetrics(ctx context.Context) string {
	if a := s.env.GetAuthenticator(); a != nil {
		if u, err := a.AuthenticatedUser(ctx); err == nil {
			return u.GetGroupID()
		}
	}
	return interfaces.AuthAnonymousUser
}

// isTrustedSpliceClient reports whether the caller presented a validated
// executor or cache-proxy client identity.
func (s *ContentAddressableStorageServer) isTrustedSpliceClient(ctx context.Context) bool {
	cis := s.env.GetClientIdentityService()
	if cis == nil {
		return false
	}
	identity, err := cis.IdentityFromContext(ctx)
	if err != nil || identity == nil {
		return false
	}
	return identity.Client == interfaces.ClientIdentityExecutor ||
		identity.Client == interfaces.ClientIdentityCacheProxy
}

func (s *ContentAddressableStorageServer) readChunkedBlob(ctx context.Context, blobDigest *repb.Digest, instanceName string, digestFunction repb.DigestFunction_Value, readZstd bool) ([]byte, error) {
	if blobDigest.GetSizeBytes() > rpcutil.GRPCMaxSizeBytes {
		return nil, status.NotFoundErrorf("blob %s not found", blobDigest.GetHash())
	}
	compressor := repb.Compressor_IDENTITY
	if readZstd {
		compressor = repb.Compressor_ZSTD
	}
	return chunking.GetBlob(ctx, s.cache, blobDigest, instanceName, digestFunction, compressor)
}

// SplitBlob is used to get the digests of the chunks that make up a blob. Clients can then see if
// any chunks are available locally to reduce download from the remote CAS.
func (s *ContentAddressableStorageServer) SplitBlob(ctx context.Context, req *repb.SplitBlobRequest) (*repb.SplitBlobResponse, error) {
	resp, err := s.splitBlob(ctx, req)
	if err != nil {
		if status.IsNotFoundError(err) {
			log.CtxDebugf(ctx, "SplitBlob failed: %v", err)
		} else {
			log.CtxWarningf(ctx, "SplitBlob failed: %v", err)
		}
	}
	return resp, err
}

func (s *ContentAddressableStorageServer) GetChunkMapping(req *repb.GetChunkMappingRequest, stream repb.ContentAddressableStorage_GetChunkMappingServer) error {
	return status.UnimplementedError("GetChunkMapping RPC is not currently implemented")
}

func (s *ContentAddressableStorageServer) RegisterChunkMapping(stream repb.ContentAddressableStorage_RegisterChunkMappingServer) error {
	return status.UnimplementedError("RegisterChunkMapping RPC is not currently implemented")
}

func (s *ContentAddressableStorageServer) splitBlob(ctx context.Context, req *repb.SplitBlobRequest) (*repb.SplitBlobResponse, error) {
	if remote_cache_config.BlackholeAnonymousRequests() && authutil.IsAnonymousRequest(ctx, s.env.GetAuthenticator()) {
		return nil, status.NotFoundError("blob not found")
	}
	ctx, err := prefix.AttachUserPrefixToContext(ctx, s.env.GetAuthenticator())
	if err != nil {
		return nil, err
	}

	cf := req.GetChunkingFunction()
	if cf != repb.ChunkingFunction_UNKNOWN && cf != repb.ChunkingFunction_FAST_CDC_2020 {
		return nil, status.InvalidArgumentErrorf("unsupported chunking function %v in request %s", cf, req)
	}

	if req.GetBlobDigest() == nil {
		return nil, status.InvalidArgumentErrorf("blob_digest is required in request %s", req)
	}

	manifest, err := chunking.LoadManifest(ctx, s.cache, req.GetBlobDigest(), req.GetInstanceName(), req.GetDigestFunction())
	if err != nil {
		return nil, err
	}

	fmReq := manifest.ToFindMissingBlobsRequest()
	fmReq.Purpose = repb.FindMissingBlobsRequest_CAS_SPLIT_BLOB
	if resp, err := s.FindMissingBlobs(ctx, fmReq); err != nil {
		return nil, err
	} else if len(resp.GetMissingBlobDigests()) > 0 {
		return nil, status.NotFoundErrorf("required chunks not found in CAS: %s", chunking.DigestsSummary(resp.GetMissingBlobDigests()))
	}
	return manifest.ToSplitBlobResponse(), nil
}
