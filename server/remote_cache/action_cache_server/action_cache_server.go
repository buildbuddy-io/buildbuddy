package action_cache_server

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strings"
	"sync"

	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/hostid"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/chunking"
	remote_cache_config "github.com/buildbuddy-io/buildbuddy/server/remote_cache/config"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/bazel_request"
	"github.com/buildbuddy-io/buildbuddy/server/util/capabilities"
	"github.com/buildbuddy-io/buildbuddy/server/util/expflag"
	"github.com/buildbuddy-io/buildbuddy/server/util/findmissing"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/grpc_compression"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/prefix"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/types/known/anypb"

	cappb "github.com/buildbuddy-io/buildbuddy/proto/capability"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rspb "github.com/buildbuddy-io/buildbuddy/proto/resource"
)

var (
	checkClientActionResultDigests = flag.Bool("cache.check_client_action_result_digests", false, "If true, the server will check (and honor) the bb-specific cached_action_result_digest field on ActionCache.getActionResult requests to reduce bandwidth")
	recordOrigin                   = flag.Bool("cache.record_action_result_origin", true, "If true, the origin of the action result will be added to it's auxiliary metadata.")

	maxChunkedOutputTreeSizeBytes = expflag.Int64("cache.max_chunked_output_tree_size_bytes", 8*1024*1024, "Maximum size of a chunked output directory Tree that ActionResult validation will reassemble in memory. Larger chunked Trees are treated as cache misses.")
)

// chunkCheckConcurrency bounds how many chunked-manifest fallback lookups
// checkFilesExist performs in parallel. Each lookup issues independent cache
// reads, so the work is I/O-bound.
const chunkCheckConcurrency = 8

// Set high enough to avoid affecting normal requests while still preventing
// abusive fan-out.
const chunkedTreeReadConcurrency = 32

type ActionCacheServer struct {
	env   environment.Env
	cache interfaces.Cache
}

func Register(env *real_environment.RealEnv) error {
	// OPTIONAL CACHE API -- only enable if configured.
	if env.GetCache() == nil {
		return nil
	}
	actionCacheServer, err := NewActionCacheServer(env)
	if err != nil {
		return status.InternalErrorf("Error initializing ActionCacheServer: %s", err)
	}
	env.SetActionCacheServer(actionCacheServer)
	return nil
}

func NewActionCacheServer(env environment.Env) (*ActionCacheServer, error) {
	cache := env.GetCache()
	if cache == nil {
		return nil, fmt.Errorf("A cache is required to enable the ActionCacheServer")
	}
	return &ActionCacheServer{
		env:   env,
		cache: cache,
	}, nil
}

func checkFilesExist(ctx context.Context, cache interfaces.Cache, instanceName string, digestFunction repb.DigestFunction_Value, maxChunkSizeBytes int64, digests []*rspb.ResourceName) error {
	missing, err := cache.FindMissing(findmissing.ContextWithPurpose(ctx, repb.FindMissingBlobsRequest_AC_VALIDATION), digests)
	if err != nil {
		return err
	}
	if len(missing) == 0 {
		return nil
	}
	for _, d := range missing {
		if d.GetSizeBytes() <= maxChunkSizeBytes {
			return status.NotFoundErrorf("ActionResult blob %q not found in cache", digest.String(d))
		}
	}
	checker := chunking.NewMissingChunkChecker(cache, repb.FindMissingBlobsRequest_AC_MISSING_CHUNK_VALIDATION)
	eg, egCtx := errgroup.WithContext(ctx)
	eg.SetLimit(chunkCheckConcurrency)
	for _, d := range missing {
		eg.Go(func() error {
			manifest, err := chunking.LoadManifest(egCtx, cache, d, instanceName, digestFunction)
			if err != nil {
				return status.WrapErrorf(err, "ActionResult blob %q: load chunk manifest", digest.String(d))
			}
			anyMissing, err := checker.AnyChunkMissing(egCtx, manifest)
			if err != nil {
				return status.WrapErrorf(err, "ActionResult blob %q: failed to check chunks", digest.String(d))
			}
			if anyMissing {
				return status.NotFoundErrorf("ActionResult blob %q: missing chunks", digest.String(d))
			}
			return nil
		})
	}
	return eg.Wait()
}

func readOutputTree(ctx context.Context, cache interfaces.Cache, instanceName string, digestFunction repb.DigestFunction_Value, maxChunkSizeBytes int64, chunkedReadLimiter *semaphore.Weighted, treeDigest *repb.Digest) (*repb.Tree, error) {
	rn := digest.NewResourceName(treeDigest, instanceName, rspb.CacheType_CAS, digestFunction).ToProto()
	blob, err := cache.Get(ctx, rn)
	if err != nil {
		isNotFound := status.IsNotFoundError(err) || os.IsNotExist(err)
		treeSizeBytes := treeDigest.GetSizeBytes()
		if !isNotFound || treeSizeBytes <= maxChunkSizeBytes {
			return nil, err
		}
		maxTreeSizeBytes := maxChunkedOutputTreeSizeBytes.Get(ctx)
		if treeSizeBytes > maxTreeSizeBytes {
			log.CtxInfof(ctx, "ActionResult validation rejected output Tree: size_bytes=%d exceeds max_chunked_output_tree_size_bytes=%d", treeSizeBytes, maxTreeSizeBytes)
			return nil, err
		}
		// Avoid unbounded fan-out across chunked Tree reconstructions.
		if err := chunkedReadLimiter.Acquire(ctx, 1); err != nil {
			return nil, err
		}
		defer chunkedReadLimiter.Release(1)
		blob, err = chunking.GetBlob(ctx, cache, treeDigest, instanceName, rn.GetDigestFunction(), repb.Compressor_IDENTITY)
		if err != nil {
			return nil, err
		}
		computedDigest, err := digest.Compute(bytes.NewReader(blob), rn.GetDigestFunction())
		if err != nil {
			return nil, err
		}
		if !digest.Equal(computedDigest, treeDigest) {
			return nil, status.DataLossErrorf("reconstructed output Tree digest %s does not match expected %s", digest.String(computedDigest), digest.String(treeDigest))
		}
	}
	tree := &repb.Tree{}
	if err := proto.Unmarshal(blob, tree); err != nil {
		return nil, err
	}
	return tree, nil
}

func ValidateActionResult(ctx context.Context, cache interfaces.Cache, remoteInstanceName string, digestFunction repb.DigestFunction_Value, r *repb.ActionResult) error {
	maxChunkSizeBytes := chunking.MaxChunkSizeBytes()
	outputFileDigests := make([]*rspb.ResourceName, 0, len(r.OutputFiles))
	mu := &sync.Mutex{}
	appendDigest := func(d *repb.Digest) {
		if d != nil && d.GetSizeBytes() > 0 {
			mu.Lock()
			rn := digest.NewResourceName(d, remoteInstanceName, rspb.CacheType_CAS, digestFunction).ToProto()
			outputFileDigests = append(outputFileDigests, rn)
			mu.Unlock()
		}
	}
	for _, f := range r.OutputFiles {
		appendDigest(f.GetDigest())
	}
	appendDigest(r.GetStdoutDigest())
	appendDigest(r.GetStderrDigest())

	g, gCtx := errgroup.WithContext(ctx)
	chunkedTreeReadLimiter := semaphore.NewWeighted(chunkedTreeReadConcurrency)
	for _, d := range r.OutputDirectories {
		dc := d
		g.Go(func() error {
			tree, err := readOutputTree(gCtx, cache, remoteInstanceName, digestFunction, maxChunkSizeBytes, chunkedTreeReadLimiter, dc.GetTreeDigest())
			if err != nil {
				return err
			}
			for _, f := range tree.GetRoot().GetFiles() {
				appendDigest(f.GetDigest())
			}
			for _, dir := range tree.GetChildren() {
				for _, f := range dir.GetFiles() {
					appendDigest(f.GetDigest())
				}
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}

	return checkFilesExist(ctx, cache, remoteInstanceName, digestFunction, maxChunkSizeBytes, outputFileDigests)
}

func setWorkerMetadata(ar *repb.ActionResult) {
	if ar.ExecutionMetadata == nil {
		ar.ExecutionMetadata = &repb.ExecutedActionMetadata{
			// This will return the Host ID in the normal case and
			// fall back to a safe ID if permissions don't allow a
			// Host ID. Don't warn in that case because this func is
			// called on every UpdateActionResult, and the
			// consequences of this ID changing are none.
			Worker: hostid.GetFailsafeHostID(""),
		}
	}
}

func setOriginMetadata(ar *repb.ActionResult, rm *repb.RequestMetadata) error {
	if !*recordOrigin {
		return nil
	}
	if ar == nil {
		return nil
	}
	invocationID := rm.GetToolInvocationId()
	if invocationID == "" {
		return nil
	}

	om := &repb.OriginMetadata{InvocationId: invocationID}
	am, err := anypb.New(om)
	if err != nil {
		return err
	}
	if ar.GetExecutionMetadata() == nil {
		ar.ExecutionMetadata = &repb.ExecutedActionMetadata{}
	}
	ar.GetExecutionMetadata().AuxiliaryMetadata = append(ar.GetExecutionMetadata().GetAuxiliaryMetadata(), am)
	return nil
}

// RecordActionResultOriginEnabled reports whether origin metadata should be recorded
// and exposed to clients.
func RecordActionResultOriginEnabled() bool {
	return *recordOrigin
}

func (s *ActionCacheServer) fetchActionResult(ctx context.Context, rn *digest.ACResourceName, req *repb.GetActionResultRequest) (*repb.ActionResult, *repb.ExecutedActionMetadata, int64, error) {
	blob, err := s.cache.Get(ctx, rn.ToProto())
	if err != nil {
		return nil, nil, 0, status.NotFoundErrorf("ActionResult (%s) not found: %s", req.GetActionDigest(), err)
	}

	rsp := &repb.ActionResult{}
	if err := proto.Unmarshal(blob, rsp); err != nil {
		return nil, nil, 0, err
	}

	if err := ValidateActionResult(ctx, s.cache, req.GetInstanceName(), req.GetDigestFunction(), rsp); err != nil {
		return nil, nil, 0, status.NotFoundErrorf("ActionResult (%s) not found: %s", req.GetActionDigest(), err)
	}
	if !req.GetIncludeTimelineData() && rsp.GetExecutionMetadata().GetUsageStats() != nil {
		rsp.GetExecutionMetadata().GetUsageStats().Timeline = nil
	}

	// Measure the ActionResult before inlining outputs: inlined outputs are
	// tracked as individual CAS downloads, so their bytes must not also count
	// towards the ActionResult download.
	resultSizeBytes := int64(proto.Size(rsp))

	// The default limit on incoming gRPC messages is 4MB and Bazel doesn't
	// change it.
	if err := s.maybeInlineOutputs(ctx, req, rsp, 4*1024*1024); err != nil {
		return nil, nil, 0, err
	}

	// See if the caller specified a cached value.  If they did and it matches
	// the full response that we just computed, then we won't bother sending the
	// data, and instead just tell the caller that their cache is correct.
	if *checkClientActionResultDigests && req.GetCachedActionResultDigest().GetHash() != "" {
		d, err := digest.ComputeForMessage(rsp, req.GetDigestFunction())
		if err != nil {
			return nil, nil, 0, err
		}
		// NOTE: To avoid double-counting AC hits, callers that specify a
		// cached_action_result_digest don't do hit tracking on their own.  This
		// means we need to track the full response size here instead.

		originalMetadata := rsp.GetExecutionMetadata()

		// Now that we've tracked size and metadata, wipe out the response.
		if proto.Equal(req.GetCachedActionResultDigest(), d) {
			rsp = &repb.ActionResult{
				ActionResultDigest: d,
			}
		}
		return rsp, originalMetadata, resultSizeBytes, nil
	}

	return rsp, rsp.GetExecutionMetadata(), resultSizeBytes, nil
}

// Below this size, the fixed overhead of compression tends to make the
// compressed contents larger than the original.
const minInlinedBytesToCompress = 100

// MaybeCompressInlinedOutputs compresses the GetActionResult response if
// it contains enough inlined stdout, stderr and output file contents to make
// that worthwhile.
//
// REAPI doesn't support compression for inlined outputs, so this uses gRPC's
// per-message compression instead.
func MaybeCompressInlinedOutputs(ctx context.Context, ar *repb.ActionResult) {
	inlinedBytes := int64(len(ar.GetStdoutRaw()) + len(ar.GetStderrRaw()))
	for _, f := range ar.GetOutputFiles() {
		inlinedBytes += int64(len(f.GetContents()))
	}
	if inlinedBytes >= minInlinedBytesToCompress {
		grpc_compression.CompressResponse(ctx)
	}
}

// Retrieve a cached execution result.
//
// Implementations SHOULD ensure that any blobs referenced from the
// [ContentAddressableStorage][build.bazel.remote.execution.v2.ContentAddressableStorage]
// are available at the time of returning the
// [ActionResult][build.bazel.remote.execution.v2.ActionResult] and will be
// for some period of time afterwards. The TTLs of the referenced blobs SHOULD be increased
// if necessary and applicable.
//
// Errors:
//
// * `NOT_FOUND`: The requested `ActionResult` is not in the cache.
func (s *ActionCacheServer) GetActionResult(ctx context.Context, req *repb.GetActionResultRequest) (*repb.ActionResult, error) {
	if req.ActionDigest == nil {
		return nil, status.InvalidArgumentError("ActionDigest is a required field")
	}
	rn := digest.NewACResourceName(req.GetActionDigest(), req.GetInstanceName(), req.GetDigestFunction())
	if err := rn.Validate(); err != nil {
		return nil, err
	}
	if remote_cache_config.BlackholeAnonymousRequests() && authutil.IsAnonymousRequest(ctx, s.env.GetAuthenticator()) {
		return nil, status.NotFoundError("action result not found")
	}
	ctx, err := prefix.AttachUserPrefixToContext(ctx, s.env.GetAuthenticator())
	if err != nil {
		return nil, err
	}
	if err := authutil.ValidateRestrictedACAccess(ctx, s.env, req.GetInstanceName()); err != nil {
		return nil, err
	}

	ht := s.env.GetHitTrackerFactory().NewACHitTracker(ctx, bazel_request.GetRequestMetadata(ctx))
	// Fetch the "ActionResult" object which enumerates all the files in the action.
	d := req.GetActionDigest()
	downloadTracker := ht.TrackDownload(d)

	rsp, metadata, downloadSizeBytes, err := s.fetchActionResult(ctx, rn, req)
	ht.SetExecutedActionMetadata(metadata)
	if err == nil {
		MaybeCompressInlinedOutputs(ctx, rsp)
		if trackerErr := downloadTracker.CloseWithBytesTransferred(downloadSizeBytes, downloadSizeBytes, repb.Compressor_IDENTITY, "ac_server"); trackerErr != nil {
			log.Debugf("GetActionResult: download tracker error: %s", trackerErr)
		}
	} else {
		if trackerErr := ht.TrackMiss(d); trackerErr != nil {
			log.Debugf("GetActionResult: hit tracker error: %s", trackerErr)
		}
	}
	return rsp, err
}

// Upload a new execution result.
//
// In order to allow the server to perform access control based on the type of
// action, and to assist with client debugging, the client MUST first upload
// the [Action][build.bazel.remote.execution.v2.Execution] that produced the
// result, along with its
// [Command][build.bazel.remote.execution.v2.Command], into the
// `ContentAddressableStorage`.
//
// Errors:
//
//   - `INVALID_ARGUMENT`: One or more arguments are invalid.
//   - `FAILED_PRECONDITION`: One or more errors occurred in updating the
//     action result, such as a missing command or action.
//   - `RESOURCE_EXHAUSTED`: There is insufficient storage space to add the
//     entry to the cache.
func (s *ActionCacheServer) UpdateActionResult(ctx context.Context, req *repb.UpdateActionResultRequest) (*repb.ActionResult, error) {
	if req.ActionDigest == nil {
		return nil, status.InvalidArgumentError("ActionDigest is a required field")
	}
	if req.ActionResult == nil {
		return nil, status.InvalidArgumentError("ActionResult is a required field")
	}
	rn := digest.NewResourceName(req.GetActionDigest(), req.GetInstanceName(), rspb.CacheType_AC, req.GetDigestFunction())
	if err := rn.Validate(); err != nil {
		return nil, err
	}
	if remote_cache_config.BlackholeAnonymousRequests() && authutil.IsAnonymousRequest(ctx, s.env.GetAuthenticator()) {
		return req.ActionResult, nil
	}
	ctx, err := prefix.AttachUserPrefixToContext(ctx, s.env.GetAuthenticator())
	if err != nil {
		return nil, err
	}

	canWrite, err := capabilities.IsGranted(ctx, s.env.GetAuthenticator(), cappb.Capability_CACHE_WRITE)
	if err != nil {
		return nil, err
	}
	// For read-only API keys, pretend the request succeeded so bazel doesn't error out.
	if !canWrite {
		return req.ActionResult, nil
	}

	if err := authutil.ValidateRestrictedACAccess(ctx, s.env, req.GetInstanceName()); err != nil {
		return nil, err
	}

	rm := bazel_request.GetRequestMetadata(ctx)
	ht := s.env.GetHitTrackerFactory().NewACHitTracker(ctx, rm)
	ht.SetExecutedActionMetadata(req.GetActionResult().GetExecutionMetadata())
	d := req.GetActionDigest()
	acResource := digest.NewResourceName(d, req.GetInstanceName(), rspb.CacheType_AC, req.GetDigestFunction())
	uploadTracker := ht.TrackUpload(d)

	// Context: https://github.com/bazelbuild/remote-apis/pull/131
	// More: https://github.com/buchgr/bazel-remote/commit/7de536f47bf163fb96bc1e38ffd5e444e2bcaa00
	setWorkerMetadata(req.GetActionResult())

	if err := setOriginMetadata(req.GetActionResult(), rm); err != nil {
		return nil, err
	}

	blob, err := proto.Marshal(req.ActionResult)
	if err != nil {
		return nil, err
	}

	if err := s.cache.Set(ctx, acResource.ToProto(), blob); err != nil {
		return nil, err
	}
	if err := uploadTracker.CloseWithBytesTransferred(int64(len(blob)), int64(len(blob)), repb.Compressor_IDENTITY, "ac_server"); err != nil {
		log.Debugf("UpdateActionResult: upload tracker error: %s", err)
	}
	return req.ActionResult, nil
}

// Field numbers of the bytes fields that hold inlined contents.
const (
	actionResultStdoutRawFieldNumber protowire.Number = 5
	actionResultStderrRawFieldNumber protowire.Number = 7
	outputFileContentsFieldNumber    protowire.Number = 5
)

func bytesFieldSize(num protowire.Number, length int64) int64 {
	return int64(protowire.SizeTag(num) + protowire.SizeBytes(int(length)))
}

type inlineCandidate struct {
	digest      *repb.Digest
	setContents func([]byte)
}

// Inlines the contents of stdout, stderr and output files requested to be
// inlined as long as the total size of the ActionResult is below
// maxResultSize. Stdout and stderr are considered first, followed by output
// files in the order in which they appear in the ActionResult.
func (s *ActionCacheServer) maybeInlineOutputs(ctx context.Context, req *repb.GetActionResultRequest, ar *repb.ActionResult, maxResultSize int) error {
	if ar == nil || (!req.GetInlineStdout() && !req.GetInlineStderr() && len(req.GetInlineOutputFiles()) == 0) {
		return nil
	}

	budget := int64(max(0, maxResultSize-proto.Size(ar)))
	var candidates []inlineCandidate
	inlinedBytes := int64(0)
	// maybeAdd inlines the blob with the given digest if doing so increases
	// the size of the ActionResult by at most the remaining budget.
	maybeAdd := func(d *repb.Digest, sizeIncrease int64, setContents func([]byte)) {
		if budget < sizeIncrease {
			return
		}
		budget -= sizeIncrease
		inlinedBytes += d.GetSizeBytes()
		candidates = append(candidates, inlineCandidate{digest: d, setContents: setContents})
	}

	// Empty blobs don't need to be inlined as they can be recognized by their
	// size. Contents that are already inline are already accounted for in the
	// size of the ActionResult.
	if stdoutSize := ar.GetStdoutDigest().GetSizeBytes(); req.GetInlineStdout() && stdoutSize > 0 && len(ar.GetStdoutRaw()) == 0 {
		maybeAdd(ar.GetStdoutDigest(), bytesFieldSize(actionResultStdoutRawFieldNumber, stdoutSize), func(b []byte) { ar.StdoutRaw = b })
	}
	if stderrSize := ar.GetStderrDigest().GetSizeBytes(); req.GetInlineStderr() && stderrSize > 0 && len(ar.GetStderrRaw()) == 0 {
		maybeAdd(ar.GetStderrDigest(), bytesFieldSize(actionResultStderrRawFieldNumber, stderrSize), func(b []byte) { ar.StderrRaw = b })
	}
	if len(req.GetInlineOutputFiles()) > 0 {
		requestedFiles := make(map[string]struct{}, len(req.GetInlineOutputFiles()))
		for _, f := range req.GetInlineOutputFiles() {
			requestedFiles[f] = struct{}{}
		}
		for _, f := range ar.GetOutputFiles() {
			if _, ok := requestedFiles[f.GetPath()]; !ok {
				continue
			}
			contentsSize := f.GetDigest().GetSizeBytes()
			if contentsSize == 0 || len(f.GetContents()) > 0 {
				continue
			}
			// The contents are added to the OutputFile message, which is
			// embedded in the ActionResult with a length prefix that may grow
			// as well.
			oldSize := proto.Size(f)
			newSize := int64(oldSize) + bytesFieldSize(outputFileContentsFieldNumber, contentsSize)
			sizeIncrease := int64(protowire.SizeBytes(int(newSize)) - protowire.SizeBytes(oldSize))
			maybeAdd(f.GetDigest(), sizeIncrease, func(b []byte) { f.Contents = b })
		}
	}

	metrics.CacheRequestedInlineSizeBytes.With(prometheus.Labels{}).Observe(float64(inlinedBytes))

	if len(candidates) == 0 {
		return nil
	}

	ht := s.env.GetHitTrackerFactory().NewCASHitTracker(ctx, bazel_request.GetRequestMetadata(ctx))
	resourcesToInline := make([]*rspb.ResourceName, 0, len(candidates))
	downloadTrackers := make([]interfaces.TransferTimer, 0, len(candidates))
	for _, c := range candidates {
		resourcesToInline = append(resourcesToInline, digest.NewResourceName(c.digest, req.GetInstanceName(), rspb.CacheType_CAS, req.GetDigestFunction()).ToProto())
		downloadTrackers = append(downloadTrackers, ht.TrackDownload(c.digest))
	}
	blobs, err := s.cache.GetMulti(ctx, resourcesToInline)
	if err != nil {
		resourcesStr := make([]string, 0, len(resourcesToInline))
		for _, r := range resourcesToInline {
			resourcesStr = append(resourcesStr, r.String())
		}
		// Don't track misses here as GetMulti doesn't tell us which blobs
		// were missing.
		return status.NotFoundErrorf("Not all requested CAS entries (%s) were found: %s", strings.Join(resourcesStr, ", "), err)
	}
	for i, c := range candidates {
		blob := blobs[resourcesToInline[i].Digest]
		c.setContents(blob)
		if err := downloadTrackers[i].CloseWithBytesTransferred(int64(len(blob)), int64(len(blob)), repb.Compressor_IDENTITY, "ac_server"); err != nil {
			log.Debugf("GetActionResult: download tracker error: %s", err)
		}
	}
	return nil
}
