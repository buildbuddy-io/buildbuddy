// Package ocifetcher_server_proxy provides an OCIFetcherServer
// implementation that passes through requests to an upstream
// OCIFetcher service (in this case, the apps).
//
// For FetchBlob, the proxy sends the registry a HEAD request to check the
// caller's credentials and get the blob's size, then checks the local byte
// stream cache before forwarding to the upstream. On upstream fetch, the blob
// is written to the local byte stream cache for future requests.
package ocifetcher_server_proxy

import (
	"context"
	"io"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/oci/ocicache"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/oci/registryclient"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/cachetools"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/util/hash"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/lru"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/third_party/singleflight"

	bspb "github.com/buildbuddy-io/buildbuddy/proto/bytestream"
	ofpb "github.com/buildbuddy-io/buildbuddy/proto/oci_fetcher"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	ctrname "github.com/google/go-containerregistry/pkg/name"
	ctr "github.com/google/go-containerregistry/pkg/v1"
)

const (
	cacheDigestFunction = repb.DigestFunction_SHA256

	blobSizeCacheTTL        = 15 * time.Minute
	blobSizeCacheMaxEntries = 10_000
)

type OCIFetcherServerProxy struct {
	remote         ofpb.OCIFetcherClient
	localBSClient  bspb.ByteStreamClient
	registryClient *registryclient.Client
	// blobSizes holds the sizes returned by recent successful registry HEADs.
	// The key includes the caller's credentials, so an entry also proves that
	// those credentials can read the blob.
	blobSizes lru.LRU[int64]
	// fetchGroup deduplicates concurrent FetchBlob requests for the same
	// blob and credentials. The leader fetches from the upstream (apps)
	// and writes to local BSS; waiters block until the leader finishes,
	// then all callers stream from local BSS.
	fetchGroup singleflight.Group[ocicache.BlobFetchKey, struct{}]
}

func Register(env *real_environment.RealEnv) error {
	proxy, err := New(env)
	if err != nil {
		return status.InternalErrorf("Error initializing OCIFetcherServerProxy: %s", err)
	}
	env.SetOCIFetcherServer(proxy)
	return nil
}

func New(env environment.Env) (*OCIFetcherServerProxy, error) {
	if env.GetOCIFetcherClient() == nil {
		return nil, status.FailedPreconditionError("An OCIFetcherClient is required to enable the OCIFetcherServerProxy")
	}
	if env.GetLocalByteStreamClient() == nil {
		return nil, status.FailedPreconditionError("A LocalByteStreamClient is required to enable the OCIFetcherServerProxy")
	}
	registryClient, err := registryclient.New()
	if err != nil {
		return nil, err
	}
	blobSizes, err := lru.New[int64](&lru.Config[int64]{
		SizeFn:     func(_ int64) int64 { return 1 },
		MaxSize:    blobSizeCacheMaxEntries,
		TTL:        blobSizeCacheTTL,
		ThreadSafe: true,
	})
	if err != nil {
		return nil, status.InternalErrorf("error initializing blob size cache: %s", err)
	}
	return &OCIFetcherServerProxy{
		remote:         env.GetOCIFetcherClient(),
		localBSClient:  env.GetLocalByteStreamClient(),
		registryClient: registryClient,
		blobSizes:      blobSizes,
	}, nil
}

func (s *OCIFetcherServerProxy) FetchManifest(ctx context.Context, req *ofpb.FetchManifestRequest) (*ofpb.FetchManifestResponse, error) {
	return s.remote.FetchManifest(ctx, req)
}

func (s *OCIFetcherServerProxy) FetchManifestMetadata(ctx context.Context, req *ofpb.FetchManifestMetadataRequest) (*ofpb.FetchManifestMetadataResponse, error) {
	return s.remote.FetchManifestMetadata(ctx, req)
}

func (s *OCIFetcherServerProxy) FetchBlobMetadata(ctx context.Context, req *ofpb.FetchBlobMetadataRequest) (*ofpb.FetchBlobMetadataResponse, error) {
	return s.remote.FetchBlobMetadata(ctx, req)
}

func (s *OCIFetcherServerProxy) FetchBlob(req *ofpb.FetchBlobRequest, stream ofpb.OCIFetcher_FetchBlobServer) error {
	ctx := stream.Context()

	digestRef, hash, err := parseBlobDigestRef(req.GetRef())
	if err != nil {
		return err
	}

	size, err := s.fetchBlobMetadataSize(ctx, digestRef, req)
	if err != nil {
		return err
	}

	w := &grpcStreamWriter{stream: stream}
	// Also check FailedPrecondition: cachetools.GetBlob wraps NotFound cache
	// misses as FailedPrecondition via MissingDigestError.
	if err := fetchBlobFromLocalBS(ctx, s.localBSClient, hash, size, w); err == nil {
		return nil // local cache hit
	} else if w.bytesSent > 0 || (!status.IsNotFoundError(err) && !status.IsFailedPreconditionError(err)) {
		return err
	}

	return s.dedupedFetchBlob(ctx, stream, digestRef, hash, size, req)
}

func parseBlobDigestRef(ref string) (ctrname.Digest, ctr.Hash, error) {
	blobRef, err := ctrname.ParseReference(ref)
	if err != nil {
		return ctrname.Digest{}, ctr.Hash{}, status.InvalidArgumentErrorf("invalid blob reference %q: %s", ref, err)
	}
	digestRef, ok := blobRef.(ctrname.Digest)
	if !ok {
		return ctrname.Digest{}, ctr.Hash{}, status.InvalidArgumentErrorf("blob reference must be a digest reference, got %q", ref)
	}
	hash, err := ctr.NewHash(digestRef.DigestStr())
	if err != nil {
		return ctrname.Digest{}, ctr.Hash{}, status.InvalidArgumentErrorf("invalid blob digest in reference %q: %s", ref, err)
	}
	return digestRef, hash, nil
}

// fetchBlobMetadataSize returns the blob's size after checking that the caller may read it.
func (s *OCIFetcherServerProxy) fetchBlobMetadataSize(ctx context.Context, digestRef ctrname.Digest, req *ofpb.FetchBlobRequest) (int64, error) {
	creds := req.GetCredentials()
	if req.GetBypassRegistry() {
		// The app checks that the caller is allowed to bypass the registry.
		metaResp, err := s.remote.FetchBlobMetadata(ctx, &ofpb.FetchBlobMetadataRequest{
			Ref:            req.GetRef(),
			Credentials:    creds,
			BypassRegistry: true,
		})
		return metaResp.GetSize(), err
	}
	key := hash.Strings(digestRef.Context().Name(), creds.GetUsername(), creds.GetPassword(), digestRef.DigestStr())
	if size, ok := s.blobSizes.Get(key); ok {
		return size, nil
	}
	metadata, err := s.registryClient.FetchBlobMetadataFromRemote(ctx, digestRef, creds)
	if err != nil {
		return 0, err
	}
	// The size is -1 if the registry's response had no Content-Length.
	if metadata.GetSize() >= 0 {
		s.blobSizes.Add(key, metadata.GetSize())
	}
	return metadata.GetSize(), nil
}

func (s *OCIFetcherServerProxy) dedupedFetchBlob(ctx context.Context, stream ofpb.OCIFetcher_FetchBlobServer, digestRef ctrname.Digest, hash ctr.Hash, size int64, req *ofpb.FetchBlobRequest) error {
	// Deduplicate concurrent upstream fetches for the same blob+creds.
	// The leader fetches from upstream and writes to local BSS.
	// After the singleflight completes, all callers stream from local BSS.
	key := ocicache.NewBlobFetchKey(digestRef.Context(), hash, req.GetCredentials())
	isLeader := false
	_, _, err := s.fetchGroup.Do(ctx, key, func(ctx context.Context) (struct{}, error) {
		isLeader = true
		return struct{}{}, s.fetchBlobFromUpstreamToLocalBS(ctx, req, hash, size)
	})
	if err != nil {
		return err
	}

	if isLeader {
		log.CtxInfof(ctx, "FetchBlob singleflight leader for %s, streaming from local BS", hash.Hex)
	} else {
		log.CtxInfof(ctx, "FetchBlob singleflight waiter for %s, streaming from local BS", hash.Hex)
	}

	w := &grpcStreamWriter{stream: stream}
	if err := fetchBlobFromLocalBS(ctx, s.localBSClient, hash, size, w); err == nil {
		return nil
	} else if w.bytesSent > 0 || ctx.Err() != nil {
		return err
	}
	remoteStream, err := s.remote.FetchBlob(ctx, req)
	if err != nil {
		return err
	}
	for {
		resp, err := remoteStream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
}

// fetchBlobFromUpstreamToLocalBS fetches a blob from the upstream OCIFetcher
// and writes it to the local byte stream cache. It does not stream to any
// caller; callers read from local BSS after this completes.
func (s *OCIFetcherServerProxy) fetchBlobFromUpstreamToLocalBS(ctx context.Context, req *ofpb.FetchBlobRequest, hash ctr.Hash, size int64) error {
	remoteStream, err := s.remote.FetchBlob(ctx, req)
	if err != nil {
		return err
	}

	cacheWriter, err := newLocalBSWriter(ctx, s.localBSClient, hash, size)
	if err != nil {
		return err
	}
	defer cacheWriter.Close()

	for {
		resp, err := remoteStream.Recv()
		if err == io.EOF {
			if err := cacheWriter.Commit(); err != nil {
				return err
			}
			if cacheWriter.GetCommittedSize() == -1 {
				log.CtxInfof(ctx, "Local BS upload reported AlreadyExists while committing blob %s", hash.Hex)
			}
			return nil
		}
		if err != nil {
			return err
		}

		_, writeErr := cacheWriter.Write(resp.GetData())
		if writeErr != nil {
			if status.IsAlreadyExistsError(writeErr) {
				log.CtxInfof(ctx, "Local BS Write returned AlreadyExists for blob %s", hash.Hex)
				return nil
			}
			return writeErr
		}
	}
}

// fetchBlobFromLocalBS reads a blob from the local byte stream cache.
func fetchBlobFromLocalBS(ctx context.Context, bsClient bspb.ByteStreamClient, hash ctr.Hash, size int64, w io.Writer) error {
	blobDigest := &repb.Digest{
		Hash:      hash.Hex,
		SizeBytes: size,
	}
	rn := digest.NewCASResourceName(blobDigest, "", cacheDigestFunction)
	rn.SetCompressor(repb.Compressor_ZSTD)
	return cachetools.GetBlob(ctx, bsClient, rn, w)
}

// newLocalBSWriter creates a cache writer for writing a blob to local BS.
func newLocalBSWriter(ctx context.Context, bsClient bspb.ByteStreamClient, hash ctr.Hash, size int64) (*cachetools.UploadWriter, error) {
	blobDigest := &repb.Digest{
		Hash:      hash.Hex,
		SizeBytes: size,
	}
	rn := digest.NewCASResourceName(blobDigest, "", cacheDigestFunction)
	rn.SetCompressor(repb.Compressor_ZSTD)
	return cachetools.NewUploadWriter(ctx, bsClient, rn)
}

type grpcStreamWriter struct {
	stream    ofpb.OCIFetcher_FetchBlobServer
	bytesSent int64
}

func (w *grpcStreamWriter) Write(p []byte) (int, error) {
	if err := w.stream.Send(&ofpb.FetchBlobResponse{Data: p}); err != nil {
		return 0, err
	}
	w.bytesSent += int64(len(p))
	return len(p), nil
}
