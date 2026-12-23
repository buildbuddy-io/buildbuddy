package cachetools

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/chunking"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/util/bazel_request"
	"github.com/buildbuddy-io/buildbuddy/server/util/bytebufferpool"
	"github.com/buildbuddy-io/buildbuddy/server/util/cdc"
	"github.com/buildbuddy-io/buildbuddy/server/util/claims"
	"github.com/buildbuddy-io/buildbuddy/server/util/clientfeatures"
	"github.com/buildbuddy-io/buildbuddy/server/util/compression"
	"github.com/buildbuddy-io/buildbuddy/server/util/ioutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/lib/set"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/lru"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/retry"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	bspb "github.com/buildbuddy-io/buildbuddy/proto/bytestream"
	capb "github.com/buildbuddy-io/buildbuddy/proto/cache"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rspb "github.com/buildbuddy-io/buildbuddy/proto/resource"
	gcodes "google.golang.org/grpc/codes"
	gstatus "google.golang.org/grpc/status"
)

func chunkedUploadGroupMetricLabels(ctx context.Context) prometheus.Labels {
	groupID := interfaces.AuthAnonymousUser
	if c, err := claims.ClaimsFromContext(ctx); err == nil {
		if gid := c.GetGroupID(); gid != "" {
			groupID = gid
		}
	}
	return prometheus.Labels{
		metrics.GroupID: groupID,
	}
}

func chunkedUploadActionMnemonicMetricLabels(ctx context.Context) prometheus.Labels {
	var actionMnemonic string
	var actionID string
	if rmd := bazel_request.GetRequestMetadata(ctx); rmd != nil {
		actionMnemonic = rmd.GetActionMnemonic()
		actionID = rmd.GetActionId()
	} else if data, ok := ctx.Value(bazel_request.RequestMetadataKey).(string); ok {
		rmd := &repb.RequestMetadata{}
		if err := proto.Unmarshal([]byte(data), rmd); err == nil {
			actionMnemonic = rmd.GetActionMnemonic()
			actionID = rmd.GetActionId()
		}
	}
	if actionMnemonic == "" {
		if actionID == bazel_request.BESUploadActionID {
			actionMnemonic = bazel_request.BESUploadActionID
		} else {
			actionMnemonic = "unknown"
		}
	}
	return prometheus.Labels{
		metrics.ActionMnemonic: actionMnemonic,
	}
}

const (
	// uploadBufSizeBytes controls the size of the buffers used for uploading
	// to bytestream.Write. This means it also controls the payload size for
	// each WriteRequest. https://github.com/grpc/grpc.github.io/issues/371
	// claims that 16KiB-64KiB payloads work best, but our experiments and
	// benchmarks show that 256KB works best. This should be slightly smaller
	// than 2^N, to allow for proto and gRPC overhead.
	uploadBufSizeBytes = 256 * 1000 // 256 KB
	// Matches https://github.com/bazelbuild/bazel/blob/9c22032c8dc0eb2ec20d8b5a5c73d1f5f075ae37/src/main/java/com/google/devtools/build/lib/remote/options/RemoteOptions.java#L461-L464
	minSizeBytesToCompress = 100
	// BatchUploadLimitBytes controls how big an object or batch can be in a
	// BatchUploadBlobs RPC. In experiments, 2MiB blobs are 5-10% faster to
	// upload using the bytestream.Write api.
	BatchUploadLimitBytes = min(2*1024*1024, rpcutil.GRPCMaxSizeBytes)

	chunkedFileDownloadConcurrency = 32
	chunkLocationCacheMaxEntries   = 100_000 // ~30MiB
)

var (
	enableUploadCompression     = flag.Bool("cache.client.enable_upload_compression", true, "If true, enable compression of uploads to remote caches")
	casRPCTimeout               = flag.Duration("cache.client.cas_rpc_timeout", 1*time.Minute, "Maximum time a single batch RPC or a single ByteStream chunk read can take.")
	acRPCTimeout                = flag.Duration("cache.client.ac_rpc_timeout", 15*time.Second, "Maximum time a single Action Cache RPC can take.")
	filecacheTreeSalt           = flag.String("cache.filecache_tree_salt", "20250304", "A salt to invalidate filecache tree hashes, if/when needed.")
	requestCachedSubtreeDigests = flag.Bool("cache.request_cached_subtree_digests", true, "If true, GetTree requests will set send_cached_subtree_digests.")
	outputUploadConcurrency     = flag.Int("cache.client.output_upload_concurrency", 0, "Maximum number of CAS write RPCs in flight at once across this process, such as for action outputs and snapshot chunks. Each ByteStream write and each BatchUpdateBlobs request holds a slot until it finishes. 0 means no limit.")

	uploadBufPool = bytebufferpool.VariableSize(uploadBufSizeBytes)

	// chunkUploadSem is a process-wide semaphore that limits the total number
	// of concurrent CDC chunk upload RPCs across all concurrent executions.
	chunkUploadSem = make(chan struct{}, 256)

	defaultChunkLocationCache = newChunkLocationCache()

	outputUploadLimit = &outputUploadLimiter{}
)

// readAtSeeker combines io.ReaderAt and io.ReadSeeker. This is satisfied by
// *os.File and *bytes.Reader, enabling concurrent random reads (e.g. via
// io.SectionReader) alongside sequential operations.
type readAtSeeker interface {
	io.ReaderAt
	io.ReadSeeker
}

func retryOptions(name string) *retry.Options {
	opts := retry.DefaultOptions()
	opts.MaxRetries = 3
	opts.Name = name
	return opts
}

// FindMissingBlobs issues a FindMissingBlobs RPC with retry behavior and the
// standard CAS RPC timeout applied to each attempt.
func FindMissingBlobs(ctx context.Context, casClient repb.ContentAddressableStorageClient, req *repb.FindMissingBlobsRequest) (*repb.FindMissingBlobsResponse, error) {
	return retry.Do(ctx, retryOptions("FindMissingBlobs"), func(ctx context.Context) (*repb.FindMissingBlobsResponse, error) {
		ctx, cancel := context.WithTimeout(ctx, *casRPCTimeout)
		defer cancel()
		return casClient.FindMissingBlobs(ctx, req)
	})
}

// BatchUpdateBlobs issues a BatchUpdateBlobs RPC with retry behavior and the
// standard CAS RPC timeout applied to each attempt.
func BatchUpdateBlobs(ctx context.Context, casClient repb.ContentAddressableStorageClient, req *repb.BatchUpdateBlobsRequest) (*repb.BatchUpdateBlobsResponse, error) {
	return retry.Do(ctx, retryOptions("BatchUpdateBlobs"), func(ctx context.Context) (*repb.BatchUpdateBlobsResponse, error) {
		release, err := outputUploadLimit.acquire(ctx)
		if err != nil {
			return nil, err
		}
		defer release()
		ctx, cancel := context.WithTimeout(ctx, *casRPCTimeout)
		defer cancel()
		return casClient.BatchUpdateBlobs(ctx, req)
	})
}

func spliceBlobWithRetries(ctx context.Context, casClient repb.ContentAddressableStorageClient, req *repb.SpliceBlobRequest) error {
	// SpliceBlob verifies all chunks server-side (read + hash), so it needs
	// more time than a typical CAS RPC. Scale by chunk count, clamped to
	// [casRPCTimeout, 10min].
	timeout := min(max(250*time.Millisecond*time.Duration(len(req.GetChunkDigests())), *casRPCTimeout), 10*time.Minute)
	_, err := retry.Do(ctx, retryOptions("SpliceBlob"), func(ctx context.Context) (*repb.SpliceBlobResponse, error) {
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		return casClient.SpliceBlob(ctx, req)
	})
	return err
}

type nopCloser struct {
	io.Writer
}

func (nopCloser) Close() error { return nil }

func getBlob(ctx context.Context, bsClient bspb.ByteStreamClient, r *digest.CASResourceName, out io.Writer) error {
	if bsClient == nil {
		return status.FailedPreconditionError("ByteStreamClient not configured")
	}
	if r.IsEmpty() {
		return nil
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	if r.GetCompressor() == repb.Compressor_IDENTITY && r.GetDigest().GetSizeBytes() > 100 {
		// Force compressed download for large blobs since the server accepts
		// both formats and this can save bandwidth and time.
		r = r.Clone()
		r.SetCompressor(repb.Compressor_ZSTD)
	}

	req := &bspb.ReadRequest{
		ResourceName: r.DownloadString(),
	}
	stream, err := bsClient.Read(ctx, req)
	if err != nil {
		if gstatus.Code(err) == gcodes.NotFound {
			return digest.MissingDigestErrorf(r.GetDigest(), "read %s: %s", digest.String(r.GetDigest()), err)
		}
		return err
	}
	checksum, err := digest.HashForDigestType(r.GetDigestFunction())
	if err != nil {
		return err
	}
	w := io.MultiWriter(checksum, out)

	close := func() error { return nil }
	if r.GetCompressor() == repb.Compressor_ZSTD {
		decompressor, err := compression.NewZstdDecompressor(w)
		if err != nil {
			return err
		}
		w = decompressor
		close = sync.OnceValue(decompressor.Close)
	}
	defer close()

	receiver := rpcutil.NewReceiver[*bspb.ReadResponse](ctx, stream)
	for {
		rsp, err := receiver.RecvWithTimeoutCause(*casRPCTimeout, status.DeadlineExceededError("timed out waiting for Read response"))
		if err == io.EOF {
			// Close before returning from this loop to make sure all bytes are
			// flushed from the decompressor to the output/checksum writers.
			// Note: this is safe even though we also defer close() above, since we
			// wrap decompressor.Close with sync.OnceValue.
			if err := close(); err != nil {
				return err
			}
			break
		}
		if err != nil {
			if gstatus.Code(err) == gcodes.NotFound {
				return digest.MissingDigestErrorf(r.GetDigest(), "read %s: %s", digest.String(r.GetDigest()), err)
			}
			return err
		}
		if _, err := w.Write(rsp.Data); err != nil {
			return err
		}
	}
	computedDigest := hex.EncodeToString(checksum.Sum(nil))
	if computedDigest != r.GetDigest().GetHash() {
		return status.DataLossErrorf("Downloaded content (hash %q) did not match expected (hash %q)", computedDigest, r.GetDigest().GetHash())
	}
	return nil
}

func GetBlob(ctx context.Context, bsClient bspb.ByteStreamClient, r *digest.CASResourceName, out io.Writer) error {
	// We can only retry if we can rewind the writer back to the beginning.
	seeker, retryable := out.(io.Seeker)
	if retryable {
		return retry.DoVoid(ctx, retryOptions("ByteStream.Read"), func(ctx context.Context) error {
			if _, err := seeker.Seek(0, io.SeekStart); err != nil {
				return retry.NonRetryableError(err)
			}
			err := getBlob(ctx, bsClient, r, out)
			if status.IsNotFoundError(err) || status.IsFailedPreconditionError(err) {
				return retry.NonRetryableError(err)
			}
			return err
		})
	} else {
		return getBlob(ctx, bsClient, r, out)
	}
}

// chunkLocation is a known local location of a chunk: a file + byte offset.
type chunkLocation struct {
	parent *repb.FileNode
	offset int64
}

// chunkLocationCache is a process-local, in-memory cache from chunk digest
// hash to the most recently-seen local whole-file location for that chunk.
type chunkLocationCache struct {
	l lru.LRU[chunkLocation]
}

func newChunkLocationCache() *chunkLocationCache {
	l, err := lru.New[chunkLocation](&lru.Config[chunkLocation]{
		MaxSize:       chunkLocationCacheMaxEntries,
		SizeFn:        func(chunkLocation) int64 { return 1 },
		ThreadSafe:    true,
		UpdateInPlace: true,
	})
	if err != nil {
		panic(err)
	}
	return &chunkLocationCache{l: l}
}

func (c *chunkLocationCache) get(digestFunction repb.DigestFunction_Value, d *repb.Digest) (chunkLocation, bool) {
	return c.l.Get(chunkLocationCacheKey(digestFunction, d))
}

func (c *chunkLocationCache) add(digestFunction repb.DigestFunction_Value, d *repb.Digest, loc chunkLocation) {
	c.l.Add(chunkLocationCacheKey(digestFunction, d), loc)
}

func (c *chunkLocationCache) addFile(digestFunction repb.DigestFunction_Value, parent *repb.FileNode, chunks []*repb.Digest) {
	if parent == nil {
		return
	}
	parent = parent.CloneVT()
	var offset int64
	for _, chunk := range chunks {
		c.add(digestFunction, chunk, chunkLocation{parent: parent, offset: offset})
		offset += chunk.GetSizeBytes()
	}
}

var errLocalChunkUnavailable = errors.New("local chunk unavailable")

// GetBlobChunked downloads r into f via SplitBlob + parallel chunk reads.
// For each chunk, it first tries any location known to the local chunk
// location cache (via openLocal),
// then falls back to ByteStream.Read. Each chunk is written directly at its
// offset in f via f.WriteAt, so concurrent writes are safe. On success, the
// new file's chunks are recorded for future reuse.
func GetBlobChunked(
	ctx context.Context,
	bsClient bspb.ByteStreamClient,
	casClient repb.ContentAddressableStorageClient,
	r *digest.CASResourceName,
	parent *repb.FileNode,
	f *os.File,
	openLocal func(context.Context, *repb.FileNode) (*os.File, error),
) error {
	if casClient == nil {
		return status.FailedPreconditionError("ContentAddressableStorageClient not configured")
	}

	resp, err := casClient.SplitBlob(ctx, &repb.SplitBlobRequest{
		BlobDigest:     r.GetDigest(),
		InstanceName:   r.GetInstanceName(),
		DigestFunction: r.GetDigestFunction(),
	})
	if err != nil {
		return err
	}
	chunks := resp.GetChunkDigests()

	size := r.GetDigest().GetSizeBytes()
	offsets := make([]int64, len(chunks))
	var off int64
	for i, c := range chunks {
		offsets[i] = off
		off += c.GetSizeBytes()
	}
	if off != size {
		return status.DataLossErrorf("chunk sizes sum to %d, want %d", off, size)
	}
	if err := f.Truncate(size); err != nil {
		return err
	}
	checksum, err := digest.HashForDigestType(r.GetDigestFunction())
	if err != nil {
		return err
	}
	chunkDone := make([]chan struct{}, len(chunks))
	for i := range chunkDone {
		chunkDone[i] = make(chan struct{})
	}

	g, gctx := errgroup.WithContext(ctx)
	// Keep the verifier outside the chunk download concurrency budget.
	g.SetLimit(chunkedFileDownloadConcurrency + 1)
	g.Go(func() error {
		for i, c := range chunks {
			select {
			case <-chunkDone[i]:
			case <-gctx.Done():
				return gctx.Err()
			}
			if _, err := io.Copy(checksum, io.NewSectionReader(f, offsets[i], c.GetSizeBytes())); err != nil {
				return status.DataLossErrorf("compute chunked download digest: %s", err)
			}
		}
		computedDigest := &repb.Digest{
			Hash:      hex.EncodeToString(checksum.Sum(nil)),
			SizeBytes: size,
		}
		if !digest.Equal(computedDigest, r.GetDigest()) {
			return status.DataLossErrorf("Downloaded chunked content (digest %q) did not match expected (digest %q)", digest.String(computedDigest), digest.String(r.GetDigest()))
		}
		return nil
	})
	for i, c := range chunks {
		g.Go(func() error {
			if err := writeChunk(gctx, bsClient, r, c, offsets[i], openLocal, f); err != nil {
				return err
			}
			close(chunkDone[i])
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}

	defaultChunkLocationCache.addFile(r.GetDigestFunction(), parent, chunks)
	return nil
}

// writeChunk writes a single chunk into out at the given offset, trying known
// local locations before falling back to ByteStream.Read.
func writeChunk(
	ctx context.Context,
	bsClient bspb.ByteStreamClient,
	parentRN *digest.CASResourceName,
	chunk *repb.Digest,
	offset int64,
	openLocal func(context.Context, *repb.FileNode) (*os.File, error),
	out *os.File,
) error {
	metrics.CacheClientChunkedDownloadChunksTotal.Inc()
	metrics.CacheClientChunkedDownloadChunkBytesTotal.Add(float64(chunk.GetSizeBytes()))
	if openLocal != nil {
		if loc, ok := defaultChunkLocationCache.get(parentRN.GetDigestFunction(), chunk); ok {
			err := writeLocalChunk(ctx, openLocal, loc, chunk.GetSizeBytes(), out, offset)
			if err == nil {
				metrics.CacheClientChunkedDownloadChunksLocal.Inc()
				metrics.CacheClientChunkedDownloadChunkBytesLocal.Add(float64(chunk.GetSizeBytes()))
				return nil
			}
			if !errors.Is(err, errLocalChunkUnavailable) {
				return err
			}
		}
	}
	chunkRN := digest.NewCASResourceName(chunk, parentRN.GetInstanceName(), parentRN.GetDigestFunction())
	chunkRN.SetCompressor(parentRN.GetCompressor())
	return GetBlob(ctx, bsClient, chunkRN, io.NewOffsetWriter(out, offset))
}

func chunkLocationCacheKey(digestFunction repb.DigestFunction_Value, d *repb.Digest) string {
	return fmt.Sprintf("%d/%s/%d", digestFunction, d.GetHash(), d.GetSizeBytes())
}

// writeLocalChunk copies a known chunk range from an existing local file into
// out at the given offset. It returns errLocalChunkUnavailable when the source
// file cannot be opened so the caller can fall back to a remote fetch.
func writeLocalChunk(
	ctx context.Context,
	openLocal func(context.Context, *repb.FileNode) (*os.File, error),
	loc chunkLocation,
	size int64,
	out *os.File,
	offset int64,
) error {
	src, err := openLocal(ctx, loc.parent)
	if err != nil {
		return errLocalChunkUnavailable
	}
	defer src.Close()

	_, err = copyLocalChunkAt(out, offset, src, loc.offset, size)
	return err
}

// BlobResponse is a response to an individual blob in a BatchReadBlobs request.
type BlobResponse struct {
	// Digest identifies the blob that was requested.
	Digest *repb.Digest

	// Data contains the blob contents if it was fetched successfully.
	Data []byte
	// Err holds any error encountered when fetching the blob.
	Err error
}

// BatchReadBlobs issues a BatchReadBlobs request and returns a mapping from
// digest hash to byte payload.
//
// It validates the response so that if the returned err is nil, then all
// digests in the request are guaranteed to have a corresponding map entry.
func BatchReadBlobs(ctx context.Context, casClient repb.ContentAddressableStorageClient, req *repb.BatchReadBlobsRequest) ([]*BlobResponse, error) {
	return retry.Do(ctx, retryOptions("BatchReadBlobs"), func(ctx context.Context) ([]*BlobResponse, error) {
		ctx, cancel := context.WithTimeout(ctx, *casRPCTimeout)
		defer cancel()
		return batchReadBlobs(ctx, casClient, req)
	})
}

func batchReadBlobs(ctx context.Context, casClient repb.ContentAddressableStorageClient, req *repb.BatchReadBlobsRequest) ([]*BlobResponse, error) {
	res, err := casClient.BatchReadBlobs(ctx, req)
	if err != nil {
		return nil, err
	}
	expected := map[string]struct{}{}
	for _, d := range req.GetDigests() {
		expected[d.GetHash()] = struct{}{}
	}
	// Validate that the response doesn't contain any unexpected digests.
	for _, res := range res.Responses {
		if _, ok := expected[res.GetDigest().GetHash()]; !ok {
			return nil, status.UnknownErrorf("unexpected digest in batch response: %q", digest.String(res.GetDigest()))
		}
	}
	// Build the results map, decompressing if needed and validating digests.
	results := make([]*BlobResponse, 0, len(res.Responses))
	for _, res := range res.Responses {
		delete(expected, res.GetDigest().GetHash())

		err := gstatus.ErrorProto(res.GetStatus())
		if err != nil {
			results = append(results, &BlobResponse{
				Digest: res.GetDigest(),
				Err:    err,
			})
			continue
		}
		// TODO: parallel decompression
		// TODO: accept decompression buffer map as optional arg
		data, err := decompressBytes(res.Data, res.GetDigest(), res.GetCompressor())
		if err != nil {
			return nil, status.WrapError(err, "decompress blob")
		}
		// Validate digest
		downloadedContentDigest, err := digest.Compute(bytes.NewReader(data), req.GetDigestFunction())
		if err != nil {
			return nil, err
		}
		if downloadedContentDigest.GetHash() != res.GetDigest().GetHash() || downloadedContentDigest.GetSizeBytes() != res.GetDigest().GetSizeBytes() {
			return nil, status.UnknownErrorf("digest validation failed: expected %q, got %q", digest.String(res.GetDigest()), digest.String(downloadedContentDigest))
		}
		results = append(results, &BlobResponse{
			Digest: res.GetDigest(),
			Data:   data,
		})
	}
	if len(expected) > 0 {
		return nil, status.UnknownErrorf("missing digests in response: %s", slices.Collect(maps.Keys(expected)))
	}
	return results, nil
}

func computeDigest(in io.ReadSeeker, instanceName string, digestFunction repb.DigestFunction_Value) (*digest.CASResourceName, error) {
	d, err := digest.Compute(in, digestFunction)
	if err != nil {
		return nil, err
	}
	return digest.NewCASResourceName(d, instanceName, digestFunction), nil
}

func ComputeFileDigest(fullFilePath, instanceName string, digestFunction repb.DigestFunction_Value) (*digest.CASResourceName, error) {
	f, err := os.Open(fullFilePath)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return computeDigest(f, instanceName, digestFunction)
}

// openWriteStream starts a new Write stream, setting a feature header that
// tells the server that this client can handle short-circuit "AlreadyExists"
// errors. If the target blob already exists, CloseAndRecv will return an
// AlreadyExists error which callers are expected to handle.
func openWriteStream(ctx context.Context, bsClient bspb.ByteStreamClient) (bspb.ByteStream_WriteClient, error) {
	ctx = clientfeatures.Advertise(ctx, clientfeatures.ByteStreamWriteAlreadyExists)
	return bsClient.Write(ctx)
}

// uploadFromReader uploads data to the CAS. The readerCompression parameter
// specifies the compression format of the data in the reader. If readerCompression
// is IDENTITY and target is ZSTD, the data will be compressed. If readerCompression
// is ZSTD and target is IDENTITY, the target is changed to ZSTD to avoid unnecessary
// decompression (the server accepts both formats per the Remote Execution API spec).
func uploadFromReader(ctx context.Context, bsClient bspb.ByteStreamClient, r *digest.CASResourceName, in io.Reader, readerCompression repb.Compressor_Value) (*repb.Digest, int64, error) {
	if bsClient == nil {
		return nil, 0, status.FailedPreconditionError("ByteStreamClient not configured")
	}
	if r.IsEmpty() {
		return r.GetDigest(), 0, nil
	}
	release, err := outputUploadLimit.acquire(ctx)
	if err != nil {
		return nil, 0, err
	}
	defer release()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := openWriteStream(ctx, bsClient)
	if err != nil {
		return nil, 0, err
	}

	bufSize := int64(digest.SafeBufferSize(r.ToProto(), uploadBufSizeBytes))
	var rc io.ReadCloser = io.NopCloser(in)
	if rnCompression := r.GetCompressor(); readerCompression == repb.Compressor_IDENTITY && rnCompression == repb.Compressor_ZSTD {
		// Need to compress the data.
		reader, err := compression.NewZstdCompressingReader(rc, uploadBufPool, bufSize)
		if err != nil {
			return nil, 0, status.InternalErrorf("Failed to compress blob: %s", err)
		}
		rc = reader
	} else if readerCompression != rnCompression {
		return nil, 0, status.InvalidArgumentErrorf("reader compression %s does not match resource name compression %s; decompression is not supported", readerCompression, rnCompression)
	}
	// If readerCompression == rnCompression, no transformation is needed.
	defer rc.Close()

	buf := uploadBufPool.Get(bufSize)
	defer uploadBufPool.Put(buf)
	bytesUploaded := int64(0)
	sender := rpcutil.NewSender(cancel, stream)
	resourceName := r.NewUploadString()
	for {
		n, err := ioutil.ReadTryFillBuffer(rc, buf)
		if err != nil && err != io.EOF {
			return nil, bytesUploaded, err
		}
		readDone := err == io.EOF

		req := &bspb.WriteRequest{
			Data:         buf[:n],
			ResourceName: resourceName,
			WriteOffset:  bytesUploaded,
			FinishWrite:  readDone,
		}
		resourceName = "" // Only set resource name on first request

		err = sender.SendWithTimeout(req, *casRPCTimeout)
		if err != nil {
			// If the blob already exists in the CAS, the server will close its
			// end of the stream which will be surfaced as io.EOF here.
			// The Recv below will return the final server response or error.
			if err == io.EOF {
				break
			}
			return nil, bytesUploaded, err
		}
		bytesUploaded += int64(len(req.Data))
		if readDone {
			break
		}

	}
	rsp, err := sender.CloseAndRecvWithTimeout(*casRPCTimeout)
	if err != nil {
		if status.IsAlreadyExistsError(err) {
			return r.GetDigest(), bytesUploaded, nil
		}
		// If there is a hash mismatch and the reader supports seeking, re-hash
		// to check whether a concurrent mutation has occurred.
		if rs, ok := in.(io.ReadSeeker); ok && status.IsInvalidArgumentError(err) {
			if err := checkConcurrentMutation(r.GetDigest(), r.GetDigestFunction(), rs); err != nil {
				return nil, 0, retry.NonRetryableError(status.WrapError(err, "check for concurrent mutation during upload"))
			}
		}
		return nil, bytesUploaded, err
	}

	remoteSize := rsp.GetCommittedSize()
	if r.GetCompressor() == repb.Compressor_IDENTITY {
		// Either the write succeeded or was short-circuited, but in
		// either case, the remoteSize for uncompressed uploads should
		// match the file size.
		if remoteSize != r.GetDigest().GetSizeBytes() {
			return nil, bytesUploaded, status.InvalidArgumentErrorf("Remote size (%d) != uploaded size: (%d)", remoteSize, r.GetDigest().GetSizeBytes())
		}
	} else {
		// -1 is returned if the blob already exists, otherwise the
		// remoteSize should agree with what we uploaded.
		if remoteSize != bytesUploaded && remoteSize != -1 {
			return nil, bytesUploaded, status.InvalidArgumentErrorf("Remote size (%d) != uploaded size: (%d)", remoteSize, r.GetDigest().GetSizeBytes())
		}
	}

	return r.GetDigest(), bytesUploaded, nil
}

// uploadFromReaderWithChunking uploads a blob to the CAS using FastCDC if
// the blob is large enough. Missing chunks are uploaded and then SpliceBlob
// is used to tell the server how to reassemble them. Blobs outside the chunked
// upload size range are uploaded normally.
func uploadFromReaderWithChunking(ctx context.Context, env environment.Env, r *digest.CASResourceName, in readAtSeeker, chunkingParams *repb.FastCdc2020Params) (*repb.Digest, int64, error) {
	if !shouldUploadChunked(env, r.GetDigest(), chunkingParams) {
		return UploadFromReader(ctx, env.GetByteStreamClient(), r, in)
	}
	if _, err := in.Seek(0, io.SeekStart); err != nil {
		return nil, 0, status.UnavailableErrorf("seek input: %s", err)
	}

	blobHasher, err := digest.HashForDigestType(r.GetDigestFunction())
	if err != nil {
		return nil, 0, err
	}
	var chunkedBlobSize int64
	var chunkDigests []*repb.Digest
	chunker, err := chunking.NewChunker(ctx, int(chunkingParams.GetAvgChunkSizeBytes()), func(chunkData []byte) error {
		if _, err := blobHasher.Write(chunkData); err != nil {
			return err
		}
		chunkedBlobSize += int64(len(chunkData))
		d, err := digest.Compute(bytes.NewReader(chunkData), r.GetDigestFunction())
		if err != nil {
			return err
		}
		chunkDigests = append(chunkDigests, d)
		return nil
	})
	if err != nil {
		return nil, 0, status.UnavailableErrorf("create chunker: %s", err)
	}
	if _, err := io.Copy(chunker, in); err != nil {
		_ = chunker.Close()
		return nil, 0, status.UnavailableErrorf("chunk input: %s", err)
	}
	if err := chunker.Close(); err != nil {
		return nil, 0, status.UnavailableErrorf("finalize chunking: %s", err)
	}
	chunkedBlobDigest := &repb.Digest{
		Hash:      hex.EncodeToString(blobHasher.Sum(nil)),
		SizeBytes: chunkedBlobSize,
	}
	if !digest.Equal(chunkedBlobDigest, r.GetDigest()) {
		return nil, 0, status.InvalidArgumentErrorf("possible concurrent mutation detected while chunking: digest changed from %s to %s", digest.String(r.GetDigest()), digest.String(chunkedBlobDigest))
	}
	if len(chunkDigests) <= 1 {
		return nil, 0, status.InternalErrorf("chunking produced %d chunk(s) for blob size %d", len(chunkDigests), r.GetDigest().GetSizeBytes())
	}

	manifest := &chunking.Manifest{
		BlobDigest:     r.GetDigest(),
		ChunkDigests:   chunkDigests,
		InstanceName:   r.GetInstanceName(),
		DigestFunction: r.GetDigestFunction(),
	}
	// Tag all outgoing calls for individual chunks so the server skips the
	// chunked-manifest fallback lookup on FindMissingBlobs (safe even during
	// rolling deploys where MaxChunkSizeBytes may differ between nodes).
	chunkCtx := cdc.ContextWithChunked(ctx)

	casClient := env.GetContentAddressableStorageClient()
	fmReq := manifest.ToFindMissingBlobsRequest()
	fmReq.Purpose = repb.FindMissingBlobsRequest_CLIENT_BATCH_UPLOAD_CDC_CHUNKING
	missingRsp, err := FindMissingBlobs(chunkCtx, casClient, fmReq)
	if err != nil {
		return nil, 0, status.WrapError(err, "find missing chunks")
	}

	missingChunkHashes := make(set.Set[string], len(missingRsp.GetMissingBlobDigests()))
	for _, d := range missingRsp.GetMissingBlobDigests() {
		missingChunkHashes.Add(d.GetHash())
	}

	var totalChunkBytes int64
	for _, d := range chunkDigests {
		totalChunkBytes += d.GetSizeBytes()
	}
	dedupedChunks := int64(len(chunkDigests)) - int64(len(missingChunkHashes))
	dedupedBytes := totalChunkBytes
	for _, d := range missingRsp.GetMissingBlobDigests() {
		dedupedBytes -= d.GetSizeBytes()
	}
	groupLabels := chunkedUploadGroupMetricLabels(ctx)
	metrics.CacheClientChunkedUploadChunksTotal.With(groupLabels).Add(float64(len(chunkDigests)))
	metrics.CacheClientChunkedUploadChunksDeduped.With(groupLabels).Add(float64(dedupedChunks))
	metrics.CacheClientChunkedUploadChunkBytesTotal.With(groupLabels).Add(float64(totalChunkBytes))
	metrics.CacheClientChunkedUploadChunkBytesDeduped.With(groupLabels).Add(float64(dedupedBytes))

	// Keep group ID and action mnemonic separate, so we avoid multiplicative
	// cardinality increase, while preserving the insights.
	actionMnemonicLabels := chunkedUploadActionMnemonicMetricLabels(ctx)
	metrics.CacheClientChunkedUploadChunksTotalByActionMnemonic.With(actionMnemonicLabels).Add(float64(len(chunkDigests)))
	metrics.CacheClientChunkedUploadChunksDedupedByActionMnemonic.With(actionMnemonicLabels).Add(float64(dedupedChunks))
	metrics.CacheClientChunkedUploadChunkBytesTotalByActionMnemonic.With(actionMnemonicLabels).Add(float64(totalChunkBytes))
	metrics.CacheClientChunkedUploadChunkBytesDedupedByActionMnemonic.With(actionMnemonicLabels).Add(float64(dedupedBytes))

	var uploadedBytes atomic.Int64
	eg, egCtx := errgroup.WithContext(chunkCtx)
	var offset int64
	for _, d := range chunkDigests {
		if !missingChunkHashes.Contains(d.GetHash()) {
			offset += d.GetSizeBytes()
			continue
		}
		chunkRN := digest.NewCASResourceName(d, r.GetInstanceName(), r.GetDigestFunction())
		chunkRN.SetCompressor(repb.Compressor_ZSTD)
		sr := io.NewSectionReader(in, offset, d.GetSizeBytes())
		eg.Go(func() error {
			select {
			case chunkUploadSem <- struct{}{}:
				defer func() { <-chunkUploadSem }()
			case <-egCtx.Done():
				return egCtx.Err()
			}
			_, uploaded, err := UploadFromReader(egCtx, env.GetByteStreamClient(), chunkRN, sr)
			uploadedBytes.Add(uploaded)
			return err
		})
		offset += d.GetSizeBytes()
	}
	if err := eg.Wait(); err != nil {
		return nil, uploadedBytes.Load(), err
	}

	spliceStart := time.Now()
	if err := spliceBlobWithRetries(ctx, casClient, manifest.ToSpliceBlobRequest()); err != nil {
		return nil, uploadedBytes.Load(), status.WrapErrorf(err, "splice chunked blob with %d total bytes failed after %v", r.GetDigest().GetSizeBytes(), time.Since(spliceStart))
	}
	return r.GetDigest(), uploadedBytes.Load(), nil
}

func shouldUploadChunked(env environment.Env, d *repb.Digest, chunkingParams *repb.FastCdc2020Params) bool {
	if env == nil || env.GetByteStreamClient() == nil || env.GetContentAddressableStorageClient() == nil {
		return false
	}
	avgChunkSizeBytes := int64(chunkingParams.GetAvgChunkSizeBytes())
	if avgChunkSizeBytes <= 0 {
		return false
	}
	sizeBytes := d.GetSizeBytes()
	if sizeBytes <= avgChunkSizeBytes*4 {
		return false
	}
	maxWriteSizeBytes := chunkingParams.GetBuildbuddyMaxChunkedWriteSizeBytes()
	return maxWriteSizeBytes <= 0 || sizeBytes <= maxWriteSizeBytes
}

type uploadRetryResult = struct {
	digest        *repb.Digest
	uploadedBytes int64
}

// UploadFromReader attempts to read all bytes from the `in` `Reader` until encountering an EOF
// and write all those bytes to the CAS. Data in `in` should be uncompressed.
// If the input Reader is also a Seeker, UploadFromReader will retry the upload until success.
//
// On success, it returns the digest of the uploaded blob and the number of bytes confirmed uploaded.
// If the blob already exists, this call will succeed and return the number of bytes uploaded before the server short-circuited the upload.
// On error, it returns the number of bytes uploaded before the error (and the error).
// UploadFromReader confirms that the expected number of bytes have been written to the CAS
// and returns an InvalidArgumentError if not.
func UploadFromReader(ctx context.Context, bsClient bspb.ByteStreamClient, r *digest.CASResourceName, in io.Reader) (*repb.Digest, int64, error) {
	return UploadFromReaderWithCompression(ctx, bsClient, r, in, repb.Compressor_IDENTITY)
}

// UploadFromReaderWithCompression uploads data to the CAS, specifying the
// compression format of the data in the reader. If the reader is uncompressed
// and the resource name specifies ZSTD, the data will be compressed on the fly.
// If both formats are the same, no transformation is applied. Decompression
// (compressed reader to uncompressed resource name) is not supported and will
// return an error.
// If the input Reader is also a Seeker, UploadFromReaderWithCompression will retry
// the upload until success.
func UploadFromReaderWithCompression(ctx context.Context, bsClient bspb.ByteStreamClient, r *digest.CASResourceName, in io.Reader, readerCompression repb.Compressor_Value) (*repb.Digest, int64, error) {
	// We can only retry if we can rewind the reader back to the beginning.
	seeker, retryable := in.(io.Seeker)
	if retryable {
		result, err := retry.Do(ctx, retryOptions("ByteStream.Write"), func(ctx context.Context) (uploadRetryResult, error) {
			if _, err := seeker.Seek(0, io.SeekStart); err != nil {
				return uploadRetryResult{digest: nil, uploadedBytes: 0}, retry.NonRetryableError(err)
			}
			d, u, err := uploadFromReader(ctx, bsClient, r, in, readerCompression)
			return uploadRetryResult{
				digest:        d,
				uploadedBytes: u,
			}, err
		})
		return result.digest, result.uploadedBytes, err
	} else {
		return uploadFromReader(ctx, bsClient, r, in, readerCompression)
	}
}

// GetActionResult reads the action result for ar and asks the server to inline
// the contents of the paths in inlineOutputFiles. The server may return just
// the digests.
func GetActionResult(ctx context.Context, acClient repb.ActionCacheClient, ar *digest.ACResourceName, inlineOutputFiles ...string) (*repb.ActionResult, error) {
	if acClient == nil {
		return nil, status.FailedPreconditionError("ActionCacheClient not configured")
	}
	req := &repb.GetActionResultRequest{
		ActionDigest:      ar.GetDigest(),
		InstanceName:      ar.GetInstanceName(),
		DigestFunction:    ar.GetDigestFunction(),
		InlineOutputFiles: inlineOutputFiles,
	}
	return retry.Do(ctx, retryOptions("GetActionResult"), func(ctx context.Context) (*repb.ActionResult, error) {
		ctx, cancel := context.WithTimeout(ctx, *acRPCTimeout)
		defer cancel()
		rsp, err := acClient.GetActionResult(ctx, req)
		if status.IsNotFoundError(err) {
			return nil, retry.NonRetryableError(err)
		}
		return rsp, err
	})
}

func UploadActionResult(ctx context.Context, acClient repb.ActionCacheClient, r *digest.ACResourceName, ar *repb.ActionResult) error {
	if acClient == nil {
		return status.FailedPreconditionError("ActionCacheClient not configured")
	}

	req := &repb.UpdateActionResultRequest{
		InstanceName:   r.GetInstanceName(),
		ActionDigest:   r.GetDigest(),
		ActionResult:   ar,
		DigestFunction: r.GetDigestFunction(),
	}
	_, err := retry.Do(ctx, retryOptions("UpdateActionResult"), func(ctx context.Context) (*repb.ActionResult, error) {
		ctx, cancel := context.WithTimeout(ctx, *acRPCTimeout)
		defer cancel()
		return acClient.UpdateActionResult(ctx, req)
	})
	return err
}

func UploadProto(ctx context.Context, bsClient bspb.ByteStreamClient, instanceName string, digestFunction repb.DigestFunction_Value, in proto.Message) (*repb.Digest, error) {
	data, err := proto.Marshal(in)
	if err != nil {
		return nil, err
	}
	reader := bytes.NewReader(data)
	resourceName, err := computeDigest(reader, instanceName, digestFunction)
	if err != nil {
		return nil, err
	}
	maybeSetCompressor(resourceName)
	// Go back to the beginning so we can re-read the file contents as we upload.
	if _, err := reader.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	result, _, err := UploadFromReader(ctx, bsClient, resourceName, reader)
	return result, err
}

func UploadBlob(ctx context.Context, bsClient bspb.ByteStreamClient, instanceName string, digestFunction repb.DigestFunction_Value, in io.ReadSeeker) (*repb.Digest, error) {
	resourceName, err := computeDigest(in, instanceName, digestFunction)
	if err != nil {
		return nil, err
	}
	maybeSetCompressor(resourceName)
	// Go back to the beginning so we can re-read the file contents as we upload.
	if _, err := in.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	result, _, err := UploadFromReader(ctx, bsClient, resourceName, in)
	return result, err
}

func UploadFile(ctx context.Context, bsClient bspb.ByteStreamClient, instanceName string, digestFunction repb.DigestFunction_Value, fullFilePath string) (*repb.Digest, error) {
	f, err := os.Open(fullFilePath)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	resourceName, err := computeDigest(f, instanceName, digestFunction)
	if err != nil {
		return nil, err
	}
	maybeSetCompressor(resourceName)
	// Go back to the beginning so we can re-read the file contents as we upload.
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	result, _, err := UploadFromReader(ctx, bsClient, resourceName, f)
	return result, err
}

// byteWriteSeeker implements an io.WriterAt with a []byte array. In turn, this
// allows using io.OffsetWriter to implement a Writer + Seeker that can be
// passed to GetBlob, which allows retrying failed downloads. We don't use a
// bytes.Buffer because it does not implement the io.Seeker interface.
type byteWriteSeeker []byte

func (ws byteWriteSeeker) WriteAt(p []byte, off int64) (int, error) {
	if len(p)+int(off) > len(ws) {
		return 0, status.FailedPreconditionError("Write off end of byte array")
	}
	return copy(ws[off:], p), nil
}

func GetBlobAsProto(ctx context.Context, bsClient bspb.ByteStreamClient, r *digest.CASResourceName, out proto.Message) error {
	buf := byteWriteSeeker(make([]byte, r.GetDigest().GetSizeBytes()))
	bufWriter := io.NewOffsetWriter(buf, 0)

	if err := GetBlob(ctx, bsClient, r, bufWriter); err != nil {
		return err
	}
	return proto.Unmarshal([]byte(buf), out)
}

func readProtoFromCache(ctx context.Context, cache interfaces.Cache, r *rspb.ResourceName, out proto.Message) error {
	data, err := cache.Get(ctx, r)
	if err != nil {
		return err
	}
	return proto.Unmarshal(data, out)
}

func ReadProtoFromCAS(ctx context.Context, cache interfaces.Cache, r *digest.CASResourceName, out proto.Message) error {
	return readProtoFromCache(ctx, cache, r.ToProto(), out)
}

func ReadProtoFromAC(ctx context.Context, cache interfaces.Cache, r *digest.ACResourceName, out proto.Message) error {
	return readProtoFromCache(ctx, cache, r.ToProto(), out)
}

func UploadBytesToCache(ctx context.Context, cache interfaces.Cache, cacheType rspb.CacheType, remoteInstanceName string, digestFunction repb.DigestFunction_Value, in io.ReadSeeker) (*repb.Digest, error) {
	d, err := digest.Compute(in, digestFunction)
	if err != nil {
		return nil, err
	}
	resourceName := digest.NewResourceName(d, remoteInstanceName, cacheType, digestFunction)
	if resourceName.IsEmpty() {
		return d, nil
	}
	// Go back to the beginning so we can re-read the file contents as we upload.
	if _, err := in.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	wc, err := cache.Writer(ctx, resourceName.ToProto())
	if err != nil {
		return nil, err
	}
	defer wc.Close()
	_, err = io.Copy(wc, in)
	if err != nil {
		return nil, err
	}
	return d, wc.Commit()
}

func uploadProtoToCache(ctx context.Context, cache interfaces.Cache, cacheType rspb.CacheType, instanceName string, digestFunction repb.DigestFunction_Value, in proto.Message) (*repb.Digest, error) {
	data, err := proto.Marshal(in)
	if err != nil {
		return nil, err
	}
	reader := bytes.NewReader(data)
	return UploadBytesToCache(ctx, cache, cacheType, instanceName, digestFunction, reader)
}

func UploadBlobToCAS(ctx context.Context, bsClient bspb.ByteStreamClient, instanceName string, digestFunction repb.DigestFunction_Value, blob []byte) (*repb.Digest, error) {
	reader := bytes.NewReader(blob)
	d, err := digest.Compute(reader, digestFunction)
	if err != nil {
		return nil, err
	}
	resourceName := digest.NewCASResourceName(d, instanceName, digestFunction)
	if resourceName.IsEmpty() {
		return d, nil
	}
	maybeSetCompressor(resourceName)
	result, _, err := UploadFromReader(ctx, bsClient, resourceName, reader)
	return result, err
}

func UploadProtoToCAS(ctx context.Context, cache interfaces.Cache, instanceName string, digestFunction repb.DigestFunction_Value, in proto.Message) (*repb.Digest, error) {
	return uploadProtoToCache(ctx, cache, rspb.CacheType_CAS, instanceName, digestFunction, in)
}

// outputUploadLimiter limits how many CAS write RPCs are in flight at once
// across the whole process.
//
// Each of these RPCs consumes 1 slot until it finishes:
//   - A ByteStream write, including each chunk of a chunked upload
//   - A BatchUpdateBlobs request, regardless of how many blobs it holds
//
// Writes through an UploadWriter don't take a slot, because the caller decides
// how long the writer stays open. For example, the OCI read-through cacher
// keeps a writer open while it streams an image layer from the registry.
type outputUploadLimiter struct {
	init sync.Once
	sem  *semaphore.Weighted
}

// acquire waits for a slot and returns a func that releases it.
func (l *outputUploadLimiter) acquire(ctx context.Context) (release func(), err error) {
	limit := int64(*outputUploadConcurrency)
	if limit <= 0 {
		return func() {}, nil
	}
	l.init.Do(func() { l.sem = semaphore.NewWeighted(limit) })
	if err := l.sem.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	return func() { l.sem.Release(1) }, nil
}

func ResetOutputUploadLimiterForTest() {
	outputUploadLimit = &outputUploadLimiter{}
}

// BatchCASUploader uploads many files to CAS concurrently, batching small
// uploads together and falling back to bytestream uploads for large files.
type BatchCASUploader struct {
	ctx             context.Context
	env             environment.Env
	eg              *errgroup.Group
	unsentBatchReq  *repb.BatchUpdateBlobsRequest
	uploads         map[digest.Key]struct{}
	instanceName    string
	digestFunction  repb.DigestFunction_Value
	unsentBatchSize int64
	stats           UploadStats
	chunkingParams  *repb.FastCdc2020Params
}

// NewBatchCASUploader returns an uploader to be used only for the given request
// context (it should not be used outside the lifecycle of the request).
func NewBatchCASUploader(ctx context.Context, env environment.Env, instanceName string, digestFunction repb.DigestFunction_Value, chunkingParams *repb.FastCdc2020Params) *BatchCASUploader {
	eg, ctx := errgroup.WithContext(ctx)
	return &BatchCASUploader{
		ctx:             ctx,
		env:             env,
		eg:              eg,
		unsentBatchReq:  &repb.BatchUpdateBlobsRequest{InstanceName: instanceName, DigestFunction: digestFunction},
		unsentBatchSize: 0,
		instanceName:    instanceName,
		digestFunction:  digestFunction,
		uploads:         make(map[digest.Key]struct{}),
		chunkingParams:  chunkingParams,
	}
}

// Upload adds the given content to the current batch or begins a streaming
// upload if it exceeds the maximum batch size. It closes r when it is no
// longer needed.
func (ul *BatchCASUploader) Upload(d *repb.Digest, rsc io.ReadSeekCloser) error {
	// De-dupe uploads by digest.
	dk := digest.NewKey(d)
	if _, ok := ul.uploads[dk]; ok {
		ul.stats.DuplicateBytes += d.GetSizeBytes()
		return rsc.Close()
	}
	ul.uploads[dk] = struct{}{}
	ul.stats.UploadedObjects++
	ul.stats.UploadedBytes += d.GetSizeBytes()

	rsc.Seek(0, 0)
	r := io.ReadCloser(rsc)

	compressor := repb.Compressor_IDENTITY
	if *enableUploadCompression && d.GetSizeBytes() >= minSizeBytesToCompress {
		compressor = repb.Compressor_ZSTD
	}

	// Note: With the default chunk size, all chunk-eligible blobs are
	// routed to bytestream.
	if d.GetSizeBytes() > BatchUploadLimitBytes {
		resourceName := digest.NewCASResourceName(d, ul.instanceName, ul.digestFunction)
		resourceName.SetCompressor(compressor)

		if ras, ok := rsc.(readAtSeeker); ok && ul.chunkingParams.GetAvgChunkSizeBytes() > 0 {
			ul.eg.Go(func() error {
				defer r.Close()
				_, _, err := uploadFromReaderWithChunking(ul.ctx, ul.env, resourceName, ras, ul.chunkingParams)
				return err
			})
			return nil
		}

		byteStreamClient := ul.env.GetByteStreamClient()
		if byteStreamClient == nil {
			defer r.Close()
			return status.InvalidArgumentError("missing bytestream client")
		}
		ul.eg.Go(func() error {
			defer r.Close()
			_, _, err := UploadFromReader(ul.ctx, byteStreamClient, resourceName, r)
			return err
		})
		return nil
	}
	b, err := io.ReadAll(r)
	if err != nil {
		defer r.Close()
		return err
	}
	if err := r.Close(); err != nil {
		return err
	}

	if compressor == repb.Compressor_ZSTD {
		b = compression.CompressZstd(nil, b)
	}
	additionalSize := int64(len(b))
	if ul.unsentBatchSize+additionalSize > BatchUploadLimitBytes {
		ul.flushCurrentBatch()
	}
	ul.unsentBatchReq.Requests = append(ul.unsentBatchReq.Requests, &repb.BatchUpdateBlobsRequest_Request{
		Digest:     d,
		Data:       b,
		Compressor: compressor,
	})
	ul.unsentBatchSize += additionalSize
	return nil
}

func (ul *BatchCASUploader) UploadProto(in proto.Message) (*repb.Digest, error) {
	data, err := proto.Marshal(in)
	if err != nil {
		return nil, err
	}
	d, err := digest.Compute(bytes.NewReader(data), ul.digestFunction)
	if err != nil {
		return nil, err
	}
	if err := ul.Upload(d, NewBytesReadSeekCloser(data)); err != nil {
		return nil, err
	}
	return d, nil
}

func (ul *BatchCASUploader) UploadFile(path string) (*repb.Digest, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	d, err := digest.Compute(f, ul.digestFunction)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}

	// Add output files to the filecache.
	if ul.env.GetFileCache() != nil {
		if err := ul.env.GetFileCache().AddFile(ul.ctx, &repb.FileNode{Digest: d, IsExecutable: isExecutable(info)}, path); err != nil {
			log.Warningf("Error adding file to filecache: %s", err)
		}
	}

	// Note: uploader.Upload will close the file.
	if err := ul.Upload(d, f); err != nil {
		return nil, err
	}
	return d, nil
}

func (ul *BatchCASUploader) flushCurrentBatch() error {
	casClient := ul.env.GetContentAddressableStorageClient()
	if casClient == nil {
		return status.InvalidArgumentError("missing CAS client")
	}

	req := ul.unsentBatchReq
	ul.unsentBatchReq = &repb.BatchUpdateBlobsRequest{
		InstanceName:   ul.instanceName,
		DigestFunction: ul.digestFunction,
	}
	ul.unsentBatchSize = 0
	ul.eg.Go(func() error {
		rsp, err := BatchUpdateBlobs(ul.ctx, casClient, req)
		if err != nil {
			return err
		}
		for i, fileResponse := range rsp.GetResponses() {
			if fileResponse.GetStatus().GetCode() == int32(gcodes.InvalidArgument) && i < len(req.GetRequests()) {
				// If there is a hash mismatch, re-hash the uncompressed payload
				// to check whether a concurrent mutation occurred after we
				// computed the original digest.
				ri := req.GetRequests()[i]
				b, err := decompressBytes(ri.GetData(), ri.GetDigest(), ri.GetCompressor())
				if err != nil {
					log.CtxWarningf(ul.ctx, "Error decompressing blob while checking for concurrent mutation: %s", err)
				} else {
					if err := checkConcurrentMutation(fileResponse.GetDigest(), ul.digestFunction, bytes.NewReader(b)); err != nil {
						return status.WrapError(err, "check for concurrent mutation during upload")
					}
				}
			}
			if fileResponse.GetStatus().GetCode() != int32(gcodes.OK) {
				return gstatus.Error(gcodes.Code(fileResponse.GetStatus().GetCode()), fmt.Sprintf("Error uploading file: %v", fileResponse.GetDigest()))
			}
		}
		return nil
	})
	return nil
}

func (ul *BatchCASUploader) Wait() error {
	if len(ul.unsentBatchReq.GetRequests()) > 0 {
		if err := ul.flushCurrentBatch(); err != nil {
			return err
		}
	}
	return ul.eg.Wait()
}

func decompressBytes(b []byte, d *repb.Digest, compressor repb.Compressor_Value) ([]byte, error) {
	if compressor == repb.Compressor_ZSTD {
		buf := make([]byte, 0, d.GetSizeBytes())
		return compression.DecompressZstd(buf, b)
	}
	return b, nil
}

// Re-computes the digest for the given reader and compares it to a digest
// computed previously. Returns an error if the digests do not match or if
// there is an error re-computing the digest.
func checkConcurrentMutation(originalDigest *repb.Digest, digestFunction repb.DigestFunction_Value, r io.ReadSeeker) error {
	if _, err := r.Seek(0, io.SeekStart); err != nil {
		return status.DataLossErrorf("seek: %s", err)
	}
	computedDigest, err := digest.Compute(r, digestFunction)
	if err != nil {
		return status.DataLossErrorf("recompute digest: %s", err)
	}
	if !digest.Equal(computedDigest, originalDigest) {
		return status.InvalidArgumentErrorf("possible concurrent mutation detected: digest changed from %s to %s", digest.String(originalDigest), digest.String(computedDigest))
	}
	return nil
}

// UploadStats contains the statistics for a batch of uploads.
type UploadStats struct {
	UploadedObjects, UploadedBytes, DuplicateBytes int64
}

// Stats returns information about all the uploads in this BatchCASUploader.
// It's only correct to call it after Wait.
func (ul *BatchCASUploader) Stats() UploadStats {
	return ul.stats
}

type bytesReadSeekCloser struct {
	readAtSeeker
}

func NewBytesReadSeekCloser(b []byte) io.ReadSeekCloser {
	return &bytesReadSeekCloser{bytes.NewReader(b)}
}
func (*bytesReadSeekCloser) Close() error { return nil }

// UploadDirectoryToCAS uploads all the files in a given directory to the CAS
// as well as the directory structure, and returns the digest of the root
// Directory proto that can be used to fetch the uploaded contents.
func UploadDirectoryToCAS(ctx context.Context, env environment.Env, instanceName string, digestFunction repb.DigestFunction_Value, rootDirPath string) (*repb.Digest, *repb.Digest, error) {
	ul := NewBatchCASUploader(ctx, env, instanceName, digestFunction, nil /*=chunkingParams*/)

	// Recursively find and upload all descendant dirs.
	visited, rootDirectoryDigest, err := uploadDir(ul, rootDirPath, nil /*=visited*/)
	if err != nil {
		return nil, nil, err
	}
	if len(visited) == 0 {
		return nil, nil, status.InternalError("empty directory list after uploading directory tree; this should never happen")
	}
	// Upload the tree, which consists of the root dir as well as all descendant
	// dirs.
	rootTree := &repb.Tree{Root: visited[0], Children: visited[1:]}
	treeDigest, err := ul.UploadProto(rootTree)
	if err != nil {
		return nil, nil, err
	}
	if err := ul.Wait(); err != nil {
		return nil, nil, err
	}
	return rootDirectoryDigest, treeDigest, nil
}

func uploadDir(ul *BatchCASUploader, dirPath string, visited []*repb.Directory) ([]*repb.Directory, *repb.Digest, error) {
	dir := &repb.Directory{}
	// Append the directory before doing any other work, so that the root
	// directory is located at visited[0] at the end of recursion.
	visited = append(visited, dir)
	entries, err := os.ReadDir(dirPath)
	if err != nil {
		return nil, nil, err
	}
	for _, entry := range entries {
		name := entry.Name()
		path := filepath.Join(dirPath, name)

		if entry.IsDir() {
			var d *repb.Digest
			visited, d, err = uploadDir(ul, path, visited)
			if err != nil {
				return nil, nil, err
			}
			dir.Directories = append(dir.Directories, &repb.DirectoryNode{
				Name:   name,
				Digest: d,
			})
		} else if entry.Type().IsRegular() {
			info, err := entry.Info()
			if err != nil {
				return nil, nil, err
			}
			d, err := ul.UploadFile(path)
			if err != nil {
				return nil, nil, err
			}
			dir.Files = append(dir.Files, &repb.FileNode{
				Name:         name,
				Digest:       d,
				IsExecutable: isExecutable(info),
			})
		} else if entry.Type()&os.ModeSymlink == os.ModeSymlink {
			target, err := os.Readlink(path)
			if err != nil {
				return nil, nil, err
			}
			dir.Symlinks = append(dir.Symlinks, &repb.SymlinkNode{
				Name:   name,
				Target: target,
			})
		}
	}
	digest, err := ul.UploadProto(dir)
	if err != nil {
		return nil, nil, err
	}
	return visited, digest, nil
}

func isExecutable(info os.FileInfo) bool {
	return info.Mode()&0100 != 0
}

type tree struct {
	dirs     []*repb.Directory
	subtrees []*digest.CASResourceName
}

func streamTreeWithRetries(ctx context.Context, casClient repb.ContentAddressableStorageClient, root *digest.CASResourceName, sendCachedSubtreeDigests bool) (*tree, error) {
	return retry.Do(ctx, retryOptions("StreamTree"), func(ctx context.Context) (*tree, error) {
		t, err := streamTree(ctx, casClient, root, sendCachedSubtreeDigests)
		if status.IsNotFoundError(err) {
			return nil, retry.NonRetryableError(err)
		}
		return t, err
	})
}

func streamTree(ctx context.Context, casClient repb.ContentAddressableStorageClient, root *digest.CASResourceName, sendCachedSubtreeDigests bool) (*tree, error) {
	var dirs []*repb.Directory
	var subtrees []*digest.CASResourceName
	nextPageToken := ""
	for {
		stream, err := casClient.GetTree(ctx, &repb.GetTreeRequest{
			RootDigest:               root.GetDigest(),
			InstanceName:             root.GetInstanceName(),
			PageToken:                nextPageToken,
			DigestFunction:           root.GetDigestFunction(),
			SendCachedSubtreeDigests: sendCachedSubtreeDigests,
		})
		if err != nil {
			return nil, err
		}
		for {
			rsp, err := stream.Recv()
			if err == io.EOF {
				break
			}
			if err != nil {
				return nil, err
			}
			nextPageToken = rsp.GetNextPageToken()
			dirs = append(dirs, rsp.GetDirectories()...)
			for _, st := range rsp.GetSubtrees() {
				subtrees = append(subtrees, digest.NewCASResourceName(st.GetDigest(), st.GetInstanceName(), st.GetDigestFunction()))
			}
		}
		if nextPageToken == "" {
			break
		}
	}
	if !sendCachedSubtreeDigests && len(subtrees) > 0 {
		return nil, status.InternalError("Received subtrees even though they weren't requested!")
	}
	return &tree{dirs: dirs, subtrees: subtrees}, nil
}

// Makes a salted pointer to the specified file in the filecache - we add in
// the salt so that we can invalidate the entire filecache-based treecache
// if needed.
// Exposed for testing--no reason to use outside of this package.
func MakeFileNode(r *digest.CASResourceName) (*repb.FileNode, error) {
	buf := strings.NewReader(fmt.Sprintf("%s/%d", r.GetDigest().GetHash(), r.GetDigest().GetSizeBytes()) + r.GetInstanceName() + "_treecache_" + *filecacheTreeSalt)
	d, err := digest.Compute(buf, r.GetDigestFunction())
	if err != nil {
		return nil, err
	}
	return &repb.FileNode{Digest: &repb.Digest{Hash: d.GetHash(), SizeBytes: 0}}, nil
}

func getTreeCacheFromFilecache(ctx context.Context, r *digest.CASResourceName, fc interfaces.FileCache) (*capb.TreeCache, int, error) {
	file, err := MakeFileNode(r)
	if err != nil {
		return nil, 0, err
	}
	buf, err := fc.Read(ctx, file)
	if err != nil {
		return nil, 0, err
	}
	out := &capb.TreeCache{}
	if err := proto.Unmarshal(buf, out); err != nil {
		return nil, 0, err
	}

	return out, len(buf), nil
}

func writeTreeCacheToFilecache(ctx context.Context, r *digest.CASResourceName, data *capb.TreeCache, fc interfaces.FileCache) (int, error) {
	file, err := MakeFileNode(r)
	if err != nil {
		return 0, err
	}
	contents, err := proto.Marshal(data)
	if err != nil {
		return 0, err
	}

	return fc.Write(ctx, file, contents)
}

func getSubtree(ctx context.Context, subtree *digest.CASResourceName, fc interfaces.FileCache, bs bspb.ByteStreamClient) ([]*capb.DirectoryWithDigest, error) {
	// First, check the filecache.
	treeCache, bytesRead, err := getTreeCacheFromFilecache(ctx, subtree, fc)
	if err == nil {
		// We found the file in the filecache.
		metrics.GetTreeFilecacheBytesRead.Add(float64(bytesRead))
		metrics.GetTreeFilecacheTreesRead.Add(1)
		metrics.GetTreeDirectoryLookupCount.With(prometheus.Labels{
			metrics.CacheLocationLabel: "filecache",
		}).Add(float64(len(treeCache.GetChildren())))
	} else if status.IsNotFoundError(err) {
		// Not in the filecache--fetch from bytestream instead.
		treeCache = &capb.TreeCache{}
		err := GetBlobAsProto(ctx, bs, subtree, treeCache)
		if err != nil {
			// Shouldn't happen! The remote server just told us about the tree.
			return nil, err
		}
		bytesWritten, err := writeTreeCacheToFilecache(ctx, subtree, treeCache, fc)
		if err != nil {
			return nil, err
		}
		metrics.GetTreeFilecacheBytesWritten.Add(float64(bytesWritten))
		metrics.GetTreeFilecacheTreesWritten.Add(1)
		metrics.GetTreeDirectoryLookupCount.With(prometheus.Labels{
			metrics.CacheLocationLabel: "remote",
		}).Add(float64(len(treeCache.GetChildren())))
	} else {
		// Filecache read failed for some more nefarious reason.
		return nil, err
	}

	// Fetch any treecache splits.  This looks recursive, but we currently
	// guarantee that splits will only be one level deep.  This splitting
	// exists to save storage space for large node_modules dirs, etc.
	if len(treeCache.GetTreeCacheChildren()) > 0 {
		subtreeEG, subtreeCtx := errgroup.WithContext(ctx)
		var stMutex sync.Mutex
		for _, child := range treeCache.GetTreeCacheChildren() {
			subtreeEG.Go(func() error {
				r, err := digest.CASResourceNameFromProto(child)
				if err != nil {
					return err
				}
				childDirs, err := getSubtree(subtreeCtx, r, fc, bs)
				if err != nil {
					return err
				}

				stMutex.Lock()
				defer stMutex.Unlock()
				treeCache.Children = append(treeCache.Children, childDirs...)
				return nil
			})
		}
		if err := subtreeEG.Wait(); err != nil {
			return nil, err
		}
	}

	return treeCache.Children, nil
}

func getAndCacheTreeFromRootDirectoryDigest(ctx context.Context, casClient repb.ContentAddressableStorageClient, r *digest.CASResourceName, fc interfaces.FileCache, bs bspb.ByteStreamClient) ([]*repb.Directory, error) {
	tree, err := streamTreeWithRetries(ctx, casClient, r, true && fc != nil)
	if err != nil {
		return nil, err
	}

	uncachedDirCount := len(tree.dirs)
	metrics.GetTreeDirectoryLookupCount.With(prometheus.Labels{
		metrics.CacheLocationLabel: "uncached",
	}).Add(float64(uncachedDirCount))

	allStDirs := make([]*repb.Directory, 0)

	// Fetch each subtree digest.
	if len(tree.subtrees) > 0 {
		var stMutex sync.Mutex
		subtreeEG, subtreeCtx := errgroup.WithContext(ctx)
		for _, st := range tree.subtrees {
			subtreeEG.Go(func() error {
				stDirs, err := getSubtree(subtreeCtx, st, fc, bs)
				if err != nil {
					return err
				}

				stMutex.Lock()
				defer stMutex.Unlock()
				for _, dwd := range stDirs {
					allStDirs = append(allStDirs, dwd.GetDirectory())
				}
				return nil
			})
		}
		if err := subtreeEG.Wait(); err != nil {
			return nil, err
		}
	}

	tree.dirs = append(tree.dirs, allStDirs...)

	// TODO(jdhollen): if we want, we can dedupe the directories here using the
	// DirectoryWithDigest protos above.  Doesn't seem critical for now, though.
	return tree.dirs, nil
}

func GetAndMaybeCacheTreeFromRootDirectoryDigest(ctx context.Context, casClient repb.ContentAddressableStorageClient, r *digest.CASResourceName, fc interfaces.FileCache, bs bspb.ByteStreamClient) (*repb.Tree, error) {
	if r.IsEmpty() {
		return &repb.Tree{Root: &repb.Directory{}}, nil
	}
	var dirs []*repb.Directory
	if fc != nil && bs != nil && *requestCachedSubtreeDigests {
		out, err := getAndCacheTreeFromRootDirectoryDigest(ctx, casClient, r, fc, bs)
		if err != nil {
			return nil, err
		}
		dirs = out
	} else {
		tree, err := streamTreeWithRetries(ctx, casClient, r, false)
		if err != nil {
			return nil, err
		}
		if len(tree.subtrees) > 0 {
			return nil, status.InternalError("GetTree received a tree with subtrees, but subtrees are disabled.")
		}
		dirs = tree.dirs
	}

	if len(dirs) == 0 {
		return &repb.Tree{Root: &repb.Directory{}}, nil
	}

	return &repb.Tree{
		Root:     dirs[0],
		Children: dirs[1:],
	}, nil
}

func GetTreeFromRootDirectoryDigest(ctx context.Context, casClient repb.ContentAddressableStorageClient, r *digest.CASResourceName) (*repb.Tree, error) {
	return GetAndMaybeCacheTreeFromRootDirectoryDigest(ctx, casClient, r, nil, nil)
}

func maybeSetCompressor(rn *digest.CASResourceName) {
	if *enableUploadCompression && rn.GetDigest().GetSizeBytes() >= minSizeBytesToCompress {
		rn.SetCompressor(repb.Compressor_ZSTD)
	}
}

type UploadWriter struct {
	cancel       context.CancelFunc
	stream       bspb.ByteStream_WriteClient
	sender       *rpcutil.Sender[*bspb.WriteRequest, *bspb.WriteResponse]
	uploadString string

	bytesUploaded int64
	committedSize int64

	sendErr   error
	committed bool
	closed    bool

	buf           []byte
	bytesBuffered int

	useZstd bool
	cbuf    []byte
}

// Write copies the input bytes to an internal buffer and may send some or all of the bytes to the CAS.
// Bytes are not guaranteed to be uploaded to the CAS until a call to Commit() succeeds.
// Returning status.AlreadyExists indicates that the blob already exists in the CAS and no further writes are necessary.
func (uw *UploadWriter) Write(p []byte) (int, error) {
	if uw.closed {
		return 0, status.FailedPreconditionError("Cannot write to UploadWriter after it is closed")
	}
	if uw.committed {
		return 0, status.FailedPreconditionError("Cannot write to UploadWriter after it is committed")
	}
	if uw.sendErr != nil {
		return 0, status.WrapError(uw.sendErr, "UploadWriter already encountered send error, cannot write")
	}
	written := 0
	for len(p) > 0 {
		n := copy(uw.buf[uw.bytesBuffered:], p)
		uw.bytesBuffered += n
		written += n
		if err := uw.flush(false /* finish */); err != nil {
			return written, err
		}
		p = p[n:]
	}
	return written, nil
}

// flush sends a WriteRequest to the CAS if the internal buffer is full
// or if this is the last write (finish=true).
func (uw *UploadWriter) flush(finish bool) error {
	if !finish && uw.bytesBuffered < len(uw.buf) {
		return nil
	}
	data := uw.buf[:uw.bytesBuffered]
	if uw.useZstd {
		// If CompressZstd allocates a new buffer for the compressed bytes,
		// use it to send the request and then let it be garbaged collected.
		// We will put uw.cbuf back into the pool on Close().
		data = compression.CompressZstd(uw.cbuf[:0], uw.buf[:uw.bytesBuffered])
	}
	req := &bspb.WriteRequest{
		Data:         data,
		ResourceName: uw.uploadString,
		WriteOffset:  uw.bytesUploaded,
		FinishWrite:  finish,
	}
	uw.sendErr = uw.sender.SendWithTimeout(req, *casRPCTimeout)
	if uw.sendErr != nil {
		if uw.sendErr == io.EOF {
			// The server closed the stream, so we need to call CloseAndRecv
			// to find the error.
			rsp, err := uw.stream.CloseAndRecv()
			if err != nil && status.IsAlreadyExistsError(err) {
				uw.committedSize = -1
			}
			if err == nil {
				uw.committedSize = rsp.GetCommittedSize()
				// byte_stream_server.go doesn't return an error when the
				// resource already exists, but this is the only case where
				// send returns EOF and recv returns nil.
				err = status.AlreadyExistsError(req.GetResourceName())
			}
			uw.sendErr = err
		}
		return uw.sendErr
	}
	uw.bytesUploaded += int64(len(data))
	uw.bytesBuffered = 0
	return nil
}

// Commit sends any bytes remaining in the internal buffer to the CAS
// and tells the server that the stream is done sending writes.
func (uw *UploadWriter) Commit() error {
	defer uw.cancel()
	if uw.closed {
		return status.FailedPreconditionError("UploadWriter already closed, cannot commit")
	}
	if uw.committed {
		return nil
	}
	if uw.sendErr != nil {
		if status.IsAlreadyExistsError(uw.sendErr) {
			uw.committed = true
			return nil
		}
		return status.WrapError(uw.sendErr, "UploadWriter already encountered send error, cannot commit")
	}

	uw.committed = true
	err := uw.flush(true /* finish */)
	if err != nil {
		if status.IsAlreadyExistsError(err) {
			// If we know the resource already exists, flush already called
			// CloseAndRecv and populated uw.committedSize. Don't return an
			// error because from the clients point of view, the write
			// succeeded. Also, sends are not guaranteed to return an EOF, so
			// it's possible the server didn't let us know that the object
			// exists. For consistency, it's better to always return nil instead
			// of sometimes returning AlreadyExists here.
			return nil
		}
		return err
	}
	rsp, err := uw.stream.CloseAndRecv()
	if err != nil {
		if status.IsAlreadyExistsError(err) {
			uw.committedSize = -1
			return nil
		}
		return err
	}
	uw.committedSize = rsp.GetCommittedSize()
	return nil
}

// Close closes the underlying stream and returns an internal buffer to the pool.
// It is expected (and safe) to call Close even if Commit fails.
func (uw *UploadWriter) Close() error {
	if uw.closed {
		return status.FailedPreconditionError("UploadWriter already closed, cannot close again")
	}
	uw.closed = true
	uw.cancel()
	uploadBufPool.Put(uw.buf)
	if uw.useZstd {
		uploadBufPool.Put(uw.cbuf)
	}
	return nil
}

func (uw *UploadWriter) GetCommittedSize() int64 {
	return uw.committedSize
}

func (uw *UploadWriter) GetBytesUploaded() int64 {
	return uw.bytesUploaded
}

// Assert that UploadWriter implements CommittedWriteCloser
var _ interfaces.CommittedWriteCloser = (*UploadWriter)(nil)

// NewUploadWriter returns an UploadWriter that writes to the CAS for the specific resource name.
// The blob is guaranteed to be written to the CAS only if all Write(...) calls and the Commit() calls succeed.
// The caller is responsible for checking data integrity using GetCommittedSize() and GetBytesUploaded().
// GetCommittedSize() can return -1 if the server terminated the write because the blob already exists.
//
// You must call Close() on an UploadWriter.
// You also must either
//   - call Commit() on the UploadWriter or
//   - encounter a non-EOF error in a call to Write(...)
func NewUploadWriter(ctx context.Context, bsClient bspb.ByteStreamClient, r *digest.CASResourceName) (*UploadWriter, error) {
	if bsClient == nil {
		return nil, status.FailedPreconditionError("ByteStreamClient not configured")
	}
	ctx, cancel := context.WithCancel(ctx)
	stream, err := openWriteStream(ctx, bsClient)
	if err != nil {
		cancel()
		return nil, err
	}

	bufSize := int64(digest.SafeBufferSize(r.ToProto(), uploadBufSizeBytes))
	sender := rpcutil.NewSender(cancel, stream)
	if r.GetCompressor() == repb.Compressor_ZSTD {
		return &UploadWriter{
			cancel:       cancel,
			stream:       stream,
			sender:       sender,
			uploadString: r.NewUploadString(),
			buf:          uploadBufPool.Get(bufSize),
			useZstd:      true,
			cbuf:         uploadBufPool.Get(compression.ZstdCompressBound(bufSize)),
		}, nil
	}
	return &UploadWriter{
		cancel:       cancel,
		stream:       stream,
		sender:       sender,
		uploadString: r.NewUploadString(),
		buf:          uploadBufPool.Get(bufSize),
	}, nil
}
