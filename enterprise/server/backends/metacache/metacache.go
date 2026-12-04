package metacache

import (
	"bytes"
	"context"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/backends/cache_config"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/filestore"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/gcsutil"
	"github.com/buildbuddy-io/buildbuddy/server/backends/blobstore/gcs"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/bytebufferpool"
	"github.com/buildbuddy-io/buildbuddy/server/util/compression"
	"github.com/buildbuddy-io/buildbuddy/server/util/disk"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/grpc_client"
	"github.com/buildbuddy-io/buildbuddy/server/util/ioutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/tracing"
	"github.com/jonboulle/clockwork"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"

	mdpb "github.com/buildbuddy-io/buildbuddy/proto/metadata"
	mdspb "github.com/buildbuddy-io/buildbuddy/proto/metadata_service"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rspb "github.com/buildbuddy-io/buildbuddy/proto/resource"
	sgpb "github.com/buildbuddy-io/buildbuddy/proto/storage"
)

var (
	config = flag.Struct("cache.meta_cache", cache_config.MetaCacheConfig{}, "Config to specify meta cache")
)

const (
	DefaultPartitionID = "default"

	// CompressorBufSizeBytes is the buffer size we use for each chunk when compressing data
	// It should be relatively large to get a good compression ratio bc each chunk is compressed independently
	CompressorBufSizeBytes = 4e6 // 4 MB

	// The max size of the read buffer, used to protect from invalid and malicious requests.
	maxReadBufferSize = 1024 * 1024 * 4

	// Default values for Options
	defaultName                        = "meta_cache"
	defaultMaxInlineFileSizeBytes      = int64(1024)
	defaultMinBytesAutoZstdCompression = int64(100)
	defaultMaxWriteGoroutines          = 10
	defaultMaxReadGoroutines           = 10
)

type Options struct {
	Name           string
	Clock          clockwork.Clock
	MetadataClient mdspb.MetadataServiceClient
	FileStorer     filestore.Store

	PartitionMappings []disk.PartitionMapping

	MinBytesAutoZstdCompression int64
	MaxInlineFileSizeBytes      int64

	MaxWriteGoroutines int
	MaxReadGoroutines  int

	MetadataBackend string

	GCSBucket      string
	GCSCredentials string
	GCSProjectID   string
	GCSAppName     string
	GCSTTLDays     int64
}

type Cache struct {
	env        environment.Env
	bufferPool *bytebufferpool.VariableSizePool
	opts       Options
}

// Register creates a new MetaCache from the configured flags and sets it in
// the provided env.
func Register(env *real_environment.RealEnv) error {
	if config.MetadataBackend == "" {
		return nil
	}
	opts, err := GetOptionsFromConfig(env, config)
	if err != nil {
		return err
	}
	mc, err := New(env, opts)
	if err != nil {
		return status.InternalErrorf("Error configuring meta cache: %s", err)
	}
	if env.GetCache() != nil {
		log.Warningf("Overriding configured cache with metacache [%s].", mc.opts.Name)
	}
	env.SetCache(mc)
	return nil

}

func GetOptionsFromConfig(env environment.Env, cfg *cache_config.MetaCacheConfig) (Options, error) {
	emptyOpts := Options{}
	if cfg == nil {
		return emptyOpts, status.FailedPreconditionErrorf("meta cache config is nil")
	}
	if cfg.MetadataBackend == "" {
		return emptyOpts, status.FailedPreconditionError("Meta cache metadata backend must be set")
	}
	opts := Options{
		Name:                        cfg.Name,
		MetadataBackend:             cfg.MetadataBackend,
		PartitionMappings:           cfg.PartitionMappings,
		MaxInlineFileSizeBytes:      cfg.MaxInlineFileSizeBytes,
		MinBytesAutoZstdCompression: cfg.MinBytesAutoZstdCompression,
		MaxReadGoroutines:           cfg.MaxReadGoroutines,
		MaxWriteGoroutines:          cfg.MaxWriteGoroutines,
		GCSBucket:                   cfg.GCSConfig.Bucket,
		GCSCredentials:              cfg.GCSConfig.Credentials,
		GCSProjectID:                cfg.GCSConfig.ProjectID,
		GCSAppName:                  cfg.GCSConfig.AppName,
	}

	if cfg.GCSConfig.TTLDays != nil {
		opts.GCSTTLDays = *cfg.GCSConfig.TTLDays
	}

	return opts, nil
}

func setOptionDefaults(opts *Options) {
	if opts.Name == "" {
		opts.Name = defaultName
	}
	if opts.MaxInlineFileSizeBytes == 0 {
		opts.MaxInlineFileSizeBytes = defaultMaxInlineFileSizeBytes
	}
	if opts.MinBytesAutoZstdCompression == 0 {
		opts.MinBytesAutoZstdCompression = defaultMinBytesAutoZstdCompression
	}
	if opts.MaxWriteGoroutines == 0 {
		opts.MaxWriteGoroutines = defaultMaxWriteGoroutines
	}
	if opts.MaxReadGoroutines == 0 {
		opts.MaxReadGoroutines = defaultMaxReadGoroutines
	}
	if opts.Clock == nil {
		opts.Clock = clockwork.NewRealClock()
	}
}

func New(env environment.Env, opts Options) (*Cache, error) {
	localOpts := opts
	setOptionDefaults(&localOpts)
	if localOpts.MetadataClient == nil {
		if localOpts.MetadataBackend == "" {
			return nil, status.FailedPreconditionError("Meta cache metadata client or metadata backend must be set")
		}
		conn, err := grpc_client.DialInternalWithPoolSize(env, opts.MetadataBackend, 2)
		if err != nil {
			return nil, status.UnavailableErrorf("could not dial metadata-server backend %q: %s", opts.MetadataBackend, err)
		}
		client := mdspb.NewMetadataServiceClient(conn)
		localOpts.MetadataClient = client
	}

	if localOpts.FileStorer == nil {
		filestoreOpts := make([]filestore.Option, 0)
		if opts.GCSBucket != "" {
			// Create a new GCS Client with compression disabled. This cache
			// will already compress blobs before storing them, so we don't
			// want the gcs lib to attempt to compress them too.
			ctx := env.GetServerContext()
			gcsBlobstore, err := gcs.NewGCSBlobStore(ctx, opts.GCSBucket, "", opts.GCSCredentials, opts.GCSProjectID, false /*=enableCompression*/)
			if err != nil {
				return nil, err
			}
			// Because eviction is critical to how the cache works, if
			// we're unable to ensure the bucket TTL is set correctly we
			// return an error.
			if err := gcsBlobstore.SetBucketCustomTimeTTL(ctx, opts.GCSTTLDays); err != nil {
				return nil, err
			}
			filestoreOpts = append(filestoreOpts, filestore.WithGCSBlobstore(gcsBlobstore, opts.GCSAppName))
			log.Infof("Meta Cache: GCS TTL is set to %d days", opts.GCSTTLDays)
			localOpts.FileStorer = filestore.New(filestoreOpts...)
		}
	}

	return &Cache{
		env:        env,
		bufferPool: bytebufferpool.VariableSize(CompressorBufSizeBytes),
		opts:       localOpts,
	}, nil
}

func (c *Cache) encryptionEnabled(ctx context.Context) (bool, error) {
	if !authutil.EncryptionEnabled(ctx, c.env.GetAuthenticator()) {
		return false, nil
	}
	if c.env.GetCrypter() == nil {
		return false, status.FailedPreconditionError("encryption requested, but crypter not available")
	}
	return true, nil
}

// activeEncryption selects the key metadata for file records and encryptors so
// that a write uses the same key for both. It returns nil if encryption is disabled.
func (c *Cache) activeEncryption(ctx context.Context) (*sgpb.EncryptionMetadata, error) {
	enabled, err := c.encryptionEnabled(ctx)
	if err != nil {
		return nil, err
	}
	if !enabled {
		return nil, nil
	}
	ak, err := c.env.GetCrypter().ActiveKey(ctx)
	if err != nil {
		return nil, status.UnavailableErrorf("encryption key not available: %s", err)
	}
	return ak, nil
}

func (c *Cache) userGroupID(ctx context.Context) string {
	user, err := c.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		return interfaces.AuthAnonymousUser
	}
	return user.GetGroupID()
}

func (c *Cache) lookupPartitionID(remoteInstanceName, groupID string) string {
	for _, pm := range c.opts.PartitionMappings {
		if pm.GroupID == groupID && strings.HasPrefix(remoteInstanceName, pm.Prefix) {
			return pm.PartitionID
		}
	}
	return DefaultPartitionID
}

func (c *Cache) makeFileRecord(groupID string, encryptionMetadata *sgpb.EncryptionMetadata, r *rspb.ResourceName) (*sgpb.FileRecord, error) {
	digestFunction := r.GetDigestFunction()
	if digestFunction == repb.DigestFunction_UNKNOWN {
		digestFunction = repb.DigestFunction_SHA256
	}
	if err := digest.Validate(r.GetDigest(), digestFunction); err != nil {
		return nil, err
	}

	var encryption *sgpb.Encryption
	if encryptionMetadata != nil {
		encryption = &sgpb.Encryption{KeyId: encryptionMetadata.GetEncryptionKeyId()}
	}
	return &sgpb.FileRecord{
		Isolation: &sgpb.Isolation{
			CacheType:          r.GetCacheType(),
			RemoteInstanceName: r.GetInstanceName(),
			PartitionId:        c.lookupPartitionID(r.GetInstanceName(), groupID),
			GroupId:            groupID,
		},
		Digest:         r.GetDigest(),
		DigestFunction: digestFunction,
		Compressor:     r.GetCompressor(),
		Encryption:     encryption,
	}, nil
}

// lookupMetadata returns the file metadata for r, or a NotFound error if it
// does not exist.
func (c *Cache) lookupMetadata(ctx context.Context, r *rspb.ResourceName, encryption *sgpb.EncryptionMetadata) (*sgpb.FileMetadata, error) {
	fileRecord, err := c.makeFileRecord(c.userGroupID(ctx), encryption, r)
	if err != nil {
		return nil, err
	}

	mds, err := c.lookupMetadatas(ctx, fileRecord)
	if err != nil {
		return nil, err
	}
	if len(mds) != 1 {
		log.CtxErrorf(ctx, "File record %v found multiple metadatas: %v", fileRecord, mds)
		return nil, status.InternalError("only one metadata record should match query")
	}
	md := mds[0]
	if md.GetFileRecord() == nil {
		// MetadataService.Get doesn't have an explicit "not found" response,
		// but it returns an empty FileMetadata if the record is not found.
		// Because proto marshalling and unmarshalling turns a repeated field
		// with nils into a repeated field with empty structs, we need to check
		// if the proto is empty rather than nil. The easiest way to do this is
		// check if a field that should always be set is nil.
		return nil, status.NotFoundErrorf("File metadata not found for %v", r)
	}
	return md, nil
}

// lookupMetadatas returns metadata index-aligned to records; a not-found entry
// carries a nil FileRecord (an empty FileMetadata after proto round-trip).
func (c *Cache) lookupMetadatas(ctx context.Context, records ...*sgpb.FileRecord) ([]*sgpb.FileMetadata, error) {
	req := &mdpb.GetRequest{
		FileRecords: records,
	}
	rsp, err := c.opts.MetadataClient.Get(ctx, req)
	if err != nil {
		return nil, err
	}
	return rsp.GetFileMetadatas(), nil
}

func (c *Cache) setMetadatas(ctx context.Context, metadatas ...*sgpb.FileMetadata) error {
	req := &mdpb.SetRequest{
		SetOperations: make([]*mdpb.SetRequest_SetOperation, len(metadatas)),
	}
	for i, md := range metadatas {
		req.SetOperations[i] = &mdpb.SetRequest_SetOperation{
			FileMetadata: md,
		}
	}
	_, err := c.opts.MetadataClient.Set(ctx, req)
	return err
}

func (c *Cache) deleteFileAndMetadata(ctx context.Context, fileRecord *sgpb.FileRecord, atimeToMatch int64) error {
	req := &mdpb.DeleteRequest{
		DeleteOperations: []*mdpb.DeleteRequest_DeleteOperation{{
			FileRecord: fileRecord,
			MatchAtime: atimeToMatch,
		}},
	}
	_, err := c.opts.MetadataClient.Delete(ctx, req)
	return err
}

func (c *Cache) handleMetadataMismatch(ctx context.Context, causeErr error, md *sgpb.FileMetadata) bool {
	if !status.IsNotFoundError(causeErr) && !os.IsNotExist(causeErr) {
		return false
	}
	storageMetadata := md.GetStorageMetadata()

	switch {
	case storageMetadata.GetInlineMetadata() != nil:
		log.Errorf("Impossible metadata mismatch: something is broken")
		return false
	case storageMetadata.GetGcsMetadata() != nil:
		break
	default:
		log.Errorf("Unexpected metadata (not gcs or inline): %v", md)
		return false
	}

	log.Warningf("[%s] Metadata record found (%+v) but blob was not: %s", c.opts.Name, md, causeErr)
	if err := c.deleteFileAndMetadata(ctx, md.GetFileRecord(), md.GetLastAccessUsec()); err != nil {
		if status.IsNotFoundError(err) {
			return false // already deleted
		}
		log.Warningf("[%s] Error deleting metadata: %s", c.opts.Name, err)
		return false
	}
	return true
}

func (c *Cache) readerForStorage(ctx context.Context, storage *sgpb.StorageMetadata, offset, limit int64) (io.ReadCloser, error) {
	switch {
	case storage.GetInlineMetadata() != nil:
		return c.opts.FileStorer.InlineReader(storage.GetInlineMetadata(), offset, limit)
	case storage.GetGcsMetadata() != nil:
		return c.opts.FileStorer.BlobReader(ctx, storage.GetGcsMetadata(), offset, limit)
	default:
		return nil, status.InvalidArgumentErrorf("Unsupported storage metadata: %+v", storage)
	}
}

func (c *Cache) writerForRecord(ctx context.Context, fileRecord *sgpb.FileRecord, sizeHint int64) (interfaces.MetadataWriteCloser, error) {
	if sizeHint < c.opts.MaxInlineFileSizeBytes {
		// This returns a interfaces.MetadataWriteCloser, so
		// Commit() will not be called.
		return c.opts.FileStorer.InlineWriter(ctx, sizeHint), nil
	} else {
		// This returns a interfaces.CommittedMetadataWriteCloser, but
		// Commit() will still be called.
		return c.opts.FileStorer.BlobWriter(ctx, fileRecord)
	}
}

func (c *Cache) newWrappedWriter(ctx context.Context, fileRecord *sgpb.FileRecord, sizeHint int64, fn writeMetadataFn, encryptionMetadata *sgpb.EncryptionMetadata) (interfaces.CommittedWriteCloser, error) {
	wcm, err := c.writerForRecord(ctx, fileRecord, sizeHint)
	if err != nil {
		return nil, err
	}

	cwc := ioutil.NewCustomCommitWriteCloser(wcm)
	cwc.SetCommitFn(func(bytesWritten int64) error {
		now := c.opts.Clock.Now().UnixMicro()
		md := &sgpb.FileMetadata{
			FileRecord:         fileRecord,
			StorageMetadata:    wcm.Metadata(),
			EncryptionMetadata: encryptionMetadata,
			StoredSizeBytes:    bytesWritten,
			LastAccessUsec:     now,
			LastModifyUsec:     now,
		}
		if bytesWritten == 0 {
			log.Infof("Rejecting zero-length write. Metadata: %+v", md)
			return status.UnavailableError("zero-length writes are not allowed")
		}
		return fn(md)
	})

	wc := interfaces.CommittedWriteCloser(cwc)
	if encryptionMetadata != nil {
		ewc, err := c.env.GetCrypter().NewEncryptor(ctx, fileRecord.GetDigest(), wc, encryptionMetadata)
		if err != nil {
			_ = wc.Close()
			return nil, status.UnavailableErrorf("encryptor not available: %s", err)
		}
		encryptionMetadata = ewc.Metadata()
		wc = ewc
	}

	return wc, nil
}

type writeMetadataFn func(*sgpb.FileMetadata) error

// writerWithImmediateCommit returns an interfaces.CommittedWriteCloser that on
// Commit, it will call metadata server to write the metadata for the fileRecord
// immediately.
func (c *Cache) writerWithImmediateCommit(ctx context.Context, r *rspb.ResourceName, sizeHint int64) (interfaces.CommittedWriteCloser, error) {
	fn := func(md *sgpb.FileMetadata) error {
		return c.setMetadatas(ctx, md)
	}
	return c.writer(ctx, r, sizeHint, fn)
}

// writer returns an interfaces.CommittedWriteCloser that on Write
// will:
// (1) compress the data if shouldCompress is true; and then
// (2) encrypt the data if encryption is enabled
// (3) write the data using input wcm's Write method.
// On Commit, it will write the metadata for fileRecord using the provided
// writeMetadataFn.
func (c *Cache) writer(ctx context.Context, r *rspb.ResourceName, sizeHint int64, fn writeMetadataFn) (interfaces.CommittedWriteCloser, error) {
	ctx, spn := tracing.StartSpan(ctx)
	defer spn.End()
	setSingleResourceTraceAttributes(spn, r)
	// If data is not already compressed, return a writer that will compress
	// it before writing.
	// N.B. We only compress data *over* a given size, because compressing
	// very small blobs can often inflate their size.
	shouldCompress := r.GetCompressor() == repb.Compressor_IDENTITY && sizeHint >= c.opts.MinBytesAutoZstdCompression
	if shouldCompress {
		r = &rspb.ResourceName{
			Digest:         r.GetDigest(),
			DigestFunction: r.GetDigestFunction(),
			InstanceName:   r.GetInstanceName(),
			Compressor:     repb.Compressor_ZSTD,
			CacheType:      r.GetCacheType(),
		}
	}

	encryption, err := c.activeEncryption(ctx)
	if err != nil {
		return nil, err
	}
	fileRecord, err := c.makeFileRecord(c.userGroupID(ctx), encryption, r)
	if err != nil {
		return nil, err
	}

	wc, err := c.newWrappedWriter(ctx, fileRecord, sizeHint, fn, encryption)
	if err != nil {
		return nil, err
	}
	if shouldCompress {
		compressWC, err := compression.NewZstdCompressingWriteCommiter(wc, c.bufferPool, fileRecord.GetDigest().GetSizeBytes(), c.opts.Name)
		if err != nil {
			wc.Close()
			return nil, err
		}
		return compressWC, nil
	}
	return wc, nil
}

// Normal cache-like operations
func (c *Cache) Contains(ctx context.Context, r *rspb.ResourceName) (contains bool, resultErr error) {
	start := c.opts.Clock.Now()
	defer c.recordMetrics("Contains", resultErr, start)

	missing, err := c.FindMissing(ctx, []*rspb.ResourceName{r})
	if err != nil {
		return false, err
	}
	return len(missing) == 0, nil
}

func (c *Cache) Metadata(ctx context.Context, r *rspb.ResourceName) (cm *interfaces.CacheMetadata, resultErr error) {
	start := c.opts.Clock.Now()
	defer c.recordMetrics("Metadata", resultErr, start)
	ctx, spn := tracing.StartSpan(ctx)
	defer spn.End()
	setSingleResourceTraceAttributes(spn, r)

	encryption, err := c.activeEncryption(ctx)
	if err != nil {
		return nil, err
	}
	md, err := c.lookupMetadata(ctx, r, encryption)
	if err != nil {
		return nil, err
	}
	return &interfaces.CacheMetadata{
		StoredSizeBytes:    md.GetStoredSizeBytes(),
		DigestSizeBytes:    md.GetFileRecord().GetDigest().GetSizeBytes(),
		LastModifyTimeUsec: md.GetLastModifyUsec(),
		LastAccessTimeUsec: md.GetLastAccessUsec(),
	}, nil
}

func (c *Cache) FindMissing(ctx context.Context, resources []*rspb.ResourceName) (digests []*repb.Digest, resultErr error) {
	start := c.opts.Clock.Now()
	defer c.recordMetrics("FindMissing", resultErr, start)
	ctx, spn := tracing.StartSpan(ctx)
	defer spn.End()
	setMultiResourceTraceAttributes(spn, resources)

	encryption, err := c.activeEncryption(ctx)
	if err != nil {
		return nil, err
	}
	groupID := c.userGroupID(ctx)
	req := &mdpb.FindRequest{
		FileRecords: make([]*sgpb.FileRecord, 0, len(resources)),
	}
	// Resources with invalid digests are reported as missing rather than
	// failing the whole batch. They are excluded from the Find request.
	var missing []*repb.Digest
	// requestedResources aliases resources until the first invalid digest,
	// then diverges to a copy holding only the valid ones, so it stays
	// index-aligned with req.FileRecords (and the FindResponses).
	requestedResources := resources
	for i, r := range resources {
		fileRecord, err := c.makeFileRecord(groupID, encryption, r)
		if err != nil {
			missing = append(missing, r.GetDigest())
			if len(requestedResources) == len(resources) {
				// First invalid digest: all prior resources were valid,
				// so seed the copy with them.
				requestedResources = append(make([]*rspb.ResourceName, 0, len(resources)-1), resources[:i]...)
			}
			continue
		}
		if len(requestedResources) != len(resources) {
			requestedResources = append(requestedResources, r)
		}
		req.FileRecords = append(req.FileRecords, fileRecord)
	}
	if len(req.GetFileRecords()) == 0 {
		return missing, nil // no valid digests to check
	}
	rsp, err := c.opts.MetadataClient.Find(ctx, req)
	if err != nil {
		return nil, err
	}
	responses := rsp.GetFindResponses()
	if len(responses) != len(requestedResources) {
		// Aligned 1:1 is the server contract; a mismatch is a server bug.
		log.CtxErrorf(ctx, "[%s] FindMissing metadata length %d != request length %d", c.opts.Name, len(responses), len(requestedResources))
		return nil, status.InternalErrorf("metadata response length %d does not match request length %d", len(responses), len(requestedResources))
	}
	for i, findRsp := range responses {
		if !findRsp.GetPresent() {
			missing = append(missing, requestedResources[i].GetDigest())
		}
	}
	return missing, nil
}

// readBufSize returns the buffer size to allocate to hold the full contents
// of r, whose stored metadata is md.
func (c *Cache) readBufSize(r *rspb.ResourceName, md *sgpb.FileMetadata, reader io.Reader) int64 {
	// If the requested compression matches the stored compression, the
	// data is returned as stored, so the stored size from the file
	// metadata is the right buffer size. Otherwise the data is compressed
	// or decompressed while reading, so fall back to estimating.
	var bufSize int64
	if r.GetCompressor() == md.GetFileRecord().GetCompressor() {
		bufSize = min(md.GetStoredSizeBytes(), maxReadBufferSize)
	} else {
		bufSize = int64(digest.SafeBufferSize(r, maxReadBufferSize))
	}
	// WriteTo allows copying without a second read to get EOF. Without that
	// bytes.Buffer.ReadFrom will allocate an extra bytes.MinRead unless we
	// oversize it.
	if _, ok := reader.(io.WriterTo); !ok {
		bufSize += bytes.MinRead
	}
	return bufSize
}

func (c *Cache) Get(ctx context.Context, r *rspb.ResourceName) (res interfaces.CacheValue, resultErr error) {
	start := c.opts.Clock.Now()
	defer c.recordMetrics("Get", resultErr, start)
	ctx, spn := tracing.StartSpan(ctx)
	defer spn.End()
	setSingleResourceTraceAttributes(spn, r)

	encryption, err := c.activeEncryption(ctx)
	if err != nil {
		return interfaces.CacheValue{}, err
	}
	md, err := c.lookupMetadata(ctx, r, encryption)
	if err != nil {
		return interfaces.CacheValue{}, err
	}
	rc, err := c.reader(ctx, md, r, 0, 0, encryption)
	if err != nil {
		return interfaces.CacheValue{}, err
	}
	defer rc.Close()

	buf := bytes.NewBuffer(make([]byte, 0, c.readBufSize(r, md, rc)))
	_, err = io.Copy(buf, rc)
	return interfaces.CacheValue{Data: buf.Bytes()}, err
}

func (c *Cache) GetWithMetadata(ctx context.Context, r *rspb.ResourceName) (interfaces.CacheValue, *interfaces.CacheMetadata, error) {
	data, err := c.Get(ctx, r)
	if err != nil {
		return interfaces.CacheValue{}, nil, err
	}
	md, err := c.Metadata(ctx, r)
	if err != nil {
		return interfaces.CacheValue{}, nil, err
	}
	return data, md, nil
}

func (c *Cache) GetMulti(ctx context.Context, resources []*rspb.ResourceName) (m map[*repb.Digest]interfaces.CacheValue, resultErr error) {
	ctx, spn := tracing.StartSpan(ctx)
	defer spn.End()
	setMultiResourceTraceAttributes(spn, resources)

	start := c.opts.Clock.Now()
	defer c.recordMetrics("GetMulti", resultErr, start)

	if len(resources) == 0 {
		return map[*repb.Digest]interfaces.CacheValue{}, nil
	}

	encryption, err := c.activeEncryption(ctx)
	if err != nil {
		return nil, err
	}
	groupID := c.userGroupID(ctx)
	// Convert resources to fileRecords
	fileRecords := make([]*sgpb.FileRecord, 0, len(resources))
	for _, r := range resources {
		fileRecord, err := c.makeFileRecord(groupID, encryption, r)
		if err != nil {
			return nil, err
		}
		fileRecords = append(fileRecords, fileRecord)
	}

	mds, err := c.lookupMetadatas(ctx, fileRecords...)
	if err != nil {
		return nil, err
	}

	// mds is index-aligned to resources (see metadata.proto GetResponse), nil
	// FileRecord on a miss. Pairing by position mirrors the server's match: CAS
	// by content hash (size/instance excluded, like Get), AC instance-isolated.
	if len(mds) != len(resources) {
		// Aligned 1:1 is the server contract; a mismatch is a server bug.
		log.CtxErrorf(ctx, "[%s] GetMulti metadata length %d != request length %d", c.opts.Name, len(mds), len(resources))
		return nil, status.InternalErrorf("metadata response length %d does not match request length %d", len(mds), len(resources))
	}
	type resourceMetadata struct {
		resource *rspb.ResourceName
		md       *sgpb.FileMetadata
	}
	hits := make([]resourceMetadata, 0, len(resources))
	nonInlineCount := 0
	for i, r := range resources {
		md := mds[i]
		if md.GetFileRecord() == nil {
			// Missing metadata, skip
			continue
		}
		hits = append(hits, resourceMetadata{resource: r, md: md})
		if md.GetStorageMetadata().GetInlineMetadata() == nil {
			nonInlineCount++
		}
	}

	var next atomic.Int64
	var foundMu sync.Mutex
	foundMap := make(map[*repb.Digest]interfaces.CacheValue, len(hits))
	handleBatch := func() error {
		for {
			i := int(next.Add(1)) - 1
			if i >= len(hits) {
				return nil
			}
			hit := hits[i]
			r := hit.resource
			rc, err := c.reader(ctx, hit.md, r, 0, 0, encryption)
			if err != nil {
				if status.IsNotFoundError(err) || os.IsNotExist(err) {
					continue
				}
				return err
			}
			buf := bytes.NewBuffer(make([]byte, 0, c.readBufSize(r, hit.md, rc)))
			_, copyErr := io.Copy(buf, rc)
			closeErr := rc.Close()
			if err := ctx.Err(); err != nil {
				return err
			}
			if copyErr != nil {
				log.Warningf("[%s] GetMulti encountered error when copying %s: %s", c.opts.Name, r.GetDigest().GetHash(), copyErr)
				continue
			}
			if closeErr != nil {
				log.Warningf("[%s] GetMulti cannot close reader when copying %s: %s", c.opts.Name, r.GetDigest().GetHash(), closeErr)
				continue
			}
			foundMu.Lock()
			foundMap[r.GetDigest()] = interfaces.CacheValue{Data: buf.Bytes()}
			foundMu.Unlock()
		}
	}

	// Add 1 goroutine per non-inline resource, since they can be slow. The
	// inline blobs don't require any more I/O.
	maxGoroutines := min(c.opts.MaxReadGoroutines, nonInlineCount)
	if maxGoroutines <= 1 {
		// Don't start goroutines if we don't have to.
		if err := handleBatch(); err != nil {
			return nil, err
		}
		return foundMap, nil
	}

	// Make sure to set the ctx used inside handleBatch (don't shadow it).
	var eg *errgroup.Group
	eg, ctx = errgroup.WithContext(ctx)
	for range maxGoroutines {
		eg.Go(handleBatch)
	}
	if err := eg.Wait(); err != nil {
		return nil, err
	}
	return foundMap, nil
}

func (c *Cache) Set(ctx context.Context, r *rspb.ResourceName, val interfaces.CacheValue) (resultErr error) {
	start := c.opts.Clock.Now()
	defer c.recordMetrics("Set", resultErr, start)
	data := val.Data

	wc, err := c.writerWithImmediateCommit(ctx, r, int64(len(data)))
	if err != nil {
		return err
	}
	defer wc.Close()
	if _, err := wc.Write(data); err != nil {
		return err
	}
	return wc.Commit()
}

func (c *Cache) SetMulti(ctx context.Context, kvs map[*rspb.ResourceName]interfaces.CacheValue) (resultErr error) {
	start := c.opts.Clock.Now()
	defer c.recordMetrics("SetMulti", resultErr, start)

	eg, egctx := errgroup.WithContext(ctx)
	eg.SetLimit(c.opts.MaxWriteGoroutines)

	mds := make([]*sgpb.FileMetadata, 0, len(kvs))
	mu := sync.Mutex{}

	fn := func(md *sgpb.FileMetadata) error {
		mu.Lock()
		mds = append(mds, md)
		mu.Unlock()
		return nil
	}

	for r, val := range kvs {
		data := val.Data
		eg.Go(func() error {
			wc, err := c.writer(egctx, r, int64(len(data)), fn)
			if err != nil {
				return err
			}
			defer wc.Close()
			if _, err := wc.Write(data); err != nil {
				return err
			}
			return wc.Commit()
		})
	}
	err := eg.Wait()
	if err != nil {
		return err
	}

	return c.setMetadatas(ctx, mds...)
}

func (c *Cache) Delete(ctx context.Context, r *rspb.ResourceName) (resultErr error) {
	start := c.opts.Clock.Now()
	defer c.recordMetrics("Delete", resultErr, start)

	encryption, err := c.activeEncryption(ctx)
	if err != nil {
		return err
	}
	fileRecord, err := c.makeFileRecord(c.userGroupID(ctx), encryption, r)
	if err != nil {
		return err
	}

	return c.deleteFileAndMetadata(ctx, fileRecord, 0 /*=matchAtime*/)
}

func (c *Cache) reader(ctx context.Context, md *sgpb.FileMetadata, r *rspb.ResourceName, uncompressedOffset, uncompressedLimit int64, encryption *sgpb.EncryptionMetadata) (io.ReadCloser, error) {
	// If this object is somehow stored as a zero-length file, pretend it
	// does not exist.
	if md.GetStoredSizeBytes() == 0 {
		log.CtxInfof(ctx, "Ignoring zero-length file. md: %+v, resource: %v", md, r)
		return nil, status.NotFoundError("object not found (zero-length)")
	}

	// If this is a GCS object, ensure the custom time is relatively recent
	// so that we avoid saying something exists when it's been deleted by
	// a GCS lifecycle rule.
	if gcsMetadata := md.GetStorageMetadata().GetGcsMetadata(); gcsMetadata != nil {
		// GCSTTLDays==0 disables the check (no TTL, nothing reaped); kept in
		// lockstep with the metadata server's Find.
		if c.opts.GCSTTLDays > 0 && gcsutil.ObjectIsPastTTL(c.opts.Clock, gcsMetadata, c.opts.GCSTTLDays) {
			return nil, status.NotFoundError("backing object may have expired")
		}
	}

	requestedCompression := r.GetCompressor()
	cachedCompression := md.GetFileRecord().GetCompressor()
	if requestedCompression == cachedCompression &&
		requestedCompression != repb.Compressor_IDENTITY &&
		(uncompressedOffset != 0 || uncompressedLimit != 0) {
		return nil, status.FailedPreconditionError("passthrough compression does not support offset/limit")
	}

	shouldDecrypt := md.EncryptionMetadata != nil
	if shouldDecrypt {
		if encryption == nil {
			return nil, status.NotFoundError("decryption key not available")
		}
	}

	// If the data is stored uncompressed/unencrypted, we can use the offset/limit directly
	// otherwise we need to decompress/decrypt first.
	offset := int64(0)
	limit := int64(0)
	rawStorage := cachedCompression == repb.Compressor_IDENTITY && !shouldDecrypt
	if rawStorage {
		offset = uncompressedOffset
		limit = uncompressedLimit
	}

	shouldDecompress := cachedCompression == repb.Compressor_ZSTD && requestedCompression == repb.Compressor_IDENTITY

	reader, err := c.readerForStorage(ctx, md.GetStorageMetadata(), offset, limit)
	if err != nil {
		if status.IsNotFoundError(err) || os.IsNotExist(err) {
			c.handleMetadataMismatch(ctx, err, md)
		}
		return nil, err
	}

	if !rawStorage {
		if shouldDecrypt {
			d, err := c.env.GetCrypter().NewDecryptor(ctx, md.GetFileRecord().GetDigest(), reader, md.GetEncryptionMetadata())
			if err != nil {
				_ = reader.Close()
				return nil, status.UnavailableErrorf("decryptor not available: %s", err)
			}
			reader = d
		}
		if shouldDecompress {
			dr, err := compression.NewZstdDecompressingReader(reader)
			if err != nil {
				_ = reader.Close()
				return nil, err
			}
			reader = dr
		}
		if uncompressedOffset != 0 {
			if _, err := io.CopyN(io.Discard, reader, uncompressedOffset); err != nil {
				_ = reader.Close()
				return nil, err
			}
		}
		if uncompressedLimit != 0 {
			reader = ioutil.LimitReadCloser(reader, uncompressedLimit)
		}
	}

	if requestedCompression == repb.Compressor_ZSTD && cachedCompression == repb.Compressor_IDENTITY {
		bufSize := digest.SafeBufferSize(r, CompressorBufSizeBytes)
		return compression.NewZstdCompressingReader(reader, c.bufferPool, int64(bufSize))
	}

	return reader, nil
}

// Low level interface used for seeking and stream-writing.
func (c *Cache) Reader(ctx context.Context, r *rspb.ResourceName, uncompressedOffset, uncompressedLimit int64) (rc io.ReadCloser, resultErr error) {
	ctx, spn := tracing.StartSpan(ctx)
	defer spn.End()
	setSingleResourceTraceAttributes(spn, r)

	encryption, err := c.activeEncryption(ctx)
	if err != nil {
		return nil, err
	}
	md, err := c.lookupMetadata(ctx, r, encryption)
	if err != nil {
		return nil, err
	}
	return c.reader(ctx, md, r, uncompressedOffset, uncompressedLimit, encryption)
}

func (c *Cache) Writer(ctx context.Context, r *rspb.ResourceName) (cwc interfaces.CommittedWriteCloser, resultErr error) {
	return c.writerWithImmediateCommit(ctx, r, r.GetDigest().GetSizeBytes())
}

func (c *Cache) Partition(ctx context.Context, remoteInstanceName string) (string, error) {
	return c.lookupPartitionID(remoteInstanceName, c.userGroupID(ctx)), nil
}

// SupportsCompressor returns whether the cache supports storing data compressed
// with the given compressor.
func (c *Cache) SupportsCompressor(compressor repb.Compressor_Value) bool {
	switch compressor {
	case repb.Compressor_IDENTITY, repb.Compressor_ZSTD:
		return true
	default:
		return false
	}
}

func setSingleResourceTraceAttributes(spn trace.Span, r *rspb.ResourceName) {
	if spn.IsRecording() {
		spn.SetAttributes(
			attribute.String("digest_hash", r.GetDigest().GetHash()),
			attribute.Int64("digest_size", r.GetDigest().GetSizeBytes()))
	}
}

func setMultiResourceTraceAttributes(spn trace.Span, resources []*rspb.ResourceName) {
	if spn.IsRecording() {
		spn.SetAttributes(attribute.Int("num_resources", len(resources)))
	}
}

func (c *Cache) recordMetrics(method string, err error, start time.Time) {
	metrics.CacheMethodHandledTotal.With(prometheus.Labels{
		metrics.CacheNameLabel:           c.opts.Name,
		metrics.CacheMethod:              method,
		metrics.StatusHumanReadableLabel: status.MetricsLabel(err),
	}).Inc()
	metrics.CacheMethodHandlingUsec.With(prometheus.Labels{
		metrics.CacheNameLabel: c.opts.Name,
		metrics.CacheMethod:    method,
	}).Observe(float64(c.opts.Clock.Since(start).Microseconds()))
}

func (c *Cache) RegisterAtimeUpdater(updater interfaces.DigestOperator) error {
	return status.UnimplementedError("metacache.RegisterAtimeUpdater() unsupported")
}
