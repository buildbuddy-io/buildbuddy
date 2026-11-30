// Package gcs_referencer stores blobs in GCS and hands out references to them.
package gcs_referencer

import (
	"context"
	"io"
	"os"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/filestore"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/prometheus/client_golang/prometheus"

	refpb "github.com/buildbuddy-io/buildbuddy/proto/reference"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rspb "github.com/buildbuddy-io/buildbuddy/proto/resource"
	sgpb "github.com/buildbuddy-io/buildbuddy/proto/storage"
)

const defaultPartitionID = "default"

type Options struct {
	// Name labels metrics and logs.
	Name string
	// Bucket is the GCS bucket that Store writes to.
	Bucket string
	// Store reads and writes the referenced blobs. It must be backed by GCS.
	Store      filestore.Store
	Transcoder *filestore.Transcoder

	// Resources smaller than MinSizeBytes are not referenceable.
	MinSizeBytes int64
	// Uncompressed resources of at least this size are compressed when stored.
	MinBytesAutoZstdCompression int64

	// PartitionID returns the partition that a group's blobs are stored
	// under. If nil, all blobs are stored under the default partition.
	PartitionID func(remoteInstanceName, groupID string) string
}

type Referencer struct {
	env  environment.Env
	opts Options
}

var _ interfaces.Referencer = (*Referencer)(nil)

func New(env environment.Env, opts Options) *Referencer {
	return &Referencer{env: env, opts: opts}
}

// NewReference returns a reference to the GCS blob in bucket that md
// describes.
func NewReference(bucket string, md *sgpb.FileMetadata) *refpb.Reference {
	fr := md.GetFileRecord()
	ref := &refpb.Reference{
		Metadata: md,
		Resource: &rspb.ResourceName{
			Digest:         fr.GetDigest().CloneVT(),
			InstanceName:   fr.GetIsolation().GetRemoteInstanceName(),
			Compressor:     fr.GetCompressor(),
			CacheType:      fr.GetIsolation().GetCacheType(),
			DigestFunction: fr.GetDigestFunction(),
		},
		StoredSizeBytes: md.GetStoredSizeBytes(),
	}
	if em := md.GetEncryptionMetadata(); em != nil {
		ref.Encryption = &refpb.EncryptionInfo{
			KeyId:   em.GetEncryptionKeyId(),
			Version: em.GetVersion(),
		}
	}
	if gcs := md.GetStorageMetadata().GetGcsMetadata(); gcs != nil {
		ref.Gcs = &refpb.GCSLocation{
			Bucket:             bucket,
			BlobName:           gcs.GetBlobName(),
			LastCustomTimeUsec: gcs.GetLastCustomTimeUsec(),
			Shared:             gcs.GetShared(),
		}
	}
	return ref
}

// Validate returns an error if ref does not refer to a blob in GCS.
func Validate(ref *refpb.Reference) error {
	sm := ref.GetMetadata().GetStorageMetadata()
	if sm.GetGcsMetadata().GetBlobName() == "" {
		return status.InvalidArgumentError("malformed reference (empty blob name)")
	}
	if sm.GetFileMetadata() != nil || sm.GetInlineMetadata() != nil {
		return status.InvalidArgumentError("malformed reference (non-GCS storage metadata)")
	}
	return nil
}

func (g *Referencer) IsReferenceable(ctx context.Context, r *rspb.ResourceName) bool {
	return r.GetDigest().GetSizeBytes() >= g.opts.MinSizeBytes
}

func (g *Referencer) groupID(ctx context.Context) string {
	user, err := g.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		return interfaces.AuthAnonymousUser
	}
	return user.GetGroupID()
}

func (g *Referencer) partitionID(remoteInstanceName, groupID string) string {
	if g.opts.PartitionID == nil {
		return defaultPartitionID
	}
	return g.opts.PartitionID(remoteInstanceName, groupID)
}

func (g *Referencer) CreateReference(ctx context.Context, r *rspb.ResourceName) (interfaces.ReferenceWriter, error) {
	if !g.IsReferenceable(ctx, r) {
		return nil, status.NotFoundErrorf("resource %s is too small for shared storage", r.GetDigest().GetHash())
	}

	shouldCompress := r.GetCompressor() == repb.Compressor_IDENTITY && r.GetDigest().GetSizeBytes() >= g.opts.MinBytesAutoZstdCompression
	if shouldCompress {
		r = r.CloneVT()
		r.Compressor = repb.Compressor_ZSTD
	}
	encryption, err := g.opts.Transcoder.ActiveEncryption(ctx)
	if err != nil {
		return nil, err
	}
	groupID := g.groupID(ctx)
	fileRecord, err := filestore.NewFileRecord(r, g.partitionID(r.GetInstanceName(), groupID), groupID, encryption)
	if err != nil {
		return nil, err
	}
	bw, err := g.opts.Store.BlobWriter(ctx, fileRecord)
	if err != nil {
		return nil, err
	}

	// Commit only captures the blob's metadata; no cache records it.
	rw := &referenceWriter{bucket: g.opts.Bucket}
	wc, err := g.opts.Transcoder.NewWriter(ctx, fileRecord, &countingBlobWriter{CommittedMetadataWriteCloser: bw, name: g.opts.Name, fileRecord: fileRecord}, shouldCompress, encryption, nil, func(md *sgpb.FileMetadata) error {
		rw.md = md
		return nil
	})
	if err != nil {
		return nil, err
	}
	rw.wc = wc
	return rw, nil
}

func (g *Referencer) Dereference(ctx context.Context, ref *refpb.Reference, r *rspb.ResourceName, offset, limit int64) (io.ReadCloser, error) {
	if err := Validate(ref); err != nil {
		return nil, err
	}
	md := ref.GetMetadata()
	if err := g.opts.Transcoder.CheckMetadata(md); err != nil {
		return nil, err
	}
	// References are only to GCS blobs, so no file directory is needed.
	rc, err := g.opts.Transcoder.NewReader(ctx, g.opts.Store, "" /*=fileDir*/, r, md, offset, limit)
	if err != nil && (status.IsNotFoundError(err) || os.IsNotExist(err)) {
		// The record backing this reference lives in the cache that minted
		// it, so a dangling one cannot be fixed from here.
		log.Warningf("[%s] Blob %q referenced by a peer was not found in shared storage; the referencing peer may have a dangling metadata record (md: %+v): %s", g.opts.Name, md.GetStorageMetadata().GetGcsMetadata().GetBlobName(), md, err)
	}
	return rc, err
}

type referenceWriter struct {
	bucket string
	wc     interfaces.CommittedWriteCloser
	md     *sgpb.FileMetadata
}

func (w *referenceWriter) Write(p []byte) (int, error) {
	return w.wc.Write(p)
}

func (w *referenceWriter) Close() error {
	return w.wc.Close()
}

func (w *referenceWriter) Commit() (*refpb.Reference, error) {
	if err := w.wc.Commit(); err != nil {
		return nil, err
	}
	return NewReference(w.bucket, w.md), nil
}

// countingBlobWriter counts the upload of the blob it writes when it commits.
type countingBlobWriter struct {
	interfaces.CommittedMetadataWriteCloser
	name       string
	fileRecord *sgpb.FileRecord
}

func (w *countingBlobWriter) Commit() error {
	err := w.CommittedMetadataWriteCloser.Commit()
	metrics.PebbleCacheGCSOperationCount.With(prometheus.Labels{
		metrics.OpLabel:                  "write",
		metrics.PartitionID:              w.fileRecord.GetIsolation().GetPartitionId(),
		metrics.CacheNameLabel:           w.name,
		metrics.StatusHumanReadableLabel: status.MetricsLabel(err),
	}).Inc()
	return err
}
