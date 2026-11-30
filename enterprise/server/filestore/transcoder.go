package filestore

import (
	"context"
	"io"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/gcsutil"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/bytebufferpool"
	"github.com/buildbuddy-io/buildbuddy/server/util/compression"
	"github.com/buildbuddy-io/buildbuddy/server/util/ioutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/jonboulle/clockwork"

	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rspb "github.com/buildbuddy-io/buildbuddy/proto/resource"
	sgpb "github.com/buildbuddy-io/buildbuddy/proto/storage"
)

// NewFileRecord returns the file record for the blob named by rn.
func NewFileRecord(rn *rspb.ResourceName, partitionID, groupID string, encryptionMetadata *sgpb.EncryptionMetadata) (*sgpb.FileRecord, error) {
	digestFunction := rn.GetDigestFunction()
	if digestFunction == repb.DigestFunction_UNKNOWN {
		digestFunction = repb.DigestFunction_SHA256
	}
	if err := digest.Validate(rn.GetDigest(), digestFunction); err != nil {
		return nil, err
	}

	var encryption *sgpb.Encryption
	if encryptionMetadata != nil {
		encryption = &sgpb.Encryption{KeyId: encryptionMetadata.GetEncryptionKeyId()}
	}
	return &sgpb.FileRecord{
		Isolation: &sgpb.Isolation{
			CacheType:          rn.GetCacheType(),
			RemoteInstanceName: rn.GetInstanceName(),
			PartitionId:        partitionID,
			GroupId:            groupID,
		},
		Digest:         rn.GetDigest(),
		DigestFunction: digestFunction,
		Compressor:     rn.GetCompressor(),
		Encryption:     encryption,
	}, nil
}

// Transcoder applies the storage-independent layers of blob reads and writes:
// compression, encryption, and the metadata that describes a stored blob.
type Transcoder struct {
	env                  environment.Env
	clock                clockwork.Clock
	name                 string
	gcsTTLDays           int64
	compressBufSizeBytes int
	bufferPool           *bytebufferpool.VariableSizePool
}

// NewTranscoder returns a Transcoder. name labels compression metrics, and
// gcsTTLDays is the TTL of the bucket that GCS blobs are stored in.
func NewTranscoder(env environment.Env, clock clockwork.Clock, name string, gcsTTLDays int64, compressBufSizeBytes int) *Transcoder {
	return &Transcoder{
		env:                  env,
		clock:                clock,
		name:                 name,
		gcsTTLDays:           gcsTTLDays,
		compressBufSizeBytes: compressBufSizeBytes,
		bufferPool:           bytebufferpool.VariableSize(compressBufSizeBytes),
	}
}

// ActiveEncryption selects the key metadata for file records and encryptors so
// that a write uses the same key for both. It returns nil if encryption is disabled.
func (t *Transcoder) ActiveEncryption(ctx context.Context) (*sgpb.EncryptionMetadata, error) {
	if !authutil.EncryptionEnabled(ctx, t.env.GetAuthenticator()) {
		return nil, nil
	}
	if t.env.GetCrypter() == nil {
		return nil, status.FailedPreconditionError("encryption requested, but crypter not available")
	}
	ak, err := t.env.GetCrypter().ActiveKey(ctx)
	if err != nil {
		return nil, status.UnavailableErrorf("encryption key not available: %s", err)
	}
	return ak, nil
}

// NewWriter wraps wcm in the storage-independent layers of the write path:
// a commit hook that assembles the written blob's metadata and hands it to
// commitFn, encryption (if enabled), and compression (if shouldCompress).
// closeFn, if non-nil, is called when the returned writer is closed.
func (t *Transcoder) NewWriter(ctx context.Context, fileRecord *sgpb.FileRecord, wcm interfaces.MetadataWriteCloser, shouldCompress bool, encryptionMetadata *sgpb.EncryptionMetadata, closeFn func() error, commitFn func(md *sgpb.FileMetadata) error) (interfaces.CommittedWriteCloser, error) {
	cwc := ioutil.NewCustomCommitWriteCloser(wcm)
	if closeFn != nil {
		cwc.SetCloseFn(closeFn)
	}
	cwc.SetCommitFn(func(bytesWritten int64) error {
		now := t.clock.Now().UnixMicro()
		md := &sgpb.FileMetadata{
			FileRecord:         fileRecord,
			StorageMetadata:    wcm.Metadata(),
			EncryptionMetadata: encryptionMetadata,
			StoredSizeBytes:    bytesWritten,
			LastAccessUsec:     now,
			LastModifyUsec:     now,
		}
		if bytesWritten == 0 {
			log.Infof("Rejecting zero-length write. md: %+v", md)
			return status.UnavailableError("zero-length writes are not allowed")
		}

		return commitFn(md)
	})

	wc := interfaces.CommittedWriteCloser(cwc)
	if encryptionMetadata != nil {
		ewc, err := t.env.GetCrypter().NewEncryptor(ctx, fileRecord.GetDigest(), wc, encryptionMetadata)
		if err != nil {
			_ = wc.Close()
			return nil, status.UnavailableErrorf("encryptor not available: %s", err)
		}
		encryptionMetadata = ewc.Metadata()
		wc = ewc
	}

	if shouldCompress {
		compressWC, err := compression.NewZstdCompressingWriteCommiter(wc, t.bufferPool, fileRecord.GetDigest().GetSizeBytes(), t.name)
		if err != nil {
			wc.Close()
			return nil, err
		}
		return compressWC, nil
	}
	return wc, nil
}

// CheckMetadata returns a NotFound error if the blob described by md cannot
// be served, without consulting storage. Callers must call it before
// NewReader: it guarantees the crypter exists for encrypted metadata, and it
// keeps these misses out of NewReader's error space so a NotFound from that
// function means the storage object itself is missing.
func (t *Transcoder) CheckMetadata(md *sgpb.FileMetadata) error {
	// If this object is somehow stored as a zero-length file, pretend it
	// does not exist.
	if md.GetStoredSizeBytes() == 0 {
		log.Infof("Ignoring zero-length file. md: %+v", md)
		return status.NotFoundError("object not found (zero-length)")
	}
	// If this is a GCS object, ensure the custom time is relatively recent
	// so that we avoid saying something exists when it's been deleted by
	// a GCS lifecycle rule.
	if gcsMetadata := md.GetStorageMetadata().GetGcsMetadata(); gcsMetadata != nil {
		if gcsutil.ObjectIsPastTTL(t.clock, gcsMetadata, t.gcsTTLDays) {
			return status.NotFoundError("backing object may have expired")
		}
	}
	if md.GetEncryptionMetadata() != nil && t.env.GetCrypter() == nil {
		return status.NotFoundError("decryption key not available")
	}
	return nil
}

// NewReader returns a reader serving the blob described by md from store,
// decrypted and transcoded as needed so the returned bytes use r's requested
// compressor; uncompressedOffset/uncompressedLimit are interpreted in
// uncompressed bytes.
func (t *Transcoder) NewReader(ctx context.Context, store Store, fileDir string, r *rspb.ResourceName, fileMetadata *sgpb.FileMetadata, uncompressedOffset, uncompressedLimit int64) (io.ReadCloser, error) {
	requestedCompression := r.GetCompressor()
	cachedCompression := fileMetadata.GetFileRecord().GetCompressor()
	if requestedCompression == cachedCompression &&
		requestedCompression != repb.Compressor_IDENTITY &&
		(uncompressedOffset != 0 || uncompressedLimit != 0) {
		return nil, status.FailedPreconditionError("passthrough compression does not support offset/limit")
	}

	shouldDecrypt := fileMetadata.GetEncryptionMetadata() != nil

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

	reader, err := store.NewReader(ctx, fileDir, fileMetadata.GetStorageMetadata(), offset, limit)
	if err != nil {
		return nil, err
	}

	if !rawStorage {
		if shouldDecrypt {
			d, err := t.env.GetCrypter().NewDecryptor(ctx, fileMetadata.GetFileRecord().GetDigest(), reader, fileMetadata.GetEncryptionMetadata())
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
		bufSize := digest.SafeBufferSize(r, t.compressBufSizeBytes)

		zr, err := compression.NewZstdCompressingReader(reader, t.bufferPool, int64(bufSize))
		if err != nil {
			_ = reader.Close()
			return nil, err
		}
		return zr, nil
	}

	return reader, nil
}
