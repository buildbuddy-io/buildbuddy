// Package transcoder converts blobs between the bytes that cache clients read
// and write and the bytes held in storage, which may be compressed and
// encrypted.
package transcoder

import (
	"context"
	"io"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/filestore"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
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

const (
	// CompressorBufSizeBytes is the size of each chunk passed to the
	// compressor. Chunks are compressed independently, so larger chunks
	// compress better.
	CompressorBufSizeBytes = 4e6 // 4 MB
)

// Transcoder compresses and encrypts blobs as they are written to storage and
// reverses that as they are read.
type Transcoder struct {
	env        environment.Env
	clock      clockwork.Clock
	name       string
	bufferPool *bytebufferpool.VariableSizePool
}

// New returns a Transcoder that reports compression metrics under name.
func New(env environment.Env, clock clockwork.Clock, name string) *Transcoder {
	return &Transcoder{
		env:        env,
		clock:      clock,
		name:       name,
		bufferPool: bytebufferpool.VariableSize(CompressorBufSizeBytes),
	}
}

// NewWriter returns a writer that compresses its input if shouldCompress is
// set, encrypts it if encryptionMetadata is non-nil, and writes the result to
// wcm. On commit, it passes metadata describing the stored blob to commitFn.
// If closeFn is non-nil, it is called when the writer is closed.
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

// NewReader returns a reader for the blob described by fileMetadata, read
// from store and converted to r's compressor. The offset and limit are in
// uncompressed bytes, and are rejected if the blob is returned compressed as
// stored. If the blob is encrypted, the caller must first check that env has
// a crypter.
func (t *Transcoder) NewReader(ctx context.Context, store filestore.Store, fileDir string, r *rspb.ResourceName, fileMetadata *sgpb.FileMetadata, uncompressedOffset, uncompressedLimit int64) (io.ReadCloser, error) {
	requestedCompression := r.GetCompressor()
	cachedCompression := fileMetadata.GetFileRecord().GetCompressor()
	if requestedCompression == cachedCompression &&
		requestedCompression != repb.Compressor_IDENTITY &&
		(uncompressedOffset != 0 || uncompressedLimit != 0) {
		return nil, status.FailedPreconditionError("passthrough compression does not support offset/limit")
	}

	shouldDecrypt := fileMetadata.GetEncryptionMetadata() != nil

	// Storage can only apply the offset and limit to blobs stored as plain
	// bytes. Otherwise they are applied after decrypting and decompressing.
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
		bufSize := digest.SafeBufferSize(r, CompressorBufSizeBytes)

		zr, err := compression.NewZstdCompressingReader(reader, t.bufferPool, int64(bufSize))
		if err != nil {
			_ = reader.Close()
			return nil, err
		}
		return zr, nil
	}

	return reader, nil
}
