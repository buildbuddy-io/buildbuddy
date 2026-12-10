// This package converts blobs between the bytes that cache clients read and
// write and the bytes held in storage, which may be compressed and encrypted.
package transcoder

import (
	"context"
	"io"

	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/util/bytebufferpool"
	"github.com/buildbuddy-io/buildbuddy/server/util/compression"
	"github.com/buildbuddy-io/buildbuddy/server/util/ioutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"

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

// Transcoder decrypts and decompresses blobs as they are read from storage.
type Transcoder struct {
	env        environment.Env
	bufferPool *bytebufferpool.VariableSizePool
}

func New(env environment.Env) *Transcoder {
	return &Transcoder{
		env:        env,
		bufferPool: bytebufferpool.VariableSize(CompressorBufSizeBytes),
	}
}

// NewReader returns a reader for the blob described by fileMetadata,
// converted to r's compressor. It calls open once to read the stored bytes.
// The offset and limit are in uncompressed bytes, and are rejected if the
// blob is returned compressed as stored. If the blob is encrypted, the caller
// must first check that env has a crypter.
func (t *Transcoder) NewReader(ctx context.Context, r *rspb.ResourceName, fileMetadata *sgpb.FileMetadata, uncompressedOffset, uncompressedLimit int64, open func(offset, limit int64) (io.ReadCloser, error)) (io.ReadCloser, error) {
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

	reader, err := open(offset, limit)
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
