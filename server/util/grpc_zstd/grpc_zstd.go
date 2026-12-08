// Package grpc_zstd registers a zstd compressor with gRPC.
package grpc_zstd

import (
	"context"
	"io"
	"slices"
	"sync"

	"github.com/klauspost/compress/zstd"
	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
)

// Name is the value of the grpc-encoding header for zstd.
const Name = "zstd"

func init() {
	encoding.RegisterCompressor(&compressor{})
}

type compressor struct {
	encoders sync.Pool
	decoders sync.Pool
}

func (c *compressor) Name() string {
	return Name
}

func (c *compressor) Compress(w io.Writer) (io.WriteCloser, error) {
	enc, _ := c.encoders.Get().(*zstd.Encoder)
	if enc == nil {
		var err error
		// With a concurrency of 1, encoders don't spawn goroutines and thus
		// don't have to be closed when they are dropped from the pool.
		enc, err = zstd.NewWriter(w, zstd.WithEncoderConcurrency(1))
		if err != nil {
			return nil, err
		}
	} else {
		enc.Reset(w)
	}
	return &writer{Encoder: enc, pool: &c.encoders}, nil
}

type writer struct {
	*zstd.Encoder
	pool *sync.Pool
}

func (w *writer) Close() error {
	err := w.Encoder.Close()
	w.Encoder.Reset(nil)
	w.pool.Put(w.Encoder)
	return err
}

func (c *compressor) Decompress(r io.Reader) (io.Reader, error) {
	dec, _ := c.decoders.Get().(*zstd.Decoder)
	if dec == nil {
		var err error
		dec, err = zstd.NewReader(r, zstd.WithDecoderConcurrency(1))
		if err != nil {
			return nil, err
		}
	} else if err := dec.Reset(r); err != nil {
		return nil, err
	}
	return &reader{dec: dec, pool: &c.decoders}, nil
}

type reader struct {
	dec  *zstd.Decoder
	pool *sync.Pool
}

func (r *reader) Read(p []byte) (int, error) {
	if r.dec == nil {
		return 0, io.EOF
	}
	n, err := r.dec.Read(p)
	if err == io.EOF {
		// gRPC reads messages to the end unless they exceed the size limit.
		if r.dec.Reset(nil) == nil {
			r.pool.Put(r.dec)
		}
		r.dec = nil
	}
	return n, err
}

type streamKey struct{}

// UnaryServerInterceptor makes CompressResponse work in handlers that run
// after interceptors that wrap the grpc.ServerTransportStream in the context,
// such as that of gRPC's OpenTelemetry plugin. It has to be installed before
// those interceptors.
func UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if stream := grpc.ServerTransportStreamFromContext(ctx); stream != nil {
			ctx = context.WithValue(ctx, streamKey{}, stream)
		}
		return handler(ctx, req)
	}
}

// CompressResponse compresses the response of the unary RPC that ctx belongs
// to with zstd if the client accepts it.
//
// grpc-go otherwise only compresses responses if the request was compressed.
func CompressResponse(ctx context.Context) {
	// grpc.SetSendCompressor only accepts gRPC's own stream type.
	if stream, ok := ctx.Value(streamKey{}).(grpc.ServerTransportStream); ok {
		ctx = grpc.NewContextWithServerTransportStream(ctx, stream)
	}
	if accepted, err := grpc.ClientSupportedCompressors(ctx); err != nil || !slices.Contains(accepted, Name) {
		return
	}
	_ = grpc.SetSendCompressor(ctx, Name)
}
