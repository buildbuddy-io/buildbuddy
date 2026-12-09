// Package grpc_compression lets unary gRPC handlers opt into compressing their
// response.
package grpc_compression

import (
	"context"
	"slices"

	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding/gzip"
)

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
// to with zstd or gzip if the client accepts one of them.
//
// grpc-go otherwise only compresses responses if the request was compressed.
func CompressResponse(ctx context.Context) {
	// grpc.SetSendCompressor only accepts gRPC's own stream type.
	if stream, ok := ctx.Value(streamKey{}).(grpc.ServerTransportStream); ok {
		ctx = grpc.NewContextWithServerTransportStream(ctx, stream)
	}
	accepted, err := grpc.ClientSupportedCompressors(ctx)
	if err != nil {
		return
	}
	if name := selectCompressor(accepted); name != "" {
		_ = grpc.SetSendCompressor(ctx, name)
	}
}

// selectCompressor returns the preferred compressor among those accepted by
// the client or the empty string if there is none.
func selectCompressor(accepted []string) string {
	// zstd is several times cheaper than gzip at a similar ratio.
	for _, name := range []string{zstdName, gzip.Name} {
		if slices.Contains(accepted, name) {
			return name
		}
	}
	return ""
}
