package grpc_zstd_test

import (
	"bytes"
	"context"
	"net"
	"testing"

	"github.com/buildbuddy-io/buildbuddy/server/util/grpc_zstd"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	_ "google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/stats"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type echoServer interface {
	Echo(ctx context.Context, req *wrapperspb.BytesValue) (*wrapperspb.BytesValue, error)
}

// echo compresses responses to requests with more than one byte.
type echo struct{}

func (echo) Echo(ctx context.Context, req *wrapperspb.BytesValue) (*wrapperspb.BytesValue, error) {
	if len(req.GetValue()) > 1 {
		grpc_zstd.CompressResponse(ctx)
	}
	return req, nil
}

var serviceDesc = grpc.ServiceDesc{
	ServiceName: "test.Echo",
	HandlerType: (*echoServer)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "Echo",
		Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
			in := &wrapperspb.BytesValue{}
			if err := dec(in); err != nil {
				return nil, err
			}
			return interceptor(ctx, in, &grpc.UnaryServerInfo{Server: srv, FullMethod: "/test.Echo/Echo"}, func(ctx context.Context, req any) (any, error) {
				return srv.(echoServer).Echo(ctx, req.(*wrapperspb.BytesValue))
			})
		},
	}},
}

// encodingRecorder records the grpc-encoding of the last response.
type encodingRecorder struct {
	encoding string
}

func (r *encodingRecorder) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}

func (r *encodingRecorder) HandleRPC(_ context.Context, s stats.RPCStats) {
	if h, ok := s.(*stats.InHeader); ok {
		r.encoding = h.Compression
	}
}

func (r *encodingRecorder) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (r *encodingRecorder) HandleConn(context.Context, stats.ConnStats) {}

func TestCompressResponse(t *testing.T) {
	lis, err := net.Listen("tcp", "localhost:0")
	require.NoError(t, err)
	// Wrap the transport stream like gRPC's OpenTelemetry plugin does.
	wrapStream := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		wrapped := struct{ grpc.ServerTransportStream }{grpc.ServerTransportStreamFromContext(ctx)}
		return handler(grpc.NewContextWithServerTransportStream(ctx, wrapped), req)
	}
	server := grpc.NewServer(grpc.ChainUnaryInterceptor(grpc_zstd.UnaryServerInterceptor(), wrapStream))
	server.RegisterService(&serviceDesc, echo{})
	go server.Serve(lis)
	t.Cleanup(server.Stop)

	recorder := &encodingRecorder{}
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithStatsHandler(recorder))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	for _, tc := range []struct {
		name         string
		size         int
		opts         []grpc.CallOption
		wantEncoding string
	}{
		{name: "not requested", size: 1},
		{name: "requested", size: 100_000, wantEncoding: "zstd"},
		{name: "compressed request", size: 1, opts: []grpc.CallOption{grpc.UseCompressor(grpc_zstd.Name)}, wantEncoding: "zstd"},
		{name: "requested with gzip request", size: 100_000, opts: []grpc.CallOption{grpc.UseCompressor("gzip")}, wantEncoding: "zstd"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := &wrapperspb.BytesValue{Value: bytes.Repeat([]byte("a"), tc.size)}
			rsp := &wrapperspb.BytesValue{}
			err := conn.Invoke(context.Background(), "/test.Echo/Echo", req, rsp, tc.opts...)
			require.NoError(t, err)
			require.Equal(t, req.GetValue(), rsp.GetValue())
			require.Equal(t, tc.wantEncoding, recorder.encoding)
		})
	}
}
