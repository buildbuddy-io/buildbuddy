package grpc_prometheus_test

import (
	"context"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	grpc_prometheus "github.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// These tests check the exported series of the go-grpc-middleware provider,
// which carries a patch caching per-method metric handles.

// series flattens gathered metrics to "name{sorted labels}" -> value, using
// the sample count for histograms.
func series(t *testing.T, reg *prometheus.Registry) map[string]float64 {
	mfs, err := reg.Gather()
	require.NoError(t, err)
	out := map[string]float64{}
	for _, mf := range mfs {
		for _, m := range mf.GetMetric() {
			labels := map[string]string{}
			for _, lp := range m.GetLabel() {
				labels[lp.GetName()] = lp.GetValue()
			}
			out[key(mf.GetName(), labels)] = value(m)
		}
	}
	return out
}

func value(m *dto.Metric) float64 {
	if h := m.GetHistogram(); h != nil {
		return float64(h.GetSampleCount())
	}
	return m.GetCounter().GetValue()
}

func key(name string, labels map[string]string) string {
	var parts []string
	for k, v := range labels {
		parts = append(parts, k+"="+v)
	}
	sort.Strings(parts)
	return name + "{" + strings.Join(parts, ",") + "}"
}

type expected map[string]float64

// add expects n more on name{typ,service,method[,code]}.
func (e expected) add(n float64, name, typ, service, method string, code ...string) {
	labels := map[string]string{"grpc_type": typ, "grpc_service": service, "grpc_method": method}
	if len(code) > 0 {
		labels["grpc_code"] = code[0]
	}
	e[key(name, labels)] += n
}

type fakeServerStream struct {
	grpc.ServerStream
}

func (fakeServerStream) Context() context.Context { return context.Background() }
func (fakeServerStream) SendMsg(any) error        { return nil }
func (fakeServerStream) RecvMsg(any) error        { return nil }

type fakeClientStream struct {
	grpc.ClientStream
	recvErr error
}

func (fakeClientStream) SendMsg(any) error   { return nil }
func (s fakeClientStream) RecvMsg(any) error { return s.recvErr }

func newServerMetrics(opts ...grpc_prometheus.ServerMetricsOption) (*grpc_prometheus.ServerMetrics, *prometheus.Registry) {
	sm := grpc_prometheus.NewServerMetrics(opts...)
	reg := prometheus.NewRegistry()
	reg.MustRegister(sm)
	return sm, reg
}

func newClientMetrics(opts ...grpc_prometheus.ClientMetricsOption) (*grpc_prometheus.ClientMetrics, *prometheus.Registry) {
	cm := grpc_prometheus.NewClientMetrics(opts...)
	reg := prometheus.NewRegistry()
	reg.MustRegister(cm)
	return cm, reg
}

func callUnaryServer(sm *grpc_prometheus.ServerMetrics, fullMethod string, err error) {
	_, _ = sm.UnaryServerInterceptor()(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: fullMethod},
		func(context.Context, any) (any, error) { return nil, err })
}

func callStreamServer(sm *grpc_prometheus.ServerMetrics, info *grpc.StreamServerInfo, recvs, sends int, err error) {
	_ = sm.StreamServerInterceptor()(nil, fakeServerStream{}, info, func(_ any, ss grpc.ServerStream) error {
		for range recvs {
			_ = ss.RecvMsg(nil)
		}
		for range sends {
			_ = ss.SendMsg(nil)
		}
		return err
	})
}

func TestServerMetrics(t *testing.T) {
	sm, reg := newServerMetrics(grpc_prometheus.WithServerHandlingTimeHistogram())

	want := expected{}
	unary := func(method string, err error, code string) {
		callUnaryServer(sm, "/pkg.A/"+method, err)
		want.add(1, "grpc_server_started_total", "unary", "pkg.A", method)
		want.add(1, "grpc_server_msg_received_total", "unary", "pkg.A", method)
		want.add(1, "grpc_server_msg_sent_total", "unary", "pkg.A", method)
		want.add(1, "grpc_server_handled_total", "unary", "pkg.A", method, code)
		want.add(1, "grpc_server_handling_seconds", "unary", "pkg.A", method)
	}
	unary("Get", nil, "OK")
	unary("Get", nil, "OK")
	unary("Get", status.Error(codes.NotFound, "x"), "NotFound")
	unary("Get", context.DeadlineExceeded, "DeadlineExceeded")
	unary("Get", status.Error(codes.Code(99), "x"), "Code(99)")
	unary("Get", status.Error(codes.Code(99), "x"), "Code(99)")
	unary("Put", nil, "OK")

	callStreamServer(sm, &grpc.StreamServerInfo{FullMethod: "/pkg.B/List", IsServerStream: true}, 0, 3, nil)
	want.add(1, "grpc_server_started_total", "server_stream", "pkg.B", "List")
	want.add(3, "grpc_server_msg_sent_total", "server_stream", "pkg.B", "List")
	want.add(1, "grpc_server_handled_total", "server_stream", "pkg.B", "List", "OK")
	want.add(1, "grpc_server_handling_seconds", "server_stream", "pkg.B", "List")

	callStreamServer(sm, &grpc.StreamServerInfo{FullMethod: "/pkg.B/Watch", IsClientStream: true, IsServerStream: true}, 2, 1, status.Error(codes.Internal, "x"))
	want.add(1, "grpc_server_started_total", "bidi_stream", "pkg.B", "Watch")
	want.add(2, "grpc_server_msg_received_total", "bidi_stream", "pkg.B", "Watch")
	want.add(1, "grpc_server_msg_sent_total", "bidi_stream", "pkg.B", "Watch")
	want.add(1, "grpc_server_handled_total", "bidi_stream", "pkg.B", "Watch", "Internal")
	want.add(1, "grpc_server_handling_seconds", "bidi_stream", "pkg.B", "Watch")

	// Same method name with a different grpc type must not share handles.
	callStreamServer(sm, &grpc.StreamServerInfo{FullMethod: "/pkg.A/Get", IsClientStream: true}, 1, 0, nil)
	want.add(1, "grpc_server_started_total", "client_stream", "pkg.A", "Get")
	want.add(1, "grpc_server_msg_received_total", "client_stream", "pkg.A", "Get")
	want.add(1, "grpc_server_handled_total", "client_stream", "pkg.A", "Get", "OK")
	want.add(1, "grpc_server_handling_seconds", "client_stream", "pkg.A", "Get")

	require.Equal(t, map[string]float64(want), series(t, reg))
}

func TestServerMetrics_NoHistogram(t *testing.T) {
	sm, reg := newServerMetrics()
	callUnaryServer(sm, "/pkg.A/Get", status.Error(codes.NotFound, "x"))
	callUnaryServer(sm, "/pkg.A/Get", nil)

	want := expected{}
	want.add(2, "grpc_server_started_total", "unary", "pkg.A", "Get")
	want.add(2, "grpc_server_msg_received_total", "unary", "pkg.A", "Get")
	want.add(2, "grpc_server_msg_sent_total", "unary", "pkg.A", "Get")
	want.add(1, "grpc_server_handled_total", "unary", "pkg.A", "Get", "OK")
	want.add(1, "grpc_server_handled_total", "unary", "pkg.A", "Get", "NotFound")
	require.Equal(t, map[string]float64(want), series(t, reg))
}

func TestServerMetrics_Concurrent(t *testing.T) {
	sm, reg := newServerMetrics(grpc_prometheus.WithServerHandlingTimeHistogram())
	errs := []error{nil, status.Error(codes.NotFound, "x"), status.Error(codes.Internal, "x")}
	codeNames := []string{"OK", "NotFound", "Internal"}
	bidi := &grpc.StreamServerInfo{FullMethod: "/pkg.A/Watch", IsClientStream: true, IsServerStream: true}
	const goroutines, calls = 8, 90
	var wg sync.WaitGroup
	for range goroutines {
		wg.Go(func() {
			for i := range calls {
				if i%2 == 0 {
					callUnaryServer(sm, fmt.Sprintf("/pkg.A/M%d", i%3), errs[(i/3)%3])
				} else {
					callStreamServer(sm, bidi, 2, 1, errs[(i/3)%3])
				}
			}
		})
	}
	wg.Wait()

	want := expected{}
	for i := range calls {
		if i%2 == 0 {
			m := fmt.Sprintf("M%d", i%3)
			want.add(goroutines, "grpc_server_started_total", "unary", "pkg.A", m)
			want.add(goroutines, "grpc_server_msg_received_total", "unary", "pkg.A", m)
			want.add(goroutines, "grpc_server_msg_sent_total", "unary", "pkg.A", m)
			want.add(goroutines, "grpc_server_handled_total", "unary", "pkg.A", m, codeNames[(i/3)%3])
			want.add(goroutines, "grpc_server_handling_seconds", "unary", "pkg.A", m)
		} else {
			want.add(goroutines, "grpc_server_started_total", "bidi_stream", "pkg.A", "Watch")
			want.add(2*goroutines, "grpc_server_msg_received_total", "bidi_stream", "pkg.A", "Watch")
			want.add(goroutines, "grpc_server_msg_sent_total", "bidi_stream", "pkg.A", "Watch")
			want.add(goroutines, "grpc_server_handled_total", "bidi_stream", "pkg.A", "Watch", codeNames[(i/3)%3])
			want.add(goroutines, "grpc_server_handling_seconds", "bidi_stream", "pkg.A", "Watch")
		}
	}
	require.Equal(t, map[string]float64(want), series(t, reg))
}

func TestServerMetrics_InitializeMetrics(t *testing.T) {
	sm, reg := newServerMetrics()
	srv := grpc.NewServer()
	srv.RegisterService(&grpc.ServiceDesc{
		ServiceName: "pkg.A",
		HandlerType: (*any)(nil),
		Methods:     []grpc.MethodDesc{{MethodName: "Get"}},
		Streams:     []grpc.StreamDesc{{StreamName: "List", ServerStreams: true}},
	}, struct{}{})
	sm.InitializeMetrics(srv)

	allCodes := []string{"OK", "Canceled", "Unknown", "InvalidArgument", "DeadlineExceeded", "NotFound",
		"AlreadyExists", "PermissionDenied", "ResourceExhausted", "FailedPrecondition", "Aborted",
		"OutOfRange", "Unimplemented", "Internal", "Unavailable", "DataLoss", "Unauthenticated"}
	want := expected{}
	for _, m := range []struct{ typ, method string }{{"unary", "Get"}, {"server_stream", "List"}} {
		want.add(0, "grpc_server_started_total", m.typ, "pkg.A", m.method)
		want.add(0, "grpc_server_msg_received_total", m.typ, "pkg.A", m.method)
		want.add(0, "grpc_server_msg_sent_total", m.typ, "pkg.A", m.method)
		for _, c := range allCodes {
			want.add(0, "grpc_server_handled_total", m.typ, "pkg.A", m.method, c)
		}
	}
	require.Equal(t, map[string]float64(want), series(t, reg))

	// Calls increment the pre-created series rather than adding new ones.
	callUnaryServer(sm, "/pkg.A/Get", status.Error(codes.NotFound, "x"))
	callUnaryServer(sm, "/pkg.A/Get", nil)
	callStreamServer(sm, &grpc.StreamServerInfo{FullMethod: "/pkg.A/List", IsServerStream: true}, 0, 2, nil)
	want.add(2, "grpc_server_started_total", "unary", "pkg.A", "Get")
	want.add(2, "grpc_server_msg_received_total", "unary", "pkg.A", "Get")
	want.add(2, "grpc_server_msg_sent_total", "unary", "pkg.A", "Get")
	want.add(1, "grpc_server_handled_total", "unary", "pkg.A", "Get", "OK")
	want.add(1, "grpc_server_handled_total", "unary", "pkg.A", "Get", "NotFound")
	want.add(1, "grpc_server_started_total", "server_stream", "pkg.A", "List")
	want.add(2, "grpc_server_msg_sent_total", "server_stream", "pkg.A", "List")
	want.add(1, "grpc_server_handled_total", "server_stream", "pkg.A", "List", "OK")
	require.Equal(t, map[string]float64(want), series(t, reg))
}

func TestClientMetrics_NoHistogram(t *testing.T) {
	cm, reg := newClientMetrics()
	want := expected{}

	invoker := func(err error) grpc.UnaryInvoker {
		return func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error { return err }
	}
	_ = cm.UnaryClientInterceptor()(context.Background(), "/pkg.A/Get", nil, nil, nil, invoker(nil))
	_ = cm.UnaryClientInterceptor()(context.Background(), "/pkg.A/Get", nil, nil, nil, invoker(status.Error(codes.NotFound, "x")))
	want.add(2, "grpc_client_started_total", "unary", "pkg.A", "Get")
	want.add(2, "grpc_client_msg_sent_total", "unary", "pkg.A", "Get")
	want.add(2, "grpc_client_msg_received_total", "unary", "pkg.A", "Get")
	want.add(1, "grpc_client_handled_total", "unary", "pkg.A", "Get", "OK")
	want.add(1, "grpc_client_handled_total", "unary", "pkg.A", "Get", "NotFound")

	streamer := func(context.Context, *grpc.StreamDesc, *grpc.ClientConn, string, ...grpc.CallOption) (grpc.ClientStream, error) {
		return fakeClientStream{recvErr: io.EOF}, nil
	}
	cs, err := cm.StreamClientInterceptor()(context.Background(), &grpc.StreamDesc{ClientStreams: true, ServerStreams: true}, nil, "/pkg.B/Watch", streamer)
	require.NoError(t, err)
	_ = cs.SendMsg(nil)
	_ = cs.SendMsg(nil)
	_ = cs.RecvMsg(nil)
	want.add(1, "grpc_client_started_total", "bidi_stream", "pkg.B", "Watch")
	want.add(2, "grpc_client_msg_sent_total", "bidi_stream", "pkg.B", "Watch")
	want.add(1, "grpc_client_msg_received_total", "bidi_stream", "pkg.B", "Watch")
	want.add(1, "grpc_client_handled_total", "bidi_stream", "pkg.B", "Watch", "OK")

	require.Equal(t, map[string]float64(want), series(t, reg))
}

func TestClientMetrics(t *testing.T) {
	cm, reg := newClientMetrics(
		grpc_prometheus.WithClientHandlingTimeHistogram(),
		grpc_prometheus.WithClientStreamRecvHistogram(),
		grpc_prometheus.WithClientStreamSendHistogram())

	want := expected{}
	unary := func(method string, err error, code string) {
		invoker := func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error { return err }
		_ = cm.UnaryClientInterceptor()(context.Background(), "/pkg.A/"+method, nil, nil, nil, invoker)
		want.add(1, "grpc_client_started_total", "unary", "pkg.A", method)
		want.add(1, "grpc_client_msg_sent_total", "unary", "pkg.A", method)
		want.add(1, "grpc_client_msg_received_total", "unary", "pkg.A", method)
		want.add(1, "grpc_client_msg_send_handling_seconds", "unary", "pkg.A", method)
		want.add(1, "grpc_client_msg_recv_handling_seconds", "unary", "pkg.A", method)
		want.add(1, "grpc_client_handled_total", "unary", "pkg.A", method, code)
		want.add(1, "grpc_client_handling_seconds", "unary", "pkg.A", method)
	}
	unary("Get", nil, "OK")
	unary("Get", status.Error(codes.NotFound, "x"), "NotFound")
	unary("Get", context.Canceled, "Canceled")
	unary("Get", status.Error(codes.Code(99), "x"), "Code(99)")
	unary("Put", nil, "OK")

	// Each errored or EOF receive completes the call.
	stream := func(desc *grpc.StreamDesc, typ, method string, recvErr error, sends int, code string) {
		streamer := func(context.Context, *grpc.StreamDesc, *grpc.ClientConn, string, ...grpc.CallOption) (grpc.ClientStream, error) {
			return fakeClientStream{recvErr: recvErr}, nil
		}
		cs, err := cm.StreamClientInterceptor()(context.Background(), desc, nil, "/pkg.B/"+method, streamer)
		require.NoError(t, err)
		for range sends {
			_ = cs.SendMsg(nil)
		}
		_ = cs.RecvMsg(nil)
		want.add(1, "grpc_client_started_total", typ, "pkg.B", method)
		want.add(float64(sends), "grpc_client_msg_sent_total", typ, "pkg.B", method)
		want.add(float64(sends), "grpc_client_msg_send_handling_seconds", typ, "pkg.B", method)
		want.add(1, "grpc_client_msg_received_total", typ, "pkg.B", method)
		want.add(1, "grpc_client_msg_recv_handling_seconds", typ, "pkg.B", method)
		want.add(1, "grpc_client_handled_total", typ, "pkg.B", method, code)
		want.add(1, "grpc_client_handling_seconds", typ, "pkg.B", method)
	}
	stream(&grpc.StreamDesc{ClientStreams: true, ServerStreams: true}, "bidi_stream", "Watch", io.EOF, 2, "OK")
	stream(&grpc.StreamDesc{ServerStreams: true}, "server_stream", "List", status.Error(codes.Unavailable, "x"), 1, "Unavailable")

	// A failed stream start only reports the call.
	failing := func(context.Context, *grpc.StreamDesc, *grpc.ClientConn, string, ...grpc.CallOption) (grpc.ClientStream, error) {
		return nil, status.Error(codes.ResourceExhausted, "x")
	}
	_, err := cm.StreamClientInterceptor()(context.Background(), &grpc.StreamDesc{ClientStreams: true}, nil, "/pkg.B/Upload", failing)
	require.Error(t, err)
	want.add(1, "grpc_client_started_total", "client_stream", "pkg.B", "Upload")
	want.add(1, "grpc_client_handled_total", "client_stream", "pkg.B", "Upload", "ResourceExhausted")
	want.add(1, "grpc_client_handling_seconds", "client_stream", "pkg.B", "Upload")

	require.Equal(t, map[string]float64(want), series(t, reg))
}

// benchMethods pre-populates a realistic number of methods so vec lookups see
// production-sized maps.
func benchMethods(sm *grpc_prometheus.ServerMetrics) []string {
	var methods []string
	for i := range 200 {
		m := fmt.Sprintf("/bench.Service%d/Method", i)
		methods = append(methods, m)
		callUnaryServer(sm, m, nil)
		callUnaryServer(sm, m, status.Error(codes.NotFound, ""))
	}
	return methods
}

func BenchmarkUnaryServer(b *testing.B) {
	sm, _ := newServerMetrics(grpc_prometheus.WithServerHandlingTimeHistogram())
	methods := benchMethods(sm)
	interceptor := sm.UnaryServerInterceptor()
	handler := func(context.Context, any) (any, error) { return nil, nil }
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			info := &grpc.UnaryServerInfo{FullMethod: methods[i%len(methods)]}
			_, _ = interceptor(context.Background(), nil, info, handler)
			i++
		}
	})
}

func BenchmarkStreamServerMsg(b *testing.B) {
	sm, _ := newServerMetrics(grpc_prometheus.WithServerHandlingTimeHistogram())
	benchMethods(sm)
	info := &grpc.StreamServerInfo{FullMethod: "/bench.Service0/Stream", IsClientStream: true}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		_ = sm.StreamServerInterceptor()(nil, fakeServerStream{}, info, func(_ any, ss grpc.ServerStream) error {
			for pb.Next() {
				_ = ss.RecvMsg(nil)
			}
			return nil
		})
	})
}
