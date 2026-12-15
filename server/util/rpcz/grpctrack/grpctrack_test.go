package grpctrack_test

import (
	"context"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcz/grpctrack"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcz/page"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcz/tracker"
	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/wrapperspb"

	pspb "github.com/buildbuddy-io/buildbuddy/proto/ping_service"
)

const (
	blockMethod       = "/test.Svc/Block"
	quickMethod       = "/test.Svc/Quick"
	parentMethod      = "/test.Svc/Parent"
	oneThenMethod     = "/test.Svc/OneThenBlock"
	bgRecvMethod      = "/test.Svc/BackgroundRecv"
	sendBlockedMethod = "/test.Svc/SendBlocked"
	unknownMethod     = "/test.Svc/Unknown"
	pollTimeout       = 30 * time.Second
	pollTick          = 5 * time.Millisecond
)

func TestMain(m *testing.M) {
	tracker.MirrorLogs()
	os.Exit(m.Run())
}

// env is a tracked server of test.Svc, whose handlers block until gate is
// closed.
type env struct {
	tr    *tracker.Tracker
	clock *clockwork.FakeClock
	gate  chan struct{}
	addr  string
	// conn's RPCs aren't tracked; trackedConn's are.
	conn, trackedConn *grpc.ClientConn
}

func (e *env) release() { close(e.gate) }

func (e *env) block(ctx context.Context) {
	select {
	case <-e.gate:
	case <-ctx.Done():
	}
}

// start serves test.Svc with extra options installed before the tr's. A
// nil clock means real time.
func start(t *testing.T, clock *clockwork.FakeClock, extra ...grpc.ServerOption) *env {
	var c clockwork.Clock
	if clock != nil {
		c = clock
	}
	e := &env{tr: tracker.New(c), clock: clock, gate: make(chan struct{})}
	svc := grpc.ServiceDesc{
		ServiceName: "test.Svc",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{
			unaryMethod("Block", func(ctx context.Context) error {
				tracker.SetPhase(ctx, "test: blocked")
				e.block(ctx)
				return nil
			}),
			unaryMethod("Quick", func(context.Context) error { return nil }),
			// Calls Quick, then Block, through a tracked client conn.
			unaryMethod("Parent", func(ctx context.Context) error {
				log.CtxInfof(ctx, "about to call")
				if err := e.trackedConn.Invoke(ctx, quickMethod, &pspb.PingRequest{}, &pspb.PingResponse{}); err != nil {
					return err
				}
				tracker.SetPhase(ctx, "test: after quick call")
				return e.trackedConn.Invoke(ctx, blockMethod, &pspb.PingRequest{}, &pspb.PingResponse{})
			}),
		},
		Streams: []grpc.StreamDesc{
			{
				// Sends large messages the client never reads, until it
				// blocks on flow control. A background Recv is outstanding.
				StreamName:    "SendBlocked",
				ClientStreams: true,
				ServerStreams: true,
				Handler: func(_ any, ss grpc.ServerStream) error {
					go func() {
						for ss.RecvMsg(&pspb.PingRequest{}) == nil {
						}
					}()
					msg := &wrapperspb.BytesValue{Value: make([]byte, 1<<20)}
					for {
						if err := ss.SendMsg(msg); err != nil {
							return err
						}
					}
				},
			},
			{
				// Recv in a background goroutine, Send once, then block.
				StreamName:    "BackgroundRecv",
				ClientStreams: true,
				ServerStreams: true,
				Handler: func(_ any, ss grpc.ServerStream) error {
					go func() {
						for ss.RecvMsg(&pspb.PingRequest{}) == nil {
						}
					}()
					if err := ss.SendMsg(&pspb.PingResponse{}); err != nil {
						return err
					}
					e.block(ss.Context())
					return nil
				},
			},
			{
				StreamName:    "OneThenBlock",
				ClientStreams: true,
				ServerStreams: true,
				Handler: func(_ any, ss grpc.ServerStream) error {
					if err := ss.RecvMsg(&pspb.PingRequest{}); err != nil {
						return err
					}
					e.block(ss.Context())
					return nil
				},
			},
		},
	}
	e.addr = serve(t, append(extra, grpctrack.ServerOptions(e.tr)...), &svc)
	t.Cleanup(func() {
		select {
		case <-e.gate:
		default:
			e.release()
		}
	})
	e.conn = dial(t, e.addr)
	e.trackedConn = dial(t, e.addr, grpc.WithStatsHandler(grpctrack.ClientStatsHandler(e.tr)))
	return e
}

func unaryMethod(name string, fn func(ctx context.Context) error) grpc.MethodDesc {
	return grpc.MethodDesc{
		MethodName: name,
		Handler: func(_ any, ctx context.Context, dec func(any) error, ic grpc.UnaryServerInterceptor) (any, error) {
			req := &pspb.PingRequest{}
			if err := dec(req); err != nil {
				return nil, err
			}
			h := func(ctx context.Context, _ any) (any, error) {
				return &pspb.PingResponse{}, fn(ctx)
			}
			if ic == nil {
				return h(ctx, req)
			}
			return ic(ctx, req, &grpc.UnaryServerInfo{FullMethod: "/test.Svc/" + name}, h)
		},
	}
}

func serve(t *testing.T, opts []grpc.ServerOption, desc *grpc.ServiceDesc) string {
	srv := grpc.NewServer(opts...)
	if desc != nil {
		srv.RegisterService(desc, struct{}{})
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

func dial(t *testing.T, addr string, opts ...grpc.DialOption) *grpc.ClientConn {
	conn, err := grpc.NewClient(addr, append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))...)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return conn
}

func (e *env) invokeAsync(t *testing.T, method string) <-chan error {
	ctx, cancel := context.WithTimeout(context.Background(), pollTimeout)
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() {
		done <- e.conn.Invoke(ctx, method, &pspb.PingRequest{}, &pspb.PingResponse{})
	}()
	return done
}

func (e *env) openStream(t *testing.T, conn *grpc.ClientConn, method string) grpc.ClientStream {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	desc := &grpc.StreamDesc{ClientStreams: true, ServerStreams: true}
	cs, err := conn.NewStream(ctx, desc, method)
	require.NoError(t, err)
	return cs
}

// waitFor waits until the one tracked RPC of method on side satisfies cond.
func (e *env) waitFor(t *testing.T, side tracker.Side, method string, cond func(tracker.Info) bool) tracker.Info {
	var got tracker.Info
	require.Eventually(t, func() bool {
		var matches []tracker.Info
		for _, in := range e.tr.Snapshot() {
			if in.Side == side && in.Method == method {
				matches = append(matches, in)
			}
		}
		if len(matches) != 1 {
			return false
		}
		got = matches[0]
		return cond(got)
	}, pollTimeout, pollTick)
	return got
}

func (e *env) waitIdle(t *testing.T) {
	require.Eventually(t, func() bool { return len(e.tr.Snapshot()) == 0 }, pollTimeout, pollTick)
}

func maxStalled(t *testing.T, tr *tracker.Tracker, method string) time.Duration {
	for _, s := range tr.Summaries() {
		if s.Method == method {
			return s.MaxStalled
		}
	}
	require.FailNow(t, "no summary for "+method)
	return 0
}

func fieldMap(f *log.Fields) map[string]string {
	m := map[string]string{}
	f.Range(func(k, v string) { m[k] = v })
	return m
}

func anyInfo(tracker.Info) bool { return true }

func TestUnaryTracked(t *testing.T) {
	enrich := grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		return h(log.EnrichContext(ctx, "request_id", "req-1"), req)
	})
	e := start(t, clockwork.NewFakeClock(), enrich)
	done := e.invokeAsync(t, blockMethod)

	in := e.waitFor(t, tracker.SideServer, blockMethod, func(in tracker.Info) bool { return in.Phase == "test: blocked" })
	require.NotEmpty(t, in.Peer)
	require.False(t, in.Deadline.IsZero())
	require.Equal(t, "req-1", fieldMap(in.Fields)["request_id"])

	e.release()
	require.NoError(t, <-done)
	e.waitIdle(t)
}

func TestUnknownMethodNotTracked(t *testing.T) {
	e := start(t, clockwork.NewFakeClock())
	err := e.conn.Invoke(context.Background(), unknownMethod, &pspb.PingRequest{}, &pspb.PingResponse{})
	require.Equal(t, codes.Unimplemented, status.Code(err))
	require.Empty(t, e.tr.Snapshot())
}

// A forwarding server handles every method name, and rejects made-up ones as
// Unimplemented. Those aren't remembered as idle methods.
func TestUnimplementedMethodNotRemembered(t *testing.T) {
	tr := tracker.New(nil)
	forward := grpc.UnknownServiceHandler(func(_ any, ss grpc.ServerStream) error {
		method, _ := grpc.MethodFromServerStream(ss)
		if method == "/test.Svc/MadeUp" {
			return status.Error(codes.Unimplemented, "unknown method")
		}
		return status.Error(codes.NotFound, "not found")
	})
	conn := dial(t, serve(t, append(grpctrack.ServerOptions(tr), forward), nil))

	for _, method := range []string{"/test.Svc/MadeUp", "/test.Svc/Real"} {
		_ = conn.Invoke(context.Background(), method, &pspb.PingRequest{}, &pspb.PingResponse{})
	}
	// The server may end an RPC after the client has its response.
	require.Eventually(t, func() bool { return len(tr.Snapshot()) == 0 }, pollTimeout, pollTick)
	var methods []string
	for _, s := range tr.Summaries() {
		methods = append(methods, s.Method)
	}
	require.Equal(t, []string{"/test.Svc/Real"}, methods)
}

func TestStreamFields(t *testing.T) {
	enrich := grpc.ChainStreamInterceptor(func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
		return h(srv, &ctxStream{ServerStream: ss, ctx: log.EnrichContext(ss.Context(), "request_id", "stream-req-1")})
	})
	e := start(t, clockwork.NewFakeClock(), enrich)
	e.openStream(t, e.conn, oneThenMethod)

	in := e.waitFor(t, tracker.SideServer, oneThenMethod, anyInfo)
	require.Equal(t, "stream-req-1", fieldMap(in.Fields)["request_id"])
}

func TestIdleStreamIsNotStalledButWedgedStreamIs(t *testing.T) {
	e := start(t, clockwork.NewFakeClock())
	idle := e.openStream(t, e.conn, bgRecvMethod)
	require.NoError(t, idle.RecvMsg(&pspb.PingResponse{}))
	wedged := e.openStream(t, e.conn, oneThenMethod)
	require.NoError(t, wedged.SendMsg(&pspb.PingRequest{}))

	e.waitFor(t, tracker.SideServer, bgRecvMethod, func(in tracker.Info) bool {
		return in.MsgsOut == 1 && in.Phase == tracker.PhaseWaitingOnClient
	})
	e.waitFor(t, tracker.SideServer, oneThenMethod, func(in tracker.Info) bool {
		return in.MsgsIn == 1 && in.Phase == tracker.PhaseRunning
	})
	e.clock.Advance(10 * time.Minute)

	require.Equal(t, time.Duration(0), maxStalled(t, e.tr, bgRecvMethod))
	require.Equal(t, 10*time.Minute, maxStalled(t, e.tr, oneThenMethod))
}

func TestBlockedSendCountsAsStalled(t *testing.T) {
	e := start(t, clockwork.NewFakeClock())
	e.openStream(t, e.conn, sendBlockedMethod)

	e.waitFor(t, tracker.SideServer, sendBlockedMethod, func(in tracker.Info) bool {
		return in.Phase == tracker.PhaseSending
	})
	e.clock.Advance(10 * time.Minute)
	require.Equal(t, 10*time.Minute, maxStalled(t, e.tr, sendBlockedMethod))
}

// End to end: a server RPC stuck in a client call is found on the page with
// its phase, its log lines and the call it's waiting on.
func TestStuckRPCIsFoundWithItsLocation(t *testing.T) {
	e := start(t, clockwork.NewFakeClock())
	done := e.invokeAsync(t, parentMethod)

	// The peer is only known once headers are sent, after the RPC is listed.
	child := e.waitFor(t, tracker.SideClient, blockMethod, func(in tracker.Info) bool { return in.Peer != "" })
	parent := e.waitFor(t, tracker.SideServer, parentMethod, anyInfo)
	require.Equal(t, parent.ID, child.ParentID)
	require.Equal(t, e.addr, child.Peer)
	// The handler's ctx is still the server RPC's after its client calls.
	require.Equal(t, "test: after quick call", parent.Phase)

	rec := httptest.NewRecorder()
	page.Handler(e.tr).ServeHTTP(rec, httptest.NewRequest("GET", "/debug/rpcz?method="+parentMethod, nil))
	require.Equal(t, 200, rec.Code)
	body := rec.Body.String()
	require.Contains(t, body, "test: after quick call")
	require.Contains(t, body, "about to call")
	require.Contains(t, body, blockMethod+"</a> -&gt; "+e.addr)

	e.release()
	require.NoError(t, <-done)
	e.waitIdle(t)
}

// With a real clock, timestamps come from gRPC's events; a wrong event field
// would show up as a huge age.
func TestRealClockTimestamps(t *testing.T) {
	e := start(t, nil)
	cs := e.openStream(t, e.trackedConn, oneThenMethod)
	require.NoError(t, cs.SendMsg(&pspb.PingRequest{}))

	for _, side := range []tracker.Side{tracker.SideServer, tracker.SideClient} {
		in := e.waitFor(t, side, oneThenMethod, func(in tracker.Info) bool { return in.MsgsIn+in.MsgsOut == 1 })
		require.GreaterOrEqual(t, in.Stalled, time.Duration(0), side)
		require.LessOrEqual(t, in.Stalled, in.Age, side)
		require.Less(t, in.Age, 30*time.Second, side)
	}
}

type benchKey int

func deepContext(ctx context.Context) context.Context {
	for i := range 25 {
		ctx = context.WithValue(ctx, benchKey(i), i)
	}
	return ctx
}

type ctxStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *ctxStream) Context() context.Context { return s.ctx }

// Simulates the many context values added by the real interceptor chain.
var deepInterceptors = []grpc.ServerOption{
	grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		return h(deepContext(ctx), req)
	}),
	grpc.ChainStreamInterceptor(func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
		return h(srv, &ctxStream{ServerStream: ss, ctx: deepContext(ss.Context())})
	}),
}

var benchService = grpc.ServiceDesc{
	ServiceName: "bench.Svc",
	HandlerType: (*any)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "Echo",
		Handler: func(_ any, ctx context.Context, dec func(any) error, ic grpc.UnaryServerInterceptor) (any, error) {
			req := &pspb.PingRequest{}
			if err := dec(req); err != nil {
				return nil, err
			}
			h := func(ctx context.Context, _ any) (any, error) {
				tracker.SetPhase(ctx, "bench")
				return &pspb.PingResponse{}, nil
			}
			return ic(ctx, req, &grpc.UnaryServerInfo{FullMethod: "/bench.Svc/Echo"}, h)
		},
	}},
	Streams: []grpc.StreamDesc{{
		StreamName:    "EchoStream",
		ClientStreams: true,
		ServerStreams: true,
		Handler: func(_ any, ss grpc.ServerStream) error {
			for {
				if err := ss.RecvMsg(&pspb.PingRequest{}); err != nil {
					if err == io.EOF {
						return nil
					}
					return err
				}
				if err := ss.SendMsg(&pspb.PingResponse{}); err != nil {
					return err
				}
			}
		},
	}},
}

// BenchmarkServer compares an RPC through a real server with rpcz off, rpcz
// on (server or client side) and x/net/trace on.
func BenchmarkServer(b *testing.B) {
	variants := []struct {
		name    string
		opts    func() []grpc.ServerOption
		tracing bool
		client  bool
	}{
		{"off", func() []grpc.ServerOption { return nil }, false, false},
		{"rpcz", func() []grpc.ServerOption { return grpctrack.ServerOptions(tracker.New(nil)) }, false, false},
		{"rpcz-client", func() []grpc.ServerOption { return nil }, false, true},
		{"xnettrace", func() []grpc.ServerOption { return nil }, true, false},
	}
	for _, v := range variants {
		b.Run(v.name, func(b *testing.B) {
			grpc.EnableTracing = v.tracing
			b.Cleanup(func() { grpc.EnableTracing = false })
			lis := bufconn.Listen(1 << 20)
			// Production servers always have the otelgrpc handler, so every
			// variant includes it; it's gRPC's per-message stats cost that rpcz
			// shares.
			serverOpts := append([]grpc.ServerOption{grpc.StatsHandler(otelgrpc.NewServerHandler(otelgrpc.WithMeterProvider(rpcutil.MeterProvider())))}, deepInterceptors...)
			srv := grpc.NewServer(append(serverOpts, v.opts()...)...)
			srv.RegisterService(&benchService, struct{}{})
			go srv.Serve(lis)
			b.Cleanup(srv.Stop)
			dialOpts := []grpc.DialOption{
				grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
				grpc.WithStatsHandler(otelgrpc.NewClientHandler(otelgrpc.WithMeterProvider(rpcutil.MeterProvider()))),
				grpc.WithTransportCredentials(insecure.NewCredentials()),
			}
			if v.client {
				dialOpts = append(dialOpts, grpc.WithStatsHandler(grpctrack.ClientStatsHandler(tracker.New(nil))))
			}
			conn, err := grpc.NewClient("passthrough:///bufnet", dialOpts...)
			require.NoError(b, err)
			b.Cleanup(func() { conn.Close() })

			b.Run("unary", func(b *testing.B) {
				b.ReportAllocs()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						if err := conn.Invoke(context.Background(), "/bench.Svc/Echo", &pspb.PingRequest{}, &pspb.PingResponse{}); err != nil {
							b.Error(err)
							return
						}
					}
				})
			})
			b.Run("stream100", func(b *testing.B) {
				desc := &grpc.StreamDesc{StreamName: "EchoStream", ClientStreams: true, ServerStreams: true}
				b.ReportAllocs()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						cs, err := conn.NewStream(context.Background(), desc, "/bench.Svc/EchoStream")
						if err != nil {
							b.Error(err)
							return
						}
						for range 100 {
							if err := cs.SendMsg(&pspb.PingRequest{}); err != nil {
								b.Error(err)
								return
							}
						}
						if err := cs.CloseSend(); err != nil {
							b.Error(err)
							return
						}
						for {
							if err := cs.RecvMsg(&pspb.PingResponse{}); err == io.EOF {
								break
							} else if err != nil {
								b.Error(err)
								return
							}
						}
					}
				})
			})
		})
	}
}
