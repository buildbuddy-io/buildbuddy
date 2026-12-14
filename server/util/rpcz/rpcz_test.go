package rpcz_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcz"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcz/page"
	"github.com/jonboulle/clockwork"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/wrapperspb"

	pspb "github.com/buildbuddy-io/buildbuddy/proto/ping_service"
)

const (
	blockMethod       = "/test.Svc/Block"
	idleMethod        = "/test.Svc/Idle"
	oneThenMethod     = "/test.Svc/OneThenBlock"
	logMethod         = "/test.Svc/LogThenBlock"
	bgRecvMethod      = "/test.Svc/BackgroundRecv"
	sendBlockedMethod = "/test.Svc/SendBlocked"
	unknownMethod     = "/test.Svc/Unknown"
	pollTimeout       = 30 * time.Second
	pollTick          = 5 * time.Millisecond
)

// testServer runs handlers that block until gate is closed.
type testServer struct {
	tracker *rpcz.Tracker
	clock   *clockwork.FakeClock
	conn    *grpc.ClientConn
	gate    chan struct{}
}

func (s *testServer) release() { close(s.gate) }

func startServer(t *testing.T, extra ...grpc.ServerOption) *testServer {
	clock := clockwork.NewFakeClock()
	return startServerWithTracker(t, rpcz.New(clock), clock, extra...)
}

// startServerWithTracker takes a nil clock for a tracker on real time.
func startServerWithTracker(t *testing.T, tracker *rpcz.Tracker, clock *clockwork.FakeClock, extra ...grpc.ServerOption) *testServer {
	s := &testServer{tracker: tracker, clock: clock, gate: make(chan struct{})}

	svc := grpc.ServiceDesc{
		ServiceName: "test.Svc",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: "Block",
			Handler: func(_ any, ctx context.Context, dec func(any) error, ic grpc.UnaryServerInterceptor) (any, error) {
				req := &pspb.PingRequest{}
				if err := dec(req); err != nil {
					return nil, err
				}
				h := func(ctx context.Context, _ any) (any, error) {
					rpcz.SetPhase(ctx, "test: blocked")
					select {
					case <-s.gate:
					case <-ctx.Done():
					}
					return &pspb.PingResponse{}, nil
				}
				if ic == nil {
					return h(ctx, req)
				}
				return ic(ctx, req, &grpc.UnaryServerInfo{FullMethod: blockMethod}, h)
			},
		}, unaryMethod("LogThenBlock", func(ctx context.Context) error {
			log.CtxInfof(ctx, "step %d", 1)
			log.CtxWarningf(ctx, "step 2")
			log.CtxInfof(log.EnrichContext(ctx, "late_field", "late-value"), "step 3")
			select {
			case <-s.gate:
			case <-ctx.Done():
			}
			return nil
		})},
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
				StreamName:    "Idle",
				ClientStreams: true,
				ServerStreams: true,
				Handler: func(_ any, ss grpc.ServerStream) error {
					for {
						if err := ss.RecvMsg(&pspb.PingRequest{}); err != nil {
							return nil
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
					select {
					case <-s.gate:
					case <-ss.Context().Done():
					}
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
					select {
					case <-s.gate:
					case <-ss.Context().Done():
					}
					return nil
				},
			},
		},
	}
	srv := grpc.NewServer(append(extra, s.tracker.ServerOptions()...)...)
	srv.RegisterService(&svc, struct{}{})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	s.conn = conn
	return s
}

func (s *testServer) waitFor(t *testing.T, method string, cond func([]rpcz.Info) bool) []rpcz.Info {
	var got []rpcz.Info
	require.Eventually(t, func() bool {
		got = s.infos(method)
		return cond(got)
	}, pollTimeout, pollTick)
	return got
}

func (s *testServer) infos(method string) []rpcz.Info {
	var out []rpcz.Info
	for _, in := range s.tracker.Snapshot() {
		if in.Method == method {
			out = append(out, in)
		}
	}
	return out
}

func (s *testServer) openStream(t *testing.T, ctx context.Context, name, method string) grpc.ClientStream {
	cs, err := s.conn.NewStream(ctx, &grpc.StreamDesc{StreamName: name, ClientStreams: true, ServerStreams: true}, method)
	require.NoError(t, err)
	return cs
}

func TestUnaryListedUntilCompletion(t *testing.T) {
	s := startServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), pollTimeout)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- s.conn.Invoke(ctx, blockMethod, &pspb.PingRequest{}, &pspb.PingResponse{})
	}()

	got := s.waitFor(t, blockMethod, func(i []rpcz.Info) bool { return len(i) == 1 })
	require.Equal(t, rpcz.SideServer, got[0].Side)
	require.NotEmpty(t, got[0].Peer)
	require.False(t, got[0].Deadline.IsZero())

	s.release()
	require.NoError(t, <-done)
	s.waitFor(t, blockMethod, func(i []rpcz.Info) bool { return len(i) == 0 })
}

func TestUnknownMethodNotTracked(t *testing.T) {
	s := startServer(t)
	err := s.conn.Invoke(context.Background(), unknownMethod, &pspb.PingRequest{}, &pspb.PingResponse{})
	require.Equal(t, codes.Unimplemented, status.Code(err))
	require.Empty(t, s.tracker.Snapshot())
}

func startStalledStreams(t *testing.T, s *testServer) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	s.openStream(t, ctx, "Idle", idleMethod)
	b := s.openStream(t, ctx, "OneThenBlock", oneThenMethod)
	require.NoError(t, b.SendMsg(&pspb.PingRequest{}))

	s.waitFor(t, idleMethod, func(i []rpcz.Info) bool {
		return len(i) == 1 && i[0].Phase == rpcz.PhaseWaitingOnClient
	})
	s.waitFor(t, oneThenMethod, func(i []rpcz.Info) bool {
		return len(i) == 1 && i[0].MsgsIn == 1 && i[0].Phase == rpcz.PhaseRunning
	})
	s.clock.Advance(10 * time.Minute)
}

func TestStreamPhasesAndStalled(t *testing.T) {
	s := startServer(t)
	startStalledStreams(t, s)
	require.Equal(t, time.Duration(0), s.infos(idleMethod)[0].Stalled)
	require.Equal(t, 10*time.Minute, s.infos(oneThenMethod)[0].Stalled)
}

func TestBackgroundRecvIsNotStalledAfterSend(t *testing.T) {
	s := startServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cs := s.openStream(t, ctx, "BackgroundRecv", bgRecvMethod)
	require.NoError(t, cs.RecvMsg(&pspb.PingResponse{}))
	s.waitFor(t, bgRecvMethod, func(i []rpcz.Info) bool {
		return len(i) == 1 && i[0].MsgsOut == 1 && i[0].Phase == rpcz.PhaseWaitingOnClient
	})
	s.clock.Advance(10 * time.Minute)
	require.Equal(t, time.Duration(0), s.infos(bgRecvMethod)[0].Stalled)
}

func TestSetPhase(t *testing.T) {
	clock := clockwork.NewFakeClock()
	tr := rpcz.New(clock)
	handler := tr.StatsHandler()
	ctx := peer.NewContext(context.Background(), &peer.Peer{Addr: &net.TCPAddr{}})
	ctx = handler.TagRPC(ctx, &stats.RPCTagInfo{FullMethodName: "/a.B/C"})
	handler.HandleRPC(ctx, &stats.Begin{})

	clock.Advance(5 * time.Minute)
	rpcz.SetPhase(ctx, "x")
	in := tr.Snapshot()[0]
	require.Equal(t, "x", in.Phase)
	require.Equal(t, time.Duration(0), in.PhaseAge)
	require.Equal(t, time.Duration(0), in.Stalled)
	require.Equal(t, 5*time.Minute, in.Age)
	clock.Advance(time.Minute)
	require.Equal(t, time.Minute, tr.Snapshot()[0].Stalled)

	// No record in ctx: must not panic.
	rpcz.SetPhase(context.Background(), "y")
}

func gaugeValues(t *testing.T, reg *prometheus.Registry) map[string]float64 {
	mfs, err := reg.Gather()
	require.NoError(t, err)
	out := map[string]float64{}
	for _, mf := range mfs {
		for _, m := range mf.GetMetric() {
			var method string
			for _, l := range m.GetLabel() {
				if l.GetName() == "grpc_method" {
					method = l.GetValue()
				}
			}
			out[mf.GetName()+"/"+method] = m.GetGauge().GetValue()
		}
	}
	return out
}

func TestGauges(t *testing.T) {
	s := startServer(t)
	startStalledStreams(t, s)
	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(s.tracker))

	v := gaugeValues(t, reg)
	require.Equal(t, 600.0, v["buildbuddy_rpc_inflight_max_stalled_seconds/OneThenBlock"])
	require.Equal(t, 0.0, v["buildbuddy_rpc_inflight_max_stalled_seconds/Idle"])
	require.Equal(t, 1.0, v["buildbuddy_rpc_inflight/OneThenBlock"])
	require.Equal(t, 1.0, v["buildbuddy_rpc_inflight/Idle"])

	// Ending the blocked stream leaves 0-valued series.
	s.release()
	require.Eventually(t, func() bool {
		v := gaugeValues(t, reg)
		in, ok := v["buildbuddy_rpc_inflight/OneThenBlock"]
		return ok && in == 0
	}, pollTimeout, pollTick)
	require.Equal(t, 0.0, gaugeValues(t, reg)["buildbuddy_rpc_inflight_max_stalled_seconds/OneThenBlock"])
}

func TestGaugesSkipInvalidUTF8Methods(t *testing.T) {
	tr := rpcz.New(clockwork.NewFakeClock())
	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(tr))
	handler := tr.StatsHandler()
	for _, m := range []string{"/a.B/Good", "/a.B/Bad\xff"} {
		ctx := handler.TagRPC(context.Background(), &stats.RPCTagInfo{FullMethodName: m})
		handler.HandleRPC(ctx, &stats.Begin{})
	}

	v := gaugeValues(t, reg)
	require.Equal(t, 1.0, v["buildbuddy_rpc_inflight/Good"])
	require.Len(t, v, 2)
}

func TestGaugesEmitZeroForIdleSeenMethods(t *testing.T) {
	tr := rpcz.New(clockwork.NewFakeClock())
	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(tr))
	handler := tr.StatsHandler()
	ctx := handler.TagRPC(context.Background(), &stats.RPCTagInfo{FullMethodName: "/a.B/Seen"})
	handler.HandleRPC(ctx, &stats.Begin{})
	handler.HandleRPC(ctx, &stats.End{})

	v := gaugeValues(t, reg)
	for _, name := range []string{"buildbuddy_rpc_inflight", "buildbuddy_rpc_inflight_max_stalled_seconds"} {
		got, ok := v[name+"/Seen"]
		require.True(t, ok, name)
		require.Equal(t, 0.0, got, name)
	}
	require.Len(t, v, 2)

	rec := httptest.NewRecorder()
	page.Handler(tr).ServeHTTP(rec, httptest.NewRequest("GET", "/debug/rpcz", nil))
	require.Contains(t, rec.Body.String(), `<tr class="idle"><td>/a.B/Seen</td><td class="n">0</td>`)
}

func TestMain(m *testing.M) {
	rpcz.MirrorLogs()
	os.Exit(m.Run())
}

func TestLogLinesShownOnRPCPage(t *testing.T) {
	s := startServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), pollTimeout)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- s.conn.Invoke(ctx, logMethod, &pspb.PingRequest{}, &pspb.PingResponse{})
	}()
	s.waitFor(t, logMethod, func(i []rpcz.Info) bool { return len(i) == 1 && len(i[0].Logs) == 3 })

	rec := httptest.NewRecorder()
	page.Handler(s.tracker).ServeHTTP(rec, httptest.NewRequest("GET", "/debug/rpcz?method="+logMethod, nil))
	require.Equal(t, 200, rec.Code)
	body := rec.Body.String()
	i1 := strings.Index(body, "info step 1")
	i2 := strings.Index(body, "warn step 2")
	i3 := strings.Index(body, "info step 3")
	require.True(t, 0 <= i1 && i1 < i2 && i2 < i3, body)
	// Added by the handler after the interceptor stored the fields.
	require.Contains(t, body, "late_field=late-value")
	require.Regexp(t, `recv \d+ B`, body)

	s.release()
	require.NoError(t, <-done)
}

// beginRPC starts an RPC on a stats handler directly, without a server.
func beginRPC(h stats.Handler) context.Context {
	ctx := h.TagRPC(context.Background(), &stats.RPCTagInfo{FullMethodName: "/a.B/C"})
	h.HandleRPC(ctx, &stats.Begin{BeginTime: time.Now()})
	return ctx
}

// onlyInfo returns the only tracked RPC, with history times stripped of their
// monotonic clock reading so they compare equal to expected times.
func onlyInfo(t *testing.T, tr *rpcz.Tracker) rpcz.Info {
	infos := tr.Snapshot()
	require.Len(t, infos, 1)
	in := infos[0]
	for i := range in.Messages {
		in.Messages[i].Time = in.Messages[i].Time.Round(0)
	}
	for i := range in.PhaseChanges {
		in.PhaseChanges[i].Time = in.PhaseChanges[i].Time.Round(0)
	}
	for i := range in.Logs {
		in.Logs[i].Time = in.Logs[i].Time.Round(0)
	}
	return in
}

func TestHistories(t *testing.T) {
	clock := clockwork.NewFakeClock()
	tr := rpcz.New(clock)
	h := tr.StatsHandler()
	ctx := beginRPC(h)
	t0 := clock.Now().Round(0)
	clock.Advance(time.Second)
	h.HandleRPC(ctx, &stats.InPayload{Length: 10})
	clock.Advance(time.Second)
	rpcz.SetPhase(ctx, "working")
	clock.Advance(time.Second)
	log.CtxInfo(ctx, "hello")
	clock.Advance(time.Second)
	h.HandleRPC(ctx, &stats.OutPayload{Length: 20})

	in := onlyInfo(t, tr)
	require.Equal(t, []rpcz.Message{
		{Time: t0.Add(1 * time.Second), Size: 10},
		{Time: t0.Add(4 * time.Second), Sent: true, Size: 20},
	}, in.Messages)
	require.Equal(t, []rpcz.PhaseChange{{Time: t0.Add(2 * time.Second), Phase: "working"}}, in.PhaseChanges)
	require.EqualValues(t, 1, in.TotalPhaseChanges)
	require.Equal(t, []rpcz.LogLine{{Time: t0.Add(3 * time.Second), Level: "info", Msg: "hello"}}, in.Logs)
	require.EqualValues(t, 1, in.TotalLogs)
}

func TestKeepsFirstAndLastMessages(t *testing.T) {
	clock := clockwork.NewFakeClock()
	tr := rpcz.New(clock)
	h := tr.StatsHandler()
	ctx := beginRPC(h)
	t0 := clock.Now().Round(0)
	for i := 1; i <= 23; i++ {
		clock.Advance(time.Second)
		h.HandleRPC(ctx, &stats.InPayload{Length: i})
	}

	var want []rpcz.Message
	for _, i := range []int{1, 2, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23} {
		want = append(want, rpcz.Message{Time: t0.Add(time.Duration(i) * time.Second), Size: i})
	}
	in := onlyInfo(t, tr)
	require.Equal(t, want, in.Messages)
	require.EqualValues(t, 23, in.MsgsIn)
	require.EqualValues(t, 23, in.TotalMessages)

	rec := httptest.NewRecorder()
	page.Handler(tr).ServeHTTP(rec, httptest.NewRequest("GET", "/debug/rpcz?method=/a.B/C", nil))
	require.Contains(t, rec.Body.String(), "messages: 23\n")
	require.Contains(t, rec.Body.String(), "  ... 5 not kept\n")
}

func TestKeepsFirstAndLastPhaseChanges(t *testing.T) {
	clock := clockwork.NewFakeClock()
	tr := rpcz.New(clock)
	ctx := beginRPC(tr.StatsHandler())
	t0 := clock.Now().Round(0)
	var want []rpcz.PhaseChange
	for i := range 20 {
		clock.Advance(time.Second)
		phase := fmt.Sprintf("phase %d", i)
		rpcz.SetPhase(ctx, phase)
		if i < 2 || i >= 4 {
			want = append(want, rpcz.PhaseChange{Time: t0.Add(time.Duration(i+1) * time.Second), Phase: phase})
		}
	}

	in := onlyInfo(t, tr)
	require.Equal(t, want, in.PhaseChanges)
	require.EqualValues(t, 20, in.TotalPhaseChanges)
	require.Equal(t, "phase 19", in.HandlerPhase)
}

// A stream's sender and receiver record messages concurrently with the page
// reading them.
func TestConcurrentMessages(t *testing.T) {
	tr := rpcz.New(nil)
	h := tr.StatsHandler()
	ctx := beginRPC(h)
	const perWriter = 2000
	stop := make(chan struct{})
	var readers sync.WaitGroup
	readers.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				tr.Snapshot()
			}
		}
	})
	var writers sync.WaitGroup
	for _, out := range []bool{false, true} {
		writers.Go(func() {
			for range perWriter {
				if out {
					h.HandleRPC(ctx, &stats.OutPayload{Length: 2, SentTime: time.Now()})
				} else {
					h.HandleRPC(ctx, &stats.InPayload{Length: 1, RecvTime: time.Now()})
				}
			}
		})
	}
	writers.Wait()
	close(stop)
	readers.Wait()
	in := onlyInfo(t, tr)
	require.EqualValues(t, perWriter, in.MsgsIn)
	require.EqualValues(t, perWriter, in.MsgsOut)
	require.Len(t, in.Messages, 18)
	for _, m := range in.Messages {
		require.Equal(t, map[bool]int{false: 1, true: 2}[m.Sent], m.Size)
	}
}

func TestPage(t *testing.T) {
	enrich := grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		return h(log.EnrichContext(ctx, "request_id", "req-123"), req)
	})
	s := startServer(t, enrich)
	ctx, cancel := context.WithTimeout(context.Background(), pollTimeout)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- s.conn.Invoke(ctx, blockMethod, &pspb.PingRequest{}, &pspb.PingResponse{})
	}()
	s.waitFor(t, blockMethod, func(i []rpcz.Info) bool { return len(i) == 1 })

	get := func(url string, code int) string {
		rec := httptest.NewRecorder()
		page.Handler(s.tracker).ServeHTTP(rec, httptest.NewRequest("GET", url, nil))
		require.Equal(t, code, rec.Code)
		return rec.Body.String()
	}
	require.Contains(t, get("/debug/rpcz", 200), blockMethod)
	body := get("/debug/rpcz?method="+blockMethod, 200)
	require.Contains(t, body, "test: blocked")
	require.Contains(t, body, "req-123")
	require.Contains(t, body, "127.0.0.1")
	require.NotContains(t, get("/debug/rpcz?method="+blockMethod+"&min_stalled=1h", 200), "req-123")
	get("/debug/rpcz?min_stalled=bogus", 400)

	s.release()
	require.NoError(t, <-done)
}

// linked is two in-process servers sharing one tracker. Svc1.Forward calls
// Svc2.Block through a client conn that has the tracker's client handler;
// Svc1.QuickThenBlock makes a quick Svc2.Quick call, sets a phase and blocks.
// Svc2.Block and Svc2.Count block until gate is closed.
type linked struct {
	tracker      *rpcz.Tracker
	clock        *clockwork.FakeClock
	gate         chan struct{}
	release      func()
	addr1, addr2 string
	// Both have the client handler. conn1 is used by the test, so its RPCs
	// have no parent.
	conn1, conn2 *grpc.ClientConn
}

const (
	forwardMethod  = "/test.Svc1/Forward"
	quickThenPhase = "/test.Svc1/QuickThenBlock"
	svc2Block      = "/test.Svc2/Block"
	svc2Quick      = "/test.Svc2/Quick"
	svc2Count      = "/test.Svc2/Count"
)

func unaryMethod(name string, fn func(ctx context.Context) error) grpc.MethodDesc {
	return grpc.MethodDesc{
		MethodName: name,
		Handler: func(_ any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
			if err := dec(&pspb.PingRequest{}); err != nil {
				return nil, err
			}
			return &pspb.PingResponse{}, fn(ctx)
		},
	}
}

func serve(t *testing.T, tracker *rpcz.Tracker, desc *grpc.ServiceDesc) string {
	srv := grpc.NewServer(tracker.ServerOptions()...)
	srv.RegisterService(desc, struct{}{})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

func (l *linked) dial(t *testing.T, addr string) *grpc.ClientConn {
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(l.tracker.ClientStatsHandler()))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return conn
}

func (l *linked) block(ctx context.Context) {
	select {
	case <-l.gate:
	case <-ctx.Done():
	}
}

func startLinked(t *testing.T) *linked {
	clock := clockwork.NewFakeClock()
	l := &linked{tracker: rpcz.New(clock), clock: clock, gate: make(chan struct{})}
	var once sync.Once
	l.release = func() { once.Do(func() { close(l.gate) }) }
	t.Cleanup(l.release)

	l.addr2 = serve(t, l.tracker, &grpc.ServiceDesc{
		ServiceName: "test.Svc2",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{
			unaryMethod("Block", func(ctx context.Context) error { l.block(ctx); return nil }),
			unaryMethod("Quick", func(context.Context) error { return nil }),
		},
		Streams: []grpc.StreamDesc{{
			StreamName:    "Count",
			ClientStreams: true,
			Handler: func(_ any, ss grpc.ServerStream) error {
				for range 3 {
					if err := ss.RecvMsg(&pspb.PingRequest{}); err != nil {
						return err
					}
				}
				l.block(ss.Context())
				return nil
			},
		}},
	})
	l.conn2 = l.dial(t, l.addr2)

	l.addr1 = serve(t, l.tracker, &grpc.ServiceDesc{
		ServiceName: "test.Svc1",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{
			unaryMethod("Forward", func(ctx context.Context) error {
				return l.conn2.Invoke(ctx, svc2Block, &pspb.PingRequest{}, &pspb.PingResponse{})
			}),
			unaryMethod("QuickThenBlock", func(ctx context.Context) error {
				if err := l.conn2.Invoke(ctx, svc2Quick, &pspb.PingRequest{}, &pspb.PingResponse{}); err != nil {
					return err
				}
				rpcz.SetPhase(ctx, "after call")
				l.block(ctx)
				return nil
			}),
		},
	})
	l.conn1 = l.dial(t, l.addr1)
	return l
}

func (l *linked) waitFor(t *testing.T, side rpcz.Side, method string, cond func([]rpcz.Info) bool) []rpcz.Info {
	var got []rpcz.Info
	require.Eventually(t, func() bool {
		got = nil
		for _, in := range l.tracker.Snapshot() {
			if in.Side == side && in.Method == method {
				got = append(got, in)
			}
		}
		return cond(got)
	}, pollTimeout, pollTick)
	return got
}

func (l *linked) waitIdle(t *testing.T) {
	require.Eventually(t, func() bool { return len(l.tracker.Snapshot()) == 0 }, pollTimeout, pollTick)
}

func (l *linked) page(t *testing.T, url string) string {
	rec := httptest.NewRecorder()
	page.Handler(l.tracker).ServeHTTP(rec, httptest.NewRequest("GET", url, nil))
	require.Equal(t, 200, rec.Code)
	return rec.Body.String()
}

func (l *linked) invokeAsync(t *testing.T, conn *grpc.ClientConn, method string) <-chan error {
	ctx, cancel := context.WithTimeout(context.Background(), pollTimeout)
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() {
		done <- conn.Invoke(ctx, method, &pspb.PingRequest{}, &pspb.PingResponse{})
	}()
	return done
}

func TestClientRPCLinkedToParent(t *testing.T) {
	l := startLinked(t)
	done := l.invokeAsync(t, l.conn1, forwardMethod)

	// The peer is only known once headers are sent, after the RPC is listed.
	child := l.waitFor(t, rpcz.SideClient, svc2Block, func(i []rpcz.Info) bool { return len(i) == 1 && i[0].Peer != "" })[0]
	parent := l.waitFor(t, rpcz.SideServer, forwardMethod, func(i []rpcz.Info) bool { return len(i) == 1 })[0]
	require.Equal(t, parent.ID, child.ParentID)
	require.Equal(t, l.addr2, child.Peer)

	body := l.page(t, "/debug/rpcz?method="+forwardMethod)
	require.Contains(t, body, fmt.Sprintf(`href="?side=client&amp;method=%s#rpc-%d"`, strings.ReplaceAll(svc2Block, "/", "%2f"), child.ID))
	require.Contains(t, l.page(t, "/debug/rpcz?side=client&method="+svc2Block), fmt.Sprintf(`id="rpc-%d"`, child.ID))
	require.Contains(t, body, l.addr2)

	l.release()
	require.NoError(t, <-done)
	l.waitIdle(t)
}

func TestClientRPCWithoutParent(t *testing.T) {
	l := startLinked(t)
	done := l.invokeAsync(t, l.conn2, svc2Block)

	// The peer is only known once headers are sent, after the RPC is listed.
	child := l.waitFor(t, rpcz.SideClient, svc2Block, func(i []rpcz.Info) bool { return len(i) == 1 && i[0].Peer != "" })[0]
	require.Zero(t, child.ParentID)
	require.Equal(t, l.addr2, child.Peer)
	body := l.page(t, "/debug/rpcz")
	require.Contains(t, body, "Client")
	require.Contains(t, body, svc2Block)
	require.Contains(t, l.page(t, "/debug/rpcz?side=client&method="+svc2Block), l.addr2)

	l.release()
	require.NoError(t, <-done)
	l.waitIdle(t)
}

func TestSetPhaseTargetsServerRecordAfterClientCall(t *testing.T) {
	l := startLinked(t)
	l.invokeAsync(t, l.conn1, quickThenPhase)

	got := l.waitFor(t, rpcz.SideServer, quickThenPhase, func(i []rpcz.Info) bool {
		return len(i) == 1 && i[0].HandlerPhase == "after call"
	})
	require.Equal(t, "after call", got[0].Phase)
}

func TestClientStreamProgress(t *testing.T) {
	l := startLinked(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cs, err := l.conn2.NewStream(ctx, &grpc.StreamDesc{StreamName: "Count", ClientStreams: true}, svc2Count)
	require.NoError(t, err)
	for range 3 {
		require.NoError(t, cs.SendMsg(&pspb.PingRequest{}))
	}

	l.waitFor(t, rpcz.SideClient, svc2Count, func(i []rpcz.Info) bool { return len(i) == 1 && i[0].MsgsOut == 3 })
	l.waitFor(t, rpcz.SideServer, svc2Count, func(i []rpcz.Info) bool { return len(i) == 1 && i[0].MsgsIn == 3 })
	l.clock.Advance(10 * time.Minute)
	got := l.waitFor(t, rpcz.SideClient, svc2Count, func(i []rpcz.Info) bool { return len(i) == 1 })
	require.Equal(t, 10*time.Minute, got[0].Stalled)
}

func TestPageShowsHandlerName(t *testing.T) {
	tr := rpcz.New(nil)
	rec := httptest.NewRecorder()
	page.Handler(tr).ServeHTTP(rec, httptest.NewRequest("GET", "/debug/rpcz?method=/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs", nil))
	require.Equal(t, 200, rec.Code)
	require.Contains(t, rec.Body.String(), "_ContentAddressableStorage_FindMissingBlobs_Handler")
	require.Contains(t, rec.Body.String(), "/debug/pprof/goroutine?debug=2")
}

func TestConcurrentTrackAndRead(t *testing.T) {
	tr := rpcz.New(nil)
	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(tr))
	handler := tr.StatsHandler()

	stop := make(chan struct{})
	var readers sync.WaitGroup
	readers.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				tr.Snapshot()
				_, _ = reg.Gather()
			}
		}
	})

	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for range 500 {
				ctx := handler.TagRPC(context.Background(), &stats.RPCTagInfo{FullMethodName: "/a.B/C"})
				handler.HandleRPC(ctx, &stats.Begin{})
				rpcz.SetPhase(ctx, "p")
				handler.HandleRPC(ctx, &stats.End{})
			}
		})
	}
	wg.Wait()
	close(stop)
	readers.Wait()
	require.Empty(t, tr.Snapshot())
}

func BenchmarkTrackUnary(b *testing.B) {
	handler := rpcz.New(nil).StatsHandler()
	info := &stats.RPCTagInfo{FullMethodName: "/a.B/C"}
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			ctx := handler.TagRPC(context.Background(), info)
			handler.HandleRPC(ctx, &stats.Begin{})
			handler.HandleRPC(ctx, &stats.End{})
		}
	})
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
				rpcz.SetPhase(ctx, "bench")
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
		{"rpcz", func() []grpc.ServerOption { return rpcz.New(nil).ServerOptions() }, false, false},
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
				dialOpts = append(dialOpts, grpc.WithStatsHandler(rpcz.New(nil).ClientStatsHandler()))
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

// End-to-end acceptance tests: server tracking, phases, client linkage, log
// mirroring and the page together.

func TestAcceptanceStuckUnaryRPCIsFoundWithItsLocation(t *testing.T) {
	tracker := rpcz.New(nil)
	childGate := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(childGate) }) }
	t.Cleanup(release)

	childAddr := serve(t, tracker, &grpc.ServiceDesc{
		ServiceName: "test.Child",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{unaryMethod("Wait", func(ctx context.Context) error {
			select {
			case <-childGate:
			case <-ctx.Done():
			}
			return nil
		})},
	})
	childConn, err := grpc.NewClient(childAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(tracker.ClientStatsHandler()))
	require.NoError(t, err)
	t.Cleanup(func() { childConn.Close() })

	const parentMethod = "/test.Parent/Stuck"
	const childMethod = "/test.Child/Wait"
	parentAddr := serve(t, tracker, &grpc.ServiceDesc{
		ServiceName: "test.Parent",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{unaryMethod("Stuck", func(ctx context.Context) error {
			log.CtxInfof(ctx, "about to block")
			rpcz.SetPhase(ctx, "test: waiting on gate")
			return childConn.Invoke(ctx, childMethod, &pspb.PingRequest{}, &pspb.PingResponse{})
		})},
	})
	parentConn, err := grpc.NewClient(parentAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { parentConn.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), pollTimeout)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- parentConn.Invoke(ctx, parentMethod, &pspb.PingRequest{}, &pspb.PingResponse{})
	}()

	require.Eventually(t, func() bool {
		for _, in := range tracker.Snapshot() {
			if in.Side == rpcz.SideClient && in.Method == childMethod {
				return true
			}
		}
		return false
	}, pollTimeout, pollTick)

	rec := httptest.NewRecorder()
	page.Handler(tracker).ServeHTTP(rec, httptest.NewRequest("GET", "/debug/rpcz?method="+parentMethod, nil))
	require.Equal(t, 200, rec.Code)
	body := rec.Body.String()
	require.Contains(t, body, "test: waiting on gate")
	require.Contains(t, body, "about to block")
	require.Contains(t, body, childMethod+"</a> -&gt; "+childAddr)
	require.Contains(t, body, "/debug/pprof/goroutine?debug=2")

	release()
	require.NoError(t, <-done)
	require.Eventually(t, func() bool {
		for _, in := range tracker.Snapshot() {
			if in.Method == parentMethod {
				return false
			}
		}
		return true
	}, pollTimeout, pollTick)
}

func TestAcceptanceBlockedSendCountsAsStalled(t *testing.T) {
	s := startServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	s.openStream(t, ctx, "SendBlocked", sendBlockedMethod)

	s.waitFor(t, sendBlockedMethod, func(i []rpcz.Info) bool {
		return len(i) == 1 && i[0].Phase == rpcz.PhaseSending
	})
	s.clock.Advance(10 * time.Minute)

	require.Equal(t, 10*time.Minute, s.infos(sendBlockedMethod)[0].Stalled)
	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(s.tracker))
	require.Equal(t, 600.0, gaugeValues(t, reg)["buildbuddy_rpc_inflight_max_stalled_seconds/SendBlocked"])
}

// With a real clock, timestamps come from gRPC's events; a wrong event field
// would show up as a huge age.
func TestAcceptanceRealClockTimestamps(t *testing.T) {
	s := startServerWithTracker(t, rpcz.New(nil), nil)
	clientConn, err := grpc.NewClient(s.conn.Target(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(s.tracker.ClientStatsHandler()))
	require.NoError(t, err)
	t.Cleanup(func() { clientConn.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cs, err := clientConn.NewStream(ctx, &grpc.StreamDesc{StreamName: "OneThenBlock", ClientStreams: true, ServerStreams: true}, oneThenMethod)
	require.NoError(t, err)
	require.NoError(t, cs.SendMsg(&pspb.PingRequest{}))

	for _, side := range []rpcz.Side{rpcz.SideServer, rpcz.SideClient} {
		var in rpcz.Info
		require.Eventually(t, func() bool {
			for _, i := range s.infos(oneThenMethod) {
				if i.Side == side {
					in = i
					return i.MsgsIn+i.MsgsOut == 1
				}
			}
			return false
		}, pollTimeout, pollTick, side)
		require.GreaterOrEqual(t, in.Stalled, time.Duration(0), side)
		require.LessOrEqual(t, in.Stalled, in.Age, side)
		require.Less(t, in.Age, 30*time.Second, side)
	}
}

func TestAcceptanceStreamLogFields(t *testing.T) {
	enrich := grpc.ChainStreamInterceptor(func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
		return h(srv, &ctxStream{ServerStream: ss, ctx: log.EnrichContext(ss.Context(), "request_id", "stream-req-1")})
	})
	s := startServer(t, enrich)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	s.openStream(t, ctx, "Idle", idleMethod)
	s.waitFor(t, idleMethod, func(i []rpcz.Info) bool { return len(i) == 1 })

	rec := httptest.NewRecorder()
	page.Handler(s.tracker).ServeHTTP(rec, httptest.NewRequest("GET", "/debug/rpcz?method="+idleMethod, nil))
	require.Equal(t, 200, rec.Code)
	require.Contains(t, rec.Body.String(), "request_id=stream-req-1")
}

func TestAcceptanceIdleStreamIsNotStalledButWedgedStreamIs(t *testing.T) {
	s := startServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	a := s.openStream(t, ctx, "BackgroundRecv", bgRecvMethod)
	require.NoError(t, a.RecvMsg(&pspb.PingResponse{}))
	b := s.openStream(t, ctx, "OneThenBlock", oneThenMethod)
	require.NoError(t, b.SendMsg(&pspb.PingRequest{}))

	s.waitFor(t, bgRecvMethod, func(i []rpcz.Info) bool {
		return len(i) == 1 && i[0].MsgsOut == 1 && i[0].Phase == rpcz.PhaseWaitingOnClient
	})
	s.waitFor(t, oneThenMethod, func(i []rpcz.Info) bool {
		return len(i) == 1 && i[0].MsgsIn == 1 && i[0].Phase == rpcz.PhaseRunning
	})
	s.clock.Advance(10 * time.Minute)

	idle := s.infos(bgRecvMethod)[0]
	require.Equal(t, rpcz.PhaseWaitingOnClient, idle.Phase)
	require.Equal(t, time.Duration(0), idle.Stalled)
	require.Equal(t, 10*time.Minute, s.infos(oneThenMethod)[0].Stalled)

	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(s.tracker))
	v := gaugeValues(t, reg)
	require.Equal(t, 600.0, v["buildbuddy_rpc_inflight_max_stalled_seconds/OneThenBlock"])
	require.Equal(t, 0.0, v["buildbuddy_rpc_inflight_max_stalled_seconds/BackgroundRecv"])
}
