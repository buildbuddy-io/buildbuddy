package tracker_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcz/tracker"
	"github.com/jonboulle/clockwork"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	tracker.MirrorLogs()
	os.Exit(m.Run())
}

// begin starts a server RPC of method at the clock's time.
func begin(tr *tracker.Tracker, method string) (context.Context, *tracker.Record) {
	ctx, r := tr.NewRecord(context.Background(), method, tracker.SideServer)
	r.Begin(time.Now())
	return ctx, r
}

// onlyInfo returns the only tracked RPC, with history times stripped of their
// monotonic clock reading so they compare equal to expected times.
func onlyInfo(t *testing.T, tr *tracker.Tracker) tracker.Info {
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

func TestListedFromBeginUntilEnd(t *testing.T) {
	clock := clockwork.NewFakeClock()
	tr := tracker.New(clock)
	ctx, cancel := context.WithDeadline(context.Background(), clock.Now().Add(time.Minute))
	defer cancel()
	_, r := tr.NewRecord(ctx, "/a.B/C", tracker.SideServer)
	r.SetPeer(&net.TCPAddr{IP: net.IPv4(10, 0, 0, 1), Port: 80})
	require.Empty(t, tr.Snapshot())

	r.Begin(time.Now())
	clock.Advance(time.Second)
	in := onlyInfo(t, tr)
	require.Equal(t, "/a.B/C", in.Method)
	require.Equal(t, tracker.SideServer, in.Side)
	require.Equal(t, "10.0.0.1:80", in.Peer)
	require.Equal(t, time.Second, in.Age)
	require.Equal(t, 59*time.Second, in.DeadlineIn)
	require.Equal(t, tracker.PhaseRunning, in.Phase)

	r.End(true)
	require.Empty(t, tr.Snapshot())
}

func TestClientRecordLinkedToParent(t *testing.T) {
	tr := tracker.New(clockwork.NewFakeClock())
	parentCtx, parent := begin(tr, "/a.B/Parent")
	childCtx, child := tr.NewRecord(parentCtx, "/a.B/Child", tracker.SideClient)
	child.Begin(time.Now())
	_, orphan := tr.NewRecord(context.Background(), "/a.B/Orphan", tracker.SideClient)
	orphan.Begin(time.Now())

	parentIDs := map[string]uint64{}
	var parentID uint64
	for _, in := range tr.Snapshot() {
		parentIDs[in.Method] = in.ParentID
		if in.Method == "/a.B/Parent" {
			parentID = in.ID
		}
	}
	require.Equal(t, map[string]uint64{"/a.B/Parent": 0, "/a.B/Child": parentID, "/a.B/Orphan": 0}, parentIDs)
	require.Same(t, child, tracker.FromContext(childCtx))
	require.Same(t, parent, tracker.FromContext(parentCtx))
}

func TestSetPhase(t *testing.T) {
	clock := clockwork.NewFakeClock()
	tr := tracker.New(clock)
	ctx, _ := begin(tr, "/a.B/C")

	clock.Advance(5 * time.Minute)
	tracker.SetPhase(ctx, "x")
	in := tr.Snapshot()[0]
	require.Equal(t, "x", in.Phase)
	require.Equal(t, time.Duration(0), in.PhaseAge)
	require.Equal(t, time.Duration(0), in.Stalled)
	require.Equal(t, 5*time.Minute, in.Age)
	clock.Advance(time.Minute)
	require.Equal(t, time.Minute, tr.Snapshot()[0].Stalled)

	// No record in ctx: must not panic.
	tracker.SetPhase(context.Background(), "y")
}

func TestWaitingOnPeerIsNotStalled(t *testing.T) {
	clock := clockwork.NewFakeClock()
	tr := tracker.New(clock)
	ctx, r := begin(tr, "/a.B/C")
	tracker.SetPhase(ctx, "streaming")
	clock.Advance(time.Minute)

	r.StartRecv()
	in := tr.Snapshot()[0]
	require.Equal(t, tracker.PhaseWaitingOnClient, in.Phase)
	require.Equal(t, "streaming", in.HandlerPhase)
	require.Equal(t, time.Duration(0), in.Stalled)

	// A send blocked on flow control is stalled, even with a receive waiting.
	r.StartSend()
	in = tr.Snapshot()[0]
	require.Equal(t, tracker.PhaseSending, in.Phase)
	require.Equal(t, time.Minute, in.Stalled)

	r.EndSend()
	r.EndRecv()
	in = tr.Snapshot()[0]
	require.Equal(t, "streaming", in.Phase)
	require.Equal(t, time.Minute, in.Stalled)
}

func TestFieldsUpdatedByMirroredLogs(t *testing.T) {
	tr := tracker.New(clockwork.NewFakeClock())
	ctx, r := begin(tr, "/a.B/C")
	ctx = log.EnrichContext(ctx, "request_id", "req-1")
	r.SetFields(log.ContextFields(ctx))
	require.Equal(t, map[string]string{"request_id": "req-1"}, fieldMap(onlyInfo(t, tr).Fields))

	// Added by the handler after the fields were set.
	log.CtxInfo(log.EnrichContext(ctx, "late", "v"), "hello")
	require.Equal(t, map[string]string{"request_id": "req-1", "late": "v"}, fieldMap(onlyInfo(t, tr).Fields))
}

func fieldMap(f *log.Fields) map[string]string {
	m := map[string]string{}
	f.Range(func(k, v string) { m[k] = v })
	return m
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
	clock := clockwork.NewFakeClock()
	tr := tracker.New(clock)
	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(tr))
	_, waiting := begin(tr, "/a.B/Waiting")
	waiting.StartRecv()
	_, stuck := begin(tr, "/a.B/Stuck")
	clock.Advance(10 * time.Minute)

	v := gaugeValues(t, reg)
	require.Equal(t, 600.0, v["buildbuddy_rpc_inflight_max_stalled_seconds/Stuck"])
	require.Equal(t, 0.0, v["buildbuddy_rpc_inflight_max_stalled_seconds/Waiting"])
	require.Equal(t, 1.0, v["buildbuddy_rpc_inflight/Stuck"])
	require.Equal(t, 1.0, v["buildbuddy_rpc_inflight/Waiting"])

	// Ending an RPC leaves 0-valued series for its method.
	stuck.End(true)
	v = gaugeValues(t, reg)
	require.Equal(t, 0.0, v["buildbuddy_rpc_inflight/Stuck"])
	require.Equal(t, 0.0, v["buildbuddy_rpc_inflight_max_stalled_seconds/Stuck"])
}

func TestGaugesSkipInvalidUTF8Methods(t *testing.T) {
	tr := tracker.New(clockwork.NewFakeClock())
	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(tr))
	begin(tr, "/a.B/Good")
	begin(tr, "/a.B/Bad\xff")

	v := gaugeValues(t, reg)
	require.Equal(t, 1.0, v["buildbuddy_rpc_inflight/Good"])
	require.Len(t, v, 2)
}

func TestUnknownMethodsNotRemembered(t *testing.T) {
	tr := tracker.New(clockwork.NewFakeClock())
	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(tr))
	_, known := begin(tr, "/a.B/Known")
	known.End(true)
	_, unknown := begin(tr, "/a.B/MadeUp")
	unknown.End(false)

	v := gaugeValues(t, reg)
	require.Equal(t, map[string]float64{
		"buildbuddy_rpc_inflight/Known":                     0,
		"buildbuddy_rpc_inflight_max_stalled_seconds/Known": 0,
	}, v)
}

func TestHistories(t *testing.T) {
	clock := clockwork.NewFakeClock()
	tr := tracker.New(clock)
	ctx, r := begin(tr, "/a.B/C")
	t0 := clock.Now().Round(0)
	clock.Advance(time.Second)
	r.Received(time.Now(), 10)
	clock.Advance(time.Second)
	tracker.SetPhase(ctx, "working")
	clock.Advance(time.Second)
	log.CtxInfo(ctx, "hello")
	clock.Advance(time.Second)
	r.Sent(time.Now(), 20)

	in := onlyInfo(t, tr)
	require.Equal(t, []tracker.Message{
		{Time: t0.Add(1 * time.Second), Size: 10},
		{Time: t0.Add(4 * time.Second), Sent: true, Size: 20},
	}, in.Messages)
	require.EqualValues(t, 1, in.MsgsIn)
	require.EqualValues(t, 1, in.MsgsOut)
	require.Equal(t, []tracker.PhaseChange{{Time: t0.Add(2 * time.Second), Phase: "working"}}, in.PhaseChanges)
	require.EqualValues(t, 1, in.TotalPhaseChanges)
	require.Equal(t, []tracker.LogLine{{Time: t0.Add(3 * time.Second), Level: "info", Msg: "hello"}}, in.Logs)
	require.EqualValues(t, 1, in.TotalLogs)
}

func TestKeepsFirstAndLastMessages(t *testing.T) {
	clock := clockwork.NewFakeClock()
	tr := tracker.New(clock)
	_, r := begin(tr, "/a.B/C")
	t0 := clock.Now().Round(0)
	for i := 1; i <= 23; i++ {
		clock.Advance(time.Second)
		r.Received(time.Now(), i)
	}

	var want []tracker.Message
	for _, i := range []int{1, 2, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23} {
		want = append(want, tracker.Message{Time: t0.Add(time.Duration(i) * time.Second), Size: i})
	}
	in := onlyInfo(t, tr)
	require.Equal(t, want, in.Messages)
	require.EqualValues(t, 23, in.MsgsIn)
	require.EqualValues(t, 23, in.TotalMessages)
}

func TestKeepsFirstAndLastPhaseChanges(t *testing.T) {
	clock := clockwork.NewFakeClock()
	tr := tracker.New(clock)
	ctx, _ := begin(tr, "/a.B/C")
	t0 := clock.Now().Round(0)
	var want []tracker.PhaseChange
	for i := range 20 {
		clock.Advance(time.Second)
		phase := fmt.Sprintf("phase %d", i)
		tracker.SetPhase(ctx, phase)
		if i < 2 || i >= 4 {
			want = append(want, tracker.PhaseChange{Time: t0.Add(time.Duration(i+1) * time.Second), Phase: phase})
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
	tr := tracker.New(nil)
	_, r := begin(tr, "/a.B/C")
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
					r.Sent(time.Now(), 2)
				} else {
					r.Received(time.Now(), 1)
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
	require.Len(t, in.Messages, tracker.HistoryFirst+tracker.HistoryLast)
	for _, m := range in.Messages {
		require.Equal(t, map[bool]int{false: 1, true: 2}[m.Sent], m.Size)
	}
}

func TestConcurrentTrackAndRead(t *testing.T) {
	tr := tracker.New(nil)
	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(tr))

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
				ctx, r := begin(tr, "/a.B/C")
				tracker.SetPhase(ctx, "p")
				r.End(true)
			}
		})
	}
	wg.Wait()
	close(stop)
	readers.Wait()
	require.Empty(t, tr.Snapshot())
}

func BenchmarkTrackUnary(b *testing.B) {
	tr := tracker.New(nil)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, r := tr.NewRecord(context.Background(), "/a.B/C", tracker.SideServer)
			r.Begin(time.Now())
			r.End(true)
		}
	})
}
