package rpcz

import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/jonboulle/clockwork"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/rs/zerolog"
	zlog "github.com/rs/zerolog/log"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
)

func newTestRecord(clock clockwork.Clock) *Record {
	return &Record{tracker: New(clock)}
}

func appendLog(r *Record, level zerolog.Level, msg string) {
	mirrorLog(context.WithValue(context.Background(), recordKey{}, r), level, msg)
}

func endRPC(h stats.Handler, method string, err error) {
	ctx := h.TagRPC(context.Background(), &stats.RPCTagInfo{FullMethodName: method})
	h.HandleRPC(ctx, &stats.Begin{})
	h.HandleRPC(ctx, &stats.End{Error: err})
}

func TestSeenSkipsUnimplementedMethods(t *testing.T) {
	tr := New(clockwork.NewFakeClock())
	h := tr.StatsHandler()
	endRPC(h, "/a.B/Real", status.Error(codes.NotFound, "not found"))
	endRPC(h, "/a.B/MadeUp", status.Error(codes.Unimplemented, "unknown method"))

	require.Equal(t, map[methodKey]struct{}{{SideServer, "/a.B/Real"}: {}}, *tr.seen.Load())
}

func TestSeenIsCapped(t *testing.T) {
	tr := New(clockwork.NewFakeClock())
	h := tr.StatsHandler()
	for i := range maxSeen + 10 {
		endRPC(h, fmt.Sprintf("/a.B/M%d", i), nil)
	}
	require.Len(t, *tr.seen.Load(), maxSeen)

	// Active RPCs of methods past the cap are still summarized.
	ctx := h.TagRPC(context.Background(), &stats.RPCTagInfo{FullMethodName: "/a.B/Late"})
	h.HandleRPC(ctx, &stats.Begin{})
	require.Equal(t, 1, tr.summarize()[methodKey{SideServer, "/a.B/Late"}].Active)
}

func TestHistoryKeepsFirstAndLast(t *testing.T) {
	var h history[int]
	for i := range 3 {
		h.push(i)
	}
	items, total := h.snapshot()
	require.Equal(t, []int{0, 1, 2}, items)
	require.EqualValues(t, 3, total)

	for i := 3; i < 40; i++ {
		h.push(i)
	}
	items, total = h.snapshot()
	want := []int{0, 1}
	for i := 24; i < 40; i++ {
		want = append(want, i)
	}
	require.Equal(t, want, items)
	require.EqualValues(t, 40, total)
}

// The mirror hook is installed by TestMain.
func TestMirrorIgnoresFilteredLevelsAndMissingRecord(t *testing.T) {
	prev := zlog.Logger
	zlog.Logger = zerolog.New(io.Discard).Level(zerolog.InfoLevel)
	t.Cleanup(func() { zlog.Logger = prev })
	r := newTestRecord(nil)
	ctx := context.WithValue(context.Background(), recordKey{}, r)

	// Debug is below the logger's level, so the hook never runs.
	log.CtxDebugf(ctx, "filtered")
	require.Nil(t, r.logs.Load())

	log.CtxInfof(ctx, "mirrored %d", 1)
	require.NotNil(t, r.logs.Load())

	// No record in ctx: nothing to mirror to, and no panic.
	log.CtxInfof(context.Background(), "no record")
}

func TestLogLineTruncated(t *testing.T) {
	r := newTestRecord(nil)
	appendLog(r, zerolog.InfoLevel, strings.Repeat("x", 5000))
	lines, _ := r.logs.Load().snapshot()
	require.Len(t, lines, 1)
	require.Equal(t, strings.Repeat("x", maxLogBytes)+"...", lines[0].Msg)
}

func TestHistoryConcurrent(t *testing.T) {
	var h history[int]
	const writers, perWriter = 8, 500
	stop := make(chan struct{})
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			select {
			case <-stop:
				return
			default:
				h.snapshot()
			}
		}
	}()
	var wg sync.WaitGroup
	for range writers {
		wg.Go(func() {
			for i := range perWriter {
				h.push(i)
			}
		})
	}
	wg.Wait()
	close(stop)
	<-readerDone
	items, total := h.snapshot()
	require.Len(t, items, HistoryFirst+HistoryLast)
	require.EqualValues(t, writers*perWriter, total)
}

func BenchmarkCtxInfof(b *testing.B) {
	prev := zlog.Logger
	zlog.Logger = zerolog.New(io.Discard)
	b.Cleanup(func() { zlog.Logger = prev; log.SetCtxLogHook(mirrorLog) })

	withRecord := context.WithValue(context.Background(), recordKey{}, newTestRecord(nil))
	for _, tc := range []struct {
		name  string
		hook  log.CtxLogHook
		ctx   context.Context
		level zerolog.Level
	}{
		{"NoHook", nil, withRecord, zerolog.InfoLevel},
		{"HookNoRecord", mirrorLog, context.Background(), zerolog.InfoLevel},
		{"HookWithRecord", mirrorLog, withRecord, zerolog.InfoLevel},
		{"FilteredNoHook", nil, withRecord, zerolog.WarnLevel},
		{"FilteredHookWithRecord", mirrorLog, withRecord, zerolog.WarnLevel},
	} {
		b.Run(tc.name, func(b *testing.B) {
			zlog.Logger = zerolog.New(io.Discard).Level(tc.level)
			log.SetCtxLogHook(tc.hook)
			b.ReportAllocs()
			for b.Loop() {
				log.CtxInfof(tc.ctx, "step %d", 1)
			}
		})
	}
}

// trackRecords starts n server RPCs of method, appending a log line to those
// for which withLogs returns true.
func trackRecords(tr *Tracker, method string, n int, withLogs func(i int) bool) {
	h := tr.StatsHandler()
	for i := range n {
		ctx := h.TagRPC(context.Background(), &stats.RPCTagInfo{FullMethodName: method})
		h.HandleRPC(ctx, &stats.Begin{})
		if withLogs(i) {
			appendLog(FromContext(ctx), zerolog.InfoLevel, "line")
		}
	}
}

func TestCollectWithPopulatedLogRings(t *testing.T) {
	clock := clockwork.NewFakeClock()
	tr := New(clock)
	trackRecords(tr, "/a.B/C", 3, func(int) bool { return true })
	clock.Advance(time.Minute)

	require.NoError(t, testutil.CollectAndCompare(tr, strings.NewReader(`
# HELP buildbuddy_rpc_inflight Number of in-flight RPCs.
# TYPE buildbuddy_rpc_inflight gauge
buildbuddy_rpc_inflight{grpc_method="C",grpc_service="a.B",side="server"} 3
# HELP buildbuddy_rpc_inflight_max_stalled_seconds Longest time since any in-flight RPC made progress. Streams blocked waiting on the client are not stalled.
# TYPE buildbuddy_rpc_inflight_max_stalled_seconds gauge
buildbuddy_rpc_inflight_max_stalled_seconds{grpc_method="C",grpc_service="a.B",side="server"} 60
`)))
}

func BenchmarkCollect(b *testing.B) {
	// 4000 in-flight RPCs, 1% with log rings.
	tr := New(nil)
	trackRecords(tr, "/a.B/C", 4000, func(i int) bool { return i%100 == 0 })
	b.Run("summarizeActive", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			tr.summarizeActive()
		}
	})
}
