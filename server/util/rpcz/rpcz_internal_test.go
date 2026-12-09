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
	"github.com/rs/zerolog"
	zlog "github.com/rs/zerolog/log"
	"github.com/stretchr/testify/require"
)

func newTestRecord(clock clockwork.Clock) *Record {
	return &Record{tracker: New(clock)}
}

func TestLogRingOverflow(t *testing.T) {
	clock := clockwork.NewFakeClock()
	r := newTestRecord(clock)
	t0 := clock.Now()
	for i := 1; i <= 20; i++ {
		r.appendLog(zerolog.InfoLevel, fmt.Sprintf("line %d", i))
		clock.Advance(time.Second)
	}
	lines, dropped, first := r.logLines()
	require.Len(t, lines, 16)
	for i, l := range lines {
		require.Equal(t, fmt.Sprintf("line %d", i+5), l.Msg)
		require.Equal(t, "info", l.Level)
	}
	require.EqualValues(t, 4, dropped)
	require.True(t, t0.Equal(first))
	require.True(t, t0.Add(4*time.Second).Equal(lines[0].Time))
}

// The mirror hook is installed by TestMain.
func TestMirrorIgnoresFilteredLevelsAndMissingRecord(t *testing.T) {
	r := newTestRecord(nil)
	ctx := context.WithValue(context.Background(), recordKey{}, r)

	// The default logger level is above debug, so the hook never runs.
	log.CtxDebugf(ctx, "filtered")
	require.Nil(t, r.logs.Load())

	log.CtxInfof(ctx, "mirrored %d", 1)
	require.NotNil(t, r.logs.Load())

	// No record in ctx: nothing to mirror to, and no panic.
	log.CtxInfof(context.Background(), "no record")
}

func TestLogLineTruncated(t *testing.T) {
	r := newTestRecord(nil)
	r.appendLog(zerolog.InfoLevel, strings.Repeat("x", 5000))
	lines, _, _ := r.logLines()
	require.Len(t, lines, 1)
	require.Equal(t, strings.Repeat("x", maxLogBytes)+"...", lines[0].Msg)
}

func TestLogRingConcurrent(t *testing.T) {
	r := newTestRecord(nil)
	const writers, perWriter = 8, 500
	var wg sync.WaitGroup
	stop := make(chan struct{})
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			select {
			case <-stop:
				return
			default:
				r.info(time.Now())
			}
		}
	}()
	for range writers {
		wg.Go(func() {
			for i := range perWriter {
				r.appendLog(zerolog.InfoLevel, fmt.Sprint(i))
			}
		})
	}
	wg.Wait()
	close(stop)
	<-readerDone
	require.EqualValues(t, writers*perWriter, r.logs.Load().total.Load())
	lines, dropped, _ := r.logLines()
	require.Len(t, lines, logRingSize)
	require.EqualValues(t, writers*perWriter-logRingSize, dropped)
}

func BenchmarkCtxInfof(b *testing.B) {
	prev := zlog.Logger
	zlog.Logger = zerolog.New(io.Discard)
	b.Cleanup(func() { zlog.Logger = prev; log.SetCtxLogHook(mirrorLog) })

	withRecord := context.WithValue(context.Background(), recordKey{}, newTestRecord(nil))
	for _, tc := range []struct {
		name string
		hook log.CtxLogHook
		ctx  context.Context
	}{
		{"NoHook", nil, withRecord},
		{"HookNoRecord", mirrorLog, context.Background()},
		{"HookWithRecord", mirrorLog, withRecord},
	} {
		b.Run(tc.name, func(b *testing.B) {
			log.SetCtxLogHook(tc.hook)
			b.ReportAllocs()
			for b.Loop() {
				log.CtxInfof(tc.ctx, "step %d", 1)
			}
		})
	}
}
