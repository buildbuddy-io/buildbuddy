package log_test

import (
	"bytes"
	"context"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/stretchr/testify/assert"

	zl "github.com/rs/zerolog"
	zllog "github.com/rs/zerolog/log"
)

func TestConfigureLevel(t *testing.T) {
	flags.Set(t, "app.enable_structured_logging", false)
	flags.Set(t, "app.log_include_short_file_name", false)
	flags.Set(t, "app.log_enable_gcp_logging_format", false)
	flags.Set(t, "app.log_error_stack_traces", false)

	flags.Set(t, "app.log_level", "trace")
	log.Configure()
	assert.Equal(t, zl.TraceLevel, zllog.Logger.GetLevel())

	flags.Set(t, "app.log_level", "debug")
	log.Configure()
	assert.Equal(t, zl.DebugLevel, zllog.Logger.GetLevel())

	flags.Set(t, "app.log_level", "info")
	log.Configure()
	assert.Equal(t, zl.InfoLevel, zllog.Logger.GetLevel())

	flags.Set(t, "app.log_level", "warn")
	log.Configure()
	assert.Equal(t, zl.WarnLevel, zllog.Logger.GetLevel())

	flags.Set(t, "app.log_level", "error")
	log.Configure()
	assert.Equal(t, zl.ErrorLevel, zllog.Logger.GetLevel())

	flags.Set(t, "app.log_level", "fatal")
	log.Configure()
	assert.Equal(t, zl.FatalLevel, zllog.Logger.GetLevel())

	flags.Set(t, "app.log_level", "panic")
	log.Configure()
	assert.Equal(t, zl.PanicLevel, zllog.Logger.GetLevel())
}

func TestConfigureDisableStructuredLogging(t *testing.T) {
	flags.Set(t, "app.enable_structured_logging", false)
	log.Configure()
	// Check that Configure left these vars untouched
	assert.Equal(t, zl.LevelFieldName, "level")
	assert.Equal(t, zl.TimestampFieldName, "time")
}

func TestConfigureEnableStructuredLogging(t *testing.T) {
	flags.Set(t, "app.enable_structured_logging", true)
	log.Configure()
	// Check that Configure changed these vars to conform with GCP logging.
	assert.Equal(t, zl.LevelFieldName, "severity")
	assert.Equal(t, zl.TimestampFieldName, "timestamp")
}

type hookedLine struct {
	level zl.Level
	msg   string
}

func TestCtxLogHookDoesNotChangeOutput(t *testing.T) {
	var buf bytes.Buffer
	prev := zllog.Logger
	zllog.Logger = zl.New(&buf).Level(zl.InfoLevel)
	t.Cleanup(func() { zllog.Logger = prev })
	t.Cleanup(func() { log.SetCtxLogHook(nil) })

	ctx := log.EnrichContext(context.Background(), "k", "v")
	long := strings.Repeat("y", 5000)
	sub := log.NamedSubLogger("sub")
	calls := map[string]func(){
		"CtxInfof":    func() { log.CtxInfof(ctx, "a %d %s", 1, "b") },
		"CtxInfo":     func() { log.CtxInfo(ctx, "plain") },
		"CtxWarningf": func() { log.CtxWarningf(ctx, "w %d", 2) },
		"CtxWarning":  func() { log.CtxWarning(ctx, "w") },
		"CtxErrorf":   func() { log.CtxErrorf(ctx, "e %q", long) },
		"CtxError":    func() { log.CtxError(ctx, "e") },
		"CtxDebugf":   func() { log.CtxDebugf(ctx, "filtered %d", 1) },
		"CtxDebug":    func() { log.CtxDebug(ctx, "filtered") },
		"LoggerInfof": func() { sub.CtxInfof(ctx, "l %d", 3) },
		"LoggerWarn":  func() { sub.CtxWarningf(ctx, "l %d", 4) },
		"LoggerErr":   func() { sub.CtxErrorf(ctx, "l %d", 5) },
		"LoggerDebug": func() { sub.CtxDebugf(ctx, "filtered") },
	}
	capture := func(fn func()) string {
		buf.Reset()
		fn()
		return buf.String()
	}

	var hooked []hookedLine
	for name, fn := range calls {
		log.SetCtxLogHook(nil)
		want := capture(fn)
		log.SetCtxLogHook(func(_ context.Context, level zl.Level, msg string) {
			hooked = append(hooked, hookedLine{level, msg})
		})
		hooked = nil
		got := capture(fn)
		assert.Equal(t, want, got, name)
		if name == "CtxInfof" {
			// Other tests may have renamed the level field.
			assert.Equal(t, `{"`+zl.LevelFieldName+`":"info","k":"v","message":"a 1 b"}`+"\n", got)
		}
		// Lines filtered by level are neither written nor mirrored.
		if want == "" {
			assert.Empty(t, hooked, name)
		} else {
			assert.Len(t, hooked, 1, name)
		}
	}
}

func TestCtxLogHookReceivesFormattedMessage(t *testing.T) {
	var buf bytes.Buffer
	prev := zllog.Logger
	zllog.Logger = zl.New(&buf)
	t.Cleanup(func() { zllog.Logger = prev })
	var got []hookedLine
	log.SetCtxLogHook(func(_ context.Context, level zl.Level, msg string) {
		got = append(got, hookedLine{level, msg})
	})
	t.Cleanup(func() { log.SetCtxLogHook(nil) })

	log.CtxInfof(context.Background(), "step %d", 1)
	log.CtxWarning(context.Background(), "plain")
	assert.Equal(t, []hookedLine{{zl.InfoLevel, "step 1"}, {zl.WarnLevel, "plain"}}, got)
}

func TestCtxLogHookNotCalledForFilteredLevels(t *testing.T) {
	var buf bytes.Buffer
	prev := zllog.Logger
	zllog.Logger = zl.New(&buf).Level(zl.WarnLevel)
	t.Cleanup(func() { zllog.Logger = prev })
	calls := 0
	log.SetCtxLogHook(func(context.Context, zl.Level, string) { calls++ })
	t.Cleanup(func() { log.SetCtxLogHook(nil) })

	ctx := context.Background()
	log.CtxInfo(ctx, "filtered")
	log.CtxInfof(ctx, "filtered %d", 1)
	assert.Empty(t, buf.String())
	assert.Zero(t, calls)

	log.CtxWarning(ctx, "kept")
	assert.Equal(t, 1, calls)
}

func TestCtxLogHookSwappedConcurrentlyWithLogging(t *testing.T) {
	prev := zllog.Logger
	zllog.Logger = zl.New(io.Discard)
	t.Cleanup(func() { zllog.Logger = prev })
	t.Cleanup(func() { log.SetCtxLogHook(nil) })

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					log.CtxInfof(context.Background(), "x %d", 1)
				}
			}
		})
	}
	hook := func(context.Context, zl.Level, string) {}
	for i := range 1000 {
		if i%2 == 0 {
			log.SetCtxLogHook(hook)
		} else {
			log.SetCtxLogHook(nil)
		}
	}
	close(stop)
	wg.Wait()
}

func TestContextFields(t *testing.T) {
	var got []string
	record := func(k, v string) { got = append(got, k+"="+v) }

	log.ContextFields(context.Background()).Range(record)
	assert.Empty(t, got)

	ctx := log.EnrichContext(context.Background(), "a", "1")
	ctx = log.EnrichContext(ctx, "b", "2")
	log.ContextFields(ctx).Range(record)
	assert.Equal(t, []string{"b=2", "a=1"}, got)
}

func TestNilContext(t *testing.T) {
	prev := zllog.Logger
	zllog.Logger = zl.New(io.Discard)
	t.Cleanup(func() { zllog.Logger = prev })
	calls := 0
	log.SetCtxLogHook(func(context.Context, zl.Level, string) { calls++ })
	t.Cleanup(func() { log.SetCtxLogHook(nil) })

	var ctx context.Context
	log.CtxInfof(ctx, "x %d", 1)
	log.CtxWarning(ctx, "x")
	assert.Zero(t, calls)
	assert.Nil(t, log.ContextFields(ctx))
}
