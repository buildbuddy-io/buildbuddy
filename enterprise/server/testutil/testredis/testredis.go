package testredis

import (
	"context"
	"fmt"
	"net"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bazelbuild/rules_go/go/runfiles"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/redisutil"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testfs"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testport"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/go-redis/redis/v8"
	"github.com/stretchr/testify/require"
)

const (
	// DefaultShardCount is the default number of shards to use when creating a
	// sharded redis setup.
	DefaultShardCount = 3

	startupTimeout      = 10 * time.Second
	startupPingInterval = 5 * time.Millisecond
)

// set by x_defs in BUILD file
var redisBinRunfilePath string

type Handle struct {
	Target     string
	port       int
	socketPath string

	t      testing.TB
	cancel context.CancelFunc
	done   chan struct{}
}

func (h *Handle) start() {
	osArchKey := runtime.GOOS + "_" + runtime.GOARCH
	switch osArchKey {
	case "linux_amd64":
	case "linux_arm64":
	case "darwin_amd64":
	case "darwin_arm64":
	default:
		// Skip the test on unsupported platforms until we have binaries in place.
		log.Warningf("No redis binary found for platform %q. Tests are skipped.", osArchKey)
		h.t.SkipNow()
		return
	}

	redisBinPath, err := runfiles.Rlocation(redisBinRunfilePath)
	require.NoError(h.t, err, "redis binary not found in runfiles")

	ctx, cancel := context.WithCancel(context.Background())

	args := []string{}
	if h.port != 0 {
		args = append(args, "--port", strconv.Itoa(h.port))
	}
	if h.socketPath != "" {
		args = append(args, "--port", "0")
		args = append(args, "--unixsocket", h.socketPath)
		args = append(args, "--unixsocketperm", "700")
	}
	// Disable persistence, not useful for testing.
	args = append(args, "--save", "")
	// Set a precautionary limit, tests should not reach it...
	args = append(args, "--maxmemory", "1gb")
	// ... but do break things if we reach the limit.
	args = append(args, "--maxmemory-policy", "noeviction")
	cmd := exec.CommandContext(ctx, redisBinPath, args...)
	log.Infof("Starting redis server: %s", cmd)
	cmd.Stdout = &logWriter{}
	cmd.Stderr = &logWriter{}
	if err := cmd.Start(); err != nil {
		cancel()
		h.t.Fatalf("redis binary could not be started: %s", err)
	}
	done := make(chan struct{})
	h.cancel, h.done = cancel, done
	h.t.Cleanup(h.Shutdown)
	go func() {
		defer close(done)
		err := cmd.Wait()
		if ctx.Err() == nil {
			// Context was *not* cancelled, meaning the Redis process terminated
			// due to something other than calling Shutdown(). This is
			// unexpected; fail the test proactively.
			h.t.Errorf("redis process terminated unexpectedly: %v", err)
		}
	}()
}

// Restart restarts Redis.
// Blocks until Redis is reachable.
func (h *Handle) Restart() {
	h.Shutdown()
	h.start()
	h.waitUntilHealthy()
}

// Shutdown kills the Redis process and waits for the process to terminate.
func (h *Handle) Shutdown() {
	h.cancel()
	<-h.done
}

// Client returns a new client for the Redis server, which is closed when the
// test ends.
func (h *Handle) Client() redis.UniversalClient {
	c := redis.NewClient(redisutil.TargetToOptions(h.Target))
	h.t.Cleanup(func() { c.Close() })
	return c
}

func (h *Handle) KeyCount(pattern string) int {
	keys, err := h.Client().Keys(context.Background(), pattern).Result()
	require.NoError(h.t, err)
	return len(keys)
}

// Start spawns a Redis server for the given test and returns a handle to the running process.
func Start(t testing.TB) *Handle {
	h := startUnix(t)
	h.waitUntilHealthy()
	return h
}

func startUnix(t testing.TB) *Handle {
	// redis socket must be in /tmp, redis won't read socket files in arbitrary locations
	socketPath := testfs.MakeSocket(t, "redis.sock")
	target := fmt.Sprintf("unix://%s", socketPath)

	handle := &Handle{
		Target:     target,
		socketPath: socketPath,
		t:          t,
	}
	handle.start()
	return handle
}

// StartTCP spawns a Redis server listening on a TCP port.
// Most uses should prefer the Start function. This function should be used for cases where a unix socket is not
// acceptable (i.e. Ring client).
func StartTCP(t testing.TB) *Handle {
	h := startTCP(t)
	h.waitUntilHealthy()
	return h
}

func startTCP(t testing.TB) *Handle {
	port := testport.FindFree(t)
	target := fmt.Sprintf("localhost:%d", port)

	handle := &Handle{
		Target: target,
		port:   port,
		t:      t,
	}
	handle.start()
	return handle
}

type RingHandle struct {
	Shards []*Handle
}

// StartSharded starts a ring of redis servers with the given number of shards.
// Set the shard count to 0 to use a reasonable default.
func StartSharded(t testing.TB, count int) *RingHandle {
	return startSharded(t, count, startUnix)
}

// StartShardedTCP starts a ring of redis servers with the given number of
// shards, using TCP addresses.
// Set the shard count to 0 to use a reasonable default.
func StartShardedTCP(t testing.TB, count int) *RingHandle {
	return startSharded(t, count, startTCP)
}

func startSharded(t testing.TB, count int, start func(testing.TB) *Handle) *RingHandle {
	if count <= 0 {
		count = DefaultShardCount
	}
	// Start all processes before waiting for readiness so the shards can
	// initialize in parallel without calling fatal assertions off the test goroutine.
	shards := make([]*Handle, 0, count)
	for range count {
		shards = append(shards, start(t))
	}
	for _, shard := range shards {
		shard.waitUntilHealthy()
	}
	return &RingHandle{Shards: shards}
}

// Addrs returns the ordered addresses of each shard. This can be used to
// construct a custom client in cases where the default options used in
// [RingHandle.Client] are not suitable.
func (h *RingHandle) Addrs() []string {
	out := make([]string, 0, len(h.Shards))
	for _, shard := range h.Shards {
		out = append(out, shard.Target)
	}
	return out
}

func (h *RingHandle) Client() redis.UniversalClient {
	addrs := make(map[string]string)
	for i, shard := range h.Shards {
		var addr string
		if shard.socketPath != "" {
			addr = shard.socketPath
		} else {
			addr = fmt.Sprintf("localhost:%d", shard.port)
		}
		addrs[fmt.Sprintf("shard%d", i)] = addr
	}
	ringOptions := &redis.RingOptions{
		Addrs: addrs,
	}
	if h.Shards[0].socketPath != "" {
		// The default ring client dialer only allows TCP addresses for some
		// reason. Use a custom dialer for sockets.
		ringOptions.Dialer = func(ctx context.Context, _, addr string) (net.Conn, error) {
			return net.Dial("unix", addr)
		}
	}
	return redis.NewRing(ringOptions)
}

func (h *Handle) waitUntilHealthy() {
	start := time.Now()
	ctx := context.Background()
	r := redis.NewClient(redisutil.TargetToOptions(h.Target))
	defer r.Close()
	for {
		err := r.Ping(ctx).Err()
		if err == nil {
			return
		}
		if time.Since(start) > startupTimeout {
			h.t.Fatalf("redis health check still failing after %s: %s", startupTimeout, err)
		}
		select {
		case <-h.done:
			h.t.Fatal("redis process exited before it became healthy")
		case <-time.After(startupPingInterval):
		}
	}
}

type logWriter struct{}

func (w *logWriter) Write(b []byte) (int, error) {
	lines := strings.SplitSeq(string(b), "\n")
	for line := range lines {
		if line == "" {
			continue
		}
		log.Infof("[redis server] %s", line)
	}
	return len(b), nil
}

// CommandCounter counts Redis commands matching a command name.
//
// Example usage:
//
//	counter := testredis.NewCommandCounter("ZRANGE")
//	rdb.AddHook(counter)
//	rdb.ZRange(/* ... */)
//	counter.Count() // returns 1
type CommandCounter struct {
	name  string
	count atomic.Int64
}

// NewCommandCounter returns a Redis hook that counts commands matching name.
func NewCommandCounter(name string) *CommandCounter {
	return &CommandCounter{name: strings.ToLower(name)}
}

// Count returns the number of matching Redis commands observed.
func (c *CommandCounter) Count() int64 {
	return c.count.Load()
}

func (c *CommandCounter) countCommand(cmd redis.Cmder) {
	if cmd.Name() != c.name {
		return
	}
	c.count.Add(1)
}

func (c *CommandCounter) BeforeProcess(ctx context.Context, cmd redis.Cmder) (context.Context, error) {
	return ctx, nil
}
func (c *CommandCounter) AfterProcess(ctx context.Context, cmd redis.Cmder) error {
	c.countCommand(cmd)
	return nil
}
func (c *CommandCounter) BeforeProcessPipeline(ctx context.Context, cmds []redis.Cmder) (context.Context, error) {
	return ctx, nil
}
func (c *CommandCounter) AfterProcessPipeline(ctx context.Context, cmds []redis.Cmder) error {
	for _, cmd := range cmds {
		c.countCommand(cmd)
	}
	return nil
}

// Hook is a Redis hook built from funcs, so that a test only needs to write
// the ones it cares about. Hook methods whose func is nil do nothing.
//
// Example usage:
//
//	rdb.AddHook(testredis.Hook{
//		AfterProcessPipelineFunc: func(ctx context.Context, cmds []redis.Cmder) error {
//			for _, cmd := range cmds {
//				cmd.SetErr(errors.New("redis shard is down"))
//			}
//			return nil
//		},
//	})
type Hook struct {
	// BeforeProcessFunc is called before a command that is sent on its own.
	// Returning an error fails the command without sending it.
	BeforeProcessFunc func(ctx context.Context, cmd redis.Cmder) (context.Context, error)
	// AfterProcessFunc is called after Redis processes a command that was sent
	// on its own. Returning an error fails the command with that error.
	AfterProcessFunc func(ctx context.Context, cmd redis.Cmder) error
	// BeforeProcessPipelineFunc is called before the commands of a pipeline
	// are sent. Returning an error fails all of them without sending them.
	BeforeProcessPipelineFunc func(ctx context.Context, cmds []redis.Cmder) (context.Context, error)
	// AfterProcessPipelineFunc is called after Redis processes the commands of
	// a pipeline. Returning an error fails all of them with that error. To
	// fail only some, call SetErr on those commands instead.
	AfterProcessPipelineFunc func(ctx context.Context, cmds []redis.Cmder) error
}

func (h Hook) BeforeProcess(ctx context.Context, cmd redis.Cmder) (context.Context, error) {
	if h.BeforeProcessFunc == nil {
		return ctx, nil
	}
	return h.BeforeProcessFunc(ctx, cmd)
}
func (h Hook) AfterProcess(ctx context.Context, cmd redis.Cmder) error {
	if h.AfterProcessFunc == nil {
		return nil
	}
	return h.AfterProcessFunc(ctx, cmd)
}
func (h Hook) BeforeProcessPipeline(ctx context.Context, cmds []redis.Cmder) (context.Context, error) {
	if h.BeforeProcessPipelineFunc == nil {
		return ctx, nil
	}
	return h.BeforeProcessPipelineFunc(ctx, cmds)
}
func (h Hook) AfterProcessPipeline(ctx context.Context, cmds []redis.Cmder) error {
	if h.AfterProcessPipelineFunc == nil {
		return nil
	}
	return h.AfterProcessPipelineFunc(ctx, cmds)
}
