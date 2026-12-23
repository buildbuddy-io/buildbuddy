package runner

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"path"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/commandutil"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/container"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/containers/bare"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/execution_experiments"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/executor/oomkiller"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/filecache"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/oom"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/workspace"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/tasksize"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/testregistry"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/oci"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/cachetools"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testauth"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testcache"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testfs"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testmetrics"
	"github.com/buildbuddy-io/buildbuddy/server/util/disk"
	"github.com/buildbuddy-io/buildbuddy/server/util/expflag"
	"github.com/buildbuddy-io/buildbuddy/server/util/platform"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/rexec"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"

	expb "github.com/buildbuddy-io/buildbuddy/proto/experiments"
	fcpb "github.com/buildbuddy-io/buildbuddy/proto/firecracker"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rnpb "github.com/buildbuddy-io/buildbuddy/proto/runner"
	scpb "github.com/buildbuddy-io/buildbuddy/proto/scheduler"
	wkpb "github.com/buildbuddy-io/buildbuddy/proto/worker"
)

const (
	unlimited = -1

	sysMemoryBytes = tasksize.DefaultMemEstimate * 10
	sysMilliCPU    = tasksize.DefaultCPUEstimate * 10

	recycleRunnerPropertyName = "recycle-runner"
)

var (
	// set by x_defs in BUILD file
	testworkerRunfilePath string
)

func defaultCfg() *RunnerPoolOptions {
	return &RunnerPoolOptions{
		PoolOptions:               &PoolOptions{},
		MaxRunnerCount:            *maxRunnerCount,
		MaxRunnerDiskSizeBytes:    *maxRunnerDiskSizeBytes,
		MaxRunnerMemoryUsageBytes: *maxRunnerMemoryUsageBytes,
	}
}

func noLimitsCfg() *RunnerPoolOptions {
	return &RunnerPoolOptions{
		PoolOptions:               &PoolOptions{},
		MaxRunnerCount:            unlimited,
		MaxRunnerDiskSizeBytes:    unlimited,
		MaxRunnerMemoryUsageBytes: unlimited,
	}
}

type fakeContainer struct {
	container.CommandContainer       // TODO: implement all methods
	CreateError                      error
	PauseError                       error
	UnpauseError                     error
	RemoveFunc                       func(context.Context)
	RemoveError                      error
	Removed                          chan struct{}
	Result                           *interfaces.CommandResult
	ExecFunc                         func(context.Context) *interfaces.CommandResult
	PauseFunc                        func() // Called when the container is paused, if set.
	Isolation                        string // Fake isolation type name
	ImageCached                      bool   // Return value for IsImageCached
	BlockPull                        bool   // PullImage blocks forever if true.
	PullError                        error  // Returned by PullImage, if set.
	FakeUnreclaimableHostMemoryBytes *int64
	Paused                           bool
	WritesHostWorkspace              bool // Return value for ExecutionWritesHostWorkspace
}

func NewFakeContainer() *fakeContainer {
	return &fakeContainer{
		Result:  &interfaces.CommandResult{},
		Removed: make(chan struct{}),
	}
}

func (c *fakeContainer) IsolationType() string {
	if c.Isolation == "" {
		return "bare"
	}
	return c.Isolation
}

func (c *fakeContainer) ExecutionWritesHostWorkspace() bool {
	return c.WritesHostWorkspace
}

func (c *fakeContainer) Run(ctx context.Context, cmd *repb.Command, workdir string, creds oci.Credentials) *interfaces.CommandResult {
	return c.Result
}

func (c *fakeContainer) IsImageCached(ctx context.Context) (bool, error) {
	return c.ImageCached, nil
}

func (c *fakeContainer) PullImage(ctx context.Context, creds oci.Credentials) error {
	if c.BlockPull {
		<-ctx.Done()
		return ctx.Err()
	}
	return c.PullError
}

func (c *fakeContainer) Create(ctx context.Context, workdir string) error {
	return c.CreateError
}

func (c *fakeContainer) Exec(ctx context.Context, cmd *repb.Command, stdio *interfaces.Stdio) *interfaces.CommandResult {
	if c.ExecFunc != nil {
		return c.ExecFunc(ctx)
	}
	return c.Result
}

func (c *fakeContainer) UnreclaimableHostMemoryBytes(ctx context.Context) (*int64, error) {
	return c.FakeUnreclaimableHostMemoryBytes, nil
}

func (c *fakeContainer) Remove(ctx context.Context) error {
	if c.RemoveFunc != nil {
		c.RemoveFunc(ctx)
	}
	close(c.Removed)
	return c.RemoveError
}

func (c *fakeContainer) Pause(ctx context.Context) error {
	if c.PauseError != nil {
		return c.PauseError
	}
	if c.Paused {
		return status.FailedPreconditionError("container is already paused")
	}
	if c.PauseFunc != nil {
		c.PauseFunc()
	}
	c.Paused = true
	return nil
}

func (c *fakeContainer) Unpause(ctx context.Context) error {
	if c.UnpauseError != nil {
		return c.UnpauseError
	}
	if !c.Paused {
		return status.FailedPreconditionError("container is not paused")
	}
	c.Paused = false
	return nil
}

// fakeFirecrackerContainer behaves like a bare container except it returns
// 0 mem / CPU resources, like Firecracker.
type fakeFirecrackerContainer struct {
	container.CommandContainer
}

func newFakeFirecrackerContainer() *fakeFirecrackerContainer {
	return &fakeFirecrackerContainer{CommandContainer: bare.NewBareCommandContainer(&bare.Opts{})}
}

func (*fakeFirecrackerContainer) UnreclaimableHostMemoryBytes(context.Context) (*int64, error) {
	return new(int64(0)), nil
}

type fakeOOMKiller struct {
	task oomkiller.KillableTask
}

func (k *fakeOOMKiller) Register(ctx context.Context, task oomkiller.KillableTask) func() {
	k.task = task
	return func() {
		if k.task == task {
			k.task = nil
		}
	}
}

type RunnerPoolOptions struct {
	*PoolOptions
	MaxRunnerCount                 int
	MaxTotalRunnerMemoryUsageBytes int64
	MaxRunnerDiskSizeBytes         int64
	MaxRunnerMemoryUsageBytes      int64
}

func newTask() *repb.ScheduledTask {
	task := &repb.ExecutionTask{
		Command: &repb.Command{
			Arguments: []string{"pwd"},
			Platform: &repb.Platform{
				Properties: []*repb.Platform_Property{
					{Name: recycleRunnerPropertyName, Value: "true"},
				},
			},
		},
	}
	return &repb.ScheduledTask{ExecutionTask: task}
}

func newWorkflowTask() *repb.ScheduledTask {
	t := newTask()
	plat := t.ExecutionTask.Command.Platform
	plat.Properties = append(plat.Properties, &repb.Platform_Property{
		Name: "workflow-id", Value: "WF123",
	})
	return t
}

func newTaskWithAffinityKey(key string) *repb.ScheduledTask {
	t := newTask()
	plat := t.ExecutionTask.Command.Platform
	plat.Properties = append(plat.Properties, &repb.Platform_Property{
		Name: platform.HostedBazelAffinityKeyPropertyName, Value: key,
	})
	return t
}

func newWorkspace(t *testing.T, env *testenv.TestEnv) *workspace.Workspace {
	tmpDir := testfs.MakeTempDir(t)
	ws, err := workspace.New(env, tmpDir, &workspace.Opts{})
	if err != nil {
		t.Fatal(err)
	}
	return ws
}

func newUUID(t *testing.T) string {
	id, err := uuid.NewRandom()
	if err != nil {
		t.Fatal(err)
	}
	return id.String()
}

func newTestEnv(t *testing.T) *real_environment.RealEnv {
	env := testenv.GetTestEnv(t)
	var userGroups []string
	for i := range 10 {
		userGroups = append(userGroups, fmt.Sprintf("US%d", i), fmt.Sprintf("GR%d", i))
	}
	env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers(userGroups...)))
	return env
}

func withAuthenticatedUser(t *testing.T, ctx context.Context, env *testenv.TestEnv, userID string) context.Context {
	auth := env.GetAuthenticator().(*testauth.TestAuthenticator)
	ctx, err := auth.WithAuthenticatedUser(ctx, userID)
	require.NoError(t, err)
	return ctx
}

func mustRun(t *testing.T, r *taskRunner) {
	res := r.Run(context.Background(), &repb.IOStats{})
	require.NoError(t, res.Error)
}

func newRunnerPool(t *testing.T, env *testenv.TestEnv, cfg *RunnerPoolOptions) *pool {
	flags.Set(t, "executor.runner_pool.max_runner_count", cfg.MaxRunnerCount)
	flags.Set(t, "executor.runner_pool.max_runner_disk_size_bytes", cfg.MaxRunnerDiskSizeBytes)
	flags.Set(t, "executor.runner_pool.max_runner_memory_usage_bytes", cfg.MaxRunnerMemoryUsageBytes)
	flags.Set(t, "executor.runner_pool.max_total_memory_usage_bytes", cfg.MaxTotalRunnerMemoryUsageBytes)
	if cfg.PoolOptions == nil {
		cfg.PoolOptions = &PoolOptions{}
	}
	cacheRoot := testfs.MakeTempDir(t)
	p, err := NewPool(env, cacheRoot, cfg.PoolOptions)
	require.NoError(t, err)
	require.NotNil(t, p)
	t.Cleanup(func() {
		// Always make sure we can cleanly shut down the pool at the end of each
		// test.
		err := p.Shutdown(env.GetServerContext())
		require.NoError(t, err)
	})
	return p
}

func get(ctx context.Context, p *pool, task *repb.ScheduledTask) (*taskRunner, error) {
	r, err := p.Get(ctx, task)
	if err != nil {
		return nil, err
	}
	return r.(*taskRunner), nil
}

func mustGet(t *testing.T, ctx context.Context, pool *pool, task *repb.ScheduledTask) *taskRunner {
	initialActiveCount := pool.ActiveRunnerCount()
	r, err := get(ctx, pool, task)
	require.NoError(t, err)
	require.Equal(t, initialActiveCount+1, pool.ActiveRunnerCount())
	mustRun(t, r)
	return r
}

func mustAdd(t *testing.T, ctx context.Context, pool *pool, r *taskRunner) {
	initialActiveCount := pool.ActiveRunnerCount()

	err := pool.Add(ctx, r)

	require.NoError(t, err)
	require.Equal(t, initialActiveCount-1, pool.ActiveRunnerCount(), "active runner count should decrease when adding back to pool")
}

func mustAddWithoutEviction(t *testing.T, ctx context.Context, pool *pool, r *taskRunner) {
	initialPausedCount := pool.PausedRunnerCount()
	initialCount := pool.RunnerCount()

	mustAdd(t, ctx, pool, r)

	require.Equal(
		t, initialPausedCount+1, pool.PausedRunnerCount(),
		"pooled runner count should increase by 1 after adding without eviction",
	)
	require.Equal(
		t, initialCount, pool.RunnerCount(),
		"total runner count (pooled + active) should stay the same after adding without eviction",
	)
}

func mustAddWithEviction(t *testing.T, ctx context.Context, pool *pool, r *taskRunner) {
	initialPausedCount := pool.PausedRunnerCount()
	initialCount := pool.RunnerCount()

	mustAdd(t, ctx, pool, r)

	require.Equal(
		t, initialPausedCount, pool.PausedRunnerCount(),
		"pooled runner count should stay the same after adding with eviction",
	)
	require.Equal(
		t, initialCount-1, pool.RunnerCount(),
		"total runner count (pooled + active) should decrease by 1 after adding with eviction",
	)
}

func mustGetPausedRunner(t *testing.T, ctx context.Context, pool *pool, task *repb.ScheduledTask) *taskRunner {
	initialPausedCount := pool.PausedRunnerCount()
	initialCount := pool.RunnerCount()
	r := mustGet(t, ctx, pool, task)
	require.Equal(t, initialPausedCount-1, pool.PausedRunnerCount())
	require.Equal(t, initialCount, pool.RunnerCount())
	return r
}

func mustGetNewRunner(t *testing.T, ctx context.Context, pool *pool, task *repb.ScheduledTask) *taskRunner {
	initialPausedCount := pool.PausedRunnerCount()
	initialCount := pool.RunnerCount()
	r := mustGet(t, ctx, pool, task)
	require.Equal(t, initialPausedCount, pool.PausedRunnerCount())
	require.Equal(t, initialCount+1, pool.RunnerCount())
	return r
}

func sleepRandMicros(max int64) {
	time.Sleep(time.Duration(rand.Int63n(max) * int64(time.Microsecond)))
}

func TestRunnerOOMKiller_KillDuringTaskExecution_ReturnsOOMError(t *testing.T) {
	env := newTestEnv(t)
	cfg := noLimitsCfg()
	ctx := withAuthenticatedUser(t, t.Context(), env, "US1")
	oomKiller := &fakeOOMKiller{}
	cfg.OOMKiller = oomKiller
	cfg.ContainerProvider = providerFunc(func(ctx context.Context, args *container.Init) (container.CommandContainer, error) {
		ctr := NewFakeContainer()
		ctr.FakeUnreclaimableHostMemoryBytes = new(int64(800))
		ctr.ExecFunc = func(ctx context.Context) *interfaces.CommandResult {
			state, err := oomKiller.task.State(ctx)
			require.NoError(t, err)
			oomKiller.task.Kill(ctx, oom.Error(oom.Details{
				EstimatedMemoryBytes: state.EstimatedMemoryBytes,
				ObservedMemoryBytes:  state.UsageStats.GetMemoryBytes(),
			}))
			<-ctx.Done()
			return &interfaces.CommandResult{
				ExitCode:   commandutil.KilledExitCode,
				Error:      ctx.Err(),
				UsageStats: &repb.UsageStats{MemoryBytes: 100},
			}
		}
		return ctr, nil
	})
	pool := newRunnerPool(t, env, cfg)
	task := newTask()
	task.ExecutionTask.ExecutionId = "execution-id"
	task.SchedulingMetadata = &scpb.SchedulingMetadata{
		TaskSize: &scpb.TaskSize{
			EstimatedMemoryBytes: 100,
		},
	}

	r, err := get(ctx, pool, task)
	require.NoError(t, err)
	defer func() {
		pool.TryRecycle(ctx, r, false /*=finishedCleanly*/)
		pool.Wait()
	}()

	res := r.Run(ctx, &repb.IOStats{})

	require.True(t, oom.IsError(res.Error))
	require.Equal(t, commandutil.NoExitCode, res.ExitCode)
	require.True(t, res.DoNotRecycle)
	require.Equal(t, int64(100), res.UsageStats.GetMemoryBytes())
	require.Equal(t, int64(0), res.UsageStats.GetPeakMemoryBytes())
	details, ok := oom.DetailsFromError(res.Error)
	require.True(t, ok)
	require.Equal(t, int64(100), details.EstimatedMemoryBytes)
	require.Equal(t, int64(800), details.ObservedMemoryBytes)
}

func TestRunnerPool_CanAddAndGetBackSameRunner(t *testing.T) {
	env := newTestEnv(t)
	pool := newRunnerPool(t, env, noLimitsCfg())
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")

	r1 := mustGetNewRunner(t, ctx, pool, newTask())

	mustAddWithoutEviction(t, ctx, pool, r1)

	r2 := mustGetPausedRunner(t, ctx, pool, newTask())

	assert.Same(t, r1, r2)
	assert.Equal(t, 0, pool.PausedRunnerCount())
}

func TestRunnerPool_CanAddAndGetBackSameRunner_DockerReuseAlias(t *testing.T) {
	env := newTestEnv(t)
	pool := newRunnerPool(t, env, noLimitsCfg())
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")

	t1 := &repb.ScheduledTask{
		ExecutionTask: &repb.ExecutionTask{
			Command: &repb.Command{
				Arguments: []string{"pwd"},
				Platform: &repb.Platform{
					Properties: []*repb.Platform_Property{
						{Name: "dockerReuse", Value: "true"},
					},
				},
			},
		},
	}
	r1 := mustGetNewRunner(t, ctx, pool, t1)

	mustAddWithoutEviction(t, ctx, pool, r1)

	t2 := t1.CloneVT()
	r2 := mustGetPausedRunner(t, ctx, pool, t2)

	assert.Same(t, r1, r2)
	assert.Equal(t, 0, pool.PausedRunnerCount())
}

func TestRunnerPool_OCISeccompDisableNewUserNS(t *testing.T) {
	flags.Set(t, "executor.enable_oci", true)
	expflag.SetFlagProvider(expflag.NewContextProvider())
	t.Cleanup(func() { expflag.SetFlagProvider(nil) })
	env := newTestEnv(t)
	cfg := noLimitsCfg()
	cfg.ContainerProvider = providerFunc(func(ctx context.Context, args *container.Init) (container.CommandContainer, error) {
		return NewFakeContainer(), nil
	})
	pool := newRunnerPool(t, env, cfg)
	ctx := withAuthenticatedUser(t, t.Context(), env, "US1")
	deniedCtx := expflag.ContextWithEvaluatedFlags(ctx, []*expb.EvaluatedFlag{{
		Name:  "executor.oci.seccomp_disable_new_userns",
		Value: &expb.EvaluatedFlag_BoolValue{BoolValue: true},
	}})
	allowedCtx := expflag.ContextWithEvaluatedFlags(ctx, []*expb.EvaluatedFlag{{
		Name:  "executor.oci.seccomp_disable_new_userns",
		Value: &expb.EvaluatedFlag_BoolValue{BoolValue: false},
	}})

	denied := mustGetNewRunner(t, deniedCtx, pool, newTask())
	mustAddWithoutEviction(t, deniedCtx, pool, denied)

	allowed := mustGetNewRunner(t, allowedCtx, pool, newTask())
	assert.NotSame(t, denied, allowed)
	mustAddWithoutEviction(t, allowedCtx, pool, allowed)

	reused := mustGetPausedRunner(t, allowedCtx, pool, newTask())
	assert.Same(t, allowed, reused)
	mustAddWithoutEviction(t, allowedCtx, pool, reused)

	reused = mustGetPausedRunner(t, deniedCtx, pool, newTask())
	assert.Same(t, denied, reused)
}

func TestRunnerPool_DefaultImageInPlatform(t *testing.T) {
	flags.Set(t, "executor.enable_oci", true)
	flags.Set(t, "executor.default_image", "gcr.io/default:v1")
	expflag.SetFlagProvider(expflag.NewContextProvider())
	t.Cleanup(func() { expflag.SetFlagProvider(nil) })
	env := newTestEnv(t)
	ctx := withAuthenticatedUser(t, t.Context(), env, "US1")
	explicitDefaultImageTask := newTask()
	platform.SetValueForTask(explicitDefaultImageTask.ExecutionTask, platform.ContainerImagePropertyName, "docker://gcr.io/default:v1")
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprint(enabled), func(t *testing.T) {
			ctx := expflag.ContextWithEvaluatedFlags(ctx, []*expb.EvaluatedFlag{{
				Name:  execution_experiments.DefaultImageInPlatform.Name(),
				Value: &expb.EvaluatedFlag_BoolValue{BoolValue: enabled},
			}})
			cfg := noLimitsCfg()
			cfg.ContainerProvider = providerFunc(func(ctx context.Context, args *container.Init) (container.CommandContainer, error) {
				return NewFakeContainer(), nil
			})
			pool := newRunnerPool(t, env, cfg)
			r := mustGetNewRunner(t, ctx, pool, newTask())
			mustAddWithoutEviction(t, ctx, pool, r)
			// Only with the experiment is the runner reused for a task that
			// explicitly requests the default image.
			other := mustGet(t, ctx, pool, explicitDefaultImageTask.CloneVT())
			assert.Equal(t, enabled, r == other)
			if !enabled {
				return
			}
			// A header override to another image doesn't reuse a runner for
			// the same platform without the override.
			pool = newRunnerPool(t, env, cfg)
			r = mustGetNewRunner(t, ctx, pool, explicitDefaultImageTask.CloneVT())
			mustAddWithoutEviction(t, ctx, pool, r)
			headerTask := explicitDefaultImageTask.CloneVT()
			headerTask.ExecutionTask.PlatformOverrides = &repb.Platform{Properties: []*repb.Platform_Property{{Name: "container-image", Value: "docker://gcr.io/other:v1"}}}
			assert.NotSame(t, r, mustGet(t, ctx, pool, headerTask))
		})
	}
}

func TestRunnerPool_CannotTakeRunnerFromOtherGroup(t *testing.T) {
	env := newTestEnv(t)
	pool := newRunnerPool(t, env, noLimitsCfg())
	ctxUser1 := withAuthenticatedUser(t, context.Background(), env, "US1")
	ctxUser2 := withAuthenticatedUser(t, context.Background(), env, "US2")

	r1 := mustGetNewRunner(t, ctxUser1, pool, newTask())

	mustAddWithoutEviction(t, ctxUser1, pool, r1)

	r2 := mustGetNewRunner(t, ctxUser2, pool, newTask())

	assert.NotSame(t, r1, r2)
}

func TestRunnerPool_CannotTakeRunnerFromOtherInstanceName(t *testing.T) {
	env := newTestEnv(t)
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")
	pool := newRunnerPool(t, env, noLimitsCfg())
	task1 := newTask()
	task1.ExecutionTask.ExecuteRequest = &repb.ExecuteRequest{InstanceName: "instance/1"}
	task2 := newTask()
	task2.ExecutionTask.ExecuteRequest = &repb.ExecuteRequest{InstanceName: "instance/2"}

	r1 := mustGetNewRunner(t, ctx, pool, task1)

	mustAddWithoutEviction(t, ctx, pool, r1)

	r2 := mustGetNewRunner(t, ctx, pool, task2)

	assert.NotSame(t, r1, r2)
}

func TestRunnerPool_CannotTakeRunnerFromOtherWorkflow(t *testing.T) {
	env := newTestEnv(t)
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")
	pool := newRunnerPool(t, env, noLimitsCfg())
	task1 := newTask()
	task1.ExecutionTask.Command.Platform.Properties = append(
		task1.ExecutionTask.Command.Platform.Properties,
		&repb.Platform_Property{Name: "workflow-id", Value: "WF1"},
	)
	task2 := newTask()
	task2.ExecutionTask.Command.Platform.Properties = append(
		task1.ExecutionTask.Command.Platform.Properties,
		&repb.Platform_Property{Name: "workflow-id", Value: "WF2"},
	)

	r1 := mustGetNewRunner(t, ctx, pool, task1)

	mustAddWithoutEviction(t, ctx, pool, r1)

	r2 := mustGetNewRunner(t, ctx, pool, task2)

	assert.NotSame(t, r1, r2)
}

func TestRunnerPool_Shutdown_RemovesPausedRunners(t *testing.T) {
	env := newTestEnv(t)
	pool := newRunnerPool(t, env, noLimitsCfg())
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")

	r := mustGetNewRunner(t, ctx, pool, newTask())

	mustAdd(t, ctx, pool, r)

	err := pool.Shutdown(context.Background())

	require.NoError(t, err)
	assert.Equal(t, 0, pool.PausedRunnerCount())
	assert.Equal(t, 0, pool.ActiveRunnerCount())
}

func TestRunnerPool_Shutdown_RunnersReturnRetriableOrNilError(t *testing.T) {
	env := newTestEnv(t)
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")

	// Run 30 trials where we create a pool that runs 50 tasks using runner
	// recycling, shutting down the pool after roughly half of the tasks have been
	// started.
	for range 30 {
		pool := newRunnerPool(t, env, noLimitsCfg())
		numTasks := 50
		tasksStarted := make(chan struct{}, numTasks)
		errs := make(chan error, numTasks)
		runTask := func() error {
			r, err := get(ctx, pool, newTask())
			if err != nil {
				return err
			}
			// Random delay to simulate downloading inputs
			sleepRandMicros(10)
			tasksStarted <- struct{}{}
			if result := r.Run(ctx, &repb.IOStats{}); result.Error != nil {
				return result.Error
			}
			// Random delay to simulate uploading outputs
			sleepRandMicros(10)
			if err := pool.Add(ctx, r); err != nil {
				return err
			}
			return nil
		}

		var wg sync.WaitGroup
		for range numTasks {
			wg.Go(func() {
				errs <- runTask()
			})
			// Random, tiny delay to stagger the tasks a bit more.
			sleepRandMicros(1)
		}

		nStarted := 0
		for range tasksStarted {
			nStarted++
			if nStarted == numTasks/2 {
				err := pool.Shutdown(ctx)
				require.NoError(t, err)
				break
			}
		}

		wg.Wait()
		close(errs)
		for err := range errs {
			if err == nil || status.IsUnavailableError(err) {
				continue
			}
			require.NoError(t, err, "runner pool shutdown caused non-retriable error")
		}
	}
}

func TestRunnerPool_DefaultSystemBasedLimits_CanAddAtLeastOneRunner(t *testing.T) {
	if runtime.GOOS == "darwin" {
		// TODO(bduffany): Set macos memory limit to match total system
		// memory instead of free memory, then re-enable.
		t.SkipNow()
	}

	env := newTestEnv(t)
	pool := newRunnerPool(t, env, defaultCfg())
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")

	r, err := get(ctx, pool, newTask())

	require.NoError(t, err)

	mustRun(t, r)

	err = pool.Add(context.Background(), r)

	require.NoError(t, err)
	assert.Equal(t, 1, pool.PausedRunnerCount())
}

type providerFunc func(ctx context.Context, args *container.Init) (container.CommandContainer, error)

func (f providerFunc) New(ctx context.Context, args *container.Init) (container.CommandContainer, error) {
	return f(ctx, args)
}

func TestNewRunner_FirecrackerConfiguresGuestVFSWorkspace(t *testing.T) {
	env := newTestEnv(t)
	p := &pool{
		env:       env,
		buildRoot: testfs.MakeTempDir(t),
		overrideProvider: providerFunc(func(ctx context.Context, args *container.Init) (container.CommandContainer, error) {
			return bare.NewBareCommandContainer(&bare.Opts{}), nil
		}),
	}
	props := &platform.Properties{
		EnableVFS:             true,
		InputPrefetchMode:     platform.InputPrefetchModeAll,
		InputPrefetchBlocking: new(false),
		WorkloadIsolationType: string(platform.FirecrackerContainerType),
	}
	r, err := p.newRunner(t.Context(), &rnpb.RunnerKey{Platform: &repb.Platform{}}, props, newTask())
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, r.Remove(context.Background()))
	})

	require.False(t, r.Workspace.Opts.UseVFS)
	require.Equal(t, workspace.InputPrefetchModeAll, r.Workspace.Opts.InputPrefetchMode)
}

func TestLazyInputsEnabledForAction(t *testing.T) {
	for _, tc := range []struct {
		name         string
		experimentOn bool
		props        *platform.Properties
		arguments    []string
		want         bool
	}{
		{
			name:         "FirecrackerTask_Enabled",
			experimentOn: true,
			props:        &platform.Properties{WorkloadIsolationType: string(platform.FirecrackerContainerType)},
			arguments:    []string{"/bin/true"},
			want:         true,
		},
		{
			name:         "ExperimentOff_Disabled",
			experimentOn: false,
			props:        &platform.Properties{WorkloadIsolationType: string(platform.FirecrackerContainerType)},
			arguments:    []string{"/bin/true"},
			want:         false,
		},
		{
			name:         "NonFirecrackerTask_Disabled",
			experimentOn: true,
			props:        &platform.Properties{WorkloadIsolationType: string(platform.OCIContainerType)},
			arguments:    []string{"/bin/true"},
			want:         false,
		},
		{
			name:         "PreserveWorkspace_Disabled",
			experimentOn: true,
			props:        &platform.Properties{WorkloadIsolationType: string(platform.FirecrackerContainerType), PreserveWorkspace: true},
			arguments:    []string{"/bin/true"},
			want:         false,
		},
		{
			name:         "CIRunnerTask_Disabled",
			experimentOn: true,
			props:        &platform.Properties{WorkloadIsolationType: string(platform.FirecrackerContainerType)},
			arguments:    []string{"./" + platform.CIRunnerExecutableBaseName},
			want:         false,
		},
		{
			name:         "PersistentWorker_Disabled",
			experimentOn: true,
			props:        &platform.Properties{WorkloadIsolationType: string(platform.FirecrackerContainerType), PersistentWorkerKey: "worker"},
			arguments:    []string{"/bin/true"},
			want:         false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags.Set(t, "executor.firecracker_vext4_lazy_inputs_enabled", tc.experimentOn)
			task := &repb.ExecutionTask{Command: &repb.Command{Arguments: tc.arguments}}

			got := lazyInputsEnabledForAction(t.Context(), tc.props, task)

			require.Equal(t, tc.want, got)
		})
	}
}

// fakeVM is a bare container that records the file system layout that the
// runner gives it, as a Firecracker container does.
type fakeVM struct {
	container.CommandContainer
	fsLayout *container.FileSystemLayout
}

func (c *fakeVM) SetTaskFileSystemLayout(layout *container.FileSystemLayout) {
	c.fsLayout = layout
}

func (c *fakeVM) SnapshotDebugString(ctx context.Context) string {
	return ""
}

func (c *fakeVM) VMConfig() *fcpb.VMConfiguration {
	return &fcpb.VMConfiguration{}
}

func TestRunner_LazyInputs_PrefetchesInputsAndPassesInputTreeToVM(t *testing.T) {
	for _, mode := range []string{platform.InputPrefetchModeAll, platform.InputPrefetchModeUsedOnly} {
		for _, enableVFS := range []string{"false", "true"} {
			t.Run(mode+"/enable-vfs="+enableVFS, func(t *testing.T) {
				testLazyInputPrefetch(t, mode, enableVFS)
			})
		}
	}
}

func testLazyInputPrefetch(t *testing.T, mode, enableVFS string) {
	flags.Set(t, "executor.firecracker_vext4_lazy_inputs_enabled", true)
	flags.Set(t, "executor.enable_firecracker", true)
	flags.Set(t, "executor.enable_vfs", true)
	env := newTestEnv(t)
	_, runServer, lis := testenv.RegisterLocalGRPCServer(t, env)
	testcache.Setup(t, env, lis)
	go runServer()
	ctx := withAuthenticatedUser(t, t.Context(), env, "US1")
	vm := &fakeVM{CommandContainer: bare.NewBareCommandContainer(&bare.Opts{})}
	cfg := noLimitsCfg()
	cfg.ContainerProvider = providerFunc(func(ctx context.Context, args *container.Init) (container.CommandContainer, error) {
		return vm, nil
	})
	pool := newRunnerPool(t, env, cfg)
	inputDir := testfs.MakeTempDir(t)
	testfs.WriteFile(t, inputDir, "input.txt", "input")
	testfs.WriteFile(t, inputDir, "unused.txt", "unused")
	// Upload inputs only to the remote cache, by using an env with filecache
	// unset.
	inputRootDigest, _, err := cachetools.UploadDirectoryToCAS(ctx, env, "", repb.DigestFunction_SHA256, inputDir)
	require.NoError(t, err)
	fc, err := filecache.NewFileCache(testfs.MakeTempDir(t), 1e9, false)
	require.NoError(t, err)
	fc.WaitForDirectoryScanToComplete()
	env.SetFileCache(fc)
	task := newTask()
	task.ExecutionTask.Action = &repb.Action{InputRootDigest: inputRootDigest}
	task.ExecutionTask.Command.Platform.Properties = []*repb.Platform_Property{
		{Name: "workload-isolation-type", Value: "firecracker"},
		{Name: recycleRunnerPropertyName, Value: "false"},
		{Name: "enable-vfs", Value: enableVFS},
		{Name: "input-prefetch-mode", Value: mode},
		{Name: "input-prefetch-blocking", Value: "true"},
	}
	// Upload a used inputs mask to the CAS and then simulate the app writing
	// the AC reference for it.
	mask := &repb.TreeMask{IncludedPaths: []string{"input.txt"}}
	maskDigest, err := cachetools.UploadProto(ctx, env.GetByteStreamClient(), "", repb.DigestFunction_SHA256, mask)
	require.NoError(t, err)
	usedInputsKey, err := digest.Compute(strings.NewReader("used inputs"), repb.DigestFunction_SHA256)
	require.NoError(t, err)
	usedInputsRN := digest.NewACResourceName(usedInputsKey, "", repb.DigestFunction_SHA256)
	ar := &repb.ActionResult{OutputFiles: []*repb.OutputFile{{Path: "used_inputs", Digest: maskDigest}}}
	err = cachetools.UploadActionResult(ctx, env.GetActionCacheClient(), usedInputsRN, ar)
	require.NoError(t, err)
	task.ExecutionTask.UsedInputsResourceName = usedInputsRN.ActionCacheString()
	r := mustGet(t, ctx, pool, task)
	t.Cleanup(func() {
		err := r.Remove(context.Background())
		require.NoError(t, err)
	})
	err = r.PrepareForTask(ctx)
	require.NoError(t, err)

	err = r.DownloadInputs(ctx)

	require.NoError(t, err)
	require.False(t, r.PlatformProperties.EnableVFS)
	require.True(t, r.Workspace.Opts.InputPrefetchBlocking)
	require.NotNil(t, vm.fsLayout)
	inputs := vm.fsLayout.Inputs.GetRoot().GetFiles()
	require.Len(t, inputs, 2)
	require.Equal(t, "input.txt", inputs[0].GetName())
	require.Equal(t, "unused.txt", inputs[1].GetName())
	usedCached := fc.ContainsFile(ctx, inputs[0])
	require.True(t, usedCached)
	unusedCached := fc.ContainsFile(ctx, inputs[1])
	require.Equal(t, mode == platform.InputPrefetchModeAll, unusedCached)
	entries, err := os.ReadDir(r.Workspace.Path())
	require.NoError(t, err)
	require.Empty(t, entries)
}

// Returns containers that only consume disk resources when paused (like firecracker).
type DiskOnlyContainerProvider struct{}

func (*DiskOnlyContainerProvider) New(ctx context.Context, args *container.Init) (container.CommandContainer, error) {
	fc := newFakeFirecrackerContainer()
	return container.NewTracedCommandContainer(fc), nil
}

func TestRunnerPool_DiskOnlyContainer_CanAddMultiple(t *testing.T) {
	env := newTestEnv(t)
	maxRunnerCount := 10

	pool := newRunnerPool(t, env, &RunnerPoolOptions{
		PoolOptions: &PoolOptions{
			ContainerProvider: &DiskOnlyContainerProvider{},
		},
		MaxRunnerCount:         maxRunnerCount,
		MaxRunnerDiskSizeBytes: unlimited,
		// Only allow up to 1 byte of memory. This should be OK since FC
		// containers use no mem.
		MaxRunnerMemoryUsageBytes: 1,
	})

	// Make sure we can add up to `maxRunnerCount` runners without eviction.
	ctx := context.Background()
	for i := range maxRunnerCount {
		ctx = withAuthenticatedUser(t, ctx, env, fmt.Sprintf("US%d", i))
		r := mustGetNewRunner(t, ctx, pool, newTask())
		mustAddWithoutEviction(t, ctx, pool, r)
	}
	for i := range maxRunnerCount {
		ctx = withAuthenticatedUser(t, ctx, env, fmt.Sprintf("US%d", i))
		_ = mustGetPausedRunner(t, ctx, pool, newTask())
	}
}

func TestRunnerPool_ExceedMaxRunnerCount_OldestRunnerEvicted(t *testing.T) {
	env := newTestEnv(t)
	pool := newRunnerPool(t, env, &RunnerPoolOptions{
		MaxRunnerCount:            2,
		MaxRunnerDiskSizeBytes:    unlimited,
		MaxRunnerMemoryUsageBytes: unlimited,
	})
	ctxUser1 := withAuthenticatedUser(t, context.Background(), env, "US1")
	ctxUser2 := withAuthenticatedUser(t, context.Background(), env, "US2")
	ctxUser3 := withAuthenticatedUser(t, context.Background(), env, "US3")

	r1 := mustGetNewRunner(t, ctxUser1, pool, newTask())
	r2 := mustGetNewRunner(t, ctxUser2, pool, newTask())
	r3 := mustGetNewRunner(t, ctxUser3, pool, newTask())

	// Limit is 2, so r1 and r2 should be added with no problem.

	mustAddWithoutEviction(t, ctxUser2, pool, r2)
	mustAddWithoutEviction(t, ctxUser1, pool, r1)
	mustAddWithEviction(t, ctxUser3, pool, r3)

	// Should be able to get r1 and r3 back from the pool. r2 should have been
	// evicted since it's the oldest (least recently added back to the pool).

	mustGetPausedRunner(t, ctxUser1, pool, newTask())
	mustGetPausedRunner(t, ctxUser3, pool, newTask())
	mustGetNewRunner(t, ctxUser2, pool, newTask())
}

func TestRunnerPool_ExceedMaxRunnerPoolTotalMemoryUsage_OldestRunnerEvicted(t *testing.T) {
	env := newTestEnv(t)
	// Set up a container provider that lets us fake memory usage
	var nextProvidedContainer container.CommandContainer
	provider := providerFunc(func(ctx context.Context, args *container.Init) (container.CommandContainer, error) {
		return nextProvidedContainer, nil
	})
	// Set up a pool with the fake provider and a 4GiB total memory limit
	pool := newRunnerPool(t, env, &RunnerPoolOptions{
		PoolOptions: &PoolOptions{
			ContainerProvider: provider,
		},
		MaxRunnerCount:                 1_000_000,              // ~unlimited
		MaxTotalRunnerMemoryUsageBytes: 4 * 1024 * 1024 * 1024, // 4GiB
		MaxRunnerDiskSizeBytes:         unlimited,
		MaxRunnerMemoryUsageBytes:      unlimited,
	})
	ctxUser1 := withAuthenticatedUser(t, context.Background(), env, "US1")
	ctxUser2 := withAuthenticatedUser(t, context.Background(), env, "US2")

	c1 := NewFakeContainer()
	nextProvidedContainer = c1
	r1 := mustGetNewRunner(t, ctxUser1, pool, newTask())

	c2 := NewFakeContainer()
	nextProvidedContainer = c2
	r2 := mustGetNewRunner(t, ctxUser2, pool, newTask())

	// Add c1 (should take up the entire 4GiB limit)
	c1.FakeUnreclaimableHostMemoryBytes = new(int64(4 * 1024 * 1024 * 1024)) // 4Gi
	mustAddWithoutEviction(t, ctxUser1, pool, r1)

	// Add c2 (should evict c1 even though it only takes up 1 byte of memory)
	c2.FakeUnreclaimableHostMemoryBytes = new(int64(1))
	mustAddWithEviction(t, ctxUser2, pool, r2)
}

func TestRunnerPool_DiskLimitExceeded_CannotAdd(t *testing.T) {
	env := newTestEnv(t)
	pool := newRunnerPool(t, env, &RunnerPoolOptions{
		MaxRunnerCount:            unlimited,
		MaxRunnerMemoryUsageBytes: unlimited,
		// At least one byte should be needed for the workspace root dir.
		MaxRunnerDiskSizeBytes: 1,
	})
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")

	r := mustGetNewRunner(t, ctx, pool, newTask())
	err := os.WriteFile(path.Join(r.Workspace.Path(), "disk-usage"), []byte("disk limit"), 0o600)
	require.NoError(t, err)

	err = pool.Add(context.Background(), r)
	assert.True(t, status.IsResourceExhaustedError(err), "should exceed disk limit")
	assert.Equal(t, 0, pool.PausedRunnerCount())
}

func TestRunnerPool_ActiveRunnersTakenFromPool_NotRemovedOnShutdown(t *testing.T) {
	env := newTestEnv(t)
	pool := newRunnerPool(t, env, noLimitsCfg())
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")

	task := newTask()
	task.ExecutionTask.Command.Arguments = []string{"sh", "-c", "touch foo.txt && sleep infinity"}
	r, err := get(ctx, pool, task)

	require.NoError(t, err)

	go func() {
		mustRun(t, r)
	}()
	fooPath := path.Join(r.Workspace.Path(), "foo.txt")
	err = disk.WaitUntilExists(ctx, fooPath, disk.WaitOpts{Timeout: 5 * time.Second})
	require.NoError(t, err)

	require.Equal(t, 1, pool.ActiveRunnerCount())

	// Shut down while the runner is active (and still executing).
	err = pool.Shutdown(context.Background())

	require.NoError(t, err)
	require.Equal(t, 1, pool.ActiveRunnerCount())
	_, err = os.Stat(path.Join(r.Workspace.Path(), "foo.txt"))
	require.NoError(t, err, "runner should not have been removed on shutdown")
}

func TestRunnerPool_GetSameRunnerForSameAffinityKey(t *testing.T) {
	env := newTestEnv(t)
	pool := newRunnerPool(t, env, noLimitsCfg())
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")

	r1 := mustGetNewRunner(t, ctx, pool, newTaskWithAffinityKey("key1"))

	mustAddWithoutEviction(t, ctx, pool, r1)

	r2 := mustGetPausedRunner(t, ctx, pool, newTaskWithAffinityKey("key1"))

	assert.Same(t, r1, r2)
	assert.Equal(t, 0, pool.PausedRunnerCount())
}

func TestRunnerPool_GetDifferentRunnerForDifferentAffinityKey(t *testing.T) {
	env := newTestEnv(t)
	pool := newRunnerPool(t, env, noLimitsCfg())
	ctxUser1 := withAuthenticatedUser(t, context.Background(), env, "US1")
	ctxUser2 := withAuthenticatedUser(t, context.Background(), env, "US2")

	r1 := mustGetNewRunner(t, ctxUser1, pool, newTaskWithAffinityKey("key1"))

	mustAddWithoutEviction(t, ctxUser1, pool, r1)

	r2 := mustGetNewRunner(t, ctxUser2, pool, newTaskWithAffinityKey("key2"))

	assert.NotSame(t, r1, r2)
}

func TestRunnerPool_TaskSize(t *testing.T) {
	oneGB := "1000000000"
	twoGB := "2000000000"

	for _, test := range []struct {
		Name          string
		Size1, Size2  string
		WFID1, WFID2  string
		ShouldRecycle bool
	}{
		{Name: "DifferentSize_NonWorkflow_ShouldNotRecycle", Size1: oneGB, Size2: twoGB, WFID1: "", WFID2: "", ShouldRecycle: false},
		{Name: "SameSize_Workflow_ShouldRecycle", Size1: oneGB, Size2: oneGB, WFID1: "WF1", WFID2: "WF1", ShouldRecycle: true},
		{Name: "DifferentSize_Workflow_ShouldNotRecycle", Size1: oneGB, Size2: twoGB, WFID1: "WF1", WFID2: "WF1", ShouldRecycle: false},
		{Name: "SameSize_DifferentWorkflowIDs_ShouldNotRecycle", Size1: oneGB, Size2: oneGB, WFID1: "WF1", WFID2: "WF2", ShouldRecycle: false},
	} {
		t.Run(test.Name, func(t *testing.T) {
			env := newTestEnv(t)
			pool := newRunnerPool(t, env, noLimitsCfg())
			ctxUser1 := withAuthenticatedUser(t, context.Background(), env, "US1")
			t1 := newTask()
			p1 := t1.ExecutionTask.Command.Platform
			p1.Properties = append(p1.Properties, &repb.Platform_Property{Name: platform.EstimatedMemoryPropertyName, Value: test.Size1})
			p1.Properties = append(p1.Properties, &repb.Platform_Property{Name: platform.WorkflowIDPropertyName, Value: test.WFID1})
			t2 := newTask()
			p2 := t2.ExecutionTask.Command.Platform
			p2.Properties = append(p2.Properties, &repb.Platform_Property{Name: platform.EstimatedMemoryPropertyName, Value: test.Size2})
			p2.Properties = append(p2.Properties, &repb.Platform_Property{Name: platform.WorkflowIDPropertyName, Value: test.WFID2})

			r1 := mustGetNewRunner(t, ctxUser1, pool, t1)
			mustAddWithoutEviction(t, ctxUser1, pool, r1)

			var r2 *taskRunner
			if test.ShouldRecycle {
				r2 = mustGetPausedRunner(t, ctxUser1, pool, t2)
				require.Same(t, r1, r2)
			} else {
				r2 = mustGetNewRunner(t, ctxUser1, pool, t2)
				require.NotSame(t, r1, r2)
			}
		})
	}
}

func newPersistentRunnerTask(t *testing.T, key, arg, protocol string, resp *wkpb.WorkResponse) *repb.ScheduledTask {
	workerPath := testfs.RunfilePath(t, testworkerRunfilePath)
	task := &repb.ExecutionTask{
		Action: &repb.Action{},
		Command: &repb.Command{
			Arguments: []string{
				workerPath,
				"--protocol=" + protocol,
				"--response_base64=" + encodedResponse(t, protocol, resp),
			},
			Platform: &repb.Platform{
				Properties: []*repb.Platform_Property{
					{Name: "persistentWorkerKey", Value: key},
					{Name: "persistentWorkerProtocol", Value: protocol},
					// Note: we don't need to explicitly set recycle-runner=true.
				},
			},
		},
	}
	if arg != "" {
		task.Command.Arguments = append(task.Command.Arguments, arg)
	}
	return &repb.ScheduledTask{ExecutionTask: task}
}

func encodedResponse(t *testing.T, protocol string, resp *wkpb.WorkResponse) string {
	buf := []byte{}
	if protocol == "json" {
		out, err := protojson.Marshal(resp)
		buf = append(buf, out...)
		if err != nil {
			t.Fatal(err)
		}
	} else {
		out, err := proto.Marshal(resp)
		size := make([]byte, binary.MaxVarintLen64)
		n := binary.PutUvarint(size, uint64(len(out)))
		buf = append(append(buf, size[:n]...), out...)
		if err != nil {
			t.Fatal(err)
		}
	}
	return base64.StdEncoding.EncodeToString(buf)
}

func TestRunnerPool_PersistentWorker(t *testing.T) {
	for _, testCase := range []struct {
		protocol string
	}{
		{"proto"},
		{""},
		{"json"},
	} {
		resp := &wkpb.WorkResponse{
			ExitCode: 0,
			Output:   "Test output!",
		}

		env := newTestEnv(t)
		pool := newRunnerPool(t, env, noLimitsCfg())
		ctx := withAuthenticatedUser(t, context.Background(), env, "US1")

		// Note: in each test step below, we use a fresh context and cancel it
		// after the step is done, to ensure that the worker sticks around across task
		// contexts

		// Make a new persistent worker
		(func() {
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()

			r, err := pool.Get(ctx, newPersistentRunnerTask(t, "abc", "", testCase.protocol, resp))
			require.NoError(t, err)
			res := r.Run(ctx, &repb.IOStats{})
			require.NoError(t, res.Error)
			assert.Equal(t, 0, res.ExitCode)
			assert.Equal(t, []byte(resp.Output), res.Stderr)
			pool.TryRecycle(ctx, r, true)
			assert.Equal(t, 1, pool.PausedRunnerCount())
		})()

		// Reuse the persistent worker
		(func() {
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()

			r, err := pool.Get(ctx, newPersistentRunnerTask(t, "abc", "", testCase.protocol, resp))
			require.NoError(t, err)
			res := r.Run(ctx, &repb.IOStats{})
			require.NoError(t, res.Error)
			assert.Equal(t, 0, res.ExitCode)
			assert.Equal(t, []byte(resp.Output), res.Stderr)
			pool.TryRecycle(ctx, r, true)
			assert.Equal(t, 1, pool.PausedRunnerCount())
		})()

		// Try a persistent worker with a new key
		(func() {
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()

			r, err := pool.Get(ctx, newPersistentRunnerTask(t, "def", "", testCase.protocol, resp))
			require.NoError(t, err)
			res := r.Run(ctx, &repb.IOStats{})
			require.NoError(t, res.Error)
			assert.Equal(t, 0, res.ExitCode)
			assert.Equal(t, []byte(resp.Output), res.Stderr)
			pool.TryRecycle(ctx, r, true)
			assert.Equal(t, 2, pool.PausedRunnerCount())
		})()
	}
}

func TestRunnerPool_PersistentWorkerUnknownProtocol(t *testing.T) {
	resp := &wkpb.WorkResponse{
		ExitCode: 0,
		Output:   "Test output!",
	}
	env := newTestEnv(t)
	pool := newRunnerPool(t, env, noLimitsCfg())
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")

	// Make a new persistent worker
	r, err := pool.Get(ctx, newPersistentRunnerTask(t, "abc", "", "unknown", resp))
	require.NoError(t, err)
	res := r.Run(context.Background(), &repb.IOStats{})
	require.Error(t, res.Error)
}

func TestRunnerPool_PersistentWorker_UnknownFlagFileError(t *testing.T) {
	env := newTestEnv(t)
	pool := newRunnerPool(t, env, noLimitsCfg())
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")

	// Persistent worker with unknown flagfile
	r, err := pool.Get(ctx, newPersistentRunnerTask(t, "abc", "@flagfile", "", &wkpb.WorkResponse{}))
	require.NoError(t, err)
	res := r.Run(context.Background(), &repb.IOStats{})
	require.Error(t, res.Error)

	// Make sure that after the error, trying to recycle doesn't put the worker
	// back in the pool.
	pool.TryRecycle(ctx, r, true)
	assert.Equal(t, 0, pool.PausedRunnerCount())
}

func TestRunnerPool_PersistentWorker_LargeFlagFile(t *testing.T) {
	env := newTestEnv(t)
	_, runServer, lis := testenv.RegisterLocalGRPCServer(t, env)
	testcache.Setup(t, env, lis)
	go runServer()
	pool := newRunnerPool(t, env, noLimitsCfg())
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")

	// Write a large flag (100KB) to the flag file and upload it as an input.
	tmp := testfs.MakeTempDir(t)
	testfs.WriteFile(t, tmp, "flags", strings.Repeat("a", 100*1024))
	task := newPersistentRunnerTask(t, "abc", "@flags", "", &wkpb.WorkResponse{})
	inputRootDigest, _, err := cachetools.UploadDirectoryToCAS(ctx, env, "", repb.DigestFunction_SHA256, tmp)
	require.NoError(t, err)
	task.ExecutionTask.Action.InputRootDigest = inputRootDigest

	r, err := pool.Get(ctx, task)
	require.NoError(t, err)
	err = r.PrepareForTask(ctx)
	require.NoError(t, err)
	err = r.DownloadInputs(ctx)
	require.NoError(t, err)
	res := r.Run(context.Background(), &repb.IOStats{})
	require.NoError(t, res.Error)

	// Make sure that recycling succeeds.
	pool.TryRecycle(ctx, r, true)
	assert.Equal(t, 1, pool.PausedRunnerCount())
}

func TestRunnerPool_PersistentWorker_Crash_ShowsWorkerStderrInOutput(t *testing.T) {
	env := newTestEnv(t)
	pool := newRunnerPool(t, env, noLimitsCfg())
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")

	// Persistent worker with runner that crashes
	r, err := pool.Get(ctx, newPersistentRunnerTask(t, "abc", "--fail_with_stderr=TestStderrMessage", "", &wkpb.WorkResponse{}))
	require.NoError(t, err)
	res := r.Run(context.Background(), &repb.IOStats{})
	require.Error(t, res.Error)
	assert.Contains(t, res.Error.Error(), "persistent worker stderr:", res.Error.Error())
	assert.Contains(t, res.Error.Error(), "TestStderrMessage")

	pool.TryRecycle(ctx, r, true)
	assert.Equal(t, 0, pool.PausedRunnerCount())
}

func TestRunnerPool_RecycleAfterCreateFailed_CallsRemove(t *testing.T) {
	env := newTestEnv(t)
	cfg := noLimitsCfg()
	var ctr *fakeContainer
	// Set up a fake command container that always returns a fixed error
	// when calling Create().
	fakeCreateError := fmt.Errorf("test-create-error")
	cfg.ContainerProvider = providerFunc(func(ctx context.Context, args *container.Init) (container.CommandContainer, error) {
		ctr = NewFakeContainer()
		ctr.CreateError = fakeCreateError
		return ctr, nil
	})
	pool := newRunnerPool(t, env, cfg)
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")

	r, err := pool.Get(ctx, newTask())
	require.NoError(t, err)
	// Try running a task; Create() should fail with our fixed error, and be
	// surfaced in the command result.
	res := r.Run(ctx, &repb.IOStats{})
	require.Equal(t, fakeCreateError, res.Error)
	pool.TryRecycle(ctx, r, false /*=finishedCleanly*/)
	// Remove should be called, closing this channel.
	<-ctr.Removed
}

func TestDoNotRecycleSpecialFile(t *testing.T) {
	for _, createFile := range []bool{false, true} {
		t.Run(fmt.Sprintf("createFile=%t", createFile), func(t *testing.T) {
			env := newTestEnv(t)
			pool := newRunnerPool(t, env, noLimitsCfg())
			ctx := withAuthenticatedUser(t, context.Background(), env, "US1")
			task := newTask()
			if createFile {
				task.ExecutionTask.Command.Arguments = []string{
					"touch", ".BUILDBUDDY_DO_NOT_RECYCLE",
				}
			}
			r, err := pool.Get(ctx, task)
			require.NoError(t, err)
			res := r.Run(ctx, &repb.IOStats{})
			assert.Equal(t, createFile, res.DoNotRecycle)
			pool.TryRecycle(ctx, r, false)
		})
	}
}

func TestImagePullTimeout(t *testing.T) {
	// Enable OCI isolation so we can pull images.
	flags.Set(t, "executor.enable_oci", true)
	// Time out image pulls immediately
	flags.Set(t, "executor.image_pull_timeout", 1*time.Nanosecond)

	env := newTestEnv(t)
	cfg := noLimitsCfg()
	cfg.ContainerProvider = providerFunc(func(ctx context.Context, args *container.Init) (container.CommandContainer, error) {
		ctr := NewFakeContainer()
		ctr.BlockPull = true
		ctr.Isolation = "oci"
		return ctr, nil
	})
	pool := newRunnerPool(t, env, cfg)
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")
	task := newTask()
	plat := task.ExecutionTask.Command.Platform
	plat.Properties = append(plat.Properties, []*repb.Platform_Property{
		{Name: "container-image", Value: "docker://busybox"},
		{Name: "workload-isolation-type", Value: "oci"},
	}...)
	r, err := pool.Get(ctx, task)
	require.NoError(t, err)

	err = r.PrepareForTask(ctx)
	require.Error(t, err)
	assert.True(t, status.IsUnavailableError(err), "expected Unavailable, got %T", err)
	assert.Contains(t, err.Error(), "deadline exceeded")
}

func TestImagePullError(t *testing.T) {
	// Enable OCI isolation so we can pull images.
	flags.Set(t, "executor.enable_oci", true)

	for _, tc := range []struct {
		name          string
		pullErr       error
		wantRetryable bool
	}{
		{
			name:          "registry denied access",
			pullErr:       status.UnauthenticatedError("remote registry HTTP status 401"),
			wantRetryable: false,
		},
		{
			name:          "registry forbade access",
			pullErr:       status.PermissionDeniedError("remote registry HTTP status 403"),
			wantRetryable: false,
		},
		{
			name:          "image not found",
			pullErr:       status.NotFoundError("remote registry HTTP status 404"),
			wantRetryable: false,
		},
		{
			name:          "registry rate limited",
			pullErr:       status.ResourceExhaustedError("remote registry HTTP status 429"),
			wantRetryable: true,
		},
		{
			name:          "registry unavailable",
			pullErr:       status.UnavailableError("remote registry HTTP status 503"),
			wantRetryable: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newTestEnv(t)
			cfg := noLimitsCfg()
			cfg.ContainerProvider = providerFunc(func(ctx context.Context, args *container.Init) (container.CommandContainer, error) {
				ctr := NewFakeContainer()
				ctr.PullError = tc.pullErr
				ctr.Isolation = "oci"
				return ctr, nil
			})
			pool := newRunnerPool(t, env, cfg)
			ctx := withAuthenticatedUser(t, context.Background(), env, "US1")
			task := newTask()
			plat := task.ExecutionTask.Command.Platform
			plat.Properties = append(plat.Properties, []*repb.Platform_Property{
				{Name: "container-image", Value: "docker://busybox"},
				{Name: "workload-isolation-type", Value: "oci"},
			}...)
			r, err := pool.Get(ctx, task)
			require.NoError(t, err)

			err = r.PrepareForTask(ctx)

			require.Error(t, err)
			assert.Contains(t, err.Error(), "Error pulling container")
			assert.Contains(t, err.Error(), status.Message(tc.pullErr))
			if tc.wantRetryable {
				assert.True(t, status.IsUnavailableError(err), "expected Unavailable, got %s", err)
			} else {
				assert.True(t, status.IsInvalidArgumentError(err), "expected InvalidArgument, got %s", err)
			}
			assert.Equal(t, tc.wantRetryable, rexec.Retryable(err))
		})
	}
}

func TestImageDigestResolutionError(t *testing.T) {
	// Enable OCI isolation so we can use images, and resolve image tags to
	// digests when creating a runner.
	flags.Set(t, "executor.enable_oci", true)
	flags.Set(t, "executor.resolve_image_digests", true)
	flags.Set(t, "executor.container_registry_allowed_private_ips", []string{"127.0.0.0/8", "::1/128"})

	for _, tc := range []struct {
		name          string
		registryCreds *testregistry.BasicAuthCreds
		// Repository the task asks for. The registry only has "test-image".
		repo string
		// If set, the registry answers manifest lookups with this status.
		manifestStatus int
		wantRetryable  bool
	}{
		{
			name:          "registry denied access",
			registryCreds: &testregistry.BasicAuthCreds{Username: "user", Password: "pass"},
			repo:          "test-image",
		},
		{
			name: "image not found",
			repo: "missing-image",
		},
		{
			// A server error that the registry client doesn't retry itself,
			// which keeps the test fast.
			name:           "registry error",
			repo:           "test-image",
			manifestStatus: http.StatusNotImplemented,
			wantRetryable:  true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Off until the image is pushed, so that the push isn't affected.
			var failManifestLookups atomic.Bool
			reg := testregistry.Run(t, testregistry.Opts{
				Creds: tc.registryCreds,
				HttpInterceptor: func(w http.ResponseWriter, r *http.Request) bool {
					if failManifestLookups.Load() && r.Method == http.MethodHead && strings.Contains(r.URL.Path, "/manifests/") {
						w.WriteHeader(tc.manifestStatus)
						return false
					}
					return true
				},
			})
			t.Cleanup(func() {
				require.NoError(t, reg.Shutdown())
			})
			pushedImage, _ := reg.PushNamedImage(t, "test-image", tc.registryCreds)
			image := strings.Replace(pushedImage, "test-image", tc.repo, 1)
			failManifestLookups.Store(tc.manifestStatus != 0)

			env := newTestEnv(t)
			cfg := noLimitsCfg()
			cfg.ContainerProvider = providerFunc(func(ctx context.Context, args *container.Init) (container.CommandContainer, error) {
				ctr := NewFakeContainer()
				ctr.Isolation = "oci"
				return ctr, nil
			})
			pool := newRunnerPool(t, env, cfg)
			ctx := withAuthenticatedUser(t, context.Background(), env, "US1")
			task := newTask()
			plat := task.ExecutionTask.Command.Platform
			// The task sends no registry credentials.
			plat.Properties = append(plat.Properties, []*repb.Platform_Property{
				{Name: "container-image", Value: "docker://" + image},
				{Name: "workload-isolation-type", Value: "oci"},
			}...)

			_, err := pool.Get(ctx, task)

			require.Error(t, err)
			if tc.wantRetryable {
				assert.True(t, status.IsUnavailableError(err), "expected Unavailable, got %s", err)
			} else {
				assert.True(t, status.IsInvalidArgumentError(err), "expected InvalidArgument, got %s", err)
				assert.Contains(t, err.Error(), "Error resolving container image")
			}
			assert.Equal(t, tc.wantRetryable, rexec.Retryable(err))
		})
	}
}

func TestCreateThenRecycleWithoutRun(t *testing.T) {
	metrics.UnexpectedEvent.Reset()

	env := newTestEnv(t)
	cfg := noLimitsCfg()
	pool := newRunnerPool(t, env, cfg)
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")
	task := newTask()
	// Get a runner then try to recycle it without running anything. We should
	// not call Pause() since Run() is responsible for creating the container,
	// which puts it in the ready state (which makes it possible to pause it).
	r, err := pool.Get(ctx, task)
	require.NoError(t, err)
	err = r.PrepareForTask(ctx)
	require.NoError(t, err)
	pool.TryRecycle(ctx, r, true)
	assert.Equal(t, 0, pool.PausedRunnerCount(), "runner should not be added to the pool")

	require.Empty(t, testmetrics.CounterValues(t, metrics.UnexpectedEvent), "unexpected events logged")
}

func TestTakeThenRecycleWithoutRun(t *testing.T) {
	metrics.UnexpectedEvent.Reset()

	env := newTestEnv(t)
	cfg := noLimitsCfg()
	cfg.ContainerProvider = providerFunc(func(ctx context.Context, args *container.Init) (container.CommandContainer, error) {
		return NewFakeContainer(), nil
	})
	pool := newRunnerPool(t, env, cfg)
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")
	task := newTask()
	// Create a runner, execute a task, and pause it.
	r, err := pool.Get(ctx, task)
	require.NoError(t, err)
	err = r.PrepareForTask(ctx)
	require.NoError(t, err)
	res := r.Run(ctx, &repb.IOStats{})
	require.NoError(t, res.Error)
	pool.TryRecycle(ctx, r, true)
	assert.Equal(t, 1, pool.PausedRunnerCount(), "runner should be added to the pool")

	// Get the paused runner then try to recycle it without running anything.
	// It should go back into the pool, since it may have useful contents from
	// the previous run. The container is still paused, so the pool should not
	// pause it again.
	r, err = pool.Get(ctx, task)
	require.NoError(t, err)
	err = r.PrepareForTask(ctx)
	require.NoError(t, err)
	pool.TryRecycle(ctx, r, true)
	assert.Equal(t, 1, pool.PausedRunnerCount(), "runner should be added to the pool")

	require.Empty(t, testmetrics.CounterValues(t, metrics.UnexpectedEvent), "unexpected events logged")
}

func TestRecycledRunnerUnpausesOnRun(t *testing.T) {
	env := newTestEnv(t)
	cfg := noLimitsCfg()
	ctr := NewFakeContainer()
	pausedDuringExec := false
	ctr.ExecFunc = func(ctx context.Context) *interfaces.CommandResult {
		pausedDuringExec = ctr.Paused
		return &interfaces.CommandResult{}
	}
	cfg.ContainerProvider = providerFunc(func(ctx context.Context, args *container.Init) (container.CommandContainer, error) {
		return ctr, nil
	})
	pool := newRunnerPool(t, env, cfg)
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")
	task := newTask()
	r, err := pool.Get(ctx, task)
	require.NoError(t, err)
	res := r.Run(ctx, &repb.IOStats{})
	require.NoError(t, res.Error)
	pool.TryRecycle(ctx, r, true)
	require.Equal(t, 1, pool.PausedRunnerCount())

	r, err = pool.Get(ctx, task)
	require.NoError(t, err)
	err = r.PrepareForTask(ctx)
	require.NoError(t, err)
	pausedBeforeRun := ctr.Paused
	res = r.Run(ctx, &repb.IOStats{})
	require.NoError(t, res.Error)

	assert.True(t, pausedBeforeRun)
	assert.False(t, pausedDuringExec)
}

func TestRecycledRunnerUnpauseError(t *testing.T) {
	env := newTestEnv(t)
	cfg := noLimitsCfg()
	ctr := NewFakeContainer()
	execCount := 0
	ctr.ExecFunc = func(ctx context.Context) *interfaces.CommandResult {
		execCount++
		return &interfaces.CommandResult{}
	}
	cfg.ContainerProvider = providerFunc(func(ctx context.Context, args *container.Init) (container.CommandContainer, error) {
		return ctr, nil
	})
	pool := newRunnerPool(t, env, cfg)
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")
	task := newTask()
	r, err := pool.Get(ctx, task)
	require.NoError(t, err)
	res := r.Run(ctx, &repb.IOStats{})
	require.NoError(t, res.Error)
	pool.TryRecycle(ctx, r, true)
	require.Equal(t, 1, pool.PausedRunnerCount())

	ctr.UnpauseError = fmt.Errorf("test unpause error")
	r, err = pool.Get(ctx, task)
	require.NoError(t, err)
	res = r.Run(ctx, &repb.IOStats{})

	assert.True(t, status.IsUnavailableError(res.Error), "want Unavailable, got %+#v", res.Error)
	assert.Equal(t, 1, execCount, "the second task should not run")
}

func TestUploadOutputsPausesContainer(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		writesHostWorkspace   bool
		wantPausedAfterUpload bool
	}{
		{
			name:                  "should pause before upload if container writes to host workspace",
			writesHostWorkspace:   true,
			wantPausedAfterUpload: true,
		},
		{
			name:                  "should keep running during upload if container does not write to host workspace",
			writesHostWorkspace:   false,
			wantPausedAfterUpload: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newTestEnv(t)
			_, runServer, lis := testenv.RegisterLocalGRPCServer(t, env)
			testcache.Setup(t, env, lis)
			go runServer()
			cfg := noLimitsCfg()
			ctr := NewFakeContainer()
			ctr.WritesHostWorkspace = tc.writesHostWorkspace
			cfg.ContainerProvider = providerFunc(func(ctx context.Context, args *container.Init) (container.CommandContainer, error) {
				return ctr, nil
			})
			pool := newRunnerPool(t, env, cfg)
			ctx := withAuthenticatedUser(t, context.Background(), env, "US1")
			r, err := pool.Get(ctx, newTask())
			require.NoError(t, err)
			err = r.PrepareForTask(ctx)
			require.NoError(t, err)
			res := r.Run(ctx, &repb.IOStats{})
			require.NoError(t, res.Error)

			err = r.UploadOutputs(ctx, &repb.IOStats{}, &repb.ExecuteResponse{Result: &repb.ActionResult{}}, res)
			require.NoError(t, err)
			pausedAfterUpload := ctr.Paused
			pool.TryRecycle(ctx, r, true)

			assert.Equal(t, tc.wantPausedAfterUpload, pausedAfterUpload)
			assert.True(t, ctr.Paused)
			assert.Equal(t, 1, pool.PausedRunnerCount())
		})
	}
}

func TestUploadOutputsPausesContainerBeforeReadingWorkspace(t *testing.T) {
	env := newTestEnv(t)
	_, runServer, lis := testenv.RegisterLocalGRPCServer(t, env)
	testcache.Setup(t, env, lis)
	go runServer()
	cfg := noLimitsCfg()
	ctr := NewFakeContainer()
	ctr.WritesHostWorkspace = true
	cfg.ContainerProvider = providerFunc(func(ctx context.Context, args *container.Init) (container.CommandContainer, error) {
		return ctr, nil
	})
	pool := newRunnerPool(t, env, cfg)
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")
	task := newTask()
	task.ExecutionTask.Command.OutputPaths = []string{"out.txt"}
	r, err := get(ctx, pool, task)
	require.NoError(t, err)
	// Create the output file when the container is paused, so that the upload
	// only finds the file if it reads the workspace after the pause.
	ctr.PauseFunc = func() {
		testfs.WriteFile(t, r.Workspace.Path(), "out.txt", "output")
	}
	err = r.PrepareForTask(ctx)
	require.NoError(t, err)
	res := r.Run(ctx, &repb.IOStats{})
	require.NoError(t, res.Error)

	rsp := &repb.ExecuteResponse{Result: &repb.ActionResult{}}
	err = r.UploadOutputs(ctx, &repb.IOStats{}, rsp, res)
	require.NoError(t, err)
	var uploadedPaths []string
	for _, f := range rsp.GetResult().GetOutputFiles() {
		uploadedPaths = append(uploadedPaths, f.GetPath())
	}

	assert.Equal(t, []string{"out.txt"}, uploadedPaths)
}

func TestUploadOutputsPausesReusedContainer(t *testing.T) {
	env := newTestEnv(t)
	_, runServer, lis := testenv.RegisterLocalGRPCServer(t, env)
	testcache.Setup(t, env, lis)
	go runServer()
	cfg := noLimitsCfg()
	ctr := NewFakeContainer()
	ctr.WritesHostWorkspace = true
	cfg.ContainerProvider = providerFunc(func(ctx context.Context, args *container.Init) (container.CommandContainer, error) {
		return ctr, nil
	})
	pool := newRunnerPool(t, env, cfg)
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")
	r1, err := pool.Get(ctx, newTask())
	require.NoError(t, err)
	err = r1.PrepareForTask(ctx)
	require.NoError(t, err)
	res := r1.Run(ctx, &repb.IOStats{})
	require.NoError(t, res.Error)
	err = r1.UploadOutputs(ctx, &repb.IOStats{}, &repb.ExecuteResponse{Result: &repb.ActionResult{}}, res)
	require.NoError(t, err)
	pool.TryRecycle(ctx, r1, true)
	require.Equal(t, 1, pool.PausedRunnerCount())

	r2, err := pool.Get(ctx, newTask())
	require.NoError(t, err)
	require.Same(t, r1, r2)
	err = r2.PrepareForTask(ctx)
	require.NoError(t, err)
	res = r2.Run(ctx, &repb.IOStats{})
	require.NoError(t, res.Error)
	pausedAfterRun := ctr.Paused
	err = r2.UploadOutputs(ctx, &repb.IOStats{}, &repb.ExecuteResponse{Result: &repb.ActionResult{}}, res)
	require.NoError(t, err)
	pausedAfterUpload := ctr.Paused

	assert.False(t, pausedAfterRun)
	assert.True(t, pausedAfterUpload)
}

func TestUploadOutputsDoesNotPauseNonRecycledRunner(t *testing.T) {
	env := newTestEnv(t)
	_, runServer, lis := testenv.RegisterLocalGRPCServer(t, env)
	testcache.Setup(t, env, lis)
	go runServer()
	cfg := noLimitsCfg()
	ctr := NewFakeContainer()
	ctr.WritesHostWorkspace = true
	cfg.ContainerProvider = providerFunc(func(ctx context.Context, args *container.Init) (container.CommandContainer, error) {
		return ctr, nil
	})
	pool := newRunnerPool(t, env, cfg)
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")
	task := newTask()
	task.ExecutionTask.Command.Platform.Properties = []*repb.Platform_Property{
		{Name: recycleRunnerPropertyName, Value: "false"},
	}
	r, err := pool.Get(ctx, task)
	require.NoError(t, err)
	err = r.PrepareForTask(ctx)
	require.NoError(t, err)
	res := r.Run(ctx, &repb.IOStats{})
	require.NoError(t, res.Error)

	err = r.UploadOutputs(ctx, &repb.IOStats{}, &repb.ExecuteResponse{Result: &repb.ActionResult{}}, res)
	require.NoError(t, err)
	pausedAfterUpload := ctr.Paused

	assert.False(t, pausedAfterUpload)
}

func TestUploadOutputsPauseError(t *testing.T) {
	for _, tc := range []struct {
		name         string
		removeError  error
		wantErr      bool
		wantUploaded bool
	}{
		{
			name:         "should upload outputs if container removal succeeds",
			removeError:  nil,
			wantErr:      false,
			wantUploaded: true,
		},
		{
			name:         "should fail without uploading if container removal fails",
			removeError:  fmt.Errorf("test remove error"),
			wantErr:      true,
			wantUploaded: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newTestEnv(t)
			_, runServer, lis := testenv.RegisterLocalGRPCServer(t, env)
			testcache.Setup(t, env, lis)
			go runServer()
			cfg := noLimitsCfg()
			ctr := NewFakeContainer()
			ctr.WritesHostWorkspace = true
			ctr.PauseError = fmt.Errorf("test pause error")
			ctr.RemoveError = tc.removeError
			cfg.ContainerProvider = providerFunc(func(ctx context.Context, args *container.Init) (container.CommandContainer, error) {
				return ctr, nil
			})
			pool := newRunnerPool(t, env, cfg)
			ctx := withAuthenticatedUser(t, context.Background(), env, "US1")
			r, err := pool.Get(ctx, newTask())
			require.NoError(t, err)
			err = r.PrepareForTask(ctx)
			require.NoError(t, err)
			res := r.Run(ctx, &repb.IOStats{})
			require.NoError(t, res.Error)

			rsp := &repb.ExecuteResponse{Result: &repb.ActionResult{}}
			err = r.UploadOutputs(ctx, &repb.IOStats{}, rsp, res)
			removeCalledAfterUpload := false
			select {
			case <-ctr.Removed:
				removeCalledAfterUpload = true
			default:
			}
			uploaded := rsp.GetResult().GetStdoutDigest() != nil
			// Clear the pause error so that TryRecycle could pause the container
			// and pool the runner. The runner should stay out of the pool
			// anyway, because the pause failed during the upload.
			ctr.PauseError = nil
			pool.TryRecycle(ctx, r, true)

			if tc.wantErr {
				assert.True(t, status.IsUnavailableError(err), "want Unavailable, got %+#v", err)
			} else {
				assert.NoError(t, err)
			}
			assert.True(t, removeCalledAfterUpload)
			assert.Equal(t, tc.wantUploaded, uploaded)
			assert.Equal(t, 0, pool.PausedRunnerCount())
		})
	}
}

func TestRunnerCrashedExitCodes(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		runnerCrashedExitCodesProp string
		script                     string
		wantDoNotRecycle           bool
	}{
		{
			name:                       "PropEmpty/Exit0/ShouldRecyle",
			runnerCrashedExitCodesProp: "",
			script:                     "exit 0",
			wantDoNotRecycle:           false,
		},
		{
			name:                       "PropEmpty/Exit11/ShouldRecyle",
			runnerCrashedExitCodesProp: "",
			script:                     "exit 11",
			wantDoNotRecycle:           false,
		},
		{
			name:                       "PropSetTo11/Exit11/ShouldNotRecycle",
			runnerCrashedExitCodesProp: "11",
			script:                     "exit 11",
			wantDoNotRecycle:           true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newTestEnv(t)
			pool := newRunnerPool(t, env, noLimitsCfg())
			ctx := withAuthenticatedUser(t, context.Background(), env, "US1")
			task := newTask()
			cmd := task.ExecutionTask.Command
			cmd.Platform.Properties = append(cmd.Platform.Properties, &repb.Platform_Property{
				Name:  "runner-crashed-exit-codes",
				Value: tc.runnerCrashedExitCodesProp,
			})
			task.ExecutionTask.Command.Arguments = []string{
				"sh", "-c", tc.script,
			}
			r, err := pool.Get(ctx, task)
			require.NoError(t, err)
			res := r.Run(ctx, &repb.IOStats{})
			assert.Equal(t, tc.wantDoNotRecycle, res.DoNotRecycle)
		})
	}
}

func TestRunUnder_WithRealWrapperScript(t *testing.T) {
	// Create a wrapper script that records it was called and then exec's the wrapped command.
	wrapperDir := testfs.MakeTempDir(t)
	wrapperPath := testfs.WriteFile(t, wrapperDir, "wrapper.sh", "#!/bin/sh\nprintf 'WRAPPER_CALLED\\n'\nexec \"$@\"\n")
	testfs.MakeExecutable(t, wrapperDir, "wrapper.sh")

	env := newTestEnv(t)
	pool := newRunnerPool(t, env, noLimitsCfg())
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")

	task := newTask()
	task.ExecutionTask.Command.Arguments = []string{"sh", "-c", "printf 'ORIGINAL_CALLED\\n'"}
	task.ExecutionTask.Command.Platform.Properties = append(
		task.ExecutionTask.Command.Platform.Properties,
		&repb.Platform_Property{
			Name:  platform.RunUnderPropertyName,
			Value: wrapperPath,
		},
	)

	r, err := pool.Get(ctx, task)
	require.NoError(t, err)
	res := r.Run(ctx, &repb.IOStats{})

	require.NoError(t, res.Error)
	assert.Equal(t, 0, res.ExitCode)
	assert.Equal(t, "WRAPPER_CALLED\nORIGINAL_CALLED\n", string(res.Stdout),
		"wrapper should be invoked first, then the original command")
}

func TestTransientErrorExitCodes(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		transientErrorExitCodesProp string
		script                      string
		wantExitCode                int
		wantUnavailableError        bool
	}{
		{
			name:                        "PropEmpty/Exit0/NoError",
			transientErrorExitCodesProp: "",
			script:                      "exit 0",
			wantExitCode:                0,
			wantUnavailableError:        false,
		},
		{
			name:                        "PropEmpty/Exit11/NoError",
			transientErrorExitCodesProp: "",
			script:                      "exit 11",
			wantExitCode:                11,
			wantUnavailableError:        false,
		},
		{
			name:                        "PropSetTo11/Exit11/UnavailableError",
			transientErrorExitCodesProp: "11",
			script:                      "exit 11",
			wantExitCode:                commandutil.NoExitCode,
			wantUnavailableError:        true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newTestEnv(t)
			pool := newRunnerPool(t, env, noLimitsCfg())
			ctx := withAuthenticatedUser(t, context.Background(), env, "US1")
			task := newTask()
			cmd := task.ExecutionTask.Command
			cmd.Platform.Properties = append(cmd.Platform.Properties, &repb.Platform_Property{
				Name:  "transient-error-exit-codes",
				Value: tc.transientErrorExitCodesProp,
			})
			task.ExecutionTask.Command.Arguments = []string{
				"sh", "-c", tc.script,
			}
			r, err := pool.Get(ctx, task)
			require.NoError(t, err)
			res := r.Run(ctx, &repb.IOStats{})
			require.Equal(t, tc.wantExitCode, res.ExitCode)
			if tc.wantUnavailableError {
				require.True(t, status.IsUnavailableError(res.Error), "want Unavailable, got %+#v", res.Error)
			} else {
				require.Nil(t, res.Error)
			}
		})
	}
}

func TestRun_ContainerPanic_PropagatesOriginalPanic(t *testing.T) {
	env := newTestEnv(t)
	cfg := noLimitsCfg()
	cfg.ContainerProvider = providerFunc(func(ctx context.Context, args *container.Init) (container.CommandContainer, error) {
		ctr := NewFakeContainer()
		ctr.ExecFunc = func(context.Context) *interfaces.CommandResult { panic("test-container-panic") }
		return ctr, nil
	})
	pool := newRunnerPool(t, env, cfg)
	ctx := withAuthenticatedUser(t, context.Background(), env, "US1")
	r, err := pool.Get(ctx, newTask())
	require.NoError(t, err)

	var recovered any
	func() {
		defer func() { recovered = recover() }()
		r.Run(ctx, &repb.IOStats{})
	}()

	require.Equal(t, "test-container-panic", recovered)
}

func TestFirecrackerDeferredCleanup(t *testing.T) {
	for name, result := range map[string]*interfaces.CommandResult{
		"ok":     {Stdout: []byte("output")},
		"error":  commandutil.ErrorResult(status.UnavailableError("run failed")),
		"cancel": commandutil.ErrorResult(context.Canceled),
		"exit":   {ExitCode: 1},
	} {
		t.Run(name, func(t *testing.T) {
			flags.Set(t, "executor.enable_firecracker", true)
			env := newTestEnv(t)
			cfg := noLimitsCfg()
			ctr := NewFakeContainer()
			ctr.Isolation = "firecracker"
			ctr.Result = result
			started := make(chan error, 1)
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			ctr.RemoveFunc = func(ctx context.Context) { started <- ctx.Err(); <-release }
			cfg.ContainerProvider = providerFunc(func(context.Context, *container.Init) (container.CommandContainer, error) { return ctr, nil })
			pool := newRunnerPool(t, env, cfg)
			ctx, cancel := context.WithCancel(withAuthenticatedUser(t, t.Context(), env, "US1"))
			defer cancel()
			task := newTask()
			task.ExecutionTask.Command.Platform.Properties = []*repb.Platform_Property{
				{Name: "workload-isolation-type", Value: "firecracker"},
				{Name: recycleRunnerPropertyName, Value: "false"},
			}
			r, err := pool.Get(ctx, task)
			require.NoError(t, err)
			require.Same(t, result, r.Run(ctx, &repb.IOStats{}))
			select {
			case <-started:
				t.Fatal("cleanup started before finalization")
			default:
			}
			cancel()
			done := make(chan struct{})
			go func() { pool.TryRecycle(ctx, r, false); close(done) }()
			select {
			case err := <-started:
				require.NoError(t, err)
			case <-time.After(10 * time.Second):
				t.Fatal("cleanup did not start")
			}
			select {
			case <-done:
				t.Fatal("finalization returned before VM cleanup")
			default:
			}
			unblock()
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("finalization did not finish")
			}
			pool.Wait()
			require.Zero(t, pool.RunnerCount())
		})
	}
}

func TestRunnerCleanupLifecycle(t *testing.T) {
	for _, tc := range []struct {
		name, isolation   string
		recycle, workflow bool
	}{
		{name: "bare one-shot", isolation: "none"},
		{name: "firecracker one-shot", isolation: "firecracker"},
		{name: "firecracker workflow one-shot", isolation: "firecracker", workflow: true},
		{name: "bare recycled", isolation: "none", recycle: true},
		{name: "firecracker recycled", isolation: "firecracker", recycle: true},
		{name: "workflow recycled", isolation: "firecracker", recycle: true, workflow: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags.Set(t, "executor.enable_firecracker", tc.isolation == "firecracker")
			flags.Set(t, "executor.enable_remote_snapshot_sharing", false)
			env := newTestEnv(t)
			cfg := noLimitsCfg()
			ctr := NewFakeContainer()
			ctr.Isolation = tc.isolation
			ctr.Result = &interfaces.CommandResult{Stdout: []byte("Run")}
			ctr.ExecFunc = func(context.Context) *interfaces.CommandResult {
				return &interfaces.CommandResult{Stdout: []byte("Exec")}
			}
			cfg.ContainerProvider = providerFunc(func(context.Context, *container.Init) (container.CommandContainer, error) { return ctr, nil })
			pool := newRunnerPool(t, env, cfg)
			ctx := withAuthenticatedUser(t, t.Context(), env, "US1")
			task := newTask()
			task.ExecutionTask.Command.Platform.Properties = []*repb.Platform_Property{
				{Name: "workload-isolation-type", Value: tc.isolation},
				{Name: recycleRunnerPropertyName, Value: fmt.Sprint(tc.recycle)},
			}
			if tc.workflow {
				task.ExecutionTask.Command.Platform.Properties = append(task.ExecutionTask.Command.Platform.Properties, &repb.Platform_Property{Name: "workflow-id", Value: "WF1"})
			}
			r, err := pool.Get(ctx, task)
			require.NoError(t, err)
			res := r.Run(ctx, &repb.IOStats{})
			require.NoError(t, res.Error)
			want := "Exec"
			if !tc.recycle {
				want = "Run"
			}
			require.Equal(t, want, string(res.Stdout))
			require.False(t, ctr.Paused)
			select {
			case <-ctr.Removed:
				t.Fatal("removed before finalization")
			default:
			}
			pool.TryRecycle(ctx, r, true)
			require.Equal(t, tc.recycle, ctr.Paused)
			// Recycled firecracker runners are snapshotted and removed, but
			// recycled bare runners stay paused in the pool, so pool.Wait()
			// would block on them.
			if tc.recycle && tc.isolation != "firecracker" {
				require.Equal(t, 1, pool.PausedRunnerCount())
				reused, err := pool.Get(ctx, task)
				require.NoError(t, err)
				require.Same(t, r, reused)
				require.NoError(t, reused.PrepareForTask(ctx))
				require.NoError(t, reused.Run(ctx, &repb.IOStats{}).Error)
				require.False(t, ctr.Paused)
			} else {
				pool.Wait()
				require.Zero(t, pool.RunnerCount())
				select {
				case <-ctr.Removed:
				default:
					t.Fatal("container not removed")
				}
			}
		})
	}
}
