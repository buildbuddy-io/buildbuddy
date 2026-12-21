package remote_execution_test

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/commandutil"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/oom"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/scheduling/scheduler_server"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/tasksize"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/test/integration/remote_execution/rbetest"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/buildbuddy_enterprise"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/testexecutor"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/testredis"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/execution"
	"github.com/buildbuddy-io/buildbuddy/server/build_event_protocol/build_event_handler"
	"github.com/buildbuddy-io/buildbuddy/server/build_event_publisher"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/cachetools"
	"github.com/buildbuddy-io/buildbuddy/server/resources"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testbazel"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testfs"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testmetrics"
	"github.com/buildbuddy-io/buildbuddy/server/util/bazel"
	"github.com/buildbuddy-io/buildbuddy/server/util/grpc_client"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/platform"
	"github.com/buildbuddy-io/buildbuddy/server/util/rexec"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/go-redis/redis/v8"
	"github.com/google/go-cmp/cmp"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/timestamppb"

	bespb "github.com/buildbuddy-io/buildbuddy/proto/build_event_stream"
	espb "github.com/buildbuddy-io/buildbuddy/proto/execution_stats"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	scpb "github.com/buildbuddy-io/buildbuddy/proto/scheduler"
)

const (
	maxSchedulerAttempts = 5
)

func TestSimpleCommandWithNonZeroExitCode(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)

	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	cmd := rbe.ExecuteCustomCommand("sh", "-c", "echo hello && echo bye >&2 && exit 5")
	res := cmd.Wait()

	assert.Equal(t, 5, res.ExitCode, "exit code should be propagated")
	assert.Equal(t, "hello\n", res.Stdout, "stdout should be propagated")
	assert.Equal(t, "bye\n", res.Stderr, "stderr should be propagated")
	assert.Equal(t, []repb.ExecutionProgress_ExecutionState{
		repb.ExecutionProgress_PULLING_CONTAINER_IMAGE,
		repb.ExecutionProgress_DOWNLOADING_INPUTS,
		repb.ExecutionProgress_EXECUTING_COMMAND,
		repb.ExecutionProgress_UPLOADING_OUTPUTS,
	}, getProgressStates(t, cmd), "command progress states")
}

func TestActionResultCacheWithSuccessfulAction(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)

	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}
	invocationID := "testabc123"
	cmd := rbe.Execute(&repb.Command{
		Arguments: []string{"echo"},
		Platform:  platform,
	}, &rbetest.ExecuteOpts{
		InvocationID: invocationID,
	})

	res := cmd.Wait()
	assert.Equal(t, 0, res.ExitCode, "exit code should be propagated")

	_, err := cachetools.GetActionResult(context.Background(), rbe.GetActionResultStorageClient(), cmd.GetActionResourceName())
	assert.NoError(t, err)
}

func TestActionResultCacheWithFailedAction(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)

	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}
	invocationID := "testabc123"
	cmd := rbe.Execute(&repb.Command{
		Arguments: []string{"sh", "-c", "echo hello && echo bye >&2 && exit 5"},
		Platform:  platform,
	}, &rbetest.ExecuteOpts{
		InvocationID: invocationID,
	})

	res := cmd.Wait()
	assert.Equal(t, 5, res.ExitCode, "exit code should be propagated")

	ctx := context.Background()
	// ExecuteResponse should eventually be cached (this can happen in the
	// background since it's only used to power the Execution page, and is not
	// strictly needed by the RE client).
	execRes := waitForCachedExecuteResponse(ctx, t, rbe, res)
	assert.Equal(t, int32(5), execRes.GetResult().GetExitCode(), "exit code should be set in action result")
	stdout, stderr, err := rbe.GetStdoutAndStderr(ctx, execRes.GetResult(), res.InstanceName)
	require.NoError(t, err)
	assert.Equal(t, "hello\n", stdout, "stdout should be propagated")
	assert.Equal(t, "bye\n", stderr, "stderr should be propagated")

	// Verify that it returns NotFound error when looking up action result with unmodified
	// action digest when the action failed.
	_, err = cachetools.GetActionResult(ctx, rbe.GetActionResultStorageClient(), cmd.GetActionResourceName())
	assert.True(t, status.IsNotFoundError(err))
}

func TestSimpleCommandWithZeroExitCode(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)

	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	cmd := rbe.ExecuteCustomCommand("sh", "-c", "echo hello && echo bye >&2")
	res := cmd.Wait()

	assert.Equal(t, 0, res.ExitCode, "exit code should be propagated")
	assert.Equal(t, "hello\n", res.Stdout, "stdout should be propagated")
	assert.Equal(t, "bye\n", res.Stderr, "stderr should be propagated")
}

func TestSimpleCommand_Timeout_StdoutStderrStillVisible(t *testing.T) {
	ctx := context.Background()
	rbe := rbetest.NewRBETestEnv(t)
	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)
	initialTaskCount := testmetrics.CounterValue(t, metrics.RemoteExecutionTasksStartedCount)
	invocationID := "testabc123"

	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}
	cmd := rbe.Execute(
		&repb.Command{Arguments: []string{"sh", "-c", `
			echo >&1 ExampleStdout
			echo >&2 ExampleStderr
      # Wait for context to be canceled
			sleep 100
		`},
			Platform: platform,
		},
		&rbetest.ExecuteOpts{
			ActionTimeout: 750 * time.Millisecond,
			InvocationID:  invocationID,
		},
	)
	res := cmd.MustTerminateAbnormally()

	require.True(t, status.IsDeadlineExceededError(res.Err), "expected DeadlineExceeded, got: %s", res.Err)
	ar := res.ActionResult
	assert.Less(t, ar.GetExitCode(), int32(0), "expecting exit code < 0 since command did not exit normally")
	stdout, stderr, err := rbe.GetStdoutAndStderr(ctx, ar, "")
	require.NoError(t, err)
	assert.Equal(t, "ExampleStdout\n", stdout, "stdout should be propagated")
	assert.Equal(t, "ExampleStderr\n", stderr, "stderr should be propagated")
	taskCount := testmetrics.CounterValue(t, metrics.RemoteExecutionTasksStartedCount)
	assert.Equal(t, 1, int(taskCount-initialTaskCount), "unexpected number of tasks started")
	execRes, err := execution.GetCachedExecuteResponse(ctx, rbe.GetActionResultStorageClient(), res.ID)
	require.NoError(t, err)
	// The ExecuteResponse will have auxiliary metadata, while the ActionResult will not.
	assert.NotEmpty(t, execRes.GetResult().GetExecutionMetadata().GetAuxiliaryMetadata())
	execRes.GetResult().GetExecutionMetadata().AuxiliaryMetadata = nil
	assert.Empty(
		t,
		cmp.Diff(res.ActionResult, execRes.GetResult(), protocmp.Transform()),
		"failed action result should match what was sent in the ExecuteResponse")
}

func TestSimpleCommand_Abort_ReturnsExecutionError(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)
	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)
	initialTaskCount := testmetrics.CounterValue(t, metrics.RemoteExecutionTasksStartedCount)

	cmd := rbe.ExecuteCustomCommand("sh", "-c", `
		echo >&2 "Debug message to help diagnose abort()"
		kill -ABRT $$
	`)
	res := cmd.MustTerminateAbnormally()
	err := res.Err

	// TODO(bduffany): Aborted probably makes a bit more sense here
	assert.True(t, status.IsResourceExhaustedError(err), "expecting ResourceExhausted error but got: %s", err)
	assert.Contains(t, err.Error(), fmt.Sprintf("signal: %s", syscall.SIGABRT))
	assert.Equal(t, "Debug message to help diagnose abort()\n", res.Stderr)
	taskCount := testmetrics.CounterValue(t, metrics.RemoteExecutionTasksStartedCount)
	// The executor thinks this is a Bazel task, so will let bazel retry.
	assert.Equal(t, 1, int(taskCount-initialTaskCount), "unexpected number of tasks started")
}

func TestWorkflowCommand_InternalError_RetriedByScheduler(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)
	rbe.AddBuildBuddyServer()
	errResult := commandutil.ErrorResult(status.InternalError("test error message"))
	rbe.AddExecutorWithOptions(t, &rbetest.ExecutorOptions{
		RunInterceptor: rbetest.AlwaysReturn(errResult),
	})
	initialTaskCount := testmetrics.CounterValue(t, metrics.RemoteExecutionTasksStartedCount)

	// Args here don't matter since we stub out the result, but the CI runner
	// command identifies this as a CI runner task.
	cmd := rbe.ExecuteCustomCommand("./buildbuddy_ci_runner", "...")
	err := cmd.MustFailAfterSchedulerRetry()

	require.True(t, status.IsInternalError(err), "expected Internal error, got: %s", err)
	require.Contains(t, err.Error(), "test error message")
	taskCount := testmetrics.CounterValue(t, metrics.RemoteExecutionTasksStartedCount)
	assert.Equal(t, maxSchedulerAttempts, int(taskCount-initialTaskCount), "scheduler should have retried the task")
}

func TestWorkflowCommand_ExecutorShutdown_RetriedByScheduler(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)
	rbe.AddBuildBuddyServer()
	errResult := commandutil.ErrorResult(commandutil.ErrSIGKILL)
	rbe.AddExecutorWithOptions(t, &rbetest.ExecutorOptions{
		RunInterceptor: rbetest.AlwaysReturn(errResult),
	})
	initialTaskCount := testmetrics.CounterValue(t, metrics.RemoteExecutionTasksStartedCount)

	// Args here don't matter since we stub out the result, but the CI runner
	// command identifies this as a CI runner task.
	cmd := rbe.ExecuteCustomCommand("./buildbuddy_ci_runner", "...")
	err := cmd.MustFailAfterSchedulerRetry()

	require.Contains(t, err.Error(), "command was terminated by SIGKILL, likely due to executor shutdown or OOM")
	taskCount := testmetrics.CounterValue(t, metrics.RemoteExecutionTasksStartedCount)
	assert.Equal(t, maxSchedulerAttempts, int(taskCount-initialTaskCount), "scheduler should have retried the task")
}

func TestTimeoutAlwaysReturnsDeadlineExceeded(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)
	rbe.AddBuildBuddyServer()
	rbe.AddExecutorWithOptions(t, &rbetest.ExecutorOptions{
		RunInterceptor: func(ctx context.Context, original rbetest.RunFunc) *interfaces.CommandResult {
			// Wait for the action timeout to pass
			<-ctx.Done()
			// Intentionally return Unavailable despite the context deadline being
			// exceeded, to test that Container implementations should not have to
			// worry too much about the exact error returned when there is a timeout.
			wrappedErr := status.UnavailableErrorf("wrapped error: %s", ctx.Err())
			return commandutil.ErrorResult(wrappedErr)
		},
	})
	initialTaskCount := testmetrics.CounterValue(t, metrics.RemoteExecutionTasksStartedCount)

	opts := &rbetest.ExecuteOpts{ActionTimeout: 1 * time.Millisecond}
	// Note: The actual command here doesn't matter since we override the response.
	cmd := rbe.Execute(
		&repb.Command{
			Arguments: []string{"sh", "-c", "exit 0"},
			Platform: &repb.Platform{
				Properties: []*repb.Platform_Property{
					{Name: "OSFamily", Value: runtime.GOOS},
					{Name: "Arch", Value: runtime.GOARCH},
				},
			},
		},
		opts,
	)
	res := cmd.MustTerminateAbnormally()

	assert.True(t, status.IsDeadlineExceededError(res.Err), "expected DeadlineExceeded, got: %s", res.Err)
	taskCount := testmetrics.CounterValue(t, metrics.RemoteExecutionTasksStartedCount)
	assert.Equal(t, 1, int(taskCount-initialTaskCount), "unexpected attempt count")
}

func TestSimpleCommandWithExecutorAuthorizationEnabled(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)

	rbe.AddBuildBuddyServerWithOptions(&rbetest.BuildBuddyServerOptions{
		SchedulerServerOptions: scheduler_server.Options{
			RequireExecutorAuthorization: true,
		},
	})
	rbe.AddExecutorWithOptions(t, &rbetest.ExecutorOptions{
		Name:   "executor",
		APIKey: rbe.APIKey1,
	})

	cmd := rbe.ExecuteCustomCommand("sh", "-c", "echo hello && echo bye >&2")
	cmd.Wait()
}

func TestSimpleCommand_RunnerReuse_CanReadPreviouslyWrittenFileButNotOutputDirs(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)

	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "container-image", Value: "none"},
			{Name: "recycle-runner", Value: "true"},
			{Name: "preserve-workspace", Value: "true"},
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}

	// Note: authentication is required for workspace reuse, currently.
	opts := &rbetest.ExecuteOpts{APIKey: rbe.APIKey1}

	cmd := rbe.Execute(&repb.Command{
		Arguments: []string{
			"touch", "output.txt", "undeclared_output.txt", "output_dir/output.txt",
		},
		Platform:          platform,
		OutputDirectories: []string{"output_dir"},
		OutputFiles:       []string{"output.txt"},
	}, opts)
	cmd.Wait()

	cmd = rbe.Execute(&repb.Command{
		Arguments: []string{
			"ls", "output.txt", "undeclared_output.txt", "output_dir/output.txt",
		},
		Platform: platform,
	}, opts)
	res := cmd.Wait()

	assert.Equal(
		t, "undeclared_output.txt\n", res.Stdout,
		"should be able to read undeclared outputs but not other outputs")
}

func TestSimpleCommand_RunnerReuse_ReLinksFilesFromFileCache(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)

	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	tmpDir := testfs.MakeTempDir(t)
	testfs.WriteAllFileContents(t, tmpDir, map[string]string{
		"f1.input": "A",
		"f2.input": "B",
	})
	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "container-image", Value: "none"},
			{Name: "recycle-runner", Value: "true"},
			{Name: "preserve-workspace", Value: "true"},
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}
	opts := &rbetest.ExecuteOpts{InputRootDir: tmpDir, APIKey: rbe.APIKey1}

	cmd := rbe.Execute(&repb.Command{
		Arguments: []string{"cat", "f1.input", "f2.input"},
		Platform:  platform,
	}, opts)
	res := cmd.Wait()

	require.Equal(t, "AB", res.Stdout)

	tmpDir = testfs.MakeTempDir(t)
	testfs.WriteAllFileContents(t, tmpDir, map[string]string{
		// Overwrite "a.input" with "B" so that we attempt to link over "a.input"
		// from the filecache ("B" should exist in the filecache since it was
		// present as "b.input" in the previous action).
		"f1.input": "B",
	})
	opts = &rbetest.ExecuteOpts{InputRootDir: tmpDir, APIKey: rbe.APIKey1}

	cmd = rbe.Execute(&repb.Command{
		Arguments: []string{"cat", "f1.input", "f2.input"},
		Platform:  platform,
	}, opts)
	res = cmd.Wait()

	// If this still equals "A" then we probably didn't properly delete
	// "a.input" before linking it from FileCache.
	require.Equal(t, "BB", res.Stdout)
}

func TestSimpleCommand_RunnerReuse_ReLinksFilesFromDuplicateInputs(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)

	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	tmpDir := testfs.MakeTempDir(t)
	testfs.WriteAllFileContents(t, tmpDir, map[string]string{
		"f1.input": "A",
		"f2.input": "A",
	})
	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "container-image", Value: "none"},
			{Name: "recycle-runner", Value: "true"},
			{Name: "preserve-workspace", Value: "true"},
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}
	opts := &rbetest.ExecuteOpts{InputRootDir: tmpDir, APIKey: rbe.APIKey1}

	cmd := rbe.Execute(&repb.Command{
		Arguments: []string{"cat", "f1.input", "f2.input"},
		Platform:  platform,
	}, opts)
	res := cmd.Wait()

	require.Equal(t, "AA", res.Stdout)

	tmpDir = testfs.MakeTempDir(t)
	testfs.WriteAllFileContents(t, tmpDir, map[string]string{
		"f1.input": "B",
		"f2.input": "B",
	})
	opts = &rbetest.ExecuteOpts{InputRootDir: tmpDir, APIKey: rbe.APIKey1}

	cmd = rbe.Execute(&repb.Command{
		Arguments: []string{"cat", "f1.input", "f2.input"},
		Platform:  platform,
	}, opts)
	res = cmd.Wait()

	// If either of these is equal to "A" then we didn't properly link the file
	// from its duplicate.
	require.Equal(t, "BB", res.Stdout)
}

func TestSimpleCommand_RunnerReuse_MultipleExecutors_RoutesCommandToSameExecutor(t *testing.T) {
	// Set a long max scheduling delay and disable work-stealing to guarantee
	// affinity routing.
	flags.Set(t, "remote_execution.max_scheduling_delay", 24*time.Hour)
	flags.Set(t, "executor.excess_capacity_threshold", -1)
	ctx := context.Background()
	rbe := rbetest.NewRBETestEnv(t)

	rbe.AddBuildBuddyServers(3)
	rbe.AddExecutors(t, 10)

	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "recycle-runner", Value: "true"},
			{Name: "preserve-workspace", Value: "true"},
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
			{Name: "runner-recycling-max-wait", Value: "24h"},
		},
	}
	opts := &rbetest.ExecuteOpts{APIKey: rbe.APIKey1}
	ctx = rbe.WithAPIKey(ctx, rbe.APIKey1)

	// Note: output_paths are needed for affinity routing to work, and
	// output_paths are also deleted between runs. So we always write the
	// output to 'foo.out', and using a separate non-output path to check
	// for runner persistence.
	cmd := rbe.Execute(&repb.Command{
		Arguments: []string{"sh", "-ec", `
			touch foo.out
			echo foo > persistent.txt
		`},
		OutputPaths: []string{"foo.out"},
		Platform:    platform,
	}, opts)
	res := cmd.Wait()

	require.Equal(t, 0, res.ExitCode)

	execRes := waitForCachedExecuteResponse(ctx, t, rbe, res)
	auxMeta := getExecutionAuxiliaryMetadata(t, execRes)
	// Check runner task number - should be 1
	require.Equal(t, int64(1), auxMeta.GetRunnerMetadata().GetTaskNumber())
	runnerID := auxMeta.GetRunnerMetadata().GetRunnerId()
	// Runner ID is arbitrary, but should be nonempty
	require.NotEmpty(t, runnerID)

	rbetest.WaitForAnyPooledRunner(t, ctx)

	cmd = rbe.Execute(&repb.Command{
		Arguments: []string{"sh", "-ec", `
			touch foo.out
			stat persistent.txt
		`},
		OutputPaths: []string{"foo.out"},
		Platform:    platform,
	}, opts)
	res = cmd.Wait()

	require.Equal(t, "", res.Stderr)
	require.Equal(t, 0, res.ExitCode)

	execRes = waitForCachedExecuteResponse(ctx, t, rbe, res)
	auxMeta = getExecutionAuxiliaryMetadata(t, execRes)
	// Check task number - should be 2 now
	require.Equal(t, int64(2), auxMeta.GetRunnerMetadata().GetTaskNumber())
	// Runner ID should be the same as the previous one
	require.Equal(t, runnerID, auxMeta.GetRunnerMetadata().GetRunnerId())
}

func TestSimpleCommand_RunnerReuse_PoolSelectionViaHeader_RoutesCommandToSameExecutor(t *testing.T) {
	// Set a long max scheduling delay and disable work-stealing to guarantee
	// affinity routing.
	flags.Set(t, "remote_execution.max_scheduling_delay", 24*time.Hour)
	flags.Set(t, "executor.excess_capacity_threshold", -1)
	ctx := context.Background()
	rbe := rbetest.NewRBETestEnv(t)

	rbe.AddBuildBuddyServers(3)
	for range 5 {
		rbe.AddExecutorWithOptions(t, &rbetest.ExecutorOptions{Pool: "foo"})
	}

	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "recycle-runner", Value: "true"},
			{Name: "preserve-workspace", Value: "true"},
			{Name: "Pool", Value: "THIS_VALUE_SHOULD_BE_OVERRIDDEN"},
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
			{Name: "runner-recycling-max-wait", Value: "24h"},
		},
	}
	opts := &rbetest.ExecuteOpts{
		APIKey: rbe.APIKey1,
		RemoteHeaders: map[string]string{
			"x-buildbuddy-platform": "pool=foo",
		},
	}

	cmd := rbe.Execute(&repb.Command{
		Arguments: []string{"sh", "-ec", `
			touch foo.out
			echo foo > persistent.txt
		`},
		OutputPaths: []string{"foo.out"},
		Platform:    platform,
	}, opts)
	res := cmd.Wait()

	require.Equal(t, 0, res.ExitCode)

	rbetest.WaitForAnyPooledRunner(t, ctx)

	cmd = rbe.Execute(&repb.Command{
		Arguments: []string{"sh", "-ec", `
			touch foo.out
			stat persistent.txt
		`},
		OutputPaths: []string{"foo.out"},
		Platform:    platform,
	}, opts)
	res = cmd.Wait()

	require.Equal(t, "", res.Stderr)
	require.Equal(t, 0, res.ExitCode)
}

func TestSimpleCommandWithMultipleExecutors(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)

	rbe.AddBuildBuddyServer()
	rbe.AddExecutors(t, 5)

	cmd := rbe.ExecuteCustomCommand("sh", "-c", "echo hello && echo bye >&2")
	res := cmd.Wait()

	assert.Equal(t, 0, res.ExitCode, "exit code should be propagated")
	assert.Equal(t, "hello\n", res.Stdout, "stdout should be propagated")
	assert.Equal(t, "bye\n", res.Stderr, "stderr should be propagated")
}

func TestSimpleCommandWithPoolSelectionViaPlatformProp_Success(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)

	rbe.AddBuildBuddyServer()
	rbe.AddExecutorWithOptions(t, &rbetest.ExecutorOptions{Pool: "FOO"})

	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "Pool", Value: "Foo"},
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}
	opts := &rbetest.ExecuteOpts{}

	cmd := rbe.Execute(&repb.Command{
		Arguments: []string{
			"touch", "output.txt", "undeclared_output.txt", "output_dir/output.txt",
		},
		Platform:          platform,
		OutputDirectories: []string{"output_dir"},
		OutputFiles:       []string{"output.txt"},
	}, opts)
	res := cmd.Wait()

	require.Equal(t, 0, res.ExitCode)
}

func TestSimpleCommandWithPoolSelectionViaPlatformProp_Failure(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)
	rbe.AddBuildBuddyServer()
	rbe.AddExecutorWithOptions(t, &rbetest.ExecutorOptions{Pool: "bar"})
	initialTaskCount := testmetrics.CounterValue(t, metrics.RemoteExecutionTasksStartedCount)

	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "Pool", Value: "foo"},
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}
	opts := &rbetest.ExecuteOpts{}

	cmd := rbe.Execute(&repb.Command{
		Arguments: []string{
			"touch", "output.txt", "undeclared_output.txt", "output_dir/output.txt",
		},
		Platform:          platform,
		OutputDirectories: []string{"output_dir"},
		OutputFiles:       []string{"output.txt"},
	}, opts)
	err := cmd.MustFailToSchedule()

	require.Contains(t, err.Error(), `No registered executors in pool "foo"`)
	taskCount := testmetrics.CounterValue(t, metrics.RemoteExecutionTasksStartedCount)
	assert.Equal(t, 0, int(taskCount-initialTaskCount), "unexpected number of tasks started")
}

func TestSimpleCommandWithPoolSelectionViaHeader(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)

	rbe.AddBuildBuddyServer()
	rbe.AddExecutorWithOptions(t, &rbetest.ExecutorOptions{Pool: "foo"})
	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "Pool", Value: "THIS_VALUE_SHOULD_BE_OVERRIDDEN"},
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}
	opts := &rbetest.ExecuteOpts{
		RemoteHeaders: map[string]string{
			"x-buildbuddy-platform": "pool=foo",
		},
	}

	cmd := rbe.Execute(&repb.Command{
		Arguments: []string{
			"touch", "output.txt", "undeclared_output.txt", "output_dir/output.txt",
		},
		Platform:          platform,
		OutputDirectories: []string{"output_dir"},
		OutputFiles:       []string{"output.txt"},
	}, opts)
	res := cmd.Wait()

	require.Equal(t, 0, res.ExitCode)
}

func TestSimpleCommandWithOSArchPool_CaseInsensitive(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skipf("Test assumed running on linux")
	}
	rbe := rbetest.NewRBETestEnv(t)

	rbe.AddBuildBuddyServer()
	rbe.AddExecutorWithOptions(t, &rbetest.ExecutorOptions{Pool: "foo"})
	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "Pool", Value: "FoO"},
			// GOOS / GOARCH are normally lowercase, make sure uppercase
			// variants are treated equivalently.
			{Name: "OSFamily", Value: strings.ToUpper(runtime.GOOS)},
			{Name: "Arch", Value: strings.ToUpper(runtime.GOARCH)},
		},
	}

	cmd := rbe.Execute(&repb.Command{
		Arguments: []string{"pwd"},
		Platform:  platform,
	}, &rbetest.ExecuteOpts{})
	res := cmd.Wait()

	require.Equal(t, 0, res.ExitCode)
}

func TestSimpleCommand_DefaultWorkspacePermissions(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skipf("Test requires GNU stat")
	}

	rbe := rbetest.NewRBETestEnv(t)
	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	inputRoot := testfs.MakeTempDir(t)
	testfs.WriteAllFileContents(t, inputRoot, map[string]string{
		"input_dir/input.txt": "",
	})

	dirs := []string{
		".", "output_dir", "output_dir_parent", "output_dir_parent/output_dir_child",
		"output_file_parent", "input_dir",
	}

	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}

	cmd := rbe.Execute(&repb.Command{
		// %a %n prints perms in octal followed by the file name.
		Arguments:         append([]string{"stat", "--format", "%a %n"}, dirs...),
		OutputDirectories: []string{"output_dir", "output_dir_parent/output_dir_child"},
		OutputFiles:       []string{"output_file_parent/output.txt"},
		Platform:          platform,
	}, &rbetest.ExecuteOpts{InputRootDir: inputRoot})
	res := cmd.Wait()

	var expectedOutput strings.Builder
	for _, dir := range dirs {
		expectedOutput.WriteString("777 " + dir + "\n")
	}

	require.Equal(t, expectedOutput.String(), res.Stdout)
}

func TestSimpleCommand_NonrootWorkspacePermissions(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skipf("Test requires GNU stat")
	}

	rbe := rbetest.NewRBETestEnv(t)
	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}

	inputRoot := testfs.MakeTempDir(t)
	testfs.WriteAllFileContents(t, inputRoot, map[string]string{
		"input_dir/input.txt": "",
	})

	dirs := []string{
		".", "output_dir", "output_dir_parent", "output_dir_parent/output_dir_child",
		"output_file_parent", "input_dir",
	}

	cmd := rbe.Execute(&repb.Command{
		// %a %n prints perms in octal followed by the file name.
		Arguments:         append([]string{"stat", "--format", "%a %n"}, dirs...),
		OutputDirectories: []string{"output_dir", "output_dir_parent/output_dir_child"},
		OutputFiles:       []string{"output_file_parent/output.txt"},
		Platform:          platform,
	}, &rbetest.ExecuteOpts{InputRootDir: inputRoot})
	res := cmd.Wait()

	var expectedOutput strings.Builder
	for _, dir := range dirs {
		expectedOutput.WriteString("777 " + dir + "\n")
	}

	require.Equal(t, expectedOutput.String(), res.Stdout)
}

func TestManySimpleCommandsWithMultipleExecutors(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)

	rbe.AddBuildBuddyServer()
	rbe.AddExecutors(t, 5)

	var cmds []*rbetest.Command
	for i := range 5 {
		cmd := rbe.ExecuteCustomCommand("sh", "-c", fmt.Sprintf("echo 'hello from command %d'", i))
		cmds = append(cmds, cmd)
	}
	for i := range cmds {
		res := cmds[i].Wait()
		assert.Equal(t, 0, res.ExitCode, "exit code should be propagated")
		assert.Equal(t, fmt.Sprintf("hello from command %d\n", i), res.Stdout, "stdout should be propagated")
		assert.Equal(t, "", res.Stderr, "stderr should be empty")
	}
}

func TestRedisAvailabilityMonitoring(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)
	flags.Set(t, "remote_execution.enable_redis_availability_monitoring", true)

	rbe.AddBuildBuddyServer()
	rbe.AddExecutors(t, 5)

	var cmds []*rbetest.Command
	for i := range 5 {
		cmd := rbe.ExecuteCustomCommand("sh", "-c", fmt.Sprintf("echo 'hello from command %d'", i))
		cmds = append(cmds, cmd)
	}
	for i := range cmds {
		res := cmds[i].Wait()
		assert.Equal(t, 0, res.ExitCode, "exit code should be propagated")
		assert.Equal(t, fmt.Sprintf("hello from command %d\n", i), res.Stdout, "stdout should be propagated")
		assert.Equal(t, "", res.Stderr, "stderr should be empty")
	}
}

func TestBasicActionIO(t *testing.T) {
	tmpDir := testfs.MakeTempDir(t)
	testfs.WriteAllFileContents(t, tmpDir, map[string]string{
		"greeting.input":       "Hello ",
		"child/farewell.input": "Goodbye ",
	})

	rbe := rbetest.NewRBETestEnv(t)
	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}

	opts := &rbetest.ExecuteOpts{InputRootDir: tmpDir}
	cmd := rbe.Execute(&repb.Command{
		Arguments: []string{
			"sh", "-c", strings.Join([]string{
				`set -e`,
				// No need to create the output directory itself; executor is
				// responsible for that because it's specified as an
				// OutputDirectory.
				`cp greeting.input out_dir/hello_world.output`,
				`printf 'world' >> out_dir/hello_world.output`,
				// Create a file in a child dir of the output directory.
				`mkdir out_dir/child`,
				`cp child/farewell.input out_dir/child/goodbye_world.output`,
				`printf 'world' >> out_dir/child/goodbye_world.output`,
				// Create an explicitly declared output
				`cp greeting.input out_files_dir/hello_bb.output`,
				`printf 'BB' >> out_files_dir/hello_bb.output`,
				// Create another explicitly declared output.
				// Because this is an OutputFile, its parent is created by the
				// executor.
				`cp child/farewell.input out_files_dir/child/goodbye_bb.output`,
				`printf 'BB' >> out_files_dir/child/goodbye_bb.output`,
			}, "\n"),
		},
		Platform:          platform,
		OutputDirectories: []string{"out_dir"},
		OutputFiles: []string{
			"out_files_dir/hello_bb.output",
			"out_files_dir/child/goodbye_bb.output",
		},
	}, opts)
	res := cmd.Wait()

	require.Equal(t, 0, res.ExitCode)

	outDir := rbe.DownloadOutputsToNewTempDir(res)

	testfs.AssertExactFileContents(t, outDir, map[string]string{
		"out_dir/hello_world.output":            "Hello world",
		"out_dir/child/goodbye_world.output":    "Goodbye world",
		"out_files_dir/hello_bb.output":         "Hello BB",
		"out_files_dir/child/goodbye_bb.output": "Goodbye BB",
	})
}

func TestComplexActionIO(t *testing.T) {
	tmpDir := testfs.MakeTempDir(t)
	// Write a mix of small and large files, to ensure we can handle batching
	// lots of small files that fit within the gRPC limit, as well as individual
	// that exceed the gRPC limit.
	smallSizes := []int{
		1e2, 1e3, 1e4, 1e5, 1e6,
		1e2, 1e3, 1e4, 1e5, 1e6,
	}
	largeSizes := []int{1e7}
	// Write files to several different directories to ensure we handle directory
	// creation properly.
	dirLayout := map[string][]int{
		"" /*root*/ : smallSizes,
		"a":          smallSizes,
		"b":          smallSizes,
		"a/child":    smallSizes,
		"b/child":    largeSizes,
	}
	outputFiles := []string{}
	contents := map[string]string{}
	for dir, sizes := range dirLayout {
		if err := os.MkdirAll(filepath.Join(tmpDir, dir), 0777); err != nil {
			assert.FailNow(t, err.Error())
		}
		for i, size := range sizes {
			relPath := filepath.Join(dir, fmt.Sprintf("file_%d.input", i))
			content := testfs.WriteRandomString(t, tmpDir, relPath, size)
			contents[relPath] = content
			outputFiles = append(outputFiles, filepath.Join("out_files_dir", dir, fmt.Sprintf("file_%d.output", i)))
		}
	}

	rbe := rbetest.NewRBETestEnv(t)
	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	opts := &rbetest.ExecuteOpts{InputRootDir: tmpDir}

	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}
	cmd := rbe.Execute(&repb.Command{
		Arguments: []string{"sh", "-c", strings.Join([]string{
			`set -e`,
			`input_paths=$(find . -type f)`,
			// Mirror the input tree to out_files_dir, skipping the first byte
			// so that the output digests are different. Note that we don't
			// create directories here since the executor is responsible for
			// creating parent dirs of output files.
			`
			for path in $input_paths; do
				opath="out_files_dir/$(echo "$path" | sed 's/.input/.output/')"
				cat "$path" | tail -c +2 > "$opath"
			done
			`,
			// Mirror the input tree to out_dir, skipping the first 2 bytes this
			// time. We *do* need to create parent dirs since the executor is
			// only responsible for creating the top-level out_dir.
			`
			for path in $input_paths; do
				output_path="out_dir/$(echo "$path" | sed 's/.input/.output/')"
				mkdir -p out_dir/"$(dirname "$path")"
				cat "$path" | tail -c +3 > "$output_path"
			done
			`,
		}, "\n")},
		Platform:          platform,
		OutputDirectories: []string{"out_dir"},
		OutputFiles:       outputFiles,
	}, opts)
	res := cmd.Wait()

	require.Equal(t, 0, res.ExitCode)
	require.Empty(t, res.Stderr)

	outDir := rbe.DownloadOutputsToNewTempDir(res)

	skippedBytes := map[string]int{
		"out_files_dir": 1,
		"out_dir":       2,
	}
	missing := []string{}
	for parent, nSkippedBytes := range skippedBytes {
		for dir, sizes := range dirLayout {
			for i := range sizes {
				inputRelPath := filepath.Join(dir, fmt.Sprintf("file_%d.input", i))
				outputRelPath := filepath.Join(parent, dir, fmt.Sprintf("file_%d.output", i))
				if testfs.Exists(t, outDir, outputRelPath) {
					inputContents, ok := contents[inputRelPath]
					require.Truef(t, ok, "sanity check: missing input contents of %s", inputRelPath)
					expectedContents := inputContents[nSkippedBytes:]
					actualContents := testfs.ReadFileAsString(t, outDir, outputRelPath)
					// Not using assert.Equal here since the diff can be huge.
					assert.Truef(
						t, expectedContents == actualContents,
						"contents of %s did not match (expected len: %d; actual len: %d)",
						outputRelPath, len(expectedContents), len(actualContents),
					)
				} else {
					missing = append(missing, outputRelPath)
				}
			}
		}
	}
	assert.Empty(t, missing)
}

func TestOutputDirectoriesAndFiles(t *testing.T) {
	tmpDir := testfs.MakeTempDir(t)
	dirLayout := []string{
		"", "a", "a/a", "a/b", "b", "b/a", "b/b", "c", "c/a", "c/b", "d", "d/a",
		"d/b", "e", "e/a", "e/b",
	}
	files := []string{"a.txt", "b.txt"}
	for _, dir := range dirLayout {
		if err := os.MkdirAll(filepath.Join(tmpDir, dir), 0777); err != nil {
			assert.FailNow(t, err.Error())
		}
		for _, fname := range files {
			relPath := filepath.Join(dir, fname)
			testfs.WriteRandomString(t, tmpDir, relPath /* size= */, 10)
		}
	}

	rbe := rbetest.NewRBETestEnv(t)
	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	opts := &rbetest.ExecuteOpts{InputRootDir: tmpDir}

	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}
	cmd := rbe.Execute(&repb.Command{
		Arguments: []string{
			"sh", "-c", "cp -r " + filepath.Join(tmpDir, "*") + " output",
		},
		Platform:          platform,
		OutputDirectories: []string{"output/a", "output/b/a", "output/c/a"},
		OutputFiles: []string{
			"output/c/b/a.txt", "output/d/a.txt", "output/d/a/a.txt",
		},
	}, opts)
	res := cmd.Wait()

	require.Equal(t, 0, res.ExitCode)
	require.Empty(t, res.Stderr)

	outDir := rbe.DownloadOutputsToNewTempDir(res)

	expectedFiles := []string{
		"a/a/a.txt", "a/a/b.txt", "a/b/a.txt", "a/b/b.txt", "b/a/a.txt",
		"b/a/b.txt", "c/a/a.txt", "c/a/b.txt", "c/b/a.txt", "d/a.txt",
		"d/a/a.txt",
	}
	unexpectedFiles := []string{
		"a.txt", "b.txt", "b/b", "c/b/b.txt", "d/a/b.txt", "d/b", "e",
	}
	for _, expectedFile := range expectedFiles {
		expectedOutputFile := filepath.Join("output", expectedFile)
		assert.Truef(t, testfs.Exists(t, outDir, expectedOutputFile),
			"expected file to exist: %s", expectedOutputFile)
	}
	for _, unexpectedFile := range unexpectedFiles {
		unexpectedOutputFile := filepath.Join("output", unexpectedFile)
		assert.Falsef(t, testfs.Exists(t, outDir, unexpectedOutputFile),
			"expected file to not exist: %s", unexpectedOutputFile)
	}
}

func TestOutputPaths(t *testing.T) {
	tmpDir := testfs.MakeTempDir(t)
	dirLayout := []string{
		"", "a", "a/a", "a/b", "b", "b/a", "b/b", "c", "c/a", "c/b", "d", "d/a",
		"d/b", "e", "e/a", "e/b",
	}
	files := []string{"a.txt", "b.txt"}
	for _, dir := range dirLayout {
		if err := os.MkdirAll(filepath.Join(tmpDir, dir), 0777); err != nil {
			assert.FailNow(t, err.Error())
		}
		for _, fname := range files {
			relPath := filepath.Join(dir, fname)
			testfs.WriteRandomString(t, tmpDir, relPath /* size= */, 10)
		}
	}

	rbe := rbetest.NewRBETestEnv(t)
	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	opts := &rbetest.ExecuteOpts{InputRootDir: tmpDir}

	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}
	cmd := rbe.Execute(&repb.Command{
		Arguments: []string{
			"sh", "-c", "cp -r " + filepath.Join(tmpDir, "*") + " output",
		},
		Platform: platform,
		OutputPaths: []string{
			"output/a", "output/b/a", "output/c/a", "output/c/b/a.txt",
			"output/d/a.txt", "output/d/a/a.txt",
		},
	}, opts)
	res := cmd.Wait()

	require.Equal(t, 0, res.ExitCode)
	require.Empty(t, res.Stderr)

	outDir := rbe.DownloadOutputsToNewTempDir(res)

	expectedFiles := []string{
		"a/a/a.txt", "a/a/b.txt", "a/b/a.txt", "a/b/b.txt", "b/a/a.txt",
		"b/a/b.txt", "c/a/a.txt", "c/a/b.txt", "c/b/a.txt", "d/a.txt",
		"d/a/a.txt",
	}
	unexpectedFiles := []string{
		"a.txt", "b.txt", "b/b", "c/b/b.txt", "d/a/b.txt", "d/b", "e",
	}
	for _, expectedFile := range expectedFiles {
		expectedOutputFile := filepath.Join("output", expectedFile)
		assert.Truef(t, testfs.Exists(t, outDir, expectedOutputFile),
			"expected file to exist: %s", expectedOutputFile)
	}
	for _, unexpectedFile := range unexpectedFiles {
		unexpectedOutputFile := filepath.Join("output", unexpectedFile)
		assert.Falsef(t, testfs.Exists(t, outDir, unexpectedOutputFile),
			"expected file to not exist: %s", unexpectedOutputFile)
	}
}

func TestOutputPathsDirectoriesAndFiles(t *testing.T) {
	tmpDir := testfs.MakeTempDir(t)
	dirLayout := []string{"", "a", "b", "c"}
	files := []string{"a.txt", "b.txt"}
	for _, dir := range dirLayout {
		if err := os.MkdirAll(filepath.Join(tmpDir, dir), 0777); err != nil {
			assert.FailNow(t, err.Error())
		}
		for _, fname := range files {
			relPath := filepath.Join(dir, fname)
			testfs.WriteRandomString(t, tmpDir, relPath /* size= */, 10)
		}
	}

	rbe := rbetest.NewRBETestEnv(t)
	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	opts := &rbetest.ExecuteOpts{InputRootDir: tmpDir}

	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}
	cmd := rbe.Execute(&repb.Command{
		Arguments: []string{
			"sh", "-c", "cp -r " + filepath.Join(tmpDir, "*") + " output",
		},
		Platform:          platform,
		OutputFiles:       []string{"output/a/a.txt"},
		OutputDirectories: []string{"output/b"},
		OutputPaths:       []string{"output/c"},
	}, opts)
	res := cmd.Wait()

	require.Equal(t, 0, res.ExitCode)
	require.Empty(t, res.Stderr)

	outDir := rbe.DownloadOutputsToNewTempDir(res)

	// output_paths should supersede output_files and output_directories.
	expectedFiles := []string{"c/a.txt", "c/b.txt"}
	unexpectedFiles := []string{"a", "b"}
	for _, expectedFile := range expectedFiles {
		expectedOutputFile := filepath.Join("output", expectedFile)
		assert.Truef(t, testfs.Exists(t, outDir, expectedOutputFile),
			"expected file to exist: %s", expectedOutputFile)
	}
	for _, unexpectedFile := range unexpectedFiles {
		unexpectedOutputFile := filepath.Join("output", unexpectedFile)
		assert.Falsef(t, testfs.Exists(t, outDir, unexpectedOutputFile),
			"expected file to not exist: %s", unexpectedOutputFile)
	}
}

func TestInvalidOutputs(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)
	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	for _, test := range []struct {
		name    string
		command *repb.Command
	}{
		{
			name: "OutputPaths",
			command: &repb.Command{
				OutputPaths: []string{"../foo.txt"},
			},
		},
		{
			name: "OutputDirectories",
			command: &repb.Command{
				OutputDirectories: []string{"../foo_dir"},
			},
		},
		{
			name: "OutputFiles",
			command: &repb.Command{
				OutputFiles: []string{"../foo.txt"},
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			test.command.Arguments = []string{"pwd"}
			test.command.Platform = &repb.Platform{
				Properties: []*repb.Platform_Property{
					{Name: "OSFamily", Value: runtime.GOOS},
					{Name: "Arch", Value: runtime.GOARCH},
				},
			}

			cmd := rbe.Execute(test.command, &rbetest.ExecuteOpts{})
			err := cmd.MustFailToStart()

			require.True(t, status.IsInvalidArgumentError(err), "expected InvalidArgument, got %T", err)
		})
	}
}

func TestComplexActionIOWithCompression(t *testing.T) {
	flags.Set(t, "cache.zstd_transcoding_enabled", true)
	flags.Set(t, "cache.client.enable_upload_compression", true)
	flags.Set(t, "cache.client.enable_download_compression", true)

	tmpDir := testfs.MakeTempDir(t)
	// Write a mix of small and large files, to ensure we can handle batching
	// lots of small files that fit within the gRPC limit, as well as individual
	// that exceed the gRPC limit.
	smallSizes := []int{
		1e2, 1e3, 1e4, 1e5, 1e6,
		1e2, 1e3, 1e4, 1e5, 1e6,
	}
	largeSizes := []int{1e7}
	// Write files to several different directories to ensure we handle directory
	// creation properly.
	dirLayout := map[string][]int{
		"" /*root*/ : smallSizes,
		"a":          smallSizes,
		"b":          smallSizes,
		"a/child":    smallSizes,
		"b/child":    largeSizes,
	}
	outputFiles := []string{}
	contents := map[string]string{}
	for dir, sizes := range dirLayout {
		if err := os.MkdirAll(filepath.Join(tmpDir, dir), 0777); err != nil {
			assert.FailNow(t, err.Error())
		}
		for i, size := range sizes {
			relPath := filepath.Join(dir, fmt.Sprintf("file_%d.input", i))
			content := testfs.WriteRandomString(t, tmpDir, relPath, size)
			contents[relPath] = content
			outputFiles = append(outputFiles, filepath.Join("out_files_dir", dir, fmt.Sprintf("file_%d.output", i)))
		}
	}

	rbe := rbetest.NewRBETestEnv(t)
	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	opts := &rbetest.ExecuteOpts{InputRootDir: tmpDir}

	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}
	cmd := rbe.Execute(&repb.Command{
		Arguments: []string{"sh", "-c", strings.Join([]string{
			`set -e`,
			`input_paths=$(find . -type f)`,
			// Mirror the input tree to out_files_dir, skipping the first byte so that
			// the output digests are different. Note that we don't create directories
			// here since the executor is responsible for creating parent dirs of
			// output files.
			`
			for path in $input_paths; do
				output_path="out_files_dir/$(echo "$path" | sed 's/.input/.output/')"
				cat "$path" | tail -c +2 > "$output_path"
			done
			`,
			// Mirror the input tree to out_dir, skipping the first 2 bytes this time.
			// We *do* need to create parent dirs since the executor is only
			// responsible for creating the top-level out_dir.
			`
			for path in $input_paths; do
				output_path="out_dir/$(echo "$path" | sed 's/.input/.output/')"
				mkdir -p out_dir/"$(dirname "$path")"
				cat "$path" | tail -c +3 > "$output_path"
			done
			`,
		}, "\n")},
		Platform:          platform,
		OutputDirectories: []string{"out_dir"},
		OutputFiles:       outputFiles,
	}, opts)
	res := cmd.Wait()

	require.Equal(t, 0, res.ExitCode)
	require.Empty(t, res.Stderr)

	outDir := rbe.DownloadOutputsToNewTempDir(res)

	skippedBytes := map[string]int{
		"out_files_dir": 1,
		"out_dir":       2,
	}
	missing := []string{}
	for parent, nSkippedBytes := range skippedBytes {
		for dir, sizes := range dirLayout {
			for i := range sizes {
				inputRelPath := filepath.Join(dir, fmt.Sprintf("file_%d.input", i))
				outputRelPath := filepath.Join(parent, dir, fmt.Sprintf("file_%d.output", i))
				if testfs.Exists(t, outDir, outputRelPath) {
					inputContents, ok := contents[inputRelPath]
					require.Truef(t, ok, "sanity check: missing input contents of %s", inputRelPath)
					expectedContents := inputContents[nSkippedBytes:]
					actualContents := testfs.ReadFileAsString(t, outDir, outputRelPath)
					// Not using assert.Equal here since the diff can be huge.
					assert.Truef(
						t, expectedContents == actualContents,
						"contents of %s did not match (expected len: %d; actual len: %d)",
						outputRelPath, len(expectedContents), len(actualContents),
					)
				} else {
					missing = append(missing, outputRelPath)
				}
			}
		}
	}
	assert.Empty(t, missing)
}

func TestSaturateTaskQueue(t *testing.T) {
	// Configure the scheduler to allow 2 BCU worth of concurrent tasks.
	mem := 2 * tasksize.ComputeUnitsToRAMBytes / tasksize.MaxResourceCapacityRatio
	cpu := 2 * tasksize.ComputeUnitsToMilliCPU / tasksize.MaxResourceCapacityRatio
	flags.Set(t, "executor.memory_bytes", int64(mem)+1)
	flags.Set(t, "executor.millicpu", int64(cpu)+1)

	rbe := rbetest.NewRBETestEnv(t)
	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	// Schedule 10 tasks concurrently which each consume 1 BCU, so that only up
	// to 2 tasks can be run at once.
	cmdProto := &repb.Command{
		Arguments: []string{"sleep", "0.05"}, // 50ms
		Platform: &repb.Platform{
			Properties: []*repb.Platform_Property{
				{Name: "OSFamily", Value: runtime.GOOS},
				{Name: "Arch", Value: runtime.GOARCH},
				{Name: "EstimatedComputeUnits", Value: "1"},
			},
		},
	}
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {

			cmd := rbe.Execute(cmdProto, &rbetest.ExecuteOpts{DoNotCacheAction: true})
			res := cmd.Wait()

			require.NoError(t, res.Err)
			require.Equal(t, 0, res.ExitCode)
		})
	}
	wg.Wait()
}

func TestUnregisterExecutor(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)

	rbe.AddBuildBuddyServer()

	// Start with two executors.
	// AddExecutors will block until both are registered.
	executors := rbe.AddExecutors(t, 2)

	// Remove one of the executors.
	// RemoveExecutor will block until the executor is unregistered.
	rbe.RemoveExecutor(executors[0])
}

func TestMultipleSchedulersAndExecutors(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)

	// Start with 2 BuildBuddy servers.
	rbe.AddBuildBuddyServer()
	rbe.AddBuildBuddyServer()
	rbe.AddExecutors(t, 5)

	var cmds []*rbetest.Command
	for i := range 10 {
		cmd := rbe.ExecuteCustomCommand("sh", "-c", fmt.Sprintf("echo 'hello from command %d'", i))
		cmds = append(cmds, cmd)
	}
	for i := range cmds {
		res := cmds[i].Wait()
		assert.Equal(t, 0, res.ExitCode, "exit code should be propagated")
		assert.Equal(t, fmt.Sprintf("hello from command %d\n", i), res.Stdout, "stdout should be propagated")
		assert.Equal(t, "", res.Stderr, "stderr should be empty")
	}
}

func TestWorkSchedulingOnNewExecutor(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)

	rbe.AddBuildBuddyServers(5)
	rbe.AddSingleTaskExecutorWithOptions(t, &rbetest.ExecutorOptions{Name: "busyExecutor1"})
	rbe.AddSingleTaskExecutorWithOptions(t, &rbetest.ExecutorOptions{Name: "busyExecutor2"})

	// Schedule 2 controlled commands to keep existing executors busy.
	cmd1 := rbe.ExecuteControlledCommand("command1", &rbetest.ExecuteControlledOpts{})
	cmd2 := rbe.ExecuteControlledCommand("command2", &rbetest.ExecuteControlledOpts{})

	// Wait until both the commands actually start running on the executors.
	cmd1.WaitStarted()
	cmd2.WaitStarted()

	// Schedule some additional commands that existing executors can't take on.
	var cmds []*rbetest.Command
	for i := range 10 {
		cmd := rbe.ExecuteCustomCommand("sh", "-c", fmt.Sprintf("echo 'hello from command %d'", i))
		cmds = append(cmds, cmd)
	}

	for _, cmd := range cmds {
		cmd.WaitAccepted()
	}

	// Add a new executor that should get assigned the additional tasks.
	rbe.AddExecutorWithOptions(t, &rbetest.ExecutorOptions{Name: "newExecutor"})

	for i, cmd := range cmds {
		res := cmd.Wait()
		assert.Equal(t, "newExecutor", res.ActionResult.GetExecutionMetadata().GetExecutorId(), "[%s] should have been executed on new executor", cmd.Name)
		assert.Equal(t, 0, res.ExitCode, "exit code should be propagated")
		assert.Equal(t, fmt.Sprintf("hello from command %d\n", i), res.Stdout, "stdout should be propagated")
		assert.Equal(t, "", res.Stderr, "stderr should be empty")
	}

	// Allow controlled commands to exit.
	cmd1.Exit(0)
	cmd2.Exit(0)

	cmd1.Wait()
	cmd2.Wait()
}

// Test WaitExecution across different severs.
func TestWaitExecution(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)

	// Start multiple servers so that executions are spread out across different servers.
	for range 5 {
		rbe.AddBuildBuddyServer()
	}
	rbe.AddExecutors(t, 5)

	var cmds []*rbetest.ControlledCommand
	for i := range 10 {
		cmds = append(cmds, rbe.ExecuteControlledCommand(fmt.Sprintf("command%d", i+1), &rbetest.ExecuteControlledOpts{}))
	}

	// Wait until all the commands have started running & have been accepted by the server.
	for _, c := range cmds {
		c.WaitStarted()
		c.WaitAccepted()
	}

	// Cancel in-flight Execute requests and call the WaitExecution API.
	for _, c := range cmds {
		c.ReplaceWaitUsingWaitExecutionAPI()
	}

	for i, c := range cmds {
		c.Exit(int32(i))
	}

	for i, cmd := range cmds {
		res := cmd.Wait()
		assert.Equal(t, i, res.ExitCode, "exit code should be propagated for command %q", cmd.Name)
	}
}

type fixedNodeTaskRouter struct {
	mu          sync.Mutex
	executorIDs map[string]struct{}
	// If non-nil, RankNodes blocks until this channel is closed or the
	// caller's context is done.
	blockChan chan struct{}
}

func newFixedNodeTaskRouter(executorIDs []string) *fixedNodeTaskRouter {
	idSet := make(map[string]struct{})
	for _, id := range executorIDs {
		idSet[id] = struct{}{}
	}
	return &fixedNodeTaskRouter{executorIDs: idSet}
}

func (f *fixedNodeTaskRouter) RankNodes(ctx context.Context, action *repb.Action, cmd *repb.Command, remoteInstanceName string, nodes []interfaces.ExecutionNode) ([]interfaces.ExecutionNode, int) {
	f.mu.Lock()
	blockChan := f.blockChan
	f.mu.Unlock()
	if blockChan != nil {
		select {
		case <-blockChan:
		case <-ctx.Done():
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []interfaces.ExecutionNode
	for _, n := range nodes {
		if _, ok := f.executorIDs[n.GetExecutorId()]; ok {
			out = append(out, n)
		}
	}
	return out, 0
}

func (f *fixedNodeTaskRouter) MarkSucceeded(ctx context.Context, action *repb.Action, cmd *repb.Command, remoteInstanceName, executorHostID string) {
}

func (f *fixedNodeTaskRouter) MarkFailed(ctx context.Context, action *repb.Action, cmd *repb.Command, remoteInstanceName, executorHostID string) {
}

// Block makes RankNodes hold every caller until Unblock is called or the
// caller's context is done. This can be used to stall the scheduler while it is
// enqueueing tasks, since all tasks must be routed via the task router.
func (f *fixedNodeTaskRouter) Block() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.blockChan == nil {
		f.blockChan = make(chan struct{})
	}
}

// Unblock releases callers held by Block.
func (f *fixedNodeTaskRouter) Unblock() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.blockChan != nil {
		close(f.blockChan)
		f.blockChan = nil
	}
}

func (f *fixedNodeTaskRouter) UpdateSubset(executorIDs []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	idSet := make(map[string]struct{})
	for _, id := range executorIDs {
		idSet[id] = struct{}{}
	}
	f.executorIDs = idSet
}

func TestTaskReservationsNotLostOnExecutorShutdown(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)

	var busyExecutorIDs []string
	for i := 1; i <= 3; i++ {
		busyExecutorIDs = append(busyExecutorIDs, fmt.Sprintf("busyExecutor%d", i))
	}

	// Set up the task router to send all reservations to "busy" executors. These executors will queue up tasks but not
	// try to execute any of them.
	taskRouter := newFixedNodeTaskRouter(busyExecutorIDs)
	rbe.AddBuildBuddyServerWithOptions(&rbetest.BuildBuddyServerOptions{EnvModifier: func(env *testenv.TestEnv) {
		env.SetTaskRouter(taskRouter)
	}})

	var busyExecutors []*rbetest.Executor
	for _, id := range busyExecutorIDs {
		e := rbe.AddSingleTaskExecutorWithOptions(t, &rbetest.ExecutorOptions{Name: id})
		e.ShutdownTaskScheduler()
		busyExecutors = append(busyExecutors, e)
	}

	// Now schedule some commands. The fake task router will ensure that the reservations only land on "busy"
	// executors.
	var cmds []*rbetest.Command
	for i := range 10 {
		cmd := rbe.ExecuteCustomCommand("sh", "-c", fmt.Sprintf("echo 'hello from command %d'", i))
		cmds = append(cmds, cmd)
	}
	for _, cmd := range cmds {
		cmd.WaitAccepted()
	}

	// Add another executor that should execute all scheduled commands once the "busy" executors are shut down.
	_ = rbe.AddExecutorWithOptions(t, &rbetest.ExecutorOptions{Name: "newExecutor"})

	// Update the task router to allow tasks to be routed to the non-busy executor.
	taskRouter.UpdateSubset(append(busyExecutorIDs, "newExecutor"))

	// Now shutdown the "busy" executors which should still have all the commands in their queues.
	// During shutdown the tasks should get re-enqueued onto the non-busy executor.
	for _, e := range busyExecutors {
		rbe.RemoveExecutor(e)
	}

	for _, cmd := range cmds {
		res := cmd.Wait()
		assert.Equal(t, "newExecutor", res.ActionResult.GetExecutionMetadata().GetExecutorId(), "[%s] should have been executed on new executor", cmd.Name)
	}
}

func TestTaskReservationsNotLostWithMultipleExecutorsShuttingDown(t *testing.T) {
	// Disable work stealing since we're testing the hand-back mechanism for
	// re-enqueueing work.
	flags.Set(t, "remote_execution.unclaimed_tasks_set_max_size", int64(0))

	rbe := rbetest.NewRBETestEnv(t)

	doomedIDs := []string{"doomedExecutor1", "doomedExecutor2", "doomedExecutor3"}
	const survivorID = "survivorExecutor"

	// Set up "doomed" executors that accept reservations but never start them
	// (simulating high queue length), and a "survivor" executor that stays
	// healthy throughout the test. Initially, the task router routes all tasks
	// to the "doomed" executors.
	taskRouter := newFixedNodeTaskRouter(doomedIDs)
	defer taskRouter.Unblock()
	rbe.AddBuildBuddyServerWithOptions(&rbetest.BuildBuddyServerOptions{EnvModifier: func(env *testenv.TestEnv) {
		env.SetTaskRouter(taskRouter)
	}})
	var doomed []*rbetest.Executor
	for _, id := range doomedIDs {
		e := rbe.AddSingleTaskExecutorWithOptions(t, &rbetest.ExecutorOptions{Name: id})
		e.ShutdownTaskScheduler()
		doomed = append(doomed, e)
	}
	rbe.AddSingleTaskExecutorWithOptions(t, &rbetest.ExecutorOptions{Name: survivorID})

	// Queue up work. Every command gets reserved on all three doomed executors.
	var cmds []*rbetest.Command
	for i := range 10 {
		cmds = append(cmds, rbe.ExecuteCustomCommand("sh", "-c", fmt.Sprintf("echo 'hello from command %d'", i)))
	}
	for _, cmd := range cmds {
		cmd.WaitAccepted()
	}
	for _, e := range doomed {
		require.Eventually(t, func() bool { return e.QueueLength() == len(cmds) }, 10*time.Second, 10*time.Millisecond,
			"all commands should be queued on the doomed executors")
	}

	// Now all three doomed executors get their shutdown signal at once. Block
	// the task router so that the scheduler gets stuck trying to re-enqueue
	// tasks.
	taskRouter.Block()
	for _, e := range doomed {
		e.BeginShutdown()
	}

	// Now shut down the executors, handing off queued tasks to the scheduler,
	// which will get stuck trying to re-enqueue tasks (because the task router
	// is blocked).
	for _, e := range doomed {
		e.WaitForShutdown()
		rbe.DisconnectExecutor(e)
	}

	// Now route all work to the survivor executor. Normally this would happen
	// automatically when the executors unregister from the pool, but we have to
	// do it explicitly here since we're controlling the task router.
	taskRouter.UpdateSubset([]string{survivorID})

	// Unblock the task router to let the app work through the hand-back
	// requests from the now-terminated executors. Every command that was
	// originally enqueued on the doomed executor set should now be executed on
	// the survivor, and succeed.
	taskRouter.Unblock()
	for _, cmd := range cmds {
		res := cmd.Wait()
		assert.Equal(t, survivorID, res.ActionResult.GetExecutionMetadata().GetExecutorId(), "[%s] should have run on the survivor", cmd.Name)
	}
}

func TestCommandWithMissingInputRootDigest(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)
	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)
	initialTaskCount := testmetrics.CounterValue(t, metrics.RemoteExecutionTasksStartedCount)

	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}
	cmd := rbe.Execute(&repb.Command{
		Arguments: []string{"echo"},
		Platform:  platform,
	}, &rbetest.ExecuteOpts{SimulateMissingDigest: true})
	err := cmd.MustFailToStart()

	require.True(t, status.IsFailedPreconditionError(err))
	taskCount := testmetrics.CounterValue(t, metrics.RemoteExecutionTasksStartedCount)
	// NotFound errors should not be retried by the scheduler, since this test
	// is simulating a bazel task, and bazel will retry on its own.
	assert.Equal(t, 1, int(taskCount-initialTaskCount), "unexpected number of tasks started")
}

func TestRedisRestart(t *testing.T) {
	workspaceContents := map[string]string{
		"BUILD": fmt.Sprintf(`genrule(
  name = "hello_txt",
  outs = ["hello.txt"],
  cmd_bash = "sleep 5 && echo 'Hello world' > $@",
  exec_properties = {
    "OSFamily": "%s",
    "Arch": "%s",
  },
  tags = ["no-remote-cache"],
)`, runtime.GOOS, runtime.GOARCH),
	}

	var redisShards []*testredis.Handle
	for range 4 {
		redisShards = append(redisShards, testredis.Start(t))
	}

	args := []string{
		"--remote_execution.enable_remote_exec=true",
		"--remote_execution.enable_redis_availability_monitoring=true",
	}
	for _, shard := range redisShards {
		args = append(args, "--remote_execution.sharded_redis.shards="+shard.Target)
	}
	app := buildbuddy_enterprise.RunWithConfig(t, buildbuddy_enterprise.DefaultAppConfig(t), buildbuddy_enterprise.NoAuthConfig, args...)

	_ = testexecutor.Run(t, "--executor.app_target="+app.GRPCAddress())

	ctx := context.Background()
	ws := testbazel.MakeTempModule(t, workspaceContents)
	buildFlags := []string{"//:hello.txt"}
	buildFlags = append(buildFlags, app.BESBazelFlags()...)
	buildFlags = append(buildFlags, app.RemoteExecutorBazelFlags()...)

	resultCh := make(chan *bazel.InvocationResult)
	go func() {
		resultCh <- testbazel.Invoke(ctx, t, ws, "build", buildFlags...)
	}()

	// Wait for the remote execution to start by looking for the presence of a
	// redis task key on one of the shards. This shard will become the victim.
	deadline := time.Now().Add(30 * time.Second)
	var victimShard *testredis.Handle
	for time.Now().Before(deadline) && victimShard == nil {
		for _, shard := range redisShards {
			if shard.KeyCount("task/*") > 0 {
				if victimShard != nil {
					require.FailNow(t, "multiple redis shards contain task information")
				}
				victimShard = shard
			}
		}
		time.Sleep(1 * time.Millisecond)
	}
	require.NotNil(t, victimShard, "could not find victim shard")

	// Restart the shard containing task information and verify that the Bazel
	// invocation can still finish successfully.
	victimShard.Restart()

	result := <-resultCh

	assert.NoError(t, result.Error)
	assert.Contains(t, result.Stderr, "Build completed successfully")
}

type cancelInvocationTestCase struct {
	name  string
	flags map[string]any
}

func TestInvocationCancellation(t *testing.T) {
	for _, tc := range []cancelInvocationTestCase{
		{
			name: "executions stored in redis",
			flags: map[string]any{
				"remote_execution.write_execution_progress_state_to_redis": true,
				"remote_execution.write_executions_to_primary_db":          false,
			},
		},
		{
			name: "executions stored in DB",
			flags: map[string]any{
				"remote_execution.write_execution_progress_state_to_redis": false,
				"remote_execution.write_executions_to_primary_db":          true,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testInvocationCancellation(t, tc)
		})
	}
}

func testInvocationCancellation(t *testing.T, tc cancelInvocationTestCase) {
	for k, v := range tc.flags {
		flags.Set(t, k, v)
	}

	rbe := rbetest.NewRBETestEnv(t)

	bbServer := rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)
	initialTaskCount := testmetrics.CounterValue(t, metrics.RemoteExecutionTasksStartedCount)

	iid := uuid.NewString()
	bep, err := build_event_publisher.New(bbServer.PublishBuildEventClient(), "", iid)
	require.NoError(t, err)

	ctx := context.Background()
	bep.Start(ctx)

	startTime := time.Now()
	err = bep.Publish(&bespb.BuildEvent{
		Payload: &bespb.BuildEvent_Started{
			Started: &bespb.BuildStarted{
				StartTime:          timestamppb.New(startTime),
				OptionsDescription: "--some_build_options",
			},
		},
	})
	require.NoError(t, err)

	cmd1 := rbe.ExecuteControlledCommand("command1", &rbetest.ExecuteControlledOpts{InvocationID: iid})
	cmd1.WaitStarted()

	// Cancel the invocation.
	finishTime := time.Now()
	err = bep.Publish(&bespb.BuildEvent{
		Payload: &bespb.BuildEvent_Finished{
			Finished: &bespb.BuildFinished{
				ExitCode:   &bespb.BuildFinished_ExitCode{Name: "INTERRUPTED", Code: build_event_handler.InterruptedExitCode},
				FinishTime: timestamppb.New(finishTime),
			},
		},
	})
	require.NoError(t, err)

	// Verify that command cancellation was reported.
	cmd1.MustBeCancelled()

	// Also verify that the action itself was terminated.
	cmd1.WaitDisconnected()

	taskCount := testmetrics.CounterValue(t, metrics.RemoteExecutionTasksStartedCount)
	assert.Equal(t, 1, int(taskCount-initialTaskCount), "unexpected number of tasks started")
}

func WaitForPendingExecution(rdb redis.UniversalClient, opID string) error {
	forwardKey, err := rdb.Get(context.Background(), fmt.Sprintf("pendingExecutionDigest/%s", opID)).Result()
	if err == redis.Nil {
		return status.NotFoundError("No reverse key for pending execution")
	}
	if err != nil {
		return err
	}
	for range 10 {
		_, err := rdb.Get(context.Background(), forwardKey).Result()
		if err == nil {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return status.NotFoundError("No forward key for pending execution")
}

func TestActionMerging_Success(t *testing.T) {
	rbe := rbetest.NewRBETestEnvWithOptions(t, &rbetest.EnvOptions{ShardedRedis: true})

	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}
	cmd := &repb.Command{
		Arguments: []string{"sh", "-c", "sleep 10"},
		Platform:  platform,
	}
	cmd1 := rbe.Execute(cmd, &rbetest.ExecuteOpts{CheckCache: true, InvocationID: "invocation1"})
	op1 := cmd1.WaitAccepted()
	WaitForPendingExecution(rbe.GetRedisClient(), op1)

	cmd2 := rbe.Execute(cmd, &rbetest.ExecuteOpts{CheckCache: true, InvocationID: "invocation2"})
	op2 := cmd2.WaitAccepted()
	require.Equal(t, op1, op2, "the execution IDs for both commands should be the same")

	cmd3 := rbe.Execute(cmd, &rbetest.ExecuteOpts{CheckCache: true, APIKey: rbe.APIKey1, InvocationID: "invocation3"})
	op3 := cmd3.WaitAccepted()
	WaitForPendingExecution(rbe.GetRedisClient(), op3)
	require.NotEqual(t, op2, op3, "actions under different organizations should not be merged")

	cmd4 := rbe.Execute(cmd, &rbetest.ExecuteOpts{CheckCache: false, APIKey: rbe.APIKey1, InvocationID: "invocation4"})
	op4 := cmd4.WaitAccepted()
	require.Equal(t, op3, op4, "expected actions to be merged, even with skip_cache_lookup")
}

func TestActionMerging_CancellationDoesntAffectMergedActions(t *testing.T) {
	rbe := rbetest.NewRBETestEnvWithOptions(t, &rbetest.EnvOptions{ShardedRedis: true})

	bbServer := rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	bep, err := build_event_publisher.New(bbServer.PublishBuildEventClient(), "", "invocation1")
	require.NoError(t, err)

	ctx := context.Background()
	bep.Start(ctx)

	startTime := time.Now()
	err = bep.Publish(&bespb.BuildEvent{
		Payload: &bespb.BuildEvent_Started{
			Started: &bespb.BuildStarted{
				StartTime: timestamppb.New(startTime),
			},
		},
	})
	require.NoError(t, err)

	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}
	cmd := &repb.Command{
		Arguments: []string{"sh", "-c", "sleep 5"},
		Platform:  platform,
	}
	cmd1 := rbe.Execute(cmd, &rbetest.ExecuteOpts{CheckCache: true, InvocationID: "invocation1"})
	op1 := cmd1.WaitAccepted()

	cmd2 := rbe.Execute(cmd, &rbetest.ExecuteOpts{CheckCache: true, InvocationID: "invocation2"})
	op2 := cmd2.WaitAccepted()
	require.Equal(t, op1, op2, "the execution IDs for both commands should be the same")

	// Cancel the first invocation.
	finishTime := time.Now()
	err = bep.Publish(&bespb.BuildEvent{
		Payload: &bespb.BuildEvent_Finished{
			Finished: &bespb.BuildFinished{
				ExitCode:   &bespb.BuildFinished_ExitCode{Name: "INTERRUPTED", Code: build_event_handler.InterruptedExitCode},
				FinishTime: timestamppb.New(finishTime),
			},
		},
	})
	require.NoError(t, err)

	// Verify that the action can run to completion.

	res := cmd1.Wait()
	require.Equal(t, 0, res.ExitCode)

	res = cmd2.Wait()
	require.Equal(t, 0, res.ExitCode)
}

func TestActionMerging_ScheduledConcurrently(t *testing.T) {
	rbe := rbetest.NewRBETestEnvWithOptions(t, &rbetest.EnvOptions{ShardedRedis: true})

	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}

	// This test is racy by nature, but would fail open in case of flakiness.
	// Reduce the chance this happens by rerunning the test a few times, which
	// doesn't hurt test times since most of the time is spent in shutdown
	// anyway.
	for n := range 5 {
		cmd := &repb.Command{
			Arguments: []string{"sh", "-c", fmt.Sprintf("sleep %d", 5+n)},
			Platform:  platform,
		}

		wg := sync.WaitGroup{}
		ops := make(chan string, 5)
		for i := range 5 {
			wg.Go(func() {
				exec := rbe.Execute(cmd, &rbetest.ExecuteOpts{CheckCache: true, InvocationID: fmt.Sprintf("invocation%d", i)})
				ops <- exec.WaitAccepted()
			})
		}
		wg.Wait()
		close(ops)

		var onlyOp string
		for op := range ops {
			require.NotEmpty(t, op)
			if onlyOp == "" {
				onlyOp = op
			} else {
				require.Equal(t, onlyOp, op, "not all actions were merged")
			}
		}
	}
}

func TestActionMerging_LongTask(t *testing.T) {
	rbe := rbetest.NewRBETestEnvWithOptions(t, &rbetest.EnvOptions{ShardedRedis: true})
	rbe.AddBuildBuddyServerWithOptions(&rbetest.BuildBuddyServerOptions{
		SchedulerServerOptions: scheduler_server.Options{
			ActionMergingLeaseTTLOverride: 250 * time.Millisecond,
			LeaseDuration:                 100 * time.Millisecond,
		},
	})
	rbe.AddExecutor(t)

	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}
	cmd := &repb.Command{
		Arguments: []string{"sh", "-c", "sleep 60"},
		Platform:  platform,
	}
	cmd1 := rbe.Execute(cmd, &rbetest.ExecuteOpts{CheckCache: true, InvocationID: "invocation1"})
	op1 := cmd1.WaitAccepted()
	WaitForPendingExecution(rbe.GetRedisClient(), op1)

	// Wait long enough for the first action-merging state to have expired.
	time.Sleep(350 * time.Millisecond)

	// Ensure actions are still merged against the running original execution.
	cmd2 := rbe.Execute(cmd, &rbetest.ExecuteOpts{CheckCache: true, InvocationID: "invocation2"})
	op2 := cmd2.WaitAccepted()
	require.Equal(t, op1, op2, "the execution IDs for both commands should be the same")
}

func TestActionMerging_ClaimingAppDies(t *testing.T) {
	rbe := rbetest.NewRBETestEnvWithOptions(t, &rbetest.EnvOptions{ShardedRedis: true})
	app := rbe.AddBuildBuddyServerWithOptions(&rbetest.BuildBuddyServerOptions{
		SchedulerServerOptions: scheduler_server.Options{
			ActionMergingLeaseTTLOverride: time.Millisecond,
		},
	})
	rbe.AddExecutor(t)

	cmd := &repb.Command{
		Arguments: []string{"sh", "-c", "sleep 10"},
		Platform: &repb.Platform{
			Properties: []*repb.Platform_Property{
				{Name: "OSFamily", Value: runtime.GOOS},
				{Name: "Arch", Value: runtime.GOARCH},
			},
		},
	}

	// Run a command which we know will be assigned by `app` to `executor`.
	cmd1 := rbe.Execute(cmd, &rbetest.ExecuteOpts{CheckCache: true, InvocationID: "invocation1"})
	op1 := cmd1.WaitAccepted()
	WaitForPendingExecution(rbe.GetRedisClient(), op1)

	// Start a new app, kill `app`, potentially orphaning `cmd1`, and then run
	// the command again, verifying it's not merged.
	rbe.AddBuildBuddyServer()
	rbe.RemoveBuildBuddyServer(app)

	// Sleep long enough for the action-merging data to timeout of Redis.
	time.Sleep(5 * time.Millisecond)

	// Confirm that subsequent actions are not merged against the orphaned
	// execution.
	cmd2 := rbe.Execute(cmd, &rbetest.ExecuteOpts{CheckCache: true, InvocationID: "invocation2"})
	op2 := cmd2.WaitAccepted()
	require.NotEqual(t, op1, op2, "unexpected action merge: dead app shouldn't block future actions")
}

func TestActionMerging_Hedging(t *testing.T) {
	flags.Set(t, "remote_execution.action_merging_hedge_count", 2)
	rbe := rbetest.NewRBETestEnvWithOptions(t, &rbetest.EnvOptions{ShardedRedis: true})
	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	// This script runs quickly and outputs "FAST" if `fname` exists. Otherwise
	// it writes a line to `counter`, runs slowly, and then outputs "SLOW".
	fname := fmt.Sprintf("/tmp/%s", uuid.New().String())
	counter := fmt.Sprintf("/tmp/%s", uuid.New().String())
	flakyScript := fmt.Sprintf(`FILE="%s"
COUNTER="%s"
if [ -f $FILE ]; then
	echo "FAST"
else
	echo "hello" >> $COUNTER
	sleep 600
	echo "SLOW"
fi`, fname, counter)
	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}
	flakyCmd := &repb.Command{
		Arguments: []string{"sh", "-c", flakyScript},
		Platform:  platform,
	}

	// Waits for two lines to be written to `counter`, to make sure the first 2
	// flaky commands checked for the existance of `fname` and are sleeping.
	// Then creates `fname`, making subsequent invocations of flakyCmd fast.
	unlockScript := fmt.Sprintf(`COUNTER="%s"
touch $COUNTER
while [ $(wc -l <"$COUNTER") -lt 2 ]
do
	sleep 0.1
done
touch %s`, counter, fname)
	unlockCmd := &repb.Command{
		Arguments: []string{"sh", "-c", unlockScript},
		Platform:  platform,
	}

	// Run flakyCmd the first time, this will be slow.
	cmd1 := rbe.Execute(flakyCmd, &rbetest.ExecuteOpts{CheckCache: true, InvocationID: "invocation1"})
	op1 := cmd1.WaitAccepted()
	WaitForPendingExecution(rbe.GetRedisClient(), op1)

	// The next invocation will merge against the slow op1 above and run a
	// hedged action which will also be slow.
	cmd2 := rbe.Execute(flakyCmd, &rbetest.ExecuteOpts{CheckCache: true, InvocationID: "invocation2"})
	op2 := cmd2.WaitAccepted()
	require.Equal(t, op1, op2, "expected actions to be merged")

	// Run the unlock command, so the next execution of flakyCmd will be fast.
	unlockRes := rbe.Execute(unlockCmd, &rbetest.ExecuteOpts{CheckCache: true, InvocationID: "unlock"}).Wait()
	require.Empty(t, unlockRes.Stderr) // Helps with debugging the unlock command.

	// The next execution should merge against the original execution, but run
	// a second hedge, which will finish quickly.
	cmd3 := rbe.Execute(flakyCmd, &rbetest.ExecuteOpts{CheckCache: true, InvocationID: "invocation3"})
	op3 := cmd3.WaitAccepted()
	require.Equal(t, op1, op3, "expected action to be merged")

	// Let the hedged execution finish.
	time.Sleep(100 * time.Millisecond)

	// op3's hedged execution should populate the action cache, unblocking
	// subsequent invocations.
	cmd4 := rbe.Execute(flakyCmd, &rbetest.ExecuteOpts{CheckCache: true, InvocationID: "invocation4"})
	op4 := cmd4.WaitAccepted()
	require.NotEqual(t, op1, op4, "expected action to be hedged")
	require.Equal(t, "FAST", strings.Trim(cmd4.Wait().Stdout, "\n"))
}

func TestActionMerging_DisabledWithDoNotCache(t *testing.T) {
	rbe := rbetest.NewRBETestEnvWithOptions(t, &rbetest.EnvOptions{ShardedRedis: true})

	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}

	cmd := &repb.Command{
		Arguments: []string{"sh", "-c", "sleep 10"},
		Platform:  platform,
	}

	numOps := 5
	wg := sync.WaitGroup{}
	ops := make(chan string, numOps)
	for i := range numOps {
		wg.Go(func() {
			exec := rbe.Execute(cmd, &rbetest.ExecuteOpts{
				CheckCache:       true,
				DoNotCacheAction: true,
				InvocationID:     fmt.Sprintf("invocation%d", i),
			})
			ops <- exec.WaitAccepted()
		})
	}
	wg.Wait()
	close(ops)

	opsSet := make(map[string]struct{})
	for op := range ops {
		opsSet[op] = struct{}{}
	}
	require.Len(t, opsSet, numOps, "expected all ops to be unique")
}

// An execution that the scheduler is retrying after a failed attempt is still
// pending, so identical requests should keep merging into it.
func TestActionMerging_ExecutionRetriedByScheduler(t *testing.T) {
	rbe := rbetest.NewRBETestEnvWithOptions(t, &rbetest.EnvOptions{ShardedRedis: true})
	rbe.AddBuildBuddyServer()

	// The first attempt fails, once the test allows it, with an error that the
	// scheduler retries. Later attempts block until the end of the test, so the
	// execution stays in flight.
	var attempts atomic.Int32
	firstAttemptMayFail := make(chan struct{})
	failFirstAttempt := sync.OnceFunc(func() { close(firstAttemptMayFail) })
	secondAttemptStarted := make(chan struct{})
	release := make(chan struct{})
	t.Cleanup(func() {
		failFirstAttempt()
		close(release)
	})
	rbe.AddExecutorWithOptions(t, &rbetest.ExecutorOptions{
		RunInterceptor: func(ctx context.Context, original rbetest.RunFunc) *interfaces.CommandResult {
			switch attempts.Add(1) {
			case 1:
				select {
				case <-firstAttemptMayFail:
				case <-ctx.Done():
				}
				return commandutil.ErrorResult(status.InternalError("first attempt fails"))
			case 2:
				close(secondAttemptStarted)
			}
			select {
			case <-release:
			case <-ctx.Done():
			}
			return &interfaces.CommandResult{}
		},
	})

	cmd := &repb.Command{
		// The executor only hands a failed attempt back to the scheduler when
		// the client is not Bazel, which it infers from the CI runner command.
		// The interceptor above replaces the command, so the args are unused.
		Arguments: []string{"./buildbuddy_ci_runner", "..."},
		Platform: &repb.Platform{
			Properties: []*repb.Platform_Property{
				{Name: "OSFamily", Value: runtime.GOOS},
				{Name: "Arch", Value: runtime.GOARCH},
			},
		},
	}
	cmd1 := rbe.Execute(cmd, &rbetest.ExecuteOpts{CheckCache: true, InvocationID: "invocation1"})
	op1 := cmd1.WaitAccepted()

	// Before the retry, an identical request is merged.
	cmd2 := rbe.Execute(cmd, &rbetest.ExecuteOpts{CheckCache: true, InvocationID: "invocation2"})
	op2 := cmd2.WaitAccepted()
	require.Equal(t, op1, op2, "expected the action to be merged into the execution on its first attempt")

	failFirstAttempt()
	select {
	case <-secondAttemptStarted:
	case <-time.After(30 * time.Second):
		require.FailNow(t, "the scheduler did not retry the execution")
	}

	cmd3 := rbe.Execute(cmd, &rbetest.ExecuteOpts{CheckCache: true, InvocationID: "invocation3"})
	op3 := cmd3.WaitAccepted()
	require.Equal(t, op1, op3, "expected the action to be merged into the execution that is being retried")
}

// An execution keeps running when the app that receives its operation updates
// shuts down: the executor moves the stream to another app. The execution is
// still pending, so identical requests should keep merging into it.
func TestActionMerging_PublishOperationStreamMovesToAnotherApp(t *testing.T) {
	// Publish progress often, so that the executor notices the shutdown early.
	flags.Set(t, "executor.task_progress_publish_interval", 50*time.Millisecond)

	rbe := rbetest.NewRBETestEnvWithOptions(t, &rbetest.EnvOptions{ShardedRedis: true})
	app1 := rbe.AddBuildBuddyServer()
	app2 := rbe.AddBuildBuddyServer()

	// Send PublishOperation to app1 while it is healthy and everything else to
	// app2, so that stopping app1 only interrupts the operation stream.
	var app1Healthy atomic.Bool
	app1Healthy.Store(true)
	rbe.AppProxy.SetDirector(func(ctx context.Context, fullMethodName string) (context.Context, *grpc.ClientConn, error) {
		target := app2.GRPCAddress()
		if app1Healthy.Load() && fullMethodName == "/build.bazel.remote.execution.v2.Execution/PublishOperation" {
			target = app1.GRPCAddress()
		}
		conn, err := grpc_client.DialSimpleWithoutPooling(target)
		if err != nil {
			return nil, nil, err
		}
		if md, ok := metadata.FromIncomingContext(ctx); ok {
			ctx = metadata.NewOutgoingContext(ctx, md.Copy())
		}
		return ctx, conn, nil
	})

	// The command blocks until the end of the test, so the execution stays in
	// flight.
	var started sync.Once
	runStarted := make(chan struct{})
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	initialTaskCount := testmetrics.CounterValue(t, metrics.RemoteExecutionTasksStartedCount)
	rbe.AddExecutorWithOptions(t, &rbetest.ExecutorOptions{
		RunInterceptor: func(ctx context.Context, original rbetest.RunFunc) *interfaces.CommandResult {
			started.Do(func() { close(runStarted) })
			select {
			case <-release:
			case <-ctx.Done():
			}
			return &interfaces.CommandResult{}
		},
	})

	cmd := &repb.Command{
		Arguments: []string{"sh", "-c", "sleep 60"},
		Platform: &repb.Platform{
			Properties: []*repb.Platform_Property{
				{Name: "OSFamily", Value: runtime.GOOS},
				{Name: "Arch", Value: runtime.GOARCH},
			},
		},
	}
	cmd1 := rbe.Execute(cmd, &rbetest.ExecuteOpts{CheckCache: true, InvocationID: "invocation1"})
	op1 := cmd1.WaitAccepted()
	select {
	case <-runStarted:
	case <-time.After(30 * time.Second):
		require.FailNow(t, "the command did not start")
	}

	// Before the shutdown, an identical request is merged.
	cmd2 := rbe.Execute(cmd, &rbetest.ExecuteOpts{CheckCache: true, InvocationID: "invocation2"})
	op2 := cmd2.WaitAccepted()
	require.Equal(t, op1, op2, "expected the action to be merged into the running execution")

	// Shut down app1 gracefully, then simulate the end of the grace period.
	app1Healthy.Store(false)
	app1.Shutdown()
	time.Sleep(200 * time.Millisecond)
	app1.Stop()

	cmd3 := rbe.Execute(cmd, &rbetest.ExecuteOpts{CheckCache: true, InvocationID: "invocation3"})
	op3 := cmd3.WaitAccepted()
	require.Equal(t, op1, op3, "expected the action to be merged into the execution that is still running")
	taskCount := testmetrics.CounterValue(t, metrics.RemoteExecutionTasksStartedCount)
	require.Equal(t, 1, int(taskCount-initialTaskCount), "the task should not have been retried")
}

func TestAppShutdownDuringExecution_PublishOperationRetried(t *testing.T) {
	// Set a short progress publish interval since we want to test killing an
	// app while an update stream is in progress, and want to catch the error
	// early.
	flags.Set(t, "executor.task_progress_publish_interval", 50*time.Millisecond)
	initialTasksStartedCount := testmetrics.CounterValue(t, metrics.RemoteExecutionTasksStartedCount)

	rbe := rbetest.NewRBETestEnv(t)

	app1 := rbe.AddBuildBuddyServer()
	app2 := rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	// Set up a custom proxy director that makes sure we choose app1 for the
	// initial PublishOperation request, so that we can test stopping app1 while
	// the task is in progress.
	var mu sync.Mutex
	app1Healthy := true
	director := func(ctx context.Context, fullMethodName string) (context.Context, *grpc.ClientConn, error) {
		mu.Lock()
		target := ""
		if app1Healthy && fullMethodName == "/build.bazel.remote.execution.v2.Execution/PublishOperation" {
			log.Debugf("Routing %q to app 1", fullMethodName)
			target = app1.GRPCAddress()
		} else {
			log.Debugf("Routing %q to app 2", fullMethodName)
			target = app2.GRPCAddress()
		}
		mu.Unlock()

		conn, err := grpc_client.DialSimpleWithoutPooling(target)
		if err != nil {
			return nil, nil, err
		}
		if md, ok := metadata.FromIncomingContext(ctx); ok {
			ctx = metadata.NewOutgoingContext(ctx, md.Copy())
		}
		return ctx, conn, nil
	}
	rbe.AppProxy.SetDirector(director)

	var cmds []*rbetest.ControlledCommand
	for i := range 10 {
		cmd := rbe.ExecuteControlledCommand(fmt.Sprintf("cmd-%d", i), &rbetest.ExecuteControlledOpts{
			// Allow reconnecting with WaitExecution since the test will hard
			// stop the app, which kills the Execute stream.
			AllowReconnect: true,
		})
		cmds = append(cmds, cmd)
	}
	for _, cmd := range cmds {
		cmd.WaitStarted()
	}

	// Maybe give enough time for a few progress updates to be published.
	randSleepMillis(0, 100)

	// Initiate a graceful shutdown of app 1 and have the proxy start directing
	// to app2. As soon as the graceful shutdown starts, the executor should try
	// to reconnect to a different app.
	mu.Lock()
	app1Healthy = false
	mu.Unlock()
	app1.Shutdown()

	// Simulate the shutdown grace period elapsing, which should cause a
	// hard stop of the gRPC server on app 1.
	time.Sleep(200 * time.Millisecond)
	app1.Stop()

	eg := &errgroup.Group{}
	for _, cmd := range cmds {
		eg.Go(func() error {
			// Maybe let the command continue execution for a bit, then exit.
			randSleepMillis(0, 50)

			cmd.Exit(0)
			res := cmd.Wait()
			require.Equal(t, 0, res.ExitCode)
			return res.Err
		})
	}
	err := eg.Wait()
	require.NoError(t, err)

	// Make sure we only ever started a single task execution per command (tasks
	// should not be re-executed just because the app goes down).
	tasksStartedCount := testmetrics.CounterValue(t, metrics.RemoteExecutionTasksStartedCount) - initialTasksStartedCount
	require.Equal(t, float64(len(cmds)), tasksStartedCount, "no tasks should have been retried")
}

func TestAppShutdownDuringExecution_LeaseTaskRetried(t *testing.T) {
	initialTasksStartedCount := testmetrics.CounterValue(t, metrics.RemoteExecutionTasksStartedCount)

	rbe := rbetest.NewRBETestEnv(t)

	schedOpts := &rbetest.BuildBuddyServerOptions{
		SchedulerServerOptions: scheduler_server.Options{
			// Set a short lease TTL since we want to test killing an app while
			// an update stream is in progress, and want to catch the error
			// early.
			LeaseDuration: 50 * time.Millisecond,
		},
	}
	app1 := rbe.AddBuildBuddyServerWithOptions(schedOpts)
	app2 := rbe.AddBuildBuddyServerWithOptions(schedOpts)

	// Set up a custom proxy director that makes sure we choose app1 for the
	// initial LeaseTask request, so that we can test stopping app1 while
	// the task is in progress.
	var mu sync.Mutex
	app1Healthy := true
	director := func(ctx context.Context, fullMethodName string) (context.Context, *grpc.ClientConn, error) {
		mu.Lock()
		target := ""
		if app1Healthy && fullMethodName == "/scheduler.Scheduler/LeaseTask" {
			log.Debugf("Routing %q to app 1", fullMethodName)
			target = app1.GRPCAddress()
		} else {
			log.Debugf("Routing %q to app 2", fullMethodName)
			target = app2.GRPCAddress()
		}
		mu.Unlock()

		conn, err := grpc_client.DialSimpleWithoutPooling(target)
		if err != nil {
			return nil, nil, err
		}
		if md, ok := metadata.FromIncomingContext(ctx); ok {
			ctx = metadata.NewOutgoingContext(ctx, md.Copy())
		}
		return ctx, conn, nil
	}
	rbe.AppProxy.SetDirector(director)

	// Add the executor after the proxy so the executor registers with app 1.
	rbe.AddExecutor(t)

	var cmds []*rbetest.ControlledCommand
	for i := range 10 {
		cmd := rbe.ExecuteControlledCommand(fmt.Sprintf("cmd-%d", i), &rbetest.ExecuteControlledOpts{
			// Allow reconnecting with WaitExecution since the test will hard
			// stop the app, which kills the Execute stream.
			AllowReconnect: true,
		})
		cmds = append(cmds, cmd)
	}
	for _, cmd := range cmds {
		cmd.WaitStarted()
	}

	// Maybe give enough time for a few lease pings to occur.
	randSleepMillis(0, 100)

	// Initiate a graceful shutdown of app 1 and have the proxy start directing
	// to app2. As soon as the graceful shutdown starts, the executor should try
	// to reconnect to a different app.
	mu.Lock()
	app1Healthy = false
	mu.Unlock()
	app1.Shutdown()

	// Simulate the shutdown grace period elapsing, which should cause a
	// hard stop of the gRPC server on app 1.
	time.Sleep(200 * time.Millisecond)
	app1.Stop()

	eg := &errgroup.Group{}
	for _, cmd := range cmds {
		eg.Go(func() error {
			// Maybe let the command continue execution for a bit, then exit.
			randSleepMillis(0, 50)

			cmd.Exit(0)
			res := cmd.Wait()
			require.Equal(t, 0, res.ExitCode)
			return res.Err
		})
	}
	err := eg.Wait()
	require.NoError(t, err)

	// Make sure we only ever started a single task execution per command (tasks
	// should not be re-executed just because the app goes down).
	tasksStartedCount := testmetrics.CounterValue(t, metrics.RemoteExecutionTasksStartedCount) - initialTasksStartedCount
	require.Equal(t, float64(len(cmds)), tasksStartedCount, "no tasks should have been retried")
}

func TestTerminationGracePeriod(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)

	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			// Send SIGTERM after 1s, then SIGKILL 1 minute later if it hasn't
			// finished.
			{Name: "default-timeout", Value: "1s"},
			{Name: "termination-grace-period", Value: "60s"},
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}
	cmd := rbe.Execute(&repb.Command{
		Arguments: []string{"sh", "-c", `
			trap 'echo "Got SIGTERM" && exit 1' TERM
			sleep 999999999
		`},
		Platform: platform,
	}, &rbetest.ExecuteOpts{})

	res := cmd.MustTerminateAbnormally()
	assert.Truef(t, status.IsDeadlineExceededError(res.Err), "expected DeadlineExceeded, got %+#v", res.Err)
	assert.Equal(t, "Got SIGTERM\n", res.Stdout)
}

func TestContainerRegistryBypass(t *testing.T) {
	rbe := rbetest.NewRBETestEnv(t)
	rbe.AddBuildBuddyServer()
	rbe.AddExecutor(t)

	platform := &repb.Platform{
		Properties: []*repb.Platform_Property{
			// container-registry-bypass is only supported for server admin
			// users in impersionation mode - this should fail with an auth
			// error, even if we're setting it in a non-canonical way, using
			// weird casing.
			{Name: "container-ReGiStRy-bypass", Value: "true"},
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		},
	}
	cmd := rbe.Execute(&repb.Command{
		Arguments: []string{"pwd"},
		Platform:  platform,
	}, &rbetest.ExecuteOpts{})

	err := cmd.MustFailToSchedule()
	require.True(t, status.IsUnauthenticatedError(err) || status.IsPermissionDeniedError(err), "expected auth error, got %+#v (%q)", err, err)
}

func TestProactiveCancellation(t *testing.T) {
	for _, forward := range []bool{false, true} {
		t.Run(fmt.Sprintf("forward=%t", forward), func(t *testing.T) {
			testProactiveCancellation(t, forward)
		})
	}
}

func testProactiveCancellation(t *testing.T, forward bool) {
	// Disable work stealing and queue pruning to make scheduling more
	// predictable and make sure we're testing the right thing.
	flags.Set(t, "executor.excess_capacity_threshold", -1)
	flags.Set(t, "executor.queue_trim_interval", 0)
	flags.Set(t, "remote_execution.forward_proactive_cancellations", forward)

	rbe := rbetest.NewRBETestEnv(t)
	rbe.AddBuildBuddyServer()

	// Add 2 single-task executors so each can only run one task at a time.
	executor1 := rbe.AddSingleTaskExecutorWithOptions(t, &rbetest.ExecutorOptions{Name: "executor1"})
	executor2 := rbe.AddSingleTaskExecutorWithOptions(t, &rbetest.ExecutorOptions{Name: "executor2"})
	initialRemovedCount := testmetrics.CounterValueForLabels(t, metrics.RemoteExecutionProactiveTaskCancellationRequests, prometheus.Labels{
		metrics.ProactiveTaskCancellationStatus: "removed_from_queue",
	})

	totalQueueLen := func() int {
		return executor1.QueueLength() + executor2.QueueLength()
	}

	// Schedule command1 to occupy one executor.
	cmd1 := rbe.ExecuteControlledCommand("command1", &rbetest.ExecuteControlledOpts{})
	cmd1TaskID := cmd1.WaitAccepted()
	cmd1.WaitStarted()
	// Make sure both of command1's reservations have been delivered, so that
	// a late one can't be queued behind command2.
	rbe.WaitForTaskReservationsRecorded(cmd1TaskID, executor1, executor2)

	// The other executor should try the lease and fail, then eventually there
	// should be no tasks in either queue.
	require.Eventually(t, func() bool {
		return totalQueueLen() == 0
	}, time.Minute, 10*time.Millisecond)

	// Now schedule command2. Since one executor is busy, command2 should:
	// - Get queued on the busy executor (waiting for resources)
	// - Start running on the other executor
	cmd2 := rbe.ExecuteControlledCommand("command2", &rbetest.ExecuteControlledOpts{})
	cmd2TaskID := cmd2.WaitAccepted()
	cmd2.WaitStarted()

	// Wait for the task reservation to be queued on the busy executor, and
	// recorded for proactive cancellation.
	rbe.WaitForTaskReservationsRecorded(cmd2TaskID, executor1, executor2)
	require.Eventually(t, func() bool {
		return totalQueueLen() == 1
	}, time.Minute, 10*time.Millisecond)

	// Now complete command2. This should trigger proactive cancellation of
	// the task reservation on the other executor.
	cmd2.Exit(0)
	res2 := cmd2.Wait()
	assert.Equal(t, 0, res2.ExitCode)

	// Wait for the cancellation to propagate - total queue length should become
	// 0.
	require.Eventually(t, func() bool {
		return totalQueueLen() == 0
	}, time.Minute, 10*time.Millisecond)
	require.Eventually(t, func() bool {
		return testmetrics.CounterValueForLabels(t, metrics.RemoteExecutionProactiveTaskCancellationRequests, prometheus.Labels{
			metrics.ProactiveTaskCancellationStatus: "removed_from_queue",
		}) == initialRemovedCount+1
	}, time.Minute, 10*time.Millisecond)

	// Clean up: exit command1.
	cmd1.Exit(0)
	res1 := cmd1.Wait()
	assert.Equal(t, 0, res1.ExitCode)
}

func TestProactiveCancellation_AcrossApps(t *testing.T) {
	flags.Set(t, "executor.excess_capacity_threshold", -1)
	flags.Set(t, "executor.queue_trim_interval", 0)
	flags.Set(t, "remote_execution.forward_proactive_cancellations", true)

	rbe := rbetest.NewRBETestEnv(t)
	app1 := rbe.AddBuildBuddyServer()
	app2 := rbe.AddBuildBuddyServer()

	// Pin each executor to a different app, so that the app finalizing a task
	// is never the app holding the other executor's work stream.
	executor1 := rbe.AddSingleTaskExecutorWithOptions(t, &rbetest.ExecutorOptions{Name: "executor1", PinnedApp: app1})
	executor2 := rbe.AddSingleTaskExecutorWithOptions(t, &rbetest.ExecutorOptions{Name: "executor2", PinnedApp: app2})

	totalQueueLen := func() int {
		return executor1.QueueLength() + executor2.QueueLength()
	}

	cmd1 := rbe.ExecuteControlledCommand("command1", &rbetest.ExecuteControlledOpts{})
	cmd1TaskID := cmd1.WaitAccepted()
	cmd1.WaitStarted()
	// Make sure both of command1's reservations have been delivered, so that
	// a late one can't be queued behind command2.
	rbe.WaitForTaskReservationsRecorded(cmd1TaskID, executor1, executor2)
	require.Eventually(t, func() bool {
		return totalQueueLen() == 0
	}, time.Minute, 10*time.Millisecond)

	// command2 can only start on the free executor, and is queued on the busy
	// one. Wait until that reservation is also recorded for proactive
	// cancellation.
	cmd2 := rbe.ExecuteControlledCommand("command2", &rbetest.ExecuteControlledOpts{})
	cmd2TaskID := cmd2.WaitAccepted()
	cmd2.WaitStarted()
	rbe.WaitForTaskReservationsRecorded(cmd2TaskID, executor1, executor2)
	require.Eventually(t, func() bool {
		return totalQueueLen() == 1
	}, time.Minute, 10*time.Millisecond)

	cmd2.Exit(0)
	res2 := cmd2.Wait()
	assert.Equal(t, 0, res2.ExitCode)

	require.Eventually(t, func() bool {
		return totalQueueLen() == 0
	}, time.Minute, 10*time.Millisecond)

	cmd1.Exit(0)
	res1 := cmd1.Wait()
	assert.Equal(t, 0, res1.ExitCode)
}

func TestExternallyRetriedTask_OOMError_MemoryEstimateIncreasedForNextAttempt(t *testing.T) {
	for _, test := range []struct {
		name string
		// observedMemoryFactor is how much memory the task used when it was
		// OOM-killed, as a multiple of its initial memory estimate.
		observedMemoryFactor float64
		// expectResize is whether the OOM kill should increase the task's memory
		// estimate for its next attempt.
		expectResize bool
	}{
		{
			// The task used more memory than its estimate, so its estimate should
			// be increased to cover the observed usage.
			name:                 "task exceeded its memory estimate",
			observedMemoryFactor: 2,
			expectResize:         true,
		},
		{
			// The task used less memory than its estimate (it was OOM-killed for
			// some other reason), so its estimate should be left unchanged.
			name:                 "task stayed within its memory estimate",
			observedMemoryFactor: 0.5,
			expectResize:         false,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			// Create an RBE setup where the test can control the returned command
			// results via resultsChan.
			rbe := rbetest.NewRBETestEnv(t)
			rbe.AddBuildBuddyServer()
			resultsChan := make(chan *interfaces.CommandResult)
			rbe.AddExecutorWithOptions(t, &rbetest.ExecutorOptions{
				Name: "executor1",
				RunInterceptor: func(ctx context.Context, _original rbetest.RunFunc) *interfaces.CommandResult {
					return <-resultsChan
				},
			})

			// Create an arbitrary task that we will execute multiple times and
			// observe how its task size is updated.
			cmdProto := &repb.Command{Arguments: []string{"/bin/true"}}

			// Check the initial memory estimate for this task by running it and
			// observing the reported memory estimate. Do this twice to confirm that
			// the estimate is stable.
			var initialMemoryEstimateBytes int64
			for i := range 2 {
				cmd := rbe.Execute(cmdProto, &rbetest.ExecuteOpts{})
				resultsChan <- &interfaces.CommandResult{}
				res := cmd.Wait()
				estimatedMemoryBytes := res.ActionResult.GetExecutionMetadata().GetEstimatedTaskSize().GetEstimatedMemoryBytes()
				require.Greater(t, estimatedMemoryBytes, int64(0))
				if i > 0 {
					require.Equal(t, initialMemoryEstimateBytes, estimatedMemoryBytes, "memory estimate is not stable")
				} else {
					initialMemoryEstimateBytes = estimatedMemoryBytes
				}
			}
			require.Greater(t, initialMemoryEstimateBytes, int64(0))

			// Execute the task, simulating an OOM error. In the OOM error details,
			// report that the task used observedMemoryFactor times its memory
			// estimate.
			oomObservedMemoryBytes := int64(test.observedMemoryFactor * float64(initialMemoryEstimateBytes))
			cmd := rbe.Execute(cmdProto, &rbetest.ExecuteOpts{})
			resultsChan <- &interfaces.CommandResult{
				Error: oom.Error(oom.Details{
					ObservedMemoryBytes:  oomObservedMemoryBytes,
					EstimatedMemoryBytes: initialMemoryEstimateBytes,
				}),
			}
			res := cmd.MustTerminateAbnormally()
			require.True(t, status.IsUnavailableError(res.Err))

			// Retry the same task, but have it succeed this time.
			cmd = rbe.Execute(cmdProto, &rbetest.ExecuteOpts{})
			resultsChan <- &interfaces.CommandResult{}
			res = cmd.Wait()
			require.Equal(t, 0, res.ExitCode)

			retriedTaskMemoryEstimateBytes := res.ActionResult.GetExecutionMetadata().GetEstimatedTaskSize().GetEstimatedMemoryBytes()
			if test.expectResize {
				// The retry should be scheduled with at least the memory the task
				// used when it was OOM-killed, so that it isn't just OOM-killed
				// again at the same memory level.
				require.GreaterOrEqual(t, retriedTaskMemoryEstimateBytes, oomObservedMemoryBytes)
			} else {
				// The estimate should be unchanged from the initial estimate, since
				// the task didn't actually exceed it.
				require.Equal(t, initialMemoryEstimateBytes, retriedTaskMemoryEstimateBytes)
			}
		})
	}
}

type customResourcesTest struct {
	Name             string
	MeasuredTaskSize *scpb.TaskSize
}

func TestCustomResources(t *testing.T) {
	for _, test := range []customResourcesTest{
		{
			Name: "respects custom resources if measured size is available",
			MeasuredTaskSize: &scpb.TaskSize{
				EstimatedMilliCpu:    1000,
				EstimatedMemoryBytes: 100e6,
			},
		},
		{
			Name:             "respects custom resources if measured size is unavailable",
			MeasuredTaskSize: nil,
		},
	} {
		t.Run(test.Name, func(t *testing.T) {
			testCustomResources(t, test)
		})
	}
}

func testCustomResources(t *testing.T, test customResourcesTest) {
	flags.Set(t, "executor.custom_resources", []resources.CustomResource{
		{Name: "foo", Value: 1.0},
	})
	rbe := rbetest.NewRBETestEnv(t)
	const ex1ID = "executor1"
	const ex2ID = "executor2"
	taskRouter := newFixedNodeTaskRouter([]string{ex1ID, ex2ID})
	rbe.AddBuildBuddyServerWithOptions(&rbetest.BuildBuddyServerOptions{
		EnvModifier: func(env *real_environment.RealEnv) {
			env.SetTaskRouter(taskRouter)
			env.SetTaskSizer(&rbetest.FakeTaskSizer{
				GetImpl: func(ctx context.Context, cmd *repb.Command, props *platform.Properties) *scpb.TaskSize {
					return test.MeasuredTaskSize
				},
			})
		},
	})
	rbe.AddExecutorWithOptions(t, &rbetest.ExecutorOptions{Name: ex1ID})
	rbe.AddExecutorWithOptions(t, &rbetest.ExecutorOptions{Name: ex2ID})

	// First try scheduling a task that requires 2 "foo" resources. This should
	// not be assigned to any executor because the executors each only have 1
	// "foo" resource available.
	{
		cmd := rbe.Execute(&repb.Command{
			Arguments: []string{"pwd"},
			Platform: &repb.Platform{Properties: []*repb.Platform_Property{
				{Name: "OSFamily", Value: runtime.GOOS},
				{Name: "Arch", Value: runtime.GOARCH},
				{Name: "resources:foo", Value: "2.0"},
			}},
		}, &rbetest.ExecuteOpts{})
		err := cmd.MustFailToSchedule()
		require.Error(t, err, "command should fail to start")
		require.Regexp(t, "no registered executors .* can fit a task with .* foo=2", err.Error())
	}

	// Start a task which ties up all "foo" resources on executor1 for the
	// remainder of the test.
	taskRouter.UpdateSubset([]string{ex1ID})
	cmd := rbe.ExecuteControlledCommand("hog-foo", &rbetest.ExecuteControlledOpts{
		Properties: []*repb.Platform_Property{
			{Name: "resources:foo", Value: "1.0"},
		},
	})
	cmd.WaitStarted()
	t.Cleanup(func() {
		cmd.Exit(0)
		cmd.Wait()
	})

	// Run several more tasks, allowing them to run on either ex1 or ex2. Each
	// task should only use a small amount of "foo" and should all fit within a
	// single executor. All tasks should run on ex2 since ex1's "foo" resources
	// are all currently tied up by the command we've started above.
	taskRouter.UpdateSubset([]string{ex1ID, ex2ID})
	var cmds []*rbetest.ControlledCommand
	for i := range 10 {
		log.Infof("Starting smaller commands...")
		cmd := rbe.ExecuteControlledCommand(fmt.Sprintf("cmd-%d", i), &rbetest.ExecuteControlledOpts{
			Properties: []*repb.Platform_Property{
				{Name: "resources:foo", Value: "0.1"},
			},
		})
		cmd.WaitStarted()
		cmds = append(cmds, cmd)
	}
	for _, cmd := range cmds {
		cmd.Exit(0)
		res := cmd.Wait()
		md := res.ActionResult.GetExecutionMetadata()
		assert.Equal(t, ex2ID, md.GetExecutorId())
	}

	// Now that the queue is drained on ex2, we should be able to schedule
	// another task.
	{
		cmd := rbe.ExecuteControlledCommand("one-more-cmd", &rbetest.ExecuteControlledOpts{
			Properties: []*repb.Platform_Property{
				{Name: "resources:foo", Value: "0.1"},
			},
		})
		cmd.WaitStarted()
		cmd.Exit(0)
		res := cmd.Wait()
		md := res.ActionResult.GetExecutionMetadata()
		assert.Equal(t, ex2ID, md.GetExecutorId())
	}
}

func randSleepMillis(min, max int) {
	r := rand.Int63n(int64(max-min)) + int64(min)
	time.Sleep(time.Duration(r))
}

func getProgressStates(t *testing.T, c *rbetest.Command) []repb.ExecutionProgress_ExecutionState {
	var states []repb.ExecutionProgress_ExecutionState
	for _, op := range c.GetOperations() {
		rsp, err := rexec.UnpackOperation(op)
		require.NoError(t, err)
		var progress repb.ExecutionProgress
		ok, err := rexec.FindFirstAuxiliaryMetadata(rsp.ExecuteOperationMetadata.GetPartialExecutionMetadata(), &progress)
		require.NoError(t, err)
		if ok {
			states = append(states, progress.ExecutionState)
		}
	}
	return states
}

func waitForCachedExecuteResponse(ctx context.Context, t testing.TB, rbe *rbetest.Env, res *rbetest.CommandResult) *repb.ExecuteResponse {
	require.Eventually(t, func() bool {
		_, err := execution.GetCachedExecuteResponse(ctx, rbe.GetActionResultStorageClient(), res.ID)
		return err == nil
	}, 1*time.Minute, 100*time.Millisecond)
	execRes, err := execution.GetCachedExecuteResponse(ctx, rbe.GetActionResultStorageClient(), res.ID)
	require.NoError(t, err)
	return execRes
}

func getExecutionAuxiliaryMetadata(t testing.TB, execRes *repb.ExecuteResponse) *espb.ExecutionAuxiliaryMetadata {
	auxMeta := &espb.ExecutionAuxiliaryMetadata{}
	ok, err := rexec.FindFirstAuxiliaryMetadata(execRes.GetResult().GetExecutionMetadata(), auxMeta)
	require.NoError(t, err)
	require.True(t, ok)
	return auxMeta
}

// spliceBlobCounts returns the number of SpliceBlob requests the cache has
// served per metrics.SpliceBlobValidation label value, summed across groups.
func spliceBlobCounts(t *testing.T) map[string]float64 {
	counts := map[string]float64{}
	for _, v := range testmetrics.CounterValues(t, metrics.SpliceBlobCount) {
		counts[v.Labels[metrics.SpliceBlobValidation]] += v.Value
	}
	return counts
}

// executeChunkedOutputAction runs an action whose output is large enough for
// the executor to upload it as chunks and splice them together, checks that
// the output reads back whole, and returns the metrics.SpliceBlobValidation
// label value under which the cache served the SpliceBlob requests meanwhile.
func executeChunkedOutputAction(t *testing.T, rbe *rbetest.Env) string {
	// Outputs larger than four times the average chunk size are chunked, as
	// long as they are also too large for a batch upload.
	const avgChunkSize = 1024 * 1024
	flags.Set(t, "cache.avg_chunk_size_bytes", int64(avgChunkSize))
	const outputSize = 5 * avgChunkSize

	before := spliceBlobCounts(t)
	cmd := rbe.Execute(&repb.Command{
		Arguments:   []string{"sh", "-ec", fmt.Sprintf("head -c %d /dev/urandom > out", outputSize)},
		OutputPaths: []string{"out"},
		Platform: &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: "container-image", Value: "none"},
			{Name: "OSFamily", Value: runtime.GOOS},
			{Name: "Arch", Value: runtime.GOARCH},
		}},
	}, &rbetest.ExecuteOpts{APIKey: rbe.APIKey1})
	res := cmd.Wait()
	require.Equal(t, 0, res.ExitCode, "stderr: %q", res.Stderr)

	// The spliced output must read back whole either way.
	outDir := rbe.DownloadOutputsToNewTempDir(res)
	info, err := os.Stat(filepath.Join(outDir, "out"))
	require.NoError(t, err)
	require.EqualValues(t, outputSize, info.Size())

	// Retries may make the cache serve more than one SpliceBlob request, but
	// it must validate all of them the same way.
	after := spliceBlobCounts(t)
	var served []string
	for validation, count := range after {
		if count > before[validation] {
			served = append(served, validation)
		}
	}
	require.Len(t, served, 1, "SpliceBlob requests served per validation label: before %v, after %v", before, after)
	return served[0]
}

func TestSpliceWithoutValidationExperiment(t *testing.T) {
	for _, tc := range []struct {
		name    string
		enabled bool
		// noIdentityService leaves client identity unconfigured, as on a
		// self-hosted deployment that has not set it up.
		noIdentityService bool
		// anonymousExecutor makes the executor talk to the cache without
		// presenting its client identity.
		anonymousExecutor bool
		validation        string
	}{
		{name: "trusted executor", enabled: true, validation: metrics.SpliceBlobValidationSkipped},
		{name: "experiment disabled", enabled: false, validation: metrics.SpliceBlobValidationFull},
		{name: "no client identity service", enabled: true, noIdentityService: true, validation: metrics.SpliceBlobValidationFull},
		{name: "executor without client identity", enabled: true, anonymousExecutor: true, validation: metrics.SpliceBlobValidationFull},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The cache only skips validation for callers that present an
			// executor (or cache proxy) client identity.
			if !tc.noIdentityService {
				flags.Set(t, "app.client_identity.key", "test-client-identity-key")
				flags.Set(t, "app.client_identity.client", interfaces.ClientIdentityExecutor)
			}
			flags.Set(t, "remote_execution.chunking_enabled", true)
			flags.Set(t, "executor.splice_without_validation", tc.enabled)

			rbe := rbetest.NewRBETestEnv(t)
			rbe.AddBuildBuddyServer()
			executorOpts := &rbetest.ExecutorOptions{}
			if tc.anonymousExecutor {
				executorOpts.CacheConn = rbe.AppProxy.Dial()
			}
			rbe.AddExecutorWithOptions(t, executorOpts)

			require.Equal(t, tc.validation, executeChunkedOutputAction(t, rbe))
		})
	}
}
