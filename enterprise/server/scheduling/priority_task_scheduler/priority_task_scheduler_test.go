package priority_task_scheduler

import (
	"context"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/auth"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/resources"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testmetrics"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/claims"
	"github.com/buildbuddy-io/buildbuddy/server/util/expflag"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/buildbuddy-io/buildbuddy/server/util/usageutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/uuid"
	"github.com/golang-jwt/jwt/v4"
	"github.com/jonboulle/clockwork"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	expb "github.com/buildbuddy-io/buildbuddy/proto/experiments"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	scpb "github.com/buildbuddy-io/buildbuddy/proto/scheduler"
)

const (
	testGroupID1 = "group1"
	testGroupID2 = "group2"
	testGroupID3 = "group3"
)

var (
	testExperiment = expflag.Bool("priority_task_scheduler_test.experiment", false, "Exercises experiment flag propagation from the task to the execution context.")
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m, goleak.IgnoreCurrent())
}

func TestPropagateExecutionTaskValuesToContext_ExperimentFlags(t *testing.T) {
	expflag.SetFlagProvider(expflag.NewContextProvider())
	t.Cleanup(func() { expflag.SetFlagProvider(nil) })
	scheduler := &PriorityTaskScheduler{exec: NewFakeExecutor()}

	task := &repb.ExecutionTask{ExperimentFlags: []*expb.EvaluatedFlag{
		{Name: testExperiment.Name(), Variant: "treatment", Value: &expb.EvaluatedFlag_BoolValue{BoolValue: true}},
	}}
	ctx := scheduler.propagateExecutionTaskValuesToContext(t.Context(), task)
	value, details := testExperiment.GetWithDetails(ctx)
	require.True(t, value)
	require.Equal(t, "treatment", details.GetVariant())
}

func TestPropagateExecutionTaskValuesToContext_UsageClientLabel(t *testing.T) {
	for _, test := range []struct {
		name           string
		executorClient string
		args           []string
		expectedClient string
	}{
		{
			name:           "regular action on regular executor",
			executorClient: "executor",
			args:           []string{"/bin/echo", "hello"},
			expectedClient: "executor",
		},
		{
			name:           "CI runner on regular executor",
			executorClient: "executor",
			args:           []string{"./buildbuddy_ci_runner", "--bes_backend=grpc://localhost:1985"},
			expectedClient: "executor-workflows",
		},
		{
			name:           "Windows CI runner on regular executor",
			executorClient: "executor",
			args:           []string{`.\buildbuddy_ci_runner.exe`},
			expectedClient: "executor-workflows",
		},
		{
			name:           "CI runner on workflows executor",
			executorClient: "executor-workflows",
			args:           []string{"./buildbuddy_ci_runner"},
			expectedClient: "executor-workflows",
		},
		{
			name:           "regular action on workflows executor",
			executorClient: "executor-workflows",
			args:           []string{"/bin/echo", "hello"},
			expectedClient: "executor-workflows",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			originalServerName := usageutil.ServerName()
			usageutil.SetServerName(test.executorClient)
			t.Cleanup(func() { usageutil.SetServerName(originalServerName) })
			scheduler := &PriorityTaskScheduler{exec: NewFakeExecutor()}

			task := &repb.ExecutionTask{Command: &repb.Command{Arguments: test.args}}
			ctx := scheduler.propagateExecutionTaskValuesToContext(t.Context(), task)

			md, ok := metadata.FromOutgoingContext(ctx)
			require.True(t, ok)
			require.Equal(t, []string{test.expectedClient}, md.Get(usageutil.ClientHeaderName))
		})
	}
}

func makeJWT(t *testing.T, groupID string) string {
	tokenString, err := jwt.NewWithClaims(jwt.SigningMethodHS256, &claims.Claims{GroupID: groupID}).SignedString([]byte("test-key"))
	require.NoError(t, err)
	return tokenString
}

// jwtAuthenticatorFunc adapts a function to interfaces.JWTAuthenticator.
type jwtAuthenticatorFunc func(ctx context.Context, tokenString string) (context.Context, error)

func (f jwtAuthenticatorFunc) AuthContextFromJWT(ctx context.Context, tokenString string) (context.Context, error) {
	return f(ctx, tokenString)
}

func TestPriorityTaskScheduler_LeasesTaskAsReservationJWTOwner(t *testing.T) {
	// Mark the contexts that the JWT authenticator returns.
	type verifiedKey struct{}
	env := testenv.GetTestEnv(t)
	env.SetJWTAuthenticator(jwtAuthenticatorFunc(func(ctx context.Context, tokenString string) (context.Context, error) {
		ctx = context.WithValue(ctx, verifiedKey{}, true)
		return auth.ContextWithTrustedJWT(ctx, tokenString), nil
	}))
	env.SetRemoteExecutionClient(&FakeExecutionClient{})
	executor := NewFakeExecutor()
	leaser := NewFakeTaskLeaser()
	scheduler, err := NewPriorityTaskScheduler(env, executor, &FakeRunnerPool{}, leaser, &Options{})
	require.NoError(t, err)
	scheduler.Start()
	ctx := context.Background()
	t.Cleanup(func() {
		assert.NoError(t, scheduler.Shutdown(ctx))
	})

	reservation := &scpb.EnqueueTaskReservationRequest{TaskId: fakeTaskID("task1"), Jwt: makeJWT(t, "GR1")}
	_, err = scheduler.EnqueueTaskReservation(ctx, reservation)
	require.NoError(t, err)

	// The task should be leased, and so run, with the context that the JWT
	// authenticator authenticated as the reservation JWT's owner.
	lease := <-leaser.GrantedLeases
	verified, _ := lease.Context().Value(verifiedKey{}).(bool)
	require.True(t, verified)
	user, err := auth.UserFromTrustedJWT(lease.Context())
	require.NoError(t, err)
	groupID := user.GetGroupID()
	require.Equal(t, "GR1", groupID)

	execution := <-executor.StartedExecutions
	execution.Complete()
	_, err = lease.WaitClosed()
	require.NoError(t, err)
}

func TestPriorityTaskScheduler_RetriesTaskWithRejectedJWT(t *testing.T) {
	env := testenv.GetTestEnv(t)
	env.SetJWTAuthenticator(jwtAuthenticatorFunc(func(ctx context.Context, tokenString string) (context.Context, error) {
		return nil, status.UnauthenticatedError("rejected")
	}))
	env.SetRemoteExecutionClient(&FakeExecutionClient{})
	executor := NewFakeExecutor()
	leaser := NewFakeTaskLeaser()
	scheduler, err := NewPriorityTaskScheduler(env, executor, &FakeRunnerPool{}, leaser, &Options{})
	require.NoError(t, err)
	scheduler.Start()
	ctx := context.Background()
	t.Cleanup(func() {
		assert.NoError(t, scheduler.Shutdown(ctx))
	})

	reservation := &scpb.EnqueueTaskReservationRequest{TaskId: fakeTaskID("task1"), Jwt: makeJWT(t, "GR1")}
	_, err = scheduler.EnqueueTaskReservation(ctx, reservation)
	require.NoError(t, err)

	// The lease should be closed with a retryable error, so that the scheduler
	// reports the error to the client once the task is out of attempts.
	lease := <-leaser.GrantedLeases
	retry, err := lease.WaitClosed()
	isUnauthenticated := status.IsUnauthenticatedError(err)
	require.True(t, isUnauthenticated, "expected Unauthenticated error, got %v", err)
	require.True(t, retry)
	// The task should not have been executed.
	require.Empty(t, executor.StartedExecutions)
}

func newTaskReservationRequest(taskID, taskGroupID string, priority int32) *scpb.EnqueueTaskReservationRequest {
	return &scpb.EnqueueTaskReservationRequest{
		TaskId: taskID,
		SchedulingMetadata: &scpb.SchedulingMetadata{
			TaskGroupId: taskGroupID,
			Priority:    priority,
		},
	}
}

func TestTaskQueue_SingleGroup(t *testing.T) {
	ctx := t.Context()
	q := newTaskQueue(clockwork.NewRealClock())
	require.Equal(t, 0, q.Len())
	require.Nil(t, q.Peek(ctx))

	q.Enqueue(ctx, newTaskReservationRequest("1", testGroupID1, 0))
	require.Equal(t, 1, q.Len())

	// Peeking should return the reservation but not remove it.
	req := q.Peek(ctx)
	require.Equal(t, "1", req.GetTaskId())
	require.Equal(t, 1, q.Len())

	// Dequeueing should return the reservation and remove it.
	req = q.Dequeue()
	require.Equal(t, "1", req.GetTaskId())
	require.Equal(t, 0, q.Len())

	// Queue should be empty.
	require.Equal(t, 0, q.Len())
	require.Nil(t, q.Peek(ctx))

	q.Enqueue(ctx, newTaskReservationRequest("2", testGroupID1, 0))
	q.Enqueue(ctx, newTaskReservationRequest("3", testGroupID1, 0))
	q.Enqueue(ctx, newTaskReservationRequest("4", testGroupID1, 0))
	// Enqueue task "1" last but give it the highest priority so it gets
	// dequeued first.
	q.Enqueue(ctx, newTaskReservationRequest("1", testGroupID1, -1000))

	require.Equal(t, "1", q.Dequeue().GetTaskId())
	require.Equal(t, "2", q.Dequeue().GetTaskId())
	require.Equal(t, "3", q.Dequeue().GetTaskId())
	require.Equal(t, "4", q.Dequeue().GetTaskId())
}

func TestTaskQueue_MultipleGroups(t *testing.T) {
	ctx := t.Context()
	q := newTaskQueue(clockwork.NewRealClock())

	// First group has 3 task reservations.
	q.Enqueue(ctx, newTaskReservationRequest("group1Task1", testGroupID1, 0))
	q.Enqueue(ctx, newTaskReservationRequest("group1Task2", testGroupID1, 0))
	q.Enqueue(ctx, newTaskReservationRequest("group1Task3", testGroupID1, 0))
	// Second group has 1 task reservation.
	q.Enqueue(ctx, newTaskReservationRequest("group2Task1", testGroupID2, 0))
	// Third group has 2 task reservations.
	// group3Task1 is enqueued last, but has higher priority so it should be
	// dequeued first.
	q.Enqueue(ctx, newTaskReservationRequest("group3Task2", testGroupID3, 0))
	q.Enqueue(ctx, newTaskReservationRequest("group3Task1", testGroupID3, -1000))

	require.Equal(t, "group1Task1", q.Dequeue().GetTaskId())
	require.Equal(t, "group2Task1", q.Dequeue().GetTaskId())
	require.Equal(t, "group3Task1", q.Dequeue().GetTaskId())
	require.Equal(t, "group1Task2", q.Dequeue().GetTaskId())
	require.Equal(t, "group3Task2", q.Dequeue().GetTaskId())
	require.Equal(t, "group1Task3", q.Dequeue().GetTaskId())
	require.Nil(t, q.Dequeue())
}

func TestTaskQueue_PrioritizesByAppQueuedTimestamp(t *testing.T) {
	ctx := t.Context()
	startTime := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	clock := clockwork.NewFakeClockAt(startTime)
	q := newTaskQueue(clock)

	// Enqueue a task that was first enqueued on the app just now.
	fresh := newTaskReservationRequest("fresh", testGroupID1, 0)
	fresh.SchedulingMetadata.QueuedTimestamp = timestamppb.New(clock.Now())
	q.Enqueue(ctx, fresh)

	clock.Advance(time.Second)

	// Enqueue a task that was first enqueued on the app a minute before the
	// other tasks, simulating a task that was retried on this executor after
	// originally being queued elsewhere. Even though it arrives at this
	// executor last, it has been waiting the longest overall, so it should be
	// dequeued before the other same-priority tasks.
	retried := newTaskReservationRequest("retried", testGroupID1, 0)
	retried.SchedulingMetadata.QueuedTimestamp = timestamppb.New(startTime.Add(-time.Minute))
	q.Enqueue(ctx, retried)

	// Enqueue a task with no app queued timestamp, simulating an app that
	// doesn't set the field yet. It should fall back to the local enqueue
	// time, placing it after the tasks queued on the app earlier.
	legacy := newTaskReservationRequest("legacy", testGroupID1, 0)
	q.Enqueue(ctx, legacy)

	// Enqueue a task with a higher priority; explicit priority should take
	// precedence over queued timestamps.
	urgent := newTaskReservationRequest("urgent", testGroupID1, -1000)
	urgent.SchedulingMetadata.QueuedTimestamp = timestamppb.New(clock.Now())
	q.Enqueue(ctx, urgent)

	require.Equal(t, "urgent", q.Dequeue().GetTaskId())
	require.Equal(t, "retried", q.Dequeue().GetTaskId())
	require.Equal(t, "fresh", q.Dequeue().GetTaskId())
	require.Equal(t, "legacy", q.Dequeue().GetTaskId())
	require.Nil(t, q.Dequeue())
}

func TestTaskQueue_DedupesTasks(t *testing.T) {
	ctx := t.Context()
	q := newTaskQueue(clockwork.NewRealClock())

	require.True(t, q.Enqueue(ctx, newTaskReservationRequest("1", testGroupID1, 0)))
	require.False(t, q.Enqueue(ctx, newTaskReservationRequest("1", testGroupID1, 0)))

	require.Equal(t, 1, q.Len())
	require.Equal(t, "1", q.Dequeue().GetTaskId())
	require.Equal(t, 0, q.Len())
	require.Nil(t, q.Dequeue())
}

func TestPriorityTaskScheduler_CanFitTaskWithGPUMemory(t *testing.T) {
	for _, testCase := range []struct {
		name     string
		capacity int64
		reserved int64
		request  int64
		wantFit  bool
	}{
		{name: "CPU task without GPU capacity", wantFit: true},
		{name: "GPU task without GPU capacity", request: 1},
		{name: "exact capacity", capacity: 8, request: 8, wantFit: true},
		{name: "exceeds capacity", capacity: 8, request: 9},
		{name: "exact remaining capacity", capacity: 8, reserved: 5, request: 3, wantFit: true},
		{name: "exceeds remaining capacity", capacity: 8, reserved: 5, request: 4},
		{name: "CPU task when GPU memory is full", capacity: 8, reserved: 8, wantFit: true},
		{name: "CPU task after skipped GPU tasks", capacity: 8, reserved: 12, wantFit: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			q := &PriorityTaskScheduler{
				resourceCapacity: &resourceCounts{RAMBytes: 100, CPUMillis: 100, GPUMemoryBytes: testCase.capacity},
			}
			reserved := &resourceCounts{GPUMemoryBytes: testCase.reserved}
			task := &queuedTask{EnqueueTaskReservationRequest: &scpb.EnqueueTaskReservationRequest{
				TaskSize: &scpb.TaskSize{EstimatedMemoryBytes: 1, EstimatedMilliCpu: 1, EstimatedGpuMemoryBytes: testCase.request},
			}}

			// GPU requests must fit the unreserved capacity. CPU-only tasks
			// can run even if earlier tasks reserve more GPU memory than exists.
			require.Equal(t, testCase.wantFit, q.canFitTask(task, reserved))
			require.Equal(t, testCase.reserved, reserved.GPUMemoryBytes)
		})
	}
}

// fakeGPUMemoryDetector reports a fixed GPU memory capacity.
type fakeGPUMemoryDetector struct{ totalBytes int64 }

func (d fakeGPUMemoryDetector) GetTotalGPUMemoryBytes() (int64, error) {
	return d.totalBytes, nil
}

func TestPriorityTaskScheduler_GPUMemoryAccounting(t *testing.T) {
	t.Cleanup(func() {
		require.NoError(t, resources.ConfigureGPU(nil))
	})
	t.Setenv("SYS_GPU_MEMORY_BYTES", "")
	require.NoError(t, resources.ConfigureGPU(fakeGPUMemoryDetector{totalBytes: 8_000_000_000}))
	q, err := NewPriorityTaskScheduler(testenv.GetTestEnv(t), NewFakeExecutor(), &FakeRunnerPool{}, NewFakeTaskLeaser(), &Options{
		RAMBytesCapacityOverride:  100,
		CPUMillisCapacityOverride: 100,
	})
	require.NoError(t, err)
	t.Cleanup(q.rootCancel)
	require.Equal(t, int64(8_000_000_000), q.resourceCapacity.GPUMemoryBytes)
	require.Empty(t, q.resourceCapacity.Custom)

	size := &scpb.TaskSize{EstimatedMemoryBytes: 1, EstimatedMilliCpu: 1, EstimatedGpuMemoryBytes: 4_000_000_000}
	first := &scpb.EnqueueTaskReservationRequest{TaskId: "first", TaskSize: size}
	second := &scpb.EnqueueTaskReservationRequest{TaskId: "second", TaskSize: size}
	queued := &queuedTask{EnqueueTaskReservationRequest: second}

	// Tasks can share the configured GPU memory until their combined usage
	// fills it, even though no custom GPU resource is configured.
	q.trackTask(first, nil)
	require.True(t, q.canFitTask(queued, q.resourcesUsed))
	q.trackTask(second, nil)
	require.Equal(t, int64(8_000_000_000), q.resourcesUsed.GPUMemoryBytes)
	require.False(t, q.canFitTask(queued, q.resourcesUsed))
	require.Contains(t, q.stats(), "GPU memory: 8,000,000,000 of 8,000,000,000 bytes allocated (0 remaining)")

	// Completing a task releases its memory so another GPU task can start.
	q.untrackTask(first, nil)
	require.Equal(t, int64(4_000_000_000), q.resourcesUsed.GPUMemoryBytes)
	require.True(t, q.canFitTask(queued, q.resourcesUsed))
	q.untrackTask(second, nil)
	require.Zero(t, q.resourcesUsed.GPUMemoryBytes)
}

func TestPriorityTaskScheduler_QueueSkipping_GPUMemory(t *testing.T) {
	for _, testCase := range []struct {
		name             string
		used             resourceCounts
		concurrencyLimit int64
		requests         []int64
		wantTaskID       string
	}{
		{name: "first GPU task fits", requests: []int64{8, 4, 0}, wantTaskID: "0"},
		{name: "GPU task fits remaining capacity", used: resourceCounts{GPUMemoryBytes: 4}, requests: []int64{4, 8, 0}, wantTaskID: "0"},
		{name: "small GPU task cannot delay large task", used: resourceCounts{GPUMemoryBytes: 4}, requests: []int64{8, 4}},
		{name: "CPU task skips blocked GPU tasks", used: resourceCounts{GPUMemoryBytes: 4}, requests: []int64{8, 4, 0}, wantTaskID: "2"},
		{name: "CPU reservations prevent skipping", used: resourceCounts{CPUMillis: 98, GPUMemoryBytes: 4}, requests: []int64{8, 4, 0}},
		{name: "RAM reservations prevent skipping", used: resourceCounts{RAMBytes: 98, GPUMemoryBytes: 4}, requests: []int64{8, 4, 0}},
		{name: "concurrency reservations prevent skipping", used: resourceCounts{GPUMemoryBytes: 4, Concurrency: 1}, concurrencyLimit: 2, requests: []int64{8, 0}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			q := &PriorityTaskScheduler{
				q:                newTaskQueue(clockwork.NewRealClock()),
				resourceCapacity: &resourceCounts{RAMBytes: 100, CPUMillis: 100, GPUMemoryBytes: 8, Concurrency: testCase.concurrencyLimit},
				resourcesUsed:    &testCase.used,
			}
			for i, gpuMemory := range testCase.requests {
				q.q.Enqueue(t.Context(), &scpb.EnqueueTaskReservationRequest{
					TaskId:   fmt.Sprint(i),
					TaskSize: &scpb.TaskSize{EstimatedMemoryBytes: 1, EstimatedMilliCpu: 1, EstimatedGpuMemoryBytes: gpuMemory},
				})
			}

			// Backfilling must reserve the resources needed by skipped GPU
			// tasks so later work cannot delay their start.
			before := q.resourcesUsed.Clone()
			task, pos := q.getNextSchedulableTask(t.Context())
			if testCase.wantTaskID == "" {
				require.Nil(t, task)
				require.Nil(t, pos)
			} else {
				require.NotNil(t, task)
				require.Equal(t, testCase.wantTaskID, task.GetTaskId())
				require.Equal(t, task, q.q.DequeueAt(pos))
			}
			require.Equal(t, before, q.resourcesUsed, "searching the queue must not change active resource usage")
		})
	}
}

func TestPriorityTaskScheduler_CustomResourcesDontPreventNormalTaskScheduling(t *testing.T) {
	env := testenv.GetTestEnv(t)
	env.SetRemoteExecutionClient(&FakeExecutionClient{})

	flags.Set(t, "executor.millicpu", 30_000)
	flags.Set(t, "executor.memory_bytes", 64_000_000_000)
	flags.Set(t, "executor.custom_resources", []resources.CustomResource{
		{Name: "gpu", Value: 1.0},
	})
	err := resources.Configure(false /*=mmapLRUEnabled*/)
	require.NoError(t, err)

	executor := NewFakeExecutor()
	runnerPool := &FakeRunnerPool{}
	leaser := NewFakeTaskLeaser()

	scheduler, err := NewPriorityTaskScheduler(env, executor, runnerPool, leaser, &Options{})
	require.NoError(t, err)
	scheduler.Start()
	ctx := context.Background()
	t.Cleanup(func() {
		assert.NoError(t, scheduler.Shutdown(ctx))
	})

	oneCPU := &scpb.TaskSize{
		EstimatedMilliCpu:    1000,
		EstimatedMemoryBytes: 1000,
	}
	oneCPUAndOneGPU := &scpb.TaskSize{
		EstimatedMilliCpu:    1000,
		EstimatedMemoryBytes: 1000,
		CustomResources:      []*scpb.CustomResource{{Name: "gpu", Value: 1.0}},
	}

	// Schedule 2 GPU tasks, where the second task should block waiting for the
	// first task to complete. Then schedule a CPU-only task which should be
	// allowed to "skip ahead" in the queue since it doesn't require any custom
	// resources.
	gpuTask1ID := fakeTaskID("gpu-task-1")
	gpuTask2ID := fakeTaskID("gpu-task-2")
	cpuTask1ID := fakeTaskID("cpu-task-1")

	_, err = scheduler.EnqueueTaskReservation(ctx, &scpb.EnqueueTaskReservationRequest{
		TaskId:             gpuTask1ID,
		TaskSize:           oneCPUAndOneGPU,
		SchedulingMetadata: &scpb.SchedulingMetadata{TaskSize: oneCPUAndOneGPU},
	})
	require.NoError(t, err)
	_, err = scheduler.EnqueueTaskReservation(ctx, &scpb.EnqueueTaskReservationRequest{
		TaskId:             gpuTask2ID,
		TaskSize:           oneCPUAndOneGPU,
		SchedulingMetadata: &scpb.SchedulingMetadata{TaskSize: oneCPUAndOneGPU},
	})
	require.NoError(t, err)
	_, err = scheduler.EnqueueTaskReservation(ctx, &scpb.EnqueueTaskReservationRequest{
		TaskId:             cpuTask1ID,
		TaskSize:           oneCPU,
		SchedulingMetadata: &scpb.SchedulingMetadata{TaskSize: oneCPU},
	})
	require.NoError(t, err)

	execution1 := <-executor.StartedExecutions
	execution2 := <-executor.StartedExecutions

	require.Equal(t, scheduler.q.Len(), 1)

	// Tasks are enqueued synchronously but executed asynchronously, so we
	// assert that both of our expected tasks were started, but in no particular
	// order.
	startedTaskIDs := []string{
		execution1.ScheduledTask.GetExecutionTask().GetExecutionId(),
		execution2.ScheduledTask.GetExecutionTask().GetExecutionId(),
	}
	require.ElementsMatch(t, []string{gpuTask1ID, cpuTask1ID}, startedTaskIDs)

	// Finish the GPU task that is currently running, which should allow the
	// next GPU task to be scheduled.
	var remainingExecution *FakeExecution
	if execution1.ScheduledTask.GetExecutionTask().GetExecutionId() == gpuTask1ID {
		execution1.Complete()
		remainingExecution = execution2
	} else {
		execution2.Complete()
		remainingExecution = execution1
	}

	execution3 := <-executor.StartedExecutions
	require.Equal(t, gpuTask2ID, execution3.ScheduledTask.GetExecutionTask().GetExecutionId())
	require.Equal(t, scheduler.q.Len(), 0)
	execution3.Complete()

	// Complete remaining execution to allow smooth shutdown.
	remainingExecution.Complete()
}

func TestPriorityTaskScheduler_QueueSkipping_LargeCustomResourceTasksNotIndefinitelyBlocked(t *testing.T) {
	env := testenv.GetTestEnv(t)
	env.SetRemoteExecutionClient(&FakeExecutionClient{})

	flags.Set(t, "executor.millicpu", 30_000)
	flags.Set(t, "executor.memory_bytes", 64_000_000_000)
	flags.Set(t, "executor.custom_resources", []resources.CustomResource{
		{Name: "gpu", Value: 2.0},
	})
	err := resources.Configure(false /*=mmapLRUEnabled*/)
	require.NoError(t, err)

	executor := NewFakeExecutor()
	runnerPool := &FakeRunnerPool{}
	leaser := NewFakeTaskLeaser()

	scheduler, err := NewPriorityTaskScheduler(env, executor, runnerPool, leaser, &Options{})
	require.NoError(t, err)
	scheduler.Start()
	ctx := context.Background()
	t.Cleanup(func() {
		assert.NoError(t, scheduler.Shutdown(ctx))
	})

	gpuLargeSize := &scpb.TaskSize{
		EstimatedMilliCpu:    1000,
		EstimatedMemoryBytes: 1000,
		CustomResources:      []*scpb.CustomResource{{Name: "gpu", Value: 2.0}},
	}
	gpuSmallSize := &scpb.TaskSize{
		EstimatedMilliCpu:    1000,
		EstimatedMemoryBytes: 1000,
		CustomResources:      []*scpb.CustomResource{{Name: "gpu", Value: 1.0}},
	}
	gpuLargeTaskID := fakeTaskID("gpu-large")
	gpuSmall1TaskID := fakeTaskID("gpu-small-1")
	gpuSmall2TaskID := fakeTaskID("gpu-small-2")

	// Schedule one task that requires 1 GPU, then one task that requires 2
	// GPUs, then another task that requires 1 GPU. The first GPU task should be
	// allowed to run, and the second GPU task should be blocked waiting for the
	// first GPU task to complete. The third task should *not* skip ahead in the
	// queue - if we keep allowing tasks to skip ahead, then the large GPU task
	// will spend a long time queued.
	_, err = scheduler.EnqueueTaskReservation(ctx, &scpb.EnqueueTaskReservationRequest{
		TaskId:             gpuSmall1TaskID,
		TaskSize:           gpuSmallSize,
		SchedulingMetadata: &scpb.SchedulingMetadata{TaskSize: gpuSmallSize},
	})
	require.NoError(t, err)
	execution1 := <-executor.StartedExecutions
	// gpu-small-1 should have started.
	require.Equal(t, gpuSmall1TaskID, execution1.ScheduledTask.GetExecutionTask().GetExecutionId())

	_, err = scheduler.EnqueueTaskReservation(ctx, &scpb.EnqueueTaskReservationRequest{
		TaskId:             gpuLargeTaskID,
		TaskSize:           gpuLargeSize,
		SchedulingMetadata: &scpb.SchedulingMetadata{TaskSize: gpuLargeSize},
	})
	require.NoError(t, err)
	_, err = scheduler.EnqueueTaskReservation(ctx, &scpb.EnqueueTaskReservationRequest{
		TaskId:             gpuSmall2TaskID,
		TaskSize:           gpuSmallSize,
		SchedulingMetadata: &scpb.SchedulingMetadata{TaskSize: gpuSmallSize},
	})
	require.NoError(t, err)

	// Give enough time for the scheduler to attempt to schedule more tasks.
	// It should not have scheduled any more tasks except the first one.
	// TODO: use testing/synctest here once we're on Go 1.25
	select {
	case ex := <-executor.StartedExecutions:
		require.FailNowf(t, "no tasks should be started until first task completes", "task %q started", ex.ScheduledTask.GetExecutionTask().GetExecutionId())
	case <-time.After(100 * time.Millisecond):
	}
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, scheduler.q.Len(), 2)
	// Complete the first task. The second GPU task should start.
	execution1.Complete()
	execution2 := <-executor.StartedExecutions
	require.Equal(t, scheduler.q.Len(), 1)
	execution2.Complete()
	// Drain the queue.
	execution3 := <-executor.StartedExecutions
	execution3.Complete()
	require.Equal(t, scheduler.q.Len(), 0)

	startedTaskIDs := []string{
		execution1.ScheduledTask.GetExecutionTask().GetExecutionId(),
		execution2.ScheduledTask.GetExecutionTask().GetExecutionId(),
	}
	require.ElementsMatch(t, []string{gpuSmall1TaskID, gpuLargeTaskID}, startedTaskIDs)
}

func TestPriorityTaskScheduler_CustomResourceParentAccountingCeil(t *testing.T) {
	env := testenv.GetTestEnv(t)
	env.SetRemoteExecutionClient(&FakeExecutionClient{})

	flags.Set(t, "executor.millicpu", 30_000)
	flags.Set(t, "executor.memory_bytes", 64_000_000_000)
	flags.Set(t, "executor.custom_resources", []resources.CustomResource{
		{Name: "apple_simulator", Value: 2.0},
		{Name: "sim_version_26_5", Value: 2.0, Parent: "apple_simulator", ParentAccounting: "ceil"},
		{Name: "sim_version_18_0", Value: 2.0, Parent: "apple_simulator", ParentAccounting: "ceil"},
	})
	err := resources.Configure(false /*=mmapLRUEnabled*/)
	require.NoError(t, err)

	executor := NewFakeExecutor()
	runnerPool := &FakeRunnerPool{}
	leaser := NewFakeTaskLeaser()

	scheduler, err := NewPriorityTaskScheduler(env, executor, runnerPool, leaser, &Options{})
	require.NoError(t, err)
	scheduler.Start()
	ctx := context.Background()
	t.Cleanup(func() {
		assert.NoError(t, scheduler.Shutdown(ctx))
	})

	simSize := func(name string, value float32) *scpb.TaskSize {
		return &scpb.TaskSize{
			EstimatedMilliCpu:    1000,
			EstimatedMemoryBytes: 1000,
			CustomResources:      []*scpb.CustomResource{{Name: name, Value: value}},
		}
	}
	enqueue := func(taskID string, size *scpb.TaskSize) {
		_, err := scheduler.EnqueueTaskReservation(ctx, &scpb.EnqueueTaskReservationRequest{
			TaskId:             taskID,
			TaskSize:           size,
			SchedulingMetadata: &scpb.SchedulingMetadata{TaskSize: size},
		})
		require.NoError(t, err)
	}
	waitForStart := func(taskID string) *FakeExecution {
		select {
		case execution := <-executor.StartedExecutions:
			require.Equal(t, taskID, execution.ScheduledTask.GetExecutionTask().GetExecutionId())
			return execution
		case <-time.After(1 * time.Second):
			require.FailNowf(t, "timed out waiting for task to start", "task %q did not start", taskID)
			return nil
		}
	}
	requireNoStart := func() {
		select {
		case execution := <-executor.StartedExecutions:
			require.FailNowf(t, "no task should have started", "task %q started", execution.ScheduledTask.GetExecutionTask().GetExecutionId())
		case <-time.After(100 * time.Millisecond):
		}
	}

	sim26UIID := fakeTaskID("sim-26-5-ui")
	sim26Small1ID := fakeTaskID("sim-26-5-small-1")
	sim26Small2ID := fakeTaskID("sim-26-5-small-2")
	sim18SmallID := fakeTaskID("sim-18-0-small")

	// 1 + 0.1 + 0.1 for the same simulator version should consume 2 parent
	// simulator slots after summing and ceiling the version bucket.
	enqueue(sim26UIID, simSize("sim_version_26_5", 1.0))
	sim26UI := waitForStart(sim26UIID)
	enqueue(sim26Small1ID, simSize("sim_version_26_5", 0.1))
	sim26Small1 := waitForStart(sim26Small1ID)
	enqueue(sim26Small2ID, simSize("sim_version_26_5", 0.1))
	sim26Small2 := waitForStart(sim26Small2ID)

	// A different simulator version would need a third parent simulator slot,
	// so it should wait.
	enqueue(sim18SmallID, simSize("sim_version_18_0", 0.1))
	requireNoStart()
	require.Equal(t, 1, scheduler.q.Len())

	// Dropping from 1.2 to 1.1 still rounds to 2 parent simulator slots.
	sim26Small1.Complete()
	requireNoStart()
	require.Equal(t, 1, scheduler.q.Len())

	// Dropping to 1.0 rounds to 1 parent simulator slot, leaving room for the
	// 18.0 simulator version bucket.
	sim26Small2.Complete()
	sim18Small := waitForStart(sim18SmallID)

	sim26UI.Complete()
	sim18Small.Complete()
}

func TestPriorityTaskScheduler_CanFitTaskWithParentResources(t *testing.T) {
	q := &PriorityTaskScheduler{
		resourceCapacity: &resourceCounts{
			RAMBytes:  100,
			CPUMillis: 100,
			Custom: map[string]customResourceCount{
				"parent": customResource(2),
				"a":      customResource(1.5),
				"b":      customResource(3),
				"other":  customResource(1),
			},
		},
		customResourceParents: map[string]resources.CustomResourceParent{
			"a": {Name: "parent", Accounting: "ceil"},
			"b": {Name: "parent", Accounting: "ceil"},
		},
	}
	for _, test := range []struct {
		name     string
		reserved map[string]float32
		request  map[string]float32
		wantFit  bool
	}{
		{
			name: "unused children consume no parent units", wantFit: true,
			request: map[string]float32{"parent": 2},
		},
		{
			name:    "child capacity still applies",
			request: map[string]float32{"a": 1.6},
		},
		{
			name: "same child shares parent units", wantFit: true,
			reserved: map[string]float32{"a": 1.1}, request: map[string]float32{"a": 0.1},
		},
		{
			name:     "different children use separate parent units",
			reserved: map[string]float32{"a": 1.1}, request: map[string]float32{"b": 0.1},
		},
		{
			name: "exact whole unit leaves room for sibling", wantFit: true,
			reserved: map[string]float32{"a": 1}, request: map[string]float32{"b": 0.1},
		},
		{
			name:     "smallest fraction rounds up",
			reserved: map[string]float32{"a": 1, "b": 0.1}, request: map[string]float32{"a": 0.000001},
		},
		{
			name:     "direct parent request includes child usage",
			reserved: map[string]float32{"a": 1.1}, request: map[string]float32{"parent": 0.1},
		},
		{
			name:     "child request includes direct parent usage",
			reserved: map[string]float32{"parent": 1.1}, request: map[string]float32{"a": 0.1},
		},
		{
			name:    "parent and children in one request",
			request: map[string]float32{"parent": 0.1, "a": 0.1, "b": 0.1},
		},
		{
			name: "siblings in one request fit", wantFit: true,
			request: map[string]float32{"a": 0.1, "b": 0.1},
		},
		{
			name: "unrelated reserved resources do not block task", wantFit: true,
			reserved: map[string]float32{"a": 3}, request: map[string]float32{"other": 1},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			reserved := &resourceCounts{Custom: make(map[string]customResourceCount)}
			for name, value := range test.reserved {
				reserved.Custom[name] = customResource(value)
			}
			size := &scpb.TaskSize{EstimatedMemoryBytes: 1, EstimatedMilliCpu: 1}
			for name, value := range test.request {
				size.CustomResources = append(size.CustomResources, &scpb.CustomResource{Name: name, Value: value})
			}
			task := &queuedTask{EnqueueTaskReservationRequest: &scpb.EnqueueTaskReservationRequest{TaskSize: size}}
			before := reserved.Clone()
			require.Equal(t, test.wantFit, q.canFitTask(task, reserved))
			require.Equal(t, before, reserved, "checking capacity must not change reservations")
		})
	}
}

func TestPriorityTaskScheduler_CustomResourceParentAccountingModes(t *testing.T) {
	for _, test := range []struct {
		name      string
		modeA     string
		modeB     string
		wantUsage float32
		wantFit   bool
	}{
		{name: "default sum", wantUsage: 1.45, wantFit: true},
		{name: "explicit sum", modeA: "sum", modeB: "sum", wantUsage: 1.45, wantFit: true},
		{name: "ceil", modeA: "ceil", modeB: "ceil", wantUsage: 3.25},
		{name: "mixed ceil and sum", modeA: "ceil", modeB: "sum", wantUsage: 2.35},
		{name: "mixed default and ceil", modeB: "ceil", wantUsage: 2.35},
	} {
		t.Run(test.name, func(t *testing.T) {
			flags.Set(t, "executor.custom_resources", []resources.CustomResource{
				{Name: "parent", Value: 2},
				{Name: "a", Value: 2, Parent: "parent", ParentAccounting: test.modeA},
				{Name: "b", Value: 2, Parent: "parent", ParentAccounting: test.modeB},
			})
			q, err := NewPriorityTaskScheduler(testenv.GetTestEnv(t), NewFakeExecutor(), &FakeRunnerPool{}, NewFakeTaskLeaser(), &Options{
				RAMBytesCapacityOverride:  100,
				CPUMillisCapacityOverride: 100,
			})
			require.NoError(t, err)
			size := &scpb.TaskSize{
				EstimatedMemoryBytes: 1,
				EstimatedMilliCpu:    1,
				CustomResources: []*scpb.CustomResource{
					{Name: "a", Value: 1.1},
					{Name: "b", Value: 0.1},
					{Name: "parent", Value: 0.25},
				},
			}
			task := &queuedTask{EnqueueTaskReservationRequest: &scpb.EnqueueTaskReservationRequest{TaskSize: size}}
			require.Equal(t, test.wantFit, q.canFitTask(task, q.resourcesUsed))
			require.Equal(t, customResource(test.wantUsage), q.customResourceUsed(q.taskResourceCounts(size), "parent"))
		})
	}
}

func TestPriorityTaskScheduler_MaxConcurrentTasks(t *testing.T) {
	env := testenv.GetTestEnv(t)
	env.SetRemoteExecutionClient(&FakeExecutionClient{})

	// Give the executor far more CPU and memory than the tasks need, so that
	// the concurrency limit is the only thing that can hold tasks back.
	flags.Set(t, "executor.millicpu", 30_000)
	flags.Set(t, "executor.memory_bytes", 64_000_000_000)
	flags.Set(t, "executor.max_concurrent_tasks", 2)
	err := resources.Configure(false /*=mmapLRUEnabled*/)
	require.NoError(t, err)

	executor := NewFakeExecutor()
	runnerPool := &FakeRunnerPool{}
	leaser := NewFakeTaskLeaser()

	scheduler, err := NewPriorityTaskScheduler(env, executor, runnerPool, leaser, &Options{})
	require.NoError(t, err)
	scheduler.Start()
	ctx := context.Background()
	t.Cleanup(func() {
		assert.NoError(t, scheduler.Shutdown(ctx))
	})

	oneCPU := &scpb.TaskSize{
		EstimatedMilliCpu:    1000,
		EstimatedMemoryBytes: 1000,
	}

	// Enqueue three small tasks. Only two should start, since starting the
	// third would exceed the concurrency limit even though there is plenty of
	// CPU and memory to spare.
	var taskIDs []string
	for i := range 3 {
		taskID := fakeTaskID(fmt.Sprintf("task-%d", i))
		taskIDs = append(taskIDs, taskID)
		_, err = scheduler.EnqueueTaskReservation(ctx, &scpb.EnqueueTaskReservationRequest{
			TaskId:             taskID,
			TaskSize:           oneCPU,
			SchedulingMetadata: &scpb.SchedulingMetadata{TaskSize: oneCPU},
		})
		require.NoError(t, err)
	}
	execution1 := <-executor.StartedExecutions
	execution2 := <-executor.StartedExecutions

	// Give the scheduler a chance to (incorrectly) start the third task.
	select {
	case ex := <-executor.StartedExecutions:
		require.FailNowf(t, "no more tasks should start until a running task completes", "task %q started", ex.ScheduledTask.GetExecutionTask().GetExecutionId())
	case <-time.After(100 * time.Millisecond):
	}
	queueLen := scheduler.q.Len()
	require.Equal(t, 1, queueLen)

	// Complete one of the running tasks. This frees up a concurrency slot, so
	// the third task should start.
	execution1.Complete()
	execution3 := <-executor.StartedExecutions
	queueLen = scheduler.q.Len()
	require.Equal(t, 0, queueLen)

	startedTaskIDs := []string{
		execution1.ScheduledTask.GetExecutionTask().GetExecutionId(),
		execution2.ScheduledTask.GetExecutionTask().GetExecutionId(),
		execution3.ScheduledTask.GetExecutionTask().GetExecutionId(),
	}
	require.ElementsMatch(t, taskIDs, startedTaskIDs)

	// Complete the remaining executions to allow a clean shutdown.
	execution2.Complete()
	execution3.Complete()
}

func TestPriorityTaskScheduler_MaxConcurrentTasks_PreventsQueueSkipping(t *testing.T) {
	env := testenv.GetTestEnv(t)
	env.SetRemoteExecutionClient(&FakeExecutionClient{})

	// Give the executor far more CPU and memory than the tasks need, along
	// with a single GPU and a concurrency limit of 2. Custom resources enable
	// the queue skipping logic, which is where concurrency reservations for
	// queued tasks come into play.
	flags.Set(t, "executor.millicpu", 30_000)
	flags.Set(t, "executor.memory_bytes", 64_000_000_000)
	flags.Set(t, "executor.custom_resources", []resources.CustomResource{
		{Name: "gpu", Value: 1.0},
	})
	flags.Set(t, "executor.max_concurrent_tasks", 2)
	err := resources.Configure(false /*=mmapLRUEnabled*/)
	require.NoError(t, err)

	executor := NewFakeExecutor()
	runnerPool := &FakeRunnerPool{}
	leaser := NewFakeTaskLeaser()

	scheduler, err := NewPriorityTaskScheduler(env, executor, runnerPool, leaser, &Options{})
	require.NoError(t, err)
	scheduler.Start()
	ctx := context.Background()
	t.Cleanup(func() {
		assert.NoError(t, scheduler.Shutdown(ctx))
	})

	oneCPU := &scpb.TaskSize{
		EstimatedMilliCpu:    1000,
		EstimatedMemoryBytes: 1000,
	}
	oneCPUAndOneGPU := &scpb.TaskSize{
		EstimatedMilliCpu:    1000,
		EstimatedMemoryBytes: 1000,
		CustomResources:      []*scpb.CustomResource{{Name: "gpu", Value: 1.0}},
	}
	gpuTask1ID := fakeTaskID("gpu-task-1")
	gpuTask2ID := fakeTaskID("gpu-task-2")
	cpuTask1ID := fakeTaskID("cpu-task-1")

	// Start a GPU task, which takes the only GPU and one of the two
	// concurrency slots.
	_, err = scheduler.EnqueueTaskReservation(ctx, &scpb.EnqueueTaskReservationRequest{
		TaskId:             gpuTask1ID,
		TaskSize:           oneCPUAndOneGPU,
		SchedulingMetadata: &scpb.SchedulingMetadata{TaskSize: oneCPUAndOneGPU},
	})
	require.NoError(t, err)
	execution1 := <-executor.StartedExecutions
	startedTaskID := execution1.ScheduledTask.GetExecutionTask().GetExecutionId()
	require.Equal(t, gpuTask1ID, startedTaskID)

	// Enqueue a second GPU task, then a CPU-only task. The second GPU task
	// is blocked waiting for the GPU, and it reserves the remaining
	// concurrency slot while it waits. So even though the CPU-only task
	// would fit in terms of CPU, memory, and GPU, it must not skip ahead.
	_, err = scheduler.EnqueueTaskReservation(ctx, &scpb.EnqueueTaskReservationRequest{
		TaskId:             gpuTask2ID,
		TaskSize:           oneCPUAndOneGPU,
		SchedulingMetadata: &scpb.SchedulingMetadata{TaskSize: oneCPUAndOneGPU},
	})
	require.NoError(t, err)
	_, err = scheduler.EnqueueTaskReservation(ctx, &scpb.EnqueueTaskReservationRequest{
		TaskId:             cpuTask1ID,
		TaskSize:           oneCPU,
		SchedulingMetadata: &scpb.SchedulingMetadata{TaskSize: oneCPU},
	})
	require.NoError(t, err)
	select {
	case ex := <-executor.StartedExecutions:
		require.FailNowf(t, "no tasks should start until the first GPU task completes", "task %q started", ex.ScheduledTask.GetExecutionTask().GetExecutionId())
	case <-time.After(100 * time.Millisecond):
	}
	queueLen := scheduler.q.Len()
	require.Equal(t, 2, queueLen)

	// Complete the first GPU task. The second GPU task is at the front of the
	// queue and can now take the GPU, so it should start before the CPU-only
	// task.
	execution1.Complete()
	execution2 := <-executor.StartedExecutions
	startedTaskID = execution2.ScheduledTask.GetExecutionTask().GetExecutionId()
	require.Equal(t, gpuTask2ID, startedTaskID)

	// Complete the second GPU task, which lets the CPU-only task start.
	execution2.Complete()
	execution3 := <-executor.StartedExecutions
	startedTaskID = execution3.ScheduledTask.GetExecutionTask().GetExecutionId()
	require.Equal(t, cpuTask1ID, startedTaskID)
	queueLen = scheduler.q.Len()
	require.Equal(t, 0, queueLen)
	execution3.Complete()
}

func TestPriorityTaskScheduler_ExclusiveTaskScheduling(t *testing.T) {
	env := testenv.GetTestEnv(t)
	env.SetRemoteExecutionClient(&FakeExecutionClient{})

	// Give the executor far more CPU and memory than the tasks need, so that
	// exclusive scheduling is the only thing that can hold tasks back.
	flags.Set(t, "executor.millicpu", 30_000)
	flags.Set(t, "executor.memory_bytes", 64_000_000_000)
	flags.Set(t, "executor.exclusive_task_scheduling", true)
	err := resources.Configure(false /*=mmapLRUEnabled*/)
	require.NoError(t, err)

	executor := NewFakeExecutor()
	runnerPool := &FakeRunnerPool{}
	leaser := NewFakeTaskLeaser()

	scheduler, err := NewPriorityTaskScheduler(env, executor, runnerPool, leaser, &Options{})
	require.NoError(t, err)
	scheduler.Start()
	ctx := context.Background()
	t.Cleanup(func() {
		assert.NoError(t, scheduler.Shutdown(ctx))
	})

	oneCPU := &scpb.TaskSize{
		EstimatedMilliCpu:    1000,
		EstimatedMemoryBytes: 1000,
	}

	// Enqueue two small tasks. Only the first should start, since exclusive
	// task scheduling allows a single task at a time.
	task1ID := fakeTaskID("task-1")
	task2ID := fakeTaskID("task-2")
	_, err = scheduler.EnqueueTaskReservation(ctx, &scpb.EnqueueTaskReservationRequest{
		TaskId:             task1ID,
		TaskSize:           oneCPU,
		SchedulingMetadata: &scpb.SchedulingMetadata{TaskSize: oneCPU},
	})
	require.NoError(t, err)
	_, err = scheduler.EnqueueTaskReservation(ctx, &scpb.EnqueueTaskReservationRequest{
		TaskId:             task2ID,
		TaskSize:           oneCPU,
		SchedulingMetadata: &scpb.SchedulingMetadata{TaskSize: oneCPU},
	})
	require.NoError(t, err)
	execution1 := <-executor.StartedExecutions
	startedTaskID := execution1.ScheduledTask.GetExecutionTask().GetExecutionId()
	require.Equal(t, task1ID, startedTaskID)

	// Give the scheduler a chance to (incorrectly) start the second task.
	select {
	case ex := <-executor.StartedExecutions:
		require.FailNowf(t, "no more tasks should start until the running task completes", "task %q started", ex.ScheduledTask.GetExecutionTask().GetExecutionId())
	case <-time.After(100 * time.Millisecond):
	}
	queueLen := scheduler.q.Len()
	require.Equal(t, 1, queueLen)

	// Complete the running task. The second task should start.
	execution1.Complete()
	execution2 := <-executor.StartedExecutions
	startedTaskID = execution2.ScheduledTask.GetExecutionTask().GetExecutionId()
	require.Equal(t, task2ID, startedTaskID)
	queueLen = scheduler.q.Len()
	require.Equal(t, 0, queueLen)
	execution2.Complete()
}

func TestNewPriorityTaskScheduler_RejectsInvalidConcurrencyLimit(t *testing.T) {
	for _, testCase := range []struct {
		name                    string
		exclusiveTaskScheduling bool
		maxConcurrentTasks      int
	}{
		{name: "both flags set", exclusiveTaskScheduling: true, maxConcurrentTasks: 1},
		{name: "negative max_concurrent_tasks", maxConcurrentTasks: -1},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			env := testenv.GetTestEnv(t)
			flags.Set(t, "executor.exclusive_task_scheduling", testCase.exclusiveTaskScheduling)
			flags.Set(t, "executor.max_concurrent_tasks", testCase.maxConcurrentTasks)

			// The scheduler should refuse to start up with a concurrency limit
			// that is either conflicting or nonsensical, rather than picking
			// an interpretation on its own.
			_, err := NewPriorityTaskScheduler(env, NewFakeExecutor(), &FakeRunnerPool{}, NewFakeTaskLeaser(), &Options{})
			require.Error(t, err)
			isInvalidArgument := status.IsInvalidArgumentError(err)
			require.True(t, isInvalidArgument, "unexpected error: %s", err)
		})
	}
}

func TestPriorityTaskScheduler_ExecutionErrorHandling(t *testing.T) {
	for _, test := range []struct {
		name string

		executionErr          error
		executionErrRetryable bool
		streamCloseAndRecvErr error

		expectedLeaseCloseRetry bool
		expectedLeaseCloseErr   error
	}{
		{
			name:                    "should close lease with non-retryable execution error if operation update succeeds",
			executionErr:            status.UnavailableError("execution error injected by test"),
			executionErrRetryable:   false,
			streamCloseAndRecvErr:   nil,
			expectedLeaseCloseRetry: false,
			expectedLeaseCloseErr:   status.UnavailableError("execution error injected by test"),
		},
		{
			name:                    "should retry task even on non-retryable execution error if operation update fails",
			executionErr:            status.UnavailableError("execution error injected by test"),
			executionErrRetryable:   false,
			streamCloseAndRecvErr:   status.UnavailableError("operation update error injected by test"),
			expectedLeaseCloseRetry: true,
			expectedLeaseCloseErr:   status.UnavailableError("finalize execution update stream: operation update error injected by test"),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			env := testenv.GetTestEnv(t)
			executionClient := &FakeExecutionClient{}
			env.SetRemoteExecutionClient(executionClient)
			executor := NewFakeExecutor()
			runnerPool := &FakeRunnerPool{}
			leaser := NewFakeTaskLeaser()
			scheduler, err := NewPriorityTaskScheduler(env, executor, runnerPool, leaser, &Options{})
			require.NoError(t, err)
			scheduler.Start()
			ctx := context.Background()
			t.Cleanup(func() {
				assert.NoError(t, scheduler.Shutdown(ctx))
			})

			// Set up the fake execution client to inject a failure into CloseAndRecv.
			executionClient.CloseAndRecvErr = test.streamCloseAndRecvErr

			// Start a task.
			reservation := &scpb.EnqueueTaskReservationRequest{TaskId: fakeTaskID("task1")}
			_, err = scheduler.EnqueueTaskReservation(ctx, reservation)
			require.NoError(t, err)

			// Fail the task with an error that is normally non-retryable, but because
			// the operation update failed, we have to retry because otherwise the
			// client won't be notified of the failure.
			task := <-executor.StartedExecutions
			task.CompleteWith(test.executionErrRetryable, test.executionErr)

			// Inspect the lease and make sure it was closed with a retry.
			lease := <-leaser.GrantedLeases
			retry, err := lease.WaitClosed()
			if test.expectedLeaseCloseErr == nil {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.Equal(t, test.expectedLeaseCloseErr.Error(), err.Error(), "unexpected lease close error")
			}
			require.Equal(t, test.expectedLeaseCloseRetry, retry, "unexpected lease retry value")
		})
	}
}

func TestLocalEnqueueTimestamp(t *testing.T) {
	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	startTime := time.Now().UTC()
	clock := clockwork.NewFakeClockAt(startTime)
	env.SetClock(clock)
	env.SetRemoteExecutionClient(&FakeExecutionClient{})
	executor := NewFakeExecutor()
	runnerPool := &FakeRunnerPool{}
	leaser := NewFakeTaskLeaser()
	scheduler, err := NewPriorityTaskScheduler(env, executor, runnerPool, leaser, &Options{})
	require.NoError(t, err)
	scheduler.Start()
	t.Cleanup(func() {
		assert.NoError(t, scheduler.Shutdown(ctx))
	})

	// Start a task.
	reservation := &scpb.EnqueueTaskReservationRequest{TaskId: fakeTaskID("task1")}
	_, err = scheduler.EnqueueTaskReservation(ctx, reservation)
	require.NoError(t, err)
	task := <-executor.StartedExecutions
	task.Complete()

	// Make sure the local enqueue timestamp looks correct.
	require.Equal(t, startTime, task.ScheduledTask.GetWorkerQueuedTimestamp().AsTime())
}

func TestTotalRunningTaskExecutionDuration(t *testing.T) {
	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	startTime := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	clock := clockwork.NewFakeClockAt(startTime)
	env.SetClock(clock)
	env.SetRemoteExecutionClient(&FakeExecutionClient{})
	executor := NewFakeExecutor()
	runnerPool := &FakeRunnerPool{}
	leaser := NewFakeTaskLeaser()

	scheduler, err := NewPriorityTaskScheduler(env, executor, runnerPool, leaser, &Options{})
	require.NoError(t, err)
	scheduler.Start()
	t.Cleanup(func() {
		assert.NoError(t, scheduler.Shutdown(ctx))
	})

	// With no tasks running, the total execution duration should be zero.
	require.Equal(t, time.Duration(0), scheduler.TotalRunningTaskExecutionDuration())

	// Start a task. It just started executing, so the total should still be
	// zero.
	task1ID := fakeTaskID("task1")
	_, err = scheduler.EnqueueTaskReservation(ctx, &scpb.EnqueueTaskReservationRequest{TaskId: task1ID})
	require.NoError(t, err)
	execution1 := <-executor.StartedExecutions
	require.Equal(t, time.Duration(0), scheduler.TotalRunningTaskExecutionDuration())

	// After 10 seconds, the running task has 10 seconds of execution
	// progress.
	clock.Advance(10 * time.Second)
	require.Equal(t, 10*time.Second, scheduler.TotalRunningTaskExecutionDuration())

	// Start a second task, then let 20 more seconds pass. The first task has
	// now been executing for 30 seconds and the second for 20 seconds, so
	// the total should be 50 seconds.
	task2ID := fakeTaskID("task2")
	_, err = scheduler.EnqueueTaskReservation(ctx, &scpb.EnqueueTaskReservationRequest{TaskId: task2ID})
	require.NoError(t, err)
	execution2 := <-executor.StartedExecutions
	clock.Advance(20 * time.Second)
	require.Equal(t, 50*time.Second, scheduler.TotalRunningTaskExecutionDuration())

	// Complete the first task. Only the second task's 20 seconds of
	// execution progress should remain. Task completion is asynchronous, so
	// poll for the expected value.
	execution1.Complete()
	require.Eventually(t, func() bool {
		return scheduler.TotalRunningTaskExecutionDuration() == 20*time.Second
	}, 5*time.Second, 10*time.Millisecond)

	// Complete the second task; the total should drop back to zero.
	execution2.Complete()
	require.Eventually(t, func() bool {
		return scheduler.TotalRunningTaskExecutionDuration() == 0
	}, 5*time.Second, 10*time.Millisecond)
}

func TestPriorityTaskScheduler_GroupResourceMetrics(t *testing.T) {
	metrics.RemoteExecutionAssignedMilliCPUByGroup.Reset()
	metrics.RemoteExecutionAssignedRAMBytesByGroup.Reset()

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	env.SetRemoteExecutionClient(&FakeExecutionClient{})
	executor := NewFakeExecutor()
	runnerPool := &FakeRunnerPool{}
	leaser := NewFakeTaskLeaser()

	scheduler, err := NewPriorityTaskScheduler(env, executor, runnerPool, leaser, &Options{
		RAMBytesCapacityOverride:  10_000,
		CPUMillisCapacityOverride: 10_000,
	})
	require.NoError(t, err)
	require.NoError(t, scheduler.Start())
	t.Cleanup(func() {
		assert.NoError(t, scheduler.Shutdown(ctx))
	})

	enqueue := func(taskID, groupID string, milliCPU, ramBytes int64) *FakeExecution {
		size := &scpb.TaskSize{EstimatedMilliCpu: milliCPU, EstimatedMemoryBytes: ramBytes}
		_, err := scheduler.EnqueueTaskReservation(ctx, &scpb.EnqueueTaskReservationRequest{
			TaskId:   fakeTaskID(taskID),
			TaskSize: size,
			SchedulingMetadata: &scpb.SchedulingMetadata{
				TaskGroupId: groupID,
				TaskSize:    size,
			},
		})
		require.NoError(t, err)
		return <-executor.StartedExecutions
	}
	// seriesCount returns the number of groups with a reserved CPU series.
	seriesCount := func() int {
		return promtestutil.CollectAndCount(metrics.RemoteExecutionAssignedMilliCPUByGroup)
	}
	gaugeValues := func(groupID string) (float64, float64) {
		labels := prometheus.Labels{metrics.GroupID: groupID}
		return testmetrics.GaugeValueForLabels(t, metrics.RemoteExecutionAssignedMilliCPUByGroup, labels),
			testmetrics.GaugeValueForLabels(t, metrics.RemoteExecutionAssignedRAMBytesByGroup, labels)
	}

	// Resources are attributed to each task's group as soon as it starts.
	// Tasks without a group count toward the anonymous group.
	group1Task1 := enqueue("group1-task1", testGroupID1, 1000, 1000)
	group1Task2 := enqueue("group1-task2", testGroupID1, 2000, 3000)
	group2Task1 := enqueue("group2-task1", testGroupID2, 500, 700)
	anonTask := enqueue("anon-task", "", 300, 200)
	cpu, ram := gaugeValues(testGroupID1)
	require.Equal(t, float64(3000), cpu)
	require.Equal(t, float64(4000), ram)
	cpu, ram = gaugeValues(testGroupID2)
	require.Equal(t, float64(500), cpu)
	require.Equal(t, float64(700), ram)
	cpu, ram = gaugeValues(interfaces.AuthAnonymousUser)
	require.Equal(t, float64(300), cpu)
	require.Equal(t, float64(200), ram)
	require.Equal(t, 3, seriesCount())

	// Finishing one of group 1's tasks releases only that task's resources.
	// Task completion is asynchronous, so poll for the expected values.
	group1Task1.Complete()
	require.Eventually(t, func() bool {
		cpu, ram := gaugeValues(testGroupID1)
		return cpu == 2000 && ram == 3000
	}, 5*time.Second, 10*time.Millisecond)

	// Once a group's last task finishes, its series are removed entirely
	// rather than left at zero.
	group1Task2.Complete()
	anonTask.Complete()
	require.Eventually(t, func() bool {
		return seriesCount() == 1
	}, 5*time.Second, 10*time.Millisecond)
	cpu, ram = gaugeValues(testGroupID2)
	require.Equal(t, float64(500), cpu)
	require.Equal(t, float64(700), ram)
	scheduler.mu.Lock()
	require.Equal(t, []string{testGroupID2}, slices.Collect(maps.Keys(scheduler.resourcesUsedByGroup)))
	scheduler.mu.Unlock()

	group2Task1.Complete()
}

func TestRemoveTaskFromQueue(t *testing.T) {
	ctx := t.Context()
	// Try a few runs where we enqueue several tasks, cancel a few tasks, then
	// after dequeueing the remaining tasks, we should only dequeue the tasks
	// that were not cancelled.
	for range 10 {
		q := newTaskQueue(clockwork.NewRealClock())

		// Enqueue a bunch of tasks, with various group IDs to make sure we're
		// also exercising the per-group queueing logic.
		const numTasks = 32
		var taskIDs []string
		for taskIDInt := range numTasks {
			taskID := fakeTaskID(fmt.Sprintf("%d", taskIDInt))
			taskIDs = append(taskIDs, taskID)
			groupIDInt := rand.Intn(3)
			q.Enqueue(ctx, &scpb.EnqueueTaskReservationRequest{
				TaskId: taskID,
				SchedulingMetadata: &scpb.SchedulingMetadata{
					TaskGroupId: fmt.Sprintf("GR%d", groupIDInt),
				},
			})
		}

		// Pick a few random tasks to cancel, and remove them from the list of
		// expected task IDs.
		for range 3 {
			i := rand.Intn(len(taskIDs))
			canceledTaskID := taskIDs[i]
			taskIDs = append(taskIDs[:i], taskIDs[i+1:]...)
			q.DequeueAt(q.FindTask(canceledTaskID))
		}

		// Dequeue the remaining tasks and make sure they are the ones that were
		// not cancelled.
		var dequeuedTaskIDs []string
		for range taskIDs {
			task := q.Dequeue()
			dequeuedTaskIDs = append(dequeuedTaskIDs, task.GetTaskId())
		}
		require.Nil(t, q.Dequeue())
		require.ElementsMatch(t, taskIDs, dequeuedTaskIDs)
	}
}

func fakeTaskID(label string) string {
	return label + "/uploads/" + uuid.New() + "/blobs/2c26b46b68ffc68ff99b453c1d30413413422d706483bfa0f98a5e886266e7ae/3"
}

type FakeExecutor struct {
	StartedExecutions chan *FakeExecution
}

func NewFakeExecutor() *FakeExecutor {
	return &FakeExecutor{
		StartedExecutions: make(chan *FakeExecution, 100),
	}
}

type FakeExecution struct {
	ScheduledTask *repb.ScheduledTask
	retry         bool
	err           error
	completeCh    chan struct{}
}

func (e *FakeExecution) Complete() {
	close(e.completeCh)
}

func (e *FakeExecution) CompleteWith(retry bool, err error) {
	e.retry = retry
	e.err = err
	close(e.completeCh)
}

func (e *FakeExecutor) ID() string {
	return "fake-executor-id"
}

func (e *FakeExecutor) HostID() string {
	return "fake-host-id"
}

func (e *FakeExecutor) ExecuteTaskAndStreamResults(ctx context.Context, st *repb.ScheduledTask, stream interfaces.Publisher) (retry bool, err error) {
	log.Debugf("FakeExecutor: starting task %q", st.GetExecutionTask().GetExecutionId())
	fe := &FakeExecution{
		ScheduledTask: st,
		completeCh:    make(chan struct{}),
	}
	e.StartedExecutions <- fe
	<-fe.completeCh
	log.Debugf("FakeExecutor: completed task %q (retry=%t, err=%v)", st.GetExecutionTask().GetExecutionId(), fe.retry, fe.err)
	return fe.retry, fe.err
}

type FakeRunnerPool struct {
	interfaces.RunnerPool
}

func (*FakeRunnerPool) Wait() {
}

type FakeTaskLeaser struct {
	GrantedLeases chan *FakeLease
}

func NewFakeTaskLeaser() *FakeTaskLeaser {
	return &FakeTaskLeaser{
		GrantedLeases: make(chan *FakeLease, 512),
	}
}

func (f *FakeTaskLeaser) Lease(ctx context.Context, taskID string) (interfaces.TaskLease, error) {
	lease := &FakeLease{
		ctx:    ctx,
		taskID: taskID,
		closed: make(chan struct{}),
	}
	f.GrantedLeases <- lease
	return lease, nil
}

type FakeLease struct {
	err   error
	retry bool

	ctx    context.Context
	taskID string
	closed chan struct{}
}

func (f *FakeLease) Task() *repb.ExecutionTask {
	return &repb.ExecutionTask{
		ExecutionId: f.taskID,
	}
}

func (f *FakeLease) Context() context.Context {
	return f.ctx
}

func (f *FakeLease) Close(ctx context.Context, err error, retry bool) {
	f.err = err
	f.retry = retry
	close(f.closed)
}

func (f *FakeLease) WaitClosed() (retry bool, err error) {
	<-f.closed
	return f.retry, f.err
}

// TODO: fake the operation publisher instead of faking the low-level
// ExecutionClient.
type FakeExecutionClient struct {
	repb.ExecutionClient

	// CloseAndRecvErr is the error to be returned from any CloseAndRecv call on
	// any PublishOperationClient.
	CloseAndRecvErr error
}

func (f *FakeExecutionClient) PublishOperation(ctx context.Context, opts ...grpc.CallOption) (repb.Execution_PublishOperationClient, error) {
	return &FakePublishOperationClient{
		CloseAndRecvErr: f.CloseAndRecvErr,
	}, nil
}

type FakePublishOperationClient struct {
	repb.Execution_PublishOperationClient

	// CloseAndRecvErr is the error to return from CloseAndRecv.
	CloseAndRecvErr error
}

func (f *FakePublishOperationClient) CloseAndRecv() (*repb.PublishOperationResponse, error) {
	return nil, f.CloseAndRecvErr
}

func TestStartAfterStopFails(t *testing.T) {
	env := testenv.GetTestEnv(t)
	scheduler, err := NewPriorityTaskScheduler(env, NewFakeExecutor(), &FakeRunnerPool{}, NewFakeTaskLeaser(), &Options{})
	require.NoError(t, err)
	require.NoError(t, scheduler.Start())
	require.NoError(t, scheduler.Stop())

	err = scheduler.Start()
	require.True(t, status.IsFailedPreconditionError(err), "got %v", err)
}

func TestStopCancelsDelayedEnqueue(t *testing.T) {
	env := testenv.GetTestEnv(t)
	scheduler, err := NewPriorityTaskScheduler(env, NewFakeExecutor(), &FakeRunnerPool{}, NewFakeTaskLeaser(), &Options{})
	require.NoError(t, err)
	require.NoError(t, scheduler.Start())

	req := newTaskReservationRequest(fakeTaskID("delayed"), "group1", 0)
	req.Delay = durationpb.New(time.Hour)
	_, err = scheduler.EnqueueTaskReservation(context.Background(), req)
	require.NoError(t, err)

	// Stop returns without waiting for the delay, and TestMain fails if the
	// delayed enqueue's goroutine is still running.
	require.NoError(t, scheduler.Stop())
	require.Empty(t, scheduler.GetQueuedTaskReservations())
}

type capturingExecutionClient struct {
	FakeExecutionClient
	lastPublishMD metadata.MD
}

func (c *capturingExecutionClient) PublishOperation(ctx context.Context, opts ...grpc.CallOption) (repb.Execution_PublishOperationClient, error) {
	c.lastPublishMD, _ = metadata.FromOutgoingContext(ctx)
	return c.FakeExecutionClient.PublishOperation(ctx, opts...)
}

func TestPublishOperationForwardsExecutorAPIKey(t *testing.T) {
	flags.Set(t, "executor.api_key", "test-executor-api-key")

	env := testenv.GetTestEnv(t)
	fakeExecClient := &capturingExecutionClient{}
	env.SetRemoteExecutionClient(fakeExecClient)

	scheduler, err := NewPriorityTaskScheduler(env, NewFakeExecutor(), &FakeRunnerPool{}, NewFakeTaskLeaser(), &Options{})
	require.NoError(t, err)

	pub, err := scheduler.publishOperation(context.Background(), fakeTaskID("task-1"))
	require.NoError(t, err)
	_, err = pub.CloseAndRecv()
	require.NoError(t, err)

	assert.Equal(t, []string{"test-executor-api-key"}, fakeExecClient.lastPublishMD.Get(authutil.ExecutorAPIKeyHeader))
}
