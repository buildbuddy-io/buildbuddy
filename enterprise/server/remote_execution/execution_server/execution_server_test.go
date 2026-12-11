package execution_server_test

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/backends/redis_execution_collector"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/experiments"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/execution_server"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/oom"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/operation"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/tasksize"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/exptest"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/testredis"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/ci_runner_env"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/execution"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/redisutil"
	"github.com/buildbuddy-io/buildbuddy/proto/capability"
	"github.com/buildbuddy-io/buildbuddy/proto/invocation_status"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/cachetools"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/tables"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testauth"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testcache"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testfs"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testusage"
	"github.com/buildbuddy-io/buildbuddy/server/usage/sku"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/bazel_request"
	"github.com/buildbuddy-io/buildbuddy/server/util/clientip"
	"github.com/buildbuddy-io/buildbuddy/server/util/db"
	"github.com/buildbuddy-io/buildbuddy/server/util/perms"
	"github.com/buildbuddy-io/buildbuddy/server/util/platform"
	"github.com/buildbuddy-io/buildbuddy/server/util/prefix"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/quota"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/buildbuddy-io/buildbuddy/server/util/usageutil"
	"github.com/go-redis/redis/v8"
	"github.com/google/go-cmp/cmp"
	"github.com/google/uuid"
	"github.com/jonboulle/clockwork"
	"github.com/open-feature/go-sdk/openfeature"
	"github.com/open-feature/go-sdk/openfeature/memprovider"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"

	espb "github.com/buildbuddy-io/buildbuddy/proto/execution_stats"
	expb "github.com/buildbuddy-io/buildbuddy/proto/experiments"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rspb "github.com/buildbuddy-io/buildbuddy/proto/resource"
	scpb "github.com/buildbuddy-io/buildbuddy/proto/scheduler"
	sipb "github.com/buildbuddy-io/buildbuddy/proto/stored_invocation"
	flagd "github.com/open-feature/go-sdk-contrib/providers/flagd/pkg"
	gstatus "google.golang.org/grpc/status"
	tspb "google.golang.org/protobuf/types/known/timestamppb"
)

const (
	sharedPoolGroupID     = "GR000"
	selfHostedPoolGroupID = "GR123"
)

type schedulerServerMock struct {
	interfaces.SchedulerService

	mu               sync.Mutex
	canceledCount    int
	scheduleReqs     []*scpb.ScheduleTaskRequest
	scheduleErr      error
	emptyDefaultPool bool
	// WatchTaskLiveness returns taskLost for every task. Tests close it to
	// simulate the scheduler losing a task.
	taskLost chan struct{}
}

func (s *schedulerServerMock) GetPoolInfo(_ context.Context, os, arch, requestedPool, originalPool, workflowID string, poolType platform.PoolType) (*interfaces.PoolInfo, error) {
	isSelfHosted := poolType == platform.PoolTypeSelfHosted
	groupID := sharedPoolGroupID
	if isSelfHosted {
		groupID = selfHostedPoolGroupID
	}

	effectivePool := requestedPool
	if effectivePool == "" && !s.emptyDefaultPool {
		effectivePool = "default-pool"
	}
	return &interfaces.PoolInfo{
		GroupID:      groupID,
		IsShared:     !isSelfHosted,
		IsSelfHosted: isSelfHosted,
		Name:         effectivePool,
	}, nil
}
func (s *schedulerServerMock) GetSharedExecutorPoolGroupID() string {
	return sharedPoolGroupID
}

func (s *schedulerServerMock) ScheduleTask(ctx context.Context, req *scpb.ScheduleTaskRequest) (*scpb.ScheduleTaskResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.scheduleReqs = append(s.scheduleReqs, req)
	if s.scheduleErr != nil {
		return nil, s.scheduleErr
	}
	return &scpb.ScheduleTaskResponse{}, nil
}

func (s *schedulerServerMock) getScheduleReqs() []*scpb.ScheduleTaskRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.scheduleReqs)
}

func (s *schedulerServerMock) AuthorizeTaskWrites(ctx context.Context, taskID string) error {
	return nil
}

func (s *schedulerServerMock) ExistsTask(ctx context.Context, taskID string) (bool, error) {
	return true, nil
}

func (s *schedulerServerMock) CancelTask(ctx context.Context, taskID string) (bool, *espb.ExecutionAuxiliaryMetadata, error) {
	s.canceledCount++
	return true, nil, nil
}

func (s *schedulerServerMock) WatchTaskLiveness(ctx context.Context, taskID string) <-chan struct{} {
	return s.taskLost
}

type taskSizerMock struct {
	interfaces.TaskSizer

	getCommand     *repb.Command
	predictCommand *repb.Command
}

func (s *taskSizerMock) Get(ctx context.Context, cmd *repb.Command, props *platform.Properties) *scpb.TaskSize {
	s.getCommand = cmd.CloneVT()
	return nil
}

func (s *taskSizerMock) Predict(ctx context.Context, action *repb.Action, cmd *repb.Command, props *platform.Properties) *scpb.TaskSize {
	s.predictCommand = cmd.CloneVT()
	return nil
}

type secretServiceMock struct {
	interfaces.SecretService

	envVars []*repb.Command_EnvironmentVariable
}

func (s *secretServiceMock) GetSecretEnvVars(ctx context.Context, groupID string, secretNames ...string) ([]*repb.Command_EnvironmentVariable, error) {
	return s.envVars, nil
}

type fakeOLAPDBHandle struct {
	interfaces.OLAPDBHandle

	mu         sync.Mutex
	executions []*repb.StoredExecution
}

func (f *fakeOLAPDBHandle) FlushExecutionStats(_ context.Context, _ *sipb.StoredInvocation, executions []*repb.StoredExecution) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, e := range executions {
		f.executions = append(f.executions, e.CloneVT())
	}
	return nil
}

func (f *fakeOLAPDBHandle) FlushedExecutions() []*repb.StoredExecution {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.executions)
}

func setupEnvWithClock(t *testing.T, clock clockwork.Clock) (*testenv.TestEnv, *grpc.ClientConn, *testredis.Handle) {
	env := testenv.GetTestEnv(t)
	env.SetClock(clock)

	env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))

	r := testredis.Start(t)
	rdb := redis.NewClient(redisutil.TargetToOptions(r.Target))
	env.SetDefaultRedisClient(r.Client())
	err := redis_execution_collector.Register(env)
	require.NoError(t, err)
	env.SetRemoteExecutionRedisClient(rdb)
	env.SetRemoteExecutionRedisPubSubClient(rdb)

	scheduler := &schedulerServerMock{taskLost: make(chan struct{})}
	env.SetSchedulerService(scheduler)

	tasksize.Register(env)

	_, run, lis := testenv.RegisterLocalGRPCServer(t, env)
	testcache.Setup(t, env, lis)

	s, err := execution_server.NewExecutionServer(env)
	require.NoError(t, err)
	env.SetRemoteExecutionService(s)
	env.SetUsageTracker(testusage.NewTracker())

	repb.RegisterExecutionServer(env.GetGRPCServer(), env.GetRemoteExecutionService())
	go run()

	conn, err := testenv.LocalGRPCConn(t, env.GetServerContext(), lis)
	require.NoError(t, err)
	return env, conn, r
}

func setupEnv(t *testing.T) (*testenv.TestEnv, *grpc.ClientConn, *testredis.Handle) {
	return setupEnvWithClock(t, clockwork.NewRealClock())
}

func apiKeyUser(apiKeyID string, caps ...capability.Capability) *testauth.TestUser {
	u := testauth.User("", "GR1")
	u.APIKeyID = apiKeyID
	u.APIKeyOwnerGroupID = "GR1"
	u.Capabilities = caps
	u.GroupMemberships[0].Capabilities = caps
	return u
}

func createExecution(ctx context.Context, t *testing.T, db interfaces.DB, execution *tables.Execution) {
	err := db.NewQuery(ctx, "create_execution").Create(execution)
	require.NoError(t, err)
}

func getExecutions(t *testing.T, env environment.Env) []*tables.Execution {
	rq := env.GetDBHandle().NewQuery(env.GetServerContext(), "get_executions").Raw(`SELECT * FROM Executions`)
	out, err := db.ScanAll(rq, &tables.Execution{})
	require.NoError(t, err)
	return out
}

func createInvocation(ctx context.Context, t *testing.T, db interfaces.DB, inv *tables.Invocation) {
	err := db.NewQuery(ctx, "create_invocation").Create(inv)
	require.NoError(t, err)
}

func TestDispatch(t *testing.T) {
	env, _, _ := setupEnv(t)
	ctx := context.Background()
	s := env.GetRemoteExecutionService()

	const iid = "10243d8a-a329-4f46-abfb-bfbceed12baa"
	ctx = withIncomingMetadata(t, ctx, &repb.RequestMetadata{
		ToolDetails:      &repb.ToolDetails{ToolName: "bazel", ToolVersion: "6.3.0"},
		ToolInvocationId: iid,
	})
	ctx, err := env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(ctx, "US1")
	require.NoError(t, err)

	action := &repb.Action{}
	arn := uploadAction(ctx, t, env, "" /*=instanceName*/, repb.DigestFunction_SHA256, action)
	ad := arn.GetDigest()

	// note: AttachUserPrefix is normally done by Execute(), which wraps
	// Dispatch().
	ctx, err = prefix.AttachUserPrefixToContext(ctx, env.GetAuthenticator())
	require.NoError(t, err)
	taskID := arn.NewUploadString()
	require.NoError(t, err)
	err = s.Dispatch(ctx, &repb.ExecuteRequest{ActionDigest: ad}, action, taskID)
	require.NoError(t, err)

	rn, err := digest.ParseUploadResourceName(taskID)
	require.NoError(t, err)
	assert.Equal(t, "", rn.GetInstanceName(), "instance name mismatch")
	assert.Equal(t, ad.GetHash(), rn.GetDigest().GetHash(), "action hash mismatch")

	rows := getExecutions(t, env)
	require.Equal(t, 1, len(rows))
	assert.Equal(t, taskID, rows[0].ExecutionID)
	assert.Equal(t, "US1", rows[0].UserID)

	sched := env.GetSchedulerService().(*schedulerServerMock)
	require.Equal(t, 1, len(sched.scheduleReqs))
	b := sched.scheduleReqs[0].SerializedTask
	task := &repb.ExecutionTask{}
	err = proto.Unmarshal(b, task)
	require.NoError(t, err)
	assert.Nil(t, task.GetRequestMetadata().GetToolDetails(), "ToolDetails should be nil")
	assert.Equal(t, iid, task.GetRequestMetadata().GetToolInvocationId(), "invocation ID should be passed along")
	assert.NotContains(t, task.GetExperiments(), "executor.upload_outputs_chunked")
	assert.NotContains(t, task.GetExperiments(), "executor.download_inputs_chunked")
	assert.Nil(t, task.GetFastCdc_2020Params())
}

func TestDispatch_ChunkingConfigWithNoopExperimentProvider(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("enabled=%t", enabled), func(t *testing.T) {
			flags.Set(t, "remote_execution.chunking_enabled", enabled)
			env, _, _ := setupEnv(t)
			require.NoError(t, experiments.Register(env))
			require.NotNil(t, env.GetExperimentFlagProvider())

			ctx := context.Background()
			s := env.GetRemoteExecutionService()
			ctx = withIncomingMetadata(t, ctx, &repb.RequestMetadata{
				ToolInvocationId: "10243d8a-a329-4f46-abfb-bfbceed12baa",
			})
			ctx, err := env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(ctx, "US1")
			require.NoError(t, err)

			action := &repb.Action{}
			arn := uploadAction(ctx, t, env, "" /*=instanceName*/, repb.DigestFunction_SHA256, action)
			ctx, err = prefix.AttachUserPrefixToContext(ctx, env.GetAuthenticator())
			require.NoError(t, err)
			require.NoError(t, s.Dispatch(ctx, &repb.ExecuteRequest{ActionDigest: arn.GetDigest()}, action, arn.NewUploadString()))

			sched := env.GetSchedulerService().(*schedulerServerMock)
			require.Len(t, sched.scheduleReqs, 1)
			task := &repb.ExecutionTask{}
			require.NoError(t, proto.Unmarshal(sched.scheduleReqs[0].SerializedTask, task))
			assert.Equal(t, enabled, slices.Contains(task.GetExperiments(), "executor.upload_outputs_chunked"))
			assert.Equal(t, enabled, slices.Contains(task.GetExperiments(), "executor.download_inputs_chunked"))
			if enabled {
				require.NotNil(t, task.GetFastCdc_2020Params())
				assert.Equal(t, uint64(1024*1024), task.GetFastCdc_2020Params().GetAvgChunkSizeBytes())
			} else {
				assert.Nil(t, task.GetFastCdc_2020Params())
			}
		})
	}
}

func TestDispatch_TaskSizingUsesCommandWithoutInjectedSecrets(t *testing.T) {
	env, _, _ := setupEnv(t)
	sizer := &taskSizerMock{}
	env.SetTaskSizer(sizer)
	env.SetSecretService(&secretServiceMock{
		envVars: []*repb.Command_EnvironmentVariable{{Name: "SECRET", Value: "secret-value"}},
	})
	s, err := execution_server.NewExecutionServer(env)
	require.NoError(t, err)
	ctx, err := env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(t.Context(), "US1")
	require.NoError(t, err)
	ctx, err = prefix.AttachUserPrefixToContext(ctx, env.GetAuthenticator())
	require.NoError(t, err)

	// Completion reloads the command from CAS to record task sizes, so dispatch
	// must use that command for sizing even when the task requests secrets.
	cmd := &repb.Command{
		Arguments:            []string{"echo", "hello"},
		EnvironmentVariables: []*repb.Command_EnvironmentVariable{{Name: "ORIGINAL", Value: "original-value"}},
	}
	action := &repb.Action{
		Platform: &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: "include-secrets", Value: "true"},
		}},
	}
	arn := uploadActionWithCommand(ctx, t, env, "", repb.DigestFunction_SHA256, action, cmd)
	err = s.Dispatch(ctx, &repb.ExecuteRequest{
		ActionDigest:   arn.GetDigest(),
		DigestFunction: arn.GetDigestFunction(),
	}, action, arn.NewUploadString())
	require.NoError(t, err)
	require.Empty(t, cmp.Diff(cmd, sizer.getCommand, protocmp.Transform()))
	require.Empty(t, cmp.Diff(cmd, sizer.predictCommand, protocmp.Transform()))

	// The executor receives the secret along with the original environment.
	sched := env.GetSchedulerService().(*schedulerServerMock)
	require.Len(t, sched.scheduleReqs, 1)
	task := &repb.ExecutionTask{}
	err = proto.Unmarshal(sched.scheduleReqs[0].GetSerializedTask(), task)
	require.NoError(t, err)
	envVars := make(map[string]string)
	for _, envVar := range task.GetCommand().GetEnvironmentVariables() {
		envVars[envVar.GetName()] = envVar.GetValue()
	}
	require.Equal(t, "secret-value", envVars["SECRET"])
	require.Equal(t, "original-value", envVars["ORIGINAL"])
}

func TestDispatch_ValidateRunnerSize(t *testing.T) {
	for _, tc := range []struct {
		name           string
		maxCPU         float64
		maxMemoryBytes int64
		props          map[string]string
		mnemonic       string
		actionName     string
		wantErr        bool
	}{
		{
			name:  "no limits",
			props: map[string]string{"EstimatedCPU": "64", "EstimatedMemory": "256GB"},
		},
		{
			name:           "within limits",
			maxCPU:         8,
			maxMemoryBytes: 16 * tasksize.GiB,
			props:          map[string]string{"EstimatedCPU": "8", "EstimatedMemory": "16GB"},
		},
		{
			name:           "cpu exceeds limit, but not memory",
			maxCPU:         8,
			maxMemoryBytes: 16 * tasksize.GiB,
			props:          map[string]string{"EstimatedCPU": "8.5", "EstimatedMemory": "10GB"},
			wantErr:        true,
		},
		{
			name:           "memory exceeds limit, but not cpu",
			maxCPU:         8,
			maxMemoryBytes: 16 * tasksize.GiB,
			props:          map[string]string{"EstimatedCPU": "4", "EstimatedMemory": "17GB"},
			wantErr:        true,
		},
		{
			name:           "memory and cpu exceed limits",
			maxCPU:         8,
			maxMemoryBytes: 16 * tasksize.GiB,
			props:          map[string]string{"EstimatedCPU": "9", "EstimatedMemory": "17GB"},
			wantErr:        true,
		},
		{
			name:    "compute units exceed cpu limit",
			maxCPU:  2,
			props:   map[string]string{"EstimatedComputeUnits": "3"},
			wantErr: true,
		},
		{
			name:           "self-hosted pool is not limited",
			maxCPU:         8,
			maxMemoryBytes: 16 * tasksize.GiB,
			props: map[string]string{
				"use-self-hosted-executors": "true",
				"EstimatedCPU":              "64",
				"EstimatedMemory":           "256GB",
			},
		},
		{
			name:    "negative cpu limit",
			maxCPU:  -1,
			wantErr: true,
		},
		{
			name:           "negative memory limit",
			maxMemoryBytes: -1,
			wantErr:        true,
		},
		{
			name:           "matching workflow",
			maxCPU:         8,
			maxMemoryBytes: 16 * tasksize.GiB,
			props:          map[string]string{"EstimatedCPU": "16", "EstimatedMemory": "64GB"},
			mnemonic:       "BuildBuddyWorkflowRun",
			actionName:     "Expensive benchmarks",
		},
		{
			name:           "other workflow cpu",
			maxCPU:         8,
			maxMemoryBytes: 16 * tasksize.GiB,
			props:          map[string]string{"EstimatedCPU": "16", "EstimatedMemory": "16GB"},
			mnemonic:       "BuildBuddyWorkflowRun",
			actionName:     "Other workflow",
			wantErr:        true,
		},
		{
			name:           "other workflow memory",
			maxCPU:         8,
			maxMemoryBytes: 16 * tasksize.GiB,
			props:          map[string]string{"EstimatedCPU": "8", "EstimatedMemory": "64GB"},
			mnemonic:       "BuildBuddyWorkflowRun",
			actionName:     "Other workflow",
			wantErr:        true,
		},
		{
			name:           "workflow missing name",
			maxCPU:         8,
			maxMemoryBytes: 16 * tasksize.GiB,
			props:          map[string]string{"EstimatedCPU": "16", "EstimatedMemory": "64GB"},
			mnemonic:       "BuildBuddyWorkflowRun",
			wantErr:        true,
		},
		{
			name:           "ordinary action",
			maxCPU:         8,
			maxMemoryBytes: 16 * tasksize.GiB,
			props:          map[string]string{"EstimatedCPU": "16", "EstimatedMemory": "64GB"},
			mnemonic:       "TestRunner",
			actionName:     "Expensive benchmarks",
			wantErr:        true,
		},
		{
			name:           "remote bazel",
			maxCPU:         8,
			maxMemoryBytes: 16 * tasksize.GiB,
			props:          map[string]string{"EstimatedCPU": "16", "EstimatedMemory": "64GB"},
			mnemonic:       "RemoteBazelRun",
			actionName:     "Expensive benchmarks",
			wantErr:        true,
		},
		{
			name:           "workflow cpu exceeds limit",
			maxCPU:         8,
			maxMemoryBytes: 16 * tasksize.GiB,
			props:          map[string]string{"EstimatedCPU": "17", "EstimatedMemory": "64GB"},
			mnemonic:       "BuildBuddyWorkflowRun",
			actionName:     "Expensive benchmarks",
			wantErr:        true,
		},
		{
			name:           "workflow memory exceeds limit",
			maxCPU:         8,
			maxMemoryBytes: 16 * tasksize.GiB,
			props:          map[string]string{"EstimatedCPU": "16", "EstimatedMemory": "65GB"},
			mnemonic:       "BuildBuddyWorkflowRun",
			actionName:     "Expensive benchmarks",
			wantErr:        true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags.Set(t, "remote_execution.runner.max_cpu", tc.maxCPU)
			flags.Set(t, "remote_execution.runner.max_memory_bytes", tc.maxMemoryBytes)
			env, _, _ := setupEnv(t)
			if tc.mnemonic != "" {
				exptest.Setup(t, env)
				evaluator := func(flag memprovider.InMemoryFlag, attrs openfeature.FlattenedContext) (any, openfeature.ProviderResolutionDetail) {
					variant := flag.DefaultVariant
					if attrs["workflow_action_name"] == "Expensive benchmarks" {
						variant = "workflow"
					}
					return flag.Variants[variant], openfeature.ProviderResolutionDetail{Variant: variant}
				}
				provider := memprovider.NewInMemoryProvider(map[string]memprovider.InMemoryFlag{
					"remote_execution.runner.max_cpu": {
						State:            memprovider.Enabled,
						DefaultVariant:   "default",
						Variants:         map[string]any{"default": tc.maxCPU, "workflow": float64(16)},
						ContextEvaluator: &evaluator,
					},
					"remote_execution.runner.max_memory_bytes": {
						State:            memprovider.Enabled,
						DefaultVariant:   "default",
						Variants:         map[string]any{"default": int(tc.maxMemoryBytes), "workflow": 64 * tasksize.GiB},
						ContextEvaluator: &evaluator,
					},
				})
				require.NoError(t, openfeature.SetProviderAndWait(provider))
			}
			s := env.GetRemoteExecutionService()
			ctx, err := env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(t.Context(), "US1")
			require.NoError(t, err)
			ctx, err = prefix.AttachUserPrefixToContext(ctx, env.GetAuthenticator())
			require.NoError(t, err)

			ctx = withIncomingMetadata(t, ctx, &repb.RequestMetadata{ActionMnemonic: tc.mnemonic})
			cmd := &repb.Command{Arguments: []string{"test"}}
			if tc.actionName != "" {
				cmd.EnvironmentVariables = []*repb.Command_EnvironmentVariable{{
					Name:  ci_runner_env.BuildBuddyActionNameEnvVarName,
					Value: tc.actionName,
				}}
			}

			action := &repb.Action{Platform: &repb.Platform{}}
			for name, value := range tc.props {
				action.Platform.Properties = append(action.Platform.Properties, &repb.Platform_Property{Name: name, Value: value})
			}
			arn := uploadActionWithCommand(ctx, t, env, "" /*=instanceName*/, repb.DigestFunction_SHA256, action, cmd)
			err = s.Dispatch(ctx, &repb.ExecuteRequest{ActionDigest: arn.GetDigest()}, action, arn.NewUploadString())

			sched := env.GetSchedulerService().(*schedulerServerMock)
			if !tc.wantErr {
				require.NoError(t, err)
				require.Len(t, sched.scheduleReqs, 1)
				return
			}
			require.Error(t, err)
			require.Empty(t, sched.scheduleReqs)
		})
	}
}

func TestDispatch_UploadOutputsChunkedMaxWriteSize(t *testing.T) {
	env, _, _ := setupEnv(t)

	tmp := testfs.MakeTempDir(t)
	offlineFlagPath := testfs.WriteFile(t, tmp, "config.flagd.json", `
{
  "$schema": "https://flagd.dev/schema/v0/flags.json",
  "flags": {
    "executor.upload_outputs_chunked": {
      "state": "ENABLED",
      "variants": {
        "on": true
      },
      "defaultVariant": "on"
    },
    "executor.download_inputs_chunked": {
      "state": "ENABLED",
      "variants": {
        "on": true
      },
      "defaultVariant": "on"
    },
    "cache.chunking_max_write_size_bytes": {
      "state": "ENABLED",
      "variants": {
        "limited": 123456789
      },
      "defaultVariant": "limited"
    }
  }
}
`)
	provider, err := flagd.NewProvider(flagd.WithInProcessResolver(), flagd.WithOfflineFilePath(offlineFlagPath))
	require.NoError(t, err)
	openfeature.SetProviderAndWait(provider)
	fp, err := experiments.NewFlagProvider("test")
	require.NoError(t, err)
	env.SetExperimentFlagProvider(fp)

	ctx := context.Background()
	s := env.GetRemoteExecutionService()

	const iid = "10243d8a-a329-4f46-abfb-bfbceed12baa"
	ctx = withIncomingMetadata(t, ctx, &repb.RequestMetadata{
		ToolDetails:      &repb.ToolDetails{ToolName: "bazel", ToolVersion: "6.3.0"},
		ToolInvocationId: iid,
	})
	ctx, err = env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(ctx, "US1")
	require.NoError(t, err)

	action := &repb.Action{}
	arn := uploadAction(ctx, t, env, "" /*=instanceName*/, repb.DigestFunction_SHA256, action)
	ctx, err = prefix.AttachUserPrefixToContext(ctx, env.GetAuthenticator())
	require.NoError(t, err)
	err = s.Dispatch(ctx, &repb.ExecuteRequest{ActionDigest: arn.GetDigest()}, action, arn.NewUploadString())
	require.NoError(t, err)

	sched := env.GetSchedulerService().(*schedulerServerMock)
	require.Equal(t, 1, len(sched.scheduleReqs))
	task := &repb.ExecutionTask{}
	err = proto.Unmarshal(sched.scheduleReqs[0].SerializedTask, task)
	require.NoError(t, err)
	require.Contains(t, task.GetExperiments(), "executor.upload_outputs_chunked")
	require.Contains(t, task.GetExperiments(), "executor.download_inputs_chunked")
	require.Contains(t, task.GetExperiments(), "splice-without-validation")
	require.Equal(t, int64(123456789), task.GetFastCdc_2020Params().GetBuildbuddyMaxChunkedWriteSizeBytes())
}

func TestDispatch_RecordsClientIP(t *testing.T) {
	flags.Set(t, "remote_execution.write_execution_progress_state_to_redis", true)
	env, _, _ := setupEnv(t)
	ctx := context.Background()
	s := env.GetRemoteExecutionService()

	const iid = "10243d8a-a329-4f46-abfb-bfbceed12baa"
	const testClientIP = "192.168.1.100"

	ctx = withIncomingMetadata(t, ctx, &repb.RequestMetadata{
		ToolDetails:      &repb.ToolDetails{ToolName: "bazel", ToolVersion: "6.3.0"},
		ToolInvocationId: iid,
	})
	ctx, err := env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(ctx, "US1")
	require.NoError(t, err)

	ctx = context.WithValue(ctx, clientip.ContextKey, testClientIP)

	action := &repb.Action{}
	arn := uploadAction(ctx, t, env, "" /*=instanceName*/, repb.DigestFunction_SHA256, action)
	ad := arn.GetDigest()

	ctx, err = prefix.AttachUserPrefixToContext(ctx, env.GetAuthenticator())
	require.NoError(t, err)
	taskID := arn.NewUploadString()
	require.NoError(t, err)
	err = s.Dispatch(ctx, &repb.ExecuteRequest{ActionDigest: ad}, action, taskID)
	require.NoError(t, err)

	exec, err := env.GetExecutionCollector().GetInProgressExecution(ctx, taskID)
	require.NoError(t, err)
	assert.Equal(t, testClientIP, exec.GetClientIp())
}

func TestDispatch_WorkingDirectoryValidation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		wd      string
		wantErr bool
	}{
		{name: "empty", wd: "", wantErr: false},
		{name: "valid_subdir", wd: "src/main", wantErr: false},
		{name: "path_traversal", wd: "../escape", wantErr: true},
		{name: "nested_path_traversal", wd: "a/../../escape", wantErr: true},
		{name: "absolute_path", wd: "/etc/passwd", wantErr: true},
		{name: "dot_dot_only", wd: "..", wantErr: true},
		{name: "dot_only", wd: ".", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, _, _ := setupEnv(t)
			ctx := context.Background()
			s := env.GetRemoteExecutionService()

			ctx = withIncomingMetadata(t, ctx, &repb.RequestMetadata{
				ToolDetails:      &repb.ToolDetails{ToolName: "bazel", ToolVersion: "6.3.0"},
				ToolInvocationId: "10243d8a-a329-4f46-abfb-bfbceed12baa",
			})
			ctx, err := env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(ctx, "US1")
			require.NoError(t, err)

			action := &repb.Action{}
			cmd := &repb.Command{
				Arguments:        []string{"test"},
				WorkingDirectory: tc.wd,
			}
			arn := uploadActionWithCommand(ctx, t, env, "", repb.DigestFunction_SHA256, action, cmd)
			ad := arn.GetDigest()

			ctx, err = prefix.AttachUserPrefixToContext(ctx, env.GetAuthenticator())
			require.NoError(t, err)
			taskID := arn.NewUploadString()
			err = s.Dispatch(ctx, &repb.ExecuteRequest{ActionDigest: ad}, action, taskID)

			if tc.wantErr {
				require.Error(t, err)
				assert.True(t, status.IsInvalidArgumentError(err), "expected InvalidArgument, got: %v", err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestDispatch_TaskSizeOverridesExperiment(t *testing.T) {
	env, _, _ := setupEnv(t)

	tmp := testfs.MakeTempDir(t)
	offlineFlagPath := testfs.WriteFile(t, tmp, "config.flagd.json", `
{
  "$schema": "https://flagd.dev/schema/v0/flags.json",
  "flags": {
    "remote_execution.task_size_overrides": {
      "state": "ENABLED",
      "variants": {
        "test": {
          "EstimatedMemory": "30GB"
        },
        "workflow": {
          "EstimatedCPU": "16"
        },
        "default": {}
      },
      "defaultVariant": "default",
      "targeting": {
        "if": [
          { "==": [ { "var": "EstimatedComputeUnits" }, 8.0 ] },
          "test",
          { "==": [ { "var": "workflow_action_name" }, "Expensive benchmarks" ] },
          "workflow",
          "default"
        ]
      }
    }
  }
}
`)
	provider, err := flagd.NewProvider(flagd.WithInProcessResolver(), flagd.WithOfflineFilePath(offlineFlagPath))
	require.NoError(t, err)
	openfeature.SetProviderAndWait(provider)
	fp, err := experiments.NewFlagProvider("test")
	require.NoError(t, err)
	env.SetExperimentFlagProvider(fp)

	ctx := context.Background()
	s := env.GetRemoteExecutionService()

	const iid = "10243d8a-a329-4f46-abfb-bfbceed12baa"
	ctx = withIncomingMetadata(t, ctx, &repb.RequestMetadata{
		ToolDetails:      &repb.ToolDetails{ToolName: "bazel", ToolVersion: "6.3.0"},
		ToolInvocationId: iid,
	})
	ctx, err = env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(ctx, "US1")
	require.NoError(t, err)

	action := &repb.Action{
		Platform: &repb.Platform{
			Properties: []*repb.Platform_Property{
				{
					Name:  "EstimatedComputeUnits",
					Value: "8",
				},
			},
		},
	}
	arn := uploadAction(ctx, t, env, "" /*=instanceName*/, repb.DigestFunction_SHA256, action)
	ad := arn.GetDigest()

	// note: AttachUserPrefix is normally done by Execute(), which wraps
	// Dispatch().
	ctx, err = prefix.AttachUserPrefixToContext(ctx, env.GetAuthenticator())
	require.NoError(t, err)
	err = s.Dispatch(ctx, &repb.ExecuteRequest{ActionDigest: ad}, action, "12345678")
	require.NoError(t, err)

	sched := env.GetSchedulerService().(*schedulerServerMock)
	require.Equal(t, 1, len(sched.scheduleReqs))
	b := sched.scheduleReqs[0].SerializedTask
	task := &repb.ExecutionTask{}
	err = proto.Unmarshal(b, task)
	require.NoError(t, err)
	require.Empty(t, cmp.Diff(&repb.Platform{
		Properties: []*repb.Platform_Property{
			{
				Name:  "EstimatedMemory",
				Value: "30GB",
			},
		},
	}, task.GetPlatformOverrides(), protocmp.Transform()))

	for _, tc := range []struct {
		name       string
		mnemonic   string
		actionName string
		overridden bool
	}{
		{"matching_workflow", "BuildBuddyWorkflowRun", "Expensive benchmarks", true},
		{"other_workflow", "BuildBuddyWorkflowRun", "Other workflow", false},
		{"missing_name", "BuildBuddyWorkflowRun", "", false},
		{"ordinary_action", "TestRunner", "Expensive benchmarks", false},
		{"remote_bazel", "RemoteBazelRun", "Expensive benchmarks", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := withIncomingMetadata(t, ctx, &repb.RequestMetadata{
				ToolInvocationId: iid,
				ActionMnemonic:   tc.mnemonic,
			})
			cmd := &repb.Command{Arguments: []string{"test"}}
			if tc.actionName != "" {
				cmd.EnvironmentVariables = []*repb.Command_EnvironmentVariable{{
					Name:  ci_runner_env.BuildBuddyActionNameEnvVarName,
					Value: tc.actionName,
				}}
			}
			action := &repb.Action{}
			arn := uploadActionWithCommand(ctx, t, env, "", repb.DigestFunction_SHA256, action, cmd)
			require.NoError(t, s.Dispatch(ctx, &repb.ExecuteRequest{ActionDigest: arn.GetDigest()}, action, arn.NewUploadString()))
			task := &repb.ExecutionTask{}
			require.NoError(t, proto.Unmarshal(sched.scheduleReqs[len(sched.scheduleReqs)-1].SerializedTask, task))
			if tc.overridden {
				require.Equal(t, []*repb.Platform_Property{{Name: "EstimatedCPU", Value: "16"}}, task.GetPlatformOverrides().GetProperties())
			} else {
				require.Empty(t, task.GetPlatformOverrides().GetProperties())
			}
		})
	}
}

func TestDispatch_TaskSizeOverridesExperiment_AppliesToDynamicSizing(t *testing.T) {
	flags.Set(t, "remote_execution.use_measured_task_sizes", true)
	flags.Set(t, "remote_execution.oom_resize_multiplier", 1.2)
	env, _, _ := setupEnv(t)

	tmp := testfs.MakeTempDir(t)
	offlineFlagPath := testfs.WriteFile(t, tmp, "config.flagd.json", `
{
  "$schema": "https://flagd.dev/schema/v0/flags.json",
  "flags": {
    "remote_execution.task_size_overrides": {
      "state": "ENABLED",
      "variants": {
        "generic": {
          "use-generic-snapshot": "true"
        },
        "default": {}
      },
      "defaultVariant": "default",
      "targeting": {
        "if": [
          { "==": [ { "var": "OriginalPool" }, "generic-pool" ] },
          "generic",
          "default"
        ]
      }
    }
  }
}
`)
	provider, err := flagd.NewProvider(flagd.WithInProcessResolver(), flagd.WithOfflineFilePath(offlineFlagPath))
	require.NoError(t, err)
	openfeature.SetProviderAndWait(provider)
	fp, err := experiments.NewFlagProvider("test")
	require.NoError(t, err)
	env.SetExperimentFlagProvider(fp)

	ctx := withIncomingMetadata(t, context.Background(), &repb.RequestMetadata{
		ToolInvocationId: "10243d8a-a329-4f46-abfb-bfbceed12baa",
	})
	ctx, err = env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(ctx, "US1")
	require.NoError(t, err)
	ctx, err = prefix.AttachUserPrefixToContext(ctx, env.GetAuthenticator())
	require.NoError(t, err)

	s := env.GetRemoteExecutionService()
	sched := env.GetSchedulerService().(*schedulerServerMock)

	for _, tc := range []struct {
		name                 string
		pool                 string
		wantOOMResizeEnabled bool
	}{
		{name: "override enables generic snapshot dynamic sizing", pool: "generic-pool", wantOOMResizeEnabled: true},
		{name: "without override non-generic firecracker skips dynamic sizing", pool: "other-pool", wantOOMResizeEnabled: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			action := &repb.Action{
				Platform: &repb.Platform{
					Properties: []*repb.Platform_Property{
						{Name: platform.WorkloadIsolationPropertyName, Value: string(platform.FirecrackerContainerType)},
						{Name: "OriginalPool", Value: tc.pool},
					},
				},
			}
			arn := uploadAction(ctx, t, env, "", repb.DigestFunction_SHA256, action)
			require.NoError(t, s.Dispatch(ctx, &repb.ExecuteRequest{ActionDigest: arn.GetDigest()}, action, arn.NewUploadString()))
			got := sched.scheduleReqs[len(sched.scheduleReqs)-1].GetMetadata().GetOomResizeEnabled()
			require.Equal(t, tc.wantOOMResizeEnabled, got)
		})
	}
}

func TestDispatch_DisableOCIFetcherExperiment(t *testing.T) {
	for _, tc := range []struct {
		name              string
		disableOCIFetcher bool
		wantUseOCIFetcher string
	}{
		{name: "enabled", disableOCIFetcher: false, wantUseOCIFetcher: "true"},
		{name: "disabled", disableOCIFetcher: true, wantUseOCIFetcher: "false"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, _, _ := setupEnv(t)
			configureExperiments(t, env, map[string]bool{
				"remote_execution.disable_oci_fetcher": tc.disableOCIFetcher,
			})

			ctx := context.Background()
			ctx, err := env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(ctx, "US1")
			require.NoError(t, err)
			action := &repb.Action{}
			arn := uploadAction(ctx, t, env, "", repb.DigestFunction_SHA256, action)
			ctx, err = prefix.AttachUserPrefixToContext(ctx, env.GetAuthenticator())
			require.NoError(t, err)
			err = env.GetRemoteExecutionService().Dispatch(ctx, &repb.ExecuteRequest{ActionDigest: arn.GetDigest()}, action, "12345678")
			require.NoError(t, err)

			sched := env.GetSchedulerService().(*schedulerServerMock)
			require.Len(t, sched.scheduleReqs, 1)
			task := &repb.ExecutionTask{}
			require.NoError(t, proto.Unmarshal(sched.scheduleReqs[0].SerializedTask, task))
			assert.Equal(t, tc.wantUseOCIFetcher, platform.FindValue(task.GetPlatformOverrides(), "use-oci-fetcher"))
			assert.Contains(t, task.GetExperiments(), "remote_execution.disable_oci_fetcher:default")
		})
	}
}

func TestCancel(t *testing.T) {
	env, _, _ := setupEnv(t)
	ctx := context.Background()
	s := env.GetRemoteExecutionService()

	testUUID, err := uuid.NewRandom()
	require.NoError(t, err)
	testInvocationID := testUUID.String()

	inv := &tables.Invocation{
		InvocationID:     testInvocationID,
		Attempt:          3, // Test it works for non-first attempts
		InvocationStatus: int64(invocation_status.InvocationStatus_PARTIAL_INVOCATION_STATUS),
		Perms:            perms.OTHERS_READ,
	}
	createInvocation(ctx, t, env.GetDBHandle(), inv)

	// Create Execution rows to be canceled
	executionID := "blobs/1111111111111111111111111111111111111111111111111111111111111111/100"
	execution := &tables.Execution{
		ExecutionID:  executionID,
		InvocationID: testInvocationID,
		Stage:        int64(repb.ExecutionStage_EXECUTING),
	}
	createExecution(ctx, t, env.GetDBHandle(), execution)

	err = s.Cancel(ctx, testInvocationID)
	require.NoError(t, err)

	schedulerMock := env.GetSchedulerService().(*schedulerServerMock)
	require.Equal(t, 1, schedulerMock.canceledCount)

	inv, err = env.GetInvocationDB().LookupInvocation(ctx, testInvocationID)
	require.NoError(t, err)
	require.Equal(t, int64(invocation_status.InvocationStatus_DISCONNECTED_INVOCATION_STATUS), inv.InvocationStatus)
	// Check that non-status related fields were not affected on the invocation
	require.Equal(t, int32(perms.OTHERS_READ), inv.Perms)
}

func TestCancel_SkipCompletedExecution(t *testing.T) {
	env, _, _ := setupEnv(t)
	ctx := context.Background()
	s := env.GetRemoteExecutionService()

	testUUID, err := uuid.NewRandom()
	require.NoError(t, err)
	testInvocationID := testUUID.String()

	inv := &tables.Invocation{
		InvocationID:     testInvocationID,
		Attempt:          0,
		InvocationStatus: int64(invocation_status.InvocationStatus_PARTIAL_INVOCATION_STATUS),
		Perms:            perms.OTHERS_READ,
	}
	createInvocation(ctx, t, env.GetDBHandle(), inv)

	// Create Execution rows to be canceled
	executionID1 := "blobs/1111111111111111111111111111111111111111111111111111111111111111/100"
	executionID2 := "blobs/2111111111111111111111111111111111111111111111111111111111111111/100"
	completeExecution := &tables.Execution{
		ExecutionID:  executionID1,
		InvocationID: testInvocationID,
		Stage:        int64(repb.ExecutionStage_COMPLETED),
	}
	incompleteExecution := &tables.Execution{
		ExecutionID:  executionID2,
		InvocationID: testInvocationID,
		Stage:        int64(repb.ExecutionStage_EXECUTING),
	}
	createExecution(ctx, t, env.GetDBHandle(), completeExecution)
	createExecution(ctx, t, env.GetDBHandle(), incompleteExecution)

	err = s.Cancel(ctx, testInvocationID)
	require.NoError(t, err)

	schedulerMock := env.GetSchedulerService().(*schedulerServerMock)
	require.Equal(t, 1, schedulerMock.canceledCount)
}

func TestCancel_MultipleExecutions(t *testing.T) {
	env, _, _ := setupEnv(t)
	ctx := context.Background()
	s := env.GetRemoteExecutionService()

	testUUID, err := uuid.NewRandom()
	require.NoError(t, err)
	testInvocationID := testUUID.String()

	inv := &tables.Invocation{
		InvocationID:     testInvocationID,
		Attempt:          3,
		InvocationStatus: int64(invocation_status.InvocationStatus_PARTIAL_INVOCATION_STATUS),
		Perms:            perms.OTHERS_READ,
	}
	createInvocation(ctx, t, env.GetDBHandle(), inv)

	// Create Execution rows to be canceled
	executionID1 := "blobs/1111111111111111111111111111111111111111111111111111111111111111/100"
	executionID2 := "blobs/2111111111111111111111111111111111111111111111111111111111111111/100"
	executionID3 := "blobs/3111111111111111111111111111111111111111111111111111111111111111/100"
	completeExecution := &tables.Execution{
		ExecutionID:  executionID1,
		InvocationID: testInvocationID,
		Stage:        int64(repb.ExecutionStage_COMPLETED),
	}
	incompleteExecution1 := &tables.Execution{
		ExecutionID:  executionID2,
		InvocationID: testInvocationID,
		Stage:        int64(repb.ExecutionStage_EXECUTING),
	}
	incompleteExecution2 := &tables.Execution{
		ExecutionID:  executionID3,
		InvocationID: testInvocationID,
		Stage:        int64(repb.ExecutionStage_EXECUTING),
	}
	createExecution(ctx, t, env.GetDBHandle(), completeExecution)
	createExecution(ctx, t, env.GetDBHandle(), incompleteExecution1)
	createExecution(ctx, t, env.GetDBHandle(), incompleteExecution2)

	err = s.Cancel(ctx, testInvocationID)
	require.NoError(t, err)

	schedulerMock := env.GetSchedulerService().(*schedulerServerMock)
	require.Equal(t, 2, schedulerMock.canceledCount)
}

func TestCancel_InvocationAlreadyCompleted(t *testing.T) {
	env, _, _ := setupEnv(t)
	ctx := context.Background()
	s := env.GetRemoteExecutionService()

	testUUID, err := uuid.NewRandom()
	require.NoError(t, err)
	testInvocationID := testUUID.String()

	// Create Execution rows to be canceled
	executionID := "blobs/1111111111111111111111111111111111111111111111111111111111111111/100"
	execution := &tables.Execution{
		ExecutionID:  executionID,
		InvocationID: testInvocationID,
		Stage:        int64(repb.ExecutionStage_EXECUTING),
	}
	createExecution(ctx, t, env.GetDBHandle(), execution)

	// Simulate a race condition where the invocation is marked as completed
	// while the executions are being canceled.
	inv := &tables.Invocation{
		InvocationID:     testInvocationID,
		Attempt:          3,
		InvocationStatus: int64(invocation_status.InvocationStatus_COMPLETE_INVOCATION_STATUS),
		Perms:            perms.OTHERS_READ,
	}
	createInvocation(ctx, t, env.GetDBHandle(), inv)

	err = s.Cancel(ctx, testInvocationID)
	require.NoError(t, err)

	schedulerMock := env.GetSchedulerService().(*schedulerServerMock)
	require.Equal(t, 1, schedulerMock.canceledCount)

	inv, err = env.GetInvocationDB().LookupInvocation(ctx, testInvocationID)
	require.NoError(t, err)
	// Check that we don't overwrite the completed status if it occurred before.
	require.Equal(t, int64(invocation_status.InvocationStatus_COMPLETE_INVOCATION_STATUS), inv.InvocationStatus)
}

func TestExecuteAndPublishOperation(t *testing.T) {
	durationUsec := (5 * time.Second).Microseconds()
	for _, test := range []publishTest{
		{
			name:                   "SharedExecutors",
			expectedExecutionUsage: tables.UsageCounts{LinuxExecutionDurationUsec: durationUsec},
		},
		{
			name:                   "InstanceNameWithColon",
			instanceName:           "build-14:00",
			expectedExecutionUsage: tables.UsageCounts{LinuxExecutionDurationUsec: durationUsec},
		},
		{
			name:                   "SelfHostedExecutors",
			platformOverrides:      map[string]string{"use-self-hosted-executors": "true"},
			expectedSelfHosted:     true,
			expectedExecutionUsage: tables.UsageCounts{SelfHostedLinuxExecutionDurationUsec: durationUsec},
		},
		{
			// Old self-hosted executors don't send scheduling metadata, so
			// the self-hosted bit and effective pool have to come from the
			// scheduling metadata recorded at dispatch time.
			name:                   "SelfHostedExecutors_NoSchedulingMetadata",
			platformOverrides:      map[string]string{"use-self-hosted-executors": "true"},
			expectedSelfHosted:     true,
			expectedExecutionUsage: tables.UsageCounts{SelfHostedLinuxExecutionDurationUsec: durationUsec},
			omitSchedulingMetadata: true,
		},
		{
			name:                   "CachedResult",
			expectedExecutionUsage: tables.UsageCounts{LinuxExecutionDurationUsec: durationUsec},
			cachedResult:           true,
		},
		{
			name:                   "DoNotCache",
			expectedExecutionUsage: tables.UsageCounts{LinuxExecutionDurationUsec: durationUsec},
			doNotCache:             true,
		},
		{
			name:                   "FailedAction",
			expectedExecutionUsage: tables.UsageCounts{LinuxExecutionDurationUsec: durationUsec},
			exitCode:               42,
		},
		{
			name:                   "FailedExecution",
			expectedExecutionUsage: tables.UsageCounts{LinuxExecutionDurationUsec: durationUsec},
			status:                 status.AbortedError("foo"),
		},
		{
			name:                   "PublishMoreMetadata",
			expectedExecutionUsage: tables.UsageCounts{LinuxExecutionDurationUsec: durationUsec},
			publishMoreMetadata:    true,
		},
		{
			name:                   "PublishMoreMetadata_PrimaryDBAndRedisDoubleWrite",
			expectedExecutionUsage: tables.UsageCounts{LinuxExecutionDurationUsec: durationUsec},
			publishMoreMetadata:    true,
			flagOverrides: map[string]any{
				"remote_execution.write_execution_progress_state_to_redis": true,
				"remote_execution.write_executions_to_primary_db":          true,
			},
		},
		{
			name:                   "PublishMoreMetadata_NoPrimaryDB_RedisOnly",
			expectedExecutionUsage: tables.UsageCounts{LinuxExecutionDurationUsec: durationUsec},
			publishMoreMetadata:    true,
			flagOverrides: map[string]any{
				"remote_execution.write_execution_progress_state_to_redis": true,
				"remote_execution.write_executions_to_primary_db":          false,
			},
		},
		{
			// Restarting Redis wipes the per-execution invocation links
			// before the COMPLETED operation arrives, exercising the same
			// "empty invocation links" path that normal-flow executions
			// without an invocation context hit (teed requests, etc.).
			// The OLAP flush is skipped (no invocation to associate the
			// row with) but usage is still recorded from the merged
			// StoredExecution that updateExecution wrote post-restart.
			name:                   "RedisRestart",
			expectedExecutionUsage: tables.UsageCounts{LinuxExecutionDurationUsec: durationUsec},
			redisRestart:           true,
		},
		{
			// The dispatch-time record is lost but the invocation links
			// survive, so the OLAP row is still written. Recover as much
			// as possible from the COMPLETED update alone.
			name:                   "LostInProgressRecord",
			expectedExecutionUsage: tables.UsageCounts{LinuxExecutionDurationUsec: durationUsec},
			lostInProgressRecord:   true,
		},
		{
			name:                   "DefaultPool",
			expectedExecutionUsage: tables.UsageCounts{LinuxExecutionDurationUsec: durationUsec},
			useDefaultPool:         true,
		},
		{
			name:                   "RecycleRunner",
			expectedExecutionUsage: tables.UsageCounts{LinuxExecutionDurationUsec: durationUsec},
			recycleRunner:          true,
		},
		{
			name:                   "FlexibleCompute",
			expectedExecutionUsage: tables.UsageCounts{LinuxExecutionDurationUsec: durationUsec},
			flexibleCompute:        true,
		},
		{
			name:                   "InvalidTestSize",
			expectedExecutionUsage: tables.UsageCounts{LinuxExecutionDurationUsec: durationUsec},
			invalidTestSize:        "extra-large",
		},
	} {
		for _, flushAfterCleanup := range []bool{false, true} {
			test := test
			test.flushAfterCleanup = flushAfterCleanup
			name := test.name
			if flushAfterCleanup {
				name += "/FlushAfterCleanup"
			}
			t.Run(name, func(t *testing.T) {
				testExecuteAndPublishOperation(t, test)
			})
		}
	}
}

type publishTest struct {
	name                     string
	instanceName             string
	platformOverrides        map[string]string
	flagOverrides            map[string]any
	expectedSelfHosted       bool
	expectedExecutionUsage   tables.UsageCounts
	cachedResult, doNotCache bool
	status                   error
	exitCode                 int32
	publishMoreMetadata      bool
	redisRestart             bool
	// lostInProgressRecord deletes the dispatch-time in-progress execution
	// record from Redis before the executor publishes COMPLETED, leaving the
	// invocation links intact. This simulates losing the Redis shard that
	// held the record (shard restart, LRU eviction) without losing the rest.
	lostInProgressRecord bool
	useDefaultPool       bool
	recycleRunner        bool
	flushAfterCleanup    bool
	invalidTestSize      string
	// flexibleCompute routes the execution into the flexible-compute branch
	// of incrementOLAPExecutionUsage.
	flexibleCompute bool
	// omitSchedulingMetadata leaves the scheduling metadata out of the
	// executor's auxiliary metadata, like old executors do.
	omitSchedulingMetadata bool
}

func testExecuteAndPublishOperation(t *testing.T, test publishTest) {
	ctx := context.Background()
	flags.Set(t, "app.enable_write_executions_to_olap_db", true)
	flags.Set(t, "remote_execution.write_execution_progress_state_to_redis", true)
	for k, v := range test.flagOverrides {
		flags.Set(t, k, v)
	}
	env, conn, r := setupEnv(t)
	if test.flushAfterCleanup {
		configureExperiments(t, env, map[string]bool{"remote_execution.flush_executions_after_cleanup": true})
	}
	client := repb.NewExecutionClient(conn)
	ta := testauth.NewTestAuthenticator(t, testauth.TestUsers("user1", "group1"))
	env.SetAuthenticator(ta)
	ctx, err := ta.WithAuthenticatedUser(ctx, "user1")
	require.NoError(t, err)

	instanceName := test.instanceName
	if instanceName == "" {
		instanceName = "test-instance"
	}
	const invocationID = "93383cc1-5d6c-4ad1-a321-8ee87c2f6816"
	const digestFunction = repb.DigestFunction_SHA256

	// Schedule execution
	clientCtx, err := bazel_request.WithRequestMetadata(ctx, &repb.RequestMetadata{
		ToolInvocationId: invocationID,
		TargetId:         "//some:test",
		ActionMnemonic:   "TestRunner",
		ConfigurationId:  "26b4b27c1032c7df9ed4ffe75e295384222c5464200cf73616ef1beeb8f8028d",
	})
	require.NoError(t, err)
	for k, v := range test.platformOverrides {
		clientCtx = metadata.AppendToOutgoingContext(clientCtx, "x-buildbuddy-platform", k+"="+v)
	}
	platformProperties := []*repb.Platform_Property{
		{Name: "EstimatedFreeDiskBytes", Value: "1000"},
		{Name: "EstimatedCPU", Value: "1.5"},
		{Name: "EstimatedMemory", Value: "2000"},
		{Name: "workload-isolation-type", Value: "oci"},
	}
	if !test.flexibleCompute {
		// Set EstimatedComputeUnits so we go through the fixed compute path.
		platformProperties = append(platformProperties, &repb.Platform_Property{Name: "EstimatedComputeUnits", Value: "2.5"})
	}
	if !test.useDefaultPool {
		platformProperties = append(platformProperties, &repb.Platform_Property{Name: "pool", Value: "test-pool"})
	}
	if test.recycleRunner {
		platformProperties = append(platformProperties, &repb.Platform_Property{Name: "recycle-runner", Value: "true"})
	}
	testSizeEnvValue := "large"
	if test.invalidTestSize != "" {
		testSizeEnvValue = test.invalidTestSize
	}
	arn := uploadActionWithCommand(clientCtx, t, env, instanceName, digestFunction, &repb.Action{
		Timeout:    &durationpb.Duration{Seconds: 10},
		DoNotCache: test.doNotCache,
		Platform:   &repb.Platform{Properties: platformProperties},
	}, &repb.Command{
		Arguments:   []string{"test"},
		OutputFiles: []string{"bazel-out/k8-fastbuild/bin/some/test"},
		EnvironmentVariables: []*repb.Command_EnvironmentVariable{
			{Name: "TEST_SHARD_INDEX", Value: "2"},
			{Name: "TEST_SIZE", Value: testSizeEnvValue},
			{Name: "TEST_TOTAL_SHARDS", Value: "6"},
		},
	})
	executionClient, err := client.Execute(clientCtx, &repb.ExecuteRequest{
		InstanceName:   arn.GetInstanceName(),
		ActionDigest:   arn.GetDigest(),
		DigestFunction: arn.GetDigestFunction(),
	})
	require.NoError(t, err)
	err = executionClient.CloseSend()
	require.NoError(t, err)
	// Wait for execution to be accepted by the server. This also gives us
	// the task ID.
	op, err := executionClient.Recv()
	require.NoError(t, err)
	taskID := op.GetName()

	// Simulate execution: set up a PublishOperation stream and publish an
	// ExecuteResponse to it.
	executorCtx := metadata.AppendToOutgoingContext(clientCtx, usageutil.ClientHeaderName, "executor")
	executorCtx = metadata.AppendToOutgoingContext(executorCtx, "x-buildbuddy-executor-region", "test-region")
	require.NoError(t, err)
	stream, err := client.PublishOperation(executorCtx)
	require.NoError(t, err)
	queuedTime := time.Unix(100, 0)
	workerStartTime := queuedTime.Add(1 * time.Second)
	workerEndTime := workerStartTime.Add(5 * time.Second)
	aux := &espb.ExecutionAuxiliaryMetadata{PlatformOverrides: &repb.Platform{}}
	for k, v := range test.platformOverrides {
		aux.PlatformOverrides.Properties = append(
			aux.PlatformOverrides.Properties,
			&repb.Platform_Property{Name: k, Value: v},
		)
	}

	if test.redisRestart {
		r.Restart()
	}
	if test.lostInProgressRecord {
		err := env.GetExecutionCollector().DeleteInProgressExecution(ctx, taskID)
		require.NoError(t, err)
	}

	executorGroupID := sharedPoolGroupID
	if test.expectedSelfHosted {
		executorGroupID = selfHostedPoolGroupID
	}

	usageStats := &repb.UsageStats{}
	if test.publishMoreMetadata {
		aux.IsolationType = "firecracker"
		aux.Timeout = &durationpb.Duration{Seconds: 11}
		aux.ExecuteRequest = &repb.ExecuteRequest{
			SkipCacheLookup: true, // This is only used for writing to clickhouse
			ExecutionPolicy: &repb.ExecutionPolicy{Priority: 999},
		}
		effectivePool := "test-pool"
		if test.useDefaultPool {
			effectivePool = "default-pool"
		}
		aux.SchedulingMetadata = &scpb.SchedulingMetadata{
			MeasuredTaskSize: &scpb.TaskSize{
				EstimatedMemoryBytes:   2001,
				EstimatedMilliCpu:      2002,
				EstimatedFreeDiskBytes: 2003,
			},
			PredictedTaskSize: &scpb.TaskSize{
				EstimatedMemoryBytes:   3001,
				EstimatedMilliCpu:      3002,
				EstimatedFreeDiskBytes: 3003,
			},
			ExecutorGroupId: executorGroupID,
			Pool:            effectivePool,
		}
		usageStats.Timeline = &repb.UsageTimeline{
			StartTime: tspb.New(workerStartTime),
		}
		usageStats.NetworkStats = &repb.NetworkStats{
			BytesSent:       1000,
			PacketsSent:     3000,
			BytesReceived:   2000,
			PacketsReceived: 4000,
		}
		usageStats.CpuPressure = &repb.PSI{
			Some: &repb.PSI_Metrics{Total: 1010},
			Full: &repb.PSI_Metrics{Total: 2010},
		}
		usageStats.MemoryPressure = &repb.PSI{
			Some: &repb.PSI_Metrics{Total: 1020},
			Full: &repb.PSI_Metrics{Total: 2020},
		}
		usageStats.IoPressure = &repb.PSI{
			Some: &repb.PSI_Metrics{Total: 1030},
			Full: &repb.PSI_Metrics{Total: 2030},
		}
		aux.VmMetrics = &espb.VMMetrics{
			DockerdWaitDurationUsec: 4001,
			VmDnsWaitDurationUsec:   4002,
			VmExecInitDurationUsec:  4003,
			VmExecDialDurationUsec:  4004,
			GuestKernelImageHash:    "test-guest-kernel-image-hash",
		}
		aux.ExperimentFlags = []*expb.EvaluatedFlag{
			{Name: "executor.foo_experiment", Variant: "treatment", Value: &expb.EvaluatedFlag_BoolValue{BoolValue: true}},
		}
	} else if !test.omitSchedulingMetadata {
		effectivePool := "test-pool"
		if test.useDefaultPool {
			effectivePool = "default-pool"
		}
		aux.SchedulingMetadata = &scpb.SchedulingMetadata{
			ExecutorGroupId: executorGroupID,
			Pool:            effectivePool,
		}
	}
	auxAny, err := anypb.New(aux)
	require.NoError(t, err)
	actionResult := &repb.ActionResult{
		ExitCode:  test.exitCode,
		StderrRaw: []byte("test-stderr"),
		ExecutionMetadata: &repb.ExecutedActionMetadata{
			QueuedTimestamp:          tspb.New(queuedTime),
			WorkerStartTimestamp:     tspb.New(workerStartTime),
			WorkerCompletedTimestamp: tspb.New(workerEndTime),
			AuxiliaryMetadata:        []*anypb.Any{auxAny},
			DoNotCache:               test.doNotCache,
			UsageStats:               usageStats,
		},
	}
	if test.flexibleCompute {
		// Memory-dominant size: 10 GiB memory => 4 BCU, which beats 1.5 CPU
		// and tiny disk. Drives the flexible-compute SKU to a non-zero value.
		actionResult.ExecutionMetadata.EstimatedTaskSize = &scpb.TaskSize{
			EstimatedMilliCpu:    1500,
			EstimatedMemoryBytes: 10 * tasksize.GiB,
		}
	}
	if test.publishMoreMetadata {
		// md.EstimatedTaskSize is the source for executionProto.EstimatedFreeDiskBytes
		// (execution_server.go:482) and for the live-path projection in updateUsage.
		actionResult.ExecutionMetadata.EstimatedTaskSize = &scpb.TaskSize{
			EstimatedFreeDiskBytes: 1001,
		}
	}
	expectedExecuteResponse := &repb.ExecuteResponse{
		CachedResult: test.cachedResult,
		Result:       actionResult,
		Status:       gstatus.Convert(test.status).Proto(),
	}
	op, err = operation.Assemble(
		taskID,
		operation.Metadata(repb.ExecutionStage_COMPLETED, arn.GetDigest()),
		expectedExecuteResponse,
	)
	require.NoError(t, err)
	err = stream.Send(op)
	require.NoError(t, err)
	_, err = stream.CloseAndRecv()
	require.NoError(t, err)

	trimmedExecuteResponse := expectedExecuteResponse.CloneVT()
	trimmedExecuteResponse.GetResult().GetExecutionMetadata().AuxiliaryMetadata = nil
	trimmedExecuteResponse.GetResult().GetExecutionMetadata().GetUsageStats().Timeline = nil

	// Wait for the execute response to be streamed back on our initial
	// /Execute stream.
	var executeResponse *repb.ExecuteResponse
	for {
		op, err = executionClient.Recv()
		if err == io.EOF {
			require.NotNil(t, executeResponse, "expected execute response, got EOF")
			break
		}
		require.NoError(t, err)
		if stage := operation.ExtractStage(op); stage != repb.ExecutionStage_COMPLETED {
			continue
		}
		executeResponse = operation.ExtractExecuteResponse(op)
	}
	assert.Empty(t, cmp.Diff(trimmedExecuteResponse, executeResponse, protocmp.Transform()))

	// Check that the action cache contains the right entry, if any.
	arn.ToProto().CacheType = rspb.CacheType_AC
	arnAC, err := arn.CheckAC()
	require.NoError(t, err)
	cachedActionResult, err := cachetools.GetActionResult(ctx, env.GetActionCacheClient(), arnAC)
	if !test.doNotCache && test.exitCode == 0 && test.status == nil && !test.cachedResult {
		require.NoError(t, err)
		// Trim the aux metadata before comparing
		cachedActionResult.GetExecutionMetadata().AuxiliaryMetadata = nil
		assert.Empty(t, cmp.Diff(trimmedExecuteResponse.GetResult(), cachedActionResult, protocmp.Transform()))
	} else {
		require.Equal(t, codes.NotFound, gstatus.Code(err), "Error should be NotFound, but is %v", err)
	}

	// Should also be able to fetch the ExecuteResponse from cache. See field
	// comment on Execution.execute_response_digest for notes on serialization
	// format.
	cachedExecuteResponse, err := execution.GetCachedExecuteResponse(ctx, env.GetActionCacheClient(), taskID)
	require.NoError(t, err)
	assert.Empty(t, cmp.Diff(expectedExecuteResponse, cachedExecuteResponse, protocmp.Transform()))

	// Should also have recorded usage, unless redis restart wiped it.
	ut := env.GetUsageTracker().(*testusage.Tracker)
	var foundExecutorUsage *testusage.Total
	for _, u := range ut.Totals() {
		if u.Labels.Client == "executor" {
			foundExecutorUsage = &u
			break
		}
	}
	require.NotNil(t, foundExecutorUsage, "expected executor usage to be recorded")
	assert.Equal(t, "group1", foundExecutorUsage.GroupID)
	assert.Equal(t, test.expectedExecutionUsage.LinuxExecutionDurationUsec, foundExecutorUsage.Counts.LinuxExecutionDurationUsec)
	assert.Equal(t, test.expectedExecutionUsage.SelfHostedLinuxExecutionDurationUsec, foundExecutorUsage.Counts.SelfHostedLinuxExecutionDurationUsec)
	// Also check OLAP totals are recorded. Look for the entry that has the
	// execution duration SKU specifically, since there may be other OLAP
	// entries from cache operations.
	expectedComputeSKU := sku.RemoteExecutionExecuteFixedComputeNanos
	if test.flexibleCompute {
		expectedComputeSKU = sku.RemoteExecutionExecuteFlexibleComputeNanos
	}
	var foundOLAPExecutorUsage *testusage.OLAPTotal
	var foundOLAPComputeUsage *testusage.OLAPTotal
	for _, u := range ut.OLAPTotals() {
		if _, ok := u.Counts[sku.RemoteExecutionExecuteWorkerDurationNanos]; ok {
			foundOLAPExecutorUsage = &u
		}
		if _, ok := u.Counts[expectedComputeSKU]; ok {
			foundOLAPComputeUsage = &u
		}
	}
	require.NotNil(t, foundOLAPExecutorUsage, "expected OLAP execution usage to be recorded")
	assert.Equal(t, "group1", foundOLAPExecutorUsage.GroupID)
	expectedIsolationType := sku.UnknownLabelValue
	if test.publishMoreMetadata {
		// aux.IsolationType = "firecracker" propagates into the
		// StoredExecution and shows up as the lower-cased OLAP label.
		expectedIsolationType = "firecracker"
	}
	expectedOLAPLabels := sku.Labels{
		sku.Client:        sku.ClientExecutor,
		sku.OS:            sku.OSLinux,
		sku.Arch:          sku.ArchX86_64,
		sku.SelfHosted:    sku.GetSelfHostedLabel(test.expectedSelfHosted),
		sku.IsolationType: expectedIsolationType,
	}
	assert.Equal(t, expectedOLAPLabels, foundOLAPExecutorUsage.Labels)
	expectedDurationNanos := (5 * time.Second).Nanoseconds()
	assert.Equal(t, expectedDurationNanos, foundOLAPExecutorUsage.Counts[sku.RemoteExecutionExecuteWorkerDurationNanos])
	require.NotNil(t, foundOLAPComputeUsage, "expected OLAP compute duration usage to be recorded")
	assert.Equal(t, "group1", foundOLAPComputeUsage.GroupID)
	expectedComputeOLAPLabels := sku.Labels{
		sku.Client:        sku.ClientExecutor,
		sku.OS:            sku.OSLinux,
		sku.Arch:          sku.ArchX86_64,
		sku.SelfHosted:    sku.GetSelfHostedLabel(test.expectedSelfHosted),
		sku.IsolationType: expectedIsolationType,
	}
	assert.Equal(t, expectedComputeOLAPLabels, foundOLAPComputeUsage.Labels)
	if test.flexibleCompute {
		// 10 GiB / 2.5 GiB/BCU = 4 BCU (memory dimension dominates),
		// so flexible-compute = 4 * duration.
		expectedFlexibleComputeNanos := int64(tasksize.MemoryComputeUnits(10*tasksize.GiB) * float64(expectedDurationNanos))
		assert.Equal(t, expectedFlexibleComputeNanos, foundOLAPComputeUsage.Counts[sku.RemoteExecutionExecuteFlexibleComputeNanos])
		_, hasFixed := foundOLAPComputeUsage.Counts[sku.RemoteExecutionExecuteFixedComputeNanos]
		assert.False(t, hasFixed, "fixed compute SKU should not be recorded on the flexible path")
	} else {
		// RequestedComputeUnits=2.5 (from EstimatedComputeUnits in the
		// platform) dominates the max over the cpu/memory/disk dimensions,
		// so the fixed-compute SKU should be 2.5 * duration.
		expectedFixedComputeNanos := int64(2.5 * float64(expectedDurationNanos))
		assert.Equal(t, expectedFixedComputeNanos, foundOLAPComputeUsage.Counts[sku.RemoteExecutionExecuteFixedComputeNanos])
		_, hasFlexible := foundOLAPComputeUsage.Counts[sku.RemoteExecutionExecuteFlexibleComputeNanos]
		assert.False(t, hasFlexible, "flexible compute SKU should not be recorded when requested compute units is set")
	}

	collectedExecutions, err := env.GetExecutionCollector().GetExecutions(ctx, invocationID, 0, -1)
	require.NoError(t, err)

	if test.redisRestart {
		assert.Equal(t, 0, len(collectedExecutions))
		return
	}

	// Check that we recorded the executions
	assert.Equal(t, 1, len(collectedExecutions))
	wantTestSize := "large"
	if test.invalidTestSize != "" {
		wantTestSize = ""
	}
	expectedExecution := &repb.StoredExecution{
		ExecutionId:                  taskID,
		GroupId:                      "group1",
		UserId:                       "user1",
		InvocationLinkType:           1,
		InvocationUuid:               strings.ReplaceAll(invocationID, "-", ""),
		Stage:                        4,
		StatusCode:                   int32(gstatus.Code(test.status)),
		StatusMessage:                gstatus.Convert(test.status).Proto().GetMessage(),
		ExitCode:                     test.exitCode,
		DoNotCache:                   test.doNotCache,
		CachedResult:                 test.cachedResult,
		RequestedFreeDiskBytes:       1000,
		RequestedMemoryBytes:         2000,
		RequestedMilliCpu:            1500,
		RequestedIsolationType:       "oci",
		RequestedTimeoutUsec:         10000000,
		TargetLabel:                  "//some:test",
		ActionMnemonic:               "TestRunner",
		ConfigurationId:              "26b4b27c1032c7df9ed4ffe75e295384222c5464200cf73616ef1beeb8f8028d",
		TestSize:                     wantTestSize,
		TestShardIndex:               2,
		TestTotalShards:              6,
		SelfHosted:                   test.expectedSelfHosted,
		Region:                       "test-region",
		Os:                           "linux",
		Arch:                         "amd64",
		CommandSnippet:               "test",
		OutputPath:                   "bazel-out/k8-fastbuild/bin/some/test",
		RecycleRunner:                test.recycleRunner,
		QueuedTimestampUsec:          queuedTime.UnixMicro(),
		WorkerStartTimestampUsec:     workerStartTime.UnixMicro(),
		WorkerCompletedTimestampUsec: workerEndTime.UnixMicro(),
	}
	if !test.flexibleCompute {
		expectedExecution.RequestedComputeUnits = 2.5
	} else {
		// EstimatedTaskSize on the ExecutedActionMetadata flows through
		// fillExecutionFromActionMetadata -> TableExecToProto into the
		// StoredExecution proto.
		expectedExecution.EstimatedMilliCpu = 1500
		expectedExecution.EstimatedMemoryBytes = 10 * tasksize.GiB
	}
	if test.useDefaultPool {
		expectedExecution.RequestedPool = ""
		expectedExecution.EffectivePool = "default-pool"
	} else {
		expectedExecution.RequestedPool = "test-pool"
		expectedExecution.EffectivePool = "test-pool"
	}
	if test.publishMoreMetadata {
		expectedExecution.ExecutionPriority = 999
		expectedExecution.SkipCacheLookup = true
		expectedExecution.EstimatedFreeDiskBytes = 1001
		expectedExecution.PreviousMeasuredMemoryBytes = 2001
		expectedExecution.PreviousMeasuredMilliCpu = 2002
		expectedExecution.PreviousMeasuredFreeDiskBytes = 2003
		expectedExecution.PredictedMemoryBytes = 3001
		expectedExecution.PredictedMilliCpu = 3002
		expectedExecution.PredictedFreeDiskBytes = 3003
		expectedExecution.EffectiveIsolationType = "firecracker"
		expectedExecution.EffectiveTimeoutUsec = 11000000
		expectedExecution.NetworkBytesSent = 1000
		expectedExecution.NetworkBytesReceived = 2000
		expectedExecution.NetworkPacketsSent = 3000
		expectedExecution.NetworkPacketsReceived = 4000
		expectedExecution.CpuPressureSomeStallUsec = 1010
		expectedExecution.CpuPressureFullStallUsec = 2010
		expectedExecution.MemoryPressureSomeStallUsec = 1020
		expectedExecution.MemoryPressureFullStallUsec = 2020
		expectedExecution.IoPressureSomeStallUsec = 1030
		expectedExecution.IoPressureFullStallUsec = 2030
		expectedExecution.VmDockerdWaitDurationUsec = 4001
		expectedExecution.VmDnsWaitDurationUsec = 4002
		expectedExecution.VmExecInitDurationUsec = 4003
		expectedExecution.VmExecDialDurationUsec = 4004
		expectedExecution.GuestKernelImageHash = "test-guest-kernel-image-hash"
		expectedExecution.ExperimentVariants = map[string]string{"executor.foo_experiment": "treatment"}
	}
	require.Empty(t, cmp.Diff(
		expectedExecution,
		collectedExecutions[0],
		protocmp.Transform(),
		protocmp.IgnoreFields(
			&repb.StoredExecution{},
			"created_at_usec",
			"updated_at_usec",
		)))
	if test.lostInProgressRecord {
		// Only the dispatch-time record carries CreatedAtUsec; when it's
		// lost, the flush falls back to the queued timestamp.
		assert.Equal(t, queuedTime.UnixMicro(), collectedExecutions[0].GetCreatedAtUsec())
	} else {
		// The dispatch-time value (wall-clock now) must not be replaced by
		// the fallback (the fixed queuedTime far in the past).
		assert.Greater(t, collectedExecutions[0].GetCreatedAtUsec(), queuedTime.UnixMicro())
	}
}

// TestPublishOperation_RetriedStream simulates the executor's
// PublishOperation stream being interrupted mid-flight and the retryingClient
// re-opening a new stream to re-publish the same COMPLETED operation. The
// server should flush the OLAP row and record usage exactly once across the
// retry chain.
//
// Only run with the flush_executions_after_cleanup experiment enabled: that's
// where the exactly-once guarantee comes from. The recv loop only calls
// flushAndRecordUsage on io.EOF, and the retryingClient only opens a new
// stream after a non-EOF error — so at most one stream in the chain ever
// triggers the flush. Under the legacy COMPLETED-flush path the flush runs
// inline with the COMPLETED handler regardless of how the stream ends, so
// retries are inherently subject to over-counting; that's pre-existing
// behavior and not what this test pins down.
func TestPublishOperation_RetriedStream(t *testing.T) {
	ctx := context.Background()
	flags.Set(t, "app.enable_write_executions_to_olap_db", true)
	flags.Set(t, "remote_execution.write_execution_progress_state_to_redis", true)
	env, conn, _ := setupEnv(t)
	configureExperiments(t, env, map[string]bool{"remote_execution.flush_executions_after_cleanup": true})
	client := repb.NewExecutionClient(conn)
	ta := testauth.NewTestAuthenticator(t, testauth.TestUsers("user1", "group1"))
	env.SetAuthenticator(ta)
	ctx, err := ta.WithAuthenticatedUser(ctx, "user1")
	require.NoError(t, err)

	const instanceName = "test-instance"
	const invocationID = "93383cc1-5d6c-4ad1-a321-8ee87c2f6816"

	clientCtx, err := bazel_request.WithRequestMetadata(ctx, &repb.RequestMetadata{
		ToolInvocationId: invocationID,
		TargetId:         "//some:test",
		ActionMnemonic:   "TestRunner",
	})
	require.NoError(t, err)

	arn := uploadAction(clientCtx, t, env, instanceName, repb.DigestFunction_SHA256, &repb.Action{
		Timeout: &durationpb.Duration{Seconds: 10},
		Platform: &repb.Platform{
			Properties: []*repb.Platform_Property{
				{Name: "pool", Value: "test-pool"},
				{Name: "workload-isolation-type", Value: "oci"},
				{Name: "EstimatedComputeUnits", Value: "2.5"},
			},
		},
	})

	executionClient, err := client.Execute(clientCtx, &repb.ExecuteRequest{
		InstanceName:   arn.GetInstanceName(),
		ActionDigest:   arn.GetDigest(),
		DigestFunction: arn.GetDigestFunction(),
	})
	require.NoError(t, err)
	require.NoError(t, executionClient.CloseSend())
	op, err := executionClient.Recv()
	require.NoError(t, err)
	taskID := op.GetName()

	executorCtx := metadata.AppendToOutgoingContext(clientCtx, usageutil.ClientHeaderName, "executor")
	executorCtx = metadata.AppendToOutgoingContext(executorCtx, "x-buildbuddy-executor-region", "test-region")

	queuedTime := time.Unix(100, 0)
	workerStartTime := queuedTime.Add(1 * time.Second)
	workerEndTime := workerStartTime.Add(5 * time.Second)
	durationUsec := (5 * time.Second).Microseconds()
	aux := &espb.ExecutionAuxiliaryMetadata{
		PlatformOverrides: &repb.Platform{},
		SchedulingMetadata: &scpb.SchedulingMetadata{
			ExecutorGroupId: sharedPoolGroupID,
			Pool:            "test-pool",
		},
	}
	auxAny, err := anypb.New(aux)
	require.NoError(t, err)
	completedOp, err := operation.Assemble(
		taskID,
		operation.Metadata(repb.ExecutionStage_COMPLETED, arn.GetDigest()),
		&repb.ExecuteResponse{
			Result: &repb.ActionResult{
				ExecutionMetadata: &repb.ExecutedActionMetadata{
					QueuedTimestamp:          tspb.New(queuedTime),
					WorkerStartTimestamp:     tspb.New(workerStartTime),
					WorkerCompletedTimestamp: tspb.New(workerEndTime),
					AuxiliaryMetadata:        []*anypb.Any{auxAny},
				},
			},
		},
	)
	require.NoError(t, err)

	// Stream 1: send COMPLETED and then break the stream by cancelling its
	// context before the client cleanly closes it. The server's recv loop
	// sees context.Canceled (or grpc Canceled), not io.EOF, so
	// flushAndRecordUsage does not run on this stream. Poll Redis to
	// confirm the server processed the COMPLETED (updateExecution wrote)
	// before cancelling so the test isn't racy.
	stream1Ctx, cancelStream1 := context.WithCancel(executorCtx)
	stream1, err := client.PublishOperation(stream1Ctx)
	require.NoError(t, err)
	require.NoError(t, stream1.Send(completedOp))
	require.Eventually(t, func() bool {
		execProto, err := env.GetExecutionCollector().GetInProgressExecution(ctx, taskID)
		return err == nil && execProto != nil
	}, 5*time.Second, 10*time.Millisecond, "stream 1's COMPLETED should be processed by updateExecution")
	cancelStream1()
	// CloseAndRecv on a cancelled stream returns an error — we expect that.
	_, _ = stream1.CloseAndRecv()

	// Stream 2 (the retry): re-publish the same COMPLETED and cleanly
	// close. This is the only stream whose recv loop returns EOF and so
	// the only one that triggers flushAndRecordUsage.
	stream2, err := client.PublishOperation(executorCtx)
	require.NoError(t, err)
	require.NoError(t, stream2.Send(completedOp))
	_, err = stream2.CloseAndRecv()
	require.NoError(t, err, "retry stream closed cleanly")

	// Drain the /Execute stream so the test doesn't leak goroutines.
	for {
		_, err := executionClient.Recv()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
	}

	collectedExecutions, err := env.GetExecutionCollector().GetExecutions(ctx, invocationID, 0, -1)
	require.NoError(t, err)
	assert.Equal(t, 1, len(collectedExecutions), "execution should be flushed to OLAP exactly once across retried streams")

	ut := env.GetUsageTracker().(*testusage.Tracker)
	var foundExecutorUsage *testusage.Total
	for _, u := range ut.Totals() {
		if u.Labels.Client == "executor" {
			foundExecutorUsage = &u
			break
		}
	}
	require.NotNil(t, foundExecutorUsage, "expected executor usage to be recorded")
	assert.Equal(t, durationUsec, foundExecutorUsage.Counts.LinuxExecutionDurationUsec, "usage should be recorded exactly once")
}

// TestPublishOperation_AttemptEndsWithoutCompleting simulates an executor
// that hands a task back to the scheduler to be retried: it closes its
// PublishOperation stream cleanly without ever publishing COMPLETED, and a
// later attempt completes the execution on a new stream. The first stream
// must leave the execution's data alone, so that the row that reaches OLAP is
// the completed one.
func TestPublishOperation_AttemptEndsWithoutCompleting(t *testing.T) {
	ctx := context.Background()
	flags.Set(t, "app.enable_write_executions_to_olap_db", true)
	flags.Set(t, "remote_execution.write_execution_progress_state_to_redis", true)
	env, conn, _ := setupEnv(t)
	configureExperiments(t, env, map[string]bool{"remote_execution.flush_executions_after_cleanup": true})
	client := repb.NewExecutionClient(conn)
	ta := testauth.NewTestAuthenticator(t, testauth.TestUsers("user1", "group1"))
	env.SetAuthenticator(ta)
	ctx, err := ta.WithAuthenticatedUser(ctx, "user1")
	require.NoError(t, err)

	const invocationID = "93383cc1-5d6c-4ad1-a321-8ee87c2f6816"
	clientCtx, err := bazel_request.WithRequestMetadata(ctx, &repb.RequestMetadata{ToolInvocationId: invocationID})
	require.NoError(t, err)
	arn := uploadAction(clientCtx, t, env, "test-instance", repb.DigestFunction_SHA256, &repb.Action{
		Platform: &repb.Platform{Properties: []*repb.Platform_Property{{Name: "pool", Value: "test-pool"}}},
	})
	executionClient, err := client.Execute(clientCtx, &repb.ExecuteRequest{
		InstanceName:   arn.GetInstanceName(),
		ActionDigest:   arn.GetDigest(),
		DigestFunction: arn.GetDigestFunction(),
	})
	require.NoError(t, err)
	require.NoError(t, executionClient.CloseSend())
	op, err := executionClient.Recv()
	require.NoError(t, err)
	taskID := op.GetName()

	executorCtx := metadata.AppendToOutgoingContext(clientCtx, usageutil.ClientHeaderName, "executor")

	// First attempt: publish progress, then close the stream cleanly.
	executingOp, err := operation.Assemble(taskID, operation.Metadata(repb.ExecutionStage_EXECUTING, arn.GetDigest()), nil /*=response*/)
	require.NoError(t, err)
	stream1, err := client.PublishOperation(executorCtx)
	require.NoError(t, err)
	require.NoError(t, stream1.Send(executingOp))
	_, err = stream1.CloseAndRecv()
	require.NoError(t, err)

	collectedExecutions, err := env.GetExecutionCollector().GetExecutions(ctx, invocationID, 0, -1)
	require.NoError(t, err)
	require.Empty(t, collectedExecutions, "an execution that has not completed should not be flushed to OLAP")
	inProgressExecutions, err := env.GetExecutionCollector().GetInProgressExecutions(ctx, invocationID)
	require.NoError(t, err)
	require.Len(t, inProgressExecutions, 1, "the execution should still be listed as in progress for its invocation")

	// Second attempt: complete the execution.
	queuedTime := time.Unix(100, 0)
	workerStartTime := queuedTime.Add(1 * time.Second)
	workerEndTime := workerStartTime.Add(5 * time.Second)
	aux := &espb.ExecutionAuxiliaryMetadata{
		AttemptNumber:      2,
		SchedulingMetadata: &scpb.SchedulingMetadata{ExecutorGroupId: sharedPoolGroupID, Pool: "test-pool"},
	}
	auxAny, err := anypb.New(aux)
	require.NoError(t, err)
	completedOp, err := operation.Assemble(
		taskID,
		operation.Metadata(repb.ExecutionStage_COMPLETED, arn.GetDigest()),
		&repb.ExecuteResponse{
			Result: &repb.ActionResult{
				ExecutionMetadata: &repb.ExecutedActionMetadata{
					QueuedTimestamp:          tspb.New(queuedTime),
					WorkerStartTimestamp:     tspb.New(workerStartTime),
					WorkerCompletedTimestamp: tspb.New(workerEndTime),
					AuxiliaryMetadata:        []*anypb.Any{auxAny},
				},
			},
		},
	)
	require.NoError(t, err)
	stream2, err := client.PublishOperation(executorCtx)
	require.NoError(t, err)
	require.NoError(t, stream2.Send(completedOp))
	_, err = stream2.CloseAndRecv()
	require.NoError(t, err)

	// Drain the /Execute stream so the test doesn't leak goroutines.
	for {
		_, err := executionClient.Recv()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
	}

	collectedExecutions, err = env.GetExecutionCollector().GetExecutions(ctx, invocationID, 0, -1)
	require.NoError(t, err)
	require.Len(t, collectedExecutions, 1)
	assert.Equal(t, int64(repb.ExecutionStage_COMPLETED), collectedExecutions[0].GetStage())
	assert.Equal(t, workerEndTime.UnixMicro(), collectedExecutions[0].GetWorkerCompletedTimestampUsec())
	assert.Equal(t, int64(2), collectedExecutions[0].GetAttemptNumber())

	ut := env.GetUsageTracker().(*testusage.Tracker)
	var executorUsage []testusage.Total
	for _, u := range ut.Totals() {
		if u.Labels.Client == "executor" {
			executorUsage = append(executorUsage, u)
		}
	}
	require.Len(t, executorUsage, 1, "usage should be recorded exactly once")
	assert.Equal(t, (5 * time.Second).Microseconds(), executorUsage[0].Counts.LinuxExecutionDurationUsec)
}

func TestPublishOperation_RejectsOperationNameChange(t *testing.T) {
	for _, statsFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("statsFirst=%t", statsFirst), func(t *testing.T) {
			env, conn, _ := setupEnv(t)
			client := repb.NewExecutionClient(conn)
			ctx := context.Background()

			publishStream, err := client.PublishOperation(ctx)
			require.NoError(t, err)
			for i, arg := range []string{"a", "b"} {
				arn := uploadActionWithCommand(ctx, t, env, "", repb.DigestFunction_SHA256, &repb.Action{}, &repb.Command{Arguments: []string{arg}})
				executeStream, err := client.Execute(ctx, &repb.ExecuteRequest{ActionDigest: arn.GetDigest(), DigestFunction: arn.GetDigestFunction()})
				require.NoError(t, err)
				op, err := executeStream.Recv()
				require.NoError(t, err)
				publishOp, err := operation.Assemble(op.GetName(), operation.Metadata(repb.ExecutionStage_EXECUTING, arn.GetDigest()), nil)
				require.NoError(t, err)
				if statsFirst && i == 0 {
					statsAny, err := anypb.New(&espb.PostCompletionStats{})
					require.NoError(t, err)
					publishOp, err = operation.Assemble(op.GetName(), operation.Metadata(repb.ExecutionStage_COMPLETED, arn.GetDigest()), &repb.ExecuteResponse{
						Result: &repb.ActionResult{ExecutionMetadata: &repb.ExecutedActionMetadata{AuxiliaryMetadata: []*anypb.Any{statsAny}}},
					})
					require.NoError(t, err)
				}
				_ = publishStream.Send(publishOp)
			}
			_, err = publishStream.CloseAndRecv()
			require.True(t, status.IsInvalidArgumentError(err), "PublishOperation error: %v", err)
		})
	}
}

// TestPublishOperation_FlushWithEmptyLinks pins down the contract:
// flushAndRecordUsage still records usage when the merged StoredExecution
// exists in Redis but the per-execution invocation links list is empty.
//
// Empty invocation links is a normal state, not a corner case. It happens
// for any execution that isn't associated with a bazel invocation (teed
// requests, executions invoked outside an invocation context, etc.), as
// well as edge cases like Redis losing the link state between Dispatch
// and the COMPLETED operation. The OLAP row can't be written without an
// invocation to associate it with, but the per-group usage counter is
// still accurate.
//
// This test reaches the "empty links" state by restarting Redis after
// Dispatch but before the executor publishes COMPLETED — that's just a
// convenient mechanism; the contract applies regardless of how the links
// list ends up empty.
func TestPublishOperation_FlushWithEmptyLinks(t *testing.T) {
	for _, flushOnEOF := range []bool{false, true} {
		name := "FlushOnComplete"
		if flushOnEOF {
			name = "FlushAfterCleanup"
		}
		t.Run(name, func(t *testing.T) {
			testPublishOperationFlushWithEmptyLinks(t, flushOnEOF)
		})
	}
}

func testPublishOperationFlushWithEmptyLinks(t *testing.T, flushOnEOF bool) {
	ctx := context.Background()
	flags.Set(t, "app.enable_write_executions_to_olap_db", true)
	flags.Set(t, "remote_execution.write_execution_progress_state_to_redis", true)
	env, conn, r := setupEnv(t)
	if flushOnEOF {
		configureExperiments(t, env, map[string]bool{"remote_execution.flush_executions_after_cleanup": true})
	}
	client := repb.NewExecutionClient(conn)
	ta := testauth.NewTestAuthenticator(t, testauth.TestUsers("user1", "group1"))
	env.SetAuthenticator(ta)
	ctx, err := ta.WithAuthenticatedUser(ctx, "user1")
	require.NoError(t, err)

	const instanceName = "test-instance"
	const invocationID = "93383cc1-5d6c-4ad1-a321-8ee87c2f6816"

	clientCtx, err := bazel_request.WithRequestMetadata(ctx, &repb.RequestMetadata{
		ToolInvocationId: invocationID,
		TargetId:         "//some:test",
		ActionMnemonic:   "TestRunner",
	})
	require.NoError(t, err)

	arn := uploadAction(clientCtx, t, env, instanceName, repb.DigestFunction_SHA256, &repb.Action{
		Timeout: &durationpb.Duration{Seconds: 10},
		Platform: &repb.Platform{
			Properties: []*repb.Platform_Property{
				{Name: "pool", Value: "test-pool"},
				{Name: "workload-isolation-type", Value: "oci"},
			},
		},
	})
	executionClient, err := client.Execute(clientCtx, &repb.ExecuteRequest{
		InstanceName:   arn.GetInstanceName(),
		ActionDigest:   arn.GetDigest(),
		DigestFunction: arn.GetDigestFunction(),
	})
	require.NoError(t, err)
	require.NoError(t, executionClient.CloseSend())
	op, err := executionClient.Recv()
	require.NoError(t, err)
	taskID := op.GetName()

	// Wipe Redis after the invocation links were written by Dispatch but
	// before the executor publishes COMPLETED. The per-execution links
	// list is now gone, but updateExecution on the server will repopulate
	// the in-progress execution list from the COMPLETED operation.
	r.Restart()

	executorCtx := metadata.AppendToOutgoingContext(clientCtx, usageutil.ClientHeaderName, "executor")
	executorCtx = metadata.AppendToOutgoingContext(executorCtx, "x-buildbuddy-executor-region", "test-region")
	queuedTime := time.Unix(100, 0)
	workerStartTime := queuedTime.Add(1 * time.Second)
	workerEndTime := workerStartTime.Add(5 * time.Second)
	durationUsec := workerEndTime.Sub(workerStartTime).Microseconds()
	aux := &espb.ExecutionAuxiliaryMetadata{
		PlatformOverrides: &repb.Platform{},
		SchedulingMetadata: &scpb.SchedulingMetadata{
			ExecutorGroupId: sharedPoolGroupID,
			Pool:            "test-pool",
		},
	}
	auxAny, err := anypb.New(aux)
	require.NoError(t, err)
	completedOp, err := operation.Assemble(taskID, operation.Metadata(repb.ExecutionStage_COMPLETED, arn.GetDigest()), &repb.ExecuteResponse{
		Result: &repb.ActionResult{
			ExecutionMetadata: &repb.ExecutedActionMetadata{
				QueuedTimestamp:          tspb.New(queuedTime),
				WorkerStartTimestamp:     tspb.New(workerStartTime),
				WorkerCompletedTimestamp: tspb.New(workerEndTime),
				AuxiliaryMetadata:        []*anypb.Any{auxAny},
			},
		},
	})
	require.NoError(t, err)

	stream, err := client.PublishOperation(executorCtx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(completedOp))
	_, err = stream.CloseAndRecv()
	require.NoError(t, err)

	for {
		_, err := executionClient.Recv()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
	}

	// Per-invocation execution list should be empty: no invocation link
	// means the OLAP flush has nothing to append the execution to.
	collectedExecutions, err := env.GetExecutionCollector().GetExecutions(ctx, invocationID, 0, -1)
	require.NoError(t, err)
	assert.Equal(t, 0, len(collectedExecutions), "no OLAP row expected when invocation links are missing")

	// Usage should still be recorded — the merged StoredExecution exists
	// in Redis, which is all flushAndRecordUsage needs to compute usage.
	ut := env.GetUsageTracker().(*testusage.Tracker)
	var foundExecutorUsage *testusage.Total
	for _, u := range ut.Totals() {
		if u.Labels.Client == "executor" {
			foundExecutorUsage = &u
			break
		}
	}
	require.NotNil(t, foundExecutorUsage, "expected executor usage to be recorded")
	assert.Equal(t, durationUsec, foundExecutorUsage.Counts.LinuxExecutionDurationUsec)
}

// TestPublishOperation_PeriodicFlushDoesNotClobberCompletedRow exercises the
// race where the periodic flush goroutine fires more than 5 seconds after
// PublishOperation's main loop has already written the authoritative
// COMPLETED row. With the bug, the goroutine wakes up, sees `lastWrite`
// is stale, and pushes a partial update (auxMeta/properties/action/cmd
// all nil) back into Redis — resurrecting an in-progress entry that
// flushExecutionToOLAP had already cleaned up.
func TestPublishOperation_PeriodicFlushDoesNotClobberCompletedRow(t *testing.T) {
	ctx := context.Background()
	flags.Set(t, "app.enable_write_executions_to_olap_db", true)
	flags.Set(t, "remote_execution.write_execution_progress_state_to_redis", true)

	fakeClock := clockwork.NewFakeClock()
	env, conn, _ := setupEnvWithClock(t, fakeClock)
	client := repb.NewExecutionClient(conn)
	ta := testauth.NewTestAuthenticator(t, testauth.TestUsers("user1", "group1"))
	env.SetAuthenticator(ta)
	ctx, err := ta.WithAuthenticatedUser(ctx, "user1")
	require.NoError(t, err)

	const instanceName = "test-instance"
	const invocationID = "93383cc1-5d6c-4ad1-a321-8ee87c2f6816"
	const digestFunction = repb.DigestFunction_SHA256

	clientCtx, err := bazel_request.WithRequestMetadata(ctx, &repb.RequestMetadata{
		ToolInvocationId: invocationID,
		TargetId:         "//some:test",
		ActionMnemonic:   "TestRunner",
	})
	require.NoError(t, err)
	arn := uploadAction(clientCtx, t, env, instanceName, digestFunction, &repb.Action{
		Timeout: &durationpb.Duration{Seconds: 10},
		Platform: &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: "pool", Value: "test-pool"},
		}},
	})
	executionClient, err := client.Execute(clientCtx, &repb.ExecuteRequest{
		InstanceName:   arn.GetInstanceName(),
		ActionDigest:   arn.GetDigest(),
		DigestFunction: arn.GetDigestFunction(),
	})
	require.NoError(t, err)
	require.NoError(t, executionClient.CloseSend())
	initialOp, err := executionClient.Recv()
	require.NoError(t, err)
	taskID := initialOp.GetName()

	executorCtx := metadata.AppendToOutgoingContext(clientCtx, usageutil.ClientHeaderName, "executor")
	executorCtx = metadata.AppendToOutgoingContext(executorCtx, "x-buildbuddy-executor-region", "test-region")
	stream, err := client.PublishOperation(executorCtx)
	require.NoError(t, err)

	aux := &espb.ExecutionAuxiliaryMetadata{
		ExecutorHostname: "exec-host-1",
		IsolationType:    "firecracker",
		Timeout:          &durationpb.Duration{Seconds: 11},
		SchedulingMetadata: &scpb.SchedulingMetadata{
			ExecutorGroupId: sharedPoolGroupID,
			Pool:            "test-pool",
		},
	}
	auxAny, err := anypb.New(aux)
	require.NoError(t, err)
	completedResponse := &repb.ExecuteResponse{
		Result: &repb.ActionResult{
			ExecutionMetadata: &repb.ExecutedActionMetadata{
				AuxiliaryMetadata: []*anypb.Any{auxAny},
			},
		},
		Status: gstatus.Convert(nil).Proto(),
	}
	completedOp, err := operation.Assemble(
		taskID,
		operation.Metadata(repb.ExecutionStage_COMPLETED, arn.GetDigest()),
		completedResponse,
	)
	require.NoError(t, err)
	require.NoError(t, stream.Send(completedOp))

	// Wait for the main loop's COMPLETED write + flushExecutionToOLAP to
	// land. The flush appends the merged execution to the per-invocation
	// list and deletes the in-progress updates list.
	require.Eventually(t, func() bool {
		execs, err := env.GetExecutionCollector().GetExecutions(ctx, invocationID, 0, -1)
		return err == nil && len(execs) == 1
	}, 5*time.Second, 10*time.Millisecond, "main loop's COMPLETED write never landed in the per-invocation list")

	// Sanity check: in-progress data was cleaned up by flushExecutionToOLAP.
	require.Eventually(t, func() bool {
		_, err := env.GetExecutionCollector().GetInProgressExecution(ctx, taskID)
		return status.IsNotFoundError(err)
	}, 5*time.Second, 10*time.Millisecond, "expected in-progress data to be cleaned up after flush")

	// Advance past the 5s flush threshold to let the periodic goroutine wake up
	fakeClock.Advance(6 * time.Second)

	// Give the periodic goroutine real wall-clock time to fire. With the
	// fix in place it skips the write; with the bug it resurrects the
	// in-progress entry.
	require.Never(t, func() bool {
		_, err := env.GetExecutionCollector().GetInProgressExecution(ctx, taskID)
		return err == nil
	}, 500*time.Millisecond, 25*time.Millisecond, "periodic flush resurrected the in-progress entry after the authoritative COMPLETED write")

	// Close the stream cleanly so PublishOperation returns.
	_, _ = stream.CloseAndRecv()
}

// TestPublishOperation_SecondCompletedCarriesSnapshotStats verifies that a
// second stage=COMPLETED Operation sent on the same PublishOperation stream,
// carrying a PostCompletionStats entry in auxiliary_metadata, is handled
// correctly under both experiment values.
//
// Under flush_executions_after_cleanup=true (the path this PR exists to
// enable), the snapshot fields get merged into the recorded
// StoredExecution. The first COMPLETED's other fields survive the merge
// (proto.Merge semantics).
//
// Under flush_executions_after_cleanup=false (legacy path), the OLAP flush
// already ran on the first COMPLETED, so the second COMPLETED is dropped
// server-side and the snapshot fields don't appear in the recorded row.
//
// In both modes the action result must not be re-cached and usage must be
// recorded exactly once.
func TestPublishOperation_SecondCompletedCarriesSnapshotStats(t *testing.T) {
	for _, flushAfterCleanup := range []bool{false, true} {
		name := "FlushOnComplete"
		if flushAfterCleanup {
			name = "FlushAfterCleanup"
		}
		t.Run(name, func(t *testing.T) {
			testPublishOperationSecondCompletedCarriesSnapshotStats(t, flushAfterCleanup)
		})
	}
}

func testPublishOperationSecondCompletedCarriesSnapshotStats(t *testing.T, flushAfterCleanup bool) {
	ctx := context.Background()
	flags.Set(t, "app.enable_write_executions_to_olap_db", true)
	flags.Set(t, "remote_execution.write_execution_progress_state_to_redis", true)
	env, conn, _ := setupEnv(t)
	if flushAfterCleanup {
		configureExperiments(t, env, map[string]bool{"remote_execution.flush_executions_after_cleanup": true})
	}
	client := repb.NewExecutionClient(conn)
	ta := testauth.NewTestAuthenticator(t, testauth.TestUsers("user1", "group1"))
	env.SetAuthenticator(ta)
	ctx, err := ta.WithAuthenticatedUser(ctx, "user1")
	require.NoError(t, err)

	const instanceName = "test-instance"
	const invocationID = "93383cc1-5d6c-4ad1-a321-8ee87c2f6816"

	clientCtx, err := bazel_request.WithRequestMetadata(ctx, &repb.RequestMetadata{
		ToolInvocationId: invocationID,
		TargetId:         "//some:test",
		ActionMnemonic:   "TestRunner",
	})
	require.NoError(t, err)

	arn := uploadAction(clientCtx, t, env, instanceName, repb.DigestFunction_SHA256, &repb.Action{
		Timeout: &durationpb.Duration{Seconds: 10},
		Platform: &repb.Platform{
			Properties: []*repb.Platform_Property{
				{Name: "pool", Value: "test-pool"},
				{Name: "workload-isolation-type", Value: "firecracker"},
				{Name: "EstimatedComputeUnits", Value: "2.5"},
			},
		},
	})
	executionClient, err := client.Execute(clientCtx, &repb.ExecuteRequest{
		InstanceName:   arn.GetInstanceName(),
		ActionDigest:   arn.GetDigest(),
		DigestFunction: arn.GetDigestFunction(),
	})
	require.NoError(t, err)
	require.NoError(t, executionClient.CloseSend())
	op, err := executionClient.Recv()
	require.NoError(t, err)
	taskID := op.GetName()

	executorCtx := metadata.AppendToOutgoingContext(clientCtx, usageutil.ClientHeaderName, "executor")
	executorCtx = metadata.AppendToOutgoingContext(executorCtx, "x-buildbuddy-executor-region", "test-region")

	queuedTime := time.Unix(100, 0)
	workerStartTime := queuedTime.Add(1 * time.Second)
	workerEndTime := workerStartTime.Add(5 * time.Second)
	aux := &espb.ExecutionAuxiliaryMetadata{
		PlatformOverrides: &repb.Platform{},
		IsolationType:     "firecracker",
		SchedulingMetadata: &scpb.SchedulingMetadata{
			ExecutorGroupId: sharedPoolGroupID,
			Pool:            "test-pool",
		},
	}
	auxAny, err := anypb.New(aux)
	require.NoError(t, err)

	stream, err := client.PublishOperation(executorCtx)
	require.NoError(t, err)

	// First COMPLETED: full ExecuteResponse with the normal aux metadata.
	firstOp, err := operation.Assemble(taskID, operation.Metadata(repb.ExecutionStage_COMPLETED, arn.GetDigest()), &repb.ExecuteResponse{
		Result: &repb.ActionResult{
			ExecutionMetadata: &repb.ExecutedActionMetadata{
				QueuedTimestamp:          tspb.New(queuedTime),
				WorkerStartTimestamp:     tspb.New(workerStartTime),
				WorkerCompletedTimestamp: tspb.New(workerEndTime),
				AuxiliaryMetadata:        []*anypb.Any{auxAny},
			},
		},
	})
	require.NoError(t, err)
	require.NoError(t, stream.Send(firstOp))

	// Second COMPLETED: a minimal ExecuteResponse whose auxiliary_metadata
	// contains a single PostCompletionStats entry. This is what the executor
	// sends after TryRecycle -> Pause has run for a firecracker runner.
	secondAuxAny, err := anypb.New(&espb.PostCompletionStats{
		PauseDurationUsec: 67890,
		FirecrackerPostExecStats: &espb.FirecrackerPostExecStats{
			SnapshotSavedLocally:  true,
			SnapshotSavedRemotely: true,
			SnapshotIsDiff:        true,
			SnapshotSavedBytes:    12345,
		},
	})
	require.NoError(t, err)
	secondOp, err := operation.Assemble(taskID, operation.Metadata(repb.ExecutionStage_COMPLETED, arn.GetDigest()), &repb.ExecuteResponse{
		Result: &repb.ActionResult{
			ExecutionMetadata: &repb.ExecutedActionMetadata{
				AuxiliaryMetadata: []*anypb.Any{secondAuxAny},
			},
		},
	})
	require.NoError(t, err)
	require.NoError(t, stream.Send(secondOp))
	_, err = stream.CloseAndRecv()
	require.NoError(t, err)

	// Drain /Execute so the test doesn't leak goroutines.
	for {
		_, err := executionClient.Recv()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
	}

	collectedExecutions, err := env.GetExecutionCollector().GetExecutions(ctx, invocationID, 0, -1)
	require.NoError(t, err)
	require.Equal(t, 1, len(collectedExecutions), "expected exactly one flushed execution row")

	got := collectedExecutions[0]
	// First-COMPLETED fields survived the merge.
	assert.Equal(t, taskID, got.GetExecutionId())
	assert.Equal(t, "//some:test", got.GetTargetLabel())
	assert.Equal(t, workerStartTime.UnixMicro(), got.GetWorkerStartTimestampUsec())
	assert.Equal(t, workerEndTime.UnixMicro(), got.GetWorkerCompletedTimestampUsec())
	if flushAfterCleanup {
		// Second-COMPLETED snapshot stats were merged in.
		assert.True(t, got.GetSnapshotSavedLocally(), "snapshot_saved_locally")
		assert.True(t, got.GetSnapshotSavedRemotely(), "snapshot_saved_remotely")
		assert.True(t, got.GetSnapshotIsDiff(), "snapshot_is_diff")
		assert.Equal(t, int64(12345), got.GetSnapshotSavedBytes())
		assert.Equal(t, int64(67890), got.GetPauseDurationUsec())
	} else {
		// Legacy path: the OLAP flush already ran on the first COMPLETED, so
		// the second COMPLETED is dropped server-side and its snapshot
		// fields don't make it to the recorded row.
		assert.False(t, got.GetSnapshotSavedLocally(), "snapshot_saved_locally should be unset on legacy path")
		assert.False(t, got.GetSnapshotSavedRemotely(), "snapshot_saved_remotely should be unset on legacy path")
		assert.False(t, got.GetSnapshotIsDiff(), "snapshot_is_diff should be unset on legacy path")
		assert.Zero(t, got.GetSnapshotSavedBytes(), "snapshot_saved_bytes should be unset on legacy path")
		assert.Zero(t, got.GetPauseDurationUsec(), "pause_duration_usec should be unset on legacy path")
	}

	// Action cache should hold the result from the first COMPLETED only.
	// The sparse second COMPLETED must not have triggered another cache write.
	arn.ToProto().CacheType = rspb.CacheType_AC
	arnAC, err := arn.CheckAC()
	require.NoError(t, err)
	_, err = cachetools.GetActionResult(ctx, env.GetActionCacheClient(), arnAC)
	require.NoError(t, err, "action result should be in cache from first COMPLETED")

	// Usage should be incremented exactly once (5s of Linux execution
	// duration), not double-counted by the second COMPLETED.
	ut := env.GetUsageTracker().(*testusage.Tracker)
	var foundExecutorUsage *testusage.Total
	for _, u := range ut.Totals() {
		if u.Labels.Client == "executor" {
			foundExecutorUsage = &u
			break
		}
	}
	require.NotNil(t, foundExecutorUsage, "expected executor usage to be recorded")
	assert.Equal(t, (5 * time.Second).Microseconds(), foundExecutorUsage.Counts.LinuxExecutionDurationUsec)

	// OLAP snapshot bytes are only recorded when the snapshot fields actually
	// reach the StoredExecution that updateUsageAndQuotaFromStoredExecution reads.
	// That only happens on the flushAfterCleanup path; on the legacy path
	// the second COMPLETED is dropped before the OLAP flush runs.
	var foundRemoteSnapshotBytes, foundLocalSnapshotBytes int64
	for _, u := range ut.OLAPTotals() {
		foundRemoteSnapshotBytes += u.Counts[sku.RemoteExecutionExecuteRemoteSnapshotSavedBytes]
		foundLocalSnapshotBytes += u.Counts[sku.RemoteExecutionExecuteLocalSnapshotSavedBytes]
	}
	if flushAfterCleanup {
		// Both snapshot_saved_locally and snapshot_saved_remotely were sent,
		// but the remote branch takes precedence in incrementOLAPExecutionUsage.
		assert.Equal(t, int64(12345), foundRemoteSnapshotBytes, "expected remote snapshot bytes SKU to be recorded")
		assert.Zero(t, foundLocalSnapshotBytes, "local snapshot bytes SKU should not be recorded when remote takes precedence")
	} else {
		assert.Zero(t, foundRemoteSnapshotBytes, "no snapshot SKUs should be recorded on the legacy path")
		assert.Zero(t, foundLocalSnapshotBytes, "no snapshot SKUs should be recorded on the legacy path")
	}
}

// TestPublishOperation_RetryStreamWithOnlyPostCompletionStats simulates the
// executor retrying the PublishOperation RPC and sending only the
// post-completion stats COMPLETED on the retry stream (the first regular
// COMPLETED was already delivered on a prior stream). The server must still
// treat the lone op as a post-completion update rather than as a fresh first
// COMPLETED — otherwise it would clobber the cached action result with a
// sparse one, double-count usage, and emit a duplicate StoredExecution row.
func TestPublishOperation_RetryStreamWithOnlyPostCompletionStats(t *testing.T) {
	for _, flushAfterCleanup := range []bool{false, true} {
		name := "FlushOnComplete"
		if flushAfterCleanup {
			name = "FlushAfterCleanup"
		}
		t.Run(name, func(t *testing.T) {
			testPublishOperationRetryStreamWithOnlyPostCompletionStats(t, flushAfterCleanup)
		})
	}
}

func testPublishOperationRetryStreamWithOnlyPostCompletionStats(t *testing.T, flushAfterCleanup bool) {
	ctx := context.Background()
	flags.Set(t, "app.enable_write_executions_to_olap_db", true)
	flags.Set(t, "remote_execution.write_execution_progress_state_to_redis", true)
	env, conn, _ := setupEnv(t)
	if flushAfterCleanup {
		configureExperiments(t, env, map[string]bool{"remote_execution.flush_executions_after_cleanup": true})
	}
	client := repb.NewExecutionClient(conn)
	ta := testauth.NewTestAuthenticator(t, testauth.TestUsers("user1", "group1"))
	env.SetAuthenticator(ta)
	ctx, err := ta.WithAuthenticatedUser(ctx, "user1")
	require.NoError(t, err)

	const instanceName = "test-instance"
	const invocationID = "93383cc1-5d6c-4ad1-a321-8ee87c2f6816"

	clientCtx, err := bazel_request.WithRequestMetadata(ctx, &repb.RequestMetadata{
		ToolInvocationId: invocationID,
		TargetId:         "//some:test",
		ActionMnemonic:   "TestRunner",
	})
	require.NoError(t, err)

	arn := uploadAction(clientCtx, t, env, instanceName, repb.DigestFunction_SHA256, &repb.Action{
		Timeout: &durationpb.Duration{Seconds: 10},
		Platform: &repb.Platform{
			Properties: []*repb.Platform_Property{
				{Name: "pool", Value: "test-pool"},
				{Name: "workload-isolation-type", Value: "firecracker"},
				{Name: "EstimatedComputeUnits", Value: "2.5"},
			},
		},
	})
	executionClient, err := client.Execute(clientCtx, &repb.ExecuteRequest{
		InstanceName:   arn.GetInstanceName(),
		ActionDigest:   arn.GetDigest(),
		DigestFunction: arn.GetDigestFunction(),
	})
	require.NoError(t, err)
	require.NoError(t, executionClient.CloseSend())
	op, err := executionClient.Recv()
	require.NoError(t, err)
	taskID := op.GetName()

	executorCtx := metadata.AppendToOutgoingContext(clientCtx, usageutil.ClientHeaderName, "executor")
	executorCtx = metadata.AppendToOutgoingContext(executorCtx, "x-buildbuddy-executor-region", "test-region")

	queuedTime := time.Unix(100, 0)
	workerStartTime := queuedTime.Add(1 * time.Second)
	workerEndTime := workerStartTime.Add(5 * time.Second)
	aux := &espb.ExecutionAuxiliaryMetadata{
		PlatformOverrides: &repb.Platform{},
		IsolationType:     "firecracker",
		SchedulingMetadata: &scpb.SchedulingMetadata{
			ExecutorGroupId: sharedPoolGroupID,
			Pool:            "test-pool",
		},
	}
	auxAny, err := anypb.New(aux)
	require.NoError(t, err)

	// Stream 1: regular first COMPLETED, then close cleanly.
	stream1, err := client.PublishOperation(executorCtx)
	require.NoError(t, err)
	firstOp, err := operation.Assemble(taskID, operation.Metadata(repb.ExecutionStage_COMPLETED, arn.GetDigest()), &repb.ExecuteResponse{
		Result: &repb.ActionResult{
			ExecutionMetadata: &repb.ExecutedActionMetadata{
				QueuedTimestamp:          tspb.New(queuedTime),
				WorkerStartTimestamp:     tspb.New(workerStartTime),
				WorkerCompletedTimestamp: tspb.New(workerEndTime),
				AuxiliaryMetadata:        []*anypb.Any{auxAny},
			},
		},
	})
	require.NoError(t, err)
	require.NoError(t, stream1.Send(firstOp))
	_, err = stream1.CloseAndRecv()
	require.NoError(t, err)

	// Stream 2 (retry): only a post-completion stats COMPLETED. This is what
	// the executor sends if it has to reopen the PublishOperation RPC after
	// the first COMPLETED was already delivered.
	stream2, err := client.PublishOperation(executorCtx)
	require.NoError(t, err)
	postCompletionAny, err := anypb.New(&espb.PostCompletionStats{
		PauseDurationUsec: 67890,
		FirecrackerPostExecStats: &espb.FirecrackerPostExecStats{
			SnapshotSavedLocally:  true,
			SnapshotSavedRemotely: true,
			SnapshotIsDiff:        true,
			SnapshotSavedBytes:    12345,
		},
	})
	require.NoError(t, err)
	postCompletionOp, err := operation.Assemble(taskID, operation.Metadata(repb.ExecutionStage_COMPLETED, arn.GetDigest()), &repb.ExecuteResponse{
		Result: &repb.ActionResult{
			ExecutionMetadata: &repb.ExecutedActionMetadata{
				AuxiliaryMetadata: []*anypb.Any{postCompletionAny},
			},
		},
	})
	require.NoError(t, err)
	require.NoError(t, stream2.Send(postCompletionOp))
	_, err = stream2.CloseAndRecv()
	require.NoError(t, err)

	// Drain /Execute so the test doesn't leak goroutines.
	for {
		_, err := executionClient.Recv()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
	}

	// Exactly one execution row, with the first-COMPLETED fields intact.
	collectedExecutions, err := env.GetExecutionCollector().GetExecutions(ctx, invocationID, 0, -1)
	require.NoError(t, err)
	require.Equal(t, 1, len(collectedExecutions), "expected exactly one flushed execution row")
	got := collectedExecutions[0]
	assert.Equal(t, taskID, got.GetExecutionId())
	assert.Equal(t, "//some:test", got.GetTargetLabel())
	assert.Equal(t, workerStartTime.UnixMicro(), got.GetWorkerStartTimestampUsec())
	assert.Equal(t, workerEndTime.UnixMicro(), got.GetWorkerCompletedTimestampUsec())

	// Action cache must still hold the result from the first COMPLETED, not
	// the sparse one from the retry stream.
	arn.ToProto().CacheType = rspb.CacheType_AC
	arnAC, err := arn.CheckAC()
	require.NoError(t, err)
	cachedAR, err := cachetools.GetActionResult(ctx, env.GetActionCacheClient(), arnAC)
	require.NoError(t, err, "action result should still be in cache from first COMPLETED")
	require.NotNil(t, cachedAR.GetExecutionMetadata())
	assert.Equal(t, workerStartTime.UnixMicro(), cachedAR.GetExecutionMetadata().GetWorkerStartTimestamp().AsTime().UnixMicro(),
		"action cache should not have been clobbered by the retry stream's sparse response")

	// Usage incremented exactly once.
	ut := env.GetUsageTracker().(*testusage.Tracker)
	var foundExecutorUsage *testusage.Total
	for _, u := range ut.Totals() {
		if u.Labels.Client == "executor" {
			foundExecutorUsage = &u
			break
		}
	}
	require.NotNil(t, foundExecutorUsage, "expected executor usage to be recorded")
	assert.Equal(t, (5 * time.Second).Microseconds(), foundExecutorUsage.Counts.LinuxExecutionDurationUsec)
}

// TestPublishOperation_OOMKilledTask_IncreasesMemoryEstimate exercises the
// task size update for a task killed by the executor OOM killer: when the
// published ExecuteResponse status carries OOM killer details showing that the
// task exceeded its memory estimate, the recorded memory estimate is increased
// based on the observed usage, so that a client retry of the task is scheduled
// with more memory. Errors without OOM details must not touch the estimate.
func TestPublishOperation_OOMKilledTask_IncreasesMemoryEstimate(t *testing.T) {
	const (
		// The memory and CPU size the task was scheduled with.
		scheduledMemoryBytes = 1_000_000_000
		scheduledMilliCPU    = 2000
		// The task's memory usage observed by the OOM killer, exceeding the
		// scheduled estimate.
		observedMemoryBytes = 3_000_000_000
		// The multiplier applied to the observed usage to get the new estimate.
		oomResizeMultiplier = 1.5
	)
	for _, test := range []struct {
		name string
		// executionErr is the execution error reported in the ExecuteResponse
		// status.
		executionErr error
		// expectResize is whether the task's recorded memory estimate should be
		// increased after the failure is published.
		expectResize bool
	}{
		{
			name: "OOM killer error increases the memory estimate",
			executionErr: oom.Error(oom.Details{
				EstimatedMemoryBytes: scheduledMemoryBytes,
				ObservedMemoryBytes:  observedMemoryBytes,
			}),
			expectResize: true,
		},
		{
			name:         "error without OOM details does not record an estimate",
			executionErr: status.UnavailableError("executor shutting down"),
			expectResize: false,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			// Store measured task sizes in redis so that OOM resizes can be
			// recorded.
			flags.Set(t, "remote_execution.use_measured_task_sizes", true)
			flags.Set(t, "remote_execution.oom_resize_multiplier", oomResizeMultiplier)
			env, conn, _ := setupEnv(t)
			client := repb.NewExecutionClient(conn)
			ctx, err := env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(t.Context(), "US1")
			require.NoError(t, err)

			// Schedule an execution.
			cmd := &repb.Command{Arguments: []string{"some_memory_hungry_command"}}
			arn := uploadActionWithCommand(ctx, t, env, "" /*=instanceName*/, repb.DigestFunction_SHA256, &repb.Action{}, cmd)
			executionClient, err := client.Execute(ctx, &repb.ExecuteRequest{
				InstanceName:   arn.GetInstanceName(),
				ActionDigest:   arn.GetDigest(),
				DigestFunction: arn.GetDigestFunction(),
			})
			require.NoError(t, err)
			require.NoError(t, executionClient.CloseSend())
			op, err := executionClient.Recv()
			require.NoError(t, err)
			taskID := op.GetName()

			// Publish a COMPLETED operation reporting that the task failed with
			// the execution error, including the size the task was scheduled
			// with in the execution metadata.
			executorCtx := metadata.AppendToOutgoingContext(ctx, usageutil.ClientHeaderName, "executor")
			stream, err := client.PublishOperation(executorCtx)
			require.NoError(t, err)
			op, err = operation.Assemble(
				taskID,
				operation.Metadata(repb.ExecutionStage_COMPLETED, arn.GetDigest()),
				&repb.ExecuteResponse{
					Result: &repb.ActionResult{
						ExecutionMetadata: &repb.ExecutedActionMetadata{
							EstimatedTaskSize: &scpb.TaskSize{
								EstimatedMemoryBytes: scheduledMemoryBytes,
								EstimatedMilliCpu:    scheduledMilliCPU,
							},
						},
					},
					Status: gstatus.Convert(test.executionErr).Proto(),
				},
			)
			require.NoError(t, err)
			require.NoError(t, stream.Send(op))
			_, err = stream.CloseAndRecv()
			require.NoError(t, err)

			// Drain the /Execute stream so the test doesn't leak goroutines.
			for {
				_, err := executionClient.Recv()
				if err == io.EOF {
					break
				}
				require.NoError(t, err)
			}

			// Read back the task size that would be used to schedule the next
			// attempt of the same command.
			size := env.GetTaskSizer().Get(ctx, cmd, &platform.Properties{})
			if test.expectResize {
				// The new memory estimate should be the observed usage times the
				// resize multiplier, and the CPU estimate should carry over from
				// the scheduled size.
				require.NotNil(t, size, "expected a task size to be recorded")
				assert.Equal(t, int64(oomResizeMultiplier*observedMemoryBytes), size.GetEstimatedMemoryBytes())
				assert.Equal(t, int64(scheduledMilliCPU), size.GetEstimatedMilliCpu())
			} else {
				require.Nil(t, size, "no task size should be recorded")
			}
		})
	}
}

func TestMarkFailed(t *testing.T) {
	env, _, _ := setupEnv(t)
	ctx := context.Background()
	s := env.GetRemoteExecutionService()

	// Create Execution rows to be canceled
	testUUID, err := uuid.NewRandom()
	require.NoError(t, err)
	testInvocationID := testUUID.String()

	executionID := "test-instance-name/uploads/1797f326-0cd2-45d2-9ad4-f766fd81f2dc/blobs/1111111111111111111111111111111111111111111111111111111111111111/100"

	completeExecution := &tables.Execution{
		ExecutionID:  executionID,
		InvocationID: testInvocationID,
		Stage:        int64(repb.ExecutionStage_EXECUTING),
	}
	createExecution(ctx, t, env.GetDBHandle(), completeExecution)

	ex := &tables.Execution{}
	err = env.GetDBHandle().GORM(ctx, "select_for_test_mark_failed").Model(ex).Where("execution_id = ?", executionID).Take(ex).Error
	require.NoError(t, err)

	require.Equal(t, int64(repb.ExecutionStage_EXECUTING), ex.Stage)

	err = s.MarkExecutionFailed(ctx, executionID, status.InternalError("It didn't work"), nil /*=auxMeta*/)
	require.NoError(t, err)

	// Should exist in DB after marking failed
	ex = &tables.Execution{}
	err = env.GetDBHandle().GORM(ctx, "select_for_test_mark_failed").Model(ex).Where("execution_id = ?", executionID).Take(ex).Error
	require.NoError(t, err)
	assert.Equal(t, executionID, ex.ExecutionID)

	// ExecuteResponse should be cached after marking failed
	executeResponse, err := execution.GetCachedExecuteResponse(ctx, env.GetActionCacheClient(), executionID)
	require.NoError(t, err)
	assert.Equal(t, "It didn't work", executeResponse.GetStatus().GetMessage())

	err = s.MarkExecutionFailed(ctx, executionID, status.InternalError("It didn't work"), nil /*=auxMeta*/)
	require.NoError(t, err)

	require.Equal(t, int64(repb.ExecutionStage_COMPLETED), ex.Stage)

	err = s.MarkExecutionFailed(ctx, "uploads/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa/blobs/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/1", status.InternalError("It didn't work"), nil /*=auxMeta*/)
	require.True(t, status.IsNotFoundError(err), "error should be NotFoundError, but was %s", err)
}

func TestMarkFailed_RecordsSchedulingMetadata(t *testing.T) {
	for _, selfHosted := range []bool{true, false} {
		// When the scheduler fails an execution, it passes along what it
		// knows about the task. Other callers pass nothing.
		for _, failedByScheduler := range []bool{true, false} {
			t.Run(fmt.Sprintf("selfHosted=%t/failedByScheduler=%t", selfHosted, failedByScheduler), func(t *testing.T) {
				flags.Set(t, "app.enable_write_executions_to_olap_db", true)
				flags.Set(t, "remote_execution.write_execution_progress_state_to_redis", true)
				env, _, _ := setupEnv(t)
				ctx := context.Background()
				s := env.GetRemoteExecutionService()

				const iid = "10243d8a-a329-4f46-abfb-bfbceed12baa"
				ctx = withIncomingMetadata(t, ctx, &repb.RequestMetadata{ToolInvocationId: iid})
				ctx, err := env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(ctx, "US1")
				require.NoError(t, err)

				action := &repb.Action{
					Platform: &repb.Platform{Properties: []*repb.Platform_Property{
						{Name: "pool", Value: "test-pool"},
						{Name: "use-self-hosted-executors", Value: fmt.Sprint(selfHosted)},
					}},
				}
				arn := uploadAction(ctx, t, env, "" /*=instanceName*/, repb.DigestFunction_SHA256, action)

				ctx, err = prefix.AttachUserPrefixToContext(ctx, env.GetAuthenticator())
				require.NoError(t, err)
				taskID := arn.NewUploadString()
				err = s.Dispatch(ctx, &repb.ExecuteRequest{ActionDigest: arn.GetDigest()}, action, taskID)
				require.NoError(t, err)

				var auxMeta *espb.ExecutionAuxiliaryMetadata
				if failedByScheduler {
					scheduleReqs := env.GetSchedulerService().(*schedulerServerMock).getScheduleReqs()
					require.Len(t, scheduleReqs, 1)
					auxMeta = &espb.ExecutionAuxiliaryMetadata{
						AttemptNumber:      3,
						SchedulingMetadata: scheduleReqs[0].GetMetadata(),
					}
				}

				// Fail the execution without an executor ever having reported on it.
				err = s.MarkExecutionFailed(ctx, taskID, status.InternalError("It didn't work"), auxMeta)
				require.NoError(t, err)

				executions, err := env.GetExecutionCollector().GetExecutions(ctx, iid, 0, -1)
				require.NoError(t, err)
				require.Len(t, executions, 1)
				assert.Equal(t, int64(repb.ExecutionStage_COMPLETED), executions[0].GetStage())
				assert.Equal(t, selfHosted, executions[0].GetSelfHosted())
				assert.Equal(t, "test-pool", executions[0].GetEffectivePool())
				assert.Equal(t, auxMeta.GetAttemptNumber(), executions[0].GetAttemptNumber())
			})
		}
	}
}

// Once an execution has failed, an identical action should start a new
// execution instead of being merged into the failed one.
func TestMarkFailed_StopsActionMerging(t *testing.T) {
	env, conn, _ := setupEnv(t)
	ta := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1"))
	env.SetAuthenticator(ta)
	ctx, err := ta.WithAuthenticatedUser(t.Context(), "US1")
	require.NoError(t, err)
	arn := uploadAction(ctx, t, env, "" /*=instanceName*/, repb.DigestFunction_SHA256, &repb.Action{})
	ctx, err = prefix.AttachUserPrefixToContext(ctx, env.GetAuthenticator())
	require.NoError(t, err)

	client := repb.NewExecutionClient(conn)
	execute := func() string {
		stream, err := client.Execute(ctx, &repb.ExecuteRequest{
			InstanceName:   arn.GetInstanceName(),
			ActionDigest:   arn.GetDigest(),
			DigestFunction: arn.GetDigestFunction(),
		})
		require.NoError(t, err)
		op, err := stream.Recv()
		require.NoError(t, err)
		return op.GetName()
	}

	executionID := execute()
	require.Equal(t, executionID, execute(), "expected the action to be merged into the pending execution")

	err = env.GetRemoteExecutionService().MarkExecutionFailed(ctx, executionID, status.InternalError("It didn't work"), nil /*=auxMeta*/)
	require.NoError(t, err)

	require.NotEqual(t, executionID, execute(), "expected a new execution after the first one failed")
}

func TestDispatchFailure_MarksExecutionFailed(t *testing.T) {
	env, conn, _ := setupEnv(t)
	ctx := context.Background()

	ta := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1"))
	env.SetAuthenticator(ta)
	ctx, err := ta.WithAuthenticatedUser(ctx, "US1")
	require.NoError(t, err)

	env.SetSecretService(nil)

	const iid = "10243d8a-a329-4f46-abfb-bfbceed12baa"
	ctx = withIncomingMetadata(t, ctx, &repb.RequestMetadata{
		ToolDetails:      &repb.ToolDetails{ToolName: "bazel", ToolVersion: "6.3.0"},
		ToolInvocationId: iid,
	})

	action := &repb.Action{
		Platform: &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: "include-secrets", Value: "true"},
		}},
	}
	arn := uploadAction(ctx, t, env, "" /*=instanceName*/, repb.DigestFunction_SHA256, action)
	ad := arn.GetDigest()

	ctx, err = prefix.AttachUserPrefixToContext(ctx, env.GetAuthenticator())
	require.NoError(t, err)

	client := repb.NewExecutionClient(conn)
	stream, err := client.Execute(ctx, &repb.ExecuteRequest{
		InstanceName:   arn.GetInstanceName(),
		ActionDigest:   ad,
		DigestFunction: arn.GetDigestFunction(),
	})
	require.NoError(t, err)

	_, err = stream.Recv()
	require.Error(t, err)
	require.Contains(t, err.Error(), "Secrets requested but secret service not available")

	rows := getExecutions(t, env)
	require.Equal(t, 1, len(rows))
	require.Equal(t, int64(repb.ExecutionStage_COMPLETED), rows[0].Stage)

	executeResponse, err := execution.GetCachedExecuteResponse(ctx, env.GetActionCacheClient(), rows[0].ExecutionID)
	require.NoError(t, err)
	require.Contains(t, executeResponse.GetStatus().GetMessage(), "Secrets requested but secret service not available")
}

func TestExecute_LostTaskEndsWait(t *testing.T) {
	env, conn, _ := setupEnv(t)
	ta := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1"))
	env.SetAuthenticator(ta)
	ctx, err := ta.WithAuthenticatedUser(t.Context(), "US1")
	require.NoError(t, err)
	arn := uploadAction(ctx, t, env, "" /*=instanceName*/, repb.DigestFunction_SHA256, &repb.Action{})
	ctx, err = prefix.AttachUserPrefixToContext(ctx, env.GetAuthenticator())
	require.NoError(t, err)

	// Start an execution and wait for the server's initial update.
	client := repb.NewExecutionClient(conn)
	stream, err := client.Execute(ctx, &repb.ExecuteRequest{
		InstanceName:   arn.GetInstanceName(),
		ActionDigest:   arn.GetDigest(),
		DigestFunction: arn.GetDigestFunction(),
	})
	require.NoError(t, err)
	op, err := stream.Recv()
	require.NoError(t, err)
	require.False(t, op.GetDone())

	// Have the scheduler report the task lost without anyone publishing a
	// final update, as happens when the scheduler fails to publish the
	// failure of the task's last attempt. The server then ends the wait with
	// a completed operation carrying a NOT_FOUND error, which tells Bazel to
	// retry the execution instead of waiting forever.
	close(env.GetSchedulerService().(*schedulerServerMock).taskLost)
	op, err = stream.Recv()
	require.NoError(t, err)
	require.True(t, op.GetDone())
	rsp := operation.ExtractExecuteResponse(op)
	require.Equal(t, int32(codes.NotFound), rsp.GetStatus().GetCode(), "status: %v", rsp.GetStatus())
}

func TestExecute_APIKeyCapabilities(t *testing.T) {
	for _, tc := range []struct {
		name           string
		capabilities   []capability.Capability
		wantPermission bool
	}{
		{
			name:           "read-only key is rejected",
			wantPermission: false,
		},
		{
			name:           "CAS-only key is allowed",
			capabilities:   []capability.Capability{capability.Capability_CAS_WRITE},
			wantPermission: true,
		},
		{
			name:           "cache-write key is allowed",
			capabilities:   []capability.Capability{capability.Capability_CACHE_WRITE},
			wantPermission: true,
		},
		{
			name:           "org-admin key is allowed",
			capabilities:   []capability.Capability{capability.Capability_ORG_ADMIN},
			wantPermission: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, conn, _ := setupEnv(t)
			authenticator := env.GetAuthenticator().(*testauth.TestAuthenticator)
			authenticator.APIKeyProvider = func(ctx context.Context, apiKey string) (interfaces.UserInfo, error) {
				return apiKeyUser(apiKey, tc.capabilities...), nil
			}

			// Use a missing action to verify that authorized requests proceed to
			// the normal execution path without actually scheduling anything.
			actionDigest, err := digest.Compute(strings.NewReader("missing action"), repb.DigestFunction_SHA256)
			require.NoError(t, err)
			ctx := metadata.AppendToOutgoingContext(t.Context(), authutil.APIKeyHeader, "test-api-key")
			stream, err := repb.NewExecutionClient(conn).Execute(ctx, &repb.ExecuteRequest{
				ActionDigest:   actionDigest,
				DigestFunction: repb.DigestFunction_SHA256,
			})
			require.NoError(t, err)

			_, err = stream.Recv()
			require.Error(t, err)
			if tc.wantPermission {
				require.True(t, status.IsFailedPreconditionError(err), "expected missing-action error, got %s", err)
			} else {
				require.True(t, status.IsPermissionDeniedError(err), "expected permission denied, got %s", err)
			}
		})
	}
}

func TestExecute_RejectAnonymousExecutionsExperiment(t *testing.T) {
	for _, tc := range []struct {
		name          string
		experimentOn  bool
		authenticated bool
		wantRejected  bool
	}{
		{
			name:          "anonymous user is rejected when experiment is enabled",
			experimentOn:  true,
			authenticated: false,
			wantRejected:  true,
		},
		{
			name:          "anonymous user is allowed when experiment is disabled",
			experimentOn:  false,
			authenticated: false,
			wantRejected:  false,
		},
		{
			name:          "authenticated user is allowed when experiment is enabled",
			experimentOn:  true,
			authenticated: true,
			wantRejected:  false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, conn, _ := setupEnv(t)
			configureExperiments(t, env, map[string]bool{
				"remote_execution.reject_anonymous_executions": tc.experimentOn,
			})

			ctx := context.Background()
			if tc.authenticated {
				var err error
				ctx, err = env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(ctx, "US1")
				require.NoError(t, err)
			}

			// Use an action digest that does not exist in the CAS. Requests
			// that pass the anonymous-user check should fail later with
			// FAILED_PRECONDITION (missing blob) when fetching the action,
			// which proves that the check runs before the action is fetched
			// and only rejects anonymous users.
			ad, err := digest.Compute(strings.NewReader("nonexistent action"), repb.DigestFunction_SHA256)
			require.NoError(t, err)

			client := repb.NewExecutionClient(conn)
			stream, err := client.Execute(ctx, &repb.ExecuteRequest{
				ActionDigest:   ad,
				DigestFunction: repb.DigestFunction_SHA256,
			})
			require.NoError(t, err)

			_, err = stream.Recv()
			require.Error(t, err)
			if tc.wantRejected {
				require.True(t, status.IsPermissionDeniedError(err), "expected PERMISSION_DENIED, got %s", err)
				require.Contains(t, err.Error(), "Anonymous remote execution is no longer supported. Please create an account at https://buildbuddy.io")
			} else {
				require.True(t, status.IsFailedPreconditionError(err), "expected FAILED_PRECONDITION, got %s", err)
				require.Contains(t, err.Error(), "not found")
			}
		})
	}
}

func TestExecute_RejectAnonymousExecutionsExperiment_TargetsClientIP(t *testing.T) {
	// The test gRPC connection has no usable peer address, so supply the
	// client IP via a trusted X-Forwarded-For header instead.
	flags.Set(t, "auth.trust_xforwardedfor_header", true)

	const rejectedIP = "203.0.113.7"
	const allowedIP = "198.51.100.9"

	env, conn, _ := setupEnv(t)
	tmp := testfs.MakeTempDir(t)
	offlineFlagPath := testfs.WriteFile(t, tmp, "config.flagd.json", `
{
  "$schema": "https://flagd.dev/schema/v0/flags.json",
  "flags": {
    "remote_execution.reject_anonymous_executions": {
      "state": "ENABLED",
      "variants": {
        "true": true,
        "false": false
      },
      "defaultVariant": "false",
      "targeting": {
        "if": [
          {"==": [{"var": "client_ip"}, "`+rejectedIP+`"]},
          "true",
          "false"
        ]
      }
    }
  }
}
`)
	provider, err := flagd.NewProvider(flagd.WithInProcessResolver(), flagd.WithOfflineFilePath(offlineFlagPath))
	require.NoError(t, err)
	require.NoError(t, openfeature.SetProviderAndWait(provider))
	fp, err := experiments.NewFlagProvider("test")
	require.NoError(t, err)
	env.SetExperimentFlagProvider(fp)

	ad, err := digest.Compute(strings.NewReader("nonexistent action"), repb.DigestFunction_SHA256)
	require.NoError(t, err)
	client := repb.NewExecutionClient(conn)

	execute := func(clientIP string) error {
		ctx := metadata.AppendToOutgoingContext(context.Background(), "X-Forwarded-For", clientIP)
		stream, err := client.Execute(ctx, &repb.ExecuteRequest{
			ActionDigest:   ad,
			DigestFunction: repb.DigestFunction_SHA256,
		})
		require.NoError(t, err)
		_, err = stream.Recv()
		require.Error(t, err)
		return err
	}

	err = execute(rejectedIP)
	require.True(t, status.IsPermissionDeniedError(err), "expected PERMISSION_DENIED for targeted IP, got %s", err)

	// A different anonymous IP is not targeted and proceeds to the action
	// fetch, which fails because the action does not exist.
	err = execute(allowedIP)
	require.True(t, status.IsFailedPreconditionError(err), "expected FAILED_PRECONDITION for non-targeted IP, got %s", err)
}

func TestDispatch_RedisAvailabilityMonitoring_CleansUpChannelOnScheduleFailure(t *testing.T) {
	flags.Set(t, "remote_execution.enable_redis_availability_monitoring", true)
	env, _, redisHandle := setupEnv(t)
	scheduler := env.GetSchedulerService().(*schedulerServerMock)
	scheduler.scheduleErr = status.UnavailableError("scheduler unavailable")

	ctx := context.Background()
	const iid = "10243d8a-a329-4f46-abfb-bfbceed12baa"
	ctx = withIncomingMetadata(t, ctx, &repb.RequestMetadata{
		ToolDetails:      &repb.ToolDetails{ToolName: "bazel", ToolVersion: "6.3.0"},
		ToolInvocationId: iid,
	})
	ctx, err := env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(ctx, "US1")
	require.NoError(t, err)

	action := &repb.Action{}
	arn := uploadAction(ctx, t, env, "" /*=instanceName*/, repb.DigestFunction_SHA256, action)
	ad := arn.GetDigest()

	ctx, err = prefix.AttachUserPrefixToContext(ctx, env.GetAuthenticator())
	require.NoError(t, err)
	taskID := arn.NewUploadString()

	s := env.GetRemoteExecutionService()
	err = s.Dispatch(ctx, &repb.ExecuteRequest{ActionDigest: ad}, action, taskID)
	require.Error(t, err, "Dispatch should propagate the scheduler error")
	require.True(t, status.IsUnavailableError(err), "expected UNAVAILABLE error, got %s", err)

	// The monitored channel should be deleted on error.
	require.Equal(t, 0, redisHandle.KeyCount("monitoredPubSub/*"),
		"monitored pubsub channel should be deleted after scheduling failure")
}

func TestInvocationLink_EmptyInvocationID(t *testing.T) {
	flags.Set(t, "app.enable_write_executions_to_olap_db", true)
	env, conn, _ := setupEnv(t)
	client := repb.NewExecutionClient(conn)
	redis := testredis.Start(t)
	env.SetDefaultRedisClient(redis.Client())
	redis_execution_collector.Register(env)

	// Start an execution with an empty invocation ID.
	clientCtx := context.Background()
	instanceName := ""
	digestFunction := repb.DigestFunction_SHA256
	arn := uploadAction(clientCtx, t, env, instanceName, digestFunction, &repb.Action{})
	executionClient, err := client.Execute(clientCtx, &repb.ExecuteRequest{
		InstanceName:   arn.GetInstanceName(),
		ActionDigest:   arn.GetDigest(),
		DigestFunction: arn.GetDigestFunction(),
	})
	require.NoError(t, err)

	// Wait for the execution to be accepted by the server.
	rsp, err := executionClient.Recv()
	require.NoError(t, err)

	// No invocation links should be recorded.
	invocationLinks, err := env.GetExecutionCollector().GetExecutionInvocationLinks(clientCtx, rsp.GetName())
	require.NoError(t, err)
	require.Empty(t, invocationLinks)

	err = executionClient.CloseSend()
	require.NoError(t, err)
}

func uploadAction(ctx context.Context, t *testing.T, env *real_environment.RealEnv, instanceName string, df repb.DigestFunction_Value, action *repb.Action) *digest.CASResourceName {
	cmd := &repb.Command{
		Arguments:   []string{"test"},
		OutputFiles: []string{"bazel-out/k8-fastbuild/bin/some/test"},
	}
	cd, err := cachetools.UploadProto(ctx, env.GetByteStreamClient(), instanceName, df, cmd)
	require.NoError(t, err)
	action.CommandDigest = cd
	ad, err := cachetools.UploadProto(ctx, env.GetByteStreamClient(), instanceName, df, action)
	require.NoError(t, err)
	return digest.NewCASResourceName(ad, instanceName, df)
}

func uploadActionWithCommand(ctx context.Context, t *testing.T, env *real_environment.RealEnv, instanceName string, df repb.DigestFunction_Value, action *repb.Action, cmd *repb.Command) *digest.CASResourceName {
	cd, err := cachetools.UploadProto(ctx, env.GetByteStreamClient(), instanceName, df, cmd)
	require.NoError(t, err)
	action.CommandDigest = cd
	ad, err := cachetools.UploadProto(ctx, env.GetByteStreamClient(), instanceName, df, action)
	require.NoError(t, err)
	return digest.NewCASResourceName(ad, instanceName, df)
}

func withIncomingMetadata(t *testing.T, ctx context.Context, rmd *repb.RequestMetadata) context.Context {
	b, err := proto.Marshal(rmd)
	require.NoError(t, err)
	return metadata.NewIncomingContext(ctx, metadata.Pairs(bazel_request.RequestMetadataKey, string(b)))
}

func configureExperiments(t *testing.T, env *testenv.TestEnv, flags map[string]bool) {
	inMemoryFlags := make(map[string]memprovider.InMemoryFlag, len(flags))
	for name, enabled := range flags {
		inMemoryFlags[name] = memprovider.InMemoryFlag{
			State:          memprovider.Enabled,
			DefaultVariant: "default",
			Variants:       map[string]any{"default": enabled},
		}
	}
	testProvider := memprovider.NewInMemoryProvider(inMemoryFlags)
	require.NoError(t, openfeature.SetProviderAndWait(testProvider))
	fp, err := experiments.NewFlagProvider("test")
	require.NoError(t, err)
	env.SetExperimentFlagProvider(fp)
}

func makeAuxAny(t *testing.T, props []*repb.Platform_Property) *anypb.Any {
	auxMd := &espb.ExecutionAuxiliaryMetadata{
		PlatformOverrides: &repb.Platform{
			Properties: props,
		},
	}
	auxAny, err := anypb.New(auxMd)
	require.NoError(t, err)
	return auxAny
}

func TestRedactCachedExecuteResponse(t *testing.T) {
	for _, test := range []struct {
		name                      string
		response                  *repb.ExecuteResponse
		inputProperties           []*repb.Platform_Property
		expectedAuxiliaryMetadata []*anypb.Any
	}{
		{
			name:     "nil response",
			response: nil,
		},
		{
			name:     "no execution metadata",
			response: &repb.ExecuteResponse{},
		},
		{
			name: "no auxiliary metadata",
			response: &repb.ExecuteResponse{
				Result: &repb.ActionResult{
					ExecutionMetadata: &repb.ExecutedActionMetadata{},
				},
			},
		},
		{
			name: "redacts password property",
			inputProperties: []*repb.Platform_Property{
				{Name: "container-registry-password", Value: "secret123"},
			},
			expectedAuxiliaryMetadata: []*anypb.Any{
				makeAuxAny(t, []*repb.Platform_Property{
					{Name: "container-registry-password", Value: "<REDACTED>"},
				}),
			},
		},
		{
			name: "redacts username property",
			inputProperties: []*repb.Platform_Property{
				{Name: "container-registry-username", Value: "admin"},
			},
			expectedAuxiliaryMetadata: []*anypb.Any{
				makeAuxAny(t, []*repb.Platform_Property{
					{Name: "container-registry-username", Value: "<REDACTED>"},
				}),
			},
		},
		{
			name: "redacts env-overrides property",
			inputProperties: []*repb.Platform_Property{
				{Name: "env-overrides", Value: "SECRET_KEY=abc123"},
			},
			expectedAuxiliaryMetadata: []*anypb.Any{
				makeAuxAny(t, []*repb.Platform_Property{
					{Name: "env-overrides", Value: "<REDACTED>"},
				}),
			},
		},
		{
			name: "redacts secret-env-overrides property",
			inputProperties: []*repb.Platform_Property{
				{Name: "secret-env-overrides", Value: "SECRET_KEY=abc123"},
			},
			expectedAuxiliaryMetadata: []*anypb.Any{
				makeAuxAny(t, []*repb.Platform_Property{
					{Name: "secret-env-overrides", Value: "<REDACTED>"},
				}),
			},
		},
		{
			name: "case insensitive redaction",
			inputProperties: []*repb.Platform_Property{
				{Name: "PASSWORD", Value: "secret1"},
				{Name: "UserName", Value: "admin"},
				{Name: "ENV-OVERRIDES", Value: "KEY=val"},
			},
			expectedAuxiliaryMetadata: []*anypb.Any{
				makeAuxAny(t, []*repb.Platform_Property{
					{Name: "PASSWORD", Value: "<REDACTED>"},
					{Name: "UserName", Value: "<REDACTED>"},
					{Name: "ENV-OVERRIDES", Value: "<REDACTED>"},
				}),
			},
		},
		{
			name: "preserves non-sensitive properties",
			inputProperties: []*repb.Platform_Property{
				{Name: "pool", Value: "default"},
				{Name: "workload-isolation-type", Value: "firecracker"},
			},
			expectedAuxiliaryMetadata: []*anypb.Any{
				makeAuxAny(t, []*repb.Platform_Property{
					{Name: "pool", Value: "default"},
					{Name: "workload-isolation-type", Value: "firecracker"},
				}),
			},
		},
		{
			name: "mixed properties",
			inputProperties: []*repb.Platform_Property{
				{Name: "pool", Value: "default"},
				{Name: "container-registry-password", Value: "secret"},
				{Name: "container-registry-username", Value: "admin"},
				{Name: "workload-isolation-type", Value: "firecracker"},
			},
			expectedAuxiliaryMetadata: []*anypb.Any{
				makeAuxAny(t, []*repb.Platform_Property{
					{Name: "pool", Value: "default"},
					{Name: "container-registry-password", Value: "<REDACTED>"},
					{Name: "container-registry-username", Value: "<REDACTED>"},
					{Name: "workload-isolation-type", Value: "firecracker"},
				}),
			},
		},
		{
			name: "redacts multiple auxiliary metadata entries",
			response: &repb.ExecuteResponse{
				Result: &repb.ActionResult{
					ExecutionMetadata: &repb.ExecutedActionMetadata{
						AuxiliaryMetadata: []*anypb.Any{
							makeAuxAny(t, []*repb.Platform_Property{
								{Name: "container-registry-password", Value: "secret1"},
							}),
							makeAuxAny(t, []*repb.Platform_Property{
								{Name: "container-registry-password", Value: "secret2"},
							}),
						},
					},
				},
			},
			expectedAuxiliaryMetadata: []*anypb.Any{
				makeAuxAny(t, []*repb.Platform_Property{
					{Name: "container-registry-password", Value: "<REDACTED>"},
				}),
				makeAuxAny(t, []*repb.Platform_Property{
					{Name: "container-registry-password", Value: "<REDACTED>"},
				}),
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			var rsp *repb.ExecuteResponse

			if test.response != nil {
				rsp = test.response
			} else if test.inputProperties != nil {
				auxMd := &espb.ExecutionAuxiliaryMetadata{
					PlatformOverrides: &repb.Platform{
						Properties: test.inputProperties,
					},
				}
				auxAny, err := anypb.New(auxMd)
				require.NoError(t, err)
				rsp = &repb.ExecuteResponse{
					Result: &repb.ActionResult{
						ExecutionMetadata: &repb.ExecutedActionMetadata{
							AuxiliaryMetadata: []*anypb.Any{auxAny},
						},
					},
				}
			}

			execution_server.RedactCachedExecuteResponse(ctx, rsp)

			if test.expectedAuxiliaryMetadata != nil {
				require.Empty(t, cmp.Diff(
					test.expectedAuxiliaryMetadata,
					rsp.GetResult().GetExecutionMetadata().GetAuxiliaryMetadata(),
					protocmp.Transform(),
				))
			}
		})
	}
}

// fakeQuotaManager records usage and rejects requests once a configured limit
// is exceeded. Individual namespaces can also be marked exhausted up front.
type fakeQuotaManager struct {
	mu           sync.Mutex
	exhausted    map[string]bool
	recorded     map[string]int64
	allowForced  map[string]bool
	recordForced map[string]bool
	limits       map[string]int64
	calls        map[string]int
}

func newFakeQuotaManager(exhausted ...string) *fakeQuotaManager {
	qm := &fakeQuotaManager{
		exhausted:    map[string]bool{},
		recorded:     map[string]int64{},
		allowForced:  map[string]bool{},
		recordForced: map[string]bool{},
		limits:       map[string]int64{},
		calls:        map[string]int{},
	}
	for _, ns := range exhausted {
		qm.exhausted[ns] = true
	}
	return qm
}

func (qm *fakeQuotaManager) Allow(ctx context.Context, namespace string, quantity int64, force bool) error {
	qm.mu.Lock()
	defer qm.mu.Unlock()
	qm.allowForced[namespace] = force
	if qm.exhausted[namespace] {
		return status.ResourceExhaustedErrorf("quota exceeded for %q", namespace)
	}
	return nil
}

func (qm *fakeQuotaManager) RecordUsage(ctx context.Context, namespace string, quantity int64, force bool) (bool, error) {
	qm.mu.Lock()
	defer qm.mu.Unlock()
	qm.recordForced[namespace] = force
	qm.recorded[namespace] += quantity
	qm.calls[namespace]++
	if limit, ok := qm.limits[namespace]; ok && qm.recorded[namespace] > limit {
		qm.exhausted[namespace] = true
	}
	return !qm.exhausted[namespace], nil
}

func (qm *fakeQuotaManager) ReloadBucketsAndNotify(ctx context.Context) error {
	return nil
}

func (qm *fakeQuotaManager) Recorded(namespace string) int64 {
	qm.mu.Lock()
	defer qm.mu.Unlock()
	return qm.recorded[namespace]
}

func (qm *fakeQuotaManager) Forced(namespace string) (allow, record bool) {
	qm.mu.Lock()
	defer qm.mu.Unlock()
	return qm.allowForced[namespace], qm.recordForced[namespace]
}

func (qm *fakeQuotaManager) RecordCount(namespace string) int {
	qm.mu.Lock()
	defer qm.mu.Unlock()
	return qm.calls[namespace]
}

var (
	localSnapshotQuotaKey   = quota.GetSKUKey(sku.RemoteExecutionExecuteLocalSnapshotSavedBytes)
	remoteSnapshotQuotaKey  = quota.GetSKUKey(sku.RemoteExecutionExecuteRemoteSnapshotSavedBytes)
	workflowComputeQuotaKey = quota.RemoteRunnerComputeNamespace
)

func TestExecute_ComputeQuota(t *testing.T) {
	const quotaNanos = int64(10 * time.Second)
	cpuQuotaKey := quota.GetSKUKey(sku.RemoteExecutionExecuteWorkerCPUNanos)
	for _, tc := range []struct {
		name                 string
		isRemoteRunner       bool
		secondIsRemoteRunner bool
		executionDuration    time.Duration
		pauseDuration        time.Duration
		cpuNanos             int64
		props                map[string]string
		firstSelfHosted      bool
		secondSelfHosted     bool
		wantComputeNanos     int64
		wantCPUNanos         int64
		wantSecondRejected   bool
	}{
		{
			name: "runner execution fits but pause exceeds quota", isRemoteRunner: true, secondIsRemoteRunner: true,
			executionDuration: 4 * time.Second, pauseDuration: 2 * time.Second,
			wantComputeNanos: int64(12 * time.Second), wantSecondRejected: true,
		},
		{
			name: "runner execution alone exceeds quota", isRemoteRunner: true, secondIsRemoteRunner: true,
			executionDuration: 6 * time.Second,
			wantComputeNanos:  int64(12 * time.Second), wantSecondRejected: true,
		},
		{
			name: "execution and pause stay within quota", isRemoteRunner: true, secondIsRemoteRunner: true,
			executionDuration: 2 * time.Second, pauseDuration: 2 * time.Second,
			wantComputeNanos: int64(8 * time.Second),
		},
		{
			name: "execution and pause exactly reach quota", isRemoteRunner: true, secondIsRemoteRunner: true,
			executionDuration: 3 * time.Second, pauseDuration: 2 * time.Second,
			wantComputeNanos: int64(10 * time.Second),
		},
		{
			name: "memory determines compute units", isRemoteRunner: true, secondIsRemoteRunner: true,
			executionDuration: 2 * time.Second, pauseDuration: time.Second,
			props:            map[string]string{"EstimatedMemory": "10GiB"},
			wantComputeNanos: int64(12 * time.Second), wantSecondRejected: true,
		},
		{
			name: "CPU request determines compute units", isRemoteRunner: true, secondIsRemoteRunner: true,
			executionDuration: 2 * time.Second, pauseDuration: time.Second,
			props:            map[string]string{"EstimatedCPU": "4"},
			wantComputeNanos: int64(12 * time.Second), wantSecondRejected: true,
		},
		{
			name: "self hosted usage does not exhaust quota", isRemoteRunner: true, secondIsRemoteRunner: true,
			executionDuration: 6 * time.Second, pauseDuration: 2 * time.Second,
			firstSelfHosted:    true,
			wantSecondRejected: false,
		},
		{
			name: "self hosted runner allowed after hosted quota exhausted", isRemoteRunner: true, secondIsRemoteRunner: true,
			executionDuration: 6 * time.Second, pauseDuration: 2 * time.Second,
			secondSelfHosted: true, wantComputeNanos: int64(16 * time.Second),
			wantSecondRejected: false,
		},
		{
			name:                 "RBE CPU usage exceeds quota",
			isRemoteRunner:       false,
			secondIsRemoteRunner: false,
			executionDuration:    6 * time.Second, cpuNanos: int64(12 * time.Second),
			wantCPUNanos:       int64(12 * time.Second),
			wantSecondRejected: true,
		},
		{
			name:                 "RBE quota uses CPU time without pause",
			isRemoteRunner:       false,
			secondIsRemoteRunner: false,
			executionDuration:    6 * time.Second, pauseDuration: 10 * time.Second, cpuNanos: int64(8 * time.Second),
			wantCPUNanos: int64(8 * time.Second),
		},
		{
			name:                 "RBE allowed after runner compute quota exhausted",
			isRemoteRunner:       true,
			secondIsRemoteRunner: false,
			executionDuration:    6 * time.Second, wantComputeNanos: int64(12 * time.Second),
			wantSecondRejected: false,
		},
		{
			name:                 "runner allowed after RBE CPU quota exhausted",
			isRemoteRunner:       false,
			secondIsRemoteRunner: true,
			executionDuration:    6 * time.Second, cpuNanos: int64(12 * time.Second), wantCPUNanos: int64(12 * time.Second),
			wantSecondRejected: false,
		},
		{
			name: "runner uses fixed compute rather than actual CPU time", isRemoteRunner: true, secondIsRemoteRunner: true,
			executionDuration: 2 * time.Second, pauseDuration: 2 * time.Second, cpuNanos: int64(20 * time.Second),
			wantComputeNanos: int64(8 * time.Second),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags.Set(t, "app.enable_write_executions_to_olap_db", true)
			flags.Set(t, "remote_execution.write_execution_progress_state_to_redis", true)
			env, conn, _ := setupEnv(t)
			configureExperiments(t, env, map[string]bool{"remote_execution.flush_executions_after_cleanup": true})
			qm := newFakeQuotaManager()
			qm.limits[workflowComputeQuotaKey] = quotaNanos
			qm.limits[cpuQuotaKey] = quotaNanos
			env.SetQuotaManager(qm)
			client := repb.NewExecutionClient(conn)
			ctx, err := env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(t.Context(), "US1")
			require.NoError(t, err)

			for run := range 2 {
				isRemoteRunner, selfHosted := tc.isRemoteRunner, tc.firstSelfHosted
				if run == 1 {
					isRemoteRunner = tc.secondIsRemoteRunner
					selfHosted = tc.secondSelfHosted
				}
				invocationID := uuid.NewString()
				clientCtx, err := bazel_request.WithRequestMetadata(ctx, &repb.RequestMetadata{
					ToolInvocationId: invocationID,
				})
				require.NoError(t, err)
				props := &repb.Platform{Properties: []*repb.Platform_Property{
					{Name: "EstimatedComputeUnits", Value: "2"},
					{Name: "workload-isolation-type", Value: "firecracker"},
					{Name: "pool", Value: "test-pool"},
				}}
				for name, value := range tc.props {
					platform.SetValue(props, name, value)
				}
				if selfHosted {
					platform.SetValue(props, platform.UseSelfHostedExecutorsPropertyName, "true")
				}
				command := "run"
				if isRemoteRunner {
					command = "./" + platform.CIRunnerExecutableBaseName
				}
				arn := uploadActionWithCommand(clientCtx, t, env, "", repb.DigestFunction_SHA256,
					&repb.Action{DoNotCache: true, Platform: props},
					&repb.Command{Arguments: []string{command, invocationID}})
				execStream, err := client.Execute(clientCtx, &repb.ExecuteRequest{
					ActionDigest: arn.GetDigest(), DigestFunction: arn.GetDigestFunction(), SkipCacheLookup: true,
				})
				require.NoError(t, err)
				require.NoError(t, execStream.CloseSend())
				op, err := execStream.Recv()
				if run == 1 && tc.wantSecondRejected {
					require.True(t, status.IsResourceExhaustedError(err), "expected the second execution to be rejected: %v", err)
					require.Len(t, env.GetSchedulerService().(*schedulerServerMock).scheduleReqs, 1)
					failed, err := env.GetExecutionCollector().GetExecutions(ctx, invocationID, 0, -1)
					require.NoError(t, err)
					require.Len(t, failed, 1, "quota errors must be recorded for the invocation UI")
					assert.Equal(t, int64(repb.ExecutionStage_COMPLETED), failed[0].GetStage())
					assert.Equal(t, int32(codes.ResourceExhausted), failed[0].GetStatusCode())
					assert.Contains(t, failed[0].GetStatusMessage(), "quota exceeded")
					assert.Equal(t, tc.wantComputeNanos, qm.Recorded(workflowComputeQuotaKey))
					assert.Equal(t, tc.wantCPUNanos, qm.Recorded(cpuQuotaKey))
					continue
				}
				require.NoError(t, err, "execution %d should be accepted", run+1)
				taskID := op.GetName()
				executorGroupID := sharedPoolGroupID
				if selfHosted {
					executorGroupID = selfHostedPoolGroupID
				}
				aux, err := anypb.New(&espb.ExecutionAuxiliaryMetadata{
					IsolationType:      "firecracker",
					SchedulingMetadata: &scpb.SchedulingMetadata{ExecutorGroupId: executorGroupID, Pool: "test-pool"},
				})
				require.NoError(t, err)
				start := time.Unix(100, 0)
				completed, err := operation.Assemble(taskID, operation.Metadata(repb.ExecutionStage_COMPLETED, arn.GetDigest()), &repb.ExecuteResponse{
					Result: &repb.ActionResult{ExecutionMetadata: &repb.ExecutedActionMetadata{
						WorkerStartTimestamp: tspb.New(start), WorkerCompletedTimestamp: tspb.New(start.Add(tc.executionDuration)),
						AuxiliaryMetadata: []*anypb.Any{aux}, UsageStats: &repb.UsageStats{CpuNanos: tc.cpuNanos},
					}},
				})
				require.NoError(t, err)
				executorCtx := metadata.AppendToOutgoingContext(clientCtx, usageutil.ClientHeaderName, "executor")
				publishStream, err := client.PublishOperation(executorCtx)
				require.NoError(t, err)
				require.NoError(t, publishStream.Send(completed))
				pauseStats, err := anypb.New(&espb.PostCompletionStats{PauseDurationUsec: tc.pauseDuration.Microseconds()})
				require.NoError(t, err)
				paused, err := operation.Assemble(taskID, operation.Metadata(repb.ExecutionStage_COMPLETED, arn.GetDigest()), &repb.ExecuteResponse{
					Result: &repb.ActionResult{ExecutionMetadata: &repb.ExecutedActionMetadata{AuxiliaryMetadata: []*anypb.Any{pauseStats}}},
				})
				require.NoError(t, err)
				require.NoError(t, publishStream.Send(paused))
				_, err = publishStream.CloseAndRecv()
				require.NoError(t, err)
				for {
					result, err := execStream.Recv()
					if err == io.EOF {
						break
					}
					require.NoError(t, err, "an accepted execution must finish even if it exceeds quota")
					if operation.ExtractStage(result) == repb.ExecutionStage_COMPLETED {
						assert.Zero(t, operation.ExtractExecuteResponse(result).GetStatus().GetCode())
					}
				}
				if run == 0 {
					assert.Equal(t, tc.wantComputeNanos, qm.Recorded(workflowComputeQuotaKey))
					assert.Equal(t, tc.wantCPUNanos, qm.Recorded(cpuQuotaKey))
					if tc.wantComputeNanos > 0 {
						assert.Equal(t, 1, qm.RecordCount(workflowComputeQuotaKey), "execution and pause must be charged in one call")
					}
				}
			}
		})
	}
}

func TestDispatch_SnapshotSaveQuotaOverridesUserProperties(t *testing.T) {
	for _, tc := range []struct {
		name       string
		exhausted  []string
		wantLocal  string
		wantRemote string
	}{
		{name: "within quota", wantLocal: "false", wantRemote: "false"},
		{name: "local exhausted", exhausted: []string{localSnapshotQuotaKey}, wantLocal: "true", wantRemote: "false"},
		{name: "remote exhausted", exhausted: []string{remoteSnapshotQuotaKey}, wantLocal: "false", wantRemote: "true"},
		{name: "both exhausted", exhausted: []string{localSnapshotQuotaKey, remoteSnapshotQuotaKey}, wantLocal: "true", wantRemote: "true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, _, _ := setupEnv(t)
			env.SetQuotaManager(newFakeQuotaManager(tc.exhausted...))

			// The user tries to opt back into snapshot saves via both the
			// action platform and remote header overrides.
			ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(
				platform.OverrideHeader, platform.SkipLocalSnapshotSavePropertyName+"=false",
				platform.OverrideHeader, platform.SkipRemoteSnapshotSavePropertyName+"=false",
			))
			ctx, err := env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(ctx, "US1")
			require.NoError(t, err)
			action := &repb.Action{Platform: &repb.Platform{Properties: []*repb.Platform_Property{
				{Name: platform.SkipLocalSnapshotSavePropertyName, Value: "false"},
				{Name: platform.SkipRemoteSnapshotSavePropertyName, Value: "false"},
			}}}
			arn := uploadAction(ctx, t, env, "", repb.DigestFunction_SHA256, action)
			ctx, err = prefix.AttachUserPrefixToContext(ctx, env.GetAuthenticator())
			require.NoError(t, err)
			err = env.GetRemoteExecutionService().Dispatch(ctx, &repb.ExecuteRequest{ActionDigest: arn.GetDigest()}, action, "12345678")
			require.NoError(t, err)

			sched := env.GetSchedulerService().(*schedulerServerMock)
			require.Len(t, sched.scheduleReqs, 1)
			task := &repb.ExecutionTask{}
			require.NoError(t, proto.Unmarshal(sched.scheduleReqs[0].SerializedTask, task))
			// FindEffectiveValue is what the executor uses to decide.
			assert.Equal(t, tc.wantLocal, platform.FindEffectiveValue(task, platform.SkipLocalSnapshotSavePropertyName))
			assert.Equal(t, tc.wantRemote, platform.FindEffectiveValue(task, platform.SkipRemoteSnapshotSavePropertyName))
		})
	}
}

func TestPublishOperation_RecordsSnapshotSaveQuotaUsage(t *testing.T) {
	flags.Set(t, "remote_execution.enable_workflows_quota", true)
	const savedBytes = 12345
	for _, tc := range []struct {
		name                    string
		stats                   *espb.FirecrackerPostExecStats
		wantLocalBytesRecorded  int64
		wantRemoteBytesRecorded int64
		args                    []string
		reconnect               bool
		wantForce               bool
	}{
		{
			name:                    "non CI runner",
			stats:                   &espb.FirecrackerPostExecStats{SnapshotSavedLocally: true, SnapshotSavedRemotely: true, SnapshotSavedBytes: savedBytes},
			wantLocalBytesRecorded:  savedBytes,
			wantRemoteBytesRecorded: savedBytes,
			wantForce:               false,
		},
		{
			name:                   "CI runner local only",
			args:                   []string{"./buildbuddy_ci_runner"},
			stats:                  &espb.FirecrackerPostExecStats{SnapshotSavedLocally: true, SnapshotSavedBytes: savedBytes},
			wantLocalBytesRecorded: savedBytes,
			wantForce:              true,
		},
		{
			name:                    "CI runner local and remote",
			args:                    []string{"./buildbuddy_ci_runner"},
			stats:                   &espb.FirecrackerPostExecStats{SnapshotSavedLocally: true, SnapshotSavedRemotely: true, SnapshotSavedBytes: savedBytes},
			wantLocalBytesRecorded:  savedBytes,
			wantRemoteBytesRecorded: savedBytes,
			wantForce:               true,
		},
		{
			name:      "CI runner no save",
			args:      []string{"./buildbuddy_ci_runner"},
			stats:     &espb.FirecrackerPostExecStats{SnapshotSavedBytes: savedBytes},
			wantForce: true,
		},
		{
			name:                   "quota not recorded on reconnected publish stream",
			args:                   []string{"./buildbuddy_ci_runner"},
			reconnect:              true,
			stats:                  &espb.FirecrackerPostExecStats{SnapshotSavedLocally: true, SnapshotSavedRemotely: true, SnapshotSavedBytes: savedBytes},
			wantLocalBytesRecorded: savedBytes, wantRemoteBytesRecorded: savedBytes, wantForce: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, conn, _ := setupEnv(t)
			qm := newFakeQuotaManager()
			env.SetQuotaManager(qm)
			client := repb.NewExecutionClient(conn)
			ctx, err := env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(context.Background(), "US1")
			require.NoError(t, err)

			args := tc.args
			if args == nil {
				args = []string{"test"}
			}
			arn := uploadActionWithCommand(ctx, t, env, "", repb.DigestFunction_SHA256, &repb.Action{}, &repb.Command{Arguments: args})
			executionClient, err := client.Execute(ctx, &repb.ExecuteRequest{
				ActionDigest:   arn.GetDigest(),
				DigestFunction: arn.GetDigestFunction(),
			})
			require.NoError(t, err)
			require.NoError(t, executionClient.CloseSend())
			op, err := executionClient.Recv()
			require.NoError(t, err)
			taskID := op.GetName()

			executorCtx := metadata.AppendToOutgoingContext(ctx, usageutil.ClientHeaderName, "executor")
			stream, err := client.PublishOperation(executorCtx)
			require.NoError(t, err)

			// First COMPLETED: the execution result, without snapshot stats.
			start := time.Unix(100, 0)
			firstOp, err := operation.Assemble(taskID, operation.Metadata(repb.ExecutionStage_COMPLETED, arn.GetDigest()), &repb.ExecuteResponse{
				Result: &repb.ActionResult{ExecutionMetadata: &repb.ExecutedActionMetadata{
					WorkerStartTimestamp:     tspb.New(start),
					WorkerCompletedTimestamp: tspb.New(start.Add(time.Second)),
				}},
			})
			require.NoError(t, err)
			require.NoError(t, stream.Send(firstOp))
			if tc.reconnect {
				_, err := stream.CloseAndRecv()
				require.NoError(t, err)
				stream, err = client.PublishOperation(executorCtx)
				require.NoError(t, err)
			}

			// Second COMPLETED: sent after the snapshot is saved.
			statsAny, err := anypb.New(&espb.PostCompletionStats{FirecrackerPostExecStats: tc.stats})
			require.NoError(t, err)
			secondOp, err := operation.Assemble(taskID, operation.Metadata(repb.ExecutionStage_COMPLETED, arn.GetDigest()), &repb.ExecuteResponse{
				Result: &repb.ActionResult{ExecutionMetadata: &repb.ExecutedActionMetadata{
					AuxiliaryMetadata: []*anypb.Any{statsAny},
				}},
			})
			require.NoError(t, err)
			require.NoError(t, stream.Send(secondOp))
			_, err = stream.CloseAndRecv()
			require.NoError(t, err)

			for {
				_, err := executionClient.Recv()
				if err == io.EOF {
					break
				}
				require.NoError(t, err)
			}

			assert.Equal(t, tc.wantLocalBytesRecorded, qm.Recorded(localSnapshotQuotaKey))
			assert.Equal(t, tc.wantRemoteBytesRecorded, qm.Recorded(remoteSnapshotQuotaKey))

			allowForced, recordForced := qm.Forced(localSnapshotQuotaKey)
			assert.Equal(t, tc.wantForce, allowForced)
			// Snapshot usage is recorded by the second COMPLETED. Reconnecting
			// loses the command, so workflow quota is not forced in that case.
			// No usage is recorded (and so nothing is forced) if nothing was saved.
			assert.Equal(t, tc.wantForce && !tc.reconnect && tc.wantLocalBytesRecorded > 0, recordForced)
		})
	}
}

func TestTeeExecution_IsolatedFromActionCacheSizerAndUsage(t *testing.T) {
	for _, flushAfterCleanup := range []bool{false, true} {
		name := "FlushOnComplete"
		if flushAfterCleanup {
			name = "FlushAfterCleanup"
		}
		t.Run(name, func(t *testing.T) {
			const (
				originalInstanceName = "prod-instance"
				teePrefix            = "tee-prefix-"
				teeSuffix            = "lab"
				teeInstanceName      = teePrefix + teeSuffix
				teePool              = "isolation-lab"
			)
			flags.Set(t, "remote_execution.tee_instance_name_prefix", teePrefix)
			flags.Set(t, "remote_execution.use_measured_task_sizes", true)
			flags.Set(t, "app.enable_write_executions_to_olap_db", true)
			flags.Set(t, "remote_execution.write_execution_progress_state_to_redis", true)

			env, conn, _ := setupEnv(t)
			sched := env.GetSchedulerService().(*schedulerServerMock)
			sched.emptyDefaultPool = true
			qm := newFakeQuotaManager()
			env.SetQuotaManager(qm)
			olapDB := &fakeOLAPDBHandle{}
			env.SetOLAPDBHandle(olapDB)

			testProvider := memprovider.NewInMemoryProvider(map[string]memprovider.InMemoryFlag{
				"remote_execution.task_teeing": {
					State:          memprovider.Enabled,
					DefaultVariant: "lab",
					Variants: map[string]any{
						"lab": map[string]any{
							"rate":          100.0,
							"pool":          teePool,
							"instance-name": teeSuffix,
						},
					},
				},
				"remote_execution.flush_executions_after_cleanup": {
					State:          memprovider.Enabled,
					DefaultVariant: "default",
					Variants:       map[string]any{"default": flushAfterCleanup},
				},
			})
			require.NoError(t, openfeature.SetProviderAndWait(testProvider))
			fp, err := experiments.NewFlagProvider("test")
			require.NoError(t, err)
			env.SetExperimentFlagProvider(fp)

			client := repb.NewExecutionClient(conn)
			ctx, err := env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(t.Context(), "US1")
			require.NoError(t, err)
			invocationID := uuid.NewString()
			clientCtx, err := bazel_request.WithRequestMetadata(ctx, &repb.RequestMetadata{
				ToolInvocationId: invocationID,
				TargetId:         "//some:target",
				ActionMnemonic:   "TestRunner",
			})
			require.NoError(t, err)

			cmd := &repb.Command{Arguments: []string{"echo", "hello"}}
			arn := uploadActionWithCommand(clientCtx, t, env, originalInstanceName, repb.DigestFunction_SHA256, &repb.Action{}, cmd)

			execCtx, cancelExec := context.WithCancel(clientCtx)
			defer cancelExec()
			executionClient, err := client.Execute(execCtx, &repb.ExecuteRequest{
				InstanceName:   originalInstanceName,
				ActionDigest:   arn.GetDigest(),
				DigestFunction: arn.GetDigestFunction(),
			})
			require.NoError(t, err)
			require.NoError(t, executionClient.CloseSend())
			_, err = executionClient.Recv()
			require.NoError(t, err)

			// Wait for the background teeExecution goroutine to schedule the teed task.
			var teedReq *scpb.ScheduleTaskRequest
			require.Eventually(t, func() bool {
				reqs := sched.getScheduleReqs()
				if len(reqs) < 2 {
					return false
				}
				teedReq = reqs[1]
				return true
			}, 5*time.Second, 10*time.Millisecond)

			assert.Equal(t, teePool, teedReq.GetMetadata().GetPool())
			teedTaskID := teedReq.GetTaskId()
			teedRN, err := digest.ParseUploadResourceName(teedTaskID)
			require.NoError(t, err)
			assert.Equal(t, teeInstanceName, teedRN.GetInstanceName())

			var teedTask repb.ExecutionTask
			require.NoError(t, proto.Unmarshal(teedReq.GetSerializedTask(), &teedTask))
			assert.Equal(t, teeInstanceName, teedTask.GetExecuteRequest().GetInstanceName())

			// Publish completion (including post-completion snapshot stats) for the teed task.
			executorCtx := metadata.AppendToOutgoingContext(clientCtx, usageutil.ClientHeaderName, "executor")
			stream, err := client.PublishOperation(executorCtx)
			require.NoError(t, err)

			start := time.Unix(100, 0)
			auxAny, err := anypb.New(&espb.ExecutionAuxiliaryMetadata{
				PlatformOverrides: teedTask.GetPlatformOverrides(),
				SchedulingMetadata: &scpb.SchedulingMetadata{
					ExecutorGroupId: sharedPoolGroupID,
					Pool:            teePool,
				},
			})
			require.NoError(t, err)
			completedOp, err := operation.Assemble(teedTaskID, operation.Metadata(repb.ExecutionStage_COMPLETED, arn.GetDigest()), &repb.ExecuteResponse{
				Result: &repb.ActionResult{
					ExecutionMetadata: &repb.ExecutedActionMetadata{
						QueuedTimestamp:          tspb.New(start),
						WorkerStartTimestamp:     tspb.New(start.Add(time.Second)),
						WorkerCompletedTimestamp: tspb.New(start.Add(6 * time.Second)),
						UsageStats: &repb.UsageStats{
							PeakMemoryBytes: 512_000_000,
							CpuNanos:        5_000_000_000,
						},
						AuxiliaryMetadata: []*anypb.Any{auxAny},
					},
				},
			})
			require.NoError(t, err)
			require.NoError(t, stream.Send(completedOp))

			statsAny, err := anypb.New(&espb.PostCompletionStats{
				FirecrackerPostExecStats: &espb.FirecrackerPostExecStats{
					SnapshotSavedLocally:  true,
					SnapshotSavedRemotely: true,
					SnapshotSavedBytes:    12345,
				},
			})
			require.NoError(t, err)
			postExecOp, err := operation.Assemble(teedTaskID, operation.Metadata(repb.ExecutionStage_COMPLETED, arn.GetDigest()), &repb.ExecuteResponse{
				Result: &repb.ActionResult{
					ExecutionMetadata: &repb.ExecutedActionMetadata{
						AuxiliaryMetadata: []*anypb.Any{statsAny},
					},
				},
			})
			require.NoError(t, err)
			require.NoError(t, stream.Send(postExecOp))
			_, err = stream.CloseAndRecv()
			require.NoError(t, err)

			// Cancel the original Execute stream before assertions so it doesn't linger.
			cancelExec()
			for {
				if _, err := executionClient.Recv(); err != nil {
					break
				}
			}

			// The teed result must populate the tee AC, not the real AC.
			cacheCtx, err := prefix.AttachUserPrefixToContext(ctx, env.GetAuthenticator())
			require.NoError(t, err)
			realAC := digest.NewACResourceName(arn.GetDigest(), originalInstanceName, arn.GetDigestFunction())
			realCached, err := env.GetCache().Contains(cacheCtx, realAC.ToProto())
			require.NoError(t, err)
			assert.False(t, realCached, "teed execution must not populate the original action cache")

			teeAC := digest.NewACResourceName(arn.GetDigest(), teeInstanceName, arn.GetDigestFunction())
			teeCached, err := env.GetCache().Contains(cacheCtx, teeAC.ToProto())
			require.NoError(t, err)
			assert.True(t, teeCached, "teed execution should populate the tee action cache")

			// Task sizer must not be updated by teed work.
			assert.Nil(t, env.GetTaskSizer().Get(cacheCtx, cmd, &platform.Properties{}), "teed execution must not update task sizer")

			// Execution usage and quota must not be recorded for teed work.
			ut := env.GetUsageTracker().(*testusage.Tracker)
			for _, u := range ut.Totals() {
				assert.Zero(t, u.Counts.LinuxExecutionDurationUsec, "teed execution must not record execution duration usage")
				assert.Zero(t, u.Counts.SelfHostedLinuxExecutionDurationUsec, "teed execution must not record self-hosted execution duration usage")
				assert.Zero(t, u.Counts.CPUNanos, "teed execution must not record CPU usage")
			}
			for _, u := range ut.OLAPTotals() {
				for _, execSKU := range []sku.SKU{
					sku.RemoteExecutionExecuteWorkerCPUNanos,
					sku.RemoteExecutionExecuteWorkerDurationNanos,
					sku.RemoteExecutionExecuteWorkerMemoryGBNanos,
					sku.RemoteExecutionExecuteFixedComputeNanos,
					sku.RemoteExecutionExecuteFlexibleComputeNanos,
					sku.RemoteExecutionExecuteLocalSnapshotSavedBytes,
					sku.RemoteExecutionExecuteRemoteSnapshotSavedBytes,
				} {
					assert.Zero(t, u.Counts[execSKU], "teed execution must not record OLAP SKU %s", execSKU)
				}
			}
			assert.Zero(t, qm.Recorded(quota.GetSKUKey(sku.RemoteExecutionExecuteWorkerCPUNanos)))
			assert.Zero(t, qm.Recorded(localSnapshotQuotaKey))
			assert.Zero(t, qm.Recorded(remoteSnapshotQuotaKey))

			// Redis in-progress state should still be cleaned up.
			_, err = env.GetExecutionCollector().GetInProgressExecution(ctx, teedTaskID)
			assert.True(t, status.IsNotFoundError(err), "teed execution in-progress state should be cleaned up from redis, got err: %v", err)

			// Teed execution should be flushed to ClickHouse under the shared
			// executor group ID so it is not visible to customer queries.
			flushed := olapDB.FlushedExecutions()
			require.Len(t, flushed, 1)
			assert.Equal(t, sharedPoolGroupID, flushed[0].GetGroupId())
			assert.Empty(t, flushed[0].GetUserId())
			assert.Equal(t, teedTaskID, flushed[0].GetExecutionId())
			assert.Equal(t, teePool, flushed[0].GetEffectivePool())
			assert.Equal(t, strings.ReplaceAll(invocationID, "-", ""), flushed[0].GetInvocationUuid())
			if flushAfterCleanup {
				assert.True(t, flushed[0].GetSnapshotSavedLocally())
				assert.Equal(t, int64(12345), flushed[0].GetSnapshotSavedBytes())
			}
		})
	}
}

func TestPublishOperation_RBECacheWrite(t *testing.T) {
	newKeyUser := func(id, groupID string, caps ...capability.Capability) *testauth.TestUser {
		u := testauth.User("", groupID)
		u.APIKeyID = id
		u.APIKeyOwnerGroupID = groupID
		u.Capabilities = caps
		u.GroupMemberships[0].Capabilities = caps
		return u
	}
	users := map[string]interfaces.UserInfo{
		"rbe-key":          apiKeyUser("AK_RBE", capability.Capability_CAS_WRITE, capability.Capability_RBE_CACHE_WRITE),
		"rbe-and-exec-key": apiKeyUser("AK_RBE_EXEC", capability.Capability_CAS_WRITE, capability.Capability_RBE_CACHE_WRITE, capability.Capability_REGISTER_EXECUTOR),
		"cas-key":          apiKeyUser("AK_CAS", capability.Capability_CAS_WRITE),
		"exec-key":         apiKeyUser("AK_EXEC", capability.Capability_CACHE_WRITE, capability.Capability_REGISTER_EXECUTOR),
		"shared-exec-key":  newKeyUser("AK_SHARED_EXEC", sharedPoolGroupID, capability.Capability_CACHE_WRITE, capability.Capability_REGISTER_EXECUTOR),
		"other-exec-key":   newKeyUser("AK_OTHER_EXEC", "GR2", capability.Capability_CACHE_WRITE, capability.Capability_REGISTER_EXECUTOR),
		"non-exec-key":     apiKeyUser("AK_NON_EXEC", capability.Capability_CACHE_WRITE),
	}

	for _, tc := range []struct {
		name            string
		taskKey         string
		executorAPIKeys []string
		wantCached      bool
	}{
		{name: "RBE-only key with org executor key caches AC entry", taskKey: "rbe-key", executorAPIKeys: []string{"exec-key"}, wantCached: true},
		{name: "RBE-only key with shared executor key caches AC entry", taskKey: "rbe-key", executorAPIKeys: []string{"shared-exec-key"}, wantCached: true},
		{name: "RBE-only key with other org executor key does not cache AC entry", taskKey: "rbe-key", executorAPIKeys: []string{"other-exec-key"}, wantCached: false},
		{name: "RBE-only key with non-executor key does not cache AC entry", taskKey: "rbe-key", executorAPIKeys: []string{"non-exec-key"}, wantCached: false},
		{name: "RBE-only key without executor key does not cache AC entry", taskKey: "rbe-key", wantCached: false},
		{name: "RBE-only key with multiple executor headers does not cache AC entry", taskKey: "rbe-key", executorAPIKeys: []string{"bogus-key", "exec-key"}, wantCached: false},
		{name: "RBE+REGISTER_EXECUTOR key with invalid executor header does not cache AC entry", taskKey: "rbe-and-exec-key", executorAPIKeys: []string{"invalid-key"}, wantCached: false},
		{name: "CAS-only key with org executor key does not cache AC entry", taskKey: "cas-key", executorAPIKeys: []string{"exec-key"}, wantCached: false},
		{name: "CAS-only key with shared executor key does not cache AC entry", taskKey: "cas-key", executorAPIKeys: []string{"shared-exec-key"}, wantCached: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, conn, _ := setupEnv(t)
			env.SetAuthenticator(testauth.NewTestAuthenticator(t, users))
			client := repb.NewExecutionClient(conn)

			taskCtx, err := env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(context.Background(), tc.taskKey)
			require.NoError(t, err)

			arn := uploadActionWithCommand(taskCtx, t, env, "", repb.DigestFunction_SHA256, &repb.Action{}, &repb.Command{Arguments: []string{"test"}})
			execStream, err := client.Execute(taskCtx, &repb.ExecuteRequest{
				ActionDigest:   arn.GetDigest(),
				DigestFunction: arn.GetDigestFunction(),
			})
			require.NoError(t, err)
			require.NoError(t, execStream.CloseSend())
			op, err := execStream.Recv()
			require.NoError(t, err)
			taskID := op.GetName()

			publishCtx := taskCtx
			for _, key := range tc.executorAPIKeys {
				publishCtx = metadata.AppendToOutgoingContext(publishCtx, authutil.ExecutorAPIKeyHeader, key)
			}
			pubStream, err := client.PublishOperation(publishCtx)
			require.NoError(t, err)
			completedOp, err := operation.Assemble(taskID, operation.Metadata(repb.ExecutionStage_COMPLETED, arn.GetDigest()), &repb.ExecuteResponse{
				Result: &repb.ActionResult{ExitCode: 0},
			})
			require.NoError(t, err)
			require.NoError(t, pubStream.Send(completedOp))
			_, err = pubStream.CloseAndRecv()
			require.NoError(t, err)

			for {
				_, err := execStream.Recv()
				if err == io.EOF {
					break
				}
				require.NoError(t, err)
			}

			acRN := digest.NewACResourceName(arn.GetDigest(), arn.GetInstanceName(), arn.GetDigestFunction())
			_, err = cachetools.GetActionResult(taskCtx, env.GetActionCacheClient(), acRN)
			if tc.wantCached {
				require.NoError(t, err)
				_, err = execution.GetCachedExecuteResponse(taskCtx, env.GetActionCacheClient(), taskID)
				require.NoError(t, err)
			} else {
				require.True(t, status.IsNotFoundError(err), "expected NotFoundError, got: %v", err)
				_, err = execution.GetCachedExecuteResponse(taskCtx, env.GetActionCacheClient(), taskID)
				require.True(t, status.IsNotFoundError(err), "expected no cached execute response, got: %v", err)
			}
		})
	}

	t.Run("direct ActionCache write with RBE-only key is dropped even with executor header", func(t *testing.T) {
		env, _, _ := setupEnv(t)
		env.SetAuthenticator(testauth.NewTestAuthenticator(t, users))

		taskCtx, err := env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(context.Background(), "rbe-key")
		require.NoError(t, err)

		arn := uploadActionWithCommand(taskCtx, t, env, "", repb.DigestFunction_SHA256, &repb.Action{}, &repb.Command{Arguments: []string{"test"}})
		acRN := digest.NewACResourceName(arn.GetDigest(), arn.GetInstanceName(), arn.GetDigestFunction())

		directCtx := metadata.AppendToOutgoingContext(taskCtx, authutil.ExecutorAPIKeyHeader, "exec-key")
		require.NoError(t, cachetools.UploadActionResult(directCtx, env.GetActionCacheClient(), acRN, &repb.ActionResult{ExitCode: 0}))

		_, err = cachetools.GetActionResult(taskCtx, env.GetActionCacheClient(), acRN)
		require.True(t, status.IsNotFoundError(err), "expected NotFoundError, got: %v", err)
	})

	t.Run("restricted keys allow pool routing platform header overrides", func(t *testing.T) {
		env, conn, _ := setupEnv(t)
		env.SetAuthenticator(testauth.NewTestAuthenticator(t, users))
		client := repb.NewExecutionClient(conn)

		for _, tc := range []struct {
			name       string
			taskKey    string
			headers    []string
			doNotCache bool
			wantDenied bool
		}{
			{
				name:    "RBE-only key allows any values using prefixed headers",
				taskKey: "rbe-key",
				headers: []string{
					platform.DeprecatedOverrideHeaderPrefix + platform.UseSelfHostedExecutorsPropertyName, "any-value",
					platform.DeprecatedOverrideHeaderPrefix + "Pool", "any-pool",
				},
			},
			{
				name:    "RBE-only key allows value-format headers",
				taskKey: "rbe-key",
				headers: []string{
					platform.OverrideHeader, platform.UseSelfHostedExecutorsPropertyName + "=true",
					platform.OverrideHeader, "Pool=selfhosted-pr",
				},
			},
			{
				name:    "CAS-only key allows pool routing overrides",
				taskKey: "cas-key",
				headers: []string{
					platform.DeprecatedOverrideHeaderPrefix + platform.UseSelfHostedExecutorsPropertyName, "any-value",
					platform.DeprecatedOverrideHeaderPrefix + "Pool", "any-pool",
				},
			},
			{
				name:       "RBE-only key rejects other overrides",
				taskKey:    "rbe-key",
				headers:    []string{platform.OverrideHeader, "container-image=docker://evil"},
				wantDenied: true,
			},
			{
				name:    "RBE-only key rejects other overrides alongside allowed overrides",
				taskKey: "rbe-key",
				headers: []string{
					platform.OverrideHeader, "Pool=selfhosted-pr",
					platform.OverrideHeader, "container-image=docker://evil",
				},
				wantDenied: true,
			},
			{
				name:       "RBE-only key allows other overrides for uncacheable actions",
				taskKey:    "rbe-key",
				headers:    []string{platform.OverrideHeader, "container-image=docker://evil"},
				doNotCache: true,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				taskCtx, err := env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(context.Background(), tc.taskKey)
				require.NoError(t, err)
				action := &repb.Action{DoNotCache: tc.doNotCache}
				command := &repb.Command{Arguments: []string{"test", tc.name}}
				arn := uploadActionWithCommand(taskCtx, t, env, "", repb.DigestFunction_SHA256, action, command)
				overrideCtx := metadata.AppendToOutgoingContext(taskCtx, tc.headers...)
				execStream, err := client.Execute(overrideCtx, &repb.ExecuteRequest{
					ActionDigest:   arn.GetDigest(),
					DigestFunction: arn.GetDigestFunction(),
				})
				require.NoError(t, err)
				require.NoError(t, execStream.CloseSend())
				_, err = execStream.Recv()
				if tc.wantDenied {
					require.True(t, status.IsPermissionDeniedError(err), "expected PermissionDeniedError, got: %v", err)
				} else {
					require.NoError(t, err)
				}
			})
		}
	})
}

func TestExecute_SharedStatePlatformProperties(t *testing.T) {
	prop := func(name, value string) *repb.Platform_Property {
		return &repb.Platform_Property{Name: name, Value: value}
	}
	rbeOnly := []capability.Capability{capability.Capability_CAS_WRITE, capability.Capability_RBE_CACHE_WRITE}
	casOnly := []capability.Capability{capability.Capability_CAS_WRITE}
	for _, testCase := range []struct {
		name                string
		capabilities        []capability.Capability
		unrestricted        bool
		restrictCASOnlyKeys bool
		platform            []*repb.Platform_Property
		doNotCache          bool
		headerOverrides     []string
		wantErr             string
	}{
		{
			name:         "recycle-runner with read-write key is scheduled",
			capabilities: []capability.Capability{capability.Capability_CACHE_WRITE},
			platform:     []*repb.Platform_Property{prop("recycle-runner", "true")},
			wantErr:      "",
		},
		{
			name:                "recycle-runner with read-write key is permitted when CAS-only keys are restricted",
			capabilities:        []capability.Capability{capability.Capability_CACHE_WRITE},
			restrictCASOnlyKeys: true,
			platform:            []*repb.Platform_Property{prop("recycle-runner", "true")},
			wantErr:             "",
		},
		{
			name:         "recycle-runner with CAS-only key is scheduled",
			capabilities: casOnly,
			platform:     []*repb.Platform_Property{prop("recycle-runner", "true")},
			wantErr:      "",
		},
		{
			name:                "recycle-runner with restricted CAS-only key is rejected",
			capabilities:        casOnly,
			restrictCASOnlyKeys: true,
			platform:            []*repb.Platform_Property{prop("recycle-runner", "true")},
			wantErr:             "runner recycling and persistent workers are not permitted",
		},
		{
			name:                "persistent-volumes with restricted CAS-only key is rejected",
			capabilities:        casOnly,
			restrictCASOnlyKeys: true,
			platform:            []*repb.Platform_Property{prop("persistent-volumes", "cache:/cache")},
			wantErr:             `"persistent-volumes" platform property is not permitted`,
		},
		{
			name:         "recycle-runner with RBE-only key is rejected",
			capabilities: rbeOnly,
			platform:     []*repb.Platform_Property{prop("recycle-runner", "true")},
			wantErr:      "runner recycling and persistent workers are not permitted",
		},
		{
			name:         "recycle-runner with unrestricted RBE-only key is scheduled",
			capabilities: rbeOnly,
			unrestricted: true,
			platform:     []*repb.Platform_Property{prop("recycle-runner", "true")},
			wantErr:      "",
		},
		{
			name:         "dockerReuse with RBE-only key is rejected",
			capabilities: rbeOnly,
			platform:     []*repb.Platform_Property{prop("dockerReuse", "true")},
			wantErr:      "runner recycling and persistent workers are not permitted",
		},
		{
			name:         "persistent worker with RBE-only key is rejected",
			capabilities: rbeOnly,
			platform:     []*repb.Platform_Property{prop("persistentWorkerKey", "abc123")},
			wantErr:      "runner recycling and persistent workers are not permitted",
		},
		{
			name:         "recycle-runner on uncacheable action with RBE-only key is rejected",
			capabilities: rbeOnly,
			platform:     []*repb.Platform_Property{prop("recycle-runner", "true")},
			doNotCache:   true,
			wantErr:      "runner recycling and persistent workers are not permitted",
		},
		{
			name:            "recycle-runner header on uncacheable action with RBE-only key is rejected",
			capabilities:    rbeOnly,
			doNotCache:      true,
			headerOverrides: []string{"recycle-runner=true"},
			wantErr:         "runner recycling and persistent workers are not permitted",
		},
		{
			name:         "snapshot-key-override with RBE-only key is rejected",
			capabilities: rbeOnly,
			platform:     []*repb.Platform_Property{prop("snapshot-key-override", `{"snapshotId":"abc123"}`)},
			wantErr:      `"snapshot-key-override" platform property is not permitted`,
		},
		{
			name:         "persistent-volumes with RBE-only key is rejected",
			capabilities: rbeOnly,
			platform:     []*repb.Platform_Property{prop("persistent-volumes", "cache:/cache")},
			wantErr:      `"persistent-volumes" platform property is not permitted`,
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			if testCase.unrestricted {
				flags.Set(t, "remote_execution.restrict_rbe_only_keys", false)
			}
			flags.Set(t, "remote_execution.restrict_cas_only_keys", testCase.restrictCASOnlyKeys)
			env, conn, _ := setupEnv(t)
			env.SetAuthenticator(testauth.NewTestAuthenticator(t, map[string]interfaces.UserInfo{
				"key": apiKeyUser("AK1", testCase.capabilities...),
			}))
			ctx, err := env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(t.Context(), "key")
			require.NoError(t, err)
			action := &repb.Action{
				Platform:   &repb.Platform{Properties: testCase.platform},
				DoNotCache: testCase.doNotCache,
			}
			arn := uploadActionWithCommand(ctx, t, env, "", repb.DigestFunction_SHA256, action, &repb.Command{Arguments: []string{"test"}})
			for _, override := range testCase.headerOverrides {
				ctx = metadata.AppendToOutgoingContext(ctx, platform.OverrideHeader, override)
			}

			stream, err := repb.NewExecutionClient(conn).Execute(ctx, &repb.ExecuteRequest{
				ActionDigest:   arn.GetDigest(),
				DigestFunction: arn.GetDigestFunction(),
			})
			require.NoError(t, err)
			_, err = stream.Recv()

			scheduleReqs := env.GetSchedulerService().(*schedulerServerMock).getScheduleReqs()
			if testCase.wantErr != "" {
				require.True(t, status.IsPermissionDeniedError(err), "expected PermissionDenied, got: %v", err)
				require.Contains(t, err.Error(), testCase.wantErr)
				require.Empty(t, scheduleReqs)
				return
			}
			require.NoError(t, err)
			require.Len(t, scheduleReqs, 1)
			task := &repb.ExecutionTask{}
			err = proto.Unmarshal(scheduleReqs[0].GetSerializedTask(), task)
			require.NoError(t, err)
			recycling := platform.IsRecyclingEnabled(task)
			require.True(t, recycling)
		})
	}
}
