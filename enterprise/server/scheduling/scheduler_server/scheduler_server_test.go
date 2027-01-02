package scheduler_server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Masterminds/semver/v3"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/backends/redis_execution_collector"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/experiments"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/action_merger"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/execution_server"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/operation"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/tasksize"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/enterprise_testauth"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/enterprise_testenv"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/testredis"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/ci_runner_env"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/ci_runner_util"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/cachetools"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testauth"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testcache"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testkeys"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testleak"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/claims"
	"github.com/buildbuddy-io/buildbuddy/server/util/expflag"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/platform"
	"github.com/buildbuddy-io/buildbuddy/server/util/prefix"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/buildbuddy-io/buildbuddy/server/util/upgrade"
	"github.com/go-redis/redis/v8"
	"github.com/golang-jwt/jwt/v4"
	"github.com/google/go-cmp/cmp"
	"github.com/google/uuid"
	"github.com/jonboulle/clockwork"
	"github.com/open-feature/go-sdk/openfeature"
	"github.com/open-feature/go-sdk/openfeature/memprovider"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/durationpb"

	ctxpb "github.com/buildbuddy-io/buildbuddy/proto/context"
	expb "github.com/buildbuddy-io/buildbuddy/proto/experiments"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	scpb "github.com/buildbuddy-io/buildbuddy/proto/scheduler"
	uppb "github.com/buildbuddy-io/buildbuddy/proto/upgrade"
)

const (
	defaultOS   = "linux"
	defaultArch = "amd64"
)

type fakeTaskRouter struct {
	preferredExecutors []string
}

func (f *fakeTaskRouter) RankNodes(ctx context.Context, action *repb.Action, cmd *repb.Command, remoteInstanceName string, nodes []interfaces.ExecutionNode) ([]interfaces.ExecutionNode, int) {
	isPreferred := func(node interfaces.ExecutionNode) bool {
		return slices.Contains(f.preferredExecutors, node.GetExecutorId())
	}

	// Return the preferred nodes first, then non-preferred nodes, both sections
	// sorted deterministically by executor ID.
	rankedNodes := slices.Clone(nodes)
	sort.Slice(rankedNodes, func(i, j int) bool {
		if pi, pj := isPreferred(rankedNodes[i]), isPreferred(rankedNodes[j]); pi != pj {
			return pi
		}
		return rankedNodes[i].GetExecutorId() < rankedNodes[j].GetExecutorId()
	})
	preferredCount := 0
	for _, node := range rankedNodes {
		if isPreferred(node) {
			preferredCount++
		}
	}
	return rankedNodes, preferredCount
}

func (f *fakeTaskRouter) MarkSucceeded(ctx context.Context, action *repb.Action, cmd *repb.Command, remoteInstanceName, executorInstanceID string) {
}

func (f *fakeTaskRouter) MarkFailed(ctx context.Context, action *repb.Action, cmd *repb.Command, remoteInstanceName, executorInstanceID string) {
}

type fakeGitHubAppService struct {
	interfaces.GitHubAppService
	app *fakeGitHubApp
}

func (s *fakeGitHubAppService) GetGitHubAppForAuthenticatedUser(ctx context.Context) (interfaces.GitHubApp, error) {
	return s.app, nil
}

type fakeGitHubApp struct {
	interfaces.GitHubApp
	token string
	err   error
}

func (a *fakeGitHubApp) GetRepositoryInstallationToken(ctx context.Context, groupID, repoURL string) (string, error) {
	if a.err != nil {
		return "", a.err
	}
	return a.token, nil
}

type schedulerOpts struct {
	options            Options
	userOwnedEnabled   bool
	groupOwnedEnabled  bool
	preferredExecutors []string
	clientIdentity     bool
}

func getEnv(t *testing.T, opts *schedulerOpts, user string) (*testenv.TestEnv, context.Context) {
	testleak.Check(t)
	redisTarget := testredis.Start(t).Target
	env := enterprise_testenv.GetCustomTestEnv(t, &enterprise_testenv.Options{
		RedisTarget: redisTarget,
	})
	if opts.options.Clock != nil {
		env.SetClock(opts.options.Clock)
	}
	if opts.clientIdentity {
		enterprise_testenv.AddClientIdentity(t, env, interfaces.ClientIdentityApp)
	}

	testUsers := make(map[string]interfaces.UserInfo, 0)
	testUsers["user1"] = &testauth.TestUser{UserID: "user1", GroupID: "group1", UseGroupOwnedExecutors: opts.groupOwnedEnabled}
	testUsers["user2"] = &testauth.TestUser{UserID: "user2", GroupID: "group2", UseGroupOwnedExecutors: opts.groupOwnedEnabled}

	ta := testauth.NewTestAuthenticator(t, testUsers)
	env.SetAuthenticator(ta)

	flags.Set(t, "remote_execution.default_pool_name", "defaultPoolName")
	flags.Set(t, "remote_execution.shared_executor_pool_group_id", "sharedGroupID")

	err := tasksize.Register(env)
	require.NoError(t, err)
	err = redis_execution_collector.Register(env)
	require.NoError(t, err)

	// Like GracefulStop in production, wait for handlers to return when the
	// server stops, including any work they do on the way out.
	server, runFunc, lis := testenv.RegisterLocalGRPCServer(t, env, grpc.WaitForHandlers(true))
	testcache.Setup(t, env, lis)

	err = execution_server.Register(env)
	require.NoError(t, err)
	env.SetTaskRouter(&fakeTaskRouter{opts.preferredExecutors})
	s, err := NewSchedulerServerWithOptions(env, &opts.options)
	require.NoError(t, err)
	env.SetSchedulerService(s)

	scpb.RegisterSchedulerServer(server, env.GetSchedulerService())
	repb.RegisterExecutionServer(server, env.GetRemoteExecutionService())
	go runFunc()

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	clientConn, err := testenv.LocalGRPCConn(t, ctx, lis)
	require.NoError(t, err)
	t.Cleanup(func() { clientConn.Close() })
	sc := scpb.NewSchedulerClient(clientConn)
	env.SetSchedulerClient(sc)
	env.SetRemoteExecutionClient(repb.NewExecutionClient(clientConn))

	s.enableUserOwnedExecutors = opts.userOwnedEnabled

	if user != "" {
		authenticatedCtx, err := ta.WithAuthenticatedUser(context.Background(), user)
		require.NoError(t, err)
		ctx = authenticatedCtx
	}
	return env, ctx
}

// newTestFlagProvider returns a flag provider that serves the given flags.
func newTestFlagProvider(t *testing.T, flags map[string]memprovider.InMemoryFlag) *experiments.FlagProvider {
	require.NoError(t, openfeature.SetProviderAndWait(memprovider.NewInMemoryProvider(flags)))
	t.Cleanup(func() {
		require.NoError(t, openfeature.SetProviderAndWait(openfeature.NoopProvider{}))
	})
	fp, err := experiments.NewFlagProvider("test")
	require.NoError(t, err)
	return fp
}

// targeted returns an evaluator that serves the variant returned by pick, or
// the flag's default variant if pick returns "".
func targeted(pick func(ctx openfeature.FlattenedContext) string) memprovider.ContextEvaluator {
	eval := func(flag memprovider.InMemoryFlag, ctx openfeature.FlattenedContext) (any, openfeature.ProviderResolutionDetail) {
		variant, reason := flag.DefaultVariant, openfeature.DefaultReason
		if v := pick(ctx); v != "" {
			variant, reason = v, openfeature.TargetingMatchReason
		}
		return flag.Variants[variant], openfeature.ProviderResolutionDetail{Variant: variant, Reason: reason}
	}
	return &eval
}

func getScheduleServer(t *testing.T, userOwnedEnabled, groupOwnedEnabled bool, user string) (*SchedulerServer, context.Context) {
	env, ctx := getEnv(t, &schedulerOpts{userOwnedEnabled: userOwnedEnabled, groupOwnedEnabled: groupOwnedEnabled}, user)
	return env.GetSchedulerService().(*SchedulerServer), ctx
}

func TestSchedulerServerGetPoolInfoUserOwnedDisabled(t *testing.T) {
	s, ctx := getScheduleServer(t, false, false, "")
	p, err := s.GetPoolInfo(ctx, "linux", "amd64", "" /*=pool*/, "" /*=originalPool*/, "" /*=workflowID*/, platform.PoolTypeDefault)
	require.NoError(t, err)
	require.Equal(t, "", p.GroupID)
	require.Equal(t, "defaultPoolName", p.Name)
}

func TestSchedulerServerGetPoolInfoNoAuth(t *testing.T) {
	s, ctx := getScheduleServer(t, true, false, "")
	p, err := s.GetPoolInfo(ctx, "linux", "amd64", "" /*=pool*/, "" /*=originalPool*/, "" /*=workflowID*/, platform.PoolTypeDefault)
	require.NoError(t, err)
	require.Equal(t, "sharedGroupID", p.GroupID)
	require.Equal(t, "defaultPoolName", p.Name)
}

func TestSchedulerServerGetPoolInfoWithOS(t *testing.T) {
	s, ctx := getScheduleServer(t, true, false, "user1")
	s.forceUserOwnedDarwinExecutors = false
	p, err := s.GetPoolInfo(ctx, "linux", "amd64", "" /*=pool*/, "" /*=originalPool*/, "" /*=workflowID*/, platform.PoolTypeDefault)
	require.NoError(t, err)
	require.Equal(t, "sharedGroupID", p.GroupID)
	require.Equal(t, "defaultPoolName", p.Name)

	p, err = s.GetPoolInfo(ctx, "darwin", "arm64", "" /*=pool*/, "" /*=originalPool*/, "" /*=workflowID*/, platform.PoolTypeDefault)
	require.NoError(t, err)
	require.Equal(t, "sharedGroupID", p.GroupID)
	require.Equal(t, "defaultPoolName", p.Name)

	s.forceUserOwnedDarwinExecutors = true
	p, err = s.GetPoolInfo(ctx, "linux", "amd64", "" /*=pool*/, "" /*=originalPool*/, "" /*=workflowID*/, platform.PoolTypeDefault)
	require.NoError(t, err)
	require.Equal(t, "sharedGroupID", p.GroupID)
	require.Equal(t, "defaultPoolName", p.Name)

	p, err = s.GetPoolInfo(ctx, "darwin", "arm64", "" /*=pool*/, "" /*=originalPool*/, "" /*=workflowID*/, platform.PoolTypeDefault)
	require.NoError(t, err)
	require.Equal(t, "group1", p.GroupID)
	require.Equal(t, "", p.Name)
}

func TestSchedulerServerGetPoolInfoWithRequestedPoolWithAuth(t *testing.T) {
	s, ctx := getScheduleServer(t, true, true, "user1")
	s.forceUserOwnedDarwinExecutors = false
	p, err := s.GetPoolInfo(ctx, "linux", "amd64", "my-pool", "" /*=originalPool*/, "" /*=workflowID*/, platform.PoolTypeDefault)
	require.NoError(t, err)
	require.Equal(t, "group1", p.GroupID)
	require.Equal(t, "my-pool", p.Name)
}

func TestSchedulerServerGetPoolInfoWithRequestedPoolWithNoAuth(t *testing.T) {
	s, ctx := getScheduleServer(t, true, false, "")
	s.forceUserOwnedDarwinExecutors = false
	p, err := s.GetPoolInfo(ctx, "linux", "amd64", "my-pool", "" /*=originalPool*/, "" /*=workflowID*/, platform.PoolTypeDefault)
	require.NoError(t, err)
	require.Equal(t, "sharedGroupID", p.GroupID)
	require.Equal(t, "my-pool", p.Name)
}

func TestSchedulerServerGetPoolInfoDarwin(t *testing.T) {
	s, ctx := getScheduleServer(t, true, false, "")
	p, err := s.GetPoolInfo(ctx, "linux", "amd64", "" /*=pool*/, "" /*=originalPool*/, "" /*=workflowID*/, platform.PoolTypeDefault)
	require.NoError(t, err)
	require.Equal(t, "sharedGroupID", p.GroupID)
	require.Equal(t, "defaultPoolName", p.Name)
}

func TestSchedulerServerGetPoolInfoDarwinNoAuth(t *testing.T) {
	s, ctx := getScheduleServer(t, true, false, "")
	s.forceUserOwnedDarwinExecutors = true
	_, err := s.GetPoolInfo(ctx, "darwin", "arm64", "" /*=pool*/, "" /*=originalPool*/, "" /*=workflowID*/, platform.PoolTypeDefault)
	require.Error(t, err)
}

func TestSchedulerServerGetPoolInfoSelfHostedNoAuth(t *testing.T) {
	s, ctx := getScheduleServer(t, true, false, "")
	_, err := s.GetPoolInfo(ctx, "linux", "amd64", "" /*=pool*/, "" /*=originalPool*/, "" /*=workflowID*/, platform.PoolTypeSelfHosted)
	require.Error(t, err)
}

func TestSchedulerServerGetPoolInfoSelfHosted(t *testing.T) {
	s, ctx := getScheduleServer(t, true, false, "user1")
	p, err := s.GetPoolInfo(ctx, "linux", "amd64", "" /*=pool*/, "" /*=originalPool*/, "" /*=workflowID*/, platform.PoolTypeSelfHosted)
	require.NoError(t, err)
	require.Equal(t, "group1", p.GroupID)
	require.Equal(t, "", p.Name)

	// Linux workflows should respect useSelfHosted bool.
	p, err = s.GetPoolInfo(ctx, "linux", "amd64", "workflows", "" /*=originalPool*/, "WF1234" /*=workflowID*/, platform.PoolTypeDefault)
	require.NoError(t, err)
	require.Equal(t, "sharedGroupID", p.GroupID)
	require.Equal(t, "workflows", p.Name)

	p, err = s.GetPoolInfo(ctx, "linux", "amd64", "workflows", "" /*=originalPool*/, "WF1234" /*=workflowID*/, platform.PoolTypeSelfHosted)
	require.NoError(t, err)
	require.Equal(t, "group1", p.GroupID)
	require.Equal(t, "workflows", p.Name)
}

func TestSchedulerServerGetPoolInfoSelfHostedByDefault(t *testing.T) {
	s, ctx := getScheduleServer(t, true, true, "user1")
	p, err := s.GetPoolInfo(ctx, "linux", "amd64", "", "" /*=originalPool*/, "" /*=workflowID*/, platform.PoolTypeDefault)
	require.NoError(t, err)
	require.Equal(t, "group1", p.GroupID)
	require.Equal(t, "", p.Name)

	p, err = s.GetPoolInfo(ctx, "linux", "amd64", "", "" /*=originalPool*/, "" /*=workflowID*/, platform.PoolTypeSelfHosted)
	require.NoError(t, err)
	require.Equal(t, "group1", p.GroupID)
	require.Equal(t, "", p.Name)

	// Explicitly set use-self-hosted-executors=false
	p, err = s.GetPoolInfo(ctx, "linux", "amd64", "" /*=pool*/, "" /*=originalPool*/, "" /*=workflowID*/, platform.PoolTypeShared)
	require.NoError(t, err)
	require.Equal(t, "sharedGroupID", p.GroupID)
	require.Equal(t, "defaultPoolName", p.Name)

	// Linux workflows should respect useSelfHosted bool.
	p, err = s.GetPoolInfo(ctx, "linux", "amd64", "workflows", "" /*=originalPool*/, "WF1234" /*=workflowID*/, platform.PoolTypeDefault)
	require.NoError(t, err)
	require.Equal(t, "sharedGroupID", p.GroupID)
	require.Equal(t, "workflows", p.Name)

	p, err = s.GetPoolInfo(ctx, "linux", "amd64", "workflows", "" /*=originalPool*/, "WF1234" /*=workflowID*/, platform.PoolTypeSelfHosted)
	require.NoError(t, err)
	require.Equal(t, "group1", p.GroupID)
	require.Equal(t, "workflows", p.Name)
}

func TestSchedulerServerGetPoolInfoWithPoolOverride(t *testing.T) {
	overridePool := "experimental-linux-amd64-pool"
	fp := newTestFlagProvider(t, map[string]memprovider.InMemoryFlag{
		"remote_execution.pool_override": {
			State:          memprovider.Enabled,
			DefaultVariant: "default",
			Variants: map[string]any{
				"experimentalPool": map[string]any{"pool": overridePool},
				"default":          map[string]any{},
			},
			ContextEvaluator: targeted(func(ctx openfeature.FlattenedContext) string {
				if ctx["os"] == "linux" && ctx["arch"] == "amd64" {
					return "experimentalPool"
				}
				return ""
			}),
		},
	})

	env, ctx := getEnv(t, &schedulerOpts{userOwnedEnabled: true}, "user1")
	env.SetExperimentFlagProvider(fp)
	s := env.GetSchedulerService()

	p, err := s.GetPoolInfo(ctx, "linux", "arm64", "" /*=pool*/, "" /*=originalPool*/, "" /*=workflowID*/, platform.PoolTypeDefault)
	require.NoError(t, err)
	require.Equal(t, &interfaces.PoolInfo{
		GroupID:  "sharedGroupID",
		Name:     "defaultPoolName",
		IsShared: true,
	}, p)

	p, err = s.GetPoolInfo(ctx, "darwin", "amd64", "" /*=pool*/, "" /*=originalPool*/, "" /*=workflowID*/, platform.PoolTypeDefault)
	require.NoError(t, err)
	require.Equal(t, &interfaces.PoolInfo{
		GroupID:  "sharedGroupID",
		Name:     "defaultPoolName",
		IsShared: true,
	}, p)

	p, err = s.GetPoolInfo(ctx, "linux", "amd64", "" /*=pool*/, "" /*=originalPool*/, "" /*=workflowID*/, platform.PoolTypeDefault)
	require.NoError(t, err)
	require.Equal(t, &interfaces.PoolInfo{
		GroupID:  "sharedGroupID",
		Name:     overridePool,
		IsShared: true,
	}, p)
}

func TestSchedulerServerPersistentVolumes(t *testing.T) {
	fp := newTestFlagProvider(t, map[string]memprovider.InMemoryFlag{
		"executor.persistent_volumes": {
			State:          memprovider.Enabled,
			DefaultVariant: "tmp-cache",
			Variants: map[string]any{
				"tmp-cache": "cache:/tmp/.cache",
				"default":   "",
			},
		},
	})
	expflag.SetFlagProvider(fp)
	t.Cleanup(func() { expflag.SetFlagProvider(nil) })

	env, ctx := getEnv(t, &schedulerOpts{}, "")
	env.SetExperimentFlagProvider(fp)
	fe := newFakeExecutor(ctx, t, env.GetSchedulerClient())
	fe.supportsExperimentFlags = true
	fe.Register()

	taskID := scheduleTask(ctx, t, env, map[string]string{})

	fe.WaitForTask(taskID)
	lease := fe.Claim(taskID)
	defer lease.Finalize()

	// The scheduler should send the experiment's value with the leased task,
	// and leave it to the executor to apply the value to the task's platform.
	var gotFlag *expb.EvaluatedFlag
	for _, f := range lease.task.GetExperimentFlags() {
		if f.GetName() == "executor.persistent_volumes" {
			gotFlag = f
		}
	}
	require.Empty(t, cmp.Diff(&expb.EvaluatedFlag{
		Name: "executor.persistent_volumes", Variant: "tmp-cache", Value: &expb.EvaluatedFlag_StringValue{StringValue: "cache:/tmp/.cache"},
	}, gotFlag, protocmp.Transform()))
	gotOverrides := lease.task.GetPlatformOverrides().GetProperties()
	require.Empty(t, gotOverrides)
}

func TestLeaseTask_ExecutorExperimentFlags(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		supportsExperimentFlags bool
		flagdFlags              map[string]memprovider.InMemoryFlag
		// Note: persistent_volumes is just used as an example here. The
		// scheduler should handle all experiments the same way.
		wantPersistentVolumesFlag *expb.EvaluatedFlag
	}{
		{
			name:                    "ExecutorSupportsExperimentFlags",
			supportsExperimentFlags: true,
			flagdFlags: map[string]memprovider.InMemoryFlag{
				"executor.persistent_volumes": {
					State:          memprovider.Enabled,
					DefaultVariant: "enabled",
					Variants:       map[string]any{"enabled": "cache:/tmp/.cache"},
				},
			},
			wantPersistentVolumesFlag: &expb.EvaluatedFlag{
				Name:    "executor.persistent_volumes",
				Variant: "enabled", Value: &expb.EvaluatedFlag_StringValue{StringValue: "cache:/tmp/.cache"},
			},
		},
		{
			name:                    "ExperimentNotDefinedInFlagd",
			supportsExperimentFlags: true,
			flagdFlags:              map[string]memprovider.InMemoryFlag{},
			// If the flag is not defined in flagd explicitly, the scheduler
			// should still send its configured (default) flag value.
			wantPersistentVolumesFlag: &expb.EvaluatedFlag{
				Name:  "executor.persistent_volumes",
				Value: &expb.EvaluatedFlag_StringValue{StringValue: ""},
			},
		},
		{
			name:                    "ExecutorDoesNotSupportExperimentFlags",
			supportsExperimentFlags: false,
			flagdFlags: map[string]memprovider.InMemoryFlag{
				"executor.persistent_volumes": {
					State:          memprovider.Enabled,
					DefaultVariant: "enabled",
					Variants:       map[string]any{"enabled": "cache:/tmp/.cache"},
				},
			},
			wantPersistentVolumesFlag: nil,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fp := newTestFlagProvider(t, tc.flagdFlags)
			expflag.SetFlagProvider(fp)
			t.Cleanup(func() { expflag.SetFlagProvider(nil) })

			env, ctx := getEnv(t, &schedulerOpts{}, "")
			env.SetExperimentFlagProvider(fp)
			fe := newFakeExecutor(ctx, t, env.GetSchedulerClient())
			fe.supportsExperimentFlags = tc.supportsExperimentFlags
			fe.Register()

			taskID := scheduleTask(ctx, t, env, map[string]string{})

			fe.WaitForTask(taskID)
			lease := fe.Claim(taskID)
			defer lease.Finalize()

			var gotFlag *expb.EvaluatedFlag
			for _, f := range lease.task.GetExperimentFlags() {
				if f.GetName() == "executor.persistent_volumes" {
					gotFlag = f
				}
			}
			require.Empty(t, cmp.Diff(tc.wantPersistentVolumesFlag, gotFlag, protocmp.Transform()))
		})
	}
}

type task struct {
	delay time.Duration
}

type Result[T any] struct {
	Value T
	Err   error
}

type schedulerRequest struct {
	request *scpb.RegisterAndStreamWorkRequest
	reply   chan error
}

type fakeExecutor struct {
	t               *testing.T
	schedulerClient scpb.SchedulerClient

	id                      string
	node                    *scpb.ExecutionNode
	supportsExperimentFlags bool

	ctx       context.Context
	stop      context.CancelFunc
	unhealthy atomic.Bool
	wg        sync.WaitGroup

	mu    sync.Mutex
	tasks map[string]task

	send chan *scpb.RegisterAndStreamWorkRequest
	// Channel for inspecting replies from the scheduler within test cases. This
	// is a buffered channel - sends are non-blocking to avoid blocking the
	// scheduler goroutine. Tests that aren't interested in asserting on the
	// scheduler's replies don't need to receive from this channel.
	schedulerMessages chan *scpb.RegisterAndStreamWorkResponse
}

func newFakeExecutor(ctx context.Context, t *testing.T, schedulerClient scpb.SchedulerClient) *fakeExecutor {
	id, err := uuid.NewRandom()
	require.NoError(t, err)
	return newFakeExecutorWithId(ctx, t, id.String(), schedulerClient)
}

func newFakeExecutorWithId(ctx context.Context, t *testing.T, id string, schedulerClient scpb.SchedulerClient) *fakeExecutor {
	node := &scpb.ExecutionNode{
		ExecutorId:            id,
		OsFamily:              defaultOS,
		Arch:                  defaultArch,
		Host:                  "foo",
		AssignableMemoryBytes: 64_000_000_000,
		AssignableMilliCpu:    32_000,
	}
	ctx = log.EnrichContext(ctx, "executor_id", id)
	ctx, cancel := context.WithCancel(ctx)
	fe := &fakeExecutor{
		t:                 t,
		schedulerClient:   schedulerClient,
		id:                id,
		ctx:               ctx,
		tasks:             make(map[string]task),
		node:              node,
		send:              make(chan *scpb.RegisterAndStreamWorkRequest),
		schedulerMessages: make(chan *scpb.RegisterAndStreamWorkResponse, 128),
	}
	t.Cleanup(func() {
		cancel()
		fe.wait()
	})
	return fe
}

func (e *fakeExecutor) markUnhealthy() {
	e.unhealthy.Store(true)
}

// Send sends a request to the scheduler.
func (e *fakeExecutor) Send(req *scpb.RegisterAndStreamWorkRequest) {
	// Send via channel to the goroutine managing the stream, since it's not
	// safe to send on the stream from multiple goroutines.
	e.send <- req
}

func (e *fakeExecutor) Register() {
	ctx := e.ctx
	stream, err := e.schedulerClient.RegisterAndStreamWork(e.ctx)
	require.NoError(e.t, err)
	err = stream.Send(&scpb.RegisterAndStreamWorkRequest{
		RegisterExecutorRequest: &scpb.RegisterExecutorRequest{
			Node: e.node,
		},
	})
	require.NoError(e.t, err)

	recvChan := make(chan Result[*scpb.RegisterAndStreamWorkResponse], 1)
	e.wg.Go(func() {
		for {
			msg, err := stream.Recv()
			recvChan <- Result[*scpb.RegisterAndStreamWorkResponse]{Value: msg, Err: err}
			if err != nil {
				return
			}
		}
	})
	e.wg.Go(func() {
		for {
			select {
			case <-ctx.Done():
				return
			case msg := <-recvChan:
				rsp, err := msg.Value, msg.Err
				if streamClosed(ctx, err) {
					return
				}
				require.NoError(e.t, err)
				log.CtxInfof(ctx, "Received scheduler message: %+v", rsp)
				if req := rsp.GetEnqueueTaskReservationRequest(); req != nil {
					if e.unhealthy.Load() {
						log.CtxInfof(ctx, "Executor %s got task %q but is unhealthy -- ignoring so it times out", e.id, req.GetTaskId())
					} else {
						err = stream.Send(&scpb.RegisterAndStreamWorkRequest{
							EnqueueTaskReservationResponse: &scpb.EnqueueTaskReservationResponse{
								TaskId: req.GetTaskId(),
							},
						})
						if streamClosed(ctx, err) {
							return
						}
						require.NoError(e.t, err)
						e.mu.Lock()
						log.CtxInfof(ctx, "Executor %s got task %q with scheduling delay %s", e.id, req.GetTaskId(), req.GetDelay())
						taskID := req.GetTaskId()
						e.tasks[taskID] = task{delay: req.GetDelay().AsDuration()}
						e.mu.Unlock()
					}
				}
				// Best effort: notify the test of every scheduler reply.
				select {
				case e.schedulerMessages <- rsp:
				default:
				}
			case req := <-e.send:
				err := stream.Send(req)
				if streamClosed(ctx, err) {
					return
				}
				require.NoError(e.t, err)
			}
		}
	})

	// Give the executor a moment to register with the scheduler.
	// TODO: explicitly wait for a scheduler reply.
	time.Sleep(100 * time.Millisecond)
}

func streamClosed(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	return ctx.Err() != nil || errors.Is(err, io.EOF) || status.IsCanceledError(err) || status.IsUnavailableError(err)
}

func (e *fakeExecutor) NextSchedulerMessage() *scpb.RegisterAndStreamWorkResponse {
	select {
	case msg := <-e.schedulerMessages:
		return msg
	case <-time.After(5 * time.Second):
		require.FailNowf(e.t, "executor did not receive scheduler message", "executor %s", e.id)
	}
	return nil
}

func (e *fakeExecutor) EnsureNoSchedulerMessage() {
	select {
	case msg := <-e.schedulerMessages:
		require.FailNowf(e.t, "executor received scheduler message but was not expecting it", "executor %s message: %+v", e.id, msg)
	case <-time.After(100 * time.Millisecond):
	}
}

func (e *fakeExecutor) wait() {
	e.wg.Wait()
}

func (e *fakeExecutor) WaitForTask(taskID string) {
	e.WaitForTaskWithDelay(taskID, 0*time.Second)
}

func (e *fakeExecutor) WaitForTaskWithDelay(taskID string, delay time.Duration) {
	for range 5 {
		e.mu.Lock()
		task, ok := e.tasks[taskID]
		e.mu.Unlock()
		if ok {
			if task.delay == delay {
				return
			} else {
				require.FailNowf(e.t, "executor received task with unexpected delay", "executor %s task %q expected delay: %s actual delay: %s", e.id, taskID, delay, task.delay)
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	require.FailNowf(e.t, "executor did not receive task", "task %q", taskID)
}

func (e *fakeExecutor) EnsureTaskNotReceived(taskID string) {
	// Allow some time for re-enqueuing, etc. No easy way around this,
	// unfortunately.
	time.Sleep(100 * time.Millisecond)
	e.mu.Lock()
	_, ok := e.tasks[taskID]
	e.mu.Unlock()
	if ok {
		require.FailNowf(e.t, "executor received task but was not expecting it", "task %q", taskID)
	}
}

func (e *fakeExecutor) ResetTasks() {
	e.mu.Lock()
	e.tasks = make(map[string]task)
	e.mu.Unlock()
}

type taskLease struct {
	t       *testing.T
	stream  scpb.Scheduler_LeaseTaskClient
	cancel  context.CancelFunc
	leaseID string
	taskID  string
	task    *repb.ExecutionTask
}

func (tl *taskLease) Renew() error {
	err := tl.stream.Send(&scpb.LeaseTaskRequest{
		TaskId: tl.taskID,
	})
	if err != nil {
		return err
	}
	_, err = tl.stream.Recv()
	if err != nil {
		return err
	}
	return nil
}

// Drop breaks the lease stream without releasing the lease, as is the case
// when the connection between the executor and the scheduler is broken.
func (tl *taskLease) Drop() {
	tl.cancel()
}

func (tl *taskLease) Finalize() error {
	err := tl.stream.Send(&scpb.LeaseTaskRequest{
		TaskId:   tl.taskID,
		Finalize: true,
	})
	if err != nil {
		return err
	}
	_, err = tl.stream.Recv()
	if err != nil {
		return err
	}
	return nil
}

func (tl *taskLease) ReEnqueue() error {
	err := tl.stream.Send(&scpb.LeaseTaskRequest{
		TaskId:    tl.taskID,
		ReEnqueue: true,
	})
	if err != nil {
		return err
	}
	_, err = tl.stream.Recv()
	if err != nil {
		return err
	}
	return nil
}

func (e *fakeExecutor) Claim(taskID string) *taskLease {
	lease, err := e.leaseTask(taskID, "" /*=reconnectToken*/)
	require.NoError(e.t, err)
	return lease
}

// Reconnect claims a task using a reconnect token from a previous claim.
func (e *fakeExecutor) Reconnect(taskID, reconnectToken string) (*taskLease, error) {
	require.NotEmpty(e.t, reconnectToken)
	return e.leaseTask(taskID, reconnectToken)
}

func (e *fakeExecutor) leaseTask(taskID, reconnectToken string) (*taskLease, error) {
	ctx, cancel := context.WithCancel(e.ctx)
	e.t.Cleanup(cancel)
	stream, err := e.schedulerClient.LeaseTask(ctx)
	if err != nil {
		return nil, err
	}
	err = stream.Send(&scpb.LeaseTaskRequest{
		TaskId:                  taskID,
		ExecutorId:              e.id,
		ExecutorHostname:        e.node.GetHost(),
		SupportsReconnect:       true,
		ReconnectToken:          reconnectToken,
		SupportsExperimentFlags: e.supportsExperimentFlags,
	})
	if err != nil {
		return nil, err
	}
	rsp, err := stream.Recv()
	if err != nil {
		return nil, err
	}
	require.NotZero(e.t, rsp.GetLeaseDurationSeconds())

	var task *repb.ExecutionTask
	if len(rsp.GetSerializedTask()) > 0 {
		task = &repb.ExecutionTask{}
		err = proto.Unmarshal(rsp.GetSerializedTask(), task)
		require.NoError(e.t, err)
	}

	lease := &taskLease{
		t:       e.t,
		stream:  stream,
		cancel:  cancel,
		taskID:  taskID,
		task:    task,
		leaseID: rsp.GetLeaseId(),
	}
	// Like a real executor, close the lease while still registered, so that
	// the scheduler can promptly re-enqueue a task that is still claimed.
	// Wait for the scheduler to finish with the lease.
	e.t.Cleanup(func() {
		stream.CloseSend()
		for {
			if _, err := stream.Recv(); err != nil {
				return
			}
		}
	})
	return lease, nil
}

type scheduleOpts struct {
	props map[string]string
}

func newScheduleRequest(ctx context.Context, t *testing.T, env environment.Env, opts scheduleOpts) *scpb.ScheduleTaskRequest {
	id, err := uuid.NewRandom()
	require.NoError(t, err)
	taskID := id.String()
	task := &repb.ExecutionTask{
		ExecutionId: taskID,
		Command: &repb.Command{
			Platform: &repb.Platform{
				Properties: []*repb.Platform_Property{},
			},
		},
	}
	for k, v := range opts.props {
		task.Command.Platform.Properties = append(task.Command.Platform.Properties, &repb.Platform_Property{Name: k, Value: v})
	}
	size := tasksize.Override(tasksize.Default(task), tasksize.Requested(task))
	taskBytes, err := proto.Marshal(task)
	require.NoError(t, err)
	return &scpb.ScheduleTaskRequest{
		TaskId: taskID,
		Metadata: &scpb.SchedulingMetadata{
			Os:                     defaultOS,
			Arch:                   defaultArch,
			TaskSize:               size,
			RequestedIsolationType: opts.props[platform.WorkloadIsolationPropertyName],
		},
		SerializedTask: taskBytes,
	}
}

func scheduleTask(ctx context.Context, t *testing.T, env environment.Env, props map[string]string) string {
	req := newScheduleRequest(ctx, t, env, scheduleOpts{props: props})
	_, err := env.GetSchedulerService().ScheduleTask(ctx, req)
	require.NoError(t, err)
	return req.GetTaskId()
}

// scheduleCIRunnerTask schedules a CI runner task for the given group, with
// apiKey as its BUILDBUDDY_API_KEY env override.
func scheduleCIRunnerTask(ctx context.Context, t *testing.T, env environment.Env, groupID, apiKey string, props map[string]string) string {
	req := newScheduleRequest(ctx, t, env, scheduleOpts{props: props})
	task := &repb.ExecutionTask{}
	err := proto.Unmarshal(req.GetSerializedTask(), task)
	require.NoError(t, err)
	task.Command.Arguments = []string{"./" + ci_runner_util.ExecutableName, "--pushed_repo_url=https://github.com/acme-inc/repo"}
	task.PlatformOverrides = &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: platform.EnvOverridesPropertyName, Value: ci_runner_env.BuildBuddyAPIKeyEnvVarName + "=" + apiKey},
		},
	}
	req.SerializedTask, err = proto.Marshal(task)
	require.NoError(t, err)
	req.Metadata.TaskGroupId = groupID
	_, err = env.GetSchedulerService().ScheduleTask(ctx, req)
	require.NoError(t, err)
	return req.GetTaskId()
}

func enqueueTaskReservation(ctx context.Context, t *testing.T, env environment.Env, delay time.Duration) string {
	id, err := uuid.NewRandom()
	require.NoError(t, err)
	taskID := id.String()

	require.NoError(t, err)
	_, err = env.GetSchedulerService().EnqueueTaskReservation(ctx, &scpb.EnqueueTaskReservationRequest{
		TaskId: taskID,
		TaskSize: &scpb.TaskSize{
			EstimatedMemoryBytes:   100,
			EstimatedMilliCpu:      100,
			EstimatedFreeDiskBytes: 100,
		},
		SchedulingMetadata: &scpb.SchedulingMetadata{
			Os:   defaultOS,
			Arch: defaultArch,
			TaskSize: &scpb.TaskSize{
				EstimatedMemoryBytes:   100,
				EstimatedMilliCpu:      100,
				EstimatedFreeDiskBytes: 100,
			},
		},
		Delay: durationpb.New(delay),
	})
	require.NoError(t, err)
	return taskID
}

func TestExecutorReEnqueue_NoLeaseID(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")

	fe := newFakeExecutor(ctx, t, env.GetSchedulerClient())
	fe.Register()

	taskID := scheduleTask(ctx, t, env, map[string]string{})
	fe.WaitForTask(taskID)
	fe.Claim(taskID)

	fe.ResetTasks()
	_, err := env.GetSchedulerClient().ReEnqueueTask(ctx, &scpb.ReEnqueueTaskRequest{
		TaskId: taskID,
		Reason: "for fun",
	})
	require.True(t, status.IsFailedPreconditionError(err), "expected FailedPrecondition error, got: %v", err)
}

func TestExecutorReEnqueue_MatchingLeaseID(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")

	fe := newFakeExecutor(ctx, t, env.GetSchedulerClient())
	fe.Register()

	taskID := scheduleTask(ctx, t, env, map[string]string{})
	fe.WaitForTask(taskID)
	lease := fe.Claim(taskID)

	fe.ResetTasks()
	_, err := env.GetSchedulerClient().ReEnqueueTask(ctx, &scpb.ReEnqueueTaskRequest{
		TaskId:  taskID,
		Reason:  "for fun",
		LeaseId: lease.leaseID,
	})
	require.NoError(t, err)
	// On a successful re-enqueue the executor should receive the task again.
	fe.WaitForTask(taskID)
}

func TestLeaseTask_AttemptNumber(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")

	fe := newFakeExecutor(ctx, t, env.GetSchedulerClient())
	fe.Register()

	taskID := scheduleTask(ctx, t, env, map[string]string{})
	fe.WaitForTask(taskID)
	lease := fe.Claim(taskID)
	require.EqualValues(t, 1, lease.task.GetAttemptNumber())

	// The task that the next lease hands out should count the retry.
	fe.ResetTasks()
	require.NoError(t, lease.ReEnqueue())
	fe.WaitForTask(taskID)
	lease = fe.Claim(taskID)
	require.EqualValues(t, 2, lease.task.GetAttemptNumber())
	require.NoError(t, lease.Finalize())
}

func TestCancelTask_ReturnsTaskMetadata(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")

	fe := newFakeExecutor(ctx, t, env.GetSchedulerClient())
	fe.Register()

	taskID := scheduleTask(ctx, t, env, map[string]string{})
	fe.WaitForTask(taskID)
	fe.Claim(taskID)

	// Cancelling reports the attempt that was running, along with the task's
	// scheduling metadata.
	cancelled, auxMeta, err := env.GetSchedulerService().CancelTask(ctx, taskID)
	require.NoError(t, err)
	require.True(t, cancelled)
	require.EqualValues(t, 1, auxMeta.GetAttemptNumber())
	require.Equal(t, defaultOS, auxMeta.GetSchedulingMetadata().GetOs())

	// The task no longer exists.
	cancelled, auxMeta, err = env.GetSchedulerService().CancelTask(ctx, taskID)
	require.NoError(t, err)
	require.False(t, cancelled)
	require.Nil(t, auxMeta)
}

// A task that goes back to the queue has no lease to keep its action-merging
// state alive, so that state must last as long as a queued task's, not just the
// few lease periods that a claimed task gets.
func TestExecutorReEnqueue_ExecutionStaysMergeable(t *testing.T) {
	const claimedTTL = 5 * time.Second
	env, ctx := getEnv(t, &schedulerOpts{options: Options{ActionMergingLeaseTTLOverride: claimedTTL}}, "user1")
	s := env.GetSchedulerService().(*SchedulerServer)
	ctx, err := prefix.AttachUserPrefixToContext(ctx, env.GetAuthenticator())
	require.NoError(t, err)

	fe := newFakeExecutor(ctx, t, env.GetSchedulerClient())
	fe.Register()

	// Register an execution for an action and schedule it, like the execution
	// server does.
	d := &repb.Digest{Hash: strings.Repeat("a", 64), SizeBytes: 1}
	action := digest.NewCASResourceName(d, "" /*=instanceName*/, repb.DigestFunction_SHA256)
	taskID, op := action_merger.GetOrCreateExecutionID(ctx, s.rdb, s, action, false /*=doNotCache*/)
	require.Equal(t, action_merger.New, op)
	req := newScheduleRequest(ctx, t, env, scheduleOpts{})
	req.TaskId = taskID
	_, err = s.ScheduleTask(ctx, req)
	require.NoError(t, err)

	// An executor claims the task, then hands it back to be retried.
	fe.WaitForTask(taskID)
	lease := fe.Claim(taskID)
	fe.ResetTasks()
	require.NoError(t, lease.ReEnqueue())
	fe.WaitForTask(taskID)

	keys, err := s.rdb.Keys(ctx, "pendingExecution*").Result()
	require.NoError(t, err)
	require.Len(t, keys, 2, "expected the forward and reverse action-merging keys")
	for _, key := range keys {
		ttl, err := s.rdb.TTL(ctx, key).Result()
		require.NoError(t, err)
		require.Greater(t, ttl, claimedTTL, "key %q should outlive a claimed execution's state", key)
	}

	// An identical action is merged into the waiting task.
	mergedID, op := action_merger.GetOrCreateExecutionID(ctx, s.rdb, s, action, false /*=doNotCache*/)
	require.Equal(t, action_merger.Merge, op)
	require.Equal(t, taskID, mergedID)
}

func TestExecutorReEnqueue_NonMatchingLeaseID(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")

	fe := newFakeExecutor(ctx, t, env.GetSchedulerClient())
	fe.Register()

	taskID := scheduleTask(ctx, t, env, map[string]string{})
	fe.WaitForTask(taskID)
	fe.Claim(taskID)

	_, err := env.GetSchedulerClient().ReEnqueueTask(ctx, &scpb.ReEnqueueTaskRequest{
		TaskId:  taskID,
		Reason:  "for fun",
		LeaseId: "bad lease ID",
	})
	require.True(t, status.IsPermissionDeniedError(err))
}

func TestExecutorReEnqueue_RetriesDisabled(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")

	fe := newFakeExecutor(ctx, t, env.GetSchedulerClient())
	fe.Register()

	taskID := scheduleTask(ctx, t, env, map[string]string{platform.RetryPropertyName: "false"})
	fe.WaitForTask(taskID)
	lease := fe.Claim(taskID)
	fe.ResetTasks()

	_, err := env.GetSchedulerClient().ReEnqueueTask(ctx, &scpb.ReEnqueueTaskRequest{
		TaskId:  taskID,
		Reason:  "for fun",
		LeaseId: lease.leaseID,
	})
	require.NoError(t, err)

	// Ensure the task was never re-enqueued
	fe.EnsureTaskNotReceived(taskID)
}

// authenticatedContext returns a context authenticated as the given test user.
func authenticatedContext(t *testing.T, env environment.Env, userID string) context.Context {
	ta := env.GetAuthenticator().(*testauth.TestAuthenticator)
	ctx, err := ta.WithAuthenticatedUser(context.Background(), userID)
	require.NoError(t, err)
	return ctx
}

// nextReservation returns the next task reservation sent by the scheduler to
// the given executor, and asserts that it is for the given task.
func nextReservation(t *testing.T, fe *fakeExecutor, taskID string) *scpb.EnqueueTaskReservationRequest {
	rsp := fe.NextSchedulerMessage()
	req := rsp.GetEnqueueTaskReservationRequest()
	require.NotNil(t, req, "expected a task reservation, got: %+v", rsp)
	require.Equal(t, taskID, req.GetTaskId())
	return req
}

// reservationGroupID returns the group ID identified by the JWT carried by the
// given task reservation.
func reservationGroupID(t *testing.T, req *scpb.EnqueueTaskReservationRequest) string {
	require.NotEmpty(t, req.GetJwt(), "reservation for task %q has no JWT", req.GetTaskId())
	parser, err := claims.NewClaimsParser(claims.DefaultKeyProvider)
	require.NoError(t, err)
	c, err := parser.Parse(context.Background(), req.GetJwt())
	require.NoError(t, err)
	return c.GetGroupID()
}

func TestAskForMoreWork_ReservationCarriesTaskOwnerJWT(t *testing.T) {
	// Disable the unclaimed tasks cache so that the scheduled task is
	// immediately visible to AskForMoreWork.
	flags.Set(t, "remote_execution.unclaimed_tasks_cache_ttl", 0*time.Second)
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")

	// Register the executor with an identity that differs from the task owner.
	executor := newFakeExecutor(authenticatedContext(t, env, "user2"), t, env.GetSchedulerClient())
	executor.Register()

	// Schedule a task as user1 but don't claim it, so that it's eligible to be
	// enqueued again as part of AskForMoreWork.
	taskID := scheduleTask(ctx, t, env, map[string]string{})
	require.Equal(t, "group1", reservationGroupID(t, nextReservation(t, executor, taskID)))

	executor.Send(&scpb.RegisterAndStreamWorkRequest{
		AskForMoreWorkRequest: &scpb.AskForMoreWorkRequest{},
	})
	// The reservation built from the persisted task must identify the task
	// owner, not the executor that asked for more work.
	require.Equal(t, "group1", reservationGroupID(t, nextReservation(t, executor, taskID)))
}

func TestExecutorJoin_ReservationCarriesTaskOwnerJWT(t *testing.T) {
	flags.Set(t, "remote_execution.unclaimed_tasks_cache_ttl", 0*time.Second)
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")
	executorCtx := authenticatedContext(t, env, "user2")

	executor1 := newFakeExecutorWithId(executorCtx, t, "n1", env.GetSchedulerClient())
	executor1.Register()

	taskID := scheduleTask(ctx, t, env, map[string]string{})
	require.Equal(t, "group1", reservationGroupID(t, nextReservation(t, executor1, taskID)))

	// An executor joining the pool is offered the unclaimed task. The
	// reservation must identify the task owner, not the joining executor.
	executor2 := newFakeExecutorWithId(executorCtx, t, "n2", env.GetSchedulerClient())
	executor2.Register()
	require.Equal(t, "group1", reservationGroupID(t, nextReservation(t, executor2, taskID)))
}

// fakeExecutorStream is the scheduler's end of an executor's work stream, for
// tests that drive an executorHandle directly instead of through gRPC.
type fakeExecutorStream struct {
	scpb.Scheduler_RegisterAndStreamWorkServer
	ctx  context.Context
	sent chan *scpb.RegisterAndStreamWorkResponse
}

func (s *fakeExecutorStream) Context() context.Context {
	return s.ctx
}

func (s *fakeExecutorStream) Send(rsp *scpb.RegisterAndStreamWorkResponse) error {
	select {
	case s.sent <- rsp:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func TestExecutorJoin_OffersWorkSizedForJoiningExecutor(t *testing.T) {
	flags.Set(t, "remote_execution.unclaimed_tasks_cache_ttl", 0*time.Second)
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")
	s := env.GetSchedulerService().(*SchedulerServer)

	executor1 := newFakeExecutorWithId(ctx, t, "n1", env.GetSchedulerClient())
	executor1.Register()

	// Schedule a task with a measured size that differs from its default
	// size. Only an executor whose registration is known gets the measured
	// size; otherwise the scheduler falls back to the default.
	req := newScheduleRequest(ctx, t, env, scheduleOpts{})
	req.Metadata.MeasuredTaskSize = &scpb.TaskSize{
		EstimatedMemoryBytes: 3_000_000_000,
		EstimatedMilliCpu:    3_000,
	}
	require.NotEqual(t, req.GetMetadata().GetMeasuredTaskSize().GetEstimatedMilliCpu(), req.GetMetadata().GetTaskSize().GetEstimatedMilliCpu())
	_, err := s.ScheduleTask(ctx, req)
	require.NoError(t, err)
	nextReservation(t, executor1, req.GetTaskId())

	// Join a second executor the way Serve does when it receives a
	// registration: by calling AddConnectedExecutor on a handle whose
	// registration isn't set yet. AddConnectedExecutor offers the joining
	// executor unclaimed tasks from another goroutine, so the registration
	// must be set before that goroutine starts.
	streamCtx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	stream := &fakeExecutorStream{ctx: streamCtx, sent: make(chan *scpb.RegisterAndStreamWorkResponse, 10)}
	handle := newExecutorHandle(env, s, false /*=requireAuthorization*/, stream)
	node := &scpb.ExecutionNode{
		ExecutorId:            "n2",
		OsFamily:              defaultOS,
		Arch:                  defaultArch,
		Host:                  "foo",
		AssignableMemoryBytes: 64_000_000_000,
		AssignableMilliCpu:    32_000,
	}
	require.NoError(t, s.AddConnectedExecutor(ctx, handle, node))
	t.Cleanup(func() { s.RemoveConnectedExecutor(ctx, handle, node) })

	select {
	case rsp := <-stream.sent:
		reservation := rsp.GetEnqueueTaskReservationRequest()
		require.Equal(t, req.GetTaskId(), reservation.GetTaskId(), "expected a task reservation, got: %+v", rsp)
		require.Equal(t, int64(3_000), reservation.GetTaskSize().GetEstimatedMilliCpu())
		require.Equal(t, int64(3_000_000_000), reservation.GetTaskSize().GetEstimatedMemoryBytes())
	case <-time.After(10 * time.Second):
		require.FailNow(t, "joining executor was not offered the unclaimed task")
	}
}

func TestExecutorShutdown_ReEnqueuedReservationCarriesTaskOwnerJWT(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")
	executorCtx := authenticatedContext(t, env, "user2")

	executor1 := newFakeExecutorWithId(executorCtx, t, "n1", env.GetSchedulerClient())
	executor1.Register()
	executor2 := newFakeExecutorWithId(executorCtx, t, "n2", env.GetSchedulerClient())
	executor2.Register()

	// Both executors receive the initial reservation.
	taskID := scheduleTask(ctx, t, env, map[string]string{})
	require.Equal(t, "group1", reservationGroupID(t, nextReservation(t, executor1, taskID)))
	require.Equal(t, "group1", reservationGroupID(t, nextReservation(t, executor2, taskID)))

	// executor1 shuts down and hands its reservation back to the scheduler,
	// which re-enqueues it on executor2. The re-enqueued reservation must
	// identify the task owner, not the executor that shut down.
	executor1.Send(&scpb.RegisterAndStreamWorkRequest{
		ShuttingDownRequest: &scpb.ShuttingDownRequest{TaskId: []string{taskID}},
	})
	require.Equal(t, "group1", reservationGroupID(t, nextReservation(t, executor2, taskID)))
}

func TestExecutorReEnqueue_ReservationCarriesTaskOwnerJWT(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")

	executor := newFakeExecutor(authenticatedContext(t, env, "user2"), t, env.GetSchedulerClient())
	executor.Register()

	taskID := scheduleTask(ctx, t, env, map[string]string{})
	require.Equal(t, "group1", reservationGroupID(t, nextReservation(t, executor, taskID)))

	// The executor claims the task and then hands it back for another attempt.
	// The re-enqueued reservation must identify the task owner, not the
	// executor that gave up on it.
	lease := executor.Claim(taskID)
	require.NoError(t, lease.ReEnqueue())
	require.Equal(t, "group1", reservationGroupID(t, nextReservation(t, executor, taskID)))
}

func TestScheduleTask_SignReservationJWTsWithES256(t *testing.T) {
	keyPair := testkeys.GenerateES256KeyPair(t)
	flags.Set(t, "auth.jwt_es256_private_key", keyPair.PrivateKeyPEM)
	require.NoError(t, claims.Init())
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("enabled=%t", enabled), func(t *testing.T) {
			flags.Set(t, "remote_execution.sign_reservation_jwts_with_es256", enabled)
			env, ctx := getEnv(t, &schedulerOpts{}, "user1")
			callerJWT := ctx.Value(authutil.ContextTokenStringKey).(string)
			executor := newFakeExecutor(authenticatedContext(t, env, "user2"), t, env.GetSchedulerClient())
			executor.Register()

			taskID1 := scheduleTask(ctx, t, env, map[string]string{})
			reservation1 := nextReservation(t, executor, taskID1)
			taskID2 := scheduleTask(ctx, t, env, map[string]string{})
			reservation2 := nextReservation(t, executor, taskID2)
			lease := executor.Claim(taskID1)
			require.NoError(t, lease.ReEnqueue())
			reEnqueued := nextReservation(t, executor, taskID1)

			// Reservations for the same caller should carry the same JWT, as
			// they do with HS256, so that caches keyed by JWT keep working.
			// That includes re-enqueued ones, which are built from the JWT
			// stored with the task.
			reservationJWT := reservation1.GetJwt()
			require.Equal(t, reservationJWT, reservation2.GetJwt())
			require.Equal(t, reservationJWT, reEnqueued.GetJwt())
			if !enabled {
				require.Equal(t, callerJWT, reservationJWT)
				return
			}
			reservationClaims := &claims.Claims{}
			parser := &jwt.Parser{ValidMethods: []string{jwt.SigningMethodES256.Alg()}}
			_, err := parser.ParseWithClaims(reservationJWT, reservationClaims, func(*jwt.Token) (any, error) {
				return jwt.ParseECPublicKeyFromPEM([]byte(keyPair.PublicKeyPEM))
			})
			require.NoError(t, err)
			callerClaims := &claims.Claims{}
			_, _, err = new(jwt.Parser).ParseUnverified(callerJWT, callerClaims)
			require.NoError(t, err)
			require.Equal(t, callerClaims, reservationClaims)
		})
	}
}

func TestReservationJWT_SelfHostedTargeting(t *testing.T) {
	keyPair := testkeys.GenerateES256KeyPair(t)
	flags.Set(t, "auth.jwt_es256_private_key", keyPair.PrivateKeyPEM)
	require.NoError(t, claims.Init())
	fp := newTestFlagProvider(t, map[string]memprovider.InMemoryFlag{
		"remote_execution.sign_reservation_jwts_with_es256": {
			State:          memprovider.Enabled,
			DefaultVariant: "false",
			Variants:       map[string]any{"true": true, "false": false},
			ContextEvaluator: targeted(func(ctx openfeature.FlattenedContext) string {
				if ctx["self_hosted"] == false {
					return "true"
				}
				return ""
			}),
		},
	})
	expflag.SetFlagProvider(fp)
	t.Cleanup(func() { expflag.SetFlagProvider(nil) })
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")
	env.SetExperimentFlagProvider(fp)
	s := env.GetSchedulerService().(*SchedulerServer)
	callerJWT := ctx.Value(authutil.ContextTokenStringKey).(string)

	sharedJWT := s.reservationJWT(ctx, &scpb.SchedulingMetadata{ExecutorGroupId: "sharedGroupID"})
	token, _, err := new(jwt.Parser).ParseUnverified(sharedJWT, &claims.Claims{})
	require.NoError(t, err)
	require.Equal(t, jwt.SigningMethodES256, token.Method)

	selfHostedJWT := s.reservationJWT(ctx, &scpb.SchedulingMetadata{ExecutorGroupId: "group1"})
	require.Equal(t, callerJWT, selfHostedJWT)
}

func TestExecutorShutdown_ReturnedReservationDoesNotAllowConcurrentClaim(t *testing.T) {
	// Set up 3 executors: holder (holds a valid task lease), thief (tries to
	// steal the lease), and shuttingdown (shuts down and leaves the pool)
	//
	// Set thief as the preferred executor, so the replacement reservation sent
	// during shutdown goes to the thief.
	env, ctx := getEnv(t, &schedulerOpts{preferredExecutors: []string{"thief"}}, "user1")
	s := env.GetSchedulerService().(*SchedulerServer)
	holder := newFakeExecutorWithId(ctx, t, "holder", env.GetSchedulerClient())
	holder.Register()
	thief := newFakeExecutorWithId(ctx, t, "thief", env.GetSchedulerClient())
	thief.Register()
	shuttingdown := newFakeExecutorWithId(ctx, t, "shuttingdown", env.GetSchedulerClient())
	shuttingdown.Register()

	// Schedule a task with reservations on all 3 executors. This is a normal,
	// retryable task.
	taskID := scheduleTask(ctx, t, env, map[string]string{})
	nextReservation(t, holder, taskID)
	nextReservation(t, thief, taskID)
	nextReservation(t, shuttingdown, taskID)

	// Have holder claim the task.
	holderLease := holder.Claim(taskID)

	// Other executors should get a NotFound error if they try to lease the
	// task. (This is just a sanity check demonstrating normal behavior; things
	// get more interesting after shutdown below.)
	_, err := thief.leaseTask(taskID, "" /*=reconnectToken*/)
	require.True(t, status.IsNotFoundError(err), "thief must not claim holder's running task before shuttingdown shuts down: %v", err)
	task, err := s.readTask(ctx, taskID)
	require.NoError(t, err)
	require.EqualValues(t, 1, task.attemptCount)

	// Simulate shuttingdown returning its queued reservation during shutdown.
	// This should not affect the holder's in-flight execution of the task.
	shuttingdown.Send(&scpb.RegisterAndStreamWorkRequest{
		ShuttingDownRequest: &scpb.ShuttingDownRequest{TaskId: []string{taskID}},
	})
	nextReservation(t, thief, taskID)

	// The holder still has a valid claim on the task, so the thief should still
	// be unable to claim it, even though it received another reservation as a
	// result of shuttingdown handing off the task reservation.
	_, claimErr := thief.leaseTask(taskID, "" /*=reconnectToken*/)
	require.NoError(t, holderLease.Renew(), "holder's original lease should still be active")
	require.True(t, status.IsNotFoundError(claimErr), "returning shuttingdown's queued reservation must not let thief claim holder's running task; thief's claim returned: %v", claimErr)
	require.NoError(t, holderLease.Finalize())
}

func TestLeaseExpiration(t *testing.T) {
	fakeClock := clockwork.NewFakeClock()
	env, ctx := getEnv(t, &schedulerOpts{options: Options{
		Clock:            fakeClock,
		LeaseDuration:    10 * time.Second,
		LeaseGracePeriod: 10 * time.Second,
	}}, "user1")

	fe := newFakeExecutor(ctx, t, env.GetSchedulerClient())
	fe.Register()

	taskID := scheduleTask(ctx, t, env, map[string]string{})
	fe.WaitForTask(taskID)
	lease := fe.Claim(taskID)

	// Reset known tasks so that we can tell if the task gets re-enqueued.
	fe.ResetTasks()
	// Lease should expire after 20 seconds so there should be no expiration
	// right now.
	fakeClock.Advance(19 * time.Second)
	fe.EnsureTaskNotReceived(taskID)

	// Renew task lease to avoid expiration.
	err := lease.Renew()
	require.NoError(t, err)
	// Get close to expiration, but lease should not expire yet.
	fakeClock.Advance(20 * time.Second)
	fe.EnsureTaskNotReceived(taskID)

	// Move past the grace period. Task should be re-enqueued.
	fakeClock.Advance(2 * time.Second)
	fe.WaitForTask(taskID)

	// Lease renewal should fail with the reason the lease ended.
	err = lease.Renew()
	if err == io.EOF {
		// Send returns io.EOF once the stream has ended, and Recv returns the
		// stream's status.
		_, err = lease.stream.Recv()
	}
	require.True(t, status.IsDeadlineExceededError(err), "expected DeadlineExceeded, got: %v", err)
}

func TestLeaseReconnectGrace_OtherExecutorsCannotStealTask(t *testing.T) {
	// Set a high grace period since we use real time in the test.
	// TODO: use fake time.
	flags.Set(t, "remote_execution.lease_reconnect_grace_period", 24*time.Hour)
	// Disable unclaimed tasks cache so we test immediate work stealing.
	flags.Set(t, "remote_execution.unclaimed_tasks_cache_ttl", 0*time.Second)
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")

	holder := newFakeExecutorWithId(ctx, t, "holder", env.GetSchedulerClient())
	holder.Register()

	// The holder claims a task so that a scheduler shutdown can leave the
	// task reserved for the original lease holder.
	taskID := scheduleTask(ctx, t, env, map[string]string{})
	holder.WaitForTask(taskID)
	lease := holder.Claim(taskID)

	// Simulate a scheduler shutdown path that re-enqueues the task while
	// allowing the holder to re-establish its lease.
	s := env.GetSchedulerService().(*SchedulerServer)
	reconnectToken := lease.leaseID
	err := s.reEnqueueTask(ctx, taskID, lease.leaseID, reconnectToken, 1 /*=numReplicas*/, "server shutting down")
	require.NoError(t, err)

	// A newly registered executor asks for work and samples unclaimed tasks.
	// While the task is reserved for the holder to reconnect, it must not be
	// handed out, so the thief should not receive a reservation for it.
	thief := newFakeExecutorWithId(ctx, t, "thief", env.GetSchedulerClient())
	thief.Register()
	thief.EnsureTaskNotReceived(taskID)

	// Even if the thief attempts a lease directly (e.g. acting on a stale
	// reservation), the claim must be rejected until the grace period expires.
	_, err = thief.leaseTask(taskID, "" /*=reconnectToken*/)
	require.True(t, status.IsNotFoundError(err), "unexpected claim error: %s", err)

	// The original holder can still reconnect using the token it received
	// before the scheduler shutdown.
	reconnectedLease, err := holder.Reconnect(taskID, reconnectToken)
	require.NoError(t, err)
	require.NotEmpty(t, reconnectedLease.leaseID)

	// Simulate the executor shutting down by canceling the newly reconnected
	// lease. Since the reconnect was successful, this should re-enqueue the
	// task without preserving the stale reconnect grace period.
	require.NoError(t, reconnectedLease.ReEnqueue())

	// Because the lease is canceled, another client should be able to get
	// the lease now without waiting for the old reconnect grace period.
	normalClient := newFakeExecutorWithId(ctx, t, "norm", env.GetSchedulerClient())
	normalLease := normalClient.Claim(taskID)
	require.NotEmpty(t, normalLease.leaseID)
	require.NoError(t, normalLease.Finalize())
}

func TestLeaseReconnectGrace_RetriesDisabled(t *testing.T) {
	// Set a high grace period since we use real time in the test.
	flags.Set(t, "remote_execution.lease_reconnect_grace_period", 24*time.Hour)
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")

	holder := newFakeExecutorWithId(ctx, t, "holder", env.GetSchedulerClient())
	holder.Register()

	// Explicitly set retries to false.
	taskID := scheduleTask(ctx, t, env, map[string]string{platform.RetryPropertyName: "false"})
	holder.WaitForTask(taskID)
	lease := holder.Claim(taskID)
	holder.ResetTasks()

	// Re-enqueue the task with a reconnect token, which is what happens
	// when a scheduler shuts down.
	s := env.GetSchedulerService().(*SchedulerServer)
	reconnectToken := lease.leaseID
	err := s.reEnqueueTask(ctx, taskID, lease.leaseID, reconnectToken, 1 /*=numReplicas*/, "server shutting down")
	require.NoError(t, err)

	// The scheduler should reserve the task for the current executor without
	// offering it as a new attempt to any executor.
	holder.EnsureTaskNotReceived(taskID)

	// Lease reconnection is not an execution retry, so the task should not have been
	// deleted while its executor is reconnecting, even though retries are disabled.
	reconnectedLease, err := holder.Reconnect(taskID, reconnectToken)
	require.NoError(t, err)
	require.NotEmpty(t, reconnectedLease.leaseID)
	require.NoError(t, reconnectedLease.Finalize())
}

func TestLeaseReconnect_AfterBrokenStreamIsCleanedUp(t *testing.T) {
	// Set a high reconnect grace period since we use real time in the test.
	flags.Set(t, "remote_execution.lease_reconnect_grace_period", 24*time.Hour)
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")
	s := env.GetSchedulerService().(*SchedulerServer)
	holder := newFakeExecutorWithId(ctx, t, "holder", env.GetSchedulerClient())
	holder.Register()

	// "holder" executor establishes a lease.
	taskID := scheduleTask(ctx, t, env, map[string]string{})
	holder.WaitForTask(taskID)
	lease := holder.Claim(taskID)

	// Lease breaks non-gracefully, e.g. broken connection.
	lease.Drop()

	// The task should now be in "reconnecting" state.
	require.Eventually(t, func() bool {
		task, err := s.readTask(ctx, taskID)
		return err == nil && !task.reconnectPeriodEnd.IsZero()
	}, 5*time.Second, 10*time.Millisecond, "task was not reserved for its executor to reconnect")

	// Other "thief" executors cannot steal the task while it's in this
	// "reconnecting" state.
	thief := newFakeExecutorWithId(ctx, t, "thief", env.GetSchedulerClient())
	thief.Register()
	_, err := thief.leaseTask(taskID, "" /*=reconnectToken*/)
	require.True(t, status.IsNotFoundError(err), "unexpected claim error: %v", err)

	// Original "holder" executor is able to reconnect.
	reconnectedLease, err := holder.Reconnect(taskID, lease.leaseID)
	require.NoError(t, err)
	task, err := s.readTask(ctx, taskID)
	require.NoError(t, err)
	require.EqualValues(t, 1, task.attemptCount)
	require.NoError(t, reconnectedLease.Finalize())
}

func TestLeaseReconnect_AnotherExecutorClaimsTaskAfterGracePeriod(t *testing.T) {
	gracePeriod := 200 * time.Millisecond
	flags.Set(t, "remote_execution.lease_reconnect_grace_period", gracePeriod)
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")
	s := env.GetSchedulerService().(*SchedulerServer)
	holder := newFakeExecutorWithId(ctx, t, "holder", env.GetSchedulerClient())
	holder.Register()
	other := newFakeExecutorWithId(ctx, t, "other", env.GetSchedulerClient())
	other.Register()

	// "holder" executor establishes a lease. Other executors clear their
	// queues, as though they tried and fail to lease.
	taskID := scheduleTask(ctx, t, env, map[string]string{})
	holder.WaitForTask(taskID)
	lease := holder.Claim(taskID)
	other.ResetTasks()

	// The lease stream breaks, and "holder" never reconnects, e.g. because it
	// died.
	lease.Drop()

	// The scheduler re-enqueues the task, delayed by the grace period.
	other.WaitForTaskWithDelay(taskID, gracePeriod)

	// Once the grace period has ended, "other" can claim the task as a new
	// attempt.
	time.Sleep(gracePeriod)
	otherLease := other.Claim(taskID)
	task, err := s.readTask(ctx, taskID)
	require.NoError(t, err)
	require.EqualValues(t, 2, task.attemptCount)
	require.NoError(t, otherLease.Finalize())
}

func TestLeaseReconnect_BrokenStreamFailsTaskThatCannotBeRetried(t *testing.T) {
	for _, testCase := range []struct {
		name  string
		props map[string]string
		// Attempt count to set after the claim, if non-zero.
		attemptCount int
	}{
		{
			name:  "retries disabled",
			props: map[string]string{platform.RetryPropertyName: "false"},
		},
		{
			name:         "attempts used up",
			props:        map[string]string{},
			attemptCount: maxTaskAttemptCount,
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			env, ctx := getEnv(t, &schedulerOpts{}, "user1")
			s := env.GetSchedulerService().(*SchedulerServer)
			holder := newFakeExecutorWithId(ctx, t, "holder", env.GetSchedulerClient())
			holder.Register()
			taskID := scheduleTask(ctx, t, env, testCase.props)
			holder.WaitForTask(taskID)
			lease := holder.Claim(taskID)
			if testCase.attemptCount != 0 {
				err := s.rdb.HSet(ctx, s.redisKeyForTask(taskID), redisTaskAttempCountField, testCase.attemptCount).Err()
				require.NoError(t, err)
			}

			// The scheduler only reserves tasks that it could later hand to
			// another executor, so it fails these after a broken stream.
			lease.Drop()

			require.Eventually(t, func() bool {
				_, err := s.readTask(ctx, taskID)
				return status.IsNotFoundError(err)
			}, 5*time.Second, 10*time.Millisecond, "task was not deleted")
		})
	}
}

func TestLeaseReconnect_BeforeOldStreamIsCleanedUp(t *testing.T) {
	for _, testCase := range []struct {
		name     string
		props    map[string]string
		shutdown bool
	}{
		{
			name:  "retries enabled",
			props: map[string]string{},
		},
		{
			name:  "retries disabled",
			props: map[string]string{platform.RetryPropertyName: "false"},
		},
		{
			name:     "scheduler shutting down",
			props:    map[string]string{},
			shutdown: true,
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			env, ctx := getEnv(t, &schedulerOpts{}, "user1")
			s := env.GetSchedulerService().(*SchedulerServer)
			holder := newFakeExecutorWithId(ctx, t, "holder", env.GetSchedulerClient())
			holder.Register()
			taskID := scheduleTask(ctx, t, env, testCase.props)
			holder.WaitForTask(taskID)
			lease := holder.Claim(taskID)
			holder.ResetTasks()

			reconnectedLease, err := holder.Reconnect(taskID, lease.leaseID)
			require.NoError(t, err)
			require.NotEmpty(t, reconnectedLease.leaseID)
			require.NotEqual(t, lease.leaseID, reconnectedLease.leaseID)

			if testCase.shutdown {
				// During shutdown, the old stream's cleanup preserves its
				// reconnect token. It must still leave the new lease alone.
				env.GetHealthChecker().Shutdown()
				select {
				case <-s.shutdownCtx.Done():
				case <-time.After(5 * time.Second):
					require.FailNow(t, "scheduler did not start shutting down")
				}
			}

			// Close the old stream after the reconnect. Receiving EOF waits
			// for its deferred cleanup to finish before checking the new lease.
			require.NoError(t, lease.stream.CloseSend())
			_, err = lease.stream.Recv()
			require.ErrorIs(t, err, io.EOF)

			holder.EnsureTaskNotReceived(taskID)
			task, err := s.rdb.HGetAll(ctx, s.redisKeyForTask(taskID)).Result()
			require.NoError(t, err)
			require.Equal(t, reconnectedLease.leaseID, task["leaseId"])
			require.Equal(t, "1", task[redisTaskClaimedField])
			require.Equal(t, "1", task[redisTaskAttempCountField])
			require.NoError(t, reconnectedLease.Finalize())
		})
	}
}

func TestLeaseReconnect_OldStreamCleanupAfterNewLeaseReleasedTask(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")
	holder := newFakeExecutorWithId(ctx, t, "holder", env.GetSchedulerClient())
	holder.Register()
	taskID := scheduleTask(ctx, t, env, map[string]string{})
	holder.WaitForTask(taskID)
	lease := holder.Claim(taskID)

	// The executor re-claims the task on a new stream, and then releases it
	// from there, which re-enqueues it.
	reconnectedLease, err := holder.Reconnect(taskID, lease.leaseID)
	require.NoError(t, err)
	holder.ResetTasks()
	require.NoError(t, reconnectedLease.ReEnqueue())
	holder.WaitForTask(taskID)
	holder.ResetTasks()

	// Close the old stream and wait for its cleanup. It should leave the task
	// alone instead of re-enqueueing it again.
	require.NoError(t, lease.stream.CloseSend())
	_, err = lease.stream.Recv()
	require.ErrorIs(t, err, io.EOF)
	holder.EnsureTaskNotReceived(taskID)
}

func TestDeleteTaskForLease_ReturnsNotFoundForFinalizedTask(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")
	s := env.GetSchedulerService().(*SchedulerServer)
	holder := newFakeExecutorWithId(ctx, t, "holder", env.GetSchedulerClient())
	holder.Register()
	taskID := scheduleTask(ctx, t, env, map[string]string{})
	holder.WaitForTask(taskID)
	lease := holder.Claim(taskID)
	require.NoError(t, lease.Finalize())

	// A late cleanup from an old stream finds the task already finalized, and
	// shouldn't go on to fail the execution.
	for _, testCase := range []struct {
		name            string
		expectedLeaseID string
	}{
		{name: "with lease ID", expectedLeaseID: "old-lease-id"},
		{name: "without lease ID"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			err := s.deleteTaskForLease(ctx, taskID, testCase.expectedLeaseID)
			require.True(t, status.IsNotFoundError(err), "unexpected delete error: %v", err)
		})
	}
}

func TestUnclaimTask_ReturnsNotFoundForFinalizedTask(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")
	s := env.GetSchedulerService().(*SchedulerServer)
	holder := newFakeExecutorWithId(ctx, t, "holder", env.GetSchedulerClient())
	holder.Register()
	taskID := scheduleTask(ctx, t, env, map[string]string{})
	holder.WaitForTask(taskID)
	lease := holder.Claim(taskID)
	require.NoError(t, lease.Finalize())

	// A late cleanup from an old stream finds the task already finalized, and
	// shouldn't go on to re-enqueue it.
	err := s.unclaimTask(ctx, taskID, lease.leaseID, "" /*=reconnectToken*/)

	require.True(t, status.IsNotFoundError(err), "unexpected release error: %v", err)
}

// scheduleTaskForGroup schedules a task owned by the given group.
func scheduleTaskForGroup(ctx context.Context, t *testing.T, env environment.Env, groupID string) string {
	req := newScheduleRequest(ctx, t, env, scheduleOpts{})
	req.Metadata.TaskGroupId = groupID
	_, err := env.GetSchedulerService().ScheduleTask(ctx, req)
	require.NoError(t, err)
	return req.GetTaskId()
}

// configureLeaseTaskGroupCheck installs an experiment that can exempt task owner groups.
func configureLeaseTaskGroupCheck(t *testing.T, enforce bool, excludedGroupIDs []string) {
	defaultVariant := "off"
	if enforce {
		defaultVariant = "on"
	}
	fp := newTestFlagProvider(t, map[string]memprovider.InMemoryFlag{
		taskAccessCheck.Name(): {
			State:          memprovider.Enabled,
			DefaultVariant: defaultVariant,
			Variants:       map[string]any{"on": true, "off": false},
			ContextEvaluator: targeted(func(ctx openfeature.FlattenedContext) string {
				if groupID, ok := ctx["group_id"].(string); ok && slices.Contains(excludedGroupIDs, groupID) {
					return "off"
				}
				return ""
			}),
		},
	})
	expflag.SetFlagProvider(fp)
	t.Cleanup(func() { expflag.SetFlagProvider(nil) })
}

func TestLeaseTask_GroupCheck(t *testing.T) {
	type experiment struct {
		enforce          bool
		excludedGroupIDs []string
	}
	for _, test := range []struct {
		name string
		// Experiment config, or nil if the experiment is not configured.
		experiment     *experiment
		disableViaFlag bool
		// User the executor authenticates as, or "" for an unauthenticated
		// executor.
		executorUser string
		taskGroupID  string
		wantRejected bool
	}{
		{
			name:         "not configured: caller matches task owner",
			executorUser: "user1",
			taskGroupID:  "group1",
		},
		{
			name:         "not configured: caller is a different group",
			executorUser: "user2",
			taskGroupID:  "group1",
			wantRejected: true,
		},
		{
			name:         "not configured: caller is unauthenticated",
			executorUser: "",
			taskGroupID:  "group1",
			wantRejected: true,
		},
		{
			name:         "not configured: anonymous task is not checked",
			executorUser: "user2",
			taskGroupID:  interfaces.AuthAnonymousUser,
		},
		{
			name:           "disabled via server flag without flagd",
			disableViaFlag: true,
			executorUser:   "user2",
			taskGroupID:    "group1",
		},
		{
			name:         "not enforced: caller is a different group",
			experiment:   &experiment{enforce: false},
			executorUser: "user2",
			taskGroupID:  "group1",
		},
		{
			name:         "enforced: caller matches task owner",
			experiment:   &experiment{enforce: true},
			executorUser: "user1",
			taskGroupID:  "group1",
		},
		{
			name:         "enforced: caller is a different group",
			experiment:   &experiment{enforce: true},
			executorUser: "user2",
			taskGroupID:  "group1",
			wantRejected: true,
		},
		{
			name:         "enforced: caller is unauthenticated",
			experiment:   &experiment{enforce: true},
			executorUser: "",
			taskGroupID:  "group1",
			wantRejected: true,
		},
		{
			name:         "enforced: anonymous task is not checked",
			experiment:   &experiment{enforce: true},
			executorUser: "user2",
			taskGroupID:  interfaces.AuthAnonymousUser,
		},
		{
			name:         "enforced: excluded task owner group is only audited",
			experiment:   &experiment{enforce: true, excludedGroupIDs: []string{"group1"}},
			executorUser: "user2",
			taskGroupID:  "group1",
		},
		{
			name:         "enforced: exclusion of another group does not apply",
			experiment:   &experiment{enforce: true, excludedGroupIDs: []string{"group2"}},
			executorUser: "user2",
			taskGroupID:  "group1",
			wantRejected: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if test.disableViaFlag {
				flags.Set(t, "remote_execution.task_access_check", false)
			}
			if test.experiment != nil {
				configureLeaseTaskGroupCheck(t, test.experiment.enforce, test.experiment.excludedGroupIDs)
			}
			env, ctx := getEnv(t, &schedulerOpts{}, "user1")
			executorCtx := context.Background()
			if test.executorUser != "" {
				executorCtx = authenticatedContext(t, env, test.executorUser)
			}
			executor := newFakeExecutor(executorCtx, t, env.GetSchedulerClient())
			executor.Register()
			taskID := scheduleTaskForGroup(ctx, t, env, test.taskGroupID)
			executor.WaitForTask(taskID)

			lease, err := executor.leaseTask(taskID, "" /*=reconnectToken*/)
			if test.wantRejected {
				require.True(t, status.IsPermissionDeniedError(err), "expected PermissionDenied error, got: %v", err)
				// A rejected lease must not count as an execution attempt,
				// and the task must remain leasable by the task owner.
				persisted, err := env.GetSchedulerService().(*SchedulerServer).readTask(ctx, taskID)
				require.NoError(t, err)
				require.EqualValues(t, 0, persisted.attemptCount)
				owner := newFakeExecutor(authenticatedContext(t, env, "user1"), t, env.GetSchedulerClient())
				ownerLease := owner.Claim(taskID)
				require.NoError(t, ownerLease.Finalize())
			} else {
				require.NoError(t, err)
				require.NotNil(t, lease.task)
				require.NoError(t, lease.Finalize())
			}
		})
	}
}

func TestReEnqueueTask_GroupCheck(t *testing.T) {
	type experiment struct {
		enforce          bool
		excludedGroupIDs []string
	}
	for _, test := range []struct {
		name string
		// Experiment config, or nil if the experiment is not configured.
		experiment     *experiment
		disableViaFlag bool
		// User the re-enqueue request authenticates as, or "" for an
		// unauthenticated request.
		callerUser   string
		taskGroupID  string
		wantRejected bool
	}{
		{
			name:         "not configured: caller is a different group",
			callerUser:   "user2",
			taskGroupID:  "group1",
			wantRejected: true,
		},
		{
			name:         "not configured: caller is unauthenticated",
			callerUser:   "",
			taskGroupID:  "group1",
			wantRejected: true,
		},
		{
			name:           "disabled via server flag without flagd",
			disableViaFlag: true,
			callerUser:     "user2",
			taskGroupID:    "group1",
		},
		{
			name:        "enforced: caller matches task owner",
			experiment:  &experiment{enforce: true},
			callerUser:  "user1",
			taskGroupID: "group1",
		},
		{
			name:         "enforced: caller is a different group",
			experiment:   &experiment{enforce: true},
			callerUser:   "user2",
			taskGroupID:  "group1",
			wantRejected: true,
		},
		{
			name:         "enforced: caller is unauthenticated",
			experiment:   &experiment{enforce: true},
			callerUser:   "",
			taskGroupID:  "group1",
			wantRejected: true,
		},
		{
			name:        "enforced: anonymous task is not checked",
			experiment:  &experiment{enforce: true},
			callerUser:  "user2",
			taskGroupID: interfaces.AuthAnonymousUser,
		},
		{
			name:        "enforced: excluded task owner group is only audited",
			experiment:  &experiment{enforce: true, excludedGroupIDs: []string{"group1"}},
			callerUser:  "user2",
			taskGroupID: "group1",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if test.disableViaFlag {
				flags.Set(t, "remote_execution.task_access_check", false)
			}
			if test.experiment != nil {
				configureLeaseTaskGroupCheck(t, test.experiment.enforce, test.experiment.excludedGroupIDs)
			}
			env, ctx := getEnv(t, &schedulerOpts{}, "user1")
			callerCtx := context.Background()
			if test.callerUser != "" {
				callerCtx = authenticatedContext(t, env, test.callerUser)
			}

			// The task owner's executor leases the task. The re-enqueue
			// request then presents that lease ID under the caller's identity.
			owner := newFakeExecutor(authenticatedContext(t, env, "user1"), t, env.GetSchedulerClient())
			owner.Register()
			taskID := scheduleTaskForGroup(ctx, t, env, test.taskGroupID)
			owner.WaitForTask(taskID)
			lease := owner.Claim(taskID)
			owner.ResetTasks()

			_, err := env.GetSchedulerClient().ReEnqueueTask(callerCtx, &scpb.ReEnqueueTaskRequest{
				TaskId:  taskID,
				LeaseId: lease.leaseID,
				Reason:  "for fun",
			})
			if test.wantRejected {
				require.True(t, status.IsPermissionDeniedError(err), "expected PermissionDenied error, got: %v", err)
				// The claim must not have been released.
				owner.EnsureTaskNotReceived(taskID)
			} else {
				require.NoError(t, err)
				// On a successful re-enqueue the executor receives the task
				// again.
				owner.WaitForTask(taskID)
			}
		})
	}
}

func TestPerKeyLogLimiter(t *testing.T) {
	clock := clockwork.NewFakeClock()
	limiter := newPerKeyLogLimiter(clock, time.Minute)

	require.True(t, limiter.allow("group1"))
	require.False(t, limiter.allow("group1"), "repeat within the interval is suppressed")
	require.True(t, limiter.allow("group2"), "keys are limited independently")

	clock.Advance(time.Minute - time.Second)
	require.False(t, limiter.allow("group1"))
	clock.Advance(time.Second)
	require.True(t, limiter.allow("group1"), "allowed again once the interval has passed")
	require.False(t, limiter.allow("group1"))
}

func TestLeaseTask_RefreshToken(t *testing.T) {
	for _, tc := range []struct {
		name string
		// Error returned for the GitHub token request.
		tokenErr         error
		wantEnvOverrides []string
	}{
		{
			name:             "token set",
			wantEnvOverrides: []string{ci_runner_env.BuildBuddyAPIKeyEnvVarName + "=user1", "REPO_TOKEN=fresh-token"},
		},
		{
			name:             "GitHub app not linked",
			tokenErr:         status.NotFoundError("GitHub app installation not found"),
			wantEnvOverrides: []string{ci_runner_env.BuildBuddyAPIKeyEnvVarName + "=user1"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fp := newTestFlagProvider(t, map[string]memprovider.InMemoryFlag{})
			expflag.SetFlagProvider(fp)
			t.Cleanup(func() { expflag.SetFlagProvider(nil) })

			env, ctx := getEnv(t, &schedulerOpts{}, "user1")
			env.SetExperimentFlagProvider(fp)
			env.SetGitHubAppService(&fakeGitHubAppService{app: &fakeGitHubApp{token: "fresh-token", err: tc.tokenErr}})
			fe := newFakeExecutor(ctx, t, env.GetSchedulerClient())
			fe.supportsExperimentFlags = true
			fe.Register()
			taskID := scheduleCIRunnerTask(ctx, t, env, "group1", "user1" /*=apiKey*/, map[string]string{})
			fe.WaitForTask(taskID)

			lease := fe.Claim(taskID)
			defer lease.Finalize()

			envOverrides := strings.Split(lease.task.GetPlatformOverrides().GetProperties()[0].GetValue(), ",")
			require.ElementsMatch(t, tc.wantEnvOverrides, envOverrides)
			// The task should get experiment flags whether or not it gets a
			// token.
			require.NotEmpty(t, lease.task.GetExperimentFlags())
		})
	}
}

func TestLeaseTask_RefreshToken_FailureFailsLease(t *testing.T) {
	for _, tc := range []struct {
		name            string
		props           map[string]string
		wantTaskDeleted bool
	}{
		{
			name:  "retries enabled",
			props: map[string]string{},
		},
		{
			name:            "retries disabled",
			props:           map[string]string{platform.RetryPropertyName: "false"},
			wantTaskDeleted: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, ctx := getEnv(t, &schedulerOpts{}, "user1")
			s := env.GetSchedulerService().(*SchedulerServer)
			env.SetGitHubAppService(&fakeGitHubAppService{app: &fakeGitHubApp{err: status.InternalError("GitHub is down")}})
			fe := newFakeExecutor(ctx, t, env.GetSchedulerClient())
			fe.Register()
			taskID := scheduleCIRunnerTask(ctx, t, env, "group1", "user1" /*=apiKey*/, tc.props)
			fe.WaitForTask(taskID)
			fe.ResetTasks()

			_, err := fe.leaseTask(taskID, "" /*=reconnectToken*/)
			require.True(t, status.IsUnavailableError(err), "unexpected lease error: %v", err)

			// The scheduler treats the failed lease as a failed attempt, so
			// it deletes the task if retries are disabled and offers it to
			// executors again otherwise.
			_, err = s.readTask(ctx, taskID)
			if tc.wantTaskDeleted {
				require.True(t, status.IsNotFoundError(err), "unexpected read error: %v", err)
				return
			}
			require.NoError(t, err)
			fe.WaitForTask(taskID)
		})
	}
}

func TestLeaseReconnect_SkipsTokenRefresh(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")
	app := &fakeGitHubApp{token: "fresh-token"}
	env.SetGitHubAppService(&fakeGitHubAppService{app: app})
	fe := newFakeExecutor(ctx, t, env.GetSchedulerClient())
	fe.Register()
	taskID := scheduleCIRunnerTask(ctx, t, env, "group1", "user1" /*=apiKey*/, map[string]string{})
	fe.WaitForTask(taskID)
	lease := fe.Claim(taskID)

	// The executor is already running the task, so it should keep its lease
	// across a reconnect even while token requests fail.
	app.err = status.InternalError("GitHub is down")
	reconnectedLease, err := fe.Reconnect(taskID, lease.leaseID)
	require.NoError(t, err)
	err = reconnectedLease.Finalize()
	require.NoError(t, err)
}

func TestSchedulingDelay_NoDelay(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")

	fe1 := newFakeExecutorWithId(ctx, t, "1", env.GetSchedulerClient())
	fe2 := newFakeExecutorWithId(ctx, t, "2", env.GetSchedulerClient())
	fe1.Register()
	fe2.Register()

	taskID := scheduleTask(ctx, t, env, map[string]string{})

	fe1.WaitForTaskWithDelay(taskID, 0*time.Second)
	fe2.WaitForTaskWithDelay(taskID, 0*time.Second)
}

func TestSchedulingDelay_DelayTooSmall(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")

	fe1 := newFakeExecutorWithId(ctx, t, "1", env.GetSchedulerClient())
	fe2 := newFakeExecutorWithId(ctx, t, "2", env.GetSchedulerClient())
	fe1.Register()
	fe2.Register()

	taskID := scheduleTask(ctx, t, env, map[string]string{"runner-recycling-max-wait": "-1s"})

	fe1.WaitForTaskWithDelay(taskID, 0*time.Second)
	fe2.WaitForTaskWithDelay(taskID, 0*time.Second)
}

func TestSchedulingDelay_NoPreferredExecutors(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")

	fe1 := newFakeExecutorWithId(ctx, t, "1", env.GetSchedulerClient())
	fe2 := newFakeExecutorWithId(ctx, t, "2", env.GetSchedulerClient())
	fe1.Register()
	fe2.Register()

	taskID := scheduleTask(ctx, t, env, map[string]string{"runner-recycling-max-wait": "5s"})

	fe1.WaitForTaskWithDelay(taskID, 0*time.Second)
	fe2.WaitForTaskWithDelay(taskID, 0*time.Second)
}

func TestSchedulingDelay_DelayTooLarge(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{preferredExecutors: []string{"2"}}, "user1")

	fe1 := newFakeExecutorWithId(ctx, t, "1", env.GetSchedulerClient())
	fe2 := newFakeExecutorWithId(ctx, t, "2", env.GetSchedulerClient())
	fe1.Register()
	fe2.Register()

	taskID := scheduleTask(ctx, t, env, map[string]string{"runner-recycling-max-wait": "1h"})

	fe1.WaitForTaskWithDelay(taskID, 5*time.Second)
	fe2.WaitForTaskWithDelay(taskID, 0*time.Second)
}

func TestSchedulingDelay_OnePreferredExecutor(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{preferredExecutors: []string{"2"}}, "user1")

	fe1 := newFakeExecutorWithId(ctx, t, "1", env.GetSchedulerClient())
	fe2 := newFakeExecutorWithId(ctx, t, "2", env.GetSchedulerClient())
	fe1.Register()
	fe2.Register()

	taskID := scheduleTask(ctx, t, env, map[string]string{"runner-recycling-max-wait": "5s"})

	fe1.WaitForTaskWithDelay(taskID, 5*time.Second)
	fe2.WaitForTaskWithDelay(taskID, 0*time.Second)
}

func TestSchedulingDelay_PreferredExecutorUnhealthy(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{preferredExecutors: []string{"2"}}, "user1")

	fe1 := newFakeExecutorWithId(ctx, t, "1", env.GetSchedulerClient())
	fe2 := newFakeExecutorWithId(ctx, t, "2", env.GetSchedulerClient())
	fe1.Register()
	fe2.Register()
	fe2.markUnhealthy()

	taskID := scheduleTask(ctx, t, env, map[string]string{"runner-recycling-max-wait": "5s"})

	fe2.EnsureTaskNotReceived(taskID)
	fe1.WaitForTaskWithDelay(taskID, 0*time.Second)
}

func TestEnqueueTaskReservation_DoesntOverwriteDelay(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")

	fe1 := newFakeExecutorWithId(ctx, t, "1", env.GetSchedulerClient())
	fe1.Register()

	taskID := enqueueTaskReservation(ctx, t, env, 3*time.Second)

	fe1.WaitForTaskWithDelay(taskID, 3*time.Second)
}

func TestEnqueueTaskReservation_RequiresAppClientIdentity(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")
	enterprise_testenv.AddClientIdentity(t, env, interfaces.ClientIdentityApp)
	scheduler := env.GetSchedulerService().(*SchedulerServer)

	request := func() *scpb.EnqueueTaskReservationRequest {
		return &scpb.EnqueueTaskReservationRequest{
			TaskId:   "task-id",
			TaskSize: &scpb.TaskSize{},
			SchedulingMetadata: &scpb.SchedulingMetadata{
				Os:   defaultOS,
				Arch: defaultArch,
			},
		}
	}
	contextWithIdentity := func(client string) context.Context {
		identityService := env.GetClientIdentityService()
		header, err := identityService.NewIdentityHeader(&interfaces.ClientIdentity{
			Origin: interfaces.ClientIdentityInternalOrigin,
			Client: client,
		}, time.Minute)
		require.NoError(t, err)
		incomingCtx := metadata.NewIncomingContext(ctx, metadata.Pairs(authutil.ClientIdentityHeaderName, header))
		validatedCtx, err := identityService.ValidateIncomingIdentity(incomingCtx)
		require.NoError(t, err)
		return validatedCtx
	}

	_, err := scheduler.EnqueueTaskReservation(ctx, request())
	require.True(t, status.IsPermissionDeniedError(err))

	_, err = scheduler.EnqueueTaskReservation(contextWithIdentity(interfaces.ClientIdentityExecutor), request())
	require.True(t, status.IsPermissionDeniedError(err))

	_, err = scheduler.EnqueueTaskReservation(contextWithIdentity(interfaces.ClientIdentityApp), request())
	require.True(t, status.IsUnavailableError(err))

	localClient := &schedulerClient{localServer: scheduler}
	_, err = localClient.EnqueueTaskReservation(ctx, request())
	require.True(t, status.IsUnavailableError(err))
}

func TestCancelTaskReservation_RequiresAppClientIdentity(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")
	enterprise_testenv.AddClientIdentity(t, env, interfaces.ClientIdentityApp)
	scheduler := env.GetSchedulerService().(*SchedulerServer)

	request := func() *scpb.CancelTaskReservationRequest {
		return &scpb.CancelTaskReservationRequest{TaskId: "task-id", ExecutorId: "executor-id"}
	}
	contextWithIdentity := func(client string) context.Context {
		identityService := env.GetClientIdentityService()
		header, err := identityService.NewIdentityHeader(&interfaces.ClientIdentity{
			Origin: interfaces.ClientIdentityInternalOrigin,
			Client: client,
		}, time.Minute)
		require.NoError(t, err)
		incomingCtx := metadata.NewIncomingContext(ctx, metadata.Pairs(authutil.ClientIdentityHeaderName, header))
		validatedCtx, err := identityService.ValidateIncomingIdentity(incomingCtx)
		require.NoError(t, err)
		return validatedCtx
	}

	_, err := scheduler.CancelTaskReservation(ctx, request())
	require.True(t, status.IsPermissionDeniedError(err))

	_, err = scheduler.CancelTaskReservation(contextWithIdentity(interfaces.ClientIdentityExecutor), request())
	require.True(t, status.IsPermissionDeniedError(err))

	// The executor isn't connected to this app, which is not an error.
	_, err = scheduler.CancelTaskReservation(contextWithIdentity(interfaces.ClientIdentityApp), request())
	require.NoError(t, err)
}

func TestCancelOnRemoteExecutor_PeerReturnsUnimplemented(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")
	scheduler := env.GetSchedulerService().(*SchedulerServer)

	// A peer app that predates CancelTaskReservation answers it with
	// Unimplemented, as apps on older versions do during a rollout.
	calls := make(chan string, 1)
	peer := grpc.NewServer(grpc.UnknownServiceHandler(func(srv any, stream grpc.ServerStream) error {
		method, _ := grpc.MethodFromServerStream(stream)
		calls <- method
		return status.UnimplementedErrorf("unknown method %s", method)
	}))
	lis, err := net.Listen("tcp", "localhost:0")
	require.NoError(t, err)
	go peer.Serve(lis)
	t.Cleanup(peer.Stop)

	node := &executionNode{
		ExecutionNode:     &scpb.ExecutionNode{ExecutorId: "executor-id"},
		schedulerHostPort: lis.Addr().String(),
	}
	// Best effort: the error is logged and dropped.
	scheduler.cancelOnRemoteExecutor(ctx, node, "task-id")

	// The scheduler caches the peer connection and never closes it; close it
	// so the test doesn't leak its goroutines.
	conn, err := scheduler.schedulerClientCache.conns.Get(node.schedulerHostPort)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	// The peer handled the call before the client got its response.
	select {
	case method := <-calls:
		require.Equal(t, "/scheduler.Scheduler/CancelTaskReservation", method)
	default:
		require.FailNow(t, "CancelTaskReservation did not reach the peer")
	}
}

func TestEnqueueTaskReservation_Exists(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")

	fe := newFakeExecutor(ctx, t, env.GetSchedulerClient())
	fe.Register()

	taskID := scheduleTask(ctx, t, env, map[string]string{platform.RetryPropertyName: "false"})
	fe.WaitForTask(taskID)
	lease := fe.Claim(taskID)

	resp, err := env.GetSchedulerClient().TaskExists(ctx, &scpb.TaskExistsRequest{TaskId: taskID})

	require.Nil(t, err)
	require.True(t, resp.GetExists())

	lease.Finalize()

	resp, err = env.GetSchedulerClient().TaskExists(ctx, &scpb.TaskExistsRequest{TaskId: taskID})

	require.Nil(t, err)
	require.False(t, resp.GetExists())
}

func TestAuthorizeTaskWrites(t *testing.T) {
	for _, tc := range []struct {
		name           string
		taskGroupID    string
		caller         string
		clientIdentity bool
		callerClient   string
		unknownTask    bool
		wantErr        func(error) bool
	}{
		{name: "same group", taskGroupID: "group1", caller: "user1"},
		{name: "other group", taskGroupID: "group1", caller: "user2", wantErr: status.IsPermissionDeniedError},
		{name: "unauthenticated", taskGroupID: "group1", wantErr: status.IsPermissionDeniedError},
		{name: "anonymous task", caller: "user2"},
		{name: "unknown task", caller: "user1", unknownTask: true, wantErr: status.IsNotFoundError},
		{name: "anonymous task from executor", clientIdentity: true, callerClient: interfaces.ClientIdentityExecutor},
		{name: "anonymous task from workflow", clientIdentity: true, callerClient: interfaces.ClientIdentityWorkflow, wantErr: status.IsPermissionDeniedError},
		{name: "anonymous task from group", clientIdentity: true, caller: "user2", wantErr: status.IsPermissionDeniedError},
		{name: "group task with client identity", taskGroupID: "group1", clientIdentity: true, caller: "user1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, ctx := getEnv(t, &schedulerOpts{}, "user1")
			if tc.clientIdentity {
				enterprise_testenv.AddClientIdentity(t, env, interfaces.ClientIdentityApp)
			}
			fe := newFakeExecutor(ctx, t, env.GetSchedulerClient())
			fe.Register()

			req := newScheduleRequest(ctx, t, env, scheduleOpts{})
			req.GetMetadata().TaskGroupId = tc.taskGroupID
			_, err := env.GetSchedulerService().ScheduleTask(ctx, req)
			require.NoError(t, err)

			callerCtx := context.Background()
			if tc.caller != "" {
				callerCtx, err = env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(callerCtx, tc.caller)
				require.NoError(t, err)
			}
			if tc.callerClient != "" {
				identityService := env.GetClientIdentityService()
				header, err := identityService.NewIdentityHeader(&interfaces.ClientIdentity{
					Origin: interfaces.ClientIdentityInternalOrigin,
					Client: tc.callerClient,
				}, time.Minute)
				require.NoError(t, err)
				incomingCtx := metadata.NewIncomingContext(callerCtx, metadata.Pairs(authutil.ClientIdentityHeaderName, header))
				callerCtx, err = identityService.ValidateIncomingIdentity(incomingCtx)
				require.NoError(t, err)
			}
			taskID := req.GetTaskId()
			if tc.unknownTask {
				taskID = "unknown-task"
			}
			err = env.GetSchedulerService().AuthorizeTaskWrites(callerCtx, taskID)
			if tc.wantErr == nil {
				require.NoError(t, err)
			} else {
				require.True(t, tc.wantErr(err), "AuthorizeTaskWrites error: %v", err)
			}
		})
	}
}

func TestPublishOperation_TaskOwnership(t *testing.T) {
	for _, tc := range []struct {
		name            string
		anonymousTask   bool
		publisher       string
		publisherClient string
		cancelTask      bool
		wantErr         func(error) bool
	}{
		{name: "task JWT"},
		{name: "other group", publisher: "user2", wantErr: status.IsPermissionDeniedError},
		{name: "cancelled task", cancelTask: true, wantErr: status.IsNotFoundError},
		{name: "anonymous task from executor", anonymousTask: true, publisherClient: interfaces.ClientIdentityExecutor},
		{name: "anonymous task from workflow", anonymousTask: true, publisherClient: interfaces.ClientIdentityWorkflow, wantErr: status.IsPermissionDeniedError},
		{name: "anonymous task from group", anonymousTask: true, publisher: "user2", wantErr: status.IsPermissionDeniedError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, ctx := getEnv(t, &schedulerOpts{clientIdentity: tc.anonymousTask}, "user1")
			fe := newFakeExecutor(ctx, t, env.GetSchedulerClient())
			fe.node.Pool = "defaultPoolName"
			fe.Register()
			taskCtx := ctx
			if tc.anonymousTask {
				taskCtx = context.Background()
			}

			cacheCtx, err := prefix.AttachUserPrefixToContext(taskCtx, env.GetAuthenticator())
			require.NoError(t, err)
			cd, err := cachetools.UploadProtoToCAS(cacheCtx, env.GetCache(), "", repb.DigestFunction_SHA256, &repb.Command{Arguments: []string{"test"}})
			require.NoError(t, err)
			ad, err := cachetools.UploadProtoToCAS(cacheCtx, env.GetCache(), "", repb.DigestFunction_SHA256, &repb.Action{CommandDigest: cd})
			require.NoError(t, err)
			executeStream, err := env.GetRemoteExecutionClient().Execute(taskCtx, &repb.ExecuteRequest{ActionDigest: ad, DigestFunction: repb.DigestFunction_SHA256})
			require.NoError(t, err)
			op, err := executeStream.Recv()
			require.NoError(t, err)
			taskID := op.GetName()
			fe.WaitForTask(taskID)
			lease := fe.Claim(taskID)

			publishCtx := context.Background()
			if jwt := lease.task.GetJwt(); jwt != "" {
				publishCtx = metadata.AppendToOutgoingContext(publishCtx, authutil.ContextTokenStringKey, jwt)
			}
			if tc.publisher != "" {
				publishCtx = authenticatedContext(t, env, tc.publisher)
			}
			if tc.publisherClient != "" {
				header, err := env.GetClientIdentityService().NewIdentityHeader(&interfaces.ClientIdentity{
					Origin: interfaces.ClientIdentityInternalOrigin,
					Client: tc.publisherClient,
				}, time.Minute)
				require.NoError(t, err)
				publishCtx = metadata.AppendToOutgoingContext(publishCtx, authutil.ClientIdentityHeaderName, header)
			}
			if tc.cancelTask {
				_, _, err := env.GetSchedulerService().CancelTask(ctx, taskID)
				require.NoError(t, err)
			}

			executingOp, err := operation.Assemble(taskID, operation.Metadata(repb.ExecutionStage_EXECUTING, ad), nil)
			require.NoError(t, err)
			publishStream, err := env.GetRemoteExecutionClient().PublishOperation(publishCtx)
			require.NoError(t, err)
			_ = publishStream.Send(executingOp)
			_, err = publishStream.CloseAndRecv()
			if tc.wantErr == nil {
				require.NoError(t, err)
			} else {
				require.True(t, tc.wantErr(err), "PublishOperation error: %v", err)
			}
		})
	}
}

func TestScheduleTask_DeletesTaskOnEnqueueFailure(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")

	// Don't register any executors, so enqueuing task reservations will fail
	// with an "No registered executors" error.
	req := newScheduleRequest(ctx, t, env, scheduleOpts{})
	_, err := env.GetSchedulerService().ScheduleTask(ctx, req)
	require.Error(t, err)

	resp, err := env.GetSchedulerClient().TaskExists(ctx, &scpb.TaskExistsRequest{TaskId: req.GetTaskId()})
	require.NoError(t, err)
	require.False(t, resp.GetExists())
}

func TestEnqueueTaskReservation_RoutingConfig(t *testing.T) {
	for _, tc := range []struct {
		name          string
		routingConfig *scpb.RoutingConfig

		expectRoutedToHosts   []string
		expectSchedulingError bool
	}{
		{
			name: "RequiredRoutingConfig_MatchesExecutorSubset_ShouldRouteOnlyToSubset",
			routingConfig: &scpb.RoutingConfig{
				HostnamePattern: "ex1",
				BestEffort:      false,
			},
			expectRoutedToHosts: []string{"ex1"},
		},
		{
			name: "RequiredRoutingConfig_PatternMatchesNoExecutors_ShouldFail",
			routingConfig: &scpb.RoutingConfig{
				HostnamePattern: "nonexistent-executor-pattern",
				BestEffort:      false,
			},
			expectSchedulingError: true,
		},
		{
			name: "BestEffortRoutingConfig_MatchesExecutorSubset_ShouldRouteOnlyToSubset",
			routingConfig: &scpb.RoutingConfig{
				HostnamePattern: "ex1",
				BestEffort:      true,
			},
			expectRoutedToHosts: []string{"ex1"},
		},
		{
			name: "BestEffortRoutingConfig_PatternMatchesNoExecutors_ShouldRouteToAllExecutors",
			routingConfig: &scpb.RoutingConfig{
				HostnamePattern: "nonexistent-executor-pattern",
				BestEffort:      true,
			},
			expectRoutedToHosts: []string{"ex1", "ex2"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, ctx := getEnv(t, &schedulerOpts{}, "user1")

			ex1 := newFakeExecutor(ctx, t, env.GetSchedulerClient())
			ex1.node.Host = "ex1"
			ex1.Register()
			ex2 := newFakeExecutor(ctx, t, env.GetSchedulerClient())
			ex2.node.Host = "ex2"
			ex2.Register()

			req := newScheduleRequest(ctx, t, env, scheduleOpts{})
			req.Metadata.RoutingConfig = tc.routingConfig
			_, err := env.GetSchedulerService().ScheduleTask(ctx, req)
			if tc.expectSchedulingError {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)

			for _, ex := range []*fakeExecutor{ex1, ex2} {
				if slices.Contains(tc.expectRoutedToHosts, ex.node.GetHost()) {
					msg := ex.NextSchedulerMessage()
					require.Equal(t, req.GetTaskId(), msg.GetEnqueueTaskReservationRequest().GetTaskId())
				} else {
					ex.EnsureNoSchedulerMessage()
				}
			}
		})
	}
}

func TestAskForMoreWork_OnlyEnqueuesTasksThatFitOnNode(t *testing.T) {
	// Disable unclaimedTasks cache to simulate the TTL expiring immediately
	// for the purposes of this test.
	flags.Set(t, "remote_execution.unclaimed_tasks_cache_ttl", 0*time.Second)

	clock := clockwork.NewFakeClock()
	env, ctx := getEnv(t, &schedulerOpts{options: Options{Clock: clock}}, "user1")

	// Register two nodes with different capacities.
	largeExecutor := newFakeExecutorWithId(ctx, t, "large", env.GetSchedulerClient())
	largeExecutor.node.AssignableMilliCpu = 32_000
	largeExecutor.Register()

	smallExecutor := newFakeExecutorWithId(ctx, t, "small", env.GetSchedulerClient())
	smallExecutor.node.AssignableMilliCpu = 1000
	smallExecutor.Register()

	var rsp *scpb.RegisterAndStreamWorkResponse

	// Schedule a task that only fits on largeExecutor.
	taskID := scheduleTask(ctx, t, env, map[string]string{"EstimatedCPU": "8000m"})
	// Ensure the task was enqueued on largeExecutor, but don't have
	// largeExecutor claim the task, so that it's eligible to be enqueued
	// as part of AskForMoreWork.
	rsp = <-largeExecutor.schedulerMessages
	require.Equal(t, taskID, rsp.GetEnqueueTaskReservationRequest().GetTaskId())

	// Now have largeExecutor ask for more work. The scheduler should enqueue
	// the unclaimed task.
	largeExecutor.Send(&scpb.RegisterAndStreamWorkRequest{
		AskForMoreWorkRequest: &scpb.AskForMoreWorkRequest{},
	})
	// Make sure we get an EnqueueTaskReservationRequest. The scheduler doesn't
	// know what tasks are currently enqueued on largeExecutor, so it's fair
	// to expect the task to be enqueued again.
	// Note: we don't expect an AskForMoreWorkResponse here - the scheduler only
	// sends a response to increase the client backoff after enqueuing 0 tasks.
	rsp = <-largeExecutor.schedulerMessages
	require.Equal(t, taskID, rsp.GetEnqueueTaskReservationRequest().GetTaskId())

	// Have smallExecutor ask for more work now. The scheduler should not
	// schedule any work on smallExecutor because the task doesn't fit. It
	// should only reply with an AskForMoreWorkResponse to increase the client
	// backoff.
	smallExecutor.Send(&scpb.RegisterAndStreamWorkRequest{
		AskForMoreWorkRequest: &scpb.AskForMoreWorkRequest{},
	})
	rsp = <-smallExecutor.schedulerMessages
	require.Greater(t, rsp.GetAskForMoreWorkResponse().GetDelay().AsDuration(), time.Duration(0))
}

func TestAskForMoreWork_RespectRequestedExecutorID(t *testing.T) {
	clock := clockwork.NewFakeClock()
	env, ctx := getEnv(t, &schedulerOpts{options: Options{Clock: clock}}, "user1")

	// Register two nodes.
	executor1 := newFakeExecutorWithId(ctx, t, "n1", env.GetSchedulerClient())
	executor1.node.AssignableMilliCpu = 1000
	executor1.Register()

	executor2 := newFakeExecutorWithId(ctx, t, "n2", env.GetSchedulerClient())
	executor2.node.AssignableMilliCpu = 1000
	executor2.Register()

	var rsp *scpb.RegisterAndStreamWorkResponse

	// Schedule a task on executor1.
	taskID := scheduleTask(ctx, t, env, map[string]string{"debug-executor-id": "n1"})
	// Ensure the task was enqueued on executor1, but don't have
	// executor1 claim the task, so that it's eligible to be enqueued
	// as part of AskForMoreWork.
	rsp = <-executor1.schedulerMessages
	require.Equal(t, taskID, rsp.GetEnqueueTaskReservationRequest().GetTaskId())

	// Have executor2 ask for more work now. The scheduler should not
	// schedule any work on executor2 because the task specifically requested
	// executor1. It should only reply with an AskForMoreWorkResponse to increase
	// the client backoff.
	executor2.Send(&scpb.RegisterAndStreamWorkRequest{
		AskForMoreWorkRequest: &scpb.AskForMoreWorkRequest{},
	})
	rsp = <-executor2.schedulerMessages
	require.Greater(t, rsp.GetAskForMoreWorkResponse().GetDelay().AsDuration(), time.Duration(0))
}

func TestSampleUnclaimedTasks(t *testing.T) {
	for _, testCase := range []struct {
		name     string
		poolSize int
		count    int
	}{
		{name: "empty pool", count: 3},
		{name: "zero count", poolSize: 5},
		{name: "single task", poolSize: 1, count: 1},
		{name: "partial sample", poolSize: 5, count: 3},
		{name: "whole pool", poolSize: 5, count: 5},
		{name: "count exceeds pool", poolSize: 5, count: 10},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			tasks := []string{"a", "b", "c", "d", "e"}[:testCase.poolSize]
			clock := clockwork.NewFakeClock()
			np := &nodePool{
				clock:                clock,
				unclaimedTasks:       slices.Clone(tasks),
				unclaimedTasksExpiry: clock.Now().Add(time.Minute),
			}

			// Repeated requests must return distinct IDs from the pool, capped
			// at the number available, without removing tasks from future samples.
			for range 20 {
				sample, err := np.SampleUnclaimedTasks(t.Context(), testCase.count)
				require.NoError(t, err)
				require.Len(t, sample, min(testCase.count, len(tasks)))
				require.Subset(t, tasks, sample)
				slices.Sort(sample)
				require.Equal(t, len(sample), len(slices.Compact(sample)))

				// Callers own the returned slice, so changing a sample must not
				// alter the IDs available to subsequent requests.
				if len(sample) > 0 {
					sample[0] = "modified"
				}
			}
			sample, err := np.SampleUnclaimedTasks(t.Context(), len(tasks))
			require.NoError(t, err)
			require.ElementsMatch(t, tasks, sample)
		})
	}
}

func TestSampleUnclaimedTasks_Concurrent(t *testing.T) {
	for _, testCase := range []struct {
		name     string
		cacheTTL time.Duration
	}{
		{name: "cache enabled", cacheTTL: time.Minute},
		{name: "cache disabled", cacheTTL: 0},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			rdb := testredis.Start(t).Client()
			t.Cleanup(func() { rdb.Close() })
			clock := clockwork.NewFakeClock()
			np := &nodePool{
				rdb:                   rdb,
				clock:                 clock,
				unclaimedTasksKeys:    []string{"unclaimedTasks/test"},
				unclaimedTasksTTL:     testCase.cacheTTL,
				unclaimedTasksJanitor: newUnclaimedTasksJanitor(rdb, clock),
			}
			tasks := []string{"a", "b", "c", "d", "e"}
			for _, task := range tasks {
				require.NoError(t, np.AddUnclaimedTask(t.Context(), task))
			}

			// Concurrent callers may share either a cached list or an in-flight
			// Redis result. Each must receive an independent sample with no repeats.
			type result struct {
				sample []string
				err    error
			}
			results := make(chan result, 100)
			for range cap(results) {
				go func() {
					sample, err := np.SampleUnclaimedTasks(t.Context(), 3)
					results <- result{sample: sample, err: err}
				}()
			}
			for range cap(results) {
				r := <-results
				require.NoError(t, r.err)
				require.Len(t, r.sample, 3)
				require.Subset(t, tasks, r.sample)
				slices.Sort(r.sample)
				require.Len(t, slices.Compact(r.sample), 3)
				r.sample[0] = "modified"
			}
			sample, err := np.SampleUnclaimedTasks(t.Context(), len(tasks))
			require.NoError(t, err)
			require.ElementsMatch(t, tasks, sample)
		})
	}
}

func TestAddUnclaimedTask_SetsAndRefreshesTTL(t *testing.T) {
	rdb := testredis.Start(t).Client()
	clock := clockwork.NewFakeClock()
	np := &nodePool{
		rdb:                   rdb,
		clock:                 clock,
		unclaimedTasksKeys:    []string{"unclaimedTasks/test"},
		unclaimedTasksJanitor: newUnclaimedTasksJanitor(rdb, clock),
	}
	key := np.unclaimedTasksKeys[0]

	require.NoError(t, np.AddUnclaimedTask(t.Context(), "first"))
	ttl, err := rdb.TTL(t.Context(), key).Result()
	require.NoError(t, err)
	require.Greater(t, ttl, unclaimedTaskSetTTL-time.Minute)

	// Adding to an existing set must renew its TTL before returning.
	require.NoError(t, rdb.Expire(t.Context(), key, time.Minute).Err())
	require.NoError(t, np.AddUnclaimedTask(t.Context(), "second"))
	ttl, err = rdb.TTL(t.Context(), key).Result()
	require.NoError(t, err)
	require.Greater(t, ttl, unclaimedTaskSetTTL-time.Minute)
}

func TestUnclaimedTasksJanitor(t *testing.T) {
	flags.Set(t, "remote_execution.unclaimed_tasks_set_max_size", 3)
	// Use a fake clock so that the janitor waits forever after being woken
	// up, letting the test decide when its passes run.
	env, _ := getEnv(t, &schedulerOpts{options: Options{Clock: clockwork.NewFakeClock()}}, "")
	s := env.GetSchedulerService().(*SchedulerServer)
	rdb := env.GetRemoteExecutionRedisClient()
	np := s.getOrCreatePool(nodePoolKey{os: defaultOS, arch: defaultArch, pool: "defaultPoolName"})
	key := np.unclaimedTasksKeys[0]

	// Add a task older than the max age, followed by more new tasks than the
	// set can hold.
	staleScore := float64(time.Now().Add(-unclaimedTaskMaxAge - time.Minute).Unix())
	err := rdb.ZAdd(t.Context(), key, &redis.Z{Member: "stale", Score: staleScore}).Err()
	require.NoError(t, err)
	for i := range 5 {
		err := np.AddUnclaimedTask(t.Context(), fmt.Sprintf("task-%d", i))
		require.NoError(t, err)
	}

	// Adding tasks sets the TTL but leaves trimming to the janitor.
	tasks, err := rdb.ZRange(t.Context(), key, 0, -1).Result()
	require.NoError(t, err)
	require.Equal(t, []string{"stale", "task-0", "task-1", "task-2", "task-3", "task-4"}, tasks)
	ttl, err := rdb.TTL(t.Context(), key).Result()
	require.NoError(t, err)
	require.Greater(t, ttl, time.Duration(0))

	// Removing the TTL lets us check that the janitor does not set it.
	require.NoError(t, rdb.Persist(t.Context(), key).Err())
	// A janitor pass removes the stale task and the oldest tasks beyond the
	// max set size.
	err = s.unclaimedTasksJanitor.clean(t.Context())
	require.NoError(t, err)
	tasks, err = rdb.ZRange(t.Context(), key, 0, -1).Result()
	require.NoError(t, err)
	require.Equal(t, []string{"task-2", "task-3", "task-4"}, tasks)
	ttl, err = rdb.TTL(t.Context(), key).Result()
	require.NoError(t, err)
	require.Equal(t, time.Duration(-1), ttl)

	// Without new tasks added through AddUnclaimedTask, the next pass skips
	// the set, so a stale entry inserted directly is not trimmed.
	err = rdb.ZAdd(t.Context(), key, &redis.Z{Member: "stale", Score: staleScore}).Err()
	require.NoError(t, err)
	err = s.unclaimedTasksJanitor.clean(t.Context())
	require.NoError(t, err)
	score, err := rdb.ZScore(t.Context(), key, "stale").Result()
	require.NoError(t, err)
	require.Equal(t, staleScore, score)
}

func TestUnclaimedTasksSharding(t *testing.T) {
	for _, testCase := range []struct {
		name         string
		shardCount   int
		expectedKeys []string
	}{
		{
			name:         "single shard uses unsharded key",
			shardCount:   1,
			expectedKeys: []string{"unclaimedTasks/GR1-linux-amd64-pool"},
		},
		{
			name:       "multiple shards",
			shardCount: 3,
			expectedKeys: []string{
				"unclaimedTasks/0/GR1-linux-amd64-pool",
				"unclaimedTasks/1/GR1-linux-amd64-pool",
				"unclaimedTasks/2/GR1-linux-amd64-pool",
			},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			flags.Set(t, "remote_execution.unclaimed_tasks_shard_count", testCase.shardCount)
			flags.Set(t, "remote_execution.unclaimed_tasks_cache_ttl", 0*time.Second)
			rdb := testredis.Start(t).Client()
			t.Cleanup(func() { rdb.Close() })
			env := testenv.GetTestEnv(t)
			env.SetRemoteExecutionRedisClient(rdb)
			np := newNodePool(env, nodePoolKey{groupID: "GR1", os: "linux", arch: "amd64", pool: "pool"}, newUnclaimedTasksJanitor(rdb, env.GetClock()))

			// Add enough tasks that every shard receives some of them.
			var tasks []string
			for i := range 30 {
				tasks = append(tasks, fmt.Sprintf("task-%d", i))
			}
			for _, task := range tasks {
				require.NoError(t, np.AddUnclaimedTask(t.Context(), task))
			}

			// Each task should be stored in exactly one of the expected keys,
			// and no shard should be left empty.
			keys, err := rdb.Keys(t.Context(), "unclaimedTasks/*").Result()
			require.NoError(t, err)
			require.ElementsMatch(t, testCase.expectedKeys, keys)
			var stored []string
			for _, key := range testCase.expectedKeys {
				members, err := rdb.ZRange(t.Context(), key, 0, -1).Result()
				require.NoError(t, err)
				require.NotEmpty(t, members)
				stored = append(stored, members...)
			}
			require.ElementsMatch(t, tasks, stored)

			// A sample large enough to hold every task should collect tasks
			// from all shards.
			sample, err := np.SampleUnclaimedTasks(t.Context(), len(tasks))
			require.NoError(t, err)
			require.ElementsMatch(t, tasks, sample)

			// Removing tasks should remove them from whichever shard they were
			// added to, so they no longer show up in samples.
			for _, task := range tasks[:10] {
				require.NoError(t, np.RemoveUnclaimedTask(t.Context(), task))
			}
			sample, err = np.SampleUnclaimedTasks(t.Context(), len(tasks))
			require.NoError(t, err)
			require.ElementsMatch(t, tasks[10:], sample)
		})
	}
}

func TestUnclaimedTasksSharding_MaxSize(t *testing.T) {
	flags.Set(t, "remote_execution.unclaimed_tasks_shard_count", 3)
	flags.Set(t, "remote_execution.unclaimed_tasks_set_max_size", 2)
	rdb := testredis.Start(t).Client()
	t.Cleanup(func() { rdb.Close() })
	env := testenv.GetTestEnv(t)
	env.SetRemoteExecutionRedisClient(rdb)
	janitor := newUnclaimedTasksJanitor(rdb, env.GetClock())
	np := newNodePool(env, nodePoolKey{os: "linux", arch: "amd64", pool: "pool"}, janitor)

	// Add many more tasks than the max size, so that every shard is over it.
	for i := range 30 {
		require.NoError(t, np.AddUnclaimedTask(t.Context(), fmt.Sprintf("task-%d", i)))
	}

	// The max size applies to each shard, so a janitor pass should trim each
	// of the 3 shards down to the max size.
	err := janitor.clean(t.Context())
	require.NoError(t, err)
	for _, key := range np.unclaimedTasksKeys {
		size, err := rdb.ZCard(t.Context(), key).Result()
		require.NoError(t, err)
		require.Equal(t, int64(2), size)
	}
}

func TestUnclaimedTasksSharding_FailedShard(t *testing.T) {
	flags.Set(t, "remote_execution.unclaimed_tasks_shard_count", 3)
	flags.Set(t, "remote_execution.unclaimed_tasks_cache_ttl", 0*time.Second)
	rdb := testredis.Start(t).Client()
	t.Cleanup(func() { rdb.Close() })
	env := testenv.GetTestEnv(t)
	env.SetRemoteExecutionRedisClient(rdb)
	np := newNodePool(env, nodePoolKey{os: "linux", arch: "amd64", pool: "pool"}, newUnclaimedTasksJanitor(rdb, env.GetClock()))

	// Add enough tasks that every shard receives some of them.
	var tasks []string
	for i := range 30 {
		task := fmt.Sprintf("task-%d", i)
		tasks = append(tasks, task)
		require.NoError(t, np.AddUnclaimedTask(t.Context(), task))
	}

	// Make reads of the first shard fail, as if its Redis shard were down.
	failedKey := np.unclaimedTasksKeys[0]
	failedKeys := []string{failedKey}
	rdb.AddHook(testredis.Hook{
		AfterProcessPipelineFunc: func(ctx context.Context, cmds []redis.Cmder) error {
			for _, cmd := range cmds {
				if cmd.Name() != "zrange" {
					continue
				}
				if key, ok := cmd.Args()[1].(string); ok && slices.Contains(failedKeys, key) {
					cmd.SetErr(errors.New("redis shard is down"))
				}
			}
			return nil
		},
	})

	// Sampling should still return the tasks stored in the other shards.
	var expected []string
	for _, task := range tasks {
		if np.unclaimedTasksKey(task) != failedKey {
			expected = append(expected, task)
		}
	}
	sample, err := np.SampleUnclaimedTasks(t.Context(), len(tasks))
	require.NoError(t, err)
	require.ElementsMatch(t, expected, sample)

	// If reads of every shard fail, sampling should return an error rather
	// than an empty sample.
	failedKeys = np.unclaimedTasksKeys
	_, err = np.SampleUnclaimedTasks(t.Context(), len(tasks))
	require.Error(t, err)
}

func BenchmarkSampleUnclaimedTasks(b *testing.B) {
	for _, testCase := range []struct {
		name     string
		poolSize int
	}{
		{name: "10k tasks", poolSize: 10_000},
		{name: "100k tasks", poolSize: 100_000},
	} {
		b.Run(testCase.name, func(b *testing.B) {
			// Use execution IDs in the format generated by the execution server.
			// ID generation is outside the timed loop so only sampling is measured.
			gen := digest.RandomGenerator(0)
			tasks := make([]string, testCase.poolSize)
			for i := range tasks {
				d, _, err := gen.RandomDigestBuf(142)
				require.NoError(b, err)
				tasks[i] = digest.NewCASResourceName(d, "benchmark-instance", repb.DigestFunction_SHA256).NewUploadString()
			}
			clock := clockwork.NewFakeClock()
			np := &nodePool{
				clock:                clock,
				unclaimedTasks:       tasks,
				unclaimedTasksExpiry: clock.Now().Add(time.Minute),
			}
			b.ReportAllocs()
			for b.Loop() {
				_, err := np.SampleUnclaimedTasks(b.Context(), tasksToEnqueueOnJoin)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestAskForMoreWork_CachesResultsToReduceRedisLoad(t *testing.T) {
	for _, testCase := range []struct {
		name                string
		cacheTTL            time.Duration
		expectedZrangeCount int64
	}{
		{
			name:                "should dedupe ZRANGE calls within cache TTL",
			cacheTTL:            time.Duration(1 * time.Minute),
			expectedZrangeCount: 1,
		},
		{
			name:     "should issue individual ZRANGE requests if cache TTL is disabled",
			cacheTTL: 0,
			// 1 request on registration + 1 for each AskForMoreWorkRequest
			expectedZrangeCount: 11,
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			flags.Set(t, "remote_execution.unclaimed_tasks_cache_ttl", testCase.cacheTTL)

			clock := clockwork.NewFakeClock()
			env, ctx := getEnv(t, &schedulerOpts{options: Options{Clock: clock}}, "user1")
			zrangeCounter := testredis.NewCommandCounter("ZRANGE")
			env.GetRemoteExecutionRedisClient().AddHook(zrangeCounter)

			executor := newFakeExecutorWithId(ctx, t, "large", env.GetSchedulerClient())
			executor.Register()

			// Register an executor and have it ask for more work several times.
			for range 10 {
				executor.Send(&scpb.RegisterAndStreamWorkRequest{
					AskForMoreWorkRequest: &scpb.AskForMoreWorkRequest{},
				})
				<-executor.schedulerMessages
			}

			require.Equal(t, testCase.expectedZrangeCount, zrangeCounter.Count())

			// After advancing past cache TTL and issuing one more
			// AskForMoreWorkRequest, we should expect to see more ZRANGE calls.
			clock.Advance(testCase.cacheTTL + 1*time.Nanosecond)

			executor.Send(&scpb.RegisterAndStreamWorkRequest{
				AskForMoreWorkRequest: &scpb.AskForMoreWorkRequest{},
			})
			<-executor.schedulerMessages
			require.Equal(t, testCase.expectedZrangeCount+1, zrangeCounter.Count())
		})
	}

}

// registerLabeledExecutorPair registers two executors whose labels differ.
// executor1 has foo=1,bar=2; executor2 has foo=a,bar=2. Used by tests that
// want a "matching" executor and a "non-matching" executor for tasks that
// request labels foo=1,bar=2.
func registerLabeledExecutorPair(ctx context.Context, t *testing.T, env environment.Env) (executor1, executor2 *fakeExecutor) {
	executor1 = newFakeExecutorWithId(ctx, t, "n1", env.GetSchedulerClient())
	executor1.node.AssignableMilliCpu = 1000
	executor1.node.Labels = map[string]string{"foo": "1", "bar": "2"}
	executor1.Register()

	executor2 = newFakeExecutorWithId(ctx, t, "n2", env.GetSchedulerClient())
	executor2.node.AssignableMilliCpu = 1000
	executor2.node.Labels = map[string]string{"foo": "a", "bar": "2"}
	executor2.Register()
	return executor1, executor2
}

// assertLabelsHonored asserts that a task with debug-executor-labels matching
// only executor1 was enqueued on executor1 and that executor2's AskForMoreWork
// gets only a backoff response (no task), proving the labels filtered.
func assertLabelsHonored(t *testing.T, taskID string, executor1, executor2 *fakeExecutor) {
	rsp := <-executor1.schedulerMessages
	require.Equal(t, taskID, rsp.GetEnqueueTaskReservationRequest().GetTaskId())

	executor2.Send(&scpb.RegisterAndStreamWorkRequest{
		AskForMoreWorkRequest: &scpb.AskForMoreWorkRequest{},
	})
	rsp = <-executor2.schedulerMessages
	require.Greater(t, rsp.GetAskForMoreWorkResponse().GetDelay().AsDuration(), time.Duration(0))
}

// assertLabelsIgnored asserts that a task with debug-executor-labels was
// scheduled without filtering, so both executors received an enqueue
// reservation (probesPerTask=3 > 2 executors).
func assertLabelsIgnored(taskID string, executor1, executor2 *fakeExecutor) {
	executor1.WaitForTask(taskID)
	executor2.WaitForTask(taskID)
}

// When the debug_executor_labels_key flag is unset, anyone can use
// debug-executor-labels without supplying a key.
func TestAskForMoreWork_RespectDebugExecutorLabels(t *testing.T) {
	clock := clockwork.NewFakeClock()
	env, ctx := getEnv(t, &schedulerOpts{options: Options{Clock: clock}}, "user1")

	executor1, executor2 := registerLabeledExecutorPair(ctx, t, env)

	taskID := scheduleTask(ctx, t, env, map[string]string{"debug-executor-labels": "foo=1,bar=2"})
	assertLabelsHonored(t, taskID, executor1, executor2)
}

// When the flag is set and the request supplies a matching key, labels are
// honored.
func TestAskForMoreWork_DebugExecutorLabels_ValidKey(t *testing.T) {
	clock := clockwork.NewFakeClock()
	env, ctx := getEnv(t, &schedulerOpts{options: Options{Clock: clock}}, "user1")
	flags.Set(t, "remote_execution.debug_executor_labels_key", "shh")

	executor1, executor2 := registerLabeledExecutorPair(ctx, t, env)

	taskID := scheduleTask(ctx, t, env, map[string]string{
		"debug-executor-labels":     "foo=1,bar=2",
		"debug-executor-labels-key": "shh",
	})
	assertLabelsHonored(t, taskID, executor1, executor2)
}

// When the flag is set and the request supplies the wrong key, the labels are
// ignored entirely.
func TestAskForMoreWork_DebugExecutorLabels_WrongKey(t *testing.T) {
	clock := clockwork.NewFakeClock()
	env, ctx := getEnv(t, &schedulerOpts{options: Options{Clock: clock}}, "user1")
	flags.Set(t, "remote_execution.debug_executor_labels_key", "shh")

	executor1, executor2 := registerLabeledExecutorPair(ctx, t, env)

	taskID := scheduleTask(ctx, t, env, map[string]string{
		"debug-executor-labels":     "foo=1,bar=2",
		"debug-executor-labels-key": "wrong",
	})
	assertLabelsIgnored(taskID, executor1, executor2)
}

// When the flag is set and the request omits the key, the labels are ignored
// entirely.
func TestAskForMoreWork_DebugExecutorLabels_MissingKey(t *testing.T) {
	clock := clockwork.NewFakeClock()
	env, ctx := getEnv(t, &schedulerOpts{options: Options{Clock: clock}}, "user1")
	flags.Set(t, "remote_execution.debug_executor_labels_key", "shh")

	executor1, executor2 := registerLabeledExecutorPair(ctx, t, env)

	taskID := scheduleTask(ctx, t, env, map[string]string{"debug-executor-labels": "foo=1,bar=2"})
	assertLabelsIgnored(taskID, executor1, executor2)
}

// registerIsolationTypeExecutorPair registers two executors in the same pool,
// one supporting only OCI isolation and the other supporting only firecracker
// isolation.
func registerIsolationTypeExecutorPair(ctx context.Context, t *testing.T, env environment.Env) (ociExecutor, firecrackerExecutor *fakeExecutor) {
	ociExecutor = newFakeExecutorWithId(ctx, t, "oci", env.GetSchedulerClient())
	ociExecutor.node.SupportedIsolationTypes = []string{"oci"}
	ociExecutor.Register()

	firecrackerExecutor = newFakeExecutorWithId(ctx, t, "firecracker", env.GetSchedulerClient())
	firecrackerExecutor.node.SupportedIsolationTypes = []string{"firecracker"}
	firecrackerExecutor.Register()
	return ociExecutor, firecrackerExecutor
}

func TestScheduleTask_RespectsRequestedIsolationType(t *testing.T) {
	// Disable the unclaimed tasks cache so that the scheduled task is
	// immediately visible to AskForMoreWork and to executors joining the pool.
	flags.Set(t, "remote_execution.unclaimed_tasks_cache_ttl", 0*time.Second)
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")

	ociExecutor, firecrackerExecutor := registerIsolationTypeExecutorPair(ctx, t, env)

	// Schedule a task requesting firecracker isolation. Only the firecracker
	// executor can run it, so the initial reservation should go there and the
	// OCI executor should get nothing, even though probesPerTask exceeds the
	// number of compatible executors.
	taskID := scheduleTask(ctx, t, env, map[string]string{"workload-isolation-type": "firecracker"})
	nextReservation(t, firecrackerExecutor, taskID)
	ociExecutor.EnsureTaskNotReceived(taskID)

	// The task is unclaimed, so it's eligible for work stealing. The OCI
	// executor asking for more work should only get a backoff response, not
	// the task.
	ociExecutor.Send(&scpb.RegisterAndStreamWorkRequest{
		AskForMoreWorkRequest: &scpb.AskForMoreWorkRequest{},
	})
	rsp := ociExecutor.NextSchedulerMessage()
	require.Nil(t, rsp.GetEnqueueTaskReservationRequest())
	require.Greater(t, rsp.GetAskForMoreWorkResponse().GetDelay().AsDuration(), time.Duration(0))

	// The firecracker executor asking for more work should be offered the
	// unclaimed task again.
	firecrackerExecutor.Send(&scpb.RegisterAndStreamWorkRequest{
		AskForMoreWorkRequest: &scpb.AskForMoreWorkRequest{},
	})
	nextReservation(t, firecrackerExecutor, taskID)

	// Executors joining the pool are eagerly offered unclaimed tasks. A new
	// OCI executor should not be offered the task, but a new firecracker
	// executor should.
	ociExecutor2 := newFakeExecutorWithId(ctx, t, "oci2", env.GetSchedulerClient())
	ociExecutor2.node.SupportedIsolationTypes = []string{"oci"}
	ociExecutor2.Register()
	ociExecutor2.EnsureTaskNotReceived(taskID)

	firecrackerExecutor2 := newFakeExecutorWithId(ctx, t, "firecracker2", env.GetSchedulerClient())
	firecrackerExecutor2.node.SupportedIsolationTypes = []string{"firecracker"}
	firecrackerExecutor2.Register()
	nextReservation(t, firecrackerExecutor2, taskID)
}

func TestScheduleTask_NoRequestedIsolationType_RunsOnAnyExecutor(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")

	ociExecutor, firecrackerExecutor := registerIsolationTypeExecutorPair(ctx, t, env)

	// Schedule a task that doesn't request an isolation type. Either executor
	// can run it using its own default, so both should receive a reservation
	// (probesPerTask exceeds the number of executors).
	taskID := scheduleTask(ctx, t, env, map[string]string{})
	ociExecutor.WaitForTask(taskID)
	firecrackerExecutor.WaitForTask(taskID)
}

func TestScheduleTask_ExecutorWithUnknownIsolationTypes(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")

	// Register an executor that doesn't report its supported isolation types,
	// as older executor versions don't, alongside one that only supports OCI.
	unknownExecutor := newFakeExecutorWithId(ctx, t, "unknown", env.GetSchedulerClient())
	unknownExecutor.Register()
	ociExecutor := newFakeExecutorWithId(ctx, t, "oci", env.GetSchedulerClient())
	ociExecutor.node.SupportedIsolationTypes = []string{"oci"}
	ociExecutor.Register()

	// Schedule a task requesting firecracker isolation. The scheduler can't
	// tell whether the executor with unknown isolation types supports it, so
	// that executor is not filtered out and should get the reservation, while
	// the OCI executor should be filtered out.
	taskID := scheduleTask(ctx, t, env, map[string]string{"workload-isolation-type": "firecracker"})
	unknownExecutor.WaitForTask(taskID)
	ociExecutor.EnsureTaskNotReceived(taskID)
}

func TestScheduleTask_NoExecutorSupportsRequestedIsolationType(t *testing.T) {
	env, ctx := getEnv(t, &schedulerOpts{}, "user1")

	ociExecutor := newFakeExecutorWithId(ctx, t, "oci", env.GetSchedulerClient())
	ociExecutor.node.SupportedIsolationTypes = []string{"oci"}
	ociExecutor.Register()

	// Schedule a task requesting firecracker isolation when the only executor
	// in the pool supports OCI. Scheduling should fail with an error naming
	// the unsupported isolation type, rather than enqueueing the task on an
	// executor that would reject it.
	req := newScheduleRequest(ctx, t, env, scheduleOpts{props: map[string]string{"workload-isolation-type": "firecracker"}})
	_, err := env.GetSchedulerService().ScheduleTask(ctx, req)
	require.True(t, status.IsUnavailableError(err), "expected Unavailable error, got: %v", err)
	require.Contains(t, err.Error(), `support workload isolation type "firecracker"`)
	ociExecutor.EnsureTaskNotReceived(req.GetTaskId())
}

func TestGetExecutionNodes(t *testing.T) {
	clock := clockwork.NewFakeClock()
	env, ctx := getEnv(t, &schedulerOpts{options: Options{Clock: clock}}, "user1")
	enterprise_testauth.Configure(t, env)

	// Register several nodes with different IDs
	for _, hostID := range []string{"z", "m", "a"} {
		executor := newFakeExecutorWithId(ctx, t, hostID, env.GetSchedulerClient())
		executor.Register()
	}

	u := enterprise_testauth.CreateRandomUser(t, env, "org1.invalid")
	g := u.Groups[0].Group
	groupID := g.GroupID

	auther := env.GetAuthenticator().(*testauth.TestAuthenticator)
	authCtx, err := auther.WithAuthenticatedUser(ctx, u.UserID)
	require.NoError(t, err)

	rsp, err := env.GetSchedulerService().GetExecutionNodes(authCtx, &scpb.GetExecutionNodesRequest{
		RequestContext: &ctxpb.RequestContext{
			GroupId: groupID,
		},
	})
	require.NoError(t, err)

	// Ensure that executors are sorted by host id.
	for i, executor := range rsp.GetExecutor() {
		if i > 0 {
			last := rsp.GetExecutor()[i-1]
			require.GreaterOrEqual(t, executor.GetNode().GetHost(), last.GetNode().GetHost())
		}
	}
}

func TestExecutorPoolSet(t *testing.T) {
	clock := clockwork.NewFakeClock()
	env, ctx := getEnv(t, &schedulerOpts{options: Options{Clock: clock}}, "user1")
	s := env.GetSchedulerService().(*SchedulerServer)
	rdb := env.GetRemoteExecutionRedisClient()
	hsetCounter := testredis.NewCommandCounter("HSET")
	saddCounter := testredis.NewCommandCounter("SADD")
	rdb.AddHook(hsetCounter)
	rdb.AddHook(saddCounter)

	poolKey := nodePoolKey{os: defaultOS, arch: defaultArch}
	setKey := s.redisKeyForExecutorPools(poolKey.groupID)
	requirePoolInSet := func() {
		require.Eventually(t, func() bool {
			ok, err := rdb.SIsMember(ctx, setKey, poolKey.redisPoolKey()).Result()
			return err == nil && ok
		}, 10*time.Second, 10*time.Millisecond)
	}

	// The pool is added to the set when its first executor connects.
	executor := newFakeExecutor(ctx, t, env.GetSchedulerClient())
	executor.Register()
	requirePoolInSet()

	// Check-ins update the pool hash but not the set.
	hsetsBefore := hsetCounter.Count()
	saddsBefore := saddCounter.Count()
	for range 3 {
		executor.Send(&scpb.RegisterAndStreamWorkRequest{
			RegisterExecutorRequest: &scpb.RegisterExecutorRequest{Node: executor.node},
		})
	}
	// The scheduler handles a stream's requests in order, so the check-ins
	// are done once it answers this one.
	executor.Send(&scpb.RegisterAndStreamWorkRequest{
		AskForMoreWorkRequest: &scpb.AskForMoreWorkRequest{},
	})
	<-executor.schedulerMessages
	require.GreaterOrEqual(t, hsetCounter.Count()-hsetsBefore, int64(3))
	require.Equal(t, saddsBefore, saddCounter.Count())

	// The periodic refresh rebuilds a lost set.
	require.NoError(t, rdb.Del(ctx, setKey).Err())
	clock.Advance(executorPoolSetRefreshInterval)
	requirePoolInSet()
}

// testUpgradeDetector prompts an upgrade when an executor is more than 10
// minor versions behind the newest version, escalating at 20.
func testUpgradeDetector(newest *semver.Version) *upgrade.Detector {
	return upgrade.NewDetector(map[uppb.Prompt_Urgency]upgrade.Trigger{
		uppb.Prompt_LOW:    {MaxLag: semver.MustParse("0.10.0")},
		uppb.Prompt_MEDIUM: {MaxLag: semver.MustParse("0.20.0")},
	}, newest)
}

func TestGetExecutionNodes_UpgradePrompt(t *testing.T) {
	clock := clockwork.NewFakeClock()
	env, ctx := getEnv(t, &schedulerOpts{options: Options{Clock: clock, UpgradeDetector: testUpgradeDetector(semver.MustParse("v2.153.0"))}}, "user1")
	enterprise_testauth.Configure(t, env)

	for id, version := range map[string]string{"a": "v2.153.0", "b": "v2.140.0"} {
		executor := newFakeExecutorWithId(ctx, t, id, env.GetSchedulerClient())
		executor.node.Version = version
		executor.Register()
	}

	u := enterprise_testauth.CreateRandomUser(t, env, "org1.invalid")
	auther := env.GetAuthenticator().(*testauth.TestAuthenticator)
	authCtx, err := auther.WithAuthenticatedUser(ctx, u.UserID)
	require.NoError(t, err)

	rsp, err := env.GetSchedulerService().GetExecutionNodes(authCtx, &scpb.GetExecutionNodesRequest{
		RequestContext: &ctxpb.RequestContext{
			GroupId: u.Groups[0].Group.GroupID,
		},
	})
	require.NoError(t, err)
	require.Len(t, rsp.GetExecutor(), 2)
	require.NotNil(t, rsp.GetUpgradePrompt())
	require.Equal(t, uppb.Prompt_LOW, rsp.GetUpgradePrompt().GetUrgency())
}

func TestGetExecutor(t *testing.T) {
	clock := clockwork.NewFakeClock()
	env, ctx := getEnv(t, &schedulerOpts{options: Options{Clock: clock, UpgradeDetector: testUpgradeDetector(semver.MustParse("v2.153.0"))}}, "user1")
	enterprise_testauth.Configure(t, env)

	for id, version := range map[string]string{"a": "v2.153.0", "b": "v2.140.0"} {
		executor := newFakeExecutorWithId(ctx, t, id, env.GetSchedulerClient())
		executor.node.Version = version
		executor.Register()
	}

	u := enterprise_testauth.CreateRandomUser(t, env, "org1.invalid")
	auther := env.GetAuthenticator().(*testauth.TestAuthenticator)
	authCtx, err := auther.WithAuthenticatedUser(ctx, u.UserID)
	require.NoError(t, err)
	reqCtx := &ctxpb.RequestContext{GroupId: u.Groups[0].Group.GroupID}

	rsp, err := env.GetSchedulerService().GetExecutor(authCtx, &scpb.GetExecutorRequest{
		RequestContext: reqCtx,
		Selector:       &scpb.ExecutorSelector{ExecutorId: "a"},
	})
	require.NoError(t, err)
	require.Equal(t, "a", rsp.GetExecutor().GetNode().GetExecutorId())
	require.Equal(t, "v2.153.0", rsp.GetExecutor().GetNode().GetVersion())
	require.True(t, rsp.GetExecutor().GetIsDefault())
	require.NotNil(t, rsp.GetExecutor().GetLastCheckInTime())
	require.Nil(t, rsp.GetUpgradePrompt())

	rsp, err = env.GetSchedulerService().GetExecutor(authCtx, &scpb.GetExecutorRequest{
		RequestContext: reqCtx,
		Selector:       &scpb.ExecutorSelector{ExecutorId: "b"},
	})
	require.NoError(t, err)
	require.Equal(t, "b", rsp.GetExecutor().GetNode().GetExecutorId())
	require.Equal(t, uppb.Prompt_LOW, rsp.GetUpgradePrompt().GetUrgency())
	require.Contains(t, rsp.GetUpgradePrompt().GetMessage(), "This executor")

	_, err = env.GetSchedulerService().GetExecutor(authCtx, &scpb.GetExecutorRequest{
		RequestContext: reqCtx,
		Selector:       &scpb.ExecutorSelector{ExecutorId: "c"},
	})
	require.True(t, status.IsNotFoundError(err), "expected NotFound, got %v", err)

	_, err = env.GetSchedulerService().GetExecutor(authCtx, &scpb.GetExecutorRequest{
		RequestContext: reqCtx,
	})
	require.True(t, status.IsInvalidArgumentError(err), "expected InvalidArgument, got %v", err)

	_, err = env.GetSchedulerService().GetExecutor(authCtx, &scpb.GetExecutorRequest{
		Selector: &scpb.ExecutorSelector{ExecutorId: "a"},
	})
	require.True(t, status.IsInvalidArgumentError(err), "expected InvalidArgument, got %v", err)
}

func TestGetExecutionNodes_UpgradePrompt_WithinAllowance(t *testing.T) {
	clock := clockwork.NewFakeClock()
	env, ctx := getEnv(t, &schedulerOpts{options: Options{Clock: clock, UpgradeDetector: testUpgradeDetector(semver.MustParse("v2.153.0"))}}, "user1")
	enterprise_testauth.Configure(t, env)

	for id, version := range map[string]string{"a": "v2.153.0", "b": "v2.152.0"} {
		executor := newFakeExecutorWithId(ctx, t, id, env.GetSchedulerClient())
		executor.node.Version = version
		executor.Register()
	}

	u := enterprise_testauth.CreateRandomUser(t, env, "org1.invalid")
	auther := env.GetAuthenticator().(*testauth.TestAuthenticator)
	authCtx, err := auther.WithAuthenticatedUser(ctx, u.UserID)
	require.NoError(t, err)

	rsp, err := env.GetSchedulerService().GetExecutionNodes(authCtx, &scpb.GetExecutionNodesRequest{
		RequestContext: &ctxpb.RequestContext{
			GroupId: u.Groups[0].Group.GroupID,
		},
	})
	require.NoError(t, err)
	require.Len(t, rsp.GetExecutor(), 2)
	require.Nil(t, rsp.GetUpgradePrompt())
}

func TestShutdown_StopsBackgroundGoroutines(t *testing.T) {
	// getEnv checks for leaked goroutines, which catches any goroutines (such
	// as an executor's stream receiver) still running after shutdown.
	env, _ := getEnv(t, &schedulerOpts{}, "user1")
	executor := newFakeExecutor(authenticatedContext(t, env, "user2"), t, env.GetSchedulerClient())
	executor.Register()

	env.GetHealthChecker().Shutdown()
	env.GetHealthChecker().WaitForGracefulShutdown()
}

func TestWatchTaskLiveness(t *testing.T) {
	// Set the check interval far beyond how far the test advances the fake
	// clock, so that the scheduler never checks on its own and the test
	// decides when checks happen.
	flags.Set(t, "remote_execution.task_liveness_check_interval", 999*time.Hour)
	// The scheduler reports a task lost once it has been missing for the
	// lease duration plus grace period, 20s here.
	clock := clockwork.NewFakeClock()
	env, _ := getEnv(t, &schedulerOpts{options: Options{
		Clock:            clock,
		LeaseDuration:    10 * time.Second,
		LeaseGracePeriod: 10 * time.Second,
	}}, "")
	s := env.GetSchedulerService().(*SchedulerServer)
	rdb := env.GetRemoteExecutionRedisClient()
	ctx := t.Context()
	taskKey := s.redisKeyForTask("task1")
	err := rdb.Set(ctx, taskKey, "1", 0).Err()
	require.NoError(t, err)
	lost := s.WatchTaskLiveness(ctx, "task1")
	isLost := func() bool {
		select {
		case <-lost:
			return true
		default:
			return false
		}
	}

	// While the task exists, the scheduler leaves the channel open.
	s.checkTaskLivenessOnce(ctx)
	require.False(t, isLost())

	// After the test deletes the task, the scheduler does not report it lost
	// until it has been missing for 20s, since an executor running it may
	// still publish its final update until it fails a lease renewal.
	err = rdb.Del(ctx, taskKey).Err()
	require.NoError(t, err)
	s.checkTaskLivenessOnce(ctx)
	require.False(t, isLost())
	clock.Advance(19 * time.Second)
	s.checkTaskLivenessOnce(ctx)
	require.False(t, isLost())

	// If the scheduler finds the task again, it restarts the count, so it
	// reports the task lost only after the task has been missing continually
	// for 20s.
	err = rdb.Set(ctx, taskKey, "1", 0).Err()
	require.NoError(t, err)
	s.checkTaskLivenessOnce(ctx)
	err = rdb.Del(ctx, taskKey).Err()
	require.NoError(t, err)
	s.checkTaskLivenessOnce(ctx)
	clock.Advance(19 * time.Second)
	s.checkTaskLivenessOnce(ctx)
	require.False(t, isLost())

	// A failed check also restarts the count, since the scheduler cannot tell
	// whether the task existed at that time. The test makes the check fail by
	// running it with a canceled context.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	s.checkTaskLivenessOnce(canceledCtx)
	s.checkTaskLivenessOnce(ctx)
	clock.Advance(19 * time.Second)
	s.checkTaskLivenessOnce(ctx)
	require.False(t, isLost())

	// Once the task has been missing for 20s, the scheduler reports it lost
	// and stops watching it.
	clock.Advance(time.Second)
	s.checkTaskLivenessOnce(ctx)
	require.True(t, isLost())
	s.livenessMu.Lock()
	defer s.livenessMu.Unlock()
	require.Empty(t, s.livenessWatches)
}

func TestWatchTaskLiveness_StopsWhenWatchersAreDone(t *testing.T) {
	// Enable the check, which is off by default. The fake clock never
	// advances, so the scheduler never runs it on its own.
	flags.Set(t, "remote_execution.task_liveness_check_interval", 999*time.Hour)
	env, _ := getEnv(t, &schedulerOpts{options: Options{Clock: clockwork.NewFakeClock()}}, "")
	s := env.GetSchedulerService().(*SchedulerServer)
	watcherCount := func() int {
		s.livenessMu.Lock()
		defer s.livenessMu.Unlock()
		if w, ok := s.livenessWatches["task1"]; ok {
			return w.watchers
		}
		return 0
	}

	// Two clients watch the same task, so they share a single check.
	ctx1, cancel1 := context.WithCancel(t.Context())
	ctx2, cancel2 := context.WithCancel(t.Context())
	s.WatchTaskLiveness(ctx1, "task1")
	s.WatchTaskLiveness(ctx2, "task1")
	require.Equal(t, 2, watcherCount())

	// The scheduler keeps watching the task until both clients are done.
	cancel1()
	require.Eventually(t, func() bool { return watcherCount() == 1 }, 5*time.Second, time.Millisecond)
	cancel2()
	require.Eventually(t, func() bool { return watcherCount() == 0 }, 5*time.Second, time.Millisecond)
	s.livenessMu.Lock()
	defer s.livenessMu.Unlock()
	require.Empty(t, s.livenessWatches)
}

func TestGetExecutionNodes_UpgradePrompt_MessageNamesNewestVersion(t *testing.T) {
	detector := upgrade.NewDetector(map[uppb.Prompt_Urgency]upgrade.Trigger{
		uppb.Prompt_LOW: {MaxLag: semver.MustParse("0.0.1")},
	}, semver.MustParse("v2.41.0"))
	clock := clockwork.NewFakeClock()
	env, ctx := getEnv(t, &schedulerOpts{options: Options{Clock: clock, UpgradeDetector: detector}}, "user1")
	enterprise_testauth.Configure(t, env)

	executor := newFakeExecutorWithId(ctx, t, "customer", env.GetSchedulerClient())
	executor.node.Version = "v2.40.0"
	executor.Register()

	u := enterprise_testauth.CreateRandomUser(t, env, "org1.invalid")
	auther := env.GetAuthenticator().(*testauth.TestAuthenticator)
	authCtx, err := auther.WithAuthenticatedUser(ctx, u.UserID)
	require.NoError(t, err)

	rsp, err := env.GetSchedulerService().GetExecutionNodes(authCtx, &scpb.GetExecutionNodesRequest{
		RequestContext: &ctxpb.RequestContext{GroupId: u.Groups[0].Group.GroupID},
	})
	require.NoError(t, err)
	require.NotNil(t, rsp.GetUpgradePrompt())
	require.Equal(t, uppb.Prompt_LOW, rsp.GetUpgradePrompt().GetUrgency())
	require.Contains(t, rsp.GetUpgradePrompt().GetMessage(), "2.41.0")
}

func TestGetExecutionNodes_UpgradePrompt_NoNewestVersion(t *testing.T) {
	clock := clockwork.NewFakeClock()
	env, ctx := getEnv(t, &schedulerOpts{options: Options{Clock: clock, UpgradeDetector: testUpgradeDetector(nil)}}, "user1")
	enterprise_testauth.Configure(t, env)

	executor := newFakeExecutorWithId(ctx, t, "old", env.GetSchedulerClient())
	executor.node.Version = "v1.0.0"
	executor.Register()

	u := enterprise_testauth.CreateRandomUser(t, env, "org1.invalid")
	auther := env.GetAuthenticator().(*testauth.TestAuthenticator)
	authCtx, err := auther.WithAuthenticatedUser(ctx, u.UserID)
	require.NoError(t, err)

	rsp, err := env.GetSchedulerService().GetExecutionNodes(authCtx, &scpb.GetExecutionNodesRequest{
		RequestContext: &ctxpb.RequestContext{GroupId: u.Groups[0].Group.GroupID},
	})
	require.NoError(t, err)
	require.Len(t, rsp.GetExecutor(), 1)
	require.Nil(t, rsp.GetUpgradePrompt())
}

func TestGetMostAccurateTaskSize_PreservesFreeDisk(t *testing.T) {
	h := &executorHandle{}
	h.setRegistration(&scpb.ExecutionNode{
		AssignableMemoryBytes: 64_000_000_000,
		AssignableMilliCpu:    32_000,
	})

	defaultDockerDisk := tasksize.DefaultFreeDiskEstimate + tasksize.DockerInFirecrackerAdditionalDiskEstimateBytes
	for _, tc := range []struct {
		name     string
		meta     *scpb.SchedulingMetadata
		wantDisk int64
	}{
		{
			name: "preserves default TaskSize disk when RequestedTaskSize has none",
			meta: &scpb.SchedulingMetadata{
				TaskSize: &scpb.TaskSize{
					EstimatedMemoryBytes:   1_400_000_000,
					EstimatedMilliCpu:      600,
					EstimatedFreeDiskBytes: defaultDockerDisk,
				},
				MeasuredTaskSize: &scpb.TaskSize{
					EstimatedMemoryBytes: 2_000_000_000,
					EstimatedMilliCpu:    1_500,
				},
				RequestedTaskSize: &scpb.TaskSize{},
			},
			wantDisk: defaultDockerDisk,
		},
		{
			name: "falls back to RequestedTaskSize disk when TaskSize disk is zero",
			meta: &scpb.SchedulingMetadata{
				TaskSize: &scpb.TaskSize{
					EstimatedMemoryBytes: 400_000_000,
					EstimatedMilliCpu:    600,
				},
				MeasuredTaskSize: &scpb.TaskSize{
					EstimatedMemoryBytes: 2_000_000_000,
					EstimatedMilliCpu:    1_500,
				},
				RequestedTaskSize: &scpb.TaskSize{
					EstimatedFreeDiskBytes: 5_000_000_000,
				},
			},
			wantDisk: 5_000_000_000,
		},
		{
			name: "uses merged TaskSize disk alongside custom resources",
			meta: &scpb.SchedulingMetadata{
				TaskSize: &scpb.TaskSize{
					EstimatedMemoryBytes:   400_000_000,
					EstimatedMilliCpu:      600,
					EstimatedFreeDiskBytes: 20_000_000_000,
				},
				MeasuredTaskSize: &scpb.TaskSize{
					EstimatedMemoryBytes: 2_000_000_000,
					EstimatedMilliCpu:    1_500,
				},
				RequestedTaskSize: &scpb.TaskSize{
					EstimatedFreeDiskBytes: 20_000_000_000,
					CustomResources:        []*scpb.CustomResource{{Name: "gpu", Value: 1}},
				},
			},
			wantDisk: 20_000_000_000,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := h.getMostAccurateTaskSize(&scpb.EnqueueTaskReservationRequest{
				SchedulingMetadata: tc.meta,
			})
			require.Equal(t, int64(2_000_000_000), got.GetEstimatedMemoryBytes())
			require.Equal(t, int64(1_500), got.GetEstimatedMilliCpu())
			require.Equal(t, tc.wantDisk, got.GetEstimatedFreeDiskBytes())
			require.Empty(t, cmp.Diff(tc.meta.GetRequestedTaskSize().GetCustomResources(), got.GetCustomResources(), protocmp.Transform()))
		})
	}
}
