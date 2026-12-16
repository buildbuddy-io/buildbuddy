package task_router_test

import (
	"context"
	"fmt"
	"math"
	"os"
	"testing"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/experiments"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/scheduling/task_router"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/enterprise_testenv"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/testredis"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testauth"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/util/bazel_request"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/open-feature/go-sdk/openfeature"
	"github.com/open-feature/go-sdk/openfeature/memprovider"
	"github.com/stretchr/testify/require"
	"golang.org/x/exp/slices"

	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	flagd "github.com/open-feature/go-sdk-contrib/providers/flagd/pkg"
	openfeatureTesting "github.com/open-feature/go-sdk/openfeature/testing"
)

// Executor host IDs for use in test cases.
// These match the host IDs returned by sequentiallyNumberedNodes.
const (
	executorHostID1 = "host-7"
	executorHostID2 = "host-42"
)

func TestTaskRouter_RankNodes_Workflows_ReturnsLatestRunnerThatExecutedWorkflow(t *testing.T) {
	// Mark a routable workflow task complete by executor 1.

	env := newTestEnv(t)
	router := newTaskRouter(t, env)
	ctx := withAuthUser(t, context.Background(), env, "US1")
	cmd := &repb.Command{
		Platform: &repb.Platform{
			Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: "true"},
				{Name: "workflow-id", Value: "WF1"},
			},
		},
		Arguments: []string{"./buildbuddy_ci_runner"},
	}
	instanceName := "test-instance"

	router.MarkSucceeded(ctx, nil, cmd, instanceName, executorHostID1)

	nodes := sequentiallyNumberedNodes(100)

	// Task should now be routed to executor 1.

	ranked, _ := router.RankNodes(ctx, nil, cmd, instanceName, nodes)

	requireSameExecutionNodes(t, nodes, ranked)
	require.Equal(t, executorHostID1, ranked[0].GetExecutorHostId())

	// The remaining nodes should be shuffled.
	requireNonSequential(t, ranked[1:])

	// Mark the same task complete by executor 2 as well.

	router.MarkSucceeded(ctx, nil, cmd, instanceName, executorHostID2)

	// Task should now be routed to executor 2, since executor 2 ran the task
	// more recently.

	ranked, _ = router.RankNodes(ctx, nil, cmd, instanceName, nodes)

	requireSameExecutionNodes(t, nodes, ranked)
	require.Equal(t, executorHostID2, ranked[0].GetExecutorHostId())
	requireNonSequential(t, ranked[2:])
}

func TestTaskRouter_RankNodes_RoutesByHostID(t *testing.T) {
	// Mark a routable task complete by executor 1.

	env := newTestEnv(t)
	router := newTaskRouter(t, env)
	ctx := withAuthUser(t, context.Background(), env, "US1")
	cmd := &repb.Command{
		Platform: &repb.Platform{
			Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: "true"},
			},
		},
		OutputPaths: []string{"foo.out"},
	}
	instanceName := "test-instance"

	router.MarkSucceeded(ctx, nil, cmd, instanceName, executorHostID1)

	nodes := sequentiallyNumberedNodes(100)

	// Task should now be routed to executor 1.

	ranked, _ := router.RankNodes(ctx, nil, cmd, instanceName, nodes)

	requireSameExecutionNodes(t, nodes, ranked)
	require.Equal(t, executorHostID1, ranked[0].GetExecutorHostId())
	requireNonSequential(t, ranked[1:])

	// Simulate executor 1 restarting by updating its executor ID but keeping
	// the host ID the same.

	idx := slices.IndexFunc(nodes, func(n interfaces.ExecutionNode) bool {
		return n.GetExecutorHostId() == executorHostID1
	})
	require.NotEqual(t, -1, idx)
	nodes[idx].(*testNode).executorID = "new-executor-id"

	// Task should now be routed to the new node on this restarted host.

	ranked, _ = router.RankNodes(ctx, nil, cmd, instanceName, nodes)

	requireSameExecutionNodes(t, nodes, ranked)
	require.Equal(t, executorHostID1, ranked[0].GetExecutorHostId())
	requireNonSequential(t, ranked[1:])
}

func TestTaskRouter_RankNodes_RemoteSnapshotRunner(t *testing.T) {
	env := newTestEnv(t)
	router := newTaskRouter(t, env)
	ctx := withAuthUser(t, context.Background(), env, "US1")
	cmd := &repb.Command{
		Platform: &repb.Platform{
			Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: "true"},
				{Name: "allow-remote-snapshots", Value: "true"},
				{Name: "runner-recycling-key", Value: "my-box"},
			},
		},
		Arguments: []string{"./bb", "ssh-server"},
	}
	instanceName := "bb-devbox"

	router.MarkSucceeded(ctx, nil, cmd, instanceName, executorHostID1)

	nodes := sequentiallyNumberedNodes(100)
	ranked, _ := router.RankNodes(ctx, nil, cmd, instanceName, nodes)
	requireSameExecutionNodes(t, nodes, ranked)
	require.Equal(t, executorHostID1, ranked[0].GetExecutorHostId())
	requireNonSequential(t, ranked[1:])

	// A runner with a different recycling key should not be routed to the same
	// executor.
	otherCmd := &repb.Command{
		Platform: &repb.Platform{
			Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: "true"},
				{Name: "allow-remote-snapshots", Value: "true"},
				{Name: "runner-recycling-key", Value: "other-box"},
			},
		},
		Arguments: []string{"./bb", "ssh-server"},
	}
	requireNotAlwaysRanked(0, executorHostID1, t, router, ctx, otherCmd, instanceName)
}

func TestTaskRouter_RankNodes_RecyclableRunnerRouterAppliesToCIRunnerAndBox(t *testing.T) {
	testCases := []struct {
		name string
		cmd  *repb.Command
	}{
		{
			name: "CI runner",
			cmd: &repb.Command{
				Arguments: []string{"./buildbuddy_ci_runner"},
				Platform: &repb.Platform{Properties: []*repb.Platform_Property{
					{Name: "recycle-runner", Value: "true"},
					{Name: "allow-remote-snapshots", Value: "true"},
				}},
			},
		},
		{
			name: "box",
			cmd: &repb.Command{
				Arguments: []string{"./bb", "ssh-server"},
				Platform: &repb.Platform{Properties: []*repb.Platform_Property{
					{Name: "recycle-runner", Value: "true"},
					{Name: "allow-remote-snapshots", Value: "true"},
					{Name: "runner-recycling-key", Value: "my-box"},
				}},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			env := newTestEnv(t)
			router := newTaskRouter(t, env)
			ctx := withAuthUser(t, context.Background(), env, "US1")
			instanceName := "test-instance"

			// Neither command has an affinity or persistent-worker routing signal,
			// so only recyclableRunnerRouter can make the executor preferred.
			router.MarkSucceeded(ctx, nil, tc.cmd, instanceName, executorHostID1)
			ranked, numPreferred := router.RankNodes(ctx, nil, tc.cmd, instanceName, sequentiallyNumberedNodes(100))
			require.Equal(t, executorHostID1, ranked[0].GetExecutorHostId())
			require.Greater(t, numPreferred, 0)
		})
	}
}

func TestTaskRouter_RankNodes_AffinityRouting(t *testing.T) {
	env := newTestEnv(t)
	router := newTaskRouter(t, env)
	ctx := withAuthUser(t, context.Background(), env, "US1")
	firstCmd := &repb.Command{
		EnvironmentVariables: []*repb.Command_EnvironmentVariable{
			{Name: "foo", Value: "bar"},
		},
		Arguments:   []string{"gcc", "-c", "dbg", "foo.c"},
		OutputPaths: []string{"/bazel-out/foo.a"},
	}
	instanceName := "test-instance"

	// No executor should be preferred.
	nodes := sequentiallyNumberedNodes(100)
	ranked, numPreferred := router.RankNodes(ctx, nil, firstCmd, instanceName, nodes)
	requireNotAlwaysRanked(0, executorHostID1, t, router, ctx, firstCmd, instanceName)
	requireNonSequential(t, ranked)
	require.Equal(t, 0, numPreferred)

	// Mark the task as complete by executor 1.
	router.MarkSucceeded(ctx, nil, firstCmd, instanceName, executorHostID1)

	secondCmd := &repb.Command{
		EnvironmentVariables: []*repb.Command_EnvironmentVariable{
			{Name: "foo", Value: "baz"},
		},
		Arguments:   []string{"gcc", "-c", "opt", "foo.c"},
		OutputPaths: []string{"/bazel-out/foo.a"},
	}

	// Task should now be routed to executor 1.
	ranked, numPreferred = router.RankNodes(ctx, nil, secondCmd, instanceName, nodes)

	requireSameExecutionNodes(t, nodes, ranked)
	require.Equal(t, executorHostID1, ranked[0].GetExecutorHostId())
	require.Greater(t, numPreferred, 0)
	requireNonSequential(t, ranked[1:])
	require.Equal(t, 1, numPreferred)

	// Mark the task complete by executor 2 as well.
	router.MarkSucceeded(ctx, nil, secondCmd, instanceName, executorHostID2)

	// If the first output is specified as an OutputFile rather than an
	// OutputPath, the routing should still consider this.
	thirdCmd := &repb.Command{
		EnvironmentVariables: []*repb.Command_EnvironmentVariable{
			{Name: "foo", Value: "qux"},
		},
		Arguments:   []string{"gcc", "-c", "opt", "foo.c"},
		OutputFiles: []string{"/bazel-out/foo.a"},
	}

	ranked, numPreferred = router.RankNodes(ctx, nil, thirdCmd, instanceName, nodes)

	// Task should now be routed to executor 2, with executor 1 ranked randomly
	requireSameExecutionNodes(t, nodes, ranked)
	require.Equal(t, executorHostID2, ranked[0].GetExecutorHostId())
	require.Greater(t, numPreferred, 0)
	requireNonSequential(t, ranked[1:])
	require.Equal(t, 1, numPreferred)

	requireNotAlwaysRanked(1, executorHostID1, t, router, ctx, thirdCmd, instanceName)

	// Verify that tasks with a different first output are routed randomly.
	fourthCmd := &repb.Command{
		EnvironmentVariables: []*repb.Command_EnvironmentVariable{
			{Name: "foo", Value: "bar"},
		},
		Arguments:   []string{"gcc", "-c", "dbg", "foo.c"},
		OutputPaths: []string{"/bazel-out/bar.a"},
	}
	requireNotAlwaysRanked(0, executorHostID2, t, router, ctx, fourthCmd, instanceName)

	// Mark the execution as failed on one host and confirm that host is
	// removed from the set of preferred nodes.
	router.MarkFailed(ctx, nil, firstCmd, instanceName, executorHostID1)
	requireNotAlwaysRanked(0, executorHostID1, t, router, ctx, firstCmd, instanceName)
	requireNotAlwaysRanked(0, executorHostID1, t, router, ctx, secondCmd, instanceName)
	requireNotAlwaysRanked(0, executorHostID1, t, router, ctx, thirdCmd, instanceName)

	// Mark the execution as failed on the other host and confirm it's also
	// removed from the set of preferred nodes.
	router.MarkFailed(ctx, nil, firstCmd, instanceName, executorHostID2)
	requireNotAlwaysRanked(0, executorHostID1, t, router, ctx, firstCmd, instanceName)
	requireNotAlwaysRanked(0, executorHostID2, t, router, ctx, firstCmd, instanceName)
	requireNotAlwaysRanked(0, executorHostID1, t, router, ctx, secondCmd, instanceName)
	requireNotAlwaysRanked(0, executorHostID2, t, router, ctx, secondCmd, instanceName)
	requireNotAlwaysRanked(0, executorHostID1, t, router, ctx, thirdCmd, instanceName)
	requireNotAlwaysRanked(0, executorHostID2, t, router, ctx, thirdCmd, instanceName)
}

func TestTaskRouter_RankNodes_AffinityRouting_UsesExperimentSelectedKey(t *testing.T) {
	env := newTestEnv(t)

	const testFlags = `{
	  "$schema": "https://flagd.dev/schema/v0/flags.json",
	  "flags": {
	    "remote_execution.affinity_router_key": {
	      "state": "ENABLED",
	      "variants": {
	        "first_output": "first_output",
	        "package": "package",
	        "target": "target"
	      },
	      "defaultVariant": "first_output",
	      "targeting": {
	        "if": [
	          { "==": [{ "var": "group_id" }, "GR1"] },
	          "target",
	          {
	            "if": [
	              { "==": [{ "var": "group_id" }, "GR2"] },
	              "package",
	              "first_output"
	            ]
	          }
	        ]
	      }
	    }
	  }
	}`
	offlineFlagPath := writeFlagConfig(t, testFlags)
	provider, err := flagd.NewProvider(flagd.WithInProcessResolver(), flagd.WithOfflineFilePath(offlineFlagPath))
	require.NoError(t, err)
	require.NoError(t, openfeature.SetProviderAndWait(provider))
	fp, err := experiments.NewFlagProvider("test")
	require.NoError(t, err)
	env.SetExperimentFlagProvider(fp)

	router := newTaskRouter(t, env)
	nodes := sequentiallyNumberedNodes(100)
	instanceName := "test-instance"
	firstCmd := &repb.Command{
		Arguments:   []string{"go", "tool", "link"},
		OutputPaths: []string{"/bazel-out/k8-fastbuild/bin/foo/libfoo.a"},
	}
	secondCmd := &repb.Command{
		Arguments:   []string{"test-setup.sh"},
		OutputPaths: []string{"/bazel-out/k8-fastbuild/testlogs/foo/foo_test/test.outputs"},
	}

	selectedOrgCtx := withRequestMetadata(withAuthUser(t, context.Background(), env, "US1"), "//foo/bar:foo_lib", "GoLink")
	selectedOrgSameTargetCtx := withRequestMetadata(withAuthUser(t, context.Background(), env, "US1"), "//foo/bar:foo_lib", "TestRunner")
	selectedOrgOtherTargetCtx := withRequestMetadata(withAuthUser(t, context.Background(), env, "US1"), "//foo/bar:foo_test", "TestRunner")
	selectedOrgPackageCtx := withRequestMetadata(withAuthUser(t, context.Background(), env, "US1"), "//foo/bar", "TestRunner")
	selectedOrgOtherPackageCtx := withRequestMetadata(withAuthUser(t, context.Background(), env, "US1"), "//foo/baz:foo_test", "TestRunner")
	router.MarkSucceeded(selectedOrgCtx, nil, firstCmd, instanceName, executorHostID1)
	router.MarkSucceeded(selectedOrgCtx, nil, firstCmd, instanceName, executorHostID2)

	ranked, numPreferred := router.RankNodes(selectedOrgSameTargetCtx, nil, secondCmd, instanceName, nodes)
	require.Equal(t, executorHostID2, ranked[0].GetExecutorHostId())
	require.Greater(t, numPreferred, 0)
	require.Equal(t, executorHostID1, ranked[1].GetExecutorHostId())
	require.Greater(t, numPreferred, 1)
	require.Equal(t, 2, numPreferred)
	requireNonSequential(t, ranked[2:])
	requireNotAlwaysRanked(0, executorHostID1, t, router, selectedOrgOtherTargetCtx, secondCmd, instanceName)
	requireNotAlwaysRanked(0, executorHostID1, t, router, selectedOrgPackageCtx, secondCmd, instanceName)
	requireNotAlwaysRanked(0, executorHostID1, t, router, selectedOrgOtherPackageCtx, secondCmd, instanceName)

	packageOrgCtx := withRequestMetadata(withAuthUser(t, context.Background(), env, "US2"), "//foo/bar:foo_lib", "GoLink")
	packageOrgOtherTargetCtx := withRequestMetadata(withAuthUser(t, context.Background(), env, "US2"), "//foo/bar:foo_test", "TestRunner")
	packageOrgPackageCtx := withRequestMetadata(withAuthUser(t, context.Background(), env, "US2"), "//foo/bar", "TestRunner")
	packageOrgOtherPackageCtx := withRequestMetadata(withAuthUser(t, context.Background(), env, "US2"), "//foo/baz:foo_test", "TestRunner")
	router.MarkSucceeded(packageOrgCtx, nil, firstCmd, instanceName, executorHostID1)
	router.MarkSucceeded(packageOrgCtx, nil, firstCmd, instanceName, executorHostID2)

	ranked, numPreferred = router.RankNodes(packageOrgOtherTargetCtx, nil, secondCmd, instanceName, nodes)
	require.Equal(t, executorHostID2, ranked[0].GetExecutorHostId())
	require.Greater(t, numPreferred, 0)
	require.Equal(t, executorHostID1, ranked[1].GetExecutorHostId())
	require.Greater(t, numPreferred, 1)
	require.Equal(t, 2, numPreferred)
	ranked, _ = router.RankNodes(packageOrgPackageCtx, nil, secondCmd, instanceName, nodes)
	require.Equal(t, executorHostID2, ranked[0].GetExecutorHostId())
	require.Equal(t, executorHostID1, ranked[1].GetExecutorHostId())
	requireNotAlwaysRanked(0, executorHostID1, t, router, packageOrgOtherPackageCtx, secondCmd, instanceName)

	controlOrgCtx := withRequestMetadata(context.Background(), "//foo/bar:foo_lib", "GoLink")
	controlOrgOtherTargetCtx := withRequestMetadata(context.Background(), "//foo/bar:foo_test", "TestRunner")
	router.MarkSucceeded(controlOrgCtx, nil, firstCmd, instanceName, executorHostID1)
	router.MarkSucceeded(controlOrgCtx, nil, firstCmd, instanceName, executorHostID2)

	ranked, numPreferred = router.RankNodes(controlOrgCtx, nil, firstCmd, instanceName, nodes)
	require.Equal(t, executorHostID2, ranked[0].GetExecutorHostId())
	require.Equal(t, 1, numPreferred)
	requireNotAlwaysRanked(0, executorHostID1, t, router, controlOrgOtherTargetCtx, secondCmd, instanceName)
}

func TestTaskRouter_RankNodes_AffinityRouting_TargetKeyFallsBackToFirstOutput(t *testing.T) {
	env := newTestEnv(t)

	testProvider := openfeatureTesting.NewTestProvider()
	testProvider.UsingFlags(t, map[string]memprovider.InMemoryFlag{
		"remote_execution.affinity_router_key": {
			State:          memprovider.Enabled,
			DefaultVariant: "target",
			Variants: map[string]any{
				"target": "target",
			},
		},
	})
	require.NoError(t, openfeature.SetProviderAndWait(testProvider))
	defer testProvider.Cleanup()
	fp, err := experiments.NewFlagProvider("test")
	require.NoError(t, err)
	env.SetExperimentFlagProvider(fp)

	router := newTaskRouter(t, env)
	ctx := withAuthUser(t, context.Background(), env, "US1")
	instanceName := "test-instance"
	firstCmd := &repb.Command{
		OutputPaths: []string{"/bazel-out/k8-fastbuild/bin/foo/libfoo.a"},
	}
	secondCmd := &repb.Command{
		OutputPaths: []string{"/bazel-out/k8-fastbuild/bin/foo/libfoo.a"},
	}
	thirdCmd := &repb.Command{
		OutputPaths: []string{"/bazel-out/k8-fastbuild/testlogs/foo/foo_test/test.outputs"},
	}

	router.MarkSucceeded(ctx, nil, firstCmd, instanceName, executorHostID1)
	router.MarkSucceeded(ctx, nil, firstCmd, instanceName, executorHostID2)

	nodes := sequentiallyNumberedNodes(100)
	ranked, numPreferred := router.RankNodes(ctx, nil, secondCmd, instanceName, nodes)
	require.Equal(t, executorHostID2, ranked[0].GetExecutorHostId())
	require.Equal(t, executorHostID1, ranked[1].GetExecutorHostId())
	require.Equal(t, 2, numPreferred)
	requireNotAlwaysRanked(0, executorHostID1, t, router, ctx, thirdCmd, instanceName)
}

func TestTaskRouter_RankNodes_WeightedByCPU(t *testing.T) {
	env := newTestEnv(t)
	router := newTaskRouter(t, env)
	ctx := withAuthUser(t, context.Background(), env, "US1")
	instanceName := "test-instance"

	totalCPUMillis := int64(0)
	nodes := make([]interfaces.ExecutionNode, 0)
	nodes = append(nodes, &testNode{1, "1", "h-1", 30_000})
	nodes = append(nodes, &testNode{2, "2", "h-2", 30_000})
	nodes = append(nodes, &testNode{3, "3", "h-3", 30_000})
	nodes = append(nodes, &testNode{4, "4", "h-4", 44_000})
	nodes = append(nodes, &testNode{5, "5", "h-5", 44_000})
	nodes = append(nodes, &testNode{6, "6", "h-6", 44_000})
	nodes = append(nodes, &testNode{7, "7", "h-7", 512_000})
	nodes = append(nodes, &testNode{8, "8", "h-8", 512_000})
	nodes = append(nodes, &testNode{9, "9", "h-9", 512_000})

	for _, node := range nodes {
		totalCPUMillis += node.GetAssignableMilliCpu()
	}

	nodeTasks := make(map[string]int, 0)
	numTasks := 1000
	for i := range numTasks {
		cmd := &repb.Command{
			Arguments:   []string{"gcc", "-c", "dbg", "foo.c", fmt.Sprintf("in-%d.c", i)},
			OutputPaths: []string{"/bazel-out/foo.a"},
		}
		ranked, _ := router.RankNodes(ctx, nil, cmd, instanceName, nodes)
		nodeTasks[ranked[0].GetExecutorId()]++
	}
	// Make sure every executor got *something*.
	for _, numTasks := range nodeTasks {
		require.Greater(t, numTasks, 0)
	}

	// Make sure the number of probes received is roughly proportional
	// to the size of the executor.
	for _, node := range nodes {
		probesReceived := nodeTasks[node.GetExecutorId()]
		shareOfProbes := float64(probesReceived) / float64(numTasks)
		shareOfCPU := float64(node.GetAssignableMilliCpu()) / float64(totalCPUMillis)
		require.Greater(t, math.Ceil(shareOfProbes/shareOfCPU), 0.0)
		require.Less(t, math.Floor(shareOfProbes/shareOfCPU), 2.0)
	}
}

func TestTaskRouter_RankNodes_MultipleExecutorsOnPreferredHost(t *testing.T) {
	env := newTestEnv(t)
	router := newTaskRouter(t, env)
	ctx := withAuthUser(t, context.Background(), env, "US1")
	cmd := &repb.Command{
		Platform: &repb.Platform{
			Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: "true"},
			},
		},
		OutputPaths: []string{"foo.out"},
	}
	instanceName := "test-instance"
	router.MarkSucceeded(ctx, nil, cmd, instanceName, executorHostID1)

	// A second executor lives on the host that ran the task.
	nodes := sequentiallyNumberedNodes(100)
	nodes[0].(*testNode).executorHostID = executorHostID1

	ranked, numPreferred := router.RankNodes(ctx, nil, cmd, instanceName, nodes)

	// Only one of the two executors is preferred; the other is ranked like
	// any other node.
	requireSameExecutionNodes(t, nodes, ranked)
	require.Equal(t, executorHostID1, ranked[0].GetExecutorHostId())
	require.Equal(t, 1, numPreferred)
}

func TestTaskRouter_RankNodes_PreferredHostWithoutExecutor(t *testing.T) {
	env := newTestEnv(t)
	router := newTaskRouter(t, env)
	ctx := withAuthUser(t, context.Background(), env, "US1")
	cmd := &repb.Command{
		Platform: &repb.Platform{
			Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: "true"},
			},
		},
		OutputPaths: []string{"foo.out"},
	}
	instanceName := "test-instance"
	// The host that ran the task has no executor in the pool any more.
	router.MarkSucceeded(ctx, nil, cmd, instanceName, "host-that-left")
	nodes := sequentiallyNumberedNodes(100)

	ranked, numPreferred := router.RankNodes(ctx, nil, cmd, instanceName, nodes)

	requireSameExecutionNodes(t, nodes, ranked)
	require.Equal(t, 0, numPreferred)
}

func TestTaskRouter_RankNodes_OutlierCPUSizes(t *testing.T) {
	env := newTestEnv(t)
	router := newTaskRouter(t, env)
	ctx := withAuthUser(t, context.Background(), env, "US1")

	// Executors report their own size. One that reports a size far out of
	// line with its peers, or no CPU at all, must neither make ranking
	// expensive nor be dropped from the ranking.
	nodes := sequentiallyNumberedNodes(100)
	oversized := nodes[0].(*testNode)
	oversized.milliCPUs = math.MaxInt64
	nodes[1].(*testNode).milliCPUs = 0

	ranked, _ := router.RankNodes(ctx, nil /*=action*/, nil /*=cmd*/, "" /*=instanceName*/, nodes)

	requireSameExecutionNodes(t, nodes, ranked)
	require.Equal(t, oversized.executorID, ranked[0].GetExecutorId())
}

func TestTaskRouter_RankNodes_AffinityRoutingNoOutputs(t *testing.T) {
	env := newTestEnv(t)
	router := newTaskRouter(t, env)
	ctx := withAuthUser(t, context.Background(), env, "US1")
	cmd := &repb.Command{}
	instanceName := "test-instance"

	router.MarkSucceeded(ctx, nil, cmd, instanceName, executorHostID1)

	nodes := sequentiallyNumberedNodes(100)

	// No nodes should be preferred as there are no outputs to route using.
	ranked, _ := router.RankNodes(ctx, nil, cmd, instanceName, nodes)
	requireSameExecutionNodes(t, nodes, ranked)
	requireNonSequential(t, ranked)
	requireNotAlwaysRanked(0, executorHostID1, t, router, ctx, cmd, instanceName)
}

func TestTaskRouter_RankNodes_JustShufflesIfCommandIsNotAvailable(t *testing.T) {
	env := newTestEnv(t)
	router := newTaskRouter(t, env)
	nodes := sequentiallyNumberedNodes(100)
	ctx := withAuthUser(t, context.Background(), env, "US1")
	instanceName := ""

	ranked, _ := router.RankNodes(ctx, nil /*=action*/, nil /*=cmd*/, instanceName, nodes)

	requireReordered(t, nodes, ranked)
}

func TestTaskRouter_MarkSucceeded_DoesNotAffectNonRecyclableTasks(t *testing.T) {
	env := newTestEnv(t)
	router := newTaskRouter(t, env)
	ctx := withAuthUser(t, context.Background(), env, "US1")
	cmd := &repb.Command{}
	instanceName := "test-instance"

	router.MarkSucceeded(ctx, nil, cmd, instanceName, executorHostID1)

	requireNotAlwaysRanked(0, executorHostID1, t, router, ctx, cmd, instanceName)
}

func TestTaskRouter_MarkSucceeded_DoesNotAffectOtherGroups(t *testing.T) {
	env := newTestEnv(t)
	router := newTaskRouter(t, env)
	ctx1 := withAuthUser(t, context.Background(), env, "US1")
	cmd := &repb.Command{
		Platform: &repb.Platform{
			Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: "true"},
			},
		},
	}
	instanceName := "test-instance"

	router.MarkSucceeded(ctx1, nil, cmd, instanceName, executorHostID1)

	ctx2 := withAuthUser(t, context.Background(), env, "US2")

	requireNotAlwaysRanked(0, executorHostID1, t, router, ctx2, cmd, instanceName)
}

func TestTaskRouter_MarkSucceeded_DoesNotAffectOtherRemoteInstances(t *testing.T) {
	env := newTestEnv(t)
	router := newTaskRouter(t, env)
	ctx := withAuthUser(t, context.Background(), env, "US1")
	cmd := &repb.Command{
		Platform: &repb.Platform{
			Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: "true"},
			},
		},
	}
	instanceName1 := "test-instance"

	router.MarkSucceeded(ctx, nil, cmd, instanceName1, executorHostID1)

	instanceName2 := "another-test-instance"

	requireNotAlwaysRanked(0, executorHostID1, t, router, ctx, cmd, instanceName2)
}

func TestTaskRouter_WorkflowGitRefRouting(t *testing.T) {
	env := newTestEnv(t)
	router := newTaskRouter(t, env)
	nodes := sequentiallyNumberedNodes(100)
	ctx := withAuthUser(t, context.Background(), env, "US1")
	instanceName := ""

	// Mark executor1 as having completed a workflow run on the "main" branch.
	mainBranchCmd := &repb.Command{
		Platform: &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: "recycle-runner", Value: "true"},
			{Name: "workflow-id", Value: "WF123"},
		}},
		EnvironmentVariables: []*repb.Command_EnvironmentVariable{
			{Name: "GIT_BRANCH", Value: "main"},
		},
		Arguments: []string{"./buildbuddy_ci_runner"},
	}
	router.MarkSucceeded(ctx, nil, mainBranchCmd, instanceName, executorHostID1)

	// executor1 should now be the preferred executor when running this workflow
	// on the main branch.
	ranked, _ := router.RankNodes(ctx, nil, mainBranchCmd, instanceName, nodes)
	require.Equal(t, executorHostID1, ranked[0].GetExecutorHostId())

	// executor1 should not necessarily be preferred when running this workflow
	// on a different branch.
	prBranchCmd := &repb.Command{
		Platform: &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: "recycle-runner", Value: "true"},
			{Name: "workflow-id", Value: "WF123"},
		}},
		EnvironmentVariables: []*repb.Command_EnvironmentVariable{
			{Name: "GIT_BRANCH", Value: "my-cool-pr"},
		},
		Arguments: []string{"./buildbuddy_ci_runner"},
	}
	requireNotAlwaysRanked(0, executorHostID1, t, router, ctx, prBranchCmd, instanceName)
}

func TestTaskRouter_WorkflowGitRefRouting_DefaultRef(t *testing.T) {
	flags.Set(t, "remote_execution.workflow_default_branch_routing_enabled", true)
	env := newTestEnv(t)
	router := newTaskRouter(t, env)
	nodes := sequentiallyNumberedNodes(100)
	ctx := withAuthUser(t, context.Background(), env, "US1")
	instanceName := ""

	// Mark executor1 as having completed a workflow run on the "main" branch.
	mainBranchCmd := &repb.Command{
		Platform: &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: "recycle-runner", Value: "true"},
			{Name: "workflow-id", Value: "WF123"},
		}},
		EnvironmentVariables: []*repb.Command_EnvironmentVariable{
			{Name: "GIT_BRANCH", Value: "main"},
		},
		Arguments: []string{"./buildbuddy_ci_runner"},
	}
	router.MarkSucceeded(ctx, nil, mainBranchCmd, instanceName, executorHostID1)

	// Even though this workflow is running on a different branch, executor1
	// should be preferred because it ran the workflow on a matching
	// default branch.
	prBranchCmd := &repb.Command{
		Platform: &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: "recycle-runner", Value: "true"},
			{Name: "workflow-id", Value: "WF123"},
		}},
		EnvironmentVariables: []*repb.Command_EnvironmentVariable{
			{Name: "GIT_BRANCH", Value: "my-cool-pr"},
			{Name: "GIT_REPO_DEFAULT_BRANCH", Value: "main"},
		},
		Arguments: []string{"./buildbuddy_ci_runner"},
	}
	ranked, _ := router.RankNodes(ctx, nil, prBranchCmd, instanceName, nodes)
	require.Equal(t, executorHostID1, ranked[0].GetExecutorHostId())
	// Mark executor1 as having completed a workflow run on the pr branch.
	router.MarkSucceeded(ctx, nil, prBranchCmd, instanceName, executorHostID1)

	// Simulate executor2 running a workflow on the "main" branch.
	router.MarkSucceeded(ctx, nil, mainBranchCmd, instanceName, executorHostID2)

	// The router should prioritize routing a workflow for the pr branch to the
	// executor that last ran the pr branch, not the one that last ran the default branch.
	ranked, _ = router.RankNodes(ctx, nil, prBranchCmd, instanceName, nodes)
	require.Equal(t, executorHostID1, ranked[0].GetExecutorHostId())
}

func TestTaskRouter_PersistentWorkerRouterDisabled(t *testing.T) {
	env := newTestEnv(t)

	testProvider := openfeatureTesting.NewTestProvider()
	testProvider.UsingFlags(t, map[string]memprovider.InMemoryFlag{
		"remote_execution.persistent_worker_router_enabled": {
			State:          memprovider.Enabled,
			DefaultVariant: "disabled",
			Variants: map[string]any{
				"enabled":  true,
				"disabled": false,
			},
		},
	})
	require.NoError(t, openfeature.SetProviderAndWait(testProvider))
	defer testProvider.Cleanup()
	fp, err := experiments.NewFlagProvider("test" /*=client*/)
	require.NoError(t, err)
	env.SetExperimentFlagProvider(fp)

	nodes := sequentiallyNumberedNodes(100)

	router := newTaskRouter(t, env)
	ctx := withAuthUser(t, context.Background(), env, "US1")
	instanceName := "test-instance"
	cmd := &repb.Command{
		Platform: &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: "persistentWorkerKey", Value: "PW123"},
		}},
	}
	// Initially, node 0 should not always be ranked first.
	requireNotAlwaysRanked(0, nodes[0].GetExecutorHostId(), t, router, ctx, cmd, instanceName)

	// Mark node 0 as having executed a task with the persistent worker key.
	router.MarkSucceeded(ctx, nil, cmd, instanceName, nodes[0].GetExecutorHostId())

	// Node 0 should not always be ranked first since the persistent worker
	// router is disabled, and no other routers should be applicable either. In
	// particular, the affinity router should not be active since there are no
	// declared output paths.
	requireNotAlwaysRanked(0, nodes[0].GetExecutorHostId(), t, router, ctx, cmd, instanceName)
}

func TestTaskRouter_PersistentWorkerRouterEnabled(t *testing.T) {
	env := newTestEnv(t)

	testProvider := openfeatureTesting.NewTestProvider()
	testProvider.UsingFlags(t, map[string]memprovider.InMemoryFlag{
		"remote_execution.persistent_worker_router_enabled": {
			State:          memprovider.Enabled,
			DefaultVariant: "enabled",
			Variants: map[string]any{
				"enabled":  true,
				"disabled": false,
			},
		},
	})
	require.NoError(t, openfeature.SetProviderAndWait(testProvider))
	defer testProvider.Cleanup()
	fp, err := experiments.NewFlagProvider("test" /*=client*/)
	require.NoError(t, err)
	env.SetExperimentFlagProvider(fp)

	nodes := sequentiallyNumberedNodes(100)

	router := newTaskRouter(t, env)
	ctx := withAuthUser(t, context.Background(), env, "US1")
	instanceName := "test-instance"
	cmd := &repb.Command{
		Platform: &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: "persistentWorkerKey", Value: "PW123"},
		}},
		OutputPaths: []string{"/bazel-out/foo.a"},
	}
	// Initially, node 0 should not always be ranked first.
	requireNotAlwaysRanked(0, nodes[0].GetExecutorHostId(), t, router, ctx, cmd, instanceName)

	// Mark node 0 as having executed a task with the persistent worker key.
	// Do this twice, to indicate that there are 2 pooled runners now available.
	for range 2 {
		router.MarkSucceeded(ctx, nil, cmd, instanceName, nodes[0].GetExecutorHostId())
	}
	// Also mark node 0 as having executed a *failed* task with the persistent
	// worker key. We should add yet another history entry, since (e.g.) with
	// JVM actions, the JVM worker will still be warm/useful after it compiles
	// something with bad syntax etc.
	router.MarkFailed(ctx, nil, cmd, instanceName, nodes[0].GetExecutorHostId())

	// At this point we now assume that there are 3 persistent worker runners
	// pooled on node 0. Call RankNodes 3 times, once for each pooled runner.
	// Node 0 should be ranked first each time.
	for range 3 {
		ranked, _ := router.RankNodes(ctx, nil, cmd, instanceName, nodes)
		require.Equal(t, nodes[0].GetExecutorHostId(), ranked[0].GetExecutorHostId())
	}

	// Since all 3 runners on node 0 are now presumed to be busy, node 0 should
	// no longer be ranked first.
	requireNotAlwaysRanked(0, nodes[0].GetExecutorHostId(), t, router, ctx, cmd, instanceName)

	// Mark the task executed by the first 10 nodes.
	for i := range 10 {
		router.MarkSucceeded(ctx, nil, cmd, instanceName, nodes[i].GetExecutorHostId())
	}

	// The first 10 nodes should now be preferred (but in reverse order, since
	// the most recent should be preferred first).
	var expectedPreferredNodes []string
	for i := range 10 {
		expectedPreferredNodes = append(expectedPreferredNodes, nodes[i].GetExecutorHostId())
	}
	slices.Reverse(expectedPreferredNodes)
	ranked, _ := router.RankNodes(ctx, nil, cmd, instanceName, nodes)
	for i := range 10 {
		require.Equal(t, expectedPreferredNodes[i], ranked[i].GetExecutorHostId())
	}
	requireNonSequential(t, ranked[10:])
}

func BenchmarkRankNodes(b *testing.B) {
	*log.LogLevel = "error"
	log.Configure()

	env := testenv.GetTestEnv(b)
	env.SetRemoteExecutionRedisClient(testredis.Start(b).Client())
	env.SetAuthenticator(testauth.NewTestAuthenticator(b, testauth.TestUsers("US1", "GR1")))
	router := newTaskRouter(b, env)
	ctx := withAuthUser(b, context.Background(), env, "US1")

	uniform := sequentiallyNumberedNodes(3500)
	// Sizes within about 2x of each other, like a pool that spans machine
	// types.
	mixed := sequentiallyNumberedNodes(1200)
	for i, node := range mixed {
		node.(*testNode).milliCPUs = []int64{21_000, 29_000, 32_000, 43_000}[i%4]
	}
	// One node reporting 1000x the CPU of its peers.
	oneOversized := sequentiallyNumberedNodes(3500)
	oneOversized[0].(*testNode).milliCPUs *= 1000

	// The affinity router applies to this command. No router applies to a nil
	// command, so the nodes are only shuffled.
	affinityCmd := &repb.Command{
		Arguments:   []string{"gcc", "-c", "dbg", "foo.c"},
		OutputPaths: []string{"/bazel-out/foo.a"},
	}
	// Record a host that ran the command, so that it has a preferred node in
	// every pool.
	router.MarkSucceeded(ctx, nil /*=action*/, affinityCmd, "" /*=instanceName*/, executorHostID1)
	for _, pool := range []struct {
		name  string
		nodes []interfaces.ExecutionNode
	}{
		{"uniform", uniform},
		{"mixed", mixed},
		{"one_oversized", oneOversized},
	} {
		for _, routing := range []struct {
			name string
			cmd  *repb.Command
		}{
			{"no_routing", nil},
			{"affinity", affinityCmd},
		} {
			b.Run(pool.name+"/"+routing.name, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					router.RankNodes(ctx, nil /*=action*/, routing.cmd, "" /*=instanceName*/, pool.nodes)
				}
			})
		}
	}
}

func requireSameExecutionNodes(t *testing.T, nodes []interfaces.ExecutionNode, ranked []interfaces.ExecutionNode) {
	t.Helper()
	require.ElementsMatch(t, nodes, ranked)
}

// requireNotAlwaysRanked requires that the task router does not
// deterministically assign the given rank to the given executor ID.
func requireNotAlwaysRanked(rank int, executorID string, t *testing.T, router interfaces.TaskRouter, ctx context.Context, cmd *repb.Command, instanceName string) {
	t.Helper()
	nodes := sequentiallyNumberedNodes(100)
	nTrials := 10
	for range nTrials {
		ranked, _ := router.RankNodes(ctx, nil, cmd, instanceName, nodes)

		require.Equal(t, len(nodes), len(ranked))
		if ranked[rank].GetExecutorHostId() != executorID {
			return
		}
	}

	require.FailNowf(
		t,
		"executor rank is not randomized",
		"task router unexpectedly ranked executor #%s as rank %d in all %d trials, each with %d executors",
		executorID, rank, nTrials, len(nodes),
	)
}

func requireReordered(t *testing.T, nodes []interfaces.ExecutionNode, ranked []interfaces.ExecutionNode) {
	t.Helper()
	requireSameExecutionNodes(t, nodes, ranked)

	for i := range nodes {
		if nodes[i].GetExecutorHostId() != ranked[i].GetExecutorHostId() {
			return
		}
	}
	require.FailNow(t, "nodes were not reordered")
}

func requireNonSequential(t *testing.T, nodes []interfaces.ExecutionNode) {
	t.Helper()
	if len(nodes) <= 1 {
		require.FailNow(t, "slice too short to test for sequential order")
	}
	prev := nodes[0].(*testNode).index
	for i := 1; i < len(nodes); i++ {
		cur := nodes[i].(*testNode).index
		if cur < prev {
			return
		}
		prev = cur
	}
	require.FailNow(t, "nodes were in sequential order")
}

func newTaskRouter(t testing.TB, env environment.Env) interfaces.TaskRouter {
	router, err := task_router.New(env)
	require.NoError(t, err)
	return router
}

func newTestEnv(t *testing.T) *testenv.TestEnv {
	redisTarget := testredis.Start(t).Target
	env := enterprise_testenv.GetCustomTestEnv(t, &enterprise_testenv.Options{
		RedisTarget: redisTarget,
	})
	userMap := testauth.TestUsers("US1", "GR1", "US2", "GR2")
	env.SetAuthenticator(testauth.NewTestAuthenticator(t, userMap))
	return env
}

func withAuthUser(t testing.TB, ctx context.Context, env environment.Env, userID string) context.Context {
	a := env.GetAuthenticator().(*testauth.TestAuthenticator)
	ctx, err := a.WithAuthenticatedUser(ctx, userID)
	require.NoError(t, err)
	return ctx
}

func withRequestMetadata(ctx context.Context, targetLabel, mnemonic string) context.Context {
	return bazel_request.OverrideRequestMetadata(ctx, &repb.RequestMetadata{
		TargetId:       targetLabel,
		ActionMnemonic: mnemonic,
	})
}

func writeFlagConfig(t testing.TB, data string) string {
	t.Helper()
	f, err := os.CreateTemp(os.Getenv("TEST_TMPDIR"), "buildbuddy-task-router-*.flagd.json")
	if err != nil {
		t.Fatal(err)
	}
	path := f.Name()
	if _, err := f.Write([]byte(data)); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = f.Close()
		_ = os.RemoveAll(path)
	})
	return path
}

func sequentiallyNumberedNodes(n int) []interfaces.ExecutionNode {
	nodes := make([]interfaces.ExecutionNode, 0, n)
	for i := range n {
		nodes = append(nodes, &testNode{
			index:          i,
			executorID:     fmt.Sprintf("executor-%d", i),
			executorHostID: fmt.Sprintf("host-%d", i),
			milliCPUs:      30_000,
		})
	}
	return nodes
}

type testNode struct {
	index          int
	executorID     string
	executorHostID string
	milliCPUs      int64
}

func (n *testNode) GetExecutorId() string {
	return n.executorID
}

func (n *testNode) GetExecutorHostId() string {
	return n.executorHostID
}

func (n *testNode) GetAssignableMilliCpu() int64 {
	return n.milliCPUs
}
