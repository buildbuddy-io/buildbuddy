package executions_clickhouse_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/buildbuddy_enterprise"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/testexecutor"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testbazel"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testclickhouse"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testfs"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/webtester"
	"github.com/buildbuddy-io/buildbuddy/server/util/bazel"
	"github.com/buildbuddy-io/buildbuddy/server/util/shlex"
	"github.com/buildbuddy-io/buildbuddy/server/util/uuid"
	"github.com/stretchr/testify/require"
	"github.com/tebeka/selenium"
	"golang.org/x/sync/errgroup"

	capb "github.com/buildbuddy-io/buildbuddy/proto/api/v1/common"
)

type executionsClickhouseTest struct {
	flags                    []string
	expectTargetLabelVisible bool
}

func TestInvocationWithRemoteExecutionWithClickHouse_StoreMetadataInRedisAndClickHouse(t *testing.T) {
	testInvocationWithRemoteExecutionWithClickHouse(t, executionsClickhouseTest{
		flags: []string{
			"--remote_execution.write_execution_progress_state_to_redis=true",
			"--remote_execution.write_executions_to_primary_db=false",
			"--remote_execution.primary_db_reads_enabled=false",
			"--remote_execution.olap_reads_enabled=true",
		},
		expectTargetLabelVisible: true,
	})
}

func TestInvocationWithRemoteExecutionWithClickHouse_StoreMetadataInPrimaryDBAndClickHouse(t *testing.T) {
	testInvocationWithRemoteExecutionWithClickHouse(t, executionsClickhouseTest{
		flags: []string{
			"--remote_execution.write_execution_progress_state_to_redis=false",
			"--remote_execution.write_executions_to_primary_db=true",
			"--remote_execution.primary_db_reads_enabled=true",
			"--remote_execution.olap_reads_enabled=false",
		},
	})
}

func testInvocationWithRemoteExecutionWithClickHouse(t *testing.T, tc executionsClickhouseTest) {
	// This test can't run against cloud yet, since we depend on the test
	// running on the same filesystem as the executor to coordinate action
	// execution via fifo pipes.
	buildbuddy_enterprise.MarkTestLocalOnly(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	clickhouseDSN := testclickhouse.Start(t).DSN()
	bbFlags := append([]string{
		"--olap_database.data_source=" + clickhouseDSN,
		"--olap_database.async_insert=true",
		"--remote_execution.enable_remote_exec=true",
		"--remote_execution.olap_reads_enabled=true",
	}, tc.flags...)
	target := buildbuddy_enterprise.SetupWebTarget(t, bbFlags...)
	// Register an executor so that we can test RBE end-to-end.
	_ = testexecutor.Run(t, "--executor.app_target="+target.GRPCAddress())
	// Log in and get the flags needed to run an authenticated, RBE-enabled
	// Bazel invocation.
	wt := webtester.New(t)
	webtester.Login(wt, target)
	buildbuddyBuildFlags := webtester.GetBazelBuildFlags(
		wt, target.HTTPURL(),
		webtester.WithEnableCache,
		webtester.WithEnableRemoteExecution,
	)

	controllerDir := testfs.MakeTempDir(t)
	genrule := NewControlledGenrule(t, controllerDir, "target1")
	workspaceContents := map[string]string{
		"BUILD": genrule.String(),
		".bazelrc": `
# Execution should not be flaky in this test; disable retries.
common --remote_retries=0
# Target the local buildbuddy server.
common ` + shlex.Quote(buildbuddyBuildFlags...) + `
common --incompatible_strict_action_env=true
`,
	}
	workspace1Path := testbazel.MakeTempModule(t, workspaceContents)
	iid1 := uuid.New()
	buildArgs := []string{"//...", "--invocation_id=" + iid1}

	// Preparing the Bazel launcher can fail the test, so do it before
	// launching either worker.
	bazelPath := testbazel.BinaryPath(t)
	eg, ctx := errgroup.WithContext(ctx)
	defer func() {
		// Wait for bazel invocations to finish running (in defer rather than
		// cleanup, so that ctx is still valid). If the test failed before
		// signaling the genrule, cancel the invocations before waiting.
		if t.Failed() {
			cancel()
		}
		err := eg.Wait()
		require.NoError(t, err)
	}()

	// Start the invocation in the background. It won't complete until we
	// signal the genrule to exit.
	eg.Go(func() error {
		t.Log("Starting invocation " + iid1)
		return bazel.Invoke(ctx, bazelPath, workspace1Path, "build", buildArgs...).Error
	})

	err := genrule.WaitStarted(ctx)
	require.NoError(t, err)

	// Before we complete the action, start an identical action in a new
	// invocation, which should get merged against the first execution.
	workspace2Path := testbazel.MakeTempModule(t, workspaceContents)
	iid2 := uuid.New()
	buildArgs2 := []string{"//...", "--invocation_id=" + iid2}
	eg.Go(func() error {
		t.Log("Starting invocation " + iid2)
		return bazel.Invoke(ctx, bazelPath, workspace2Path, "build", buildArgs2...).Error
	})

	// Now we've got two invocations running in parallel, each waiting on
	// the same action to complete.

	goToInvocationPage(wt, target.HTTPURL(), iid1)
	// Go to executions tab.
	wt.Find(`[href="#execution"]`).Click()
	waitForExecutionsToAppear(wt)

	// There should be one execution in in-progress state, and it should show
	// the target label (if the new redis implementation is enabled).
	execution := wt.Find(".invocation-execution-row")
	require.Regexp(t, "(Executing|Starting)", execution.Text())
	if tc.expectTargetLabelVisible {
		require.Contains(t, execution.Text(), "//:target1")
	}
	execution.Click()
	originalExecutionID := wt.Find(`[debug-id="execution-id"]`).Text()

	// Go to the second invocation page and load its executions.
	// We should see the original execution, still in progress.
	goToInvocationPage(wt, target.HTTPURL(), iid2)
	wt.Find(`[href="#execution"]`).Click()
	t.Log("Clicked executions tab; waiting for executions to appear")
	waitForExecutionsToAppear(wt)
	execution = wt.Find(".invocation-execution-row")
	require.Regexp(t, "(Executing|Starting)", execution.Text())

	// Now signal the action to exit.
	genrule.Eval("exit 0")

	// Still in the second invocation page, wait until we can see the successful
	// execution.
	waitForExecutionToSucceed(wt)

	// Make sure the execution shows the completed execution details.
	execution = wt.Find(".invocation-execution-row")
	require.Contains(t, execution.Text(), "Succeeded", "should show stage")
	require.Contains(t, execution.Text(), "genrule-setup.sh", "should show command_snippet")

	// Click the execution and make sure the execution ID matches the original,
	// and that we can see basic execution metadata.
	execution.Click()
	executionID2 := wt.Find(`[debug-id="execution-id"]`).Text()
	require.Equal(t, originalExecutionID, executionID2)
	if tc.expectTargetLabelVisible {
		targetLabel := wt.Find(`[debug-id="target-label"]`).Text()
		require.Equal(t, "//:target1", targetLabel)
	}

	// Go to the target page and verify executions appear there too.
	goToTargetPage(wt, target.HTTPURL(), iid2, "//:target1", capb.Status_BUILT)
	wt.Find(`[debug-id="target-section-tab-executions"]`).Click()
	waitForExecutionsToAppear(wt)
	execution = wt.Find(".invocation-execution-row")
	require.Contains(t, execution.Text(), "Succeeded", "target page should show execution stage")
	require.Contains(t, execution.Text(), "genrule-setup.sh", "target page should show command_snippet")

	// Now go to Drilldowns, drilldown by execution wall time, and click the
	// rectangle shown in the heatmap. This should select the original execution.
	wt.Find(`[href="/trends/#drilldown"]`).Click()
	wt.Find(`.drilldown-page-select`).SendKeys("Execution total wall time")
	wt.Find(`[debug-id="heatmap-cells"] > *`).Click()
	// Selected examples include both invocation links, even though the heatmap
	// counts only the original execution.
	waitForExecutionsToAppear(wt)
	require.Contains(t, wt.Find(`body`).Text(), "Selected executions (2)")
	executions := wt.FindAll(".invocation-execution-row")
	require.Len(t, executions, 2)
	require.Equal(t, executions[0].Text(), executions[1].Text())
	require.Contains(t, executions[0].Text(), "Succeeded")
	require.Contains(t, executions[0].Text(), "genrule-setup.sh")
}

func goToInvocationPage(wt *webtester.WebTester, baseURL, iid string) {
	goToPage(wt, baseURL+"/invocation/"+iid, ".invocation", `.state-page, [debug-id="invocation-loading"]`)
}

func goToTargetPage(wt *webtester.WebTester, baseURL, iid, targetLabel string, targetStatus capb.Status) {
	url := fmt.Sprintf("%s/invocation/%s?target=%s&targetStatus=%d", baseURL, iid, targetLabel, int(targetStatus))
	goToPage(wt, url, ".target-page", ".state-page")
}

func goToPage(wt *webtester.WebTester, url, page, loading string) {
	wt.WaitFor(func(driver selenium.WebDriver) (bool, error) {
		if err := driver.Get(url); err != nil {
			return false, err
		}
		// Wait for the page or a loading/empty state. In the latter case,
		// reload if the page still hasn't appeared.
		if _, err := driver.FindElement(selenium.ByCSSSelector, page+", "+loading); err != nil {
			return false, err
		}
		els, err := driver.FindElements(selenium.ByCSSSelector, page)
		return len(els) > 0, err
	}, time.Minute, 500*time.Millisecond, "go to "+page)
}

func waitForExecutionsToAppear(wt *webtester.WebTester) {
	wt.WaitFor(func(driver selenium.WebDriver) (bool, error) {
		executions, err := driver.FindElements(selenium.ByCSSSelector, ".invocation-execution-row")
		return len(executions) > 0, err
	}, time.Minute, 500*time.Millisecond, "wait for executions to appear")
}

func waitForExecutionToSucceed(wt *webtester.WebTester) {
	wt.WaitFor(func(driver selenium.WebDriver) (bool, error) {
		table, err := driver.FindElement(selenium.ByCSSSelector, ".invocation-execution-table")
		if err != nil {
			return false, err
		}
		executions, err := table.FindElements(selenium.ByCSSSelector, ".invocation-execution-row")
		if err != nil {
			return false, err
		}
		if len(executions) != 1 {
			return false, fmt.Errorf("expected one execution, got %d", len(executions))
		}
		text, err := executions[0].Text()
		if err != nil || strings.Contains(text, "Succeeded") {
			return true, err
		}
		url, err := driver.CurrentURL()
		if err != nil {
			return false, err
		}
		return false, driver.Get(url)
	}, time.Minute, 500*time.Millisecond, "wait for execution to succeed")
}

// ControlledGenrule represents a genrule action whose execution can be
// controlled by the test. This allows us to test in-progress invocation and
// execution state.
//
// Each ControlledGenrule is only good for one invocation.
type ControlledGenrule struct {
	t            *testing.T
	evalPipePath string
	started      chan struct{}
	startErr     error // Read only after started is closed.
	buildRule    string
}

func NewControlledGenrule(t *testing.T, controllerDir, name string) *ControlledGenrule {
	// Create pipes for the build action to communicate with the test.
	startedPipePath := filepath.Join(controllerDir, name+".started.pipe")
	err := syscall.Mkfifo(startedPipePath, 0666)
	require.NoError(t, err)
	evalPipePath := filepath.Join(controllerDir, name+".eval.pipe")
	err = syscall.Mkfifo(evalPipePath, 0666)
	require.NoError(t, err)

	// Add a genrule that writes its pid to the "started" pipe when it starts,
	// then reads and executes commands from the "eval" pipe.
	script := `
echo $$ > ` + startedPipePath + `
while true; do eval "$(cat ` + evalPipePath + `)"; done
`
	// Escape Bazel's "make" variable syntax.
	escapedScript := strings.ReplaceAll(script, "$", "$$")
	ruleContents := fmt.Sprintf(
		"genrule(name = %q, outs = [%q], cmd_bash = %q)",
		name, name+".out", "touch $@\n"+escapedScript)
	c := &ControlledGenrule{
		t:            t,
		evalPipePath: evalPipePath,
		started:      make(chan struct{}),
		buildRule:    ruleContents,
	}
	startedPipe, err := os.OpenFile(startedPipePath, os.O_RDWR, 0)
	require.NoError(t, err)
	go func() {
		defer close(c.started)
		defer startedPipe.Close()
		// Read started process PID from the started pipe.
		var pid int
		_, err := fmt.Fscanf(startedPipe, "%d", &pid)
		if err != nil {
			c.startErr = fmt.Errorf("read PID of started action: %w", err)
		}
	}()
	// Ensure the goroutine stops execution before returning from the test.
	t.Cleanup(func() {
		_ = startedPipe.Close()
		<-c.started
	})
	return c
}

// String returns the genrule() target definition for the controlled genrule.
func (c *ControlledGenrule) String() string {
	return c.buildRule
}

// WaitStarted blocks until the genrule has started execution or the context is
// done.
func (c *ControlledGenrule) WaitStarted(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.started:
		return c.startErr
	}
}

// Eval writes a command to the genrule's eval pipe.
func (c *ControlledGenrule) Eval(command string) {
	err := os.WriteFile(c.evalPipePath, []byte(fmt.Sprintf("%s\n", command)), 0)
	require.NoError(c.t, err)
}
