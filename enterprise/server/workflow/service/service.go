package service

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/experiments"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/operation"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/snaputil"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/ci_runner_env"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/ci_runner_util"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/webhooks/github/slashcommand"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/webhooks/webhook_data"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/workflow/config"
	"github.com/buildbuddy-io/buildbuddy/server/backends/github"
	"github.com/buildbuddy-io/buildbuddy/server/endpoint_urls/build_buddy_url"
	"github.com/buildbuddy-io/buildbuddy/server/endpoint_urls/cache_api_url"
	"github.com/buildbuddy-io/buildbuddy/server/endpoint_urls/events_api_url"
	"github.com/buildbuddy-io/buildbuddy/server/endpoint_urls/remote_exec_api_url"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/cachetools"
	"github.com/buildbuddy-io/buildbuddy/server/tables"
	"github.com/buildbuddy-io/buildbuddy/server/util/alert"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/background"
	"github.com/buildbuddy-io/buildbuddy/server/util/bazel_request"
	"github.com/buildbuddy-io/buildbuddy/server/util/claims"
	"github.com/buildbuddy-io/buildbuddy/server/util/db"
	"github.com/buildbuddy-io/buildbuddy/server/util/expflag"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/perms"
	"github.com/buildbuddy-io/buildbuddy/server/util/platform"
	"github.com/buildbuddy-io/buildbuddy/server/util/prefix"
	"github.com/buildbuddy-io/buildbuddy/server/util/query_builder"
	"github.com/buildbuddy-io/buildbuddy/server/util/random"
	"github.com/buildbuddy-io/buildbuddy/server/util/retry"
	"github.com/buildbuddy-io/buildbuddy/server/util/rexec"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/subdomain"
	"github.com/go-redis/redis/v8"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/robfig/cron/v3"
	"golang.org/x/oauth2"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/durationpb"
	"gopkg.in/yaml.v2"

	ctxpb "github.com/buildbuddy-io/buildbuddy/proto/context"
	grpb "github.com/buildbuddy-io/buildbuddy/proto/group"
	inpb "github.com/buildbuddy-io/buildbuddy/proto/invocation"
	inspb "github.com/buildbuddy-io/buildbuddy/proto/invocation_status"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	uidpb "github.com/buildbuddy-io/buildbuddy/proto/user_id"
	wfpb "github.com/buildbuddy-io/buildbuddy/proto/workflow"
	remote_execution_config "github.com/buildbuddy-io/buildbuddy/server/remote_execution/config"
	gitutil "github.com/buildbuddy-io/buildbuddy/server/util/git"
	githubapi "github.com/google/go-github/v59/github"
	guuid "github.com/google/uuid"
	gstatus "google.golang.org/grpc/status"
)

var (
	enableFirecracker             = flag.Bool("remote_execution.workflows_enable_firecracker", false, "Whether to enable firecracker for Linux workflow actions.")
	workflowsPoolName             = flag.String("remote_execution.workflows_pool_name", "", "The executor pool to use for workflow actions. Defaults to the default executor pool if not specified.")
	workflowsDefaultImage         = flag.String("remote_execution.workflows_default_image", platform.DockerPrefix+platform.Ubuntu18_04WorkflowsImage, "The default container-image property to use for workflows. Must include docker:// prefix if applicable.")
	workflowsCIRunnerDebug        = flag.Bool("remote_execution.workflows_ci_runner_debug", false, "Whether to run the CI runner in debug mode.")
	workflowsCIRunnerBazelCommand = flag.String("remote_execution.workflows_ci_runner_bazel_command", "", "Bazel command to be used by the CI runner.")
	workflowsLinuxComputeUnits    = flag.Int("remote_execution.workflows_linux_compute_units", 3, "Number of BuildBuddy compute units (BCU) to reserve for Linux workflow actions.")
	workflowsMacComputeUnits      = flag.Int("remote_execution.workflows_mac_compute_units", 3, "Number of BuildBuddy compute units (BCU) to reserve for Mac workflow actions.")
	workflowsMaxRetries           = flag.Int("remote_execution.workflows_max_execute_retries", 4, "Number of times to retry a workflow action if it fails to start.")
	disableLegacyWorkflows        = flag.Bool("remote_execution.disable_legacy_workflows", true, "If true, legacy workflows cannot be triggered via webhooks or manual execution. Legacy workflows can still be listed and deleted.")
	_                             = flag.Bool("remote_execution.enable_kythe_indexing", false, "If set, and codesearch is enabled, automatically run a kythe indexing action.", flag.Deprecated("kythe is deprecated: do not use this flag"))
	enableCodesearchIndexing      = flag.Bool("remote_execution.enable_codesearch_indexing", false, "If set, and codesearch is enabled, automatically run an incremental indexing action.")

	suppressWorkflowExecution = expflag.Bool("remote_execution.suppress_workflow_execution", false, "If true, workflow execution is suppressed.")
	enableScheduledWorkflows  = expflag.Bool("remote_execution.enable_scheduled_workflows", false, "Whether to scan for and execute scheduled workflows.")

	workflowURLMatcher = regexp.MustCompile(`^.*/webhooks/workflow/(?P<instance_name>.*)$`)

	errBlocked = status.PermissionDeniedError("there was an issue with your request - please contact support at https://buildbuddy.io/contact")

	// ApprovalRequired is an error indicating that a workflow action could not be
	// run at a commit because it is untrusted. An approving review at the
	// commit will allow the action to run.
	ApprovalRequired = status.PermissionDeniedErrorf("approval required")
)

const (
	// A workflow ID prefix that identifies a Workflow as being a
	// "synthetic" workflow adapted from a GitRepository.
	repoWorkflowIDPrefix = "WF#GitRepository"

	// Non-root user that has been pre-provisioned in workflow images.
	nonRootUser = "buildbuddy"

	// Number of workers to work on processing webhook events in the background.
	webhookWorkerCount = 64

	// Max number of webhook payloads to buffer in memory. We expect some events
	// to occasionally be buffered during transient spikes in CAS or Execution
	// service latency.
	webhookWorkerTaskQueueSize = 100

	// How long to wait before giving up on processing a webhook payload.
	webhookWorkerTimeout = 30 * time.Second

	// Additional timeout allowed in addition to user timeout specified in
	// buildbuddy.yaml (or the default timeout). This is long enough to allow
	// some time for the action setup (e.g. pulling the VM snapshot) as well as
	// some extra time for the CI runner to finish publishing the "outer"
	// workflow invocation results after the user-specified timeout is reached.
	TimeoutGracePeriod = 10 * time.Minute

	// How often to scan for due scheduled workflows.
	scheduleScanInterval = 15 * time.Minute

	// Only one server should try to schedule a given workflow at a time. It has this much
	// time to dispatch the workflow before another server can acquire the lease and schedule the run.
	// Given that dispatching a workflow is expected to be quick, this should be more than enough time,
	// unless the original server goes down (e.g. if it was restarted in a rollout).
	scheduledWorkflowLeaseDuration = 5 * time.Minute

	// If a scheduled workflow fails, it will be retried up to this many times.
	// If all retries fail, the current schedule is skipped until the next time the cron fires.
	ScheduledWorkflowMaxRetries = 5

	// Max number of times a scheduled workflow can exhaust all its retries.
	// Afterwards, the scheduled workflow will be paused and requires manual re-enabling.
	ScheduledWorkflowMaxConsecutiveFailures = 20

	// Minimum interval between cron triggers for scheduled workflows.
	scheduledWorkflowMinInterval = 15 * time.Minute
)

var (
	// cronParser parses 5-field cron expressions (no seconds field):
	// "minute hour day-of-month month day-of-week"
	// Examples:
	//   "0 * * * *"       - every hour
	//   "30 6 * * 1-5"    - 6:30 AM on weekdays
	//   "0 0 1 * *"       - midnight on the 1st of each month
	cronParser = cron.NewParser(
		cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow,
	)
)

// getWebhookID returns a string that can be used to uniquely identify a webhook.
func generateWebhookID() (string, error) {
	u, err := guuid.NewRandom()
	if err != nil {
		return "", err
	}
	return strings.ToLower(u.String()), nil
}

func normalizedPushedRepoURL(wd *interfaces.WebhookData) string {
	// Webhook payloads typically use clone URLs with a ".git" suffix.
	if u, err := gitutil.NormalizeRepoURL(wd.PushedRepoURL); err == nil {
		return u.String()
	}
	return wd.PushedRepoURL
}

func instanceName(wf *tables.Workflow, wd *interfaces.WebhookData, workflowActionName string, gitCleanExclude []string) string {
	// Use a unique remote instance name per repo URL and workflow action name, to help
	// route workflow tasks to runners which previously executed the same workflow
	// action.
	//
	// git_clean_exclude is also included in this key so that if a PR is
	// modifying git_clean_exclude, it sees a consistent view of the excluded
	// directories throughout the PR.
	//
	// Instance name suffix is additionally used to effectively invalidate all
	// existing runners for the workflow and cause subsequent workflows to be run
	// from a clean runner.
	keys := append([]string{
		normalizedPushedRepoURL(wd),
		workflowActionName,
		wf.InstanceNameSuffix,
	}, gitCleanExclude...)
	b := sha256.Sum256([]byte(strings.Join(keys, "|")))
	s := hex.EncodeToString(b[:])
	return filepath.Join(snaputil.SnapshotPartitionPrefix, s)
}

// startWorkflowTask represents a workflow to be started in the background in
// response to a webhook event. This is done in the background to avoid timeouts
// in the HTTP response to the webhook sender, in particular when there are
// spikes in CAS or Execution service latency.
type startWorkflowTask struct {
	requestedAt time.Time
	ctx         context.Context
	gitProvider interfaces.GitProvider
	webhookData *interfaces.WebhookData
	workflow    *tables.Workflow
}

type workflowService struct {
	env environment.Env

	wg    sync.WaitGroup
	tasks chan *startWorkflowTask
	bbUrl *url.URL
}

func NewWorkflowService(env environment.Env) *workflowService {
	ws := &workflowService{
		env:   env,
		tasks: make(chan *startWorkflowTask, webhookWorkerTaskQueueSize),
		bbUrl: build_buddy_url.WithPath(""),
	}
	ws.startBackgroundWorkers()
	ws.startScheduleScanner()
	return ws
}

func (ws *workflowService) startBackgroundWorkers() {
	for range webhookWorkerCount {
		ws.wg.Go(func() {

			for task := range ws.tasks {
				ws.runStartWorkflowTask(task)
			}
		})
	}
	ws.env.GetHealthChecker().RegisterShutdownFunction(func(ctx context.Context) error {
		// Wait until the HTTP server shuts down to ensure that all in-flight
		// webhook requests are done being handled and that no further HTTP
		// webhook requests will come in.
		ws.env.GetHTTPServerWaitGroup().Wait()
		// Now that all in-flight HTTP requests have completed, it is safe to
		// close the tasks channel. Once we do this, the background workers
		// should exit as soon as they drain and execute the remaining tasks in
		// the channel.
		close(ws.tasks)
		// Wait for all workers to exit.
		ws.wg.Wait()
		return nil
	})
}

func (ws *workflowService) enqueueStartWorkflowTask(ctx context.Context, gitProvider interfaces.GitProvider, wd *interfaces.WebhookData, wf *tables.Workflow) error {
	t := &startWorkflowTask{
		requestedAt: ws.env.GetClock().Now(),
		ctx:         ctx,
		gitProvider: gitProvider,
		webhookData: wd,
		workflow:    wf,
	}
	select {
	case ws.tasks <- t:
		return nil
	default:
		alert.UnexpectedEvent(
			"workflow_task_queue_full",
			"Workflows are not being triggered due to the task queue being full. This may be due to elevated CAS or Execution service latency.")
		return status.ResourceExhaustedError("workflow task queue is full")
	}
}

func (ws *workflowService) runStartWorkflowTask(task *startWorkflowTask) {
	// Keep the existing context values from the client but set a new timeout
	// since the HTTP request has already completed at this point.
	ctx, cancel := background.ExtendContextForFinalization(task.ctx, webhookWorkerTimeout)
	defer cancel()

	if err := ws.startWorkflow(ctx, task.gitProvider, task.webhookData, task.workflow, task.requestedAt); err != nil {
		log.CtxErrorf(ctx, "Failed to start workflow in the background: %s", err)
	}
}

// getWebhookURL takes a webhookID and returns a fully qualified URL, on this
// server, where the specified webhook can be called.
func (ws *workflowService) getWebhookURL(webhookID string) (string, error) {
	u, err := url.Parse(fmt.Sprintf("/webhooks/workflow/%s", webhookID))
	if err != nil {
		return "", err
	}
	wu := ws.bbUrl.ResolveReference(&url.URL{Path: u.String()})
	return wu.String(), nil
}

// testRepo will call "git ls-repo repoURL" to verify that the repo is valid and
// the accessToken (if non-empty) works.
func (ws *workflowService) testRepo(ctx context.Context, repoURL, username, accessToken string) error {
	rdl := ws.env.GetRepoDownloader()
	if rdl != nil {
		return rdl.TestRepoAccess(ctx, repoURL, username, accessToken)
	}
	return nil
}

func (ws *workflowService) checkPreconditions(ctx context.Context) error {
	if ws.env.GetDBHandle() == nil {
		return status.FailedPreconditionError("database not configured")
	}
	if _, err := ws.env.GetAuthenticator().AuthenticatedUser(ctx); err != nil {
		return err
	}

	return nil
}

func (ws *workflowService) DeleteLegacyWorkflow(ctx context.Context, req *wfpb.DeleteWorkflowRequest) (*wfpb.DeleteWorkflowResponse, error) {
	if err := ws.checkPreconditions(ctx); err != nil {
		return nil, err
	}
	if req.GetId() == "" && req.GetRepoUrl() == "" {
		return nil, status.InvalidArgumentError("An ID or repo_url is required to delete a workflow.")
	}
	authenticatedUser, err := ws.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		return nil, err
	}
	var wf tables.Workflow
	err = ws.env.GetDBHandle().Transaction(ctx, func(tx interfaces.DB) error {
		var q interfaces.DBRawQuery
		if req.GetId() != "" {
			q = tx.NewQuery(ctx, "workflow_get_for_delete_by_id").Raw(`
				SELECT * FROM "Workflows" WHERE workflow_id = ?
				`+ws.env.GetDBHandle().SelectForUpdateModifier()+`
			`, req.GetId())
		} else {
			q = tx.NewQuery(ctx, "workflow_get_for_delete_by_repo").Raw(`
				SELECT * FROM "Workflows"
				WHERE group_id = ? AND repo_url = ?
				`+ws.env.GetDBHandle().SelectForUpdateModifier()+`
			`, authenticatedUser.GetGroupID(), req.GetRepoUrl())
		}
		if err := q.Take(&wf); err != nil {
			return err
		}
		acl := perms.ToACLProto(&uidpb.UserId{Id: wf.UserID}, wf.GroupID, wf.Perms)
		if err := perms.AuthorizeWrite(&authenticatedUser, acl); err != nil {
			return err
		}
		return tx.NewQuery(ctx, "workflow_delete").Raw(
			`DELETE FROM "Workflows" WHERE workflow_id = ?`, wf.WorkflowID).Exec().Error
	})
	if err != nil {
		return nil, err
	}
	if wf.GitProviderWebhookID != "" {
		const errMsg = "Failed to remove the webhook from the repo; it may need to be removed manually via the repo's settings page"

		provider, err := ws.providerForRepo(wf.RepoURL)
		if err != nil {
			return nil, status.WrapError(err, errMsg)
		}
		if err := provider.UnregisterWebhook(ctx, wf.AccessToken, wf.RepoURL, wf.GitProviderWebhookID); err != nil {
			return nil, status.WrapError(err, errMsg)
		}
	}
	return &wfpb.DeleteWorkflowResponse{}, nil
}

func (ws *workflowService) GetLinkedLegacyWorkflows(ctx context.Context, accessToken string) ([]string, error) {
	q, args := query_builder.
		NewQuery(`SELECT workflow_id FROM "Workflows"`).
		AddWhereClause("access_token = ?", accessToken).
		Build()
	rq := ws.env.GetDBHandle().NewQuery(ctx, "workflow_service_get_linked_workflows").Raw(q, args...)
	var ids []string
	err := rq.IterateRaw(func(ctx context.Context, row *sql.Rows) error {
		id := ""
		if err := row.Scan(&id); err != nil {
			return err
		}
		ids = append(ids, id)
		return nil
	})
	return ids, err
}

func (ws *workflowService) providerForRepo(repoURL string) (interfaces.GitProvider, error) {
	u, err := gitutil.NormalizeRepoURL(repoURL)
	if err != nil {
		return nil, status.WrapError(err, "parse repo URL")
	}
	for _, provider := range ws.env.GetGitProviders() {
		if provider.MatchRepoURL(u) {
			return provider, nil
		}
	}
	return nil, status.InvalidArgumentErrorf("could not find git provider for %s", u.Hostname())
}

func (ws *workflowService) GetLegacyWorkflows(ctx context.Context) (*wfpb.GetWorkflowsResponse, error) {
	if err := ws.checkPreconditions(ctx); err != nil {
		return nil, err
	}

	u, err := ws.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		return nil, err
	}
	groupID := u.GetGroupID()

	rsp := &wfpb.GetWorkflowsResponse{}
	q := query_builder.NewQuery(`SELECT workflow_id, name, repo_url, webhook_id FROM "Workflows"`)
	// Respect selected group ID.
	q.AddWhereClause(`group_id = ?`, groupID)
	// Adds user / permissions check.
	if err := perms.AddPermissionsCheckToQuery(ctx, ws.env, q); err != nil {
		return nil, err
	}
	q.SetOrderBy("created_at_usec" /*ascending=*/, true)
	qStr, qArgs := q.Build()
	rq := ws.env.GetDBHandle().NewQuery(ctx, "workflow_get_workflows").Raw(qStr, qArgs...)
	rsp.Workflow = make([]*wfpb.GetWorkflowsResponse_Workflow, 0)
	err = db.ScanEach(rq, func(ctx context.Context, tw *tables.Workflow) error {
		u, err := ws.getWebhookURL(tw.WebhookID)
		if err != nil {
			return err
		}
		rsp.Workflow = append(rsp.Workflow, &wfpb.GetWorkflowsResponse_Workflow{
			Id:         tw.WorkflowID,
			Name:       tw.Name,
			RepoUrl:    tw.RepoURL,
			WebhookUrl: u,
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return rsp, nil
}

func (ws *workflowService) ExecuteWorkflow(ctx context.Context, req *wfpb.ExecuteWorkflowRequest) (*wfpb.ExecuteWorkflowResponse, error) {
	requestedAt := ws.env.GetClock().Now()
	// Validate req
	if req.GetWorkflowId() == "" {
		return nil, status.InvalidArgumentError("Missing workflow_id")
	}
	if req.GetPushedRepoUrl() == "" {
		return nil, status.InvalidArgumentError("Missing pushed_repo_url")
	}
	if req.GetPushedBranch() == "" && req.GetPushedTag() == "" && req.GetCommitSha() == "" {
		return nil, status.InvalidArgumentError("At least one of pushed_branch, pushed_tag or commit_sha must be set.")
	}

	// Authenticate
	user, err := ws.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		return nil, err
	}

	wf, err := ws.getWorkflowByID(ctx, req.GetWorkflowId())
	if err != nil {
		return nil, err
	}

	// Authorize workflow access
	wfACL := perms.ToACLProto(&uidpb.UserId{Id: wf.GroupID}, wf.GroupID, wf.Perms)
	if err := perms.AuthorizeRead(user, wfACL); err != nil {
		return nil, err
	}

	// TODO: Refactor to avoid using this WebhookData struct in the case of manual
	// workflow execution, since there are no webhooks involved when executing a
	// workflow manually.
	wd := &interfaces.WebhookData{
		PushedRepoURL:     req.GetPushedRepoUrl(),
		PushedBranch:      req.GetPushedBranch(),
		PushedTag:         req.GetPushedTag(),
		TargetRepoURL:     req.GetTargetRepoUrl(),
		TargetBranch:      req.GetTargetBranch(),
		SHA:               req.GetCommitSha(),
		PullRequestNumber: req.GetPullRequestNumber(),
		EventName:         webhook_data.EventName.ManualDispatch,
		// Don't set IsTargetRepoPublic here; instead set visibility directly
		// from build metadata.
	}
	extraCIRunnerArgs := []string{
		fmt.Sprintf("--visibility=%s", req.GetVisibility()),
	}
	apiKey, err := ws.apiKeyForWorkflow(ctx, wf)
	if err != nil {
		return nil, err
	}

	gitProvider, err := ws.providerForRepo(wd.PushedRepoURL)
	if err != nil {
		return nil, err
	}
	var actions []*config.Action
	cfg, err := ws.fetchWorkflowConfig(ctx, gitProvider, wf, wd, false /*=useDefaultBranch*/)
	if err != nil {
		return nil, status.WrapError(err, "fetch workflow config")
	} else if cfg != nil {
		actions = cfg.Actions
		actions, err = ws.filterActions(ctx, wf, wd, actions, req.GetActionNames())
		if err != nil {
			return nil, err
		}
	}

	wg := sync.WaitGroup{}
	actionStatuses := make([]*wfpb.ExecuteWorkflowResponse_ActionStatus, 0, len(actions))
	for _, action := range actions {
		actionStatus := &wfpb.ExecuteWorkflowResponse_ActionStatus{
			ActionName: action.Name,
		}
		actionStatuses = append(actionStatuses, actionStatus)

		wg.Go(func() {

			var invocationID string
			var statusErr error
			defer func() {
				actionStatus.InvocationId = invocationID
				actionStatus.Status = gstatus.Convert(statusErr).Proto()
			}()

			if action == nil {
				statusErr = status.NotFoundErrorf("action %s not found", action.Name)
				return
			}

			invocationUUID, err := guuid.NewRandom()
			if err != nil {
				statusErr = status.InternalErrorf("failed to generate invocation ID: %s", err)
				log.CtxError(ctx, statusErr.Error())
				return
			}
			invocationID = invocationUUID.String()
			executionCtx := log.EnrichContext(ctx, log.InvocationIDKey, invocationID)

			// The workflow execution is trusted since we're authenticated as a member of
			// the BuildBuddy org that owns the workflow.
			isTrusted := true
			shouldRetry := !req.GetDisableRetry()
			executionID, err := ws.executeWorkflowAction(executionCtx, apiKey, wf, wd, isTrusted, action, invocationID, extraCIRunnerArgs, req.GetEnv(), req.GetRemoteHeaders(), shouldRetry, requestedAt)
			if err != nil {
				statusErr = status.WrapErrorf(err, "failed to execute workflow action %q", action.Name)
				log.CtxWarning(executionCtx, statusErr.Error())
				return
			}
			executionCtx = log.EnrichContext(executionCtx, log.ExecutionIDKey, executionID)
			if req.GetAsync() {
				return
			}
			if err := ws.waitForWorkflowInvocationCreated(executionCtx, executionID, invocationID); err != nil {
				statusErr = err
				log.CtxWarning(executionCtx, statusErr.Error())
				return
			}
		})
	}
	wg.Wait()

	return &wfpb.ExecuteWorkflowResponse{
		ActionStatuses: actionStatuses,
	}, nil
}

// filterActions returns the list of actions matching the webhook event
func (ws *workflowService) filterActions(ctx context.Context, wf *tables.Workflow, wd *interfaces.WebhookData, actions []*config.Action, actionFilter []string) ([]*config.Action, error) {
	filteredActions := make([]*config.Action, 0, len(actions))
	for _, a := range actions {
		matchesActionName := len(actionFilter) == 0 || config.MatchesAnyActionName(a, actionFilter)
		matchesTrigger := config.MatchesAnyTrigger(a, wd.EventName, wd.TargetBranch, wd.PushedTag, wd.PullRequestAction, wd.PullRequestIsDraft)
		if matchesActionName && matchesTrigger {
			filteredActions = append(filteredActions, a)
		}
	}
	if len(filteredActions) == 0 {
		if len(actionFilter) == 0 {
			return nil, status.NotFoundError("no workflow actions found")
		} else {
			return nil, status.NotFoundErrorf("requested workflow actions %v not found", actionFilter)
		}
	}

	return ws.suppressActions(ctx, wf, wd, filteredActions), nil
}

// suppressActions removes actions whose execution is suppressed via experiment.
func (ws *workflowService) suppressActions(ctx context.Context, wf *tables.Workflow, wd *interfaces.WebhookData, actions []*config.Action) []*config.Action {
	return slices.DeleteFunc(actions, func(a *config.Action) bool {
		suppress := suppressWorkflowExecution.Get(ctx,
			experiments.WithContext("group_id", wf.GroupID),
			experiments.WithContext("workflow_action_name", a.Name),
			experiments.WithContext("workflow_event_name", wd.EventName),
			experiments.WithContext("pushed_repo_url", wd.PushedRepoURL),
			experiments.WithContext("target_repo_url", wd.TargetRepoURL),
		)
		if suppress {
			log.CtxInfof(ctx, "Suppressing workflow execution via experiment (WFID: %q, Repo: %q, Event: %s, Action: %q)", wf.WorkflowID, wf.RepoURL, wd.EventName, a.Name)
			return true
		}
		return false
	})
}

func (ws *workflowService) getWorkflowByID(ctx context.Context, workflowID string) (*tables.Workflow, error) {
	u, err := ws.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		return nil, err
	}
	isLegacyWorkflow := !isRepositoryWorkflowID(workflowID)
	if isLegacyWorkflow {
		if *disableLegacyWorkflows {
			return nil, status.FailedPreconditionError("legacy workflows are disabled")
		}
		wf := &tables.Workflow{}
		err := ws.env.GetDBHandle().NewQuery(ctx, "workflow_service_get_by_id").Raw(
			`SELECT * FROM Workflows WHERE workflow_id = ? AND group_id = ?`,
			workflowID, u.GetGroupID(),
		).Take(wf)
		if err != nil {
			if db.IsRecordNotFound(err) {
				return nil, status.NotFoundError("Workflow not found")
			}
			return nil, status.InternalError(err.Error())
		}
		return wf, nil
	}

	// If the workflow ID identifies a GitRepository, look up the GitRepository and construct a synthetic Workflow
	// from it.
	groupID, repoURL, err := parseRepositoryWorkflowID(workflowID)
	if err != nil {
		return nil, err
	}
	if groupID != u.GetGroupID() {
		return nil, status.NotFoundError("workflow not found")
	}
	rwf, err := ws.getRepositoryWorkflow(ctx, groupID, repoURL)
	if err != nil {
		return nil, err
	}

	return rwf.Workflow, nil
}

// GetLegacyWorkflowIDForGitRepository generates an artificial workflow ID so that legacy Workflow structs
// can be created from GitRepositories to play nicely with the pre-existing architecture
// that expects the legacy format
func (ws *workflowService) GetLegacyWorkflowIDForGitRepository(groupID string, repoURL string) string {
	return fmt.Sprintf("%s:%s:%s", repoWorkflowIDPrefix, groupID, repoURL)
}

// InvalidateAllSnapshotsForRepo updates the instance name suffix for the repo.
// As the instance name suffix is used in the snapshot key, this invalidates
// all previous workflows.
func (ws *workflowService) InvalidateAllSnapshotsForRepo(ctx context.Context, repoURL string) error {
	u, err := ws.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		return err
	}

	suffix, err := random.RandomString(10)
	if err != nil {
		return err
	}

	log.CtxInfof(ctx, "Workflow clean run requested for repo %q (group %s)", repoURL, u.GetGroupID())
	err = ws.env.GetDBHandle().NewQuery(ctx, "workflow_service_update_repo_instance_name").Raw(`
				UPDATE GitRepositories
				SET instance_name_suffix = ?
				WHERE group_id = ? AND repo_url = ?`,
		suffix, u.GetGroupID(), repoURL,
	).Exec().Error

	return err
}

func (ws *workflowService) addCodesearchActionsIfEnabled(ctx context.Context, c *config.BuildBuddyConfig, workflow *tables.Workflow, wd *interfaces.WebhookData) error {
	enableCS, err := ws.isCodesearchIndexingEnabled(ctx, workflow.GroupID)
	if err != nil {
		return err
	}
	if enableCS {
		// TODO(jdelfino): Using the cache API URL here is hacky, long term we might want a codesearch_api_url
		c.Actions = append(c.Actions, config.CodesearchIncrementalUpdateAction(cache_api_url.WithPath(""), workflow.RepoURL, wd.TargetRepoDefaultBranch))
	}
	return nil
}

func (ws *workflowService) isCodesearchIndexingEnabled(ctx context.Context, groupID string) (bool, error) {
	// No point checking the DB if the flag is off.
	if !*enableCodesearchIndexing {
		return false, nil
	}

	// Check the DB bit.
	g, err := ws.env.GetUserDB().GetGroupByID(ctx, groupID)
	if err != nil {
		return false, err
	}

	return g.CodeSearchEnabled, nil
}

func (ws *workflowService) getRepositoryWorkflow(ctx context.Context, groupID string, repoURL *gitutil.RepoURL) (*repositoryWorkflow, error) {
	if err := authutil.AuthorizeGroupAccess(ctx, ws.env, groupID); err != nil {
		return nil, err
	}

	gitRepository := &tables.GitRepository{}
	err := ws.env.GetDBHandle().NewQuery(ctx, "workflow_service_get_for_repo").Raw(`
		SELECT *
		FROM "GitRepositories"
		WHERE group_id = ?
		AND repo_url = ?
	`, groupID, repoURL.String()).Take(gitRepository)
	if err != nil {
		if db.IsRecordNotFound(err) {
			return nil, status.NotFoundErrorf("repo %q not found", repoURL)
		}
		return nil, status.InternalErrorf("failed to look up repo %q: %s", repoURL, err)
	}
	accessToken, err := ws.getGitHubAccessToken(ctx, groupID, repoURL.String())
	if err != nil {
		return nil, status.WrapError(err, "get repository installation token")
	}
	return ws.gitRepositoryWorkflow(gitRepository, accessToken), nil
}

func (ws *workflowService) getGitHubAccessToken(ctx context.Context, groupID string, repoURL string) (string, error) {
	gh := ws.env.GetGitHubAppService()
	if gh == nil {
		return "", status.UnimplementedError("No GitHub app configured")
	}
	app, err := gh.GetGitHubAppForAuthenticatedUser(ctx)
	if err != nil {
		return "", err
	}
	token, err := app.GetRepositoryInstallationToken(ctx, groupID, repoURL)
	if err != nil {
		return "", err
	}
	return token, nil
}

func (ws *workflowService) waitForWorkflowInvocationCreated(ctx context.Context, executionID, invocationID string) error {
	executionClient := ws.env.GetRemoteExecutionClient()
	if executionClient == nil {
		return status.UnimplementedError("Missing remote execution client.")
	}
	indb := ws.env.GetInvocationDB()

	errCh := make(chan error)
	opCh := make(chan *longrunningpb.Operation)

	waitStream, err := executionClient.WaitExecution(ctx, &repb.WaitExecutionRequest{
		Name: executionID,
	})
	if err != nil {
		return err
	}

	// Listen on operation stream in the background
	go func() {
		for {
			op, err := waitStream.Recv()
			if err == io.EOF {
				return
			}
			if err != nil {
				errCh <- err
				return
			}
			opCh <- op
		}
	}()

	log.CtxInfof(ctx, "Waiting for workflow invocation to be created")
	stage := repb.ExecutionStage_UNKNOWN
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-errCh:
			return err
		case op := <-opCh:
			stage = operation.ExtractStage(op)
		case <-time.After(1 * time.Second):
			// continue with for loop
		}
		if stage == repb.ExecutionStage_EXECUTING || stage == repb.ExecutionStage_COMPLETED {
			_, err := indb.LookupInvocation(ctx, invocationID)
			if err == nil {
				return nil
			}
			if !db.IsRecordNotFound(err) {
				return err
			}
		}
		if stage == repb.ExecutionStage_COMPLETED {
			return status.InternalErrorf("Failed to create workflow invocation (execution ID: %s)", executionID)
		}
	}
}

func (ws *workflowService) buildActionHistoryQuery(ctx context.Context, repoUrl string, pattern string, timeLimitMicros int64, onlyMainBranches bool) (*query_builder.Query, error) {
	q := query_builder.NewQuery(`SELECT repo_url, pattern, invocation_id, commit_sha, branch_name, created_at_usec, updated_at_usec, duration_usec, invocation_status, success FROM Invocations`)
	if err := perms.AddPermissionsCheckToQuery(ctx, ws.env, q); err != nil {
		return nil, err
	}
	authenticatedUser, err := ws.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		return nil, err
	}
	q.AddWhereClause("repo_url = ?", repoUrl)
	q.AddWhereClause("pattern = ?", pattern)
	// TODO(jdhollen): Efficiently fetch the default branch name for the
	// repo instead of guessing.
	if onlyMainBranches {
		q.AddWhereClause("branch_name IN ?", []string{"master", "main"})
	}
	q.AddWhereClause("role = ?", "CI_RUNNER")
	q.AddWhereClause("group_id = ?", authenticatedUser.GetGroupID())
	q.AddWhereClause("updated_at_usec > ?", timeLimitMicros)
	q.SetOrderBy("created_at_usec", false)
	q.SetLimit(30)

	return q, nil
}

func (ws *workflowService) GetWorkflowHistory(ctx context.Context) (*wfpb.GetWorkflowHistoryResponse, error) {
	if ws.env.GetDBHandle() == nil || ws.env.GetOLAPDBHandle() == nil {
		return nil, status.FailedPreconditionError("database not configured")
	} else if ws.env.GetGitHubAppService() == nil {
		return nil, status.FailedPreconditionError("GitHub app service not enabled")
	}
	gh := ws.env.GetGitHubAppService()
	if gh == nil {
		return nil, status.UnimplementedError("No GitHub app configured")
	}

	linkedRepos, err := gh.GetLinkedGitHubRepos(ctx)
	if err != nil {
		return nil, err
	}
	var repos []string
	for _, repo := range linkedRepos.GetRepos() {
		repos = append(repos, repo.RepoUrl)
	}
	if len(repos) == 0 {
		// Fall back to legacy workflow registrations.
		repos = []string{}
		workflows, err := ws.GetLegacyWorkflows(ctx)
		if err != nil {
			return nil, err
		}
		for _, wf := range workflows.GetWorkflow() {
			if wf.GetRepoUrl() != "" {
				repos = append(repos, wf.GetRepoUrl())
			}
		}
	}

	if len(repos) == 0 {
		return &wfpb.GetWorkflowHistoryResponse{}, nil
	}

	authenticatedUser, err := ws.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		return nil, err
	}
	// Only fetch workflow history for stuff that has run in the last 7 days.
	timeLimitMicros := time.Now().Add(-7 * 24 * time.Hour).UnixMicro()

	// Find the names of all of the actions for each repo.
	q := query_builder.NewQuery(`SELECT repo_url,pattern,count(1) AS total_runs, countIf(success) AS successful_runs, toInt64(avg(duration_usec)) AS average_duration, countIf(branch_name IN ('master', 'main')) AS main_branch_runs FROM Invocations`)
	q.AddWhereClause("repo_url IN ?", repos)
	q.AddWhereClause("role = ?", "CI_RUNNER")
	q.AddWhereClause("notEmpty(pattern)")

	// Clickhouse doesn't have an explicit perms column, so we only do auth
	// on group ID on this query path.  We don't really have a single-user
	// use case for workflows and we don't have anonymous access to the
	// workflow status page, so this should be fine.
	q.AddWhereClause("group_id = ?", authenticatedUser.GetGroupID())
	q.AddWhereClause("invocation_status = ?", int(inspb.InvocationStatus_COMPLETE_INVOCATION_STATUS))
	q.AddWhereClause("updated_at_usec > ?", timeLimitMicros)
	q.SetGroupBy("repo_url,pattern")

	type actionQueryOut struct {
		RepoUrl         string
		Pattern         string
		TotalRuns       int64
		SuccessfulRuns  int64
		AverageDuration int64
		MainBranchRuns  int64
	}

	qStr, qArgs := q.Build()
	rq := ws.env.GetOLAPDBHandle().NewQuery(ctx, "workflow_service_get_actions").Raw(qStr, qArgs...)

	actionHistoryQArgs := make([]any, 0)
	actionHistoryQStrs := make([]string, 0)
	workflows := make(map[string]map[string]*wfpb.ActionHistory)

	err = db.ScanEach(rq, func(ctx context.Context, row *actionQueryOut) error {
		onlyFetchMainBranchRuns := row.MainBranchRuns > 0
		q, err := ws.buildActionHistoryQuery(ctx, row.RepoUrl, row.Pattern, timeLimitMicros, onlyFetchMainBranchRuns)
		if err != nil {
			return err
		}
		actionQStr, actionQArgs := q.Build()
		actionHistoryQArgs = append(actionHistoryQArgs, actionQArgs...)
		actionHistoryQStrs = append(actionHistoryQStrs, "("+actionQStr+")")
		summary := &wfpb.ActionHistory_Summary{
			TotalRuns:       row.TotalRuns,
			SuccessfulRuns:  row.SuccessfulRuns,
			AverageDuration: durationpb.New(time.Duration(row.AverageDuration) * time.Microsecond),
		}
		if _, ok := workflows[row.RepoUrl]; !ok {
			workflows[row.RepoUrl] = make(map[string]*wfpb.ActionHistory)
		}
		workflows[row.RepoUrl][row.Pattern] = &wfpb.ActionHistory{ActionName: row.Pattern, Summary: summary}
		return nil
	})
	if err != nil {
		return nil, status.WrapError(err, "failed to fetch workflow action summary")
	}

	// No workflows configured for any repos yet.
	if len(actionHistoryQStrs) == 0 {
		return &wfpb.GetWorkflowHistoryResponse{}, nil
	}
	finalActionHistoryQStr := strings.Join(actionHistoryQStrs, " UNION ALL ")

	rq = ws.env.GetDBHandle().NewQuery(ctx, "workflow_service_query_history").Raw(
		finalActionHistoryQStr, actionHistoryQArgs...)

	type historyQueryOut struct {
		RepoUrl          string
		Pattern          string
		InvocationId     string
		CommitSha        string
		BranchName       string
		CreatedAtUsec    int64
		UpdatedAtUsec    int64
		DurationUsec     int64
		InvocationStatus int64
		Success          bool
	}

	err = db.ScanEach(rq, func(ctx context.Context, row *historyQueryOut) error {
		entry := &wfpb.ActionHistory_Entry{
			Status:        inspb.InvocationStatus(row.InvocationStatus),
			Success:       row.Success,
			CommitSha:     row.CommitSha,
			BranchName:    row.BranchName,
			InvocationId:  row.InvocationId,
			Duration:      durationpb.New(time.Duration(row.DurationUsec) * time.Microsecond),
			CreatedAtUsec: row.CreatedAtUsec,
			UpdatedAtUsec: row.UpdatedAtUsec,
		}

		workflows[row.RepoUrl][row.Pattern].Entries = append(workflows[row.RepoUrl][row.Pattern].Entries, entry)
		return nil
	})
	if err != nil {
		return nil, status.WrapError(err, "failed to fetch workflow action history")
	}

	// OKAY! We have everything, now we'll just sort and build the response.
	res := &wfpb.GetWorkflowHistoryResponse{}

	for repoUrl := range workflows {
		wfHistory := &wfpb.GetWorkflowHistoryResponse_WorkflowHistory{
			RepoUrl: repoUrl,
		}

		// Sort actions by name.
		actions := make([]string, 0, len(workflows[repoUrl]))
		for action := range workflows[repoUrl] {
			actions = append(actions, action)
		}
		sort.Strings(actions)
		for _, action := range actions {
			wfHistory.ActionHistory = append(wfHistory.ActionHistory, workflows[repoUrl][action])
		}
		res.WorkflowHistory = append(res.WorkflowHistory, wfHistory)
	}

	return res, nil
}

func (ws *workflowService) GetReposForLegacyGitHubApp(ctx context.Context, req *wfpb.GetReposRequest) (*wfpb.GetReposResponse, error) {
	if req.GetGitProvider() == wfpb.GitProvider_UNKNOWN_GIT_PROVIDER {
		return nil, status.FailedPreconditionError("Unknown git provider")
	}
	token, err := ws.legacyGithubTokenForAuthorizedGroup(ctx, req.GetRequestContext())
	if err != nil {
		return nil, err
	}
	urls, err := listGitHubRepoURLs(ctx, token)
	if err != nil {
		return nil, status.WrapErrorf(err, "failed to list GitHub repo URLs")
	}
	res := &wfpb.GetReposResponse{}
	for _, url := range urls {
		res.Repo = append(res.Repo, &wfpb.Repo{Url: url})
	}
	return res, nil
}

func (ws *workflowService) legacyGithubTokenForAuthorizedGroup(ctx context.Context, reqCtx *ctxpb.RequestContext) (string, error) {
	d := ws.env.GetUserDB()
	if d == nil {
		return "", status.FailedPreconditionError("Missing UserDB")
	}
	u, err := ws.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		return "", err
	}
	g, err := d.GetGroupByID(ctx, u.GetGroupID())
	if err != nil {
		return "", err
	}
	if g.GithubToken == nil || *g.GithubToken == "" {
		return "", status.FailedPreconditionError("The selected group does not have a GitHub account linked")
	}
	return *g.GithubToken, nil
}

func listGitHubRepoURLs(ctx context.Context, accessToken string) ([]string, error) {
	ts := oauth2.StaticTokenSource(&oauth2.Token{AccessToken: accessToken})
	tc := oauth2.NewClient(ctx, ts)
	client := githubapi.NewClient(tc)
	repos, res, err := client.Repositories.List(ctx, "", &githubapi.RepositoryListOptions{
		Sort: "updated",
	})
	if err != nil {
		if res != nil && res.StatusCode == 401 {
			return nil, status.PermissionDeniedError(err.Error())
		}
		// TODO: transform GH HTTP response to proper gRPC status code
		return nil, err
	}
	urls := []string{}
	for _, repo := range repos {
		if repo.HTMLURL == nil {
			continue
		}
		urls = append(urls, *repo.HTMLURL)
	}
	return urls, nil
}

func (ws *workflowService) readWorkflowForWebhook(ctx context.Context, webhookID string) (*tables.Workflow, error) {
	if ws.env.GetDBHandle() == nil {
		return nil, status.FailedPreconditionError("database not configured")
	}
	if webhookID == "" {
		return nil, status.InvalidArgumentError("A webhook ID is required.")
	}
	tw := &tables.Workflow{}
	rq := ws.env.GetDBHandle().NewQuery(ctx, "workflow_service_get_workflow_for_webhook").Raw(`
		SELECT * FROM "Workflows" WHERE webhook_id = ?`, webhookID)
	if err := rq.Take(tw); err != nil {
		if db.IsRecordNotFound(err) {
			return nil, status.NotFoundErrorf("workflow not found for id %q", webhookID)
		}
		return nil, err
	}
	return tw, nil
}

func (ws *workflowService) createBBURL(ctx context.Context, path string) (string, error) {
	return subdomain.ReplaceURLSubdomain(ctx, ws.env, build_buddy_url.WithPath(path).String())
}

// Creates an action that executes the CI runner for the given workflow and params.
// Returns the digest of the action as well as the invocation ID that the CI runner
// will assign to the workflow invocation.
func (ws *workflowService) createActionForWorkflow(ctx context.Context, wf *tables.Workflow, wd *interfaces.WebhookData, isTrusted bool, ak *tables.APIKey, instanceName string, workflowAction *config.Action, invocationID string, extraArgs []string, env map[string]string, retry bool) (*repb.Digest, error) {
	cache := ws.env.GetCache()
	if cache == nil {
		return nil, status.UnavailableError("No cache configured.")
	}

	group, err := ws.env.GetUserDB().GetGroupByID(ctx, wf.GroupID)
	if err != nil {
		return nil, err
	}
	envVars := []*repb.Command_EnvironmentVariable{
		{Name: "CI", Value: "true"},
		{Name: "BUILD_USER", Value: cmp.Or(group.Name, wf.GroupID)},
		{Name: "GIT_COMMIT", Value: wd.SHA},
		{Name: "GIT_BRANCH", Value: wd.PushedBranch},
		{Name: "GIT_TAG", Value: wd.PushedTag},
		{Name: "GIT_BASE_BRANCH", Value: wd.TargetBranch},
		{Name: "GIT_REPO_DEFAULT_BRANCH", Value: wd.TargetRepoDefaultBranch},
		{Name: "GIT_PR_NUMBER", Value: fmt.Sprintf("%d", wd.PullRequestNumber)},
		{Name: ci_runner_env.BuildBuddyInvocationIDEnvVarName, Value: invocationID},
		{Name: ci_runner_env.BuildBuddyActionNameEnvVarName, Value: workflowAction.Name},
		{Name: ci_runner_env.BuildBuddyTriggerEventEnvVarName, Value: wd.EventName},
	}
	envVars = append(envVars, ci_runner_util.ExtraEnvVars(ctx, experiments.WithContext("workflow_action_name", workflowAction.Name))...)
	for k, v := range workflowAction.Env {
		envVars = append(envVars, &repb.Command_EnvironmentVariable{
			Name:  k,
			Value: v,
		})
	}
	for k, v := range env {
		envVars = append(envVars, &repb.Command_EnvironmentVariable{
			Name:  k,
			Value: v,
		})
	}
	workflowUser := workflowAction.User
	if workflowUser == "" && wf.GitRepository != nil && wf.GitRepository.DefaultNonRootRunner {
		workflowUser = nonRootUser
	}

	containerImage := ""
	isolationType := ""
	os := strings.ToLower(workflowAction.OS)
	computeUnits := *workflowsMacComputeUnits
	// Use the CI runner image if the OS supports containerized actions.
	isSharedFirecrackerWorkflow := *enableFirecracker && !workflowAction.SelfHosted
	if os == "" || os == platform.LinuxOperatingSystemName {
		computeUnits = *workflowsLinuxComputeUnits
		containerImage = ws.containerImage(workflowAction)
		if isSharedFirecrackerWorkflow {
			isolationType = string(platform.FirecrackerContainerType)
			// When using Firecracker, write all outputs to the scratch disk, which
			// has more space than the workspace disk and doesn't need to be extracted
			// to the executor between action runs.
			wd := filepath.Join(workflowHomeDir(workflowUser), "workspace")
			envVars = append(envVars, &repb.Command_EnvironmentVariable{Name: "WORKDIR_OVERRIDE", Value: wd})
		}
	}
	if os == platform.DarwinOperatingSystemName && !isTrusted {
		return nil, ApprovalRequired
	}
	// Make the "outer" workflow invocation public if the target repo is public,
	// so that workflow commit status details can be seen by contributors.
	visibility := ""
	if wd.IsTargetRepoPublic {
		visibility = "PUBLIC"
	}
	if workflowAction.Visibility != "" {
		visibility = workflowAction.Visibility
	}
	includeSecretsPropertyValue := "false"
	if isTrusted && ws.env.GetSecretService() != nil {
		includeSecretsPropertyValue = "true"
	}
	estimatedDisk := workflowAction.ResourceRequests.GetEstimatedDisk()
	if estimatedDisk == "" {
		estimatedDisk = fmt.Sprintf("%d", 20_000_000_000) // 20 GB
	}
	useSelfHostedExecutors := "false"
	if workflowAction.SelfHosted {
		useSelfHostedExecutors = "true"
	}
	besResultsURL, err := ws.createBBURL(ctx, "/invocation/")
	if err != nil {
		return nil, err
	}

	var groupStatus grpb.Group_GroupStatus
	if c, err := claims.ClaimsFromContext(ctx); err == nil {
		groupStatus = c.GetGroupStatus()
	}
	runnerTimeout, err := ci_runner_util.RunnerTimeout(ctx, workflowAction.Timeout, workflowAction.Name, groupStatus)
	if err != nil {
		return nil, err
	}

	inputRootDigest, err := ci_runner_util.UploadInputRoot(ctx, ws.env.GetByteStreamClient(), ws.env.GetCache(), instanceName, os, workflowAction.Arch)
	if err != nil {
		return nil, err
	}

	yamlBytes, err := yaml.Marshal(workflowAction)
	if err != nil {
		return nil, err
	}
	serializedAction := base64.StdEncoding.EncodeToString(yamlBytes)

	args := []string{
		"./" + ci_runner_util.ExecutableName,
		"--invocation_id=" + invocationID,
		"--action_name=" + workflowAction.Name,
		"--bes_backend=" + events_api_url.String(),
		"--bes_results_url=" + besResultsURL,
		"--cache_backend=" + cache_api_url.String(),
		"--rbe_backend=" + remote_exec_api_url.String(),
		"--remote_instance_name=" + instanceName,
		"--digest_function=" + repb.DigestFunction_BLAKE3.String(),
		"--commit_sha=" + wd.SHA,
		"--pushed_repo_url=" + wd.PushedRepoURL,
		"--pushed_branch=" + wd.PushedBranch,
		"--pushed_tag=" + wd.PushedTag,
		"--pull_request_number=" + fmt.Sprintf("%d", wd.PullRequestNumber),
		"--target_repo_url=" + wd.TargetRepoURL,
		"--target_branch=" + wd.TargetBranch,
		"--visibility=" + visibility,
		"--workflow_id=" + wf.WorkflowID,
		"--trigger_event=" + wd.EventName,
		"--bazel_command=" + ws.ciRunnerBazelCommand(ctx, wf, workflowAction),
		"--debug=" + fmt.Sprintf("%v", ws.ciRunnerDebugMode()),
		"--timeout=" + runnerTimeout.Duration.String(),
		"--serialized_action=" + serializedAction,
		"--timeout_reason=" + runnerTimeout.Reason,
	}

	// Recycle workflow runners by default.
	enableRunnerRecycling := true

	for _, filter := range workflowAction.GetGitFetchFilters() {
		args = append(args, "--git_fetch_filters="+filter)
	}
	if workflowAction.GitFetchDepth != nil {
		args = append(args, fmt.Sprintf("--git_fetch_depth=%d", *workflowAction.GitFetchDepth))
	}
	args = append(args, ci_runner_util.GitFetchLowSpeedRetryFlags(ctx, experiments.WithContext("workflow_action_name", workflowAction.Name))...)
	for _, path := range workflowAction.GitCleanExclude {
		args = append(args, "--git_clean_exclude="+path)
	}
	args = append(args, extraArgs...)

	cmd := &repb.Command{
		EnvironmentVariables: envVars,
		Arguments:            args,
		Platform: &repb.Platform{
			Properties: []*repb.Platform_Property{
				{Name: "Pool", Value: ws.poolForAction(ctx, workflowAction)},
				{Name: "OSFamily", Value: os},
				{Name: "Arch", Value: workflowAction.Arch},
				{Name: platform.DockerUserPropertyName, Value: workflowUser},
				{Name: "workload-isolation-type", Value: isolationType},
				{Name: "container-image", Value: containerImage},
				{Name: "use-self-hosted-executors", Value: useSelfHostedExecutors},

				// Pass the workflow ID to the executor so that it can try to assign
				// this task to a runner which has previously executed the workflow.
				{Name: "workflow-id", Value: wf.WorkflowID},
				{Name: platform.IncludeSecretsPropertyName, Value: includeSecretsPropertyValue},
				{Name: platform.EstimatedComputeUnitsPropertyName, Value: fmt.Sprintf("%d", computeUnits)},
				{Name: platform.EstimatedFreeDiskPropertyName, Value: estimatedDisk},
				{Name: platform.EstimatedMemoryPropertyName, Value: workflowAction.ResourceRequests.GetEstimatedMemory()},
				{Name: platform.EstimatedCPUPropertyName, Value: workflowAction.ResourceRequests.GetEstimatedCPU()},
				{Name: platform.RetryPropertyName, Value: fmt.Sprintf("%v", retry)},
				{Name: platform.AllowRemoteSnapshotsPropertyName, Value: "true"},
			},
		},
	}

	if enableRunnerRecycling {
		// Reuse the container/VM for the CI runner across executions if
		// possible, and also keep the git repo around so it doesn't need to be
		// re-cloned each time.
		cmd.Platform.Properties = append(cmd.Platform.Properties, []*repb.Platform_Property{
			{Name: "recycle-runner", Value: "true"},
			{Name: "runner-recycling-max-wait", Value: (*ci_runner_util.RecycledCIRunnerMaxWait).String()},
			{Name: "preserve-workspace", Value: "true"},
		}...)
	}

	if isSharedFirecrackerWorkflow {
		// For firecracker workflows, init dockerd in case local actions or
		// setup scripts want to use it.
		cmd.Platform.Properties = append(cmd.Platform.Properties, &repb.Platform_Property{
			Name:  "init-dockerd",
			Value: "true",
		})
	} else {
		// For docker/podman workflows, run with `--init` so that the bazel
		// process can be reaped.
		cmd.Platform.Properties = append(cmd.Platform.Properties, &repb.Platform_Property{
			Name:  platform.DockerInitPropertyName,
			Value: "true",
		})
	}

	customPlatformProps := make([]*repb.Platform_Property, 0, len(workflowAction.PlatformProperties))
	for k, v := range workflowAction.PlatformProperties {
		customPlatformProps = append(customPlatformProps, &repb.Platform_Property{
			Name:  k,
			Value: v,
		})
	}
	cmd.Platform.Properties = append(cmd.Platform.Properties, customPlatformProps...)
	rexec.NormalizeCommand(cmd)

	cmdDigest, err := cachetools.UploadProtoToCAS(ctx, cache, instanceName, repb.DigestFunction_BLAKE3, cmd)
	if err != nil {
		return nil, err
	}
	action := &repb.Action{
		CommandDigest:   cmdDigest,
		InputRootDigest: inputRootDigest,
		DoNotCache:      true,
		// Set the action timeout slightly longer than the CI runner timeout, so
		// that we allow the CI runner to finalize the outer workflow invocation
		// once the timeout has elapsed, but if the CI runner takes too long to
		// finalize, we can still kill the action.
		Timeout:  durationpb.New(runnerTimeout.Duration + TimeoutGracePeriod),
		Platform: cmd.GetPlatform(),
	}

	actionDigest, err := cachetools.UploadProtoToCAS(ctx, cache, instanceName, repb.DigestFunction_BLAKE3, action)
	return actionDigest, err
}

func (ws *workflowService) poolForAction(ctx context.Context, action *config.Action) string {
	if action.SelfHosted && action.Pool != "" {
		return action.Pool
	}
	if poolOverride := ci_runner_util.PoolOverride.Get(ctx, experiments.WithContext("workflow-name", action.Name)); poolOverride != "" {
		return poolOverride
	}
	return ws.WorkflowsPoolName()
}

func (ws *workflowService) WorkflowsPoolName() string {
	if remote_execution_config.RemoteExecutionEnabled() && *workflowsPoolName != "" {
		return *workflowsPoolName
	}
	return platform.DefaultPoolValue
}

func (ws *workflowService) containerImage(action *config.Action) string {
	if action.ContainerImage != "" {
		return ws.resolveImageAliases(action.ContainerImage)
	}
	return *workflowsDefaultImage
}

func (ws *workflowService) resolveImageAliases(value string) string {
	// Let people write "container_image: ubuntu-<VERSION>" as a shorthand for
	// "latest ubuntu <VERSION> image".
	if value == "ubuntu-18.04" {
		return platform.DockerPrefix + platform.Ubuntu18_04WorkflowsImage
	}
	if value == "ubuntu-20.04" {
		return platform.DockerPrefix + platform.Ubuntu20_04WorkflowsImage
	}
	if value == "ubuntu-22.04" {
		return platform.DockerPrefix + platform.Ubuntu22_04WorkflowsImage
	}
	if value == "ubuntu-24.04" {
		return platform.DockerPrefix + platform.Ubuntu24_04WorkflowsImage
	}

	// Otherwise, interpret container_image the same way we treat it for RBE
	// actions.
	return value
}

func (ws *workflowService) ciRunnerDebugMode() bool {
	return remote_execution_config.RemoteExecutionEnabled() && *workflowsCIRunnerDebug
}

func (ws *workflowService) ciRunnerBazelCommand(ctx context.Context, wf *tables.Workflow, workflowAction *config.Action) string {
	if bazelCommandOverride := ci_runner_util.BazelCommandOverride.Get(ctx, experiments.WithContext("workflow-name", workflowAction.Name)); bazelCommandOverride != "" {
		return bazelCommandOverride
	}

	useCLI := false
	if wf.GitRepository != nil {
		useCLI = wf.GitRepository.UseCLIInRemoteRunners
	}
	if workflowAction.BazelUseCLI != nil {
		useCLI = *workflowAction.BazelUseCLI
	}
	if useCLI {
		return "bb"
	}
	return *workflowsCIRunnerBazelCommand
}

func (ws *workflowService) apiKeyForWorkflow(ctx context.Context, wf *tables.Workflow) (*tables.APIKey, error) {
	k, err := ws.env.GetAuthDB().GetAPIKeyForInternalUseOnly(ctx, wf.GroupID)
	if err != nil {
		return nil, status.WrapErrorf(err, "failed to get API key for workflow")
	}
	return k, nil
}

func (ws *workflowService) gitProviderForRequest(r *http.Request) (interfaces.GitProvider, error) {
	for _, provider := range ws.env.GetGitProviders() {
		if provider.MatchWebhookRequest(r) {
			return provider, nil
		}
	}
	return nil, status.UnimplementedErrorf("failed to classify Git provider from webhook request: %+v", r)
}

func (ws *workflowService) checkStartWorkflowPreconditions(ctx context.Context) error {
	if ws.env.GetDBHandle() == nil {
		return status.FailedPreconditionError("database not configured")
	}
	if ws.env.GetRemoteExecutionClient() == nil {
		return status.UnavailableError("Remote execution not configured.")
	}
	return nil
}

// fetchWorkflowConfig returns the BuildBuddyConfig from the repo, or the
// default BuildBuddyConfig if that setting is enabled.
//
// It returns nil (the "do nothing" signal) when there are no actions to run:
// the repo has no buildbuddy.yaml, isn't using the default config, and
// no additional settings (like codesearch) contribute actions.
func (ws *workflowService) fetchWorkflowConfig(ctx context.Context, gitProvider interfaces.GitProvider, workflow *tables.Workflow, webhookData *interfaces.WebhookData, useDefaultBranch bool) (*config.BuildBuddyConfig, error) {
	repoURL := webhookData.PushedRepoURL
	workflowRef := webhookData.SHA
	if workflowRef == "" {
		if webhookData.PushedBranch != "" {
			workflowRef = webhookData.PushedBranch
		} else if webhookData.PushedTag != "" {
			workflowRef = webhookData.PushedTag
		}
	}
	if useDefaultBranch {
		repoURL = workflow.RepoURL
		workflowRef = webhookData.TargetRepoDefaultBranch
	}

	var c *config.BuildBuddyConfig
	b, err := gitProvider.GetFileContents(ctx, workflow.AccessToken, repoURL, config.FilePath, workflowRef)
	if err == nil {
		c, err = config.NewConfig(bytes.NewReader(b))
		if err != nil {
			return nil, err
		}

		if err := ws.validateCronTriggers(c); err != nil {
			return nil, err
		}
	} else {
		if status.IsNotFoundError(err) {
			if workflow.GitRepository != nil && !workflow.GitRepository.UseDefaultWorkflowConfig {
				// The repo has no buildbuddy.yaml and isn't using the default
				// config, so the user has no actions of their own. Start from an
				// empty config rather than bailing out, so that codesearch
				// indexing actions can still be appended below if enabled.
				c = &config.BuildBuddyConfig{}
			} else {
				c = config.GetDefault(webhookData.TargetRepoDefaultBranch)
			}
		} else {
			return nil, err
		}
	}

	if err := ws.addCodesearchActionsIfEnabled(ctx, c, workflow, webhookData); err != nil {
		return nil, err
	}

	// If there are no actions to run, return nil to signal "do nothing", which
	// callers distinguish from a config with actions (e.g. to clean up orphaned
	// scheduled runs).
	if len(c.Actions) == 0 {
		return nil, nil
	}
	return c, nil
}

func (ws *workflowService) isTrustedCommit(ctx context.Context, gitProvider interfaces.GitProvider, wf *tables.Workflow, wd *interfaces.WebhookData) (bool, error) {
	// If the commit was pushed directly to the target repo then the commit must
	// already be trusted.
	if !isFork(wd) {
		return true, nil
	}
	if wd.PullRequestAuthor == "" {
		return false, status.FailedPreconditionErrorf("missing pull request author for %s event (workflow %s)", wd.EventName, wf.WorkflowID)
	}
	// Otherwise make an API call to check whether the user is a trusted
	// collaborator.
	return gitProvider.IsTrusted(ctx, wf.AccessToken, wd.TargetRepoURL, wd.PullRequestAuthor)
}

func (ws *workflowService) HandleRepositoryEvent(ctx context.Context, repo *tables.GitRepository, wd *interfaces.WebhookData, accessToken string) error {
	provider, err := ws.providerForRepo(repo.RepoURL)
	if err != nil {
		return err
	}
	wf := ws.gitRepositoryWorkflow(repo, accessToken).Workflow
	return ws.enqueueStartWorkflowTask(ctx, provider, wd, wf)
}

func (ws *workflowService) startLegacyWorkflow(ctx context.Context, webhookID string, r *http.Request) error {
	if err := ws.checkStartWorkflowPreconditions(ctx); err != nil {
		return err
	}
	gitProvider, err := ws.gitProviderForRequest(r)
	if err != nil {
		return err
	}
	wd, err := gitProvider.ParseWebhookData(r)
	if err != nil {
		return err
	}
	if wd == nil {
		return nil
	}
	log.CtxDebugf(ctx, "Parsed webhook data: %s", webhook_data.DebugString(wd))
	wf, err := ws.readWorkflowForWebhook(ctx, webhookID)
	if err != nil {
		return status.WrapErrorf(err, "failed to lookup workflow for webhook ID %q", webhookID)
	}
	return ws.enqueueStartWorkflowTask(ctx, gitProvider, wd, wf)
}

// getSlashCommandActions returns the actions to run for a pull request
// slash command.
// Returns no actions if the slash command should be ignored.
func (ws *workflowService) getSlashCommandActions(ctx context.Context, gitProvider interfaces.GitProvider, wf *tables.Workflow, wd *interfaces.WebhookData) (*interfaces.WebhookData, []*config.Action, bool, error) {
	action, ok := slashcommand.WorkflowAction(wd.CommentBody)
	if !ok {
		log.CtxInfof(ctx, "Ignoring unsupported pull request slash command %q", wd.CommentBody)
		return nil, nil, false, nil
	}

	// Only trusted commenters may run slash commands.
	isCommenterTrusted, err := gitProvider.IsTrusted(ctx, wf.AccessToken, wd.TargetRepoURL, wd.CommentAuthor)
	if err != nil {
		return nil, nil, false, err
	}
	if !isCommenterTrusted {
		log.CtxInfof(ctx, "Ignoring slash command %q from untrusted user %q", wd.CommentBody, wd.CommentAuthor)
		return nil, nil, false, nil
	}

	// The payload for comments doesn't include some metadata required to run a workflow, so fetch it from
	// the associated pull request.
	prData, err := gitProvider.GetPullRequestData(ctx, wf.AccessToken, wd.TargetRepoURL, wd.PullRequestNumber)
	if err != nil {
		return nil, nil, false, status.WrapError(err, "fetch pull request data for slash command")
	}
	resolved := *wd
	resolved.PushedRepoURL = prData.PushedRepoURL
	resolved.PushedBranch = prData.PushedBranch
	resolved.SHA = prData.SHA
	resolved.TargetBranch = prData.TargetBranch
	resolved.PullRequestAuthor = prData.PullRequestAuthor
	resolved.PullRequestIsDraft = prData.PullRequestIsDraft

	// A trusted commenter only authorizes dispatching the command. It doesn't
	// vouch for the pull request's code, which a fork author can change after
	// the commenter last reviewed it (or even between the comment and the
	// metadata fetch above). Commands on pull requests from untrusted authors
	// must run as untrusted so that their code never gets access to secrets.
	isTrusted, err := ws.isTrustedCommit(ctx, gitProvider, wf, &resolved)
	if err != nil {
		return nil, nil, false, err
	}
	actions := ws.suppressActions(ctx, wf, &resolved, []*config.Action{action})
	return &resolved, actions, isTrusted, nil
}

// getWorkflowActions returns the actions from the repo's workflow config that match
// the webhook event, along with whether the event's commit is trusted. Returns
// no actions if the event should be ignored.
func (ws *workflowService) getWorkflowActions(ctx context.Context, gitProvider interfaces.GitProvider, wf *tables.Workflow, wd *interfaces.WebhookData) ([]*config.Action, bool, error) {
	isTrusted, err := ws.isTrustedCommit(ctx, gitProvider, wf, wd)
	if err != nil {
		return nil, false, err
	}
	// If this is a PR approval event and the PR is untrusted, then re-run the
	// workflow as a trusted workflow, but only if the approver is trusted, and
	// only if the PR is not already trusted (to avoid unnecessary re-runs).
	if wd.PullRequestApprover != "" {
		if isTrusted {
			log.CtxInfof(ctx, "Ignoring approving pull request review for %s (pull request is already trusted)", wf.WorkflowID)
			return nil, false, nil
		}
		isApproverTrusted, err := gitProvider.IsTrusted(ctx, wf.AccessToken, wd.TargetRepoURL, wd.PullRequestApprover)
		if err != nil {
			return nil, false, err
		}
		if !isApproverTrusted {
			log.CtxInfof(ctx, "Ignoring approving pull request review for %s (approver is untrusted)", wf.WorkflowID)
			return nil, false, nil
		}
		isTrusted = true
	}

	cfg, fetchErr := ws.fetchWorkflowConfig(ctx, gitProvider, wf, wd, !isTrusted /*=useDefaultBranch*/)
	if fetchErr != nil {
		if err := ws.createWorkflowConfigErrorStatus(ctx, wf, wd, fetchErr); err != nil {
			log.CtxWarningf(ctx, "Failed to create workflow config error status: %s", err)
		}
		return nil, false, status.WrapError(fetchErr, "fetch workflow config")
	}

	if shouldUpdateScheduledWorkflows(wd, wf.GitRepository) {
		err := ws.updateScheduledWorkflows(ctx, wf.GitRepository, cfg, wd.TargetRepoDefaultBranch)
		if err != nil {
			return nil, false, err
		}
	}

	// If there is no config, the user does not have one configured.
	// Do nothing in this case.
	if cfg == nil {
		return nil, false, nil
	}

	actions, err := ws.filterActions(ctx, wf, wd, cfg.Actions, nil /*actionFilter*/)
	if err != nil {
		return nil, false, err
	}
	return actions, isTrusted, nil
}

func (ws *workflowService) startWorkflow(ctx context.Context, gitProvider interfaces.GitProvider, wd *interfaces.WebhookData, wf *tables.Workflow, requestedAt time.Time) error {
	var actions []*config.Action
	var isTrusted bool
	var err error
	if wd.EventName == webhook_data.EventName.PullRequestComment {
		wd, actions, isTrusted, err = ws.getSlashCommandActions(ctx, gitProvider, wf, wd)
	} else {
		actions, isTrusted, err = ws.getWorkflowActions(ctx, gitProvider, wf, wd)
	}
	if err != nil {
		return err
	}
	if len(actions) == 0 {
		return nil
	}

	apiKey, err := ws.apiKeyForWorkflow(ctx, wf)
	if err != nil {
		return err
	}

	var wg sync.WaitGroup
	for _, action := range actions {
		invocationUUID, err := guuid.NewRandom()
		if err != nil {
			return err
		}
		invocationID := invocationUUID.String()

		// Start executions in parallel to help reduce workflow start latency
		// for repos with lots of workflow actions.
		wg.Go(func() {
			// Webhook triggered workflows should always be retried, because they
			// don't have a client to retry for them
			shouldRetry := true
			if _, err := ws.executeWorkflowAction(ctx, apiKey, wf, wd, isTrusted, action, invocationID, nil /*=extraCIRunnerArgs*/, nil /*env*/, nil /*remoteHeaders*/, shouldRetry, requestedAt); err != nil {
				log.CtxErrorf(ctx, "Failed to execute workflow %s (%s) action %q: %s", wf.WorkflowID, wf.RepoURL, action.Name, err)
			}
		})
	}
	wg.Wait()
	return nil
}

// Order successful enqueues by request time, not by when concurrent webhook
// workers finish dispatch. If a newer request already won, cancel the caller.
// Remember the previous ID so retrying the script returns the same result.
var registerWorkflowRunScript = redis.NewScript(`
	local current = redis.call("HMGET", KEYS[1], "order", "id", "previous")
	if current[1] and current[1] > ARGV[1] then
		return ARGV[2]
	end
	if current[1] == ARGV[1] then
		return current[3]
	end
	local previous = current[2] or ""
	redis.call("HSET", KEYS[1], "order", ARGV[1], "id", ARGV[2], "previous", previous)
	redis.call("EXPIRE", KEYS[1], ARGV[3])
	return previous
`)

// Queued runners already have execution records, but aren't searchable until
// their build-event streams have supplied the workflow metadata.
func (ws *workflowService) registerWorkflowRun(ctx context.Context, wf *tables.Workflow, wd *interfaces.WebhookData, action *config.Action, invocationID string, requestedAt time.Time) string {
	rdb := ws.env.GetRemoteExecutionRedisClient()
	if rdb == nil {
		return ""
	}
	scope := []string{wf.GroupID, wf.RepoURL, normalizedPushedRepoURL(wd), wd.PushedBranch, action.Name}
	key := fmt.Sprintf("workflowRun/%x", sha256.Sum256(fmt.Appendf(nil, "%q", scope)))
	// Fixed width for lexicographic comparison, with the UUID breaking ties.
	order := fmt.Sprintf("%020d:%s", requestedAt.UnixNano(), invocationID)
	// Match the scheduler's task TTL. No per-run cleanup is needed.
	const ttl = 24 * time.Hour
	id, err := registerWorkflowRunScript.Run(ctx, rdb, []string{key}, order, invocationID, int64(ttl.Seconds())).Text()
	if err != nil {
		log.CtxWarningf(ctx, "Failed to track queued workflow: %s", err)
		return ""
	}
	return id
}

func (ws *workflowService) handleWorkflowQueued(ctx context.Context, action *config.Action, wf *tables.Workflow, wd *interfaces.WebhookData, invocationID string, requestedAt time.Time) {
	cancelOlder := wd.PushedBranch != "" && ws.env.GetRemoteExecutionService() != nil &&
		!action.AllowsConcurrentRunsOnBranch(wd.PushedBranch, wd.TargetRepoDefaultBranch)
	var supersededID string
	if cancelOlder {
		supersededID = ws.registerWorkflowRun(ctx, wf, wd, action, invocationID, requestedAt)
	}
	// Don't let status API retries delay cancellation, and don't publish a
	// stale queued status if a newer request already won.
	var wg sync.WaitGroup
	if supersededID != invocationID {
		wg.Go(func() {
			if err := ws.createQueuedStatus(ctx, wf, wd, action.Name, invocationID); err != nil {
				log.CtxWarningf(ctx, "Failed to publish workflow action queued status to GitHub: %s", err)
			}
		})
		defer wg.Wait()
	}
	if !cancelOlder {
		return
	}

	cancel := func(id string) {
		if err := ws.env.GetRemoteExecutionService().Cancel(ctx, id); err != nil {
			emitCancellationMetric(wf.GroupID, action, "duplicate_cancel_error")
			log.CtxWarningf(ctx, "Failed to cancel workflow %s on branch %q: %s", id, wd.PushedBranch, err)
			return
		}
		emitCancellationMetric(wf.GroupID, action, "duplicate_cancel")
		log.CtxInfof(ctx, "Cancelled superseded workflow %s on branch %q", id, wd.PushedBranch)
	}
	if supersededID == invocationID {
		cancel(invocationID)
		return
	}
	if supersededID != "" {
		// A missing invocation means the runner may still be queued.
		// Don't post a terminal status on its behalf: another branch can
		// own the same commit and action, and Cancel is best effort.
		inv, err := ws.env.GetInvocationDB().LookupInvocation(ctx, supersededID)
		if db.IsRecordNotFound(err) || (err == nil && inv.InvocationStatus == int64(inspb.InvocationStatus_PARTIAL_INVOCATION_STATUS)) {
			cancel(supersededID)
		} else if err != nil {
			log.CtxWarningf(ctx, "Failed to look up superseded workflow %s: %s", supersededID, err)
			// Let the search below try this invocation too.
			supersededID = ""
		}
	}

	// Keep searching for older runs that weren't registered, such as
	// those that allowed concurrency. Without their request times we can
	// only safely cancel runners already visible when this request arrived.
	if ws.env.GetInvocationSearchService() == nil {
		return
	}
	searchResp, err := ws.env.GetInvocationSearchService().QueryInvocations(ctx, &inpb.SearchInvocationRequest{
		Query: &inpb.InvocationQuery{
			RepoUrl:    wf.RepoURL,
			BranchName: wd.PushedBranch,
			Pattern:    action.Name,
			Role:       []string{"CI_RUNNER"},
			Status:     []inspb.OverallStatus{inspb.OverallStatus_IN_PROGRESS},
		},
	})
	if err != nil {
		log.CtxWarningf(ctx, "Failed to search in-progress workflows: %s", err)
		return
	}
	for _, inv := range searchResp.GetInvocation() {
		id := inv.GetInvocationId()
		if id != invocationID && id != supersededID && inv.GetCreatedAtUsec() < requestedAt.UnixMicro() {
			cancel(id)
		}
	}
}

func emitCancellationMetric(groupID string, action *config.Action, stage string) {
	os := strings.ToLower(action.OS)
	switch os {
	case "":
		os = platform.LinuxOperatingSystemName
	case platform.LinuxOperatingSystemName, platform.DarwinOperatingSystemName, platform.WindowsOperatingSystemName:
	default:
		os = "unknown"
	}

	arch := strings.ToLower(action.Arch)
	switch arch {
	case "":
		arch = platform.AMD64ArchitectureName
	case platform.AMD64ArchitectureName, platform.ARM64ArchitectureName:
	default:
		arch = "unknown"
	}

	selfHosted := "false"
	if action.SelfHosted {
		selfHosted = "true"
	}

	metrics.RemoteRunnerRequests.With(prometheus.Labels{
		metrics.GroupID:    groupID,
		metrics.OpLabel:    metrics.WorkflowLabel,
		metrics.Stage:      stage,
		metrics.OS:         os,
		metrics.Arch:       arch,
		metrics.SelfHosted: selfHosted,
	}).Inc()
}

func (ws *workflowService) checkWorkflowGroupAllowed(ctx context.Context) error {
	// All workflow dispatch paths call executeWorkflowAction before submitting
	// work to RBE, so this blocks manual, webhook, and scheduled starts.
	c, err := claims.ClaimsFromContext(ctx)
	if err != nil {
		return err
	}
	if c.GetGroupStatus() == grpb.Group_BLOCKED_GROUP_STATUS {
		return errBlocked
	}
	return nil
}

// Starts a CI runner execution to execute a single workflow action, and returns the execution ID.
func (ws *workflowService) executeWorkflowAction(ctx context.Context, key *tables.APIKey, wf *tables.Workflow, wd *interfaces.WebhookData, isTrusted bool, action *config.Action, invocationID string, extraCIRunnerArgs []string, env map[string]string, remoteHeaders []string, shouldRetry bool, requestedAt time.Time) (string, error) {
	ctx = ws.env.GetAuthenticator().AuthContextFromAPIKey(ctx, key.Value)
	if err := ws.checkWorkflowGroupAllowed(ctx); err != nil {
		errorMessage := fmt.Sprintf("Failed to start workflow action %q: %s", action.Name, status.Message(err))
		if statusErr := ws.createRunnerStartErrorStatus(ctx, wf, wd, action.Name, invocationID, errorMessage); statusErr != nil {
			log.CtxWarningf(ctx, "Failed to publish runner start error status: %s", statusErr)
		}
		return "", err
	}

	opts := retry.DefaultOptions()
	opts.MaxRetries = *workflowsMaxRetries
	r := retry.New(ctx, opts)
	var lastErr error
	for r.Next() {
		executionID, err := ws.attemptExecuteWorkflowAction(ctx, key, wf, wd, isTrusted, action, invocationID, nil /*=extraCIRunnerArgs*/, env, remoteHeaders, shouldRetry)
		if err == ApprovalRequired {
			log.CtxInfof(ctx, "Skipping workflow action %s (%s) %q (requires approval)", wf.WorkflowID, wf.RepoURL, action.Name)
			if err := ws.createApprovalRequiredStatus(ctx, wf, wd, action.Name); err != nil {
				log.CtxErrorf(ctx, "Failed to create 'approval required' status: %s", err)
			}
			return "", nil
		}
		if err != nil {
			log.CtxWarningf(ctx, "Failed to execute workflow action %q: %s", action.Name, err)
			lastErr = err

			// TODO: find a way for the retry package to properly handle
			// MaxRetries=0, and remove this logic.
			if *workflowsMaxRetries == 0 {
				break
			}

			continue // retry
		}

		ws.handleWorkflowQueued(ctx, action, wf, wd, invocationID, requestedAt)
		return executionID, nil
	}

	// Publish a status so the user can see why the workflow didn't execute. For
	// now, encode a small error message in the URL, and link the user to an
	// page displaying the error directly.
	errorMessage := fmt.Sprintf("Failed to start workflow action %q: %s", action.Name, status.Message(lastErr))
	if err := ws.createRunnerStartErrorStatus(ctx, wf, wd, action.Name, invocationID, errorMessage); err != nil {
		log.CtxWarningf(ctx, "Failed to publish runner start error status: %s", err)
	}

	return "", lastErr
}

func (ws *workflowService) attemptExecuteWorkflowAction(ctx context.Context, key *tables.APIKey, wf *tables.Workflow, wd *interfaces.WebhookData, isTrusted bool, workflowAction *config.Action, invocationID string, extraCIRunnerArgs []string, env map[string]string, remoteHeaders []string, retry bool) (string, error) {
	ctx, err := prefix.AttachUserPrefixToContext(ctx, ws.env.GetAuthenticator())
	if err != nil {
		return "", err
	}
	in := instanceName(wf, wd, workflowAction.Name, workflowAction.GitCleanExclude)
	ad, err := ws.createActionForWorkflow(ctx, wf, wd, isTrusted, key, in, workflowAction, invocationID, extraCIRunnerArgs, env, retry)
	if err != nil {
		return "", err
	}

	execCtx, err := bazel_request.WithRequestMetadata(ctx, &repb.RequestMetadata{
		ToolInvocationId: invocationID,
		ActionMnemonic:   "BuildBuddyWorkflowRun",
	})
	if err != nil {
		return "", err
	}

	var envOverrides []string
	if isTrusted {
		// TODO(Maggie): Remove REPO_TOKEN once the leaser fetches the token.
		envOverrides = append(envOverrides,
			ci_runner_env.BuildBuddyAPIKeyEnvVarName+"="+key.Value,
			"REPO_USER="+wf.Username,
			"REPO_TOKEN="+wf.AccessToken,
		)
	}
	for _, h := range remoteHeaders {
		headerKey, headerVal, ok := strings.Cut(h, "=")
		if !ok {
			return "", status.InvalidArgumentError("malformed remote header: key-value pairs should be separated by '='")
		}
		// Merge env overrides with credentials so neither replaces the other.
		if headerKey == platform.DeprecatedOverrideHeaderPrefix+platform.EnvOverridesPropertyName {
			envOverrides = append(envOverrides, headerVal)
			continue
		}
		if propName, propVal, ok := strings.Cut(headerVal, "="); ok && headerKey == platform.OverrideHeader && strings.EqualFold(propName, platform.EnvOverridesPropertyName) {
			envOverrides = append(envOverrides, propVal)
			continue
		}
		execCtx = metadata.AppendToOutgoingContext(execCtx, headerKey, headerVal)
	}
	if len(envOverrides) > 0 {
		execCtx = platform.WithRemoteHeaderOverride(execCtx, platform.EnvOverridesPropertyName, strings.Join(envOverrides, ","))
	}
	execCtx, cancelRPC := context.WithCancel(execCtx)
	// Note that we use this to cancel the operation update stream from the Execute RPC, not the execution itself.
	defer cancelRPC()

	opStream, err := ws.env.GetRemoteExecutionClient().Execute(execCtx, &repb.ExecuteRequest{
		InstanceName:    in,
		SkipCacheLookup: true,
		ActionDigest:    ad,
		DigestFunction:  repb.DigestFunction_BLAKE3,
		ExecutionPolicy: &repb.ExecutionPolicy{
			Priority: int32(workflowAction.Priority),
		},
	})
	if err != nil {
		return "", err
	}
	op, err := opStream.Recv()
	if err != nil {
		return "", err
	}
	log.CtxInfof(ctx, "Enqueued workflow execution (WFID: %q, Repo: %q, PushedBranch: %s, Action: %q, TaskID: %q)", wf.WorkflowID, wf.RepoURL, wd.PushedBranch, workflowAction.Name, op.GetName())
	metrics.WebhookHandlerWorkflowsStarted.With(prometheus.Labels{
		metrics.WebhookEventName: wd.EventName,
	}).Inc()

	return op.GetName(), nil
}

func (ws *workflowService) createApprovalRequiredStatus(ctx context.Context, wf *tables.Workflow, wd *interfaces.WebhookData, actionName string) error {
	// TODO: Create a help section in the docs that explains this error status, and link to it
	status := github.NewGithubStatusPayload(actionName, ws.bbUrl.String(), "Check requires approving review", github.ErrorState)
	ownerRepo, err := gitutil.OwnerRepoFromRepoURL(wd.TargetRepoURL)
	if err != nil {
		return err
	}
	ghc := github.NewGithubClient(ws.env, wf.AccessToken)
	return ghc.CreateStatus(ctx, wf.GroupID, ownerRepo, wd.SHA, status)
}

func (ws *workflowService) createQueuedStatus(ctx context.Context, wf *tables.Workflow, wd *interfaces.WebhookData, actionName, invocationID string) error {
	invocationURL, err := ws.createBBURL(ctx, "/invocation/"+invocationID)
	if err != nil {
		return err
	}
	invocationURL += "?queued=true"
	status := github.NewGithubStatusPayload(actionName, invocationURL, "Queued...", github.PendingState)
	statusReportingURL := getStatusReportingURL(wd)
	provider, err := ws.providerForRepo(statusReportingURL)
	if err != nil {
		return err
	}
	return provider.CreateStatus(ctx, wf.AccessToken, wf.GroupID, statusReportingURL, wd.SHA, status)
}

func (ws *workflowService) createRunnerStartErrorStatus(ctx context.Context, wf *tables.Workflow, wd *interfaces.WebhookData, actionName, invocationID, errorMessage string) error {
	invocationURL, err := ws.createBBURL(ctx, "/invocation/"+invocationID)
	if err != nil {
		return err
	}
	invocationURL += "?runnerStartError=" + url.QueryEscape(errorMessage)
	status := github.NewGithubStatusPayload(actionName, invocationURL, "Failed to start", github.ErrorState)
	statusReportingURL := getStatusReportingURL(wd)
	provider, err := ws.providerForRepo(statusReportingURL)
	if err != nil {
		return err
	}
	return provider.CreateStatus(ctx, wf.AccessToken, wf.GroupID, statusReportingURL, wd.SHA, status)
}

// getStatusReportingURL returns the URL the workflow should report statuses to
func getStatusReportingURL(wd *interfaces.WebhookData) string {
	// If the workflow was triggered by a pull request from a fork, statuses should
	// be reported to the target repo (the repo the fork will be merged into)
	if isFork(wd) {
		return wd.TargetRepoURL
	}
	// If there was not a fork, TargetRepoURL will not be set, or TargetRepoURL
	// and PushedRepoURL will be equal
	return wd.PushedRepoURL
}

func isFork(wd *interfaces.WebhookData) bool {
	return wd.TargetRepoURL != "" && wd.PushedRepoURL != wd.TargetRepoURL
}

func (ws *workflowService) createWorkflowConfigErrorStatus(ctx context.Context, wf *tables.Workflow, wd *interfaces.WebhookData, cfgErr error) error {
	msg := "Invalid buildbuddy.yaml: " + cfgErr.Error()
	if len(msg) > 140 {
		msg = msg[:137] + "..."
	}
	// For now just point to docs. Eventually it'd be nice to link to BB code
	// and highlight the YAML syntax error.
	status := github.NewGithubStatusPayload(
		"BuildBuddy Workflows",
		"https://buildbuddy.io/docs/workflows-config",
		msg,
		github.ErrorState)
	statusReportingURL := getStatusReportingURL(wd)
	provider, err := ws.providerForRepo(statusReportingURL)
	if err != nil {
		return err
	}
	return provider.CreateStatus(ctx, wf.AccessToken, wf.GroupID, statusReportingURL, wd.SHA, status)
}

func isGitHubURL(s string) bool {
	u, err := url.Parse(s)
	if err != nil {
		return false
	}
	return u.Host == "github.com"
}

func workflowHomeDir(user string) string {
	if user == nonRootUser {
		return "/home/buildbuddy"
	}
	return "/root"
}

// ServeHTTP is a deprecated way to handle webhook events for legacy workflows.
// Modern workflows should use the GitHub app, which should route through
// `HandleRepositoryEvent` instead.
func (ws *workflowService) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if *disableLegacyWorkflows {
		http.Error(w, "legacy workflows are disabled", http.StatusNotFound)
		return
	}
	workflowMatch := workflowURLMatcher.FindStringSubmatch(r.URL.Path)
	if len(workflowMatch) != 2 {
		http.Error(w, "workflow URL not recognized", http.StatusNotFound)
		return
	}
	webhookID := workflowMatch[1]
	ctx := r.Context()
	ctx = log.EnrichContext(ctx, "github_delivery", r.Header.Get("X-GitHub-Delivery"))
	if err := ws.startLegacyWorkflow(ctx, webhookID, r); err != nil {
		log.Errorf("Failed to start workflow (webhook ID: %q): %s", webhookID, err)
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	w.Write([]byte("OK"))
}

type repositoryWorkflow struct {
	GitRepository *tables.GitRepository
	Workflow      *tables.Workflow
}

// Adapts a GitRepository to a legacy Workflow struct.
func (ws *workflowService) gitRepositoryWorkflow(repo *tables.GitRepository, accessToken string) *repositoryWorkflow {
	// Construct an artificial workflow ID which identifies this workflow with
	// the original GitRepository row.
	repositoryID := ws.GetLegacyWorkflowIDForGitRepository(repo.GroupID, repo.RepoURL)
	wf := &tables.Workflow{
		WorkflowID:         repositoryID,
		UserID:             repo.UserID,
		GroupID:            repo.GroupID,
		Perms:              repo.Perms,
		RepoURL:            repo.RepoURL,
		InstanceNameSuffix: repo.InstanceNameSuffix,
		AccessToken:        accessToken,
		GitRepository:      repo,
	}
	return &repositoryWorkflow{GitRepository: repo, Workflow: wf}
}

func isRepositoryWorkflowID(id string) bool {
	_, _, err := parseRepositoryWorkflowID(id)
	return err == nil
}

func parseRepositoryWorkflowID(id string) (groupID string, repoURL *gitutil.RepoURL, err error) {
	parts := strings.SplitN(id, ":", 3)
	if len(parts) != 3 || parts[0] != repoWorkflowIDPrefix || parts[1] == "" || parts[2] == "" {
		return "", nil, status.InvalidArgumentErrorf("invalid repository ID: expected '%s:<group_id>:<repo_url>'", repoWorkflowIDPrefix)
	}
	groupID = parts[1]
	repoURL, err = gitutil.ParseGitHubRepoURL(parts[2])
	if err != nil {
		return "", nil, status.InvalidArgumentErrorf("invalid repository ID: failed to parse repo URL: %s", err)
	}
	return groupID, repoURL, nil
}

func (ws *workflowService) startScheduleScanner() {
	if !enableScheduledWorkflows.Get(ws.env.GetServerContext()) {
		return
	}

	ctx, cancel := context.WithCancel(ws.env.GetServerContext())
	ticker := time.NewTicker(scheduleScanInterval)
	done := make(chan struct{})

	go func() {
		defer close(done)
		for {
			select {
			case <-ticker.C:
				if err := ws.RunScheduledWorkflows(ctx); err != nil {
					log.CtxErrorf(ctx, "Failed to run scheduled workflows: %s", err)
				}
			case <-ctx.Done():
				ticker.Stop()
				return
			}
		}
	}()

	ws.env.GetHealthChecker().RegisterShutdownFunction(func(shutdownCtx context.Context) error {
		cancel()
		select {
		case <-done:
		case <-shutdownCtx.Done():
			return shutdownCtx.Err()
		}
		return nil
	})
}

func (ws *workflowService) RunScheduledWorkflows(ctx context.Context) error {
	if !enableScheduledWorkflows.Get(ctx) {
		return nil
	}

	if ws.env.GetDBHandle() == nil || ws.env.GetGitHubAppService() == nil {
		return status.InternalError("database or GitHub app service not available")
	}

	for {
		scheduled, err := ws.claimScheduledWorkflow(ctx)
		if err != nil {
			log.CtxWarningf(ctx, "Failed to claim scheduled workflow: %s", err)
			continue
		}
		// If there are no eligible scheduled workflows, stop polling until the next time the scheduler runs.
		if scheduled == nil {
			break
		}
		if dispatchErr := ws.dispatchScheduledWorkflow(ctx, scheduled); dispatchErr != nil {
			if err := ws.handleScheduledWorkflowFailure(ctx, scheduled, dispatchErr); err != nil {
				log.CtxWarningf(ctx, "Failed to handle scheduled workflow failure %s: %s", scheduled.ScheduleID, err)
			}
			continue
		}
	}
	return nil
}

func (ws *workflowService) claimScheduledWorkflow(ctx context.Context) (*tables.ScheduledRun, error) {
	dbh := ws.env.GetDBHandle()
	scheduled := &tables.ScheduledRun{}
	err := dbh.Transaction(ctx, func(tx interfaces.DB) error {
		now := ws.env.GetClock().Now().UTC()
		nowUsec := now.UnixMicro()
		err := tx.NewQuery(ctx, "workflow_service_lock_scheduled_run").Raw(`
			SELECT *
			FROM "ScheduledRuns"
			WHERE next_run_usec <= ?
			  AND (lease_expires_usec = 0 OR lease_expires_usec <= ?)
			  AND consecutive_schedule_failure_count < ?
			ORDER BY next_run_usec ASC
			LIMIT 1 `+dbh.SelectForUpdateModifier(), nowUsec, nowUsec, ScheduledWorkflowMaxConsecutiveFailures).Take(scheduled)
		if err != nil {
			if db.IsRecordNotFound(err) {
				scheduled = nil
				return nil
			}
			return err
		}
		leaseExpiresUsec := now.Add(scheduledWorkflowLeaseDuration).UnixMicro()
		result := tx.NewQuery(ctx, "workflow_service_claim_schedule_run").Raw(`
			UPDATE "ScheduledRuns"
			SET lease_expires_usec = ?
			WHERE schedule_id = ?
			  AND next_run_usec <= ?
			  AND (lease_expires_usec = 0 OR lease_expires_usec <= ?)`,
			leaseExpiresUsec, scheduled.ScheduleID, nowUsec, nowUsec).Exec()
		if result.Error != nil {
			return result.Error
		}
		// Another server claimed the scheduled workflow before we could.
		if result.RowsAffected == 0 {
			scheduled = nil
			return nil
		}
		scheduled.LeaseExpiresUsec = leaseExpiresUsec
		return nil
	})
	if err != nil {
		return nil, err
	}
	return scheduled, nil
}

// handleScheduledWorkflowFailure applies exponential backoff retry logic when a dispatch fails.
func (ws *workflowService) handleScheduledWorkflowFailure(ctx context.Context, scheduled *tables.ScheduledRun, dispatchErr error) error {
	currentAttempt := scheduled.FailedAttemptCount
	if currentAttempt+1 < ScheduledWorkflowMaxRetries {
		// Multiply the backoff by 2 for each retry, starting at 30 seconds.
		backoff := 30 * time.Second << uint(currentAttempt)
		nextRunUsec := ws.env.GetClock().Now().UTC().Add(backoff).UnixMicro()
		log.CtxWarningf(ctx, "Scheduled workflow %s failed attempt %v: %s", scheduled.ScheduleID, currentAttempt, dispatchErr)
		return ws.unclaimScheduledWorkflow(ctx, scheduled.ScheduleID, scheduled.LeaseExpiresUsec, nextRunUsec, currentAttempt)
	}

	// Exhausted all retries for this window - alert and advance to next cron time.
	msg := fmt.Sprintf("Scheduled workflow %s failed all attempts. Skipping until next scheduled time", scheduled.ScheduleID)
	log.CtxErrorf(ctx, "%s: %s", msg, dispatchErr)
	alert.CtxUnexpectedEvent(ctx, "scheduled workflow dispatch failure", msg)

	newConsecutiveFailures := scheduled.ConsecutiveScheduleFailureCount + 1
	if newConsecutiveFailures >= ScheduledWorkflowMaxConsecutiveFailures {
		msg := fmt.Sprintf("Scheduled workflow %s has failed %d consecutive scheduled windows. Pausing until manually re-enabled.", scheduled.ScheduleID, newConsecutiveFailures)
		log.CtxError(ctx, msg)
		alert.CtxUnexpectedEvent(ctx, "scheduled workflow paused due to consecutive failures", msg)
	}

	nextRunUsec, err := ws.calculateNextRunTimeUsec(scheduled.CronExpr)
	if err != nil {
		return err
	}
	// Reset the failed attempt count to 0 so that the next time the cron expression fires,
	// the workflow is retried.
	return ws.advanceWorkflowSchedule(ctx, scheduled.ScheduleID, scheduled.LeaseExpiresUsec, nextRunUsec, 0 /*failedAttemptCount*/, newConsecutiveFailures)
}

// unclaimScheduledWorkflow unclaims the scheduled workflow lease after a dispatch failure, so that another server can retry it.
//
// We filter on expected lease expire time to avoid race conditions if the lease has been acquired by another server.
func (ws *workflowService) unclaimScheduledWorkflow(ctx context.Context, scheduleID string, expectedLeaseExpiresUsec int64, nextRunUsec int64, currentAttempt int64) error {
	newAttempt := currentAttempt + 1
	result := ws.env.GetDBHandle().NewQuery(ctx, "workflow_service_set_scheduled_workflow_retry").Raw(`
		UPDATE "ScheduledRuns"
		SET next_run_usec = ?,
		    lease_expires_usec = 0,
		    failed_attempt_count = ?
		WHERE schedule_id = ?
		  AND lease_expires_usec = ?
	`, nextRunUsec, newAttempt, scheduleID, expectedLeaseExpiresUsec).Exec()
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		return fmt.Errorf("failed to unclaim scheduled workflow %s", scheduleID)
	}
	return nil
}

func (ws *workflowService) getWorkflowForScheduledDispatch(ctx context.Context, groupID, repoURL string) (*tables.Workflow, interfaces.GitHubApp, error) {
	gitRepository := &tables.GitRepository{}
	err := ws.env.GetDBHandle().NewQuery(ctx, "workflow_service_get_for_scheduled_dispatch").Raw(`
		SELECT * FROM "GitRepositories"
		WHERE group_id = ?
		AND repo_url = ?
	`, groupID, repoURL).Take(gitRepository)
	if err != nil {
		return nil, nil, status.WrapErrorf(err, "fetch repo %q", repoURL)
	}
	parsedURL, err := gitutil.ParseGitHubRepoURL(repoURL)
	if err != nil {
		return nil, nil, status.WrapErrorf(err, "invalid repo URL %q", repoURL)
	}
	app, err := ws.env.GetGitHubAppService().GetGitHubAppForOwner(ctx, parsedURL.Owner)
	if err != nil {
		return nil, nil, status.WrapErrorf(err, "get GitHub app for owner %q", parsedURL.Owner)
	}
	// The cron scheduler does not use an authenticated context, so we use this method.
	accessToken, err := app.GetInstallationTokenForInternalUseOnly(ctx, parsedURL.Owner)
	if err != nil {
		return nil, nil, status.WrapErrorf(err, "get installation token for owner %q", parsedURL.Owner)
	}
	return ws.gitRepositoryWorkflow(gitRepository, accessToken.GetToken()).Workflow, app, nil
}

func (ws *workflowService) dispatchScheduledWorkflow(ctx context.Context, scheduled *tables.ScheduledRun) error {
	requestedAt := ws.env.GetClock().Now()
	wf, app, err := ws.getWorkflowForScheduledDispatch(ctx, scheduled.GroupID, scheduled.RepoURL)
	if err != nil {
		return err
	}
	defaultBranch, err := app.GetDefaultBranch(ctx, scheduled.RepoURL, wf.AccessToken)
	if err != nil {
		return err
	}
	wd := &interfaces.WebhookData{
		EventName:               webhook_data.EventName.ScheduledDispatch,
		PushedRepoURL:           scheduled.RepoURL,
		PushedBranch:            defaultBranch,
		TargetRepoURL:           scheduled.RepoURL,
		TargetBranch:            defaultBranch,
		TargetRepoDefaultBranch: defaultBranch,
	}
	apiKey, err := ws.apiKeyForWorkflow(ctx, wf)
	if err != nil {
		return err
	}
	gitProvider, err := ws.providerForRepo(scheduled.RepoURL)
	if err != nil {
		return err
	}
	cfg, err := ws.fetchWorkflowConfig(ctx, gitProvider, wf, wd, false /*=useDefaultBranch*/)
	if err != nil {
		return status.WrapError(err, "fetch workflow config")
	} else if cfg == nil {
		log.CtxInfof(ctx, "Workflow config not found for scheduled run %s; deleting", scheduled.ScheduleID)
		if err := ws.deleteScheduledRun(ctx, scheduled.ScheduleID, scheduled.LeaseExpiresUsec); err != nil {
			msg := fmt.Sprintf("Failed to delete scheduled run %s: %s", scheduled.ScheduleID, err)
			log.CtxError(ctx, msg)
			return fmt.Errorf("%s", msg)
		}
		return nil
	}

	actions, err := ws.filterActions(ctx, wf, wd, cfg.Actions, []string{scheduled.ActionName})
	if err != nil {
		return err
	}
	if len(actions) == 0 {
		log.CtxInfof(ctx, "Skipping suppressed scheduled workflow action %q for scheduled run %s", scheduled.ActionName, scheduled.ScheduleID)
		return ws.advanceScheduledWorkflow(ctx, scheduled)
	}

	if len(actions) != 1 {
		return fmt.Errorf("expected one action named %s, found %d", scheduled.ActionName, len(actions))
	}
	action := actions[0]

	if !isScheduleStillValid(action, scheduled) {
		log.CtxInfof(ctx, "Schedule %q for action %q no longer valid for scheduled run %s; deleting", scheduled.CronExpr, scheduled.ActionName, scheduled.ScheduleID)
		if err := ws.deleteScheduledRun(ctx, scheduled.ScheduleID, scheduled.LeaseExpiresUsec); err != nil {
			msg := fmt.Sprintf("Failed to delete scheduled run %s: %s", scheduled.ScheduleID, err)
			log.CtxError(ctx, msg)
			return fmt.Errorf("%s", msg)
		}
		return nil
	}

	invocationUUID, err := guuid.NewRandom()
	if err != nil {
		return err
	}
	if _, err := ws.executeWorkflowAction(ctx, apiKey, wf, wd, true /*isTrusted*/, action, invocationUUID.String(), nil /*extraCIRunnerArgs*/, nil /*env*/, nil /*remoteHeaders*/, true /*shouldRetry*/, requestedAt); err != nil {
		return status.WrapErrorf(err, "failed to start scheduled workflow action %q", scheduled.ActionName)
	}
	return ws.advanceScheduledWorkflow(ctx, scheduled)
}

func (ws *workflowService) advanceScheduledWorkflow(ctx context.Context, scheduled *tables.ScheduledRun) error {
	nextRunUsec, err := ws.calculateNextRunTimeUsec(scheduled.CronExpr)
	if err != nil {
		alert.CtxUnexpectedEvent(ctx, "scheduled_workflow_next_run_time_failed", "schedule %s: %s", scheduled.ScheduleID, err)
		return err
	}
	if err := ws.advanceWorkflowSchedule(ctx, scheduled.ScheduleID, scheduled.LeaseExpiresUsec, nextRunUsec, 0 /*failedAttemptCount*/, 0 /*consecutiveScheduleFailureCount*/); err != nil {
		alert.CtxUnexpectedEvent(ctx, "scheduled_workflow_advance_failed", "schedule %s next_run %d: %s", scheduled.ScheduleID, nextRunUsec, err)
		return err
	}
	return nil
}

// Validate that the schedule configured in the fetched workflow config matches what we have in the database.
func isScheduleStillValid(fetchedAction *config.Action, storedSchedule *tables.ScheduledRun) bool {
	if fetchedAction.Triggers == nil || fetchedAction.Triggers.Schedule == nil {
		return false
	}
	return slices.Contains(fetchedAction.Triggers.Schedule.Crons, storedSchedule.CronExpr)
}

// validateCronTriggers checks that all cron expressions in the config are valid.
func (ws *workflowService) validateCronTriggers(cfg *config.BuildBuddyConfig) error {
	now := ws.env.GetClock().Now().UTC()
	for _, action := range cfg.Actions {
		if action == nil || action.Triggers == nil || action.Triggers.Schedule == nil {
			continue
		}
		for _, cronExpr := range action.Triggers.Schedule.Crons {
			sched, err := cronParser.Parse(cronExpr)
			if err != nil {
				return status.InvalidArgumentErrorf("action %q: invalid cron expression %q: %s", action.Name, cronExpr, err)
			}

			// Check that the cron expression does not fire more frequently than once every 15 minutes.
			t1 := sched.Next(now)
			t2 := sched.Next(t1)
			if t2.Sub(t1) < scheduledWorkflowMinInterval {
				return status.InvalidArgumentErrorf("cron %q for %q fires more than once every %s", cronExpr, action.Name, scheduledWorkflowMinInterval)
			}
		}
	}
	return nil
}

// calculateNextRunTimeUsec uses the given cron expression to return the next
// scheduled time, using the current time as the minimum.
func (ws *workflowService) calculateNextRunTimeUsec(cronExpr string) (int64, error) {
	sched, err := cronParser.Parse(cronExpr)
	if err != nil {
		return 0, err
	}
	now := ws.env.GetClock().Now().UTC()
	return sched.Next(now).UnixMicro(), nil
}

// advanceWorkflowSchedule advances the scheduled workflow to the next run time, resetting the failed attempt count and consecutive schedule failure count.
//
// We filter on expected lease expire time to avoid race conditions if the lease has been acquired by another server.
func (ws *workflowService) advanceWorkflowSchedule(ctx context.Context, scheduleID string, expectedLeaseExpiresUsec int64, nextRunUsec int64, failedAttemptCount int64, consecutiveScheduleFailureCount int64) error {
	result := ws.env.GetDBHandle().NewQuery(ctx, "workflow_service_advance_schedule").Raw(`
		UPDATE "ScheduledRuns"
		SET next_run_usec = ?,
		    lease_expires_usec = 0,
		    failed_attempt_count = ?,
		    consecutive_schedule_failure_count = ?
		WHERE schedule_id = ?
		  AND lease_expires_usec = ?
	`, nextRunUsec, failedAttemptCount, consecutiveScheduleFailureCount, scheduleID, expectedLeaseExpiresUsec).Exec()
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		return fmt.Errorf("failed to advance scheduled workflow %s", scheduleID)
	}
	return nil
}

// deleteScheduledRun deletes a scheduled run that is no longer valid (e.g. config file deleted or
// cron expression removed). We filter on lease_expires_usec to avoid race conditions.
func (ws *workflowService) deleteScheduledRun(ctx context.Context, scheduleID string, leaseExpiresUsec int64) error {
	result := ws.env.GetDBHandle().NewQuery(ctx, "workflow_service_delete_scheduled_run").Raw(`
		DELETE FROM "ScheduledRuns"
		WHERE schedule_id = ?
		  AND lease_expires_usec = ?
	`, scheduleID, leaseExpiresUsec).Exec()
	return result.Error
}

// updateScheduledWorkflows checks for changes regarding scheduled workflows in the workflow config,
// and updates the db accordingly.
func (ws *workflowService) updateScheduledWorkflows(ctx context.Context, repo *tables.GitRepository, cfg *config.BuildBuddyConfig, defaultBranch string) error {
	desiredSchedules := make(map[string]*tables.ScheduledRun)
	if cfg != nil {
		for _, action := range cfg.Actions {
			if action == nil || action.Triggers == nil || action.Triggers.Schedule == nil {
				continue
			}

			for _, cronExpr := range action.Triggers.Schedule.Crons {
				scheduleID := workflowScheduleID(repo.GroupID, repo.RepoURL, action.Name, cronExpr)
				nextRunUsec, err := ws.calculateNextRunTimeUsec(cronExpr)
				if err != nil {
					return err
				}
				desiredSchedules[scheduleID] = &tables.ScheduledRun{
					ScheduleID:  scheduleID,
					GroupID:     repo.GroupID,
					RepoURL:     repo.RepoURL,
					ActionName:  action.Name,
					CronExpr:    cronExpr,
					NextRunUsec: nextRunUsec,
				}
			}
		}
	}

	dbh := ws.env.GetDBHandle()
	return dbh.Transaction(ctx, func(tx interfaces.DB) error {
		// Lock the repo to prevent concurrent updates to the scheduled workflows.
		if err := tx.NewQuery(ctx, "workflow_service_lock_repository_schedules").Raw(`
			SELECT *
			FROM "GitRepositories"
			WHERE group_id = ? AND repo_url = ?
			`+dbh.SelectForUpdateModifier(), repo.GroupID, repo.RepoURL).Take(&tables.GitRepository{}); err != nil {
			return err
		}

		existing, err := db.ScanAll(tx.NewQuery(ctx, "workflow_service_get_repository_schedules").Raw(`
			SELECT *
			FROM "ScheduledRuns"
			WHERE group_id = ? AND repo_url = ?
		`, repo.GroupID, repo.RepoURL), &tables.ScheduledRun{})
		if err != nil {
			return err
		}
		staleScheduleIDs := make(map[string]struct{}, len(existing))
		for _, schedule := range existing {
			staleScheduleIDs[schedule.ScheduleID] = struct{}{}
		}

		for scheduleID, schedule := range desiredSchedules {
			if _, alreadyInDB := staleScheduleIDs[scheduleID]; alreadyInDB {
				delete(staleScheduleIDs, scheduleID)
				continue
			}
			if err := tx.NewQuery(ctx, "workflow_service_create_scheduled_run").Create(schedule); err != nil {
				return err
			}
		}

		if len(staleScheduleIDs) > 0 {
			ids := make([]string, 0, len(staleScheduleIDs))
			for scheduleID := range staleScheduleIDs {
				ids = append(ids, scheduleID)
			}
			if err := tx.NewQuery(ctx, "workflow_service_delete_stale_scheduled_runs").Raw(`
				DELETE FROM "ScheduledRuns"
				WHERE schedule_id IN ?
			`, ids).Exec().Error; err != nil {
				return err
			}
		}
		return nil
	})
}

func workflowScheduleID(groupID, repoURL, actionName, cronExpr string) string {
	return fmt.Sprintf("WFS:%s:%s:%s:%s", groupID, repoURL, actionName, cronExpr)
}

// On pushes to the default branch, we should check whether the workflow config for scheduled workflows has changed,
// so we can update the db accordingly.
func shouldUpdateScheduledWorkflows(wd *interfaces.WebhookData, repo *tables.GitRepository) bool {
	if repo == nil ||
		wd.TargetRepoDefaultBranch == "" ||
		wd.EventName != webhook_data.EventName.Push ||
		wd.PushedBranch != wd.TargetRepoDefaultBranch {
		return false
	}
	return slices.Contains(wd.ChangedFiles, config.FilePath)
}
