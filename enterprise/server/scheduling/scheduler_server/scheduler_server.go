package scheduler_server

import (
	"context"
	"fmt"
	"io"
	"math/rand"
	"net"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Masterminds/semver/v3"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/experiments"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/action_merger"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/execution_experiments"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/tasksize"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/ci_runner_util"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/resources"
	"github.com/buildbuddy-io/buildbuddy/server/util/alert"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/background"
	"github.com/buildbuddy-io/buildbuddy/server/util/bazel_request"
	"github.com/buildbuddy-io/buildbuddy/server/util/claims"
	"github.com/buildbuddy-io/buildbuddy/server/util/error_util"
	"github.com/buildbuddy-io/buildbuddy/server/util/expflag"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/grpc_client"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/perms"
	"github.com/buildbuddy-io/buildbuddy/server/util/platform"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/random"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/tracing"
	"github.com/buildbuddy-io/buildbuddy/server/util/upgrade"
	"github.com/buildbuddy-io/buildbuddy/server/version"
	"github.com/buildbuddy-io/buildbuddy/third_party/singleflight"
	"github.com/go-redis/redis/v8"
	"github.com/jonboulle/clockwork"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	cappb "github.com/buildbuddy-io/buildbuddy/proto/capability"
	espb "github.com/buildbuddy-io/buildbuddy/proto/execution_stats"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	scpb "github.com/buildbuddy-io/buildbuddy/proto/scheduler"
	tpb "github.com/buildbuddy-io/buildbuddy/proto/trace"
	uppb "github.com/buildbuddy-io/buildbuddy/proto/upgrade"
	remote_execution_config "github.com/buildbuddy-io/buildbuddy/server/remote_execution/config"
	scheduler_server_config "github.com/buildbuddy-io/buildbuddy/server/scheduling/scheduler_server/config"
	xxhash "github.com/cespare/xxhash/v2"
)

var (
	defaultPoolName               = flag.String("remote_execution.default_pool_name", "", "The default executor pool to use if one is not specified.")
	sharedExecutorPoolGroupID     = flag.String("remote_execution.shared_executor_pool_group_id", "", "Group ID that owns the shared executor pool.")
	requireExecutorAuthorization  = flag.Bool("remote_execution.require_executor_authorization", false, "If true, executors connecting to this server must provide a valid executor API key.")
	leaseDuration                 = flag.Duration("remote_execution.lease_duration", 10*time.Second, "How long before a task lease must be renewed by the executor client.")
	leaseGracePeriod              = flag.Duration("remote_execution.lease_grace_period", 10*time.Second, "How long to wait for the executor to renew the lease after the TTL duration has elapsed.")
	leaseReconnectGracePeriod     = flag.Duration("remote_execution.lease_reconnect_grace_period", 1*time.Second, "How long to delay re-enqueued tasks in order to allow the previous lease holder to renew its lease (following a server shutdown or a broken lease stream).")
	maxSchedulingDelay            = flag.Duration("remote_execution.max_scheduling_delay", 5*time.Second, "Max duration that actions can sit in a non-preferred executor's queue before they are executed.")
	cgroupSettingsEnabled         = flag.Bool("remote_execution.cgroup_settings_enabled", true, "Apply cgroup2 settings to Linux executions.")
	proactiveCancellationEnabled  = flag.Bool("remote_execution.proactive_cancellation_enabled", true, "If true, the scheduler will proactively cancel task reservations on executors when a task is completed by another executor.")
	forwardProactiveCancellations = flag.Bool("remote_execution.forward_proactive_cancellations", false, "If true, the scheduler forwards proactive cancellations to the app that the executor is connected to.")
	debugExecutorLabelsKey        = flag.String("remote_execution.debug_executor_labels_key", "", "If set, requests using the 'debug-executor-labels' platform property must also set the 'debug-executor-labels-key' platform property to this value, otherwise the requested labels are ignored. If empty, anyone can use 'debug-executor-labels'.", flag.Secret)
	unclaimedTasksSetMaxSize      = flag.Int64("remote_execution.unclaimed_tasks_set_max_size", 100_000, "Max number of unclaimed tasks to track in redis per executor pool, per shard (see remote_execution.unclaimed_tasks_shard_count). This set of tasks is used for eager work assignments (when executors newly join a pool) and work-stealing requests (when executors are nearly idle).")
	unclaimedTasksCacheTTL        = flag.Duration("remote_execution.unclaimed_tasks_cache_ttl", 1*time.Second, "If set, cache the unclaimed task list in memory for up to this TTL", flag.Internal)
	unclaimedTasksShardCount      = flag.Int("remote_execution.unclaimed_tasks_shard_count", 1, "Number of Redis sets that each executor pool's unclaimed tasks are split across. With a sharded Redis client, this spreads the load of large pools across Redis shards. If the unclaimedTasks/* keys become a source of contention, try setting this value to twice the number of Redis shards. Since remote_execution.unclaimed_tasks_set_max_size applies to each set, consider lowering it when raising this. Changing this value is relatively safe, but it may temporarily increase Redis memory usage, failed task lease attempts, and execution latency in some cases.")
	taskLivenessCheckInterval     = flag.Duration("remote_execution.task_liveness_check_interval", 0, "How often the scheduler checks that the tasks clients are waiting on still exist. Once a task has been missing for remote_execution.lease_duration plus remote_execution.lease_grace_period, the app ends the clients' waits with a NOT_FOUND error so that they retry the execution. 0 (the default) disables the check.")

	upgradePromptMaxLags     = flag.Map("remote_execution.upgrade_prompt_max_lags", map[string]string{}, "Map from upgrade prompt urgency (LOW, MEDIUM, HIGH, or CRITICAL) to the maximum version lag (a semver-shaped diff, e.g. \"0.10.0\" tolerates at most 10 minor versions) an executor may fall behind the latest public release before GetExecutionNodes prompts an upgrade at that urgency.")
	upgradePromptMinVersions = flag.Map("remote_execution.upgrade_prompt_min_versions", map[string]string{}, "Map from upgrade prompt urgency (LOW, MEDIUM, HIGH, or CRITICAL) to the minimum version (semver) below which GetExecutionNodes prompts an upgrade at that urgency.")

	taskAccessCheck              = expflag.Bool("remote_execution.task_access_check", true, "Reject lease and re-enqueue requests that do not authenticate as the task owner's group. When disabled, mismatches are only logged.")
	signReservationJWTsWithES256 = expflag.Bool("remote_execution.sign_reservation_jwts_with_es256", false, "If true, sign the JWTs that task reservations carry with ES256 rather than HS256, so that executors can verify them with the app's public keys. Requires auth.jwt_es256_private_key.")
)

const (
	// This number controls how many reservations the scheduler will
	// enqueue (across executor nodes) for each task. Typically this
	// is 2 -- we've increased it to 3 because each executor will
	// work on tasks "as they fit" into available RAM, and this gives
	// us a slightly higher chance of a task being completed at the
	// cost of slightly more network traffic / queueing latency.
	probesPerTask = 3

	// How stale to allow the set of execution backends to be. If a new
	// request to enqueue work is recieved and the set of execution nodes
	// was fetched more than this duration ago, they will be re-fetched.
	maxAllowedExecutionNodesStaleness = 10 * time.Second

	// An executor is removed if it does not refresh its registration within
	// this amount of time.
	executorMaxRegistrationStaleness = 10 * time.Minute

	// How often each app re-adds the pools of its connected executors to the
	// executorPools sets, so that a lost set is rebuilt.
	executorPoolSetRefreshInterval = 30 * time.Second
	executorPoolSetRefreshTimeout  = 5 * time.Second

	// Message attached to upgrade prompts returned by GetExecutionNodes.
	pluralUpgradePromptMessage   = "One or more of your executors are running an outdated version. The newest available version is %s."
	singularUpgradePromptMessage = "This executor is running an outdated version. The newest available version is %s."

	// The maximum number of times a task may be re-enqueued.
	maxTaskAttemptCount = 5

	// The maximum number of times the scheduler will attempt to enqueue a
	// single task across the entire executor pool.
	maxAttemptedEnqueueCount = 100

	// Number of unclaimed tasks to try to assign to a node that newly joined.
	tasksToEnqueueOnJoin = 20

	// Maximum task TTL in Redis.
	taskTTL = 24 * time.Hour

	// Deadline for the pipeline that checks whether watched tasks still
	// exist, so that a slow shard delays the next check by at most this much.
	taskLivenessCheckTimeout = 3 * time.Second

	// Names of task fields in Redis task hash.
	redisTaskProtoField              = "taskProto"
	redisTaskMetadataField           = "schedulingMetadataProto"
	redisTaskQueuedAtUsec            = "queuedAtUsec"
	redisTaskAttempCountField        = "attemptCount"
	redisTaskClaimedField            = "claimed"
	redisTaskReconnectPeriodEndField = "reconnectPeriodEnd"
	// JWT of the task owner. Sent to executors with every task reservation so
	// that requests made on behalf of the task are authenticated as the task
	// owner rather than as the executor.
	redisTaskJWTField = "jwt"

	// TTL for sets used to track unclaimed tasks in Redis. TTL is extended when new tasks are added.
	unclaimedTaskSetTTL = 1 * time.Hour
	// Unclaimed tasks older than this are removed from the unclaimed tasks list.
	unclaimedTaskMaxAge = 2 * time.Hour
	// How long to wait after a task is added to an unclaimed task set before
	// trimming the set. Tasks added to any pool during the wait are handled in
	// the same pass.
	unclaimedTaskSetMaintenanceDelay = 250 * time.Millisecond
	// Bounds a maintenance pass, so that an unresponsive Redis shard can't
	// stall maintenance of every pool's unclaimed task set.
	unclaimedTaskSetMaintenanceTimeout = 5 * time.Second

	unusedSchedulerClientExpiration    = 5 * time.Minute
	unusedSchedulerClientCheckInterval = 1 * time.Minute

	// Timeout when making EnqueueTaskReservation RPC to a different scheduler.
	schedulerEnqueueTaskReservationTimeout      = 3 * time.Second
	schedulerEnqueueTaskReservationFailureSleep = 1 * time.Second
	// Timeout when sending EnqueueTaskReservation request to a connected executor.
	executorEnqueueTaskReservationTimeout = 100 * time.Millisecond

	removeExecutorCleanupTimeout = 15 * time.Second

	// How long to keep re-enqueueing an executor's handed-back task
	// reservations after its registration stream has been cancelled due to
	// the executor shutting down.
	shutdownReEnqueueGracePeriod = 5 * time.Minute

	// Timeout on re-enqueueing a single handed-back task reservation.
	shutdownReEnqueuePerTaskTimeout = 15 * time.Second

	// How often we revalidate credentials for an open registration stream.
	checkRegistrationCredentialsInterval = 5 * time.Minute

	// Platform property value corresponding with the darwin (Mac) operating system.
	darwinOperatingSystemName = "darwin"

	// Platform property value corresponding with the Windows operating system.
	windowsOperatingSystemName = "windows"

	defaultSchedulingDelay = 0 * time.Second
)

var (
	unclaimedTasksReadLog = log.NamedSubLogger("unclaimed_tasks").EveryDuration(time.Second)

	queueWaitTimeMs = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "queue_wait_time_ms",
		Help:    "WorkQueue wait time [milliseconds]",
		Buckets: prometheus.ExponentialBuckets(1, 2, 20),
	})
	// Claim field is set only if task exists & claim field is not present, or
	// if the current lease holder is reconnecting.
	// Returns {code, attemptCount}. The attempt count includes this claim and
	// is only set when the claim was successful.
	// Codes:
	//  - 0 claim failed for unknown reason (shouldn't happen)
	//  - 1 claim successful
	//  - 10 task doesn't exist
	//  - 11 task already claimed
	//  - 12 task is unclaimed but is waiting for another executor to reconnect
	redisAcquireClaim = redis.NewScript(`
		local function attemptCount()
			-- Redis hget returns false if the field is missing, and
			-- tonumber(false) returns nil.
			return tonumber(redis.call("hget", KEYS[1], "attemptCount")) or 0
		end

		-- Task not found
		if redis.call("exists", KEYS[1]) == 0 then
			return {10, 0}
		end
	
		-- Task already claimed.
		if redis.call("hexists", KEYS[1], "claimed") == 1 then
			-- Let the current lease holder reconnect on a new stream before the
			-- scheduler has released the claim from its old stream. This isn't
			-- a new attempt.
			if ARGV[1] == "true" and ARGV[2] ~= "" and redis.call("hget", KEYS[1], "leaseId") == ARGV[2] then
				redis.call("hset", KEYS[1], "leaseId", ARGV[4])
				return {1, attemptCount()}
			end
			return {11, 0}
		end

		-- If the client supports reconnect, validate reconnectToken if
		-- the lease is still in its reconnection grace period.
		local isNewAttempt = true
		if ARGV[1] == "true" then
			-- Redis hget returns false if the field is missing, and
			-- tonumber(false) returns nil.
			local periodEndNanos = tonumber(redis.call("hget", KEYS[1], "reconnectPeriodEnd"))
			if periodEndNanos ~= nil and periodEndNanos > tonumber(ARGV[3]) then
				local validToken = false

				-- Temporarily accept either reconnectToken or leaseId.
				
				-- TODO(vadim): remove after clients use leaseId as reconnect
				-- token.
				local token = redis.call("hget", KEYS[1], "reconnectToken")
				if token ~= nil and token ~= "" and token == ARGV[2] then
					validToken = true
				end

				local leaseId = redis.call("hget", KEYS[1], "leaseId")
				if leaseId ~= nil and leaseId ~= "" and leaseId == ARGV[2] then
					validToken = true
				end

				if not validToken then
					return {12, 0}
				end
				isNewAttempt = false

				-- Clear the grace period timer now that the client has
				-- successfully reconnected within the grace period.
				--
				-- If we don't do this, then if the client shuts down and
				-- re-enqueues the task just after reconnecting, other
				-- clients would have to unnecessarily wait until the reconnect
				-- grace period ends, rather than being able to immediately
				-- retry the task.

				redis.call("hdel", KEYS[1], "reconnectPeriodEnd")
			end
		end
		if isNewAttempt then
			redis.call("hincrby", KEYS[1], "attemptCount", 1)
		end
		redis.call("hset", KEYS[1], "leaseId", ARGV[4])

		return {redis.call("hset", KEYS[1], "claimed", "1"), attemptCount()}
		`)
	// Releases a claim if currently claimed, placing the lease into
	// "reconnecting" state if the reconnect token arg is set.
	// Return values:
	//  - 0 if task is not claimed
	//  - 1 if the claim was released
	//  - 2 if lease ID was supplied and did not match the current lease ID
	//  - 3 if the task doesn't exist
	redisReleaseClaim = redis.NewScript(`
		if redis.call("exists", KEYS[1]) == 0 then
			return 3
		end
		-- Ignore the request if the task has a lease ID that doesn't match the
		-- supplied ID. Check this even if the task is unclaimed, since a newer
		-- lease may have released it already.
		local leaseId = redis.call("hget", KEYS[1], "leaseId")
		if leaseId and ARGV[3] ~= "" and leaseId ~= ARGV[3] then
			return 2
		end
		if redis.call("hget", KEYS[1], "claimed") == "1" then
			if ARGV[1] ~= "" then
				redis.call("hset", KEYS[1], "reconnectToken", ARGV[1])
				redis.call("hset", KEYS[1], "reconnectPeriodEnd", ARGV[2])
			end
			return redis.call("hdel", KEYS[1], "claimed")
		else 
			return 0 
		end`)
	// Deletes a task unless its stored lease ID differs from the expected ID.
	// Return values:
	//  - 0 if the task doesn't exist
	//  - 1 if the task was deleted
	//  - 2 if the task's lease ID did not match the expected ID
	redisDeleteTaskForLease = redis.NewScript(`
		local leaseId = redis.call("hget", KEYS[1], "leaseId")
		if leaseId and leaseId ~= ARGV[1] then
			return 2
		end
		return redis.call("del", KEYS[1])
		`)
	// Task deleted if claim field is present.
	redisDeleteClaimedTask = redis.NewScript(`
		if redis.call("hget", KEYS[1], "claimed") == "1" then 
			return redis.call("del", KEYS[1]) 
		else 
			return 0 
		end`)
)

func init() {
	prometheus.MustRegister(queueWaitTimeMs)
}

// enqueueTaskReservationRequest represents a request to be sent via the executor work stream and a channel for the
// reply once one is received via the stream.
type enqueueTaskReservationRequest struct {
	proto    *scpb.RegisterAndStreamWorkResponse
	response chan<- *scpb.EnqueueTaskReservationResponse
}

type executorHandle struct {
	env                  environment.Env
	scheduler            *SchedulerServer
	requireAuthorization bool
	stream               scpb.Scheduler_RegisterAndStreamWorkServer
	groupID              string

	registrationMu sync.Mutex
	registration   *scpb.ExecutionNode

	mu       sync.RWMutex
	requests chan enqueueTaskReservationRequest
	replies  map[string]chan<- *scpb.EnqueueTaskReservationResponse
}

func newExecutorHandle(env environment.Env, scheduler *SchedulerServer, requireAuthorization bool, stream scpb.Scheduler_RegisterAndStreamWorkServer) *executorHandle {
	h := &executorHandle{
		env:                  env,
		scheduler:            scheduler,
		requireAuthorization: requireAuthorization,
		stream:               stream,
		requests:             make(chan enqueueTaskReservationRequest, 10),
		replies:              make(map[string]chan<- *scpb.EnqueueTaskReservationResponse),
	}
	h.startTaskReservationStreamer()
	return h
}

func (h *executorHandle) GroupID() string {
	return h.groupID
}

func (h *executorHandle) authorize(ctx context.Context) (string, error) {
	if !h.requireAuthorization {
		return "", nil
	}
	// We intentionally use AuthenticateGRPCRequest instead of AuthenticatedUser to ensure that we refresh the
	// credentials to handle the case where the API key is deleted (or capabilities are updated) after the stream was
	// created.
	user, err := h.env.GetAuthenticator().AuthenticateGRPCRequest(ctx)
	if err != nil {
		return "", err
	}
	if !user.HasCapability(cappb.Capability_REGISTER_EXECUTOR) {
		return "", status.PermissionDeniedError("API key is missing executor registration capability")
	}
	return user.GetGroupID(), nil
}

func (h *executorHandle) getRegistration() *scpb.ExecutionNode {
	h.registrationMu.Lock()
	defer h.registrationMu.Unlock()
	return h.registration
}

func (h *executorHandle) setRegistration(r *scpb.ExecutionNode) {
	h.registrationMu.Lock()
	defer h.registrationMu.Unlock()
	h.registration = r
}

func (h *executorHandle) nodePoolKey(node *scpb.ExecutionNode) nodePoolKey {
	key := nodePoolKey{os: node.GetOsFamily(), arch: node.GetArch(), pool: node.GetPool()}
	if h.scheduler.enableUserOwnedExecutors {
		key.groupID = h.groupID
	}
	return key
}

func clampDuration(d, min, max time.Duration) time.Duration {
	if d < min {
		d = min
	}
	if d > max {
		d = max
	}
	return d
}

func (h *executorHandle) Serve(ctx context.Context) error {
	groupID, err := h.authorize(ctx)
	if err != nil {
		return err
	}
	h.groupID = groupID

	removeConnectedExecutor := func() {
		registration := h.getRegistration()
		if registration == nil {
			return
		}
		h.scheduler.RemoveConnectedExecutor(ctx, h, registration)
		h.setRegistration(nil)
	}
	defer removeConnectedExecutor()

	// Closed when Serve returns, so that the receive goroutine doesn't block
	// forever trying to hand off a request or error that nobody will read
	// (e.g. if Serve returned because the server is shutting down).
	serveDone := make(chan struct{})
	defer close(serveDone)
	requestChan := make(chan *scpb.RegisterAndStreamWorkRequest, 1)
	errChan := make(chan error)
	go func() {
		for {
			req, err := h.stream.Recv()
			if err == io.EOF {
				close(requestChan)
				return
			}
			if err != nil {
				select {
				case errChan <- err:
				case <-serveDone:
				}
				return
			}
			select {
			case requestChan <- req:
			case <-serveDone:
				return
			}
		}
	}()

	checkCredentialsTicker := time.NewTicker(checkRegistrationCredentialsInterval)
	defer checkCredentialsTicker.Stop()
	lastWorkTime := time.Time{}

	executorID := "unknown"
	for {
		select {
		case <-h.scheduler.shutdownCtx.Done():
			return status.CanceledError("server is shutting down")
		case err := <-errChan:
			return err
		case req, ok := <-requestChan:
			if !ok {
				return nil
			}
			if req.GetRegisterExecutorRequest() != nil {
				registration := req.GetRegisterExecutorRequest().GetNode()
				if err := h.scheduler.AddConnectedExecutor(ctx, h, registration); err != nil {
					return err
				}
				executorID = registration.GetExecutorId()
			} else if req.GetEnqueueTaskReservationResponse() != nil {
				h.handleTaskReservationResponse(req.GetEnqueueTaskReservationResponse())
				lastWorkTime = time.Time{}
			} else if req.GetShuttingDownRequest() != nil {
				log.CtxInfof(ctx, "Executor %q is going away, re-enqueueing %d task reservations", executorID, len(req.GetShuttingDownRequest().GetTaskId()))
				// Remove the executor first so that we don't try to send any work its way.
				removeConnectedExecutor()
				// Extend the context here so that we can continue re-enqueueing
				// after the executor has terminated.
				reEnqueueCtx, cancelReEnqueue := background.ExtendContextForFinalization(ctx, shutdownReEnqueueGracePeriod)
				taskIDs := req.GetShuttingDownRequest().GetTaskId()
				for i, taskID := range taskIDs {
					if reEnqueueCtx.Err() != nil {
						// Re-enqueueing is a handful of Redis round trips per
						// reservation, so running out of the grace period means
						// Redis or the executor probes are pathologically slow.
						alert.CtxUnexpectedEvent(reEnqueueCtx, "shutdown_reenqueue_grace_period_expired", "Gave up re-enqueueing task reservations for executor %q going down: grace period of %s after stream cancellation expired with %d of %d reservations not re-enqueued", executorID, shutdownReEnqueueGracePeriod, len(taskIDs)-i, len(taskIDs))
						break
					}
					taskCtx, cancelTask := context.WithTimeout(reEnqueueCtx, shutdownReEnqueuePerTaskTimeout)
					err := h.scheduler.reEnqueueTaskReservation(taskCtx, taskID)
					cancelTask()
					if err != nil {
						log.CtxWarningf(reEnqueueCtx, "Could not re-enqueue task reservation %q for executor %q going down: %s", taskID, executorID, err)
					}
				}
				cancelReEnqueue()
			} else if req.GetAskForMoreWorkRequest() != nil {
				poolKey := h.nodePoolKey(h.getRegistration())

				if lastWorkTime.IsZero() {
					lastWorkTime = time.Now()
				}

				timeSinceLastWork := time.Since(lastWorkTime)
				lastWorkTime = time.Now()

				log.CtxDebugf(ctx, "Executor %q requested more work (last work %s ago).", executorID, timeSinceLastWork)
				numEnqueued, err := h.scheduler.assignWorkToNode(ctx, h, poolKey)
				if err != nil {
					log.CtxWarningf(ctx, "Could not assign more work to executor %q: %s", executorID, err)
					continue
				}
				log.CtxDebugf(ctx, "Assigned %d tasks to executor %s in response to AskForMoreWorkRequest", numEnqueued, executorID)
				if numEnqueued == 0 {
					newDelay := clampDuration(timeSinceLastWork*2, 5*time.Second, time.Minute)
					h.setMoreWorkDelay(newDelay) // exponential backoff.
				}
			} else {
				out, _ := prototext.Marshal(req)
				log.CtxWarningf(ctx, "Invalid message from executor:\n%q", string(out))
				return status.InternalErrorf("message from executor did not contain any data")
			}
		case <-checkCredentialsTicker.C:
			if _, err := h.authorize(ctx); err != nil {
				if status.IsPermissionDeniedError(err) || status.IsUnauthenticatedError(err) {
					return err
				}
				log.CtxWarningf(ctx, "could not revalidate executor registration: %h", err)
			}
		}
	}
}

func (h *executorHandle) handleTaskReservationResponse(response *scpb.EnqueueTaskReservationResponse) {
	h.mu.Lock()
	defer h.mu.Unlock()
	ch := h.replies[response.GetTaskId()]
	if ch == nil {
		return
	}

	// Reply channel is buffered so it's okay to write while holding lock.
	ch <- response
	close(ch)
	delete(h.replies, response.GetTaskId())
}

func (h *executorHandle) EnqueueTaskReservation(ctx context.Context, req *scpb.EnqueueTaskReservationRequest, waitForResponse bool) error {
	// EnqueueTaskReservation may be called multiple times and OpenTelemetry doesn't have clear documentation as to
	// whether it's safe to call Inject using a carrier that already has metadata so we clone the proto to be defensive.
	// We also clone to avoid mutating the proto in adjustTaskSize below.
	req = req.CloneVT()
	tracing.InjectProtoTraceMetadata(ctx, req.GetTraceMetadata(), func(m *tpb.Metadata) { req.TraceMetadata = m })

	// Prior to https://github.com/buildbuddy-io/buildbuddy/pull/13345, the
	// JWT was populated from the context which could either
	// be the user jwt (in the normal path) or the executor jwt (if this
	// function was called from the execution work stream handler).
	// This check maintains this behavior during rollouts from versions that
	// didn't yet have this change.
	if req.GetJwt() == "" {
		if tokenString, ok := ctx.Value(authutil.ContextTokenStringKey).(string); ok {
			req.Jwt = tokenString
		}
	}

	if req.GetSchedulingMetadata() == nil {
		return status.InvalidArgumentError("request is missing scheduling metadata")
	}

	// At this point, we haven't yet used the measured size or predicted size at
	// all when deciding whether this task could fit on this node. This is
	// intentional - these sizes can be volatile and we don't want them to
	// affect whether a task can schedule on a node or not.
	//
	// So, now that we've decided to schedule the task on this node, we can
	// incorporate the measured and predicted sizes into the enqueued task size,
	// but limit to the node's capacity. This limiting ensures that it is still
	// schedulable.
	effectiveSize := h.getMostAccurateTaskSize(req)
	req.TaskSize = effectiveSize
	// SchedulingMetadata.TaskSize is deprecated but we set it for backwards
	// compatibility.
	req.SchedulingMetadata.TaskSize = effectiveSize

	// Apply cgroup settings based on the adjusted size.
	if *cgroupSettingsEnabled && (req.GetSchedulingMetadata().GetOs() == "" || req.GetSchedulingMetadata().GetOs() == platform.LinuxOperatingSystemName) {
		selfHosted := h.scheduler.enableUserOwnedExecutors && h.GroupID() != h.scheduler.GetSharedExecutorPoolGroupID()
		req.SchedulingMetadata.CgroupSettings = tasksize.GetCgroupSettings(ctx, h.env.GetExperimentFlagProvider(), req.GetTaskSize(), req.GetSchedulingMetadata(), selfHosted)
	}

	reqProto := &scpb.RegisterAndStreamWorkResponse{
		EnqueueTaskReservationRequest: req,
	}
	timeout := time.NewTimer(executorEnqueueTaskReservationTimeout)

	var rspCh chan *scpb.EnqueueTaskReservationResponse
	if waitForResponse {
		rspCh = make(chan *scpb.EnqueueTaskReservationResponse, 1)
	}
	select {
	case h.requests <- enqueueTaskReservationRequest{proto: reqProto, response: rspCh}:
	case <-ctx.Done():
		return status.CanceledErrorf("could not enqueue task reservation %q", req.GetTaskId())
	case <-timeout.C:
		log.CtxWarningf(ctx, "Could not enqueue task reservation %q on to work stream within timeout", req.GetTaskId())
		return status.DeadlineExceededErrorf("could not enqueue task reservation %q on to stream", req.GetTaskId())
	}
	if !timeout.Stop() {
		<-timeout.C
	}

	// Track this executor in Redis if proactive cancellation is enabled and
	// the executor supports it.
	if *proactiveCancellationEnabled {
		registration := h.getRegistration()
		if registration.GetSupportsProactiveCancellation() {
			if err := h.scheduler.recordProbeForProactiveCancellation(ctx, req.GetTaskId(), registration.GetExecutorId()); err != nil {
				log.CtxWarningf(ctx, "Failed to record task probe for proactive cancellation: %s", err)
			}
		}
	}

	if !waitForResponse {
		return nil
	}

	select {
	case <-ctx.Done():
		return status.CanceledErrorf("could not enqueue task reservation %q", req.GetTaskId())
	case <-rspCh:
		metrics.RemoteExecutionEnqueuedTaskMilliCPU.Observe(float64(req.GetTaskSize().GetEstimatedMilliCpu()))
		metrics.RemoteExecutionEnqueuedTaskMemoryBytes.Observe(float64(req.GetTaskSize().GetEstimatedMemoryBytes()))

		return nil
	}
}

func (h *executorHandle) getMostAccurateTaskSize(req *scpb.EnqueueTaskReservationRequest) *scpb.TaskSize {
	registration := h.getRegistration()
	if registration == nil {
		return req.GetSchedulingMetadata().GetTaskSize()
	}

	size := req.GetSchedulingMetadata().GetMeasuredTaskSize()
	if size == nil {
		// If a size measurement is not available, fall back to model-predicted
		// size.
		size = req.GetSchedulingMetadata().GetPredictedTaskSize()
	}

	if size == nil {
		// If neither a measured size nor model-predicted size is available,
		// return the "naive" estimate incorporating the default task size
		// and user-provided task size hints.
		return req.GetSchedulingMetadata().GetTaskSize()
	}

	// When using a dynamic size based on model predictions or measurements,
	// make sure we don't exceed the executor's limits, since we've already
	// made the decision at this point to enqueue the task on this executor.
	size = size.CloneVT()
	if size.GetEstimatedMemoryBytes() != 0 {
		size.EstimatedMemoryBytes = size.GetEstimatedMemoryBytes()
		executorMem := int64(float64(registration.GetAssignableMemoryBytes()) * tasksize.MaxResourceCapacityRatio)
		if size.EstimatedMemoryBytes > executorMem {
			size.EstimatedMemoryBytes = executorMem
		}
	}
	if size.GetEstimatedMilliCpu() != 0 {
		size.EstimatedMilliCpu = size.GetEstimatedMilliCpu()
		executorMilliCPU := int64(float64(registration.GetAssignableMilliCpu()) * tasksize.MaxResourceCapacityRatio)
		if size.EstimatedMilliCpu > executorMilliCPU {
			size.EstimatedMilliCpu = executorMilliCPU
		}
	}

	// Preserve any parameters which aren't modeled by dynamic task sizing (disk
	// space requirements and custom resources). TaskSize already merges default
	// disk (e.g. InitDockerd scratch disk) with any user request.
	requestedSize := req.GetSchedulingMetadata().GetRequestedTaskSize()
	size.CustomResources = requestedSize.GetCustomResources()
	diskBytes := req.GetSchedulingMetadata().GetTaskSize().GetEstimatedFreeDiskBytes()
	if diskBytes == 0 {
		diskBytes = requestedSize.GetEstimatedFreeDiskBytes()
	}
	size.EstimatedFreeDiskBytes = diskBytes

	return size
}

func (h *executorHandle) setMoreWorkDelay(d time.Duration) {
	msg := &scpb.RegisterAndStreamWorkResponse{
		AskForMoreWorkResponse: &scpb.AskForMoreWorkResponse{
			Delay: durationpb.New(d),
		},
	}
	h.requests <- enqueueTaskReservationRequest{proto: msg}
}

// sendProactiveCancellation sends a cancellation request for the given task ID
// to the executor. This is a best-effort operation - errors are not returned.
func (h *executorHandle) sendProactiveCancellation(ctx context.Context, taskID string) {
	if !h.getRegistration().GetSupportsProactiveCancellation() {
		// This should never happen since we only add executors to the list of
		// sent probes if they claimed to support proactive cancellation when
		// they registered, but it doesn't hurt to double-check.
		return
	}
	msg := &scpb.RegisterAndStreamWorkResponse{
		CancelTaskReservationRequest: &scpb.CancelTaskReservationRequest{
			TaskId: taskID,
		},
	}
	select {
	case h.requests <- enqueueTaskReservationRequest{proto: msg}:
	default:
		// Channel full, skip sending cancellation.
		log.CtxWarningf(ctx, "Failed to send proactive cancellation to executor %s: channel full", h.getRegistration().GetExecutorId())
	}
}

func (h *executorHandle) startTaskReservationStreamer() {
	go func() {
		for {
			select {
			case req := <-h.requests:
				msg := req.proto
				switch {
				case msg.GetEnqueueTaskReservationRequest() != nil:
					taskID := msg.GetEnqueueTaskReservationRequest().GetTaskId()
					if req.response != nil {
						h.mu.Lock()
						h.replies[taskID] = req.response
						h.mu.Unlock()
					}
					if err := h.stream.Send(msg); err != nil {
						log.CtxWarningf(h.stream.Context(), "Error sending task reservation response: %s", err)
						return
					}
				default:
					if err := h.stream.Send(msg); err != nil {
						log.CtxWarningf(h.stream.Context(), "Error sending response: %s", err)
						return
					}
				}
			case <-h.stream.Context().Done():
				return
			}
		}
	}()
}

type executionNode struct {
	*scpb.ExecutionNode

	// Optional host:port of the scheduler to which the executor is connected. Only set for executors connecting using
	// the "task streaming" API.
	schedulerHostPort string
	// Optional handle for locally connected executor that can be used to enqueue task reservations.
	handle *executorHandle
}

func nodeCanFitTask(en *scpb.ExecutionNode, size *scpb.TaskSize) bool {
	if size.GetEstimatedMemoryBytes() > int64(float64(en.GetAssignableMemoryBytes())*tasksize.MaxResourceCapacityRatio) {
		return false
	}
	if size.GetEstimatedMilliCpu() > int64(float64(en.GetAssignableMilliCpu())*tasksize.MaxResourceCapacityRatio) {
		return false
	}
	for _, r := range size.GetCustomResources() {
		if r.GetValue() > getAssignableCustomResource(en, r.GetName()) {
			return false
		}
	}
	return true
}

func getAssignableCustomResource(en *scpb.ExecutionNode, name string) float32 {
	for _, r := range en.GetAssignableCustomResources() {
		if r.Name == name {
			return r.Value
		}
	}
	return 0
}

// nodeSupportsIsolationType reports whether the node can run a task requesting
// the given workload isolation type. This may return false-positives for older
// executors that don't advertise their supported isolation types.
func nodeSupportsIsolationType(en *scpb.ExecutionNode, isolationType string) bool {
	if isolationType == "" {
		// No requested isolation type (which means use the executor default),
		// or this request is coming from an older app that doesn't set
		// isolation type in SchedulingMetadata yet. Either way, treat the node
		// as compatible.
		return true
	}
	if len(en.GetSupportedIsolationTypes()) == 0 {
		// The execution node is running an old version that doesn't advertise
		// its supported isolation types. Treat the node as compatible to avoid
		// a breaking change.
		return true
	}
	return slices.Contains(en.GetSupportedIsolationTypes(), isolationType)
}

func (en *executionNode) String() string {
	if en.handle != nil {
		return fmt.Sprintf("connected executor(%s)", en.GetExecutorId())
	}
	return fmt.Sprintf("executor(%s) @ scheduler(%s)", en.GetExecutorId(), en.schedulerHostPort)
}

func nodesThatFit(nodes []*executionNode, taskSize *scpb.TaskSize) []*executionNode {
	var out []*executionNode
	for _, node := range nodes {
		if nodeCanFitTask(node.ExecutionNode, taskSize) {
			out = append(out, node)
		}
	}
	return out
}

func filterToIsolationType(nodes []*executionNode, isolationType string) []*executionNode {
	var out []*executionNode
	for _, node := range nodes {
		if nodeSupportsIsolationType(node.ExecutionNode, isolationType) {
			out = append(out, node)
		}
	}
	return out
}

// TODO(bduffany): Expand interfaces.ExecutionNode interface to include all
// executionNode functionality, then use interfaces.ExecutionNode everywhere.

func toNodeInterfaces(nodes []*executionNode) []interfaces.ExecutionNode {
	out := make([]interfaces.ExecutionNode, 0, len(nodes))
	for _, node := range nodes {
		out = append(out, node)
	}
	return out
}

// If the debug-executor-id platform property is set, filters the given nodes
// to the nodes with that ID. The returned list may be empty. Also returns the
// debug-executor-id value.
func filterToDebugExecutorID(nodes []*executionNode, task *repb.ExecutionTask) (string, []*executionNode) {
	id := platform.FindEffectiveValue(task, "debug-executor-id")
	if id == "" {
		return "", nodes
	}
	for _, n := range nodes {
		if n.GetExecutorId() == id {
			return id, []*executionNode{n}
		}
	}
	return id, nil
}

// Parses the requested executor labels from the "debug-executor-labels"
// platform property. The value is a comma-separated list of "key=value" pairs;
// entries without an "=" are treated as a key with an empty value.
//
// If the remote_execution.debug_executor_labels_key flag is set, the request
// must also set the "debug-executor-labels-key" platform property to the
// configured value, otherwise the labels are ignored (returns nil). If the
// flag is unset, anyone may use the feature.
func parseDebugExecutorLabels(ctx context.Context, task *repb.ExecutionTask) map[string]string {
	raw := platform.FindEffectiveValue(task, "debug-executor-labels")
	if raw == "" {
		return nil
	}
	if *debugExecutorLabelsKey != "" && platform.FindEffectiveValue(task, "debug-executor-labels-key") != *debugExecutorLabelsKey {
		log.CtxWarningf(ctx, "debug-executor-labels %q used without a matching debug-executor-labels-key; ignoring", raw)
		return nil
	}
	out := make(map[string]string)
	for entry := range strings.SplitSeq(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		k, v, _ := strings.Cut(entry, "=")
		out[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	return out
}

// executorHasAllLabels reports whether the executor's labels contain every
// requested key with a matching value.
func executorHasAllLabels(executorLabels, requested map[string]string) bool {
	for k, v := range requested {
		if executorLabels[k] != v {
			return false
		}
	}
	return true
}

// If the debug-executor-labels platform property is set, filters the given
// nodes to those whose labels match every requested key=value pair. If no
// nodes match, fires an internal alert and returns an unfiltered list so
// scheduling can proceed, making the debug-executor-labels best effort.
func filterToDebugExecutorLabels(ctx context.Context, nodes []*executionNode, task *repb.ExecutionTask) []*executionNode {
	requested := parseDebugExecutorLabels(ctx, task)
	if len(requested) == 0 {
		return nodes
	}
	var out []*executionNode
	for _, n := range nodes {
		if executorHasAllLabels(n.GetLabels(), requested) {
			out = append(out, n)
		}
	}
	if len(out) == 0 {
		alert.CtxUnexpectedEvent(ctx, "unrecognized_debug_executor_labels", "no executors found with debug-executor-labels %v; scheduling without filter", requested)
		return nodes
	}
	return out
}

func filterToHostnamePattern(ctx context.Context, nodes []*executionNode, pattern string) []*executionNode {
	p, err := regexp.Compile(pattern)
	if err != nil {
		alert.CtxUnexpectedEvent(ctx, "invalid_hostname_pattern", "invalid hostname pattern %q in experiment config", pattern)
		return nodes
	}

	var out []*executionNode
	for _, n := range nodes {
		if p.MatchString(n.GetHost()) {
			out = append(out, n)
		}
	}
	return out
}

func filterToRoutingConfig(ctx context.Context, nodes []*executionNode, routingConfig *scpb.RoutingConfig) []*executionNode {
	if routingConfig.GetHostnamePattern() == "" || len(nodes) == 0 {
		return nodes
	}
	p, err := regexp.Compile(routingConfig.GetHostnamePattern())
	if err != nil {
		alert.CtxUnexpectedEvent(ctx, "invalid_hostname_pattern", "invalid hostname pattern %q in experiment config", routingConfig.GetHostnamePattern())
		return nodes
	}
	var out []*executionNode
	for _, n := range nodes {
		if p.MatchString(n.GetHost()) {
			out = append(out, n)
		}
	}
	if len(out) == 0 {
		if routingConfig.GetBestEffort() {
			alert.CtxUnexpectedEvent(ctx, "no_executors_matched_by_best_effort_routing_config", "Routing config does not match any executor nodes - returning all nodes instead. config: %q", routingConfig)
			out = nodes
		} else {
			alert.CtxUnexpectedEvent(ctx, "no_executors_matched_by_routing_config", "Routing config does not match any executor nodes. Execution will fail.")
		}
	}
	return out
}

type nodePoolKey struct {
	groupID string
	os      string
	arch    string
	pool    string
}

func (k *nodePoolKey) redisKeySuffix() string {
	key := ""
	if k.groupID != "" {
		key += k.groupID + "-"
	}
	return key + fmt.Sprintf("%s-%s-%s", k.os, k.arch, k.pool)
}

func (k *nodePoolKey) redisPoolKey() string {
	return "executorPool/" + k.redisKeySuffix()
}

func (k *nodePoolKey) redisUnclaimedTasksKeys(shardCount int) []string {
	if shardCount == 1 {
		// For backwards compatibility, omit the shard index for non-sharded
		// unclaimedTasks sets.
		return []string{"unclaimedTasks/" + k.redisKeySuffix()}
	}
	keys := make([]string, 0, shardCount)
	for i := range shardCount {
		keys = append(keys, fmt.Sprintf("unclaimedTasks/%d/%s", i, k.redisKeySuffix()))
	}
	return keys
}

// unclaimedTasksJanitor trims the unclaimed task sets in the background, so
// that the cost of trimming doesn't scale with the task enqueue rate. It only
// trims the sets that have had tasks added since its last pass, and handles
// all of them in a single pipelined Redis round trip, at most once per
// unclaimedTaskSetMaintenanceDelay.
type unclaimedTasksJanitor struct {
	rdb   redis.UniversalClient
	clock clockwork.Clock

	// wake wakes up the janitor. The buffer holds a pending wakeup, so that a
	// task added while a pass is in progress still triggers another pass, and
	// senders skip sending when a wakeup is already pending.
	wake chan struct{}

	mu sync.Mutex // protects keys
	// keys holds the Redis keys of the sets that need maintenance.
	keys map[string]struct{}
}

func newUnclaimedTasksJanitor(rdb redis.UniversalClient, clock clockwork.Clock) *unclaimedTasksJanitor {
	return &unclaimedTasksJanitor{
		rdb:   rdb,
		clock: clock,
		keys:  make(map[string]struct{}),
		wake:  make(chan struct{}, 1),
	}
}

// add marks the set stored at key as needing maintenance and wakes up the
// janitor.
func (j *unclaimedTasksJanitor) add(key string) {
	j.mu.Lock()
	j.keys[key] = struct{}{}
	j.mu.Unlock()
	// If a wakeup is already pending, it will also cover this set.
	select {
	case j.wake <- struct{}{}:
	default:
	}
}

// run maintains the sets that tasks are added to, until ctx is done.
func (j *unclaimedTasksJanitor) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-j.wake:
		}
		select {
		case <-ctx.Done():
			return
		case <-j.clock.After(unclaimedTaskSetMaintenanceDelay):
		}
		// This pass also covers tasks added during the delay, so drop the
		// wakeup they sent rather than running another pass for them.
		select {
		case <-j.wake:
		default:
		}
		if err := j.clean(ctx); err != nil {
			log.CtxWarningf(ctx, "Could not maintain unclaimed task sets: %s", err)
		}
	}
}

// clean runs a single maintenance pass over the sets that have had tasks added
// since the last pass.
func (j *unclaimedTasksJanitor) clean(ctx context.Context) error {
	j.mu.Lock()
	keys := j.keys
	j.keys = make(map[string]struct{})
	j.mu.Unlock()
	if len(keys) == 0 {
		return nil
	}

	ctx, cancel := context.WithTimeout(ctx, unclaimedTaskSetMaintenanceTimeout)
	defer cancel()
	cutoff := strconv.FormatInt(time.Now().Add(-unclaimedTaskMaxAge).Unix(), 10)
	pipe := j.rdb.Pipeline()
	for key := range keys {
		// Remove stale tasks. Task scores are their insertion timestamps, and
		// sorted sets are ordered by score, so this is cheap.
		pipe.ZRemRangeByScore(ctx, key, "0", cutoff)
		// Remove the oldest tasks beyond the max set size. A negative rank
		// counts back from the newest task, so this removes everything except
		// the newest unclaimedTasksSetMaxSize tasks, and nothing if the set is
		// within the limit.
		pipe.ZRemRangeByRank(ctx, key, 0, -(*unclaimedTasksSetMaxSize + 1))
	}
	_, err := pipe.Exec(ctx)
	return err
}

type nodePool struct {
	rdb   redis.UniversalClient
	clock clockwork.Clock

	mu        sync.Mutex
	lastFetch time.Time
	nodes     []*executionNode
	key       nodePoolKey
	// Executors that are currently connected to this instance of the scheduler server.
	connectedExecutors []*executionNode

	unclaimedTasksSingleFlight singleflight.Group[string, []string]
	unclaimedTasksTTL          time.Duration
	// Redis keys constituting the sharded unclaimedTasks ZSet
	unclaimedTasksKeys []string

	unclaimedTasksMu     sync.Mutex
	unclaimedTasks       []string
	unclaimedTasksExpiry time.Time

	// Maintains the unclaimed task sets.
	unclaimedTasksJanitor *unclaimedTasksJanitor
}

func newNodePool(env environment.Env, key nodePoolKey, unclaimedTasksJanitor *unclaimedTasksJanitor) *nodePool {
	np := &nodePool{
		key:                   key,
		rdb:                   env.GetRemoteExecutionRedisClient(),
		clock:                 env.GetClock(),
		unclaimedTasksKeys:    key.redisUnclaimedTasksKeys(*unclaimedTasksShardCount),
		unclaimedTasksTTL:     *unclaimedTasksCacheTTL,
		unclaimedTasksJanitor: unclaimedTasksJanitor,
	}
	return np
}

func (np *nodePool) fetchExecutionNodes(ctx context.Context) ([]*executionNode, error) {
	redisExecutors, err := np.rdb.HGetAll(ctx, np.key.redisPoolKey()).Result()
	if err != nil {
		return nil, err
	}
	var executors []*executionNode
	for id, data := range redisExecutors {
		node := &scpb.RegisteredExecutionNode{}
		err := proto.Unmarshal([]byte(data), node)
		if err != nil {
			return nil, err
		}

		if time.Since(node.GetLastPingTime().AsTime()) > executorMaxRegistrationStaleness {
			log.Infof("Removing stale executor %q from pool %+v", id, np.key)
			if err := np.rdb.HDel(ctx, np.key.redisPoolKey(), id).Err(); err != nil {
				log.Warningf("could not remove stale executor: %s", err)
			}
			continue
		}

		executors = append(executors, &executionNode{
			ExecutionNode:     node.GetRegistration(),
			schedulerHostPort: node.GetSchedulerHostPort(),
		})
	}

	return executors, nil
}

// GetNodes returns the execution nodes in this node pool, optionally filtering
// to just the nodes that are directly connected to this server instance.
func (np *nodePool) GetNodes(connectedOnly bool) []*executionNode {
	np.mu.Lock()
	defer np.mu.Unlock()

	if connectedOnly {
		return np.connectedExecutors
	}
	return np.nodes
}

func (np *nodePool) RefreshNodes(ctx context.Context) error {
	np.mu.Lock()
	defer np.mu.Unlock()
	if np.lastFetch.Unix() > time.Now().Add(-1*maxAllowedExecutionNodesStaleness).Unix() && len(np.nodes) > 0 {
		return nil
	}
	nodes, err := np.fetchExecutionNodes(ctx)
	if err != nil {
		return err
	}
	np.nodes = nodes
	np.lastFetch = time.Now()
	return nil
}

// NodeCount returns the number of nodes in the pool that can run a task with
// the given size and requested isolation type, or an error if there are none.
func (np *nodePool) NodeCount(ctx context.Context, taskSize *scpb.TaskSize, isolationType string) (int, error) {
	if err := np.RefreshNodes(ctx); err != nil {
		return 0, err
	}
	np.mu.Lock()
	defer np.mu.Unlock()

	if len(np.nodes) == 0 {
		return 0, status.UnavailableErrorf("No registered executors in pool %q with os %q with arch %q.", np.key.pool, np.key.os, np.key.arch)
	}

	// Track resource constraints separately from isolation type constraints so
	// that we can report a more informative error.
	fitCount := 0
	compatibleCount := 0
	for _, node := range np.nodes {
		if !nodeCanFitTask(node.ExecutionNode, taskSize) {
			continue
		}
		fitCount++
		if nodeSupportsIsolationType(node.ExecutionNode, isolationType) {
			compatibleCount++
		}
	}

	if fitCount == 0 {
		return 0, errTaskSizeTooLarge(np.key.pool, np.key.os, np.key.arch, taskSize)
	}
	if compatibleCount == 0 {
		return 0, errIsolationTypeUnsupported(np.key.pool, np.key.os, np.key.arch, isolationType)
	}

	return compatibleCount, nil
}

func (np *nodePool) AddConnectedExecutor(node *scpb.ExecutionNode, handle *executorHandle) bool {
	np.mu.Lock()
	defer np.mu.Unlock()
	for _, e := range np.connectedExecutors {
		if e.GetExecutorId() == node.GetExecutorId() {
			return false
		}
	}
	np.connectedExecutors = append(np.connectedExecutors, &executionNode{
		ExecutionNode: node,
		handle:        handle,
	})
	return true
}

func (np *nodePool) RemoveConnectedExecutor(id string) bool {
	np.mu.Lock()
	defer np.mu.Unlock()
	for i, e := range np.connectedExecutors {
		if e.GetExecutorId() == id {
			nodes := make([]*executionNode, 0, len(np.connectedExecutors)-1)
			nodes = append(nodes, np.connectedExecutors[:i]...)
			nodes = append(nodes, np.connectedExecutors[i+1:]...)
			np.connectedExecutors = nodes
			return true
		}
	}
	return false
}

func (np *nodePool) FindConnectedExecutorByID(executorID string) *executionNode {
	if executorID == "" {
		return nil
	}
	np.mu.Lock()
	defer np.mu.Unlock()
	for _, node := range np.connectedExecutors {
		if node.GetExecutorId() == executorID {
			return node
		}
	}
	return nil
}

func (np *nodePool) AddUnclaimedTask(ctx context.Context, taskID string) error {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	m := &redis.Z{
		Member: taskID,
		Score:  float64(time.Now().Unix()),
	}
	key := np.unclaimedTasksKey(taskID)
	pipe := np.rdb.Pipeline()
	// Create the set before setting its TTL, since EXPIRE ignores missing keys.
	pipe.ZAdd(ctx, key, m)
	pipe.Expire(ctx, key, unclaimedTaskSetTTL)
	if _, err := pipe.Exec(ctx); err != nil {
		return err
	}
	np.unclaimedTasksJanitor.add(key)
	return nil
}

func (np *nodePool) RemoveUnclaimedTask(ctx context.Context, taskID string) error {
	return np.rdb.ZRem(ctx, np.unclaimedTasksKey(taskID), taskID).Err()
}

// unclaimedTasksKey returns the Redis key of the set that stores the given
// task ID. The key is chosen by hashing the task ID, so that a task is removed
// from the same set that it was added to.
func (np *nodePool) unclaimedTasksKey(taskID string) string {
	i := xxhash.Sum64String(taskID) % uint64(len(np.unclaimedTasksKeys))
	return np.unclaimedTasksKeys[i]
}

func (np *nodePool) SampleUnclaimedTasks(ctx context.Context, n int) ([]string, error) {
	// Get all task IDs using ZRANGE (with short in-memory caching). Redis >=6.2
	// has a ZRANDMEMBER command, but we don't want to assume that onprem
	// customers have a relatively new Redis version.
	unclaimed, err := np.getAllTaskIDs(ctx)
	if err != nil {
		return nil, err
	}
	// To avoid copying and shuffling the entire list just for a small sample, do
	// an in-place Fisher-Yates shuffle stopping after n iterations, resulting in
	// n randomly sampled tasks at the start of the list. Note that we need to
	// hold the mutex here because the cache and concurrent Redis lookups can
	// share this slice.
	np.unclaimedTasksMu.Lock()
	defer np.unclaimedTasksMu.Unlock()
	n = min(n, len(unclaimed))
	for i := range n {
		j := i + rand.Intn(len(unclaimed)-i)
		unclaimed[i], unclaimed[j] = unclaimed[j], unclaimed[i]
	}
	return slices.Clone(unclaimed[:n]), nil
}

// Gets all currently unclaimed tasks. If a TTL is configured, the result is
// cached for a short duration to avoid excessive Redis compute, which can
// become problematic for very large executor pools issuing a steady stream of
// AskForMoreWorkRequests.
// The returned slice is shared. Callers must hold unclaimedTasksMu while
// accessing its elements.
func (np *nodePool) getAllTaskIDs(ctx context.Context) ([]string, error) {
	// The singleflight group should help reduce some concurrent lookups which
	// are more likely to happen if the list is large.
	unclaimed, _, err := np.unclaimedTasksSingleFlight.Do(ctx, "" /*=key*/, func(ctx context.Context) ([]string, error) {
		np.unclaimedTasksMu.Lock()
		if !np.unclaimedTasksExpiry.IsZero() && np.clock.Now().Before(np.unclaimedTasksExpiry) {
			defer np.unclaimedTasksMu.Unlock()
			return np.unclaimedTasks, nil
		}
		np.unclaimedTasksMu.Unlock()
		// Read every shard of the set in one pipeline.
		pipe := np.rdb.Pipeline()
		cmds := make([]*redis.StringSliceCmd, 0, len(np.unclaimedTasksKeys))
		for _, key := range np.unclaimedTasksKeys {
			cmds = append(cmds, pipe.ZRange(ctx, key, 0, -1))
		}
		// Ignore errors from the pipe and look at errors from individual reads
		// instead, so that we collect results from any available shards.
		_, _ = pipe.Exec(ctx)
		var readErr error
		failed := 0
		total := 0
		for _, cmd := range cmds {
			if err := cmd.Err(); err != nil {
				readErr = err
				failed++
				continue
			}
			total += len(cmd.Val())
		}
		if failed == len(cmds) {
			return nil, readErr
		}
		if failed > 0 {
			unclaimedTasksReadLog.CtxWarningf(ctx, "Could not read %d of %d unclaimed task sets for pool %+v: %s", failed, len(cmds), np.key, readErr)
		}
		unclaimed := make([]string, 0, total)
		for _, cmd := range cmds {
			if cmd.Err() == nil {
				unclaimed = append(unclaimed, cmd.Val()...)
			}
		}
		if np.unclaimedTasksTTL <= 0 {
			return unclaimed, nil
		}

		np.unclaimedTasksMu.Lock()
		defer np.unclaimedTasksMu.Unlock()
		np.unclaimedTasks = unclaimed
		np.unclaimedTasksExpiry = np.clock.Now().Add(np.unclaimedTasksTTL)

		return unclaimed, nil
	})
	if err != nil {
		return nil, err
	}
	return unclaimed, nil
}

type persistedTask struct {
	taskID          string
	metadata        *scpb.SchedulingMetadata
	serializedTask  []byte
	queuedTimestamp time.Time
	attemptCount    int64
	// reconnectPeriodEnd is the time until which the task is reserved for the
	// previous lease holder to reconnect. Zero if the task is not reserved.
	reconnectPeriodEnd time.Time
	// jwt is the task owner's JWT. Empty for anonymous tasks.
	jwt string
}

// failureAuxMetadata returns the metadata to record when the scheduler fails
// the task, in place of what an executor would have reported.
func (t *persistedTask) failureAuxMetadata() *espb.ExecutionAuxiliaryMetadata {
	return &espb.ExecutionAuxiliaryMetadata{
		AttemptNumber:      t.attemptCount,
		SchedulingMetadata: t.metadata,
	}
}

type schedulerClient struct {
	// either localServer or rpcClient will be populated depending on whether the destination is local or remote.

	localServer *SchedulerServer
	rpcClient   scpb.SchedulerClient
}

func (c *schedulerClient) EnqueueTaskReservation(ctx context.Context, request *scpb.EnqueueTaskReservationRequest) (*scpb.EnqueueTaskReservationResponse, error) {
	if c.localServer != nil {
		return c.localServer.enqueueTaskReservation(ctx, request)
	}
	return c.rpcClient.EnqueueTaskReservation(ctx, request)
}

func (c *schedulerClient) CancelTaskReservation(ctx context.Context, request *scpb.CancelTaskReservationRequest) (*scpb.CancelTaskReservationResponse, error) {
	if c.localServer != nil {
		return c.localServer.cancelTaskReservation(ctx, request)
	}
	return c.rpcClient.CancelTaskReservation(ctx, request)
}

type schedulerClientCache struct {
	// Cache holding connections to peers.
	conns *grpc_client.ConnCache

	// Address of this app instance. If the destination address matches the
	// address of this instance, we call into the local scheduler server
	// instance directly instead of using RPCs.
	localServerHostPort string
	localServer         *SchedulerServer
}

func newSchedulerClientCache(env environment.Env, clock clockwork.Clock, localServerHostPort string, localServer *SchedulerServer) (*schedulerClientCache, error) {
	conns, err := grpc_client.NewConnCache(env, grpc_client.ConnCacheOpts{
		PoolSize:      2,
		Expiration:    unusedSchedulerClientExpiration,
		CheckInterval: unusedSchedulerClientCheckInterval,
		Clock:         clock,
	})
	if err != nil {
		return nil, err
	}
	return &schedulerClientCache{
		conns:               conns,
		localServerHostPort: localServerHostPort,
		localServer:         localServer,
	}, nil
}

func (c *schedulerClientCache) get(hostPort string) (*schedulerClient, error) {
	if hostPort == c.localServerHostPort {
		return &schedulerClient{localServer: c.localServer}, nil
	}
	conn, err := c.conns.Get(hostPort)
	if err != nil {
		return nil, err
	}
	return &schedulerClient{rpcClient: scpb.NewSchedulerClient(conn)}, nil
}

func (c *schedulerClientCache) stop() {
	c.conns.StopExpiring()
}

// taskLivenessWatch tracks the clients watching a task. See
// SchedulerServer.WatchTaskLiveness.
type taskLivenessWatch struct {
	// The scheduler closes lost once it finds the task lost.
	lost chan struct{}
	// watchers counts the clients whose contexts are not done yet.
	watchers int
	// missingSince is when the current run of checks that found the task
	// missing began, or zero if the most recent check found the task or
	// failed.
	missingSince time.Time
}

// Options for overriding server behavior needed for testing.
type Options struct {
	LocalPortOverride               int32
	RequireExecutorAuthorization    bool
	Clock                           clockwork.Clock // TODO: get this from env
	ActionMergingLeaseTTLOverride   time.Duration
	LeaseDuration, LeaseGracePeriod time.Duration
	// Decides when GetExecutionNodes prompts the user to upgrade outdated
	// executors. If nil, no upgrade prompts are generated.
	UpgradeDetector *upgrade.Detector
}

type SchedulerServer struct {
	env                  environment.Env
	rdb                  redis.UniversalClient
	taskRouter           interfaces.TaskRouter
	clock                clockwork.Clock
	schedulerClientCache *schedulerClientCache
	// Canceled when the server starts shutting down.
	shutdownCtx context.Context
	// Tracks background goroutines so that shutdown can wait for them to
	// exit. backgroundMu ensures that no goroutines are added once shutdown
	// has started waiting.
	backgroundMu sync.Mutex
	background   sync.WaitGroup

	// host:port at which this scheduler can be reached
	ownHostPort string

	// If enabled, users may register their own executors.
	// When enabled, the executor group ID becomes part of the executor key.
	enableUserOwnedExecutors bool
	// Force darwin executions to use executors owned by user.
	forceUserOwnedDarwinExecutors bool
	// Force windows executions to use executors owned by user.
	forceUserOwnedWindowsExecutors bool
	// Reject anonymous requests for ARM Linux remote build execution.
	disableAnonymousArmLinuxExecution bool
	// If enabled, executors will be required to present an API key with appropriate capabilities in order to register.
	requireExecutorAuthorization bool

	enableRedisAvailabilityMonitoring bool

	// TTL for LeaseTask action-merging Redis entries.
	actionMergingLeaseTTL time.Duration

	mu    sync.RWMutex
	pools map[nodePoolKey]*nodePool

	leaseDuration, leaseGracePeriod time.Duration

	// Decides when GetExecutionNodes prompts the user to upgrade outdated
	// executors.
	detector *upgrade.Detector

	// Limits checkTaskAccess logging to one line per task owner group per
	// interval.
	checkTaskAccessLogLimiter *perKeyLogLimiter

	// Maintains the unclaimed task sets of all pools.
	unclaimedTasksJanitor *unclaimedTasksJanitor

	// livenessWatches holds the tasks that clients are watching, keyed by
	// task ID.
	livenessMu      sync.Mutex
	livenessWatches map[string]*taskLivenessWatch

	reservationJWTResigner *claims.ES256Resigner
}

func Register(env *real_environment.RealEnv) error {
	if !remote_execution_config.RemoteExecutionEnabled() {
		return nil
	}
	triggers, err := upgrade.ParseTriggers(*upgradePromptMaxLags, *upgradePromptMinVersions)
	if err != nil {
		return status.InvalidArgumentErrorf("Invalid executor upgrade prompt configuration: %s", err)
	}
	// An unparseable release (e.g. "unknown" in dev builds) disables prompts.
	var newest *semver.Version
	if v, err := semver.NewVersion(version.LatestPublicRelease()); err == nil {
		newest = v
	}
	schedulerServer, err := NewSchedulerServerWithOptions(env, &Options{UpgradeDetector: upgrade.NewDetector(triggers, newest)})
	if err != nil {
		return status.InternalErrorf("Error configuring scheduler server: %v", err)
	}
	env.SetSchedulerService(schedulerServer)
	return nil
}

func NewSchedulerServer(env environment.Env) (*SchedulerServer, error) {
	return NewSchedulerServerWithOptions(env, &Options{})
}

func NewSchedulerServerWithOptions(env environment.Env, options *Options) (*SchedulerServer, error) {
	if env.GetRemoteExecutionRedisClient() == nil {
		return nil, status.FailedPreconditionErrorf("Redis is required for remote execution")
	}
	if *unclaimedTasksShardCount < 1 {
		return nil, status.InvalidArgumentErrorf("remote_execution.unclaimed_tasks_shard_count must be at least 1, got %d", *unclaimedTasksShardCount)
	}

	taskRouter := env.GetTaskRouter()
	if taskRouter == nil {
		return nil, status.FailedPreconditionError("Missing task router in env")
	}

	ownHostname, err := resources.GetMyHostname()
	if err != nil {
		return nil, status.UnknownErrorf("Could not determine own hostname: %s", err)
	}
	ownPort := options.LocalPortOverride
	if ownPort == 0 {
		ownPort, err = resources.GetMyPort()
		if err != nil {
			return nil, status.UnknownErrorf("Could not determine own port: %s", err)
		}
	}

	clock := env.GetClock()
	if options.Clock != nil {
		clock = options.Clock
	}

	actionMergingLeaseTTL := action_merger.DefaultClaimedExecutionLeasePeriods * *leaseDuration
	if options.ActionMergingLeaseTTLOverride > 0*time.Second {
		actionMergingLeaseTTL = options.ActionMergingLeaseTTLOverride
	}

	if options.LeaseGracePeriod == 0 {
		options.LeaseGracePeriod = *leaseGracePeriod
	}
	if options.LeaseDuration == 0 {
		options.LeaseDuration = *leaseDuration
	}
	reservationJWTResigner, err := claims.NewES256Resigner()
	if err != nil {
		return nil, err
	}
	shutdownCtx, cancelShutdown := context.WithCancel(context.Background())
	s := &SchedulerServer{
		env:                               env,
		pools:                             make(map[nodePoolKey]*nodePool),
		rdb:                               env.GetRemoteExecutionRedisClient(),
		taskRouter:                        taskRouter,
		clock:                             clock,
		shutdownCtx:                       shutdownCtx,
		enableUserOwnedExecutors:          remote_execution_config.RemoteExecutionEnabled() && scheduler_server_config.UserOwnedExecutorsEnabled(),
		forceUserOwnedDarwinExecutors:     remote_execution_config.RemoteExecutionEnabled() && scheduler_server_config.ForceUserOwnedDarwinExecutors(),
		forceUserOwnedWindowsExecutors:    remote_execution_config.RemoteExecutionEnabled() && scheduler_server_config.ForceUserOwnedWindowsExecutors(),
		disableAnonymousArmLinuxExecution: remote_execution_config.RemoteExecutionEnabled() && scheduler_server_config.DisableAnonymousArmLinuxExecution(),
		requireExecutorAuthorization:      options.RequireExecutorAuthorization || (remote_execution_config.RemoteExecutionEnabled() && *requireExecutorAuthorization),
		enableRedisAvailabilityMonitoring: remote_execution_config.RemoteExecutionEnabled() && env.GetRemoteExecutionService().RedisAvailabilityMonitoringEnabled(),
		ownHostPort:                       net.JoinHostPort(ownHostname, strconv.Itoa(int(ownPort))),
		actionMergingLeaseTTL:             actionMergingLeaseTTL,
		leaseDuration:                     options.LeaseDuration,
		leaseGracePeriod:                  options.LeaseGracePeriod,
		detector:                          options.UpgradeDetector,
		checkTaskAccessLogLimiter:         newPerKeyLogLimiter(clock, checkTaskAccessLogInterval),
		unclaimedTasksJanitor:             newUnclaimedTasksJanitor(env.GetRemoteExecutionRedisClient(), clock),
		livenessWatches:                   make(map[string]*taskLivenessWatch),
		reservationJWTResigner:            reservationJWTResigner,
	}
	s.schedulerClientCache, err = newSchedulerClientCache(env, clock, s.ownHostPort, s)
	if err != nil {
		cancelShutdown()
		return nil, err
	}
	env.GetHealthChecker().RegisterShutdownFunction(func(ctx context.Context) error {
		// cancelShutdown is safe to call concurrently on its own. The lock
		// makes sure that a goBackground call that has already checked
		// isShuttingDown finishes adding to s.background before we Wait,
		// so we don't miss its goroutine (and don't race Add with Wait).
		s.backgroundMu.Lock()
		cancelShutdown()
		s.backgroundMu.Unlock()
		s.schedulerClientCache.stop()

		done := make(chan struct{})
		go func() {
			s.background.Wait()
			close(done)
		}()
		select {
		case <-done:
			return nil
		case <-ctx.Done():
			return status.DeadlineExceededError("timed out waiting for scheduler background work to finish")
		}
	})
	s.goBackground(context.Background(), s.unclaimedTasksJanitor.run)
	s.goBackground(context.Background(), s.refreshExecutorPoolSets)
	if *taskLivenessCheckInterval > 0 {
		s.goBackground(context.Background(), s.checkTaskLiveness)
	}
	return s, nil
}

// goBackground runs f in a goroutine that is canceled and waited on when the
// server shuts down. f is not run if the server is already shutting down.
func (s *SchedulerServer) goBackground(ctx context.Context, f func(ctx context.Context)) {
	s.backgroundMu.Lock()
	defer s.backgroundMu.Unlock()
	if s.isShuttingDown() {
		return
	}
	s.background.Go(func() {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		stop := context.AfterFunc(s.shutdownCtx, cancel)
		defer stop()
		f(ctx)
	})
}

func (s *SchedulerServer) GetSharedExecutorPoolGroupID() string {
	return *sharedExecutorPoolGroupID
}

func (s *SchedulerServer) getPoolOverrideFromExperiments(ctx context.Context, os, arch string, requestedPool *interfaces.PoolInfo, originalPool string) *interfaces.PoolInfo {
	fp := s.env.GetExperimentFlagProvider()
	if fp == nil {
		return nil
	}

	const experimentName = "remote_execution.pool_override"
	obj := fp.Object(
		ctx, experimentName, map[string]any{},
		experiments.WithContext("os", os),
		experiments.WithContext("arch", arch),
		experiments.WithContext("pool", requestedPool.Name),
		experiments.WithContext("self_hosted", requestedPool.IsSelfHosted),
		// OriginalPool in this case is referring to a pool from another remote
		// execution platform. Some users may set this to inform BB about how
		// traffic is being routed in their current setup, without having to
		// actually set the Pool property.
		experiments.WithContext("OriginalPool", originalPool),
	)

	// If null or empty, don't override.
	if len(obj) == 0 {
		return nil
	}

	log.CtxInfof(ctx, "Pool override: %+#v", obj)

	override := *requestedPool // shallow copy
	if groupIDValue, ok := obj["group_id"]; ok {
		if groupID, ok := groupIDValue.(string); ok {
			override.GroupID = groupID
		} else {
			alert.CtxUnexpectedEvent(ctx, "pool_override_invalid_group_id", "%s: 'group_id' is not a string: %v", experimentName, groupIDValue)
			return nil
		}
	}
	if poolValue, ok := obj["pool"]; ok {
		if pool, ok := poolValue.(string); ok {
			override.Name = pool
		} else {
			alert.CtxUnexpectedEvent(ctx, "pool_override_invalid_pool", "%s: 'pool' is not a string: %v", experimentName, poolValue)
			return nil
		}
	}

	override.IsShared = override.GroupID == *sharedExecutorPoolGroupID
	override.IsSelfHosted = !override.IsShared

	return &override
}

func (s *SchedulerServer) GetPoolInfo(ctx context.Context, os, arch, requestedPool, originalPool, workflowID string, poolType platform.PoolType) (*interfaces.PoolInfo, error) {
	poolInfo, err := s.getPoolInfo(ctx, os, arch, requestedPool, workflowID, poolType)
	if err != nil {
		return nil, err
	}
	// Now that we know the pool we would normally route to, feed that into the
	// experiment context and use that to potentially reroute to a different
	// pool.
	if override := s.getPoolOverrideFromExperiments(ctx, os, arch, poolInfo, originalPool); override != nil {
		return override, nil
	}

	return poolInfo, nil
}

func (s *SchedulerServer) getPoolInfo(ctx context.Context, os, arch, requestedPool, workflowID string, poolType platform.PoolType) (*interfaces.PoolInfo, error) {
	// Note: The defaultPoolName flag only applies to the shared executor pool.
	// The pool name for self-hosted pools is always determined directly from
	// platform props.
	sharedPoolName := requestedPool
	if sharedPoolName == "" {
		sharedPoolName = *defaultPoolName
	}

	if !s.enableUserOwnedExecutors {
		return &interfaces.PoolInfo{Name: sharedPoolName}, nil
	}

	sharedPool := &interfaces.PoolInfo{
		GroupID:  *sharedExecutorPoolGroupID,
		IsShared: true,
		Name:     sharedPoolName,
	}

	// Linux workflows use shared executors unless self_hosted is set.
	if os == platform.LinuxOperatingSystemName && workflowID != "" && poolType != platform.PoolTypeSelfHosted {
		return sharedPool, nil
	}

	user, err := s.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		if s.env.GetAuthenticator().AnonymousUsageEnabled(ctx) {
			if s.forceUserOwnedDarwinExecutors && os == darwinOperatingSystemName {
				return nil, status.FailedPreconditionErrorf("Darwin remote build execution is not enabled for anonymous requests.")
			}
			if s.forceUserOwnedWindowsExecutors && os == windowsOperatingSystemName {
				return nil, status.FailedPreconditionErrorf("Windows remote build execution is not enabled for anonymous requests.")
			}
			if s.disableAnonymousArmLinuxExecution && os == platform.LinuxOperatingSystemName && arch == platform.ARM64ArchitectureName {
				return nil, status.FailedPreconditionErrorf("ARM Linux remote build execution is not enabled for anonymous requests.")
			}
			if poolType == platform.PoolTypeSelfHosted {
				return nil, status.FailedPreconditionErrorf("Self-hosted executors not enabled for anonymous requests.")
			}
			return sharedPool, nil
		}
		return nil, err
	}
	selfHostedPool := &interfaces.PoolInfo{
		GroupID:      user.GetGroupID(),
		IsSelfHosted: true,
		Name:         requestedPool,
	}
	if user.GetUseGroupOwnedExecutors() && poolType != platform.PoolTypeShared {
		return selfHostedPool, nil
	}
	if s.forceUserOwnedDarwinExecutors && os == darwinOperatingSystemName {
		return selfHostedPool, nil
	}
	if s.forceUserOwnedWindowsExecutors && os == windowsOperatingSystemName {
		return selfHostedPool, nil
	}
	if poolType == platform.PoolTypeSelfHosted {
		return selfHostedPool, nil
	}
	return sharedPool, nil
}

func (s *SchedulerServer) checkPreconditions(node *scpb.ExecutionNode) error {
	if node.GetHost() == "" {
		return status.FailedPreconditionError("executor node registration is missing 'host' field")
	}

	return nil
}

func (s *SchedulerServer) RemoveConnectedExecutor(ctx context.Context, handle *executorHandle, node *scpb.ExecutionNode) {
	nodePoolKey := handle.nodePoolKey(node)
	pool, ok := s.getPool(nodePoolKey)
	if ok {
		if !pool.RemoveConnectedExecutor(node.GetExecutorId()) {
			log.CtxWarningf(ctx, "Executor %q not in pool %+v", node.GetExecutorId(), nodePoolKey)
		}
	} else {
		log.CtxWarningf(ctx, "Tried to remove executor %q for unknown pool %+v", node.GetExecutorId(), nodePoolKey)
	}

	// Don't use the stream context since we want to do cleanup when stream context is cancelled.
	ctx, cancel := context.WithTimeout(context.Background(), removeExecutorCleanupTimeout)
	defer cancel()
	if err := s.deleteNode(ctx, node, nodePoolKey); err != nil {
		log.CtxWarningf(ctx, "Scheduler: could not unregister node %q: %s", node.GetExecutorId(), err)
		return
	}
	log.CtxInfof(ctx, "Scheduler: unregistered node %q (executor ID %q)", node.GetHost(), node.GetExecutorId())
}

func (s *SchedulerServer) deleteNode(ctx context.Context, node *scpb.ExecutionNode, poolKey nodePoolKey) error {
	if err := s.checkPreconditions(node); err != nil {
		return err
	}
	return s.rdb.HDel(ctx, poolKey.redisPoolKey(), node.GetExecutorId()).Err()
}

func (s *SchedulerServer) AddConnectedExecutor(ctx context.Context, handle *executorHandle, node *scpb.ExecutionNode) error {
	poolKey := handle.nodePoolKey(node)
	err := s.insertOrUpdateNode(ctx, handle, node, poolKey)
	if err != nil {
		return err
	}

	// Set the handle's registration before adding it to the pool or offering
	// it work below, since both make the handle visible to other goroutines,
	// which use the registration to decide what work it can take and how to
	// size that work.
	handle.setRegistration(node)
	pool := s.getOrCreatePool(poolKey)
	newExecutor := pool.AddConnectedExecutor(node, handle)
	if !newExecutor {
		return nil
	}
	// On a new registration, try to add the pool to the executor pool set for
	// the group. This is not required for scheduling so don't fail executor
	// registration if this fails. The pool will be added later either by
	// another executor registration or by the background refresh.
	if err := s.addToExecutorPoolSet(ctx, poolKey); err != nil {
		log.CtxWarningf(ctx, "Could not add pool %+v to its executor pool set: %s", poolKey, err)
	}
	log.CtxInfof(ctx, "Scheduler: registered executor %q (host ID %q, host %q, version %q) for pool %+v", node.GetExecutorId(), node.GetExecutorHostId(), node.GetHost(), node.GetVersion(), poolKey)
	metrics.RemoteExecutionExecutorRegistrationCount.With(prometheus.Labels{metrics.VersionLabel: node.GetVersion()}).Inc()

	s.goBackground(ctx, func(ctx context.Context) {
		if _, err := s.assignWorkToNode(ctx, handle, poolKey); err != nil {
			log.CtxWarningf(ctx, "Failed to assign work to new node: %s", err.Error())
		}
	})
	return nil
}

func (s *SchedulerServer) redisKeyForExecutorPools(groupID string) string {
	key := "executorPools/"
	if s.enableUserOwnedExecutors {
		key += groupID
	}
	return key
}

// addToExecutorPoolSet adds the pool to its group's executorPools set, which
// GetExecutionNodes reads to find the group's pools.
func (s *SchedulerServer) addToExecutorPoolSet(ctx context.Context, poolKey nodePoolKey) error {
	return s.rdb.SAdd(ctx, s.redisKeyForExecutorPools(poolKey.groupID), poolKey.redisPoolKey()).Err()
}

// refreshExecutorPoolSets periodically re-adds the pools that have executors
// connected to this app to their executorPools sets, so that a lost set is
// rebuilt. Every app does this, so a lost set usually comes back well within
// the interval.
func (s *SchedulerServer) refreshExecutorPoolSets(ctx context.Context) {
	// Start at a random point in the interval so that apps that start
	// together refresh at different times.
	delay := time.Duration(rand.Int63n(int64(executorPoolSetRefreshInterval)))
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.clock.After(delay):
		}
		delay = executorPoolSetRefreshInterval
		if err := s.addConnectedPoolsToExecutorPoolSets(ctx); err != nil {
			log.CtxWarningf(ctx, "Could not refresh executor pool sets: %s", err)
		}
	}
}

// addConnectedPoolsToExecutorPoolSets adds every pool that has an executor
// connected to this app to its executorPools set, with one SADD per set.
func (s *SchedulerServer) addConnectedPoolsToExecutorPoolSets(ctx context.Context) error {
	s.mu.RLock()
	pools := make([]*nodePool, 0, len(s.pools))
	for _, np := range s.pools {
		pools = append(pools, np)
	}
	s.mu.RUnlock()

	poolKeysBySet := make(map[string][]any)
	for _, np := range pools {
		np.mu.Lock()
		connected := len(np.connectedExecutors) > 0
		np.mu.Unlock()
		if !connected {
			continue
		}
		setKey := s.redisKeyForExecutorPools(np.key.groupID)
		poolKeysBySet[setKey] = append(poolKeysBySet[setKey], np.key.redisPoolKey())
	}
	if len(poolKeysBySet) == 0 {
		return nil
	}

	ctx, cancel := context.WithTimeout(ctx, executorPoolSetRefreshTimeout)
	defer cancel()
	pipe := s.rdb.Pipeline()
	for setKey, poolKeys := range poolKeysBySet {
		pipe.SAdd(ctx, setKey, poolKeys...)
	}
	_, err := pipe.Exec(ctx)
	return err
}

func (s *SchedulerServer) insertOrUpdateNode(ctx context.Context, executorHandle *executorHandle, node *scpb.ExecutionNode, poolKey nodePoolKey) error {
	if err := s.checkPreconditions(node); err != nil {
		return err
	}

	permissions := int32(0)
	if s.requireExecutorAuthorization {
		permissions = perms.GROUP_WRITE | perms.GROUP_READ
	} else {
		permissions = perms.OTHERS_READ
	}
	acl := perms.ToACLProto(nil /* userID= */, executorHandle.GroupID(), permissions)

	groupID := executorHandle.GroupID()

	r := &scpb.RegisteredExecutionNode{
		Registration:      node,
		SchedulerHostPort: s.ownHostPort,
		GroupId:           groupID,
		Acl:               acl,
		LastPingTime:      timestamppb.Now(),
	}
	b, err := proto.Marshal(r)
	if err != nil {
		return err
	}

	return s.rdb.HSet(ctx, poolKey.redisPoolKey(), node.GetExecutorId(), b).Err()
}

func (s *SchedulerServer) RegisterAndStreamWork(stream scpb.Scheduler_RegisterAndStreamWorkServer) error {
	handle := newExecutorHandle(s.env, s, s.requireExecutorAuthorization, stream)
	return handle.Serve(stream.Context())
}

func (s *SchedulerServer) assignWorkToNode(ctx context.Context, handle *executorHandle, nodePoolKey nodePoolKey) (int, error) {
	tasks, err := s.sampleUnclaimedTasks(ctx, tasksToEnqueueOnJoin, nodePoolKey, handle.getRegistration())
	if err != nil {
		return 0, err
	}
	if len(tasks) == 0 {
		return 0, nil
	}

	var reqs []*scpb.EnqueueTaskReservationRequest
	for _, task := range tasks {
		req := &scpb.EnqueueTaskReservationRequest{
			TaskId:             task.taskID,
			TaskSize:           task.metadata.GetTaskSize(),
			SchedulingMetadata: task.metadata,
			Jwt:                task.jwt,
		}
		reqs = append(reqs, req)
	}

	numEnqueued := 0
	for _, req := range reqs {
		if err := handle.EnqueueTaskReservation(ctx, req, false /*=waitForResponse*/); err != nil {
			return numEnqueued, err
		}
		numEnqueued += 1
	}
	return numEnqueued, nil
}

func (s *SchedulerServer) redisKeyForTask(taskID string) string {
	if s.enableRedisAvailabilityMonitoring {
		// Use the taskID as the input to the Redis consistent hash function so that task information and pubsub
		// channels end up on the same Redis shard.
		return fmt.Sprintf("task/{%s}", taskID)
	} else {
		return fmt.Sprintf("task/%s", taskID)
	}
}

func (s *SchedulerServer) redisKeyForTaskReservations(taskID string) string {
	if s.enableRedisAvailabilityMonitoring {
		return fmt.Sprintf("taskReservations/{%s}", taskID)
	} else {
		return fmt.Sprintf("taskReservations/%s", taskID)
	}
}

// ExecutorsWithTaskReservation returns the IDs of the executors recorded as
// having received a reservation for the task, for proactive cancellation.
func (s *SchedulerServer) ExecutorsWithTaskReservation(ctx context.Context, taskID string) ([]string, error) {
	return s.rdb.SMembers(ctx, s.redisKeyForTaskReservations(taskID)).Result()
}

// recordProbeForProactiveCancellation adds an executor ID to the set of
// executors that have received a task reservation request for the given task.
// This allows us to later request proactive cancellation when the task
// completes, which results in more accurate queue length metrics (for better
// autoscaling) and also improves throughput by removing large, blocking tasks
// at the head of the queue sooner, preventing them from blocking other tasks.
func (s *SchedulerServer) recordProbeForProactiveCancellation(ctx context.Context, taskID, executorID string) error {
	key := s.redisKeyForTaskReservations(taskID)
	pipe := s.rdb.TxPipeline()
	pipe.SAdd(ctx, key, executorID)
	pipe.Expire(ctx, key, taskTTL)
	_, err := pipe.Exec(ctx)
	return err
}

// sendCancellationRequests cancels the task's reservations on the executors
// that received one, then deletes the Redis tracking set. Executors connected
// to this app are canceled directly; if forwarding is enabled, the others are
// canceled in the background via the app that they are connected to. The
// finalizing executor is skipped since it has already removed the task from
// its queue.
func (s *SchedulerServer) sendCancellationRequests(ctx context.Context, taskID, finalizingExecutorID string, poolKey nodePoolKey) error {
	key := s.redisKeyForTaskReservations(taskID)
	executorIDs, err := s.rdb.SMembers(ctx, key).Result()
	if err != nil && err != redis.Nil {
		return err
	}
	if len(executorIDs) == 0 {
		return nil
	}

	for _, executorID := range executorIDs {
		if executorID == finalizingExecutorID {
			continue
		}
		if s.cancelOnConnectedExecutor(ctx, executorID, taskID) {
			continue
		}
		if *forwardProactiveCancellations {
			s.goBackground(context.WithoutCancel(ctx), func(ctx context.Context) {
				s.forwardCancellation(ctx, poolKey, executorID, taskID)
			})
		}
	}

	// Clean up the Redis set.
	if err := s.rdb.Del(ctx, key).Err(); err != nil {
		log.CtxWarningf(ctx, "Failed to clean up task reservations set: %s", err)
	}

	return nil
}

func (s *SchedulerServer) insertTask(ctx context.Context, taskID string, metadata *scpb.SchedulingMetadata, serializedTask []byte, jwt string) error {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	serializedMetadata, err := proto.Marshal(metadata)
	if err != nil {
		return status.InternalErrorf("unable to serialize scheduling metadata: %v", err)
	}

	props := map[string]any{
		redisTaskProtoField:       serializedTask,
		redisTaskMetadataField:    serializedMetadata,
		redisTaskQueuedAtUsec:     time.Now().UnixMicro(),
		redisTaskAttempCountField: 0,
		redisTaskJWTField:         jwt,
	}
	c, err := s.rdb.HSet(ctx, s.redisKeyForTask(taskID), props).Result()
	if err != nil {
		return err
	}
	if c == 0 {
		return status.AlreadyExistsErrorf("task %s already exists", taskID)
	}
	ok, err := s.rdb.Expire(ctx, s.redisKeyForTask(taskID), taskTTL).Result()
	if err != nil {
		return err
	}
	if !ok {
		return status.DataLossErrorf("task %s disappeared before we could set TTL", taskID)
	}
	return nil
}

func (s *SchedulerServer) deleteTask(ctx context.Context, taskID string) (bool, error) {
	key := s.redisKeyForTask(taskID)
	n, err := s.rdb.Del(ctx, key).Result()
	return n == 1, err
}

// deleteTaskForLease deletes the task unless expectedLeaseID is nonempty and
// the task has a different stored lease ID. This protects tasks re-claimed on a
// new stream from cleanup by an old stream. An empty expectedLeaseID skips the
// check.
//
// It returns NotFound if the task is already gone. Cleanup cannot distinguish
// a lost task from one that finished on a newer stream, so it must not publish
// a failure based only on the task's absence.
func (s *SchedulerServer) deleteTaskForLease(ctx context.Context, taskID, expectedLeaseID string) error {
	key := s.redisKeyForTask(taskID)
	if expectedLeaseID == "" {
		n, err := s.rdb.Del(ctx, key).Result()
		if err != nil {
			return err
		}
		if n == 0 {
			return status.NotFoundErrorf("task %q no longer exists", taskID)
		}
		return nil
	}
	r, err := redisDeleteTaskForLease.Run(ctx, s.rdb, []string{key}, expectedLeaseID).Result()
	if err != nil {
		return err
	}
	c, ok := r.(int64)
	if !ok {
		return status.InternalErrorf("unexpected result from delete script: %v", r)
	}
	switch c {
	case 0:
		return status.NotFoundErrorf("task %q no longer exists", taskID)
	case 2:
		return status.PermissionDeniedErrorf("task %q was re-claimed under another lease", taskID)
	}
	return nil
}

// forwardCancellation forwards a cancellation for the given task to the app
// that the executor is connected to. This is best-effort.
func (s *SchedulerServer) forwardCancellation(ctx context.Context, poolKey nodePoolKey, executorID, taskID string) {
	pool := s.getOrCreatePool(poolKey)
	if err := pool.RefreshNodes(ctx); err != nil {
		log.CtxDebugf(ctx, "Could not refresh nodes to forward cancellation for task %q: %s", taskID, err)
		return
	}
	for _, node := range pool.GetNodes(false) {
		if node.GetExecutorId() == executorID {
			s.cancelOnRemoteExecutor(ctx, node, taskID)
			return
		}
	}
}

func (s *SchedulerServer) deleteClaimedTask(ctx context.Context, taskID, executorID string, poolKey nodePoolKey) error {
	// The script will return 1 if the task is claimed & has been deleted.
	r, err := redisDeleteClaimedTask.Run(ctx, s.rdb, []string{s.redisKeyForTask(taskID)}).Result()
	if err != nil {
		return err
	}
	if c, ok := r.(int64); !ok || c != 1 {
		return status.NotFoundErrorf("unable to delete claimed task %s", taskID)
	}

	action_merger.DeletePendingExecution(ctx, s.rdb, taskID)

	// Send cancellation requests to executors that have the task queued.
	if *proactiveCancellationEnabled {
		if err := s.sendCancellationRequests(ctx, taskID, executorID, poolKey); err != nil {
			log.CtxWarningf(ctx, "Failed to cancel task reservations for task %q: %s", taskID, err)
		}
	}

	return nil
}

func (s *SchedulerServer) unclaimTask(ctx context.Context, taskID, expectedLeaseID, reconnectToken string) error {
	var reconnectPeriodEnd time.Time
	if reconnectToken != "" {
		reconnectPeriodEnd = time.Now().Add(*leaseReconnectGracePeriod)
	}
	// The script will return 1 if the task is claimed & claim has been released.
	r, err := redisReleaseClaim.Run(
		ctx, s.rdb,
		[]string{s.redisKeyForTask(taskID)},
		reconnectToken, reconnectPeriodEnd.UnixNano(), expectedLeaseID,
	).Result()
	if err != nil {
		return err
	}
	c, ok := r.(int64)
	if !ok {
		return status.InternalErrorf("unexpected result from release script: %v", r)
	}
	switch c {
	case 0:
		return status.FailedPreconditionErrorf("task %q is not claimed", taskID)
	case 2:
		return status.PermissionDeniedErrorf("task %q already been re-claimed", taskID)
	case 3:
		// The task was finalized or cancelled since the caller last saw it,
		// e.g. by its executor on a new stream while an old stream's cleanup
		// was still running.
		return status.NotFoundErrorf("task %q no longer exists", taskID)
	}
	log.CtxDebugf(ctx, "Released task claim in Redis (reconnecting=%t)", reconnectToken != "")

	return nil
}

// claimTask claims the task and returns the new lease ID and the task's attempt
// count, which includes this claim.
func (s *SchedulerServer) claimTask(ctx context.Context, taskID, reconnectToken string, clientSupportsReconnect bool) (string, int64, error) {
	leaseId, err := random.RandomString(20)
	if err != nil {
		return "", 0, status.InternalErrorf("could not generate lease ID: %s", err)
	}
	checkTaskReconnectToken := *leaseReconnectGracePeriod > 0 && clientSupportsReconnect
	r, err := redisAcquireClaim.Run(
		ctx, s.rdb,
		[]string{s.redisKeyForTask(taskID)},
		strconv.FormatBool(checkTaskReconnectToken), reconnectToken, time.Now().UnixNano(), leaseId,
	).Int64Slice()
	if err != nil {
		log.CtxErrorf(ctx, "claimTask error: redis script failed: %s", err)
		return "", 0, err
	}
	if len(r) != 2 {
		log.CtxErrorf(ctx, "unexpected result from claim attempt: %v", r)
		return "", 0, status.FailedPreconditionErrorf("unexpected result from claim attempt: %v", r)
	}
	c, attemptCount := r[0], r[1]

	switch c {
	case 1:
		// Success
		break
	case 10:
		log.CtxInfof(ctx, "claimTask %q error: task does not exist", taskID)
		return "", 0, status.NotFoundError("task does not exist")
	case 11:
		// Don't log this; it's extremely common.
		return "", 0, status.NotFoundError("task already claimed")
	case 12:
		// Don't log this either; it is common during rollouts.
		return "", 0, status.NotFoundError("task is waiting for another executor to reconnect")
	default:
		log.CtxErrorf(ctx, "claimTask %q error: unknown error code: %d", taskID, c)
		return "", 0, status.UnknownErrorf("unknown error %d", c)
	}

	return leaseId, attemptCount, nil
}

func (s *SchedulerServer) readTasks(ctx context.Context, taskIDs []string) ([]*persistedTask, error) {
	var tasks []*persistedTask

	for _, taskID := range taskIDs {
		task, err := s.readTask(ctx, taskID)
		if err != nil {
			if !status.IsNotFoundError(err) {
				log.CtxErrorf(ctx, "error reading task from redis: %v", err)
			}
			continue
		}
		tasks = append(tasks, task)
	}

	return tasks, nil
}

func (s *SchedulerServer) getPool(key nodePoolKey) (*nodePool, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	nodePool, ok := s.pools[key]
	return nodePool, ok
}

func (s *SchedulerServer) getOrCreatePool(key nodePoolKey) *nodePool {
	s.mu.RLock()
	nodePool, ok := s.pools[key]
	s.mu.RUnlock()
	if ok {
		return nodePool
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	nodePool, ok = s.pools[key]
	if ok {
		return nodePool
	}
	nodePool = newNodePool(s.env, key, s.unclaimedTasksJanitor)
	s.pools[key] = nodePool
	return nodePool
}

func (s *SchedulerServer) sampleUnclaimedTasks(ctx context.Context, count int, nodePoolKey nodePoolKey, node *scpb.ExecutionNode) ([]*persistedTask, error) {
	nodePool, ok := s.getPool(nodePoolKey)
	if !ok {
		return nil, nil
	}
	taskIDs, err := nodePool.SampleUnclaimedTasks(ctx, count)
	if err != nil {
		return nil, err
	}
	tasks, err := s.readTasks(ctx, taskIDs)
	if err != nil {
		return nil, err
	}

	// TODO: sample only from tasks that fit. Currently we randomly sample then
	// do this filtering, which means that even if there are `count` tasks that
	// can fit, we might wind up returning an empty list here.
	tasksThatFit := make([]*persistedTask, 0, len(tasks))
	now := time.Now()
	for _, task := range tasks {
		// Skip tasks still within their reconnect grace period: they're
		// reserved for the previous lease holder to reconnect, so any claim by
		// another executor would be rejected. Assigning the task now would only
		// produce a doomed lease attempt.
		if task.reconnectPeriodEnd.After(now) {
			continue
		}
		// Filter to tasks which can fit on the node.
		if !nodeCanFitTask(node, task.metadata.GetTaskSize()) {
			continue
		}
		// Filter to tasks whose requested isolation type the node supports.
		if !nodeSupportsIsolationType(node, task.metadata.GetRequestedIsolationType()) {
			continue
		}
		// Filter to tasks with a compatible hostname pattern.
		if pattern := task.metadata.GetHostnamePattern(); pattern != "" {
			p, err := regexp.Compile(pattern)
			if err != nil {
				alert.CtxUnexpectedEvent(ctx, "invalid_hostname_pattern", "invalid hostname pattern %q in experiment config", pattern)
			} else if !p.MatchString(node.GetHost()) {
				continue
			}
		}
		if pattern := task.metadata.GetRoutingConfig().GetHostnamePattern(); pattern != "" {
			p, err := regexp.Compile(pattern)
			if err != nil {
				alert.CtxUnexpectedEvent(ctx, "invalid_hostname_pattern", "invalid hostname pattern %q in experiment config", pattern)
			} else if !p.MatchString(node.GetHost()) {
				// Regardless of whether the routing config is best-effort or
				// not, don't allow tasks to be stolen by executors that don't
				// match the hostname pattern.
				continue
			}
		}

		// Don't try to re-assign tasks intended to run on a specific executor.
		fullTask := &repb.ExecutionTask{}
		if err := proto.Unmarshal(task.serializedTask, fullTask); err != nil {
			log.CtxWarningf(ctx, "failed to parse task %s", task.taskID)
			continue
		}
		if id := platform.FindEffectiveValue(fullTask, "debug-executor-id"); id != "" {
			continue
		}
		if requested := parseDebugExecutorLabels(ctx, fullTask); len(requested) > 0 && !executorHasAllLabels(node.GetLabels(), requested) {
			continue
		}

		tasksThatFit = append(tasksThatFit, task)
	}
	return tasksThatFit, nil
}

func (s *SchedulerServer) readTask(ctx context.Context, taskID string) (*persistedTask, error) {
	if s.rdb == nil {
		return nil, status.FailedPreconditionError("redis client not set")
	}

	fields := []string{
		redisTaskProtoField,
		redisTaskMetadataField,
		redisTaskQueuedAtUsec,
		redisTaskAttempCountField,
		redisTaskReconnectPeriodEndField,
		redisTaskJWTField,
	}
	key := s.redisKeyForTask(taskID)
	vals, err := s.rdb.HMGet(ctx, key, fields...).Result()
	if err != nil {
		return nil, status.InternalErrorf("could not read task from redis: %v", err)
	}
	if len(vals) != len(fields) {
		return nil, status.FailedPreconditionErrorf("unexpected # of returned values in redis response: %+v", vals)
	}
	if vals[0] == nil {
		return nil, status.NotFoundErrorf("task %q not found", taskID)
	}

	// Task field.
	taskString, ok := vals[0].(string)
	if !ok {
		return nil, status.InvalidArgumentErrorf("unexpected type %T for task", vals[0])
	}
	serializedTask := []byte(taskString)

	// Scheduling metadata field.
	metadataString, ok := vals[1].(string)
	if !ok {
		return nil, status.InvalidArgumentErrorf("unexpected type %T for metadata", vals[1])
	}
	metadata := &scpb.SchedulingMetadata{}
	err = proto.Unmarshal([]byte(metadataString), metadata)
	if err != nil {
		return nil, status.InternalErrorf("could not deserialize metadata proto: %v", err)
	}

	// Queued At Timestamp field.
	queuedAtUsecString, ok := vals[2].(string)
	if !ok {
		return nil, status.InvalidArgumentErrorf("unexpected type %T for queued at timestamp", vals[2])
	}
	queuedAtUsec, err := strconv.ParseInt(queuedAtUsecString, 10, 64)
	if err != nil {
		return nil, status.InvalidArgumentErrorf("could not parse queued at timestamp %q: %v", queuedAtUsecString, err)
	}

	// Attempt count field.
	attemptCountStr, ok := vals[3].(string)
	if !ok {
		return nil, status.InvalidArgumentErrorf("unexpected type %T for attempt count", vals[3])
	}
	attemptCount, err := strconv.ParseInt(attemptCountStr, 10, 64)
	if err != nil {
		return nil, status.InvalidArgumentErrorf("could not parse attempt count %q: %v", attemptCountStr, attemptCount)
	}

	// Reconnect period end field. Absent for tasks that are not reserved for a
	// previous lease holder to reconnect, in which case it's left as zero.
	var reconnectPeriodEnd time.Time
	if str, ok := vals[4].(string); ok && str != "" {
		if nanos, err := strconv.ParseInt(str, 10, 64); err != nil {
			log.CtxWarningf(ctx, "could not parse reconnect period end %q for task %q: %s", str, taskID, err)
		} else {
			reconnectPeriodEnd = time.Unix(0, nanos)
		}
	}

	// JWT field. Absent for anonymous tasks and for tasks inserted by
	// older schedulers that don't persist it yet.
	jwt, _ := vals[5].(string)

	return &persistedTask{
		taskID:             taskID,
		metadata:           metadata,
		serializedTask:     serializedTask,
		queuedTimestamp:    time.UnixMicro(queuedAtUsec),
		attemptCount:       attemptCount,
		reconnectPeriodEnd: reconnectPeriodEnd,
		jwt:                jwt,
	}, nil
}

func (s *SchedulerServer) isShuttingDown() bool {
	select {
	case <-s.shutdownCtx.Done():
		return true
	default:
		return false
	}
}

type leaseMessage struct {
	req *scpb.LeaseTaskRequest
	err error
}

func (s *SchedulerServer) LeaseTask(stream scpb.Scheduler_LeaseTaskServer) error {
	ctx := stream.Context()
	lastCheckin := time.Now()
	claimed := false
	taskID := ""
	reconnectToken := ""
	leaseID := ""
	var key nodePoolKey
	// Set when the stream breaks, e.g. because the connection to the executor
	// dropped. The executor may still be running the task.
	streamBroken := false

	// TODO(vadim): remove after executor ID in lease request is rolled out
	executorID := peerAddress(ctx)

	// If we've exited our event loop and the task is still claimed, then
	// the worker did not finish properly and we should re-enqueue it.
	defer func() {
		if !claimed {
			return
		}
		schedulerShuttingDown := s.isShuttingDown()
		ctx, cancel := background.ExtendContextForFinalization(ctx, 3*time.Second)
		defer cancel()
		reEnqueueReason := "stream closed with task still claimed"

		// Decide whether to hold the task for its current executor to reconnect
		// (by keeping the reconnect token) or to count this as a failed
		// attempt.
		//
		// If the scheduler is shutting down, the executor is likely still
		// running the task and will reconnect to another app, so hold the task
		// even if it can't be retried. This way, rollouts don't fail tasks with
		// retries disabled.
		//
		// If the stream broke, the executor may have died instead, and then
		// another executor has to retry the task. So hold the task only if it
		// can still be retried. Otherwise, holding it would either orphan a
		// task with retries disabled or skip the attempt limit.
		//
		// In all other cases, count this as a failed attempt.
		allowReconnect := schedulerShuttingDown || (streamBroken && reconnectToken != "" && s.taskCanBeRetried(ctx, taskID))
		if !allowReconnect {
			reconnectToken = ""
		}
		log.CtxWarningf(ctx, "LeaseTask stream closed with task still claimed (shutting_down=%t, stream_broken=%t, allow_reconnect=%t)", schedulerShuttingDown, streamBroken, allowReconnect)

		if err := s.reEnqueueTask(ctx, taskID, leaseID, reconnectToken, probesPerTask, reEnqueueReason); err != nil {
			switch {
			case status.IsPermissionDeniedError(err):
				log.CtxInfo(ctx, "Not re-enqueueing task because it was already re-claimed under another lease")
			case status.IsNotFoundError(err):
				// The executor may have reconnected on a new stream and
				// finished the task before we cleaned up this one.
				log.CtxInfo(ctx, "Not re-enqueueing task because it no longer exists")
			default:
				log.CtxErrorf(ctx, "LeaseTask failed to re-enqueue task: %s", err)
			}
		} // Success case will be logged by ReEnqueueTask flow.
	}()

	msgs := make(chan *leaseMessage)
	go func() {
		for {
			req, err := stream.Recv()
			select {
			case msgs <- &leaseMessage{req, err}:
			case <-stream.Context().Done():
				return
			}
			if err != nil {
				break
			}
		}
	}()

	livenessTicker := s.clock.NewTicker(s.leaseDuration)
	defer livenessTicker.Stop()
	for {
		var req *scpb.LeaseTaskRequest
		var err error
		select {
		case msg := <-msgs:
			req = msg.req
			err = msg.err
		case <-ctx.Done():
			// The receive goroutine stops without reporting an error once
			// the stream is done, so check for that here.
			err = ctx.Err()
		case <-livenessTicker.Chan():
			if s.clock.Since(lastCheckin) <= s.leaseDuration+s.leaseGracePeriod {
				continue
			}
			err := status.DeadlineExceededErrorf("lease was not renewed by executor and expired (last renewal: %s)", lastCheckin)
			log.CtxWarningf(ctx, "LeaseTask %q: %s", taskID, err)
			return err
		}
		if err == io.EOF {
			log.CtxWarningf(ctx, "LeaseTask %q got EOF: %s", taskID, err)
			break
		}
		if err != nil {
			log.CtxWarningf(ctx, "LeaseTask %q recv with err: %s", taskID, err)
			streamBroken = true
			break
		}
		if req.GetTaskId() == "" || taskID != "" && req.GetTaskId() != taskID {
			// We don't re-enqueue in this case which is a bummer but
			// makes the code significantly simpler. Also, don't do this!
			return status.InvalidArgumentError("TaskId must be set and the same value for all requests")
		}
		if req.GetExecutorId() != "" {
			executorID = req.GetExecutorId()
		}
		if taskID == "" {
			taskID = req.GetTaskId()
			ctx = log.EnrichContext(ctx, log.ExecutionIDKey, req.GetTaskId())
		}
		rsp := &scpb.LeaseTaskResponse{
			LeaseDurationSeconds: int64(s.leaseDuration.Seconds()),
		}
		if !claimed {
			log.CtxDebugf(ctx, "LeaseTask attempt (reconnect=%t) from executor %q", req.GetReconnectToken() != "", executorID)
			task, err := s.readTask(ctx, req.GetTaskId())
			if err != nil {
				if status.IsNotFoundError(err) {
					log.CtxInfof(ctx, "LeaseTask attempt failed: task does not exist")
				} else {
					log.CtxWarningf(ctx, "LeaseTask error reading task %s", err)
				}
				return err
			}
			if err := s.checkTaskAccess(ctx, task, executorID); err != nil {
				return err
			}
			var attemptNumber int64
			leaseID, attemptNumber, err = s.claimTask(ctx, taskID, req.GetReconnectToken(), req.GetSupportsReconnect())
			if err != nil {
				log.CtxDebugf(ctx, "LeaseTask claim attempt (reconnect=%t) failed: %s", req.GetReconnectToken() != "", err)
				return err
			}
			claimed = true

			log.CtxInfof(ctx, "LeaseTask task successfully claimed by executor %q", executorID)

			key = nodePoolKey{
				os:      task.metadata.GetOs(),
				arch:    task.metadata.GetArch(),
				pool:    task.metadata.GetPool(),
				groupID: task.metadata.GetExecutorGroupId(),
			}
			nodePool, ok := s.getPool(key)
			if ok {
				err := nodePool.RemoveUnclaimedTask(ctx, taskID)
				if err != nil {
					log.CtxWarningf(ctx, "Could not remove task from unclaimed list: %s", err)
				}
			}

			// If this is not a reconnect attempt, update the task with values
			// computed at lease time. Reconnect attempts are skipped because
			// the executor is already running the task (and also ignores the
			// task in the response), so an error here would needlessly fail the
			// lease.
			if req.GetReconnectToken() == "" {
				task.serializedTask, err = s.modifyTaskForLease(ctx, req.GetExecutorHostname(), req.GetSupportsExperimentFlags(), key, task.serializedTask, task.metadata.GetTaskGroupId(), attemptNumber)
				if err != nil {
					return status.WrapError(err, "modify task for lease")
				}
			}

			// Prometheus: observe queue wait time. Skip reconnects, since the
			// executor has been running the task since its first claim.
			if req.GetReconnectToken() == "" {
				ageInMillis := time.Since(task.queuedTimestamp).Milliseconds()
				queueWaitTimeMs.Observe(float64(ageInMillis))
			}
			rsp.SerializedTask = task.serializedTask
			rsp.LeaseId = leaseID
			// If both the client and server have lease reconnect enabled,
			// generate a reconnect token.
			if *leaseReconnectGracePeriod > 0 && req.GetSupportsReconnect() {
				t, err := random.RandomString(20)
				if err != nil {
					return err
				}
				reconnectToken = t
				rsp.ReconnectToken = leaseID
				rsp.SupportsReconnect = true
			}
		} else {
			if _, err := s.readTask(ctx, req.GetTaskId()); status.IsNotFoundError(err) {
				// No point re-enqueuing.
				claimed = false
				return status.NotFoundErrorf("task %q disappeared, possibly cancelled", req.GetTaskId())
			}
		}

		done := req.GetFinalize() || req.GetRelease() || req.GetReEnqueue()

		if req.GetFinalize() && claimed {
			// Finalize deletes the task (and implicitly releases the lease).
			// It implies that no further work will/can be attempted for this task.

			err := s.deleteClaimedTask(ctx, taskID, executorID, key)
			if err == nil {
				claimed = false
				log.CtxDebugf(ctx, "LeaseTask task %q successfully finalized by %q", taskID, executorID)
			} else {
				log.CtxWarningf(ctx, "Could not delete claimed task %q: %s", taskID, err)
			}
		} else if (req.GetRelease() || req.GetReEnqueue()) && claimed {
			// Release removes the claim on the task without deleting the task.
			// "release" was deprecated in favor of "reEnqueue" but remains
			// for backwards compatibility with older executors.

			err := s.unclaimTask(ctx, taskID, leaseID, "" /*reconnectToken*/)
			// a "permission denied" error means that the lease is already owned
			// by someone else.
			if err == nil || status.IsPermissionDeniedError(err) {
				claimed = false
				if err == nil {
					log.CtxInfof(ctx, "LeaseTask task %q successfully released by %q", taskID, executorID)
				} else {
					log.CtxInfof(ctx, "LeaseTask task %q is already claimed by another executor", taskID)
				}
			} else {
				log.CtxWarningf(ctx, "Could not release lease for task %q: %s", taskID, err)
			}
			if req.GetReEnqueue() {
				// This path relies on unclaimTask above to check the lease, so
				// it passes an empty expectedLeaseID to skip checking again.
				//
				// TODO: Keep the lease check here too, since the release above
				// can fail or another executor can claim the task before we
				// re-enqueue it.
				if err := s.reEnqueueTask(ctx, taskID, "" /*=expectedLeaseID*/, "" /*=reconnectToken*/, probesPerTask, req.GetReEnqueueReason().GetMessage()); err != nil {
					log.CtxErrorf(ctx, "LeaseTask %q tried to re-enqueue task requested by executor but failed with err: %s", taskID, err)
				}
			}
		}

		// If shutting down and the client supports lease reconnection, we can
		// return a shut down error early, rather than waiting until we're
		// hard-stopped. The client should retry the lease with the reconnect
		// token we sent earlier.
		if s.isShuttingDown() && reconnectToken != "" && claimed {
			return status.UnavailableError("server is shutting down")
		}

		// If the task was successfully claimed, record action-merging state.
		if claimed {
			if err := action_merger.RecordClaimedExecution(ctx, s.rdb, taskID, s.actionMergingLeaseTTL); err != nil {
				log.CtxWarningf(ctx, "could not record claimed pending execution %q: %s", taskID, err)
			}
		}

		rsp.ClosedCleanly = !claimed
		lastCheckin = s.clock.Now()
		if err := stream.Send(rsp); err != nil {
			streamBroken = true
			return err
		}
		if done {
			break
		}
	}

	return nil
}

// checkTaskAccessLogInterval bounds how often checkTaskAccess logs about a
// given task owner group.
const checkTaskAccessLogInterval = time.Minute

// perKeyLogLimiter allows one log line per key per interval.
type perKeyLogLimiter struct {
	clock    clockwork.Clock
	interval time.Duration

	mu sync.Mutex
	// Last time a log line was allowed, by key.
	last map[string]time.Time
}

func newPerKeyLogLimiter(clock clockwork.Clock, interval time.Duration) *perKeyLogLimiter {
	return &perKeyLogLimiter{
		clock:    clock,
		interval: interval,
		last:     make(map[string]time.Time),
	}
}

// allow reports whether a log line for the given key should be emitted now
// and, if so, records that it was.
func (l *perKeyLogLimiter) allow(key string) bool {
	now := l.clock.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	if t, ok := l.last[key]; ok && now.Sub(t) < l.interval {
		return false
	}
	l.last[key] = now
	return true
}

// peerAddress returns the network address of the RPC caller, for logging.
func peerAddress(ctx context.Context) string {
	if p, ok := peer.FromContext(ctx); ok {
		return p.Addr.String()
	}
	return "unknown"
}

// checkTaskAccess checks that an executor leasing or re-enqueueing a task
// presents the task owner's identity.
//
// Mismatches are always logged. A mismatch is only rejected if
// taskAccessCheck is enabled for the task owner's group.
func (s *SchedulerServer) checkTaskAccess(ctx context.Context, task *persistedTask, executorID string) error {
	taskGroupID := task.metadata.GetTaskGroupId()
	if taskGroupID == "" || taskGroupID == interfaces.AuthAnonymousUser {
		return nil
	}

	var mismatchErr error
	if user, err := s.env.GetAuthenticator().AuthenticatedUser(ctx); err != nil {
		mismatchErr = status.PermissionDeniedErrorf("request for task %q is not authenticated as the task owner (executors must send the task JWT with lease requests): %s", task.taskID, err)
	} else if user.GetGroupID() != taskGroupID {
		mismatchErr = status.PermissionDeniedErrorf("request for task %q is authenticated as group %q, which does not own the task", task.taskID, user.GetGroupID())
	} else {
		return nil
	}

	enforced := taskAccessCheck.Get(ctx, experiments.WithContext("group_id", taskGroupID))
	if s.checkTaskAccessLogLimiter.allow(taskGroupID) {
		if enforced {
			log.CtxWarningf(ctx, "Rejected request from executor %q for task owned by group %q: %s", executorID, taskGroupID, mismatchErr)
		} else {
			log.CtxWarningf(ctx, "Request from executor %q does not match task owner group %q (not enforced): %s", executorID, taskGroupID, mismatchErr)
		}
	}
	if enforced {
		return mismatchErr
	}
	return nil
}

// modifyTaskForLease applies lease-time mutations to the serialized task.
//
// This allows each execution attempt to get the latest values
// for things like experiments and token refreshes.
// This is important for tasks that are queued for a long time or are retried
// after some time, as values computed at initial enqueue can be stale.
func (s *SchedulerServer) modifyTaskForLease(ctx context.Context, executorHostname string, supportsExperimentFlags bool, poolKey nodePoolKey, task []byte, taskGroupID string, attemptNumber int64) ([]byte, error) {
	taskProto := &repb.ExecutionTask{}
	if err := proto.Unmarshal(task, taskProto); err != nil {
		// This should never happen. Alert and return a retryable error.
		alert.CtxUnexpectedEvent(ctx, "task_proto_unmarshal_error", "Failed to unmarshal execution task: %s", err)
		return nil, status.UnavailableErrorf("unmarshal ExecutionTask: %s", err)
	}
	taskProto.AttemptNumber = attemptNumber

	taskProto = s.modifyTaskForExperiments(ctx, executorHostname, supportsExperimentFlags, poolKey, taskProto)

	// Set the GitHub token if applicable.
	if err := ci_runner_util.SetTaskRepositoryToken(ctx, s.env, taskProto, taskGroupID); err != nil {
		log.CtxWarningf(ctx, "Failed to set repository token: %s", err)
		return nil, status.UnavailableErrorf("set git repository token for task: %s", err)
	}

	newTaskBytes, err := proto.Marshal(taskProto)
	if err != nil {
		// This should never happen. Alert and return a retryable error.
		alert.CtxUnexpectedEvent(ctx, "task_proto_marshal_error", "Failed to marshal execution task: %s", err)
		return nil, status.UnavailableErrorf("marshal ExecutionTask: %s", err)
	}

	return newTaskBytes, nil
}

func (s *SchedulerServer) modifyTaskForExperiments(ctx context.Context, executorHostname string, supportsExperimentFlags bool, poolKey nodePoolKey, taskProto *repb.ExecutionTask) *repb.ExecutionTask {
	fp := s.env.GetExperimentFlagProvider()
	if fp == nil {
		// TODO: remove this check so expflags work even when the experiment
		// flag provider is not set.
		return taskProto
	}

	selfHosted := false
	if is := s.env.GetClientIdentityService(); is != nil {
		identity, err := is.IdentityFromContext(ctx)
		// Client identity is only set on managed executors.
		selfHosted = err != nil || identity.Client != interfaces.ClientIdentityExecutor
	}

	expOptions := []any{
		experiments.WithContext("executor_hostname", executorHostname),
		experiments.WithContext("self_hosted", selfHosted),
		experiments.WithContext("workflow_name", getWorkflowName(taskProto)),
		experiments.WithContext("os", poolKey.os),
		experiments.WithContext("arch", poolKey.arch),
		experiments.WithContext("pool", poolKey.pool),
		// NOTE: The requested isolation type is empty when the task uses the
		// executor's default. This is mostly only reliable for targeting
		// isolation_type == "firecracker" currently, and only on BB cloud where
		// we don't have firecracker configured as the default.
		//
		// TODO: the executor should send the effective isolation type here
		// so that we can target on that instead. Might need to deprecate/remove
		// forced_network_isolation_type first though, since it complicates
		// the logic.
		experiments.WithContext("requested_isolation_type", platform.FindEffectiveValue(taskProto, platform.WorkloadIsolationPropertyName)),
	}

	// We need the bazel RequestMetadata to make experiment decisions. The Lease
	// RPC doesn't get this metadata, because the executor doesn't get it until
	// the lease returns. Instead of piping it all the way through, override it
	// with the value in the task.
	ctx = bazel_request.OverrideRequestMetadata(ctx, taskProto.GetRequestMetadata())

	if taskProto.GetPlatformOverrides() == nil {
		taskProto.PlatformOverrides = &repb.Platform{}
	}

	// TODO(bduffany): migrate this to use execution_experiments instead
	if shouldUpgrade := fp.Boolean(ctx, "upgrade-fc-guest-kernel", false, expOptions...); shouldUpgrade {
		taskProto.Experiments = append(taskProto.Experiments, "upgrade-fc-guest-kernel")
	}

	if supportsExperimentFlags {
		taskProto.ExperimentFlags = execution_experiments.All(ctx, expOptions...)
	}

	return taskProto
}

func getWorkflowName(task *repb.ExecutionTask) string {
	if !platform.IsCIRunnerCommand(task.GetCommand()) {
		return ""
	}
	for _, arg := range task.GetCommand().GetArguments() {
		if strings.HasPrefix(arg, "--action_name=") {
			sections := strings.Split(arg, "--action_name=")
			if len(sections) != 2 {
				log.Warningf("unexpected action_name argument %s", arg)
				continue
			}
			return sections[1]
		}
	}
	return ""
}

type enqueueTaskReservationOpts struct {
	numReplicas int
	maxAttempts int
	// This option determines whether tasks should be scheduled only on executors connected to this scheduler.
	// If false, this scheduler will make RPCs to other schedulers to have them enqueue tasks on their connected
	// executors.
	scheduleOnConnectedExecutors bool
}

func (s *SchedulerServer) enqueueTaskReservations(ctx context.Context, enqueueRequest *scpb.EnqueueTaskReservationRequest, task *repb.ExecutionTask, opts enqueueTaskReservationOpts) error {
	ctx = log.EnrichContext(ctx, log.ExecutionIDKey, enqueueRequest.GetTaskId())

	groupID := enqueueRequest.GetSchedulingMetadata().GetExecutorGroupId()
	os := enqueueRequest.GetSchedulingMetadata().GetOs()
	arch := enqueueRequest.GetSchedulingMetadata().GetArch()
	pool := enqueueRequest.GetSchedulingMetadata().GetPool()
	hostnamePattern := enqueueRequest.GetSchedulingMetadata().GetHostnamePattern()
	routingConfig := enqueueRequest.GetSchedulingMetadata().GetRoutingConfig()
	isolationType := enqueueRequest.GetSchedulingMetadata().GetRequestedIsolationType()

	key := nodePoolKey{os: os, arch: arch, pool: pool, groupID: groupID}

	log.CtxDebugf(ctx, "Enqueueing task reservations, pool_key=%+v", key)

	nodeBalancer := s.getOrCreatePool(key)
	nodeCount, err := nodeBalancer.NodeCount(ctx, enqueueRequest.GetTaskSize(), isolationType)
	if err != nil {
		return err
	}

	// We only want to add the unclaimed task once on the "master" scheduler.
	// scheduleOnConnectedExecutors implies that we are enqueuing task reservations on behalf of another scheduler.
	if !opts.scheduleOnConnectedExecutors {
		err = nodeBalancer.AddUnclaimedTask(ctx, enqueueRequest.GetTaskId())
		if err != nil {
			log.CtxWarningf(ctx, "Could not add task to unclaimed task list: %s", err)
		}
	}

	probeCount := min(opts.numReplicas, nodeCount)
	scheduledOnPreferredNode := false

	startTime := time.Now()
	var successfulReservations []string
	defer func() {
		log.CtxDebugf(ctx, "Enqueue task reservations took %s. Reservations: [%s]",
			time.Since(startTime), strings.Join(successfulReservations, ", "))
	}()

	cmd := task.GetCommand()
	remoteInstanceName := task.GetExecuteRequest().GetInstanceName()

	// Note: preferredNode may be nil if the executor ID isn't specified or if
	// the executor is no longer connected.
	preferredNode := nodeBalancer.FindConnectedExecutorByID(enqueueRequest.GetExecutorId())
	if preferredNode != nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			break
		}
		enqueueStart := time.Now()
		enqueued, _ := s.enqueue(ctx, preferredNode, enqueueRequest, opts)
		if enqueued {
			scheduledOnPreferredNode = true
			successfulReservations = append(successfulReservations, successfulReservation(preferredNode, enqueueStart))
		}
	}

	attempts := 0
	// The candidate nodes that have not been probed yet, in ranked order. The
	// first preferredCount of them are preferred for this task; the count
	// goes negative once all the preferred nodes have been taken.
	var rankedNodes []interfaces.ExecutionNode
	preferredCount := 0

	nonPreferredDelay := getNonPreferredSchedulingDelay(platform.GetProto(task.GetAction(), cmd))
	delayable := enqueueRequest.GetDelay() == nil
	for len(successfulReservations) < probeCount {
		// If the queue of ranked, candidate nodes is empty, refresh them.
		// This is necessary to handle the fact that the set of available nodes
		// may change between iterations of this loop.
		if len(rankedNodes) == 0 {
			allNodes := nodeBalancer.GetNodes(opts.scheduleOnConnectedExecutors)
			if len(allNodes) == 0 {
				return status.UnavailableErrorf("No registered executors in pool %q with os %q with arch %q.", pool, os, arch)
			}
			candidateNodes := nodesThatFit(allNodes, enqueueRequest.GetTaskSize())
			if len(candidateNodes) == 0 {
				return errTaskSizeTooLarge(pool, os, arch, enqueueRequest.GetTaskSize())
			}
			// NOTE: if adding more filtering here, also update the filtering in
			// sampleUnclaimedTasks, to ensure that executors not matching the
			// filters cannot steal this task.
			candidateNodes = filterToIsolationType(candidateNodes, isolationType)
			if len(candidateNodes) == 0 {
				return errIsolationTypeUnsupported(pool, os, arch, isolationType)
			}
			var debugExecutorID string
			debugExecutorID, candidateNodes = filterToDebugExecutorID(candidateNodes, task)
			if len(candidateNodes) == 0 {
				return status.WrapError(error_util.RequestedExecutorNotFoundError(), fmt.Sprintf("enqueue on debug-executor-id %s", debugExecutorID))
			}
			candidateNodes = filterToHostnamePattern(ctx, candidateNodes, hostnamePattern)
			if len(candidateNodes) == 0 {
				log.CtxWarningf(ctx, "No executors found matching hostname pattern %q in pool %q with os %q with arch %q", hostnamePattern, pool, os, arch)
				return status.UnavailableErrorf("no executors found matching hostname pattern")
			}
			candidateNodes = filterToRoutingConfig(ctx, candidateNodes, routingConfig)
			if len(candidateNodes) == 0 {
				log.CtxWarningf(ctx, "No executors found matching routing config %q in pool %q with os %q with arch %q", routingConfig, pool, os, arch)
				return status.UnavailableErrorf("no executors found matching routing config")
			}
			candidateNodes = filterToDebugExecutorLabels(ctx, candidateNodes, task)
			rankedNodes, preferredCount = s.taskRouter.RankNodes(ctx, task.GetAction(), cmd, remoteInstanceName, toNodeInterfaces(candidateNodes))
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			// continue with for loop
		}

		node := rankedNodes[0].(*executionNode)
		rankedNodes = rankedNodes[1:]
		isPreferred := preferredCount > 0
		preferredCount--
		attempts++
		if opts.maxAttempts > 0 && attempts > opts.maxAttempts {
			return status.ResourceExhaustedErrorf("could not enqueue task reservation to executor")
		}
		if attempts > maxAttemptedEnqueueCount {
			log.CtxWarningf(ctx, "Attempted to send probe %d times for task %q with pool key %+v. This should not happen.", attempts, enqueueRequest.GetTaskId(), key)
		}

		// Set the executor ID in case the node is owned by another scheduler, so
		// that the scheduler can prefer this node for the probe.
		enqueueRequest.ExecutorId = node.GetExecutorId()
		enqueueStart := time.Now()
		if delayable && scheduledOnPreferredNode && !isPreferred && nonPreferredDelay > 0*time.Second {
			enqueueRequest.Delay = durationpb.New(nonPreferredDelay)
		} else if delayable {
			enqueueRequest.Delay = nil
		}
		enqueued, rpcErr := s.enqueue(ctx, node, enqueueRequest, opts)
		if rpcErr != nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(schedulerEnqueueTaskReservationFailureSleep):
			}
		}
		if enqueued {
			if isPreferred {
				scheduledOnPreferredNode = true
			}
			successfulReservations = append(successfulReservations, successfulReservation(node, enqueueStart))
		}
	}
	return nil
}

// Returns the delay that should be applied to executions scheduled on
// non-preferred execution nodes.
func getNonPreferredSchedulingDelay(plat *repb.Platform) time.Duration {
	delayProperty := platform.FindValue(plat, platform.RunnerRecyclingMaxWaitPropertyName)
	if delayProperty == "" {
		return defaultSchedulingDelay
	}
	d, err := time.ParseDuration(delayProperty)
	if err != nil {
		log.Warningf("Could not parse platform property %q as duration: %s", platform.RunnerRecyclingMaxWaitPropertyName, err)
		return defaultSchedulingDelay
	}
	if d < 0*time.Second {
		// It would be a huge performance win if this worked. Unfortunately we
		// haven't figured out how to implement it yet :-(
		return defaultSchedulingDelay
	}
	if d > *maxSchedulingDelay {
		return *maxSchedulingDelay
	}
	return d
}

func successfulReservation(node *executionNode, enqueueStart time.Time) string {
	return fmt.Sprintf("%s [%s]", node.String(), time.Since(enqueueStart).String())
}

// Attempts to enqueue the provided task reservation, returning a boolean
// indicating whether the enqueue was successful or not, and the RPC error
// returned by the remote executor, if any.
func (s *SchedulerServer) enqueue(ctx context.Context, node *executionNode, request *scpb.EnqueueTaskReservationRequest, opts enqueueTaskReservationOpts) (bool, error) {
	if opts.scheduleOnConnectedExecutors {
		return enqueueOnConnectedExecutor(ctx, node, request)
	} else {
		return s.enqueueOnRemoteExecutor(ctx, node, request)
	}
}

func enqueueOnConnectedExecutor(ctx context.Context, node *executionNode, request *scpb.EnqueueTaskReservationRequest) (bool, error) {
	if node.handle == nil {
		log.CtxErrorf(ctx, "nil handle for a local executor %q", node.GetExecutorId())
		return false, nil
	}
	err := node.handle.EnqueueTaskReservation(ctx, request, true /*=waitForResponse*/)
	if err != nil {
		log.CtxInfof(ctx, "Failed to enqueue task on connected executor: %s", err)
	}
	return err == nil, nil
}

// schedulerClientForNode returns a client for the app that the node's work
// stream is connected to.
func (s *SchedulerServer) schedulerClientForNode(node *executionNode) (*schedulerClient, error) {
	if node.schedulerHostPort == "" {
		return nil, status.FailedPreconditionErrorf("node %q has no scheduler host:port set", node.GetExecutorId())
	}
	return s.schedulerClientCache.get(node.schedulerHostPort)
}

func (s *SchedulerServer) enqueueOnRemoteExecutor(ctx context.Context, node *executionNode, request *scpb.EnqueueTaskReservationRequest) (bool, error) {
	schedulerClient, err := s.schedulerClientForNode(node)
	if err != nil {
		log.CtxWarningf(ctx, "Could not get SchedulerClient for node %q: %s", node.GetExecutorId(), err)
		return false, nil
	}
	rpcCtx, cancel := context.WithTimeout(ctx, schedulerEnqueueTaskReservationTimeout)
	defer cancel()
	_, err = schedulerClient.EnqueueTaskReservation(rpcCtx, request)
	if err != nil {
		log.CtxWarningf(ctx, "EnqueueTaskReservation via scheduler target %q failed: %s", node.schedulerHostPort, err)
		return false, err
	}
	return true, nil
}

// cancelOnRemoteExecutor asks the app that the executor is connected to to
// cancel the task reservation. This is best-effort: older apps return
// Unimplemented during rollouts.
func (s *SchedulerServer) cancelOnRemoteExecutor(ctx context.Context, node *executionNode, taskID string) {
	schedulerClient, err := s.schedulerClientForNode(node)
	if err != nil {
		log.CtxDebugf(ctx, "Could not get SchedulerClient for node %q: %s", node.GetExecutorId(), err)
		return
	}
	rpcCtx, cancel := context.WithTimeout(ctx, schedulerEnqueueTaskReservationTimeout)
	defer cancel()
	_, err = schedulerClient.CancelTaskReservation(rpcCtx, &scpb.CancelTaskReservationRequest{
		TaskId:     taskID,
		ExecutorId: node.GetExecutorId(),
	})
	if err != nil {
		log.CtxDebugf(ctx, "CancelTaskReservation via scheduler target %q failed: %s", node.schedulerHostPort, err)
	}
}

// reservationJWT returns the JWT that is sent with the reservation which is
// used during task execution.
//
// The (already-verified) base JWT is taken from the context. If
// remote_execution.sign_reservation_jwts_with_es256 is enabled the JWT is
// resigned using ES256 so that the executors can verify using a public key.
func (s *SchedulerServer) reservationJWT(ctx context.Context, metadata *scpb.SchedulingMetadata) string {
	jwt := s.env.GetAuthenticator().TrustedJWTFromAuthContext(ctx)
	if jwt == "" {
		return jwt
	}
	selfHosted := metadata.GetExecutorGroupId() != s.GetSharedExecutorPoolGroupID()
	if !signReservationJWTsWithES256.Get(ctx, experiments.WithContext("self_hosted", selfHosted)) {
		return jwt
	}
	es256JWT, err := s.reservationJWTResigner.Resign(ctx, jwt)
	if err != nil {
		// Executors still accept the HS256 JWT, so don't fail the task.
		alert.CtxUnexpectedEvent(ctx, "reservation_jwt_es256_signing_failed", "Error signing reservation JWT with ES256: %s", err)
		return jwt
	}
	return es256JWT
}

func (s *SchedulerServer) ScheduleTask(ctx context.Context, req *scpb.ScheduleTaskRequest) (*scpb.ScheduleTaskResponse, error) {
	if req.GetTaskId() == "" {
		return nil, status.FailedPreconditionError("A task_id is required")
	}
	if req.Metadata == nil {
		return nil, status.FailedPreconditionError("Scheduling metadata is required")
	}
	if req.Metadata.TaskSize == nil {
		return nil, status.FailedPreconditionError("A task_size is required")
	}
	if len(req.GetSerializedTask()) == 0 {
		return nil, status.FailedPreconditionError("Serialized task is required")
	}
	taskID := req.GetTaskId()
	metadata := req.GetMetadata()
	jwt := s.reservationJWT(ctx, metadata)
	if err := s.insertTask(ctx, taskID, metadata, req.GetSerializedTask(), jwt); err != nil {
		return nil, err
	}
	enqueueRequest := &scpb.EnqueueTaskReservationRequest{
		TaskId:             taskID,
		TaskSize:           req.GetMetadata().GetTaskSize(),
		SchedulingMetadata: metadata,
		Jwt:                jwt,
	}

	opts := enqueueTaskReservationOpts{
		numReplicas:                  probesPerTask,
		scheduleOnConnectedExecutors: false,
	}
	task := &repb.ExecutionTask{}
	if err := proto.Unmarshal(req.GetSerializedTask(), task); err != nil {
		return nil, status.InternalErrorf("failed to unmarshal ExecutionTask: %s", err)
	}
	if platform.IsCIRunnerCommand(task.GetCommand()) {
		emitRemoteRunnerMetric(ctx, task, metadata, "initial")
	}
	if err := s.enqueueTaskReservations(ctx, enqueueRequest, task, opts); err != nil {
		deletionContext, deletionCancel := background.ExtendContextForFinalization(ctx, 5*time.Second)
		defer deletionCancel()
		if _, err := s.deleteTask(deletionContext, taskID); err != nil {
			log.CtxWarningf(deletionContext, "Failed to delete task %q after scheduling failure: %s", taskID, err)
		}
		return nil, err
	}
	return &scpb.ScheduleTaskResponse{}, nil
}

func (s *SchedulerServer) CancelTask(ctx context.Context, taskID string) (bool, *espb.ExecutionAuxiliaryMetadata, error) {
	// Read what to record for the task in the same round trip that deletes
	// it.
	key := s.redisKeyForTask(taskID)
	pipe := s.rdb.TxPipeline()
	fields := pipe.HMGet(ctx, key, redisTaskMetadataField, redisTaskAttempCountField)
	deleted := pipe.Del(ctx, key)
	if _, err := pipe.Exec(ctx); err != nil {
		return false, nil, err
	}
	if deleted.Val() != 1 {
		return false, nil, nil
	}
	task, err := parseCancelledTask(taskID, fields.Val())
	if err != nil {
		// The task is deleted either way; there is just less to record.
		log.CtxWarningf(ctx, "Could not read cancelled task %q: %s", taskID, err)
		return true, nil, nil
	}
	return true, task.failureAuxMetadata(), nil
}

// parseCancelledTask parses the metadata and attempt count fields of a task
// hash, which is all that CancelTask reads.
func parseCancelledTask(taskID string, vals []any) (*persistedTask, error) {
	if len(vals) != 2 {
		return nil, status.InternalErrorf("unexpected number of values: %d", len(vals))
	}
	metadataString, ok := vals[0].(string)
	if !ok {
		return nil, status.InternalErrorf("unexpected type %T for metadata", vals[0])
	}
	metadata := &scpb.SchedulingMetadata{}
	if err := proto.Unmarshal([]byte(metadataString), metadata); err != nil {
		return nil, status.InternalErrorf("could not deserialize metadata proto: %s", err)
	}
	attemptCountStr, ok := vals[1].(string)
	if !ok {
		return nil, status.InternalErrorf("unexpected type %T for attempt count", vals[1])
	}
	attemptCount, err := strconv.ParseInt(attemptCountStr, 10, 64)
	if err != nil {
		return nil, status.InternalErrorf("could not parse attempt count %q: %s", attemptCountStr, err)
	}
	return &persistedTask{taskID: taskID, metadata: metadata, attemptCount: attemptCount}, nil
}

func (s *SchedulerServer) ExistsTask(ctx context.Context, taskID string) (bool, error) {
	key := s.redisKeyForTask(taskID)
	n, err := s.rdb.Exists(ctx, key).Result()
	return n == 1, err
}

func (s *SchedulerServer) AuthorizeTaskWrites(ctx context.Context, taskID string) error {
	// Without a scheduler record the task's lease can't be renewed either, so
	// an executor has no valid publish for it.
	b, err := s.rdb.HGet(ctx, s.redisKeyForTask(taskID), redisTaskMetadataField).Bytes()
	if err == redis.Nil {
		return status.NotFoundErrorf("task %q not found", taskID)
	} else if err != nil {
		return status.InternalErrorf("read task metadata: %s", err)
	}
	md := &scpb.SchedulingMetadata{}
	if err := proto.Unmarshal(b, md); err != nil {
		return status.InternalErrorf("unmarshal task metadata: %s", err)
	}
	taskGroupID := md.GetTaskGroupId()
	if taskGroupID == "" || taskGroupID == interfaces.AuthAnonymousUser {
		// Anonymous tasks have no task JWT, so executors can only identify
		// themselves with client identity. Without it (e.g. on-prem), there
		// is no credential to check.
		cis := s.env.GetClientIdentityService()
		if cis == nil {
			return nil
		}
		identity, err := cis.IdentityFromContext(ctx)
		if err != nil || identity.Client != interfaces.ClientIdentityExecutor {
			return status.PermissionDeniedErrorf("only executors may act on anonymous task %q", taskID)
		}
		return nil
	}
	user, err := s.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil || user.GetGroupID() != taskGroupID {
		return status.PermissionDeniedErrorf("caller may not act on task %q", taskID)
	}
	return nil
}

func (s *SchedulerServer) TaskExists(ctx context.Context, req *scpb.TaskExistsRequest) (*scpb.TaskExistsResponse, error) {
	exists, err := s.ExistsTask(ctx, req.GetTaskId())
	if err != nil {
		return nil, err
	}
	return &scpb.TaskExistsResponse{
		Exists: exists,
	}, nil
}

// WatchTaskLiveness returns a channel that the scheduler closes if it loses
// the task, meaning that the task no longer exists in Redis and so no executor
// will run it again. The scheduler watches the task until ctx is done. With
// liveness checks disabled, it never closes the channel.
//
// The execution server waits for an execution's final update with no deadline
// of its own, and some clients, including Bazel, set none either. So when the
// scheduler deletes a task and then fails to publish its final update (for
// example because of a Redis error), those clients wait forever unless
// something else ends the wait.
//
// In rare cases (e.g. stalled lease renewals, or apps with different views of
// the Redis ring) the scheduler may report a task lost while an executor is
// still running it (see checkTaskLivenessOnce).
func (s *SchedulerServer) WatchTaskLiveness(ctx context.Context, taskID string) <-chan struct{} {
	if *taskLivenessCheckInterval <= 0 {
		return nil
	}
	s.livenessMu.Lock()
	defer s.livenessMu.Unlock()
	w, ok := s.livenessWatches[taskID]
	if !ok {
		w = &taskLivenessWatch{lost: make(chan struct{})}
		s.livenessWatches[taskID] = w
	}
	w.watchers++
	context.AfterFunc(ctx, func() {
		s.livenessMu.Lock()
		defer s.livenessMu.Unlock()
		w.watchers--
		if w.watchers == 0 && s.livenessWatches[taskID] == w {
			delete(s.livenessWatches, taskID)
		}
	})
	return w.lost
}

// checkTaskLiveness periodically checks the tasks that clients are watching.
func (s *SchedulerServer) checkTaskLiveness(ctx context.Context) {
	ticker := s.clock.NewTicker(*taskLivenessCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.Chan():
		}
		s.checkTaskLivenessOnce(ctx)
	}
}

// checkTaskLivenessOnce checks whether the watched tasks still exist, using a
// single pipeline for all active watchers, and closes the channel of each task
// that has been missing for the lease duration plus grace period. By then, any
// executor running the task has most likely failed a lease renewal and stopped,
// and the client has received any final update the scheduler published right
// after deleting the task. In rare cases (e.g. stalled lease renewals, or apps
// with different views of the Redis ring) the scheduler may report a task lost
// early, and the client retries.
func (s *SchedulerServer) checkTaskLivenessOnce(ctx context.Context) {
	type check struct {
		taskID string
		watch  *taskLivenessWatch
		exists *redis.IntCmd
	}
	ctx, cancel := context.WithTimeout(ctx, taskLivenessCheckTimeout)
	defer cancel()
	pipe := s.rdb.Pipeline()
	s.livenessMu.Lock()
	checks := make([]check, 0, len(s.livenessWatches))
	for taskID, w := range s.livenessWatches {
		checks = append(checks, check{taskID, w, pipe.Exists(ctx, s.redisKeyForTask(taskID))})
	}
	s.livenessMu.Unlock()
	if len(checks) == 0 {
		return
	}
	// Exec returns the first failed command's error, but with a Redis ring,
	// healthy shards still answer their commands, so look at each command's
	// own result below.
	_, _ = pipe.Exec(ctx)
	now := s.clock.Now()

	s.livenessMu.Lock()
	defer s.livenessMu.Unlock()
	for _, c := range checks {
		if s.livenessWatches[c.taskID] != c.watch {
			// All of the task's watchers finished while the scheduler was running
			// this check.
			continue
		}
		n, err := c.exists.Result()
		if err != nil || n == 1 {
			// Restart the count if the task exists or the check failed (for
			// example because a shard did not answer in time), so that the
			// scheduler reports a task lost only if every check over the whole
			// period found it missing.
			c.watch.missingSince = time.Time{}
			continue
		}
		if c.watch.missingSince.IsZero() {
			c.watch.missingSince = now
		}
		if now.Sub(c.watch.missingSince) < s.leaseDuration+s.leaseGracePeriod {
			continue
		}
		metrics.RemoteExecutionLostTasks.Inc()
		log.CtxWarningf(ctx, "Ending waits for task %q, which has been missing from Redis for %s", c.taskID, now.Sub(c.watch.missingSince))
		close(c.watch.lost)
		delete(s.livenessWatches, c.taskID)
	}
}

func (s *SchedulerServer) EnqueueTaskReservation(ctx context.Context, req *scpb.EnqueueTaskReservationRequest) (*scpb.EnqueueTaskReservationResponse, error) {
	if identityService := s.env.GetClientIdentityService(); identityService != nil {
		identity, err := identityService.IdentityFromContext(ctx)
		if err != nil || identity == nil || identity.Client != interfaces.ClientIdentityApp {
			return nil, status.PermissionDeniedError("app client identity required")
		}
	}
	return s.enqueueTaskReservation(ctx, req)
}

func (s *SchedulerServer) CancelTaskReservation(ctx context.Context, req *scpb.CancelTaskReservationRequest) (*scpb.CancelTaskReservationResponse, error) {
	if identityService := s.env.GetClientIdentityService(); identityService != nil {
		identity, err := identityService.IdentityFromContext(ctx)
		if err != nil || identity == nil || identity.Client != interfaces.ClientIdentityApp {
			return nil, status.PermissionDeniedError("app client identity required")
		}
	}
	return s.cancelTaskReservation(ctx, req)
}

func (s *SchedulerServer) cancelTaskReservation(ctx context.Context, req *scpb.CancelTaskReservationRequest) (*scpb.CancelTaskReservationResponse, error) {
	s.cancelOnConnectedExecutor(ctx, req.GetExecutorId(), req.GetTaskId())
	return &scpb.CancelTaskReservationResponse{}, nil
}

// cancelOnConnectedExecutor sends a proactive cancellation to the executor if
// it is connected to this app. It returns whether the executor was found.
func (s *SchedulerServer) cancelOnConnectedExecutor(ctx context.Context, executorID, taskID string) bool {
	s.mu.RLock()
	pools := make([]*nodePool, 0, len(s.pools))
	for _, pool := range s.pools {
		pools = append(pools, pool)
	}
	s.mu.RUnlock()

	for _, pool := range pools {
		if node := pool.FindConnectedExecutorByID(executorID); node != nil && node.handle != nil {
			node.handle.sendProactiveCancellation(ctx, taskID)
			return true
		}
	}
	return false
}

func (s *SchedulerServer) enqueueTaskReservation(ctx context.Context, req *scpb.EnqueueTaskReservationRequest) (*scpb.EnqueueTaskReservationResponse, error) {
	opts := enqueueTaskReservationOpts{
		numReplicas:                  1,
		maxAttempts:                  10,
		scheduleOnConnectedExecutors: true,
	}
	if err := s.enqueueTaskReservations(ctx, req, nil /*=serializedTask*/, opts); err != nil {
		return nil, err
	}
	return &scpb.EnqueueTaskReservationResponse{}, nil
}

// taskCanBeRetried returns whether the task has retries enabled and hasn't
// used up its attempts. It returns false if the task can't be read.
func (s *SchedulerServer) taskCanBeRetried(ctx context.Context, taskID string) bool {
	scheduledTask, err := s.readTask(ctx, taskID)
	if err != nil {
		return false
	}
	if scheduledTask.attemptCount >= maxTaskAttemptCount {
		return false
	}
	task := &repb.ExecutionTask{}
	if err := proto.Unmarshal(scheduledTask.serializedTask, task); err != nil {
		return false
	}
	return platform.Retryable(task)
}

// reEnqueueTaskReservation sends a replacement reservation without releasing
// the task's claim or applying execution retry limits.
func (s *SchedulerServer) reEnqueueTaskReservation(ctx context.Context, taskID string) error {
	scheduledTask, err := s.readTask(ctx, taskID)
	if err != nil {
		if status.IsNotFoundError(err) {
			return nil
		}
		return err
	}
	task := &repb.ExecutionTask{}
	if err := proto.Unmarshal(scheduledTask.serializedTask, task); err != nil {
		return status.InternalErrorf("deserialize task: %s", err)
	}
	req := &scpb.EnqueueTaskReservationRequest{
		TaskId:             taskID,
		TaskSize:           scheduledTask.metadata.GetTaskSize(),
		SchedulingMetadata: scheduledTask.metadata,
		Jwt:                scheduledTask.jwt,
		Delay:              durationpb.New(max(time.Until(scheduledTask.reconnectPeriodEnd), 0)),
	}
	err = s.enqueueTaskReservations(ctx, req, task, enqueueTaskReservationOpts{
		numReplicas: 1,
	})
	if status.IsUnavailableError(err) {
		if markErr := s.env.GetRemoteExecutionService().MarkExecutionFailed(ctx, taskID, err, scheduledTask.failureAuxMetadata()); markErr != nil {
			log.CtxWarningf(ctx, "Could not mark execution failed for task %q: %s", taskID, markErr)
		}
	}
	return err
}

// reEnqueueTask releases a task's claim and schedules reservations for another
// attempt. If retries are disabled or the attempt limit is reached, it deletes
// the task and marks the execution failed instead.
//
// expectedLeaseID guards against cleanup from an old lease affecting a task
// re-claimed under a new lease. When nonempty, releasing a claim or deleting
// the task requires its stored lease ID, if present, to match expectedLeaseID.
// The stored ID remains after a claim is released.
// An empty expectedLeaseID skips this check; it does not assert that the task
// is unclaimed. LeaseTask currently passes an empty ID after attempting to
// release a claim for an executor's retry request.
//
// A nonempty reconnectToken reserves the task for its previous executor during
// the reconnect grace period. Reconnection continues the same execution attempt,
// so it is allowed even if retries are disabled or the attempt limit is reached.
func (s *SchedulerServer) reEnqueueTask(ctx context.Context, taskID, expectedLeaseID, reconnectToken string, numReplicas int, reason string) error {
	if taskID == "" {
		return status.FailedPreconditionError("A task_id is required")
	}
	scheduledTask, err := s.readTask(ctx, taskID)
	if err != nil {
		return err
	}

	// Re-establishing a lease after a scheduler disconnect is not an execution
	// retry. Tasks with retries disabled should survive scheduler
	// rollouts so that the executor which is already running the task can
	// reconnect. A successful reconnect does not increment the attempt count.
	isLeaseReconnect := reconnectToken != ""
	if !isLeaseReconnect && scheduledTask.attemptCount >= maxTaskAttemptCount {
		if err := s.deleteTaskForLease(ctx, taskID, expectedLeaseID); err != nil {
			return err
		}
		msg := fmt.Sprintf("Task %q already attempted %d times.", taskID, scheduledTask.attemptCount)
		if reason != "" {
			msg += " Last failure: " + reason
		}
		if err := s.env.GetRemoteExecutionService().MarkExecutionFailed(ctx, taskID, status.InternalError(msg), scheduledTask.failureAuxMetadata()); err != nil {
			log.CtxWarningf(ctx, "Could not mark execution failed for task %q: %s", taskID, err)
		}
		return status.ResourceExhaustedError(msg)
	}

	task := &repb.ExecutionTask{}
	if err := proto.Unmarshal(scheduledTask.serializedTask, task); err != nil {
		return status.InternalErrorf("failed to unmarshal ExecutionTask: %s", err)
	}
	retryable := platform.Retryable(task)
	if !isLeaseReconnect && !retryable {
		if err := s.deleteTaskForLease(ctx, taskID, expectedLeaseID); err != nil {
			return err
		}
		log.CtxInfof(ctx, "Task %q does not have retries enabled. Not re-enqueuing.", taskID)
		if err := s.env.GetRemoteExecutionService().MarkExecutionFailed(ctx, taskID, status.InternalError(reason), scheduledTask.failureAuxMetadata()); err != nil {
			log.CtxWarningf(ctx, "Could not mark execution failed for task %q: %s", taskID, err)
		}
		return nil
	}

	if err := s.unclaimTask(ctx, taskID, expectedLeaseID, reconnectToken); err != nil {
		// A "permission denied" error means the task is already claimed
		// by a different leaseholder so we shouldn't touch it. A "not found"
		// error means the task was finalized or cancelled since we read it,
		// so there is nothing left to re-enqueue, and enqueueing anyway could
		// fail an execution that already finished.
		if status.IsPermissionDeniedError(err) || status.IsNotFoundError(err) {
			return err
		}
		log.CtxDebugf(ctx, "Failed to unclaim task: %s", err)
		// Proceed despite error - it's fine if it's already unclaimed.
	}
	if isLeaseReconnect && !retryable {
		// Allow the current executor to reconnect, but don't offer the task to
		// another executor. The client is responsible for starting a new attempt
		// when execution retries are disabled.
		log.CtxDebugf(ctx, "Task %q is waiting for its executor to reconnect; not re-enqueueing because retries are disabled", taskID)
		return nil
	}
	log.CtxDebugf(ctx, "Re-enqueueing task")

	// No lease keeps the action-merging state alive while the task waits to be
	// claimed again, so give it the lifetime of a queued task.
	if err := action_merger.RecordRequeuedExecution(ctx, s.rdb, taskID); err != nil {
		log.CtxWarningf(ctx, "could not record re-queued pending execution %q: %s", taskID, err)
	}

	if platform.IsCIRunnerCommand(task.GetCommand()) {
		emitRemoteRunnerMetric(ctx, task, scheduledTask.metadata, "retry")
	}

	delay := time.Duration(0)
	if reconnectToken != "" {
		delay = *leaseReconnectGracePeriod
	}
	enqueueRequest := &scpb.EnqueueTaskReservationRequest{
		TaskId:             taskID,
		TaskSize:           scheduledTask.metadata.GetTaskSize(),
		SchedulingMetadata: scheduledTask.metadata,
		Delay:              durationpb.New(delay),
		Jwt:                scheduledTask.jwt,
	}
	opts := enqueueTaskReservationOpts{
		numReplicas:                  numReplicas,
		scheduleOnConnectedExecutors: false,
	}
	if err := s.enqueueTaskReservations(ctx, enqueueRequest, task, opts); err != nil {
		// Unavailable indicates that it's impossible to schedule the task (no executors in pool).
		if status.IsUnavailableError(err) {
			if markErr := s.env.GetRemoteExecutionService().MarkExecutionFailed(ctx, taskID, err, scheduledTask.failureAuxMetadata()); markErr != nil {
				log.CtxWarningf(ctx, "Could not mark execution failed for task %q: %s", taskID, markErr)
			}
		}
		return err
	}
	log.CtxDebugf(ctx, "ReEnqueueTask succeeded for task %q", taskID)
	return nil
}

func emitRemoteRunnerMetric(ctx context.Context, task *repb.ExecutionTask, md *scpb.SchedulingMetadata, stage string) {
	opLabel := ""
	switch task.GetRequestMetadata().GetActionMnemonic() {
	case "BuildBuddyWorkflowRun":
		opLabel = metrics.WorkflowLabel
	case "RemoteBazelRun":
		opLabel = metrics.RemoteBazelLabel
	default:
		log.CtxWarningf(ctx, "Unknown action mnemonic when emitting remote runner metric: %s", task.GetRequestMetadata().GetActionMnemonic())
		return
	}

	os := md.GetOs()
	switch os {
	case "":
		os = platform.LinuxOperatingSystemName
	case platform.LinuxOperatingSystemName, platform.DarwinOperatingSystemName, platform.WindowsOperatingSystemName:
	default:
		os = "unknown"
	}

	arch := md.GetArch()
	switch arch {
	case "":
		arch = platform.AMD64ArchitectureName
	case platform.AMD64ArchitectureName, platform.ARM64ArchitectureName:
	default:
		arch = "unknown"
	}

	plat := platform.GetProto(task.GetAction(), task.GetCommand())
	selfHosted := platform.FindValue(plat, platform.UseSelfHostedExecutorsPropertyName)
	switch selfHosted {
	case "":
		selfHosted = "false"
	case "true", "false":
	default:
		selfHosted = "unknown"
	}

	metrics.RemoteRunnerRequests.With(prometheus.Labels{
		metrics.GroupID:    md.GetTaskGroupId(),
		metrics.OpLabel:    opLabel,
		metrics.Stage:      stage,
		metrics.OS:         os,
		metrics.Arch:       arch,
		metrics.SelfHosted: selfHosted,
	}).Inc()
}

func (s *SchedulerServer) ReEnqueueTask(ctx context.Context, req *scpb.ReEnqueueTaskRequest) (*scpb.ReEnqueueTaskResponse, error) {
	if req.GetLeaseId() == "" {
		log.CtxWarning(ctx, "Rejected re-enqueue with no lease id")
		return nil, status.FailedPreconditionError("lease id is required")
	}
	ctx = log.EnrichContext(ctx, log.ExecutionIDKey, req.GetTaskId())
	task, err := s.readTask(ctx, req.GetTaskId())
	if err != nil {
		log.CtxWarningf(ctx, "ReEnqueueTask failed to read task %q: %s", req.GetTaskId(), err)
		return nil, err
	}
	if err := s.checkTaskAccess(ctx, task, peerAddress(ctx)); err != nil {
		return nil, err
	}
	reconnectToken := ""
	if err := s.reEnqueueTask(ctx, req.GetTaskId(), req.GetLeaseId(), reconnectToken, probesPerTask, req.GetReason()); err != nil {
		log.CtxErrorf(ctx, "ReEnqueueTask failed for task %q: %s", req.GetTaskId(), err)
		return nil, err
	}
	return &scpb.ReEnqueueTaskResponse{}, nil
}

func (s *SchedulerServer) getRegisteredExecutionNodesFromRedis(ctx context.Context, groupID string) ([]*scpb.RegisteredExecutionNode, error) {
	user, err := s.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		return nil, err
	}
	poolSetKey := s.redisKeyForExecutorPools(groupID)
	poolKeys, err := s.rdb.SMembers(ctx, poolSetKey).Result()
	if err != nil {
		return nil, err
	}
	var registeredNodes []*scpb.RegisteredExecutionNode
	for _, k := range poolKeys {
		executors, err := s.rdb.HGetAll(ctx, k).Result()
		if err != nil {
			return nil, err
		}
		for _, data := range executors {
			registeredNode := &scpb.RegisteredExecutionNode{}
			if err := proto.Unmarshal([]byte(data), registeredNode); err != nil {
				return nil, err
			}

			err := perms.AuthorizeRead(user, registeredNode.GetAcl())
			if err != nil {
				continue
			}
			registeredNodes = append(registeredNodes, registeredNode)
		}
	}
	return registeredNodes, nil
}

// upgradePrompt returns a Prompt carrying the latest public release if any of
// the given executors meets one of the configured upgrade triggers (see the
// --remote_execution.upgrade_prompt_* flags), and nil otherwise. The urgency
// reflects the most-outdated executor in the list.
func (s *SchedulerServer) upgradePrompt(executors []*scpb.Executor, message string) *uppb.Prompt {
	versions := make([]string, 0, len(executors))
	for _, e := range executors {
		versions = append(versions, e.GetNode().GetVersion())
	}
	return s.detector.Detect(versions, message)
}

// getExecutors returns the executors registered for the requested group that
// the authenticated user may read, sorted by host and then executor ID. It
// also returns the group ID the executors are registered under, which is
// empty if executor auth is disabled.
func (s *SchedulerServer) getExecutors(ctx context.Context, groupID string) ([]*scpb.Executor, string, error) {
	if groupID == "" {
		return nil, "", status.InvalidArgumentError("group not specified")
	}

	// If executor auth is not enabled, executors do not belong to any group.
	if !s.requireExecutorAuthorization {
		groupID = ""
	}

	registeredNodes, err := s.getRegisteredExecutionNodesFromRedis(ctx, groupID)
	if err != nil {
		return nil, "", err
	}

	u, err := s.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		return nil, "", err
	}
	g, err := s.env.GetUserDB().GetGroupByID(ctx, u.GetGroupID())
	if err != nil {
		return nil, "", err
	}

	executors := make([]*scpb.Executor, len(registeredNodes))
	for i, regNode := range registeredNodes {
		node := regNode.GetRegistration()
		isDarwinExecutor := strings.EqualFold(node.OsFamily, platform.DarwinOperatingSystemName)
		isWindowsExecutor := strings.EqualFold(node.OsFamily, platform.WindowsOperatingSystemName)
		executors[i] = &scpb.Executor{
			Node: node,
			IsDefault: !s.requireExecutorAuthorization ||
				groupID == *sharedExecutorPoolGroupID ||
				(s.enableUserOwnedExecutors &&
					(g.UseGroupOwnedExecutors ||
						(s.forceUserOwnedDarwinExecutors && isDarwinExecutor) ||
						(s.forceUserOwnedWindowsExecutors && isWindowsExecutor))),
			LastCheckInTime: regNode.GetLastPingTime(),
		}
	}
	slices.SortFunc(executors, func(a, b *scpb.Executor) int {
		if c := strings.Compare(a.GetNode().GetHost(), b.GetNode().GetHost()); c != 0 {
			return c
		}
		return strings.Compare(a.GetNode().GetExecutorId(), b.GetNode().GetExecutorId())
	})
	return executors, groupID, nil
}

func (s *SchedulerServer) GetExecutor(ctx context.Context, req *scpb.GetExecutorRequest) (*scpb.GetExecutorResponse, error) {
	executorID := req.GetSelector().GetExecutorId()
	if executorID == "" {
		return nil, status.InvalidArgumentError("executor_id not specified")
	}
	executors, _, err := s.getExecutors(ctx, req.GetRequestContext().GetGroupId())
	if err != nil {
		return nil, err
	}
	for _, e := range executors {
		if e.GetNode().GetExecutorId() == executorID {
			return &scpb.GetExecutorResponse{
				Executor:      e,
				UpgradePrompt: s.upgradePrompt([]*scpb.Executor{e}, singularUpgradePromptMessage),
			}, nil
		}
	}
	return nil, status.NotFoundErrorf("executor %q not found", executorID)
}

func (s *SchedulerServer) GetExecutionNodes(ctx context.Context, req *scpb.GetExecutionNodesRequest) (*scpb.GetExecutionNodesResponse, error) {
	executors, groupID, err := s.getExecutors(ctx, req.GetRequestContext().GetGroupId())
	if err != nil {
		return nil, err
	}

	userOwnedExecutorsEnabled := s.enableUserOwnedExecutors
	// Don't report user owned executors as being enabled for the shared executor group ID (i.e. the BuildBuddy group)
	if userOwnedExecutorsEnabled && groupID == *sharedExecutorPoolGroupID {
		userOwnedExecutorsEnabled = false
	}

	return &scpb.GetExecutionNodesResponse{
		Executor:                    executors,
		UserOwnedExecutorsSupported: userOwnedExecutorsEnabled,
		UpgradePrompt:               s.upgradePrompt(executors, pluralUpgradePromptMessage),
	}, nil
}

func errTaskSizeTooLarge(pool, os, arch string, size *scpb.TaskSize) error {
	return status.UnavailableErrorf(
		"no registered executors in pool %q with os %q with arch %q can fit a task with %s",
		pool, os, arch, tasksize.String(size))
}

func errIsolationTypeUnsupported(pool, os, arch, isolationType string) error {
	return status.UnavailableErrorf(
		"no registered executors in pool %q with os %q with arch %q support workload isolation type %q",
		pool, os, arch, isolationType)
}
