// Package execution_server implements the Remote Execution API's Execution
// gRPC service. It dispatches Execute requests to executors via the
// scheduler, receives progress updates from executors over PublishOperation,
// fans those updates out to WaitExecution clients via Redis pub/sub, and
// records execution metadata to Redis, the primary DB, and Clickhouse.
package execution_server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/backends/pubsub"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/experiments"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/gcplink"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/action_merger"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/oom"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/operation"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/tasksize"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/ci_runner_env"
	"github.com/buildbuddy-io/buildbuddy/proto/capability"
	"github.com/buildbuddy-io/buildbuddy/proto/invocation_status"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/olapdbconfig"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/action_cache_server"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/cachetools"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/capabilities_server"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/chunking"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/tables"
	"github.com/buildbuddy-io/buildbuddy/server/usage/sku"
	"github.com/buildbuddy-io/buildbuddy/server/util/alert"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/background"
	"github.com/buildbuddy-io/buildbuddy/server/util/bazel_request"
	"github.com/buildbuddy-io/buildbuddy/server/util/claims"
	"github.com/buildbuddy-io/buildbuddy/server/util/clientip"
	"github.com/buildbuddy-io/buildbuddy/server/util/db"
	"github.com/buildbuddy-io/buildbuddy/server/util/expflag"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/perms"
	"github.com/buildbuddy-io/buildbuddy/server/util/platform"
	"github.com/buildbuddy-io/buildbuddy/server/util/prefix"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/quota"
	"github.com/buildbuddy-io/buildbuddy/server/util/rexec"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/tracing"
	"github.com/buildbuddy-io/buildbuddy/server/util/usageutil"
	"github.com/go-redis/redis/v8"
	"github.com/jonboulle/clockwork"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/time/rate"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	executil "github.com/buildbuddy-io/buildbuddy/enterprise/server/util/execution"
	bespb "github.com/buildbuddy-io/buildbuddy/proto/build_event_stream"
	espb "github.com/buildbuddy-io/buildbuddy/proto/execution_stats"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	scpb "github.com/buildbuddy-io/buildbuddy/proto/scheduler"
	sipb "github.com/buildbuddy-io/buildbuddy/proto/stored_invocation"
	remote_execution_config "github.com/buildbuddy-io/buildbuddy/server/remote_execution/config"
	gcodes "google.golang.org/grpc/codes"
	gstatus "google.golang.org/grpc/status"
)

const (
	updateExecutionTimeout             = 15 * time.Second
	deletePendingExecutionExtraTimeout = 10 * time.Second

	// When an action finishes, schedule the corresponding pubsub channel to
	// be discarded after this time. There may be multiple waiters for a single
	// action so we cannot discard the channel immediately.
	completedPubSubChanExpiration = 15 * time.Minute
)

var (
	enableRedisAvailabilityMonitoring = flag.Bool("remote_execution.enable_redis_availability_monitoring", false, "If enabled, the execution server will detect if Redis has lost state and will ask Bazel to retry executions.")

	writeExecutionProgressStateToRedis = flag.Bool("remote_execution.write_execution_progress_state_to_redis", false, "If enabled, write initial execution metadata and progress updates (stage changes) to redis. This state is cleared when the execution is complete.", flag.Internal)
	writeExecutionsToPrimaryDB         = flag.Bool("remote_execution.write_executions_to_primary_db", true, "If enabled, write executions and invocation-execution links to the primary DB.", flag.Internal)
	chunkingEnabled                    = flag.Bool("remote_execution.chunking_enabled", false, "If true, executors upload outputs and download inputs using content-defined chunks.")

	maxRunnerCPU         = expflag.Float64("remote_execution.runner.max_cpu", 0, "Maximum CPU that can be requested by a runner, in vCPUs. Must be non-negative. Zero disables the limit.")
	maxRunnerMemoryBytes = expflag.Int64("remote_execution.runner.max_memory_bytes", 0, "Maximum memory that can be requested by a runner, in bytes. Must be non-negative. Zero disables the limit.")

	enableWorkflowsQuota = expflag.Bool("remote_execution.enable_workflows_quota", false, "If true, enforce workflow quotas (such as snapshot saves) even if quota management is globally disabled.")

	usedInputsSalt = expflag.String("remote_execution.used_inputs_salt", "", "Salt included in the action cache keys for used inputs masks. Change this value to stop executors from using masks stored under the old salt.", flag.Internal)

	teeInstanceNamePrefix = flag.String("remote_execution.tee_instance_name_prefix", "", "Instance name prefix used to identify tee'ed actions", flag.Internal)
)

func fillExecutionFromActionMetadata(md *repb.ExecutedActionMetadata, execution *tables.Execution) {
	// IOStats
	execution.FileDownloadCount = md.GetIoStats().GetFileDownloadCount()
	execution.FileDownloadSizeBytes = md.GetIoStats().GetFileDownloadSizeBytes()
	execution.FileDownloadDurationUsec = md.GetIoStats().GetFileDownloadDurationUsec()
	execution.FileUploadCount = md.GetIoStats().GetFileUploadCount()
	execution.FileUploadSizeBytes = md.GetIoStats().GetFileUploadSizeBytes()
	execution.FileUploadDurationUsec = md.GetIoStats().GetFileUploadDurationUsec()
	// Task sizing
	execution.EstimatedMilliCPU = md.GetEstimatedTaskSize().GetEstimatedMilliCpu()
	execution.EstimatedMemoryBytes = md.GetEstimatedTaskSize().GetEstimatedMemoryBytes()
	execution.PeakMemoryBytes = md.GetUsageStats().GetPeakMemoryBytes()
	execution.CPUNanos = md.GetUsageStats().GetCpuNanos()
	// ExecutedActionMetadata
	execution.Worker = md.GetWorker()
	execution.QueuedTimestampUsec = md.GetQueuedTimestamp().AsTime().UnixMicro()
	execution.WorkerStartTimestampUsec = md.GetWorkerStartTimestamp().AsTime().UnixMicro()
	execution.WorkerCompletedTimestampUsec = md.GetWorkerCompletedTimestamp().AsTime().UnixMicro()
	execution.InputFetchStartTimestampUsec = md.GetInputFetchStartTimestamp().AsTime().UnixMicro()
	execution.InputFetchCompletedTimestampUsec = md.GetInputFetchCompletedTimestamp().AsTime().UnixMicro()
	execution.ExecutionStartTimestampUsec = md.GetExecutionStartTimestamp().AsTime().UnixMicro()
	execution.ExecutionCompletedTimestampUsec = md.GetExecutionCompletedTimestamp().AsTime().UnixMicro()
	execution.OutputUploadStartTimestampUsec = md.GetOutputUploadStartTimestamp().AsTime().UnixMicro()
	execution.OutputUploadCompletedTimestampUsec = md.GetOutputUploadCompletedTimestamp().AsTime().UnixMicro()
}

func (s *ExecutionServer) fillExecutionFromSchedulingMetadata(md *scpb.SchedulingMetadata, execution *repb.StoredExecution) {
	execution.PreviousMeasuredMemoryBytes = md.GetMeasuredTaskSize().GetEstimatedMemoryBytes()
	execution.PreviousMeasuredMilliCpu = md.GetMeasuredTaskSize().GetEstimatedMilliCpu()
	execution.PreviousMeasuredFreeDiskBytes = md.GetMeasuredTaskSize().GetEstimatedFreeDiskBytes()
	execution.PredictedMemoryBytes = md.GetPredictedTaskSize().GetEstimatedMemoryBytes()
	execution.PredictedMilliCpu = md.GetPredictedTaskSize().GetEstimatedMilliCpu()
	execution.PredictedFreeDiskBytes = md.GetPredictedTaskSize().GetEstimatedFreeDiskBytes()
	execution.SelfHosted = md.GetExecutorGroupId() != s.env.GetSchedulerService().GetSharedExecutorPoolGroupID()
	execution.EffectivePool = md.GetPool()
}

func generateCommandSnippet(command *repb.Command) string {
	const targetLength = 200
	snippetBits := make([]string, 0)
	for i, argument := range command.GetArguments() {
		arg := argument
		if i == 0 {
			dir, file := filepath.Split(arg)
			arg = filepath.Join(filepath.Base(dir), file)
		}
		snippetBits = append(snippetBits, arg)
	}
	snippet := strings.Join(snippetBits, " ")
	if len(snippet) > targetLength {
		snippet = snippet[:targetLength-3] + "..."
	}
	return snippet
}

func primaryOutputPath(cmd *repb.Command) string {
	if cmd == nil {
		return ""
	}
	for _, path := range cmd.GetOutputPaths() {
		if path != "" {
			return path
		}
	}
	for _, path := range cmd.GetOutputFiles() {
		if path != "" {
			return path
		}
	}
	for _, path := range cmd.GetOutputDirectories() {
		if path != "" {
			return path
		}
	}
	return ""
}

func usedInputsResourceName(ctx context.Context, outputPath, instanceName string, digestFunction repb.DigestFunction_Value) (*digest.ACResourceName, error) {
	key, err := digest.Compute(strings.NewReader("used_inputs/"+usedInputsSalt.Get(ctx)+"/"+outputPath), digestFunction)
	if err != nil {
		return nil, err
	}
	return digest.NewACResourceName(key, instanceName, digestFunction), nil
}

func redisKeyForTaskStatusStream(taskID string) string {
	return fmt.Sprintf("taskStatusStream/%s", taskID)
}

func redisKeyForMonitoredTaskStatusStream(taskID string) string {
	// We choose taskID as the hash input for Redis sharding so that both the PubSub streams and task information for
	// a single task is placed on the same shard.
	return fmt.Sprintf("taskStatusStream/{%s}", taskID)
}

type ExecutionServer struct {
	env                               environment.Env
	cache                             interfaces.Cache
	rdb                               redis.UniversalClient
	streamPubSub                      *pubsub.StreamPubSub
	enableRedisAvailabilityMonitoring bool
	writeExecutionsToPrimaryDB        bool
	authenticator                     interfaces.Authenticator
	dbHandle                          interfaces.DBHandle
	executionCollector                interfaces.ExecutionCollector
	invocationDB                      interfaces.InvocationDB
	taskSizer                         interfaces.TaskSizer
	actionCacheClient                 repb.ActionCacheClient
	clock                             clockwork.Clock

	mu          sync.Mutex
	teeLimiters map[string]*rate.Limiter
}

func Register(env *real_environment.RealEnv) error {
	if !remote_execution_config.RemoteExecutionEnabled() {
		return nil
	}
	// Make sure capabilities server reflect that we're running
	// remote execution.
	executionServer, err := NewExecutionServer(env)
	if err != nil {
		return status.FailedPreconditionErrorf("Error initializing ExecutionServer: %s", err)
	}
	env.SetRemoteExecutionService(executionServer)
	return nil
}

func NewExecutionServer(env environment.Env) (*ExecutionServer, error) {
	cache := env.GetCache()
	if cache == nil {
		return nil, fmt.Errorf("A cache is required to enable the RemoteExecutionServer")
	}
	if env.GetRemoteExecutionRedisClient() == nil || env.GetRemoteExecutionRedisPubSubClient() == nil {
		return nil, status.FailedPreconditionErrorf("Redis is required for remote execution")
	}
	authenticator := env.GetAuthenticator()
	if authenticator == nil {
		return nil, status.FailedPreconditionErrorf("An authenticator is required for remote execution")
	}
	writeExecutionsToPrimaryDB := *writeExecutionsToPrimaryDB
	dbHandle := env.GetDBHandle()
	if dbHandle == nil && writeExecutionsToPrimaryDB {
		return nil, status.FailedPreconditionErrorf("A database is required for remote execution")
	}
	executionCollector := env.GetExecutionCollector()
	if executionCollector == nil {
		return nil, status.FailedPreconditionErrorf("An execution collector is required for remote execution")
	}
	invocationDB := env.GetInvocationDB()
	if invocationDB == nil {
		return nil, status.FailedPreconditionErrorf("An invocation DB is required for remote execution")
	}
	taskSizer := env.GetTaskSizer()
	if taskSizer == nil {
		return nil, status.FailedPreconditionErrorf("A task sizer is required for remote execution")
	}
	actionCacheClient := env.GetActionCacheClient()
	if actionCacheClient == nil {
		return nil, status.FailedPreconditionErrorf("An action cache client is required for remote execution")
	}
	return &ExecutionServer{
		env:                               env,
		cache:                             cache,
		rdb:                               env.GetRemoteExecutionRedisClient(),
		streamPubSub:                      pubsub.NewStreamPubSub(env.GetRemoteExecutionRedisPubSubClient()),
		enableRedisAvailabilityMonitoring: remote_execution_config.RemoteExecutionEnabled() && *enableRedisAvailabilityMonitoring,
		writeExecutionsToPrimaryDB:        writeExecutionsToPrimaryDB,
		authenticator:                     authenticator,
		dbHandle:                          dbHandle,
		executionCollector:                executionCollector,
		invocationDB:                      invocationDB,
		taskSizer:                         taskSizer,
		actionCacheClient:                 actionCacheClient,
		clock:                             env.GetClock(),
	}, nil
}

func (s *ExecutionServer) RedisAvailabilityMonitoringEnabled() bool {
	return s.enableRedisAvailabilityMonitoring
}

func (s *ExecutionServer) pubSubChannelForExecutionID(executionID string) *pubsub.Channel {
	if s.enableRedisAvailabilityMonitoring {
		return s.streamPubSub.MonitoredChannel(redisKeyForMonitoredTaskStatusStream(executionID))
	}
	return s.streamPubSub.UnmonitoredChannel(redisKeyForTaskStatusStream(executionID))
}

func (s *ExecutionServer) insertExecution(ctx context.Context, executionID, invocationID string, command *repb.Command, stage repb.ExecutionStage_Value, requestedPool string) error {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	execution := &tables.Execution{
		ExecutionID:    executionID,
		InvocationID:   invocationID,
		Stage:          int64(stage),
		CommandSnippet: generateCommandSnippet(command),
	}

	var permissions *perms.UserGroupPerm
	if u, err := s.authenticator.AuthenticatedUser(ctx); err == nil && u.GetGroupID() != "" {
		permissions = perms.DefaultPermissions(u)
	}

	if permissions == nil && s.authenticator.AnonymousUsageEnabled(ctx) {
		permissions = perms.AnonymousUserPermissions()
	} else if permissions == nil {
		return status.PermissionDeniedErrorf("Anonymous access disabled, permission denied.")
	}

	execution.UserID = permissions.UserID
	execution.GroupID = permissions.GroupID
	execution.Perms = execution.Perms | permissions.Perms

	if *writeExecutionProgressStateToRedis {
		now := time.Now()
		execution.Model.CreatedAtUsec = now.UnixMicro()
		execution.Model.UpdatedAtUsec = now.UnixMicro()
		executionProto := executil.TableExecToProto(execution, nil /*=invocationLink*/)
		// Store some basic metadata in the initial proto so we can show a nicer
		// UI while the execution is in progress.
		rmd := bazel_request.GetRequestMetadata(ctx)
		executionProto.TargetLabel = rmd.GetTargetId()
		executionProto.ActionMnemonic = rmd.GetActionMnemonic()
		executionProto.ConfigurationId = rmd.GetConfigurationId()
		executionProto.OutputPath = primaryOutputPath(command)
		executionProto.RequestedPool = requestedPool
		executionProto.ClientIp = clientip.Get(ctx)
		if err := s.executionCollector.UpdateInProgressExecution(ctx, executionProto); err != nil {
			log.CtxErrorf(ctx, "Failed to write execution update to redis: %s", err)
		}
	}

	if s.writeExecutionsToPrimaryDB {
		return s.dbHandle.NewQuery(ctx, "execution_server_create_execution").Create(execution)
	}

	return nil
}

func (s *ExecutionServer) insertInvocationLink(ctx context.Context, executionID, invocationID string, linkType sipb.StoredInvocationLink_Type) error {
	// Don't insert invocation links for empty invocation IDs, which can happen
	// when performing an execution using build tools that don't send
	// an invocation ID in RequestMetadata.
	if invocationID == "" {
		return nil
	}

	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	// Add the invocation links to Redis. MySQL insertion sometimes can take a
	// longer time to finish and the insertion can be finished after the
	// execution is complete.
	redisErr := s.insertInvocationLinkInRedis(ctx, executionID, invocationID, linkType)
	if redisErr != nil {
		log.CtxWarningf(ctx, "Failed to add invocation link (invocation_id: %q, link_type: %d) in redis: %v", invocationID, linkType, redisErr)
	}

	if !s.writeExecutionsToPrimaryDB {
		return nil
	}

	link := &tables.InvocationExecution{
		InvocationID: invocationID,
		ExecutionID:  executionID,
		Type:         int8(linkType),
	}
	err := s.dbHandle.NewQuery(ctx, "execution_server_create_invocation_link").Create(link)
	// This probably means there were duplicate actions in a single invocation
	// that were merged. Not an error.
	if err != nil && s.dbHandle.IsDuplicateKeyError(err) {
		log.CtxWarningf(ctx, "Duplicate execution link while inserting execution %q invocation ID %q link type %s", executionID, invocationID, linkType)
		return nil
	}
	return err
}

func (s *ExecutionServer) insertInvocationLinkInRedis(ctx context.Context, executionID, invocationID string, linkType sipb.StoredInvocationLink_Type) error {
	link := &sipb.StoredInvocationLink{
		InvocationId: invocationID,
		ExecutionId:  executionID,
		Type:         linkType,
	}
	// Only store the invocation => execution link if we're also writing
	// execution progress state to redis, since these links are only used to
	// list the in-progress state by invocation ID.
	storeInvocationExecutionLink := *writeExecutionProgressStateToRedis
	return s.executionCollector.AddExecutionInvocationLink(ctx, link, storeInvocationExecutionLink)
}

func trimStatus(statusMessage string) string {
	if len(statusMessage) > 255 {
		return statusMessage[:252] + "..."
	}
	return statusMessage
}

func (s *ExecutionServer) applySnapshotSaveQuota(ctx context.Context, cmd *repb.Command, overrides *repb.Platform) {
	qm := s.env.GetQuotaManager()
	if qm == nil {
		return
	}
	force := platform.IsCIRunnerCommand(cmd) && enableWorkflowsQuota.Get(ctx)
	if err := qm.Allow(ctx, quota.GetSKUKey(sku.RemoteExecutionExecuteLocalSnapshotSavedBytes), 0, force); err != nil {
		platform.SetValue(overrides, platform.SkipLocalSnapshotSavePropertyName, "true")
	}
	if err := qm.Allow(ctx, quota.GetSKUKey(sku.RemoteExecutionExecuteRemoteSnapshotSavedBytes), 0, force); err != nil {
		platform.SetValue(overrides, platform.SkipRemoteSnapshotSavePropertyName, "true")
	}
}

func (s *ExecutionServer) recordSnapshotSaveQuota(ctx context.Context, cmd *repb.Command, fcStats *espb.FirecrackerPostExecStats) {
	qm := s.env.GetQuotaManager()
	if qm == nil || fcStats.GetSnapshotSavedBytes() <= 0 {
		return
	}
	force := platform.IsCIRunnerCommand(cmd) && enableWorkflowsQuota.Get(ctx)
	bytesWritten := fcStats.GetSnapshotSavedBytes()
	var namespaces []string
	if fcStats.GetSnapshotSavedLocally() {
		namespaces = append(namespaces, quota.GetSKUKey(sku.RemoteExecutionExecuteLocalSnapshotSavedBytes))
	}
	if fcStats.GetSnapshotSavedRemotely() {
		namespaces = append(namespaces, quota.GetSKUKey(sku.RemoteExecutionExecuteRemoteSnapshotSavedBytes))
	}
	for _, ns := range namespaces {
		withinQuota, err := qm.RecordUsage(ctx, ns, bytesWritten, force)
		if err != nil {
			log.CtxWarningf(ctx, "Failed to record snapshot usage for %q: %s", ns, err)
		} else if !withinQuota {
			log.CtxInfof(ctx, "Snapshot save quota %q exhausted", ns)
		}
	}
}

// updateExecutionPostCompletion adds a StoredExecution to the collector with
// just the post completion stats. This relies on the collector merging this
// data with the existing execution data when flushing to Clickhouse.
func (s *ExecutionServer) updateExecutionPostCompletion(ctx context.Context, executionID string, stats *espb.PostCompletionStats) error {
	fcStats := stats.GetFirecrackerPostExecStats()
	execution := &repb.StoredExecution{
		ExecutionId: executionID, // necessary for the collector's merging.
		// Stage must be COMPLETED, otherwise mergeExecutionUpdates drops this
		// event as "execution progress appears to restart" after the first
		// COMPLETED.
		Stage:                   int64(repb.ExecutionStage_COMPLETED),
		UpdatedAtUsec:           time.Now().UnixMicro(),
		PauseDurationUsec:       stats.GetPauseDurationUsec(),
		SnapshotSavedLocally:    fcStats.GetSnapshotSavedLocally(),
		SnapshotSavedRemotely:   fcStats.GetSnapshotSavedRemotely(),
		SnapshotIsDiff:          fcStats.GetSnapshotIsDiff(),
		SnapshotSavedBytes:      fcStats.GetSnapshotSavedBytes(),
		BuildrootDiskUsageBytes: stats.GetBuildrootDiskUsageBytes(),
	}
	return s.executionCollector.UpdateInProgressExecution(ctx, execution)
}

func (s *ExecutionServer) updateExecution(
	ctx context.Context,
	executionID string,
	stage repb.ExecutionStage_Value,
	executeResponse *repb.ExecuteResponse,
	auxMeta *espb.ExecutionAuxiliaryMetadata,
	properties *platform.Properties,
	action *repb.Action,
	cmd *repb.Command,
) error {
	ctx, cancel := background.ExtendContextForFinalization(ctx, updateExecutionTimeout)
	defer cancel()
	execution := &tables.Execution{
		ExecutionID: executionID,
		Stage:       int64(stage),
	}

	if executeResponse != nil {
		execution.StatusCode = executeResponse.GetStatus().GetCode()
		execution.StatusMessage = trimStatus(executeResponse.GetStatus().GetMessage())
		execution.ExitCode = executeResponse.GetResult().GetExitCode()
		if details := executeResponse.GetStatus().GetDetails(); len(details) > 0 {
			serializedDetails, err := proto.Marshal(details[0])
			if err == nil {
				execution.SerializedStatusDetails = serializedDetails
			} else {
				log.CtxErrorf(ctx, "Error marshalling status details: %s", err.Error())
			}
		}
		execution.CachedResult = executeResponse.GetCachedResult()
		execution.DoNotCache = executeResponse.GetResult().GetExecutionMetadata().GetDoNotCache()

		// Update stats if the operation has been completed.
		if stage == repb.ExecutionStage_COMPLETED {
			md := executeResponse.GetResult().GetExecutionMetadata()
			fillExecutionFromActionMetadata(md, execution)
		}
	}

	// If the operation completed, write the data to Redis where we buffer it
	// before flushing to Clickhouse. Updates aren't recommended in Clickhouse,
	// which is why we store it in Redis before all execution data has been collected.
	if *writeExecutionProgressStateToRedis || stage == repb.ExecutionStage_COMPLETED {
		execution.Model.UpdatedAtUsec = time.Now().UnixMicro()
		executionProto := executil.TableExecToProto(execution, nil /*=invocationLink*/)

		// Set metadata that isn't stored earlier and is sent with the COMPLETED
		// event, that we want to flush to Clickhouse.
		if stage == repb.ExecutionStage_COMPLETED {
			md := executeResponse.GetResult().GetExecutionMetadata()
			rmd := bazel_request.GetRequestMetadata(ctx)
			executionProto.TargetLabel = rmd.GetTargetId()
			executionProto.ActionMnemonic = rmd.GetActionMnemonic()
			executionProto.ConfigurationId = rmd.GetConfigurationId()
			if value, ok := rexec.LookupEnv(cmd.GetEnvironmentVariables(), "TEST_SIZE"); ok {
				if testSize, ok := bespb.TestSize_value[strings.ToUpper(value)]; ok && testSize != int32(bespb.TestSize_UNKNOWN) {
					executionProto.TestSize = strings.ToLower(bespb.TestSize(testSize).String())
				}
			}
			if value, ok := rexec.LookupEnv(cmd.GetEnvironmentVariables(), "TEST_SHARD_INDEX"); ok {
				if shardIndex, err := strconv.ParseUint(value, 10, 32); err == nil {
					executionProto.TestShardIndex = uint32(shardIndex)
				}
			}
			if value, ok := rexec.LookupEnv(cmd.GetEnvironmentVariables(), "TEST_TOTAL_SHARDS"); ok {
				if totalShards, err := strconv.ParseUint(value, 10, 32); err == nil {
					executionProto.TestTotalShards = uint32(totalShards)
				}
			}
			executionProto.DiskBytesRead = md.GetUsageStats().GetCgroupIoStats().GetRbytes()
			executionProto.DiskBytesWritten = md.GetUsageStats().GetCgroupIoStats().GetWbytes()
			executionProto.DiskWriteOperations = md.GetUsageStats().GetCgroupIoStats().GetWios()
			executionProto.DiskReadOperations = md.GetUsageStats().GetCgroupIoStats().GetRios()
			executionProto.NetworkBytesSent = md.GetUsageStats().GetNetworkStats().GetBytesSent()
			executionProto.NetworkBytesReceived = md.GetUsageStats().GetNetworkStats().GetBytesReceived()
			executionProto.NetworkPacketsSent = md.GetUsageStats().GetNetworkStats().GetPacketsSent()
			executionProto.NetworkPacketsReceived = md.GetUsageStats().GetNetworkStats().GetPacketsReceived()
			executionProto.CpuPressureSomeStallUsec = md.GetUsageStats().GetCpuPressure().GetSome().GetTotal()
			executionProto.CpuPressureFullStallUsec = md.GetUsageStats().GetCpuPressure().GetFull().GetTotal()
			executionProto.MemoryPressureSomeStallUsec = md.GetUsageStats().GetMemoryPressure().GetSome().GetTotal()
			executionProto.MemoryPressureFullStallUsec = md.GetUsageStats().GetMemoryPressure().GetFull().GetTotal()
			executionProto.IoPressureSomeStallUsec = md.GetUsageStats().GetIoPressure().GetSome().GetTotal()
			executionProto.IoPressureFullStallUsec = md.GetUsageStats().GetIoPressure().GetFull().GetTotal()

			executionProto.ExecutorHostname = auxMeta.GetExecutorHostname()
			executionProto.AttemptNumber = auxMeta.GetAttemptNumber()
			executionProto.Experiments = auxMeta.GetExperiments()
			executionProto.ExperimentVariants = experiments.ProtoToVariantMap(auxMeta.GetExperimentFlags())

			executionProto.EffectiveIsolationType = auxMeta.GetIsolationType()
			executionProto.RunnerId = auxMeta.GetRunnerMetadata().GetRunnerId()
			executionProto.RunnerTaskNumber = auxMeta.GetRunnerMetadata().GetTaskNumber()
			executionProto.PlatformHash = auxMeta.GetRunnerMetadata().GetPlatformHash()
			executionProto.PersistentWorkerKey = auxMeta.GetRunnerMetadata().GetPersistentWorkerKey()

			executionProto.EffectiveTimeoutUsec = auxMeta.GetTimeout().AsDuration().Microseconds()
			executionProto.RequestedTimeoutUsec = action.GetTimeout().AsDuration().Microseconds()

			if vmMetrics := auxMeta.GetVmMetrics(); vmMetrics != nil {
				executionProto.VmDockerdWaitDurationUsec = vmMetrics.GetDockerdWaitDurationUsec()
				executionProto.VmDnsWaitDurationUsec = vmMetrics.GetVmDnsWaitDurationUsec()
				executionProto.VmExecInitDurationUsec = vmMetrics.GetVmExecInitDurationUsec()
				executionProto.VmExecDialDurationUsec = vmMetrics.GetVmExecDialDurationUsec()
				executionProto.GuestKernelImageHash = vmMetrics.GetGuestKernelImageHash()
			}

			if properties != nil {
				executionProto.RequestedIsolationType, _ = platform.CoerceContainerType(properties.WorkloadIsolationType)
				executionProto.RequestedComputeUnits = properties.EstimatedComputeUnits
				executionProto.RequestedMemoryBytes = properties.EstimatedMemoryBytes
				executionProto.RequestedMilliCpu = properties.EstimatedMilliCPU
				executionProto.RequestedFreeDiskBytes = properties.EstimatedFreeDiskBytes
				executionProto.RequestedPool = properties.Pool
				executionProto.RecycleRunner = properties.RecycleRunner
				executionProto.Os = properties.OS
				executionProto.Arch = properties.Arch
			}

			executionProto.EstimatedFreeDiskBytes = md.GetEstimatedTaskSize().GetEstimatedFreeDiskBytes()
			if schedulingMeta := auxMeta.GetSchedulingMetadata(); schedulingMeta != nil {
				s.fillExecutionFromSchedulingMetadata(schedulingMeta, executionProto)
			} else if auxMeta != nil {
				// Old self-hosted executors don't send scheduling metadata.
				executionProto.SelfHosted = true
			}

			request := auxMeta.GetExecuteRequest()
			executionProto.SkipCacheLookup = request.GetSkipCacheLookup()
			executionProto.ExecutionPriority = request.GetExecutionPolicy().GetPriority()

			regionHeaderValues := metadata.ValueFromIncomingContext(ctx, "x-buildbuddy-executor-region")
			if len(regionHeaderValues) > 0 {
				executionProto.Region = regionHeaderValues[len(regionHeaderValues)-1]
			}

			if u, err := s.authenticator.AuthenticatedUser(ctx); err == nil && u.GetGroupID() != "" {
				executionProto.GroupId = u.GetGroupID()
				executionProto.UserId = u.GetUserID()

			}
			executionProto.CommandSnippet = generateCommandSnippet(cmd)
			// This is technically recorded when the command is originally
			// dispatched, but it can go missing if redis restarts.
			executionProto.OutputPath = primaryOutputPath(cmd)
		}

		if err := s.executionCollector.UpdateInProgressExecution(ctx, executionProto); err != nil {
			log.CtxErrorf(ctx, "Failed to write execution update to redis: %s", err)
		}
	}

	if !s.writeExecutionsToPrimaryDB {
		return nil
	}
	result := s.dbHandle.GORM(ctx, "execution_server_update_execution").Where(
		"execution_id = ? AND stage != ?", executionID, repb.ExecutionStage_COMPLETED).Updates(execution)
	dbErr := result.Error
	if dbErr == nil && result.RowsAffected == 0 {
		// We want to return an error if the execution simply doesn't exist, but
		// we want to ignore any attempts to update a cancelled execution.
		var count int64
		err := s.dbHandle.NewQuery(ctx, "execution_server_check_after_noop_update").Raw(`
				SELECT COUNT(*) FROM "Executions" WHERE execution_id = ?
			`,
			executionID).Take(&count)
		if err != nil {
			dbErr = err
		} else if count == 0 {
			dbErr = status.NotFoundErrorf("Unable to update execution; no execution exists with id %s.", executionID)
		}
	}
	return dbErr
}

// flushExecutionToOLAP flushes execution data to Clickhouse. Returns the
// merged StoredExecution if and only if the execution was successfully flushed.
// Because operation updates can be retried, this function may be called twice
// for the same execution. The Redis invocation-link cleanup at the end of the
// first successful call ensures the second call short-circuits and returns a
// nil StoredExecution.
func (s *ExecutionServer) flushExecutionToOLAP(ctx context.Context, executionID string) (*repb.StoredExecution, error) {
	if !olapdbconfig.WriteExecutionsToOLAPDBEnabled() {
		return nil, nil
	}

	// Always clean up executionInvocationLinks, invocationExecutionLinks, and
	// execution updates from the collector. The execution cannot be retried
	// after this point, so nothing will clean up this data if we don't do it
	// here. This means that even if we fail to AppendExecution or
	// FlushExecutionStats, we will still remove all links and in-progress
	// executions.
	var links []*sipb.StoredInvocationLink
	defer func() {
		err := s.executionCollector.DeleteExecutionInvocationLinks(ctx, executionID)
		if err != nil {
			log.CtxErrorf(ctx, "Failed to clean up invocation links in collector: %s", err)
		}
		err = s.executionCollector.DeleteInProgressExecution(ctx, executionID)
		if err != nil {
			log.CtxErrorf(ctx, "Failed to clean up in-progress execution in collector: %s", err)
		}
		for _, link := range links {
			if err := s.executionCollector.DeleteInvocationExecutionLink(ctx, link); err != nil {
				log.CtxErrorf(ctx, "Failed to clean up reverse invocation link for invocation %q: %s", link.GetInvocationId(), err)
			}
		}
	}()

	executionProto, err := s.executionCollector.GetInProgressExecution(ctx, executionID)
	if err != nil {
		return nil, status.InternalErrorf("failed to get execution %q from redis: %s", executionID, err)
	}
	// If CreatedAtUsec is otherwise unset (perhaps redis restarted), let's at
	// least make it match the queued timestamp so that the field is ~useful.
	if executionProto.GetCreatedAtUsec() == 0 {
		executionProto.CreatedAtUsec = executionProto.GetQueuedTimestampUsec()
	}

	if isTeedTaskID(executionID) {
		if olapDB, scheduler := s.env.GetOLAPDBHandle(), s.env.GetSchedulerService(); olapDB != nil && scheduler != nil {
			if sharedGroupID := scheduler.GetSharedExecutorPoolGroupID(); sharedGroupID != "" {
				teedExecution := executionProto.CloneVT()
				teedExecution.GroupId = sharedGroupID
				teedExecution.UserId = ""
				teedExecution.InvocationUuid = strings.ReplaceAll(bazel_request.GetRequestMetadata(ctx).GetToolInvocationId(), "-", "")
				if err := olapDB.FlushExecutionStats(ctx, nil, []*repb.StoredExecution{teedExecution}); err != nil {
					log.CtxErrorf(ctx, "failed to flush teed execution %q to clickhouse: %s", executionID, err)
				}
			}
		}
		return executionProto, nil
	}

	links, err = s.executionCollector.GetExecutionInvocationLinks(ctx, executionID)
	if err != nil {
		return nil, status.InternalErrorf("failed to get invocations for execution %q: %s", executionID, err)
	}
	for _, link := range links {
		executionProto := executionProto.CloneVT()
		executil.SetInvocationLink(executionProto, link)

		inv, err := s.executionCollector.GetInvocation(ctx, link.GetInvocationId())
		if err != nil {
			log.CtxErrorf(ctx, "failed to get invocation %q from ExecutionCollector: %s", link.GetInvocationId(), err)
			continue
		}
		if inv == nil {
			// The invocation hasn't finished yet. Because joins are expensive
			// in clickhouse, we inline invocation data in the executions table.
			// For now, add the execution to the ExecutionCollector and the build
			// event handler will flush it after the invocation is complete.
			if err := s.executionCollector.AppendExecution(ctx, link.GetInvocationId(), executionProto); err != nil {
				log.CtxErrorf(ctx, "failed to append execution %q to invocation %q: %s", executionID, link.GetInvocationId(), err)
			} else {
				log.CtxDebugf(ctx, "appended execution %q to invocation %q in redis", executionID, link.GetInvocationId())
			}
		} else if s.env.GetOLAPDBHandle() != nil {
			// Flush to Clickhouse directly if the invocation completed before
			// the executor published the final execution update.
			err = s.env.GetOLAPDBHandle().FlushExecutionStats(ctx, inv, []*repb.StoredExecution{executionProto})
			if err != nil {
				log.CtxErrorf(ctx, "failed to flush execution %q for invocation %q to clickhouse: %s", executionID, link.GetInvocationId(), err)
			} else {
				log.CtxInfof(ctx, "successfully write 1 execution for invocation %q", link.GetInvocationId())
			}
		}
	}
	return executionProto, nil
}

func isTeedInstanceName(instanceName string) bool {
	return *teeInstanceNamePrefix != "" && strings.HasPrefix(instanceName, *teeInstanceNamePrefix)
}

func isTeedTaskID(taskID string) bool {
	if *teeInstanceNamePrefix == "" {
		return false
	}
	rn, err := digest.ParseUploadResourceName(taskID)
	if err != nil {
		return false
	}
	return isTeedInstanceName(rn.GetInstanceName())
}

func (s *ExecutionServer) flushAndRecordUsage(ctx context.Context, taskID string, cmd *repb.Command) {
	execution, err := s.flushExecutionToOLAP(ctx, taskID)
	if err != nil {
		log.CtxErrorf(ctx, "failed to flush execution %q to clickhouse: %s", taskID, err)
	}
	if execution != nil && !isTeedTaskID(taskID) {
		// TODO(vanja) should this be done when the executor got a cache hit?
		if err := s.updateUsageAndQuotaFromStoredExecution(ctx, execution, cmd); err != nil {
			log.CtxWarningf(ctx, "Failed to update usage for execution %q: %s", taskID, err)
		}
	}
}

// getUnvalidatedActionResult fetches an action result from the cache but does
// not validate it.
// N.B. This should only be used if the calling code has already ensured the
// action is valid and may be returned.
func (s *ExecutionServer) getUnvalidatedActionResult(ctx context.Context, r *digest.CASResourceName) (*repb.ActionResult, error) {
	cacheResource := digest.NewACResourceName(r.GetDigest(), r.GetInstanceName(), r.GetDigestFunction())
	data, err := s.cache.Get(ctx, cacheResource.ToProto())
	if err != nil {
		if status.IsNotFoundError(err) {
			return nil, digest.MissingDigestError(r.GetDigest())
		}
		return nil, err
	}
	actionResult := &repb.ActionResult{}
	if err := proto.Unmarshal(data, actionResult); err != nil {
		return nil, err
	}
	return actionResult, nil
}

func (s *ExecutionServer) getActionResultFromCache(ctx context.Context, d *digest.CASResourceName) (*repb.ActionResult, error) {
	actionResult, err := s.getUnvalidatedActionResult(ctx, d)
	if err != nil {
		return nil, err
	}
	if err := action_cache_server.ValidateActionResult(ctx, s.cache, d.GetInstanceName(), d.GetDigestFunction(), actionResult); err != nil {
		return nil, err
	}
	return actionResult, nil
}

type streamLike interface {
	Context() context.Context
	Send(*longrunningpb.Operation) error
}

func (s *ExecutionServer) Execute(req *repb.ExecuteRequest, stream repb.Execution_ExecuteServer) error {
	return s.execute(req, stream)
}

func (s *ExecutionServer) teeExecution(ctx context.Context, originalExecutionID string, req *repb.ExecuteRequest, action *repb.Action) error {
	if *teeInstanceNamePrefix == "" {
		return nil
	}

	exp := s.env.GetExperimentFlagProvider()
	if exp == nil {
		return nil
	}

	m, details := exp.ObjectDetails(ctx, "remote_execution.task_teeing", nil)
	if len(m) == 0 {
		return nil
	}

	teeRate, ok := m["rate"].(float64)
	if !ok {
		alert.CtxUnexpectedEvent(ctx, "tee_invalid_rate", "rate was not a float")
		return nil
	}

	teePool, ok := m["pool"].(string)
	if !ok {
		alert.CtxUnexpectedEvent(ctx, "tee_invalid_pool", "pool was not a string")
		return nil
	}

	teeInstanceName, ok := m["instance-name"].(string)
	if !ok {
		alert.CtxUnexpectedEvent(ctx, "tee_invalid_instance_name", "instance name was not a string")
		return nil
	}

	s.mu.Lock()
	if s.teeLimiters == nil {
		s.teeLimiters = make(map[string]*rate.Limiter)
	}
	limit := rate.Limit(teeRate)
	limiter := s.teeLimiters[details.Variant()]
	if limiter == nil {
		limiter = rate.NewLimiter(limit, 1 /*=burst*/)
		s.teeLimiters[details.Variant()] = limiter
	} else if limiter.Limit() != limit {
		limiter.SetLimit(limit)
	}
	s.mu.Unlock()

	if !limiter.Allow() {
		return nil
	}

	ctx, cancel := background.ExtendContextForFinalization(ctx, 5*time.Second)
	// Tee the work in the background so that the original request is not impacted.
	go func() {
		defer cancel()

		log.CtxInfof(ctx, "Teeing execution corresponding to original execution %q", originalExecutionID)
		teeReq := proto.Clone(req).(*repb.ExecuteRequest)
		teeReq.InstanceName = *teeInstanceNamePrefix + teeInstanceName

		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			return
		}
		md.Append(platform.OverrideHeader, "pool="+teePool)
		ctx = metadata.NewIncomingContext(ctx, md)

		r := digest.NewCASResourceName(teeReq.GetActionDigest(), teeReq.GetInstanceName(), teeReq.GetDigestFunction())
		newExecutionID := r.NewUploadString()

		if _, err := s.dispatch(ctx, teeReq, action, newExecutionID, &dispatchOpts{teedRequest: true}); err != nil {
			log.CtxWarningf(ctx, "Could not tee execution %q: %s", originalExecutionID, err)
			return
		}
		log.CtxInfof(ctx, "Teed execution %q for original execution %q", newExecutionID, originalExecutionID)
	}()
	return nil
}

// validateRunnerSize checks runner requests before scheduler sizing clamps them.
func validateRunnerSize(ctx context.Context, size *scpb.TaskSize, experimentOpts ...any) error {
	cpuLimit := maxRunnerCPU.Get(ctx, experimentOpts...)
	memoryLimit := maxRunnerMemoryBytes.Get(ctx, experimentOpts...)
	if cpuLimit < 0 {
		return status.InternalError("remote_execution.runner.max_cpu must be non-negative")
	}
	if memoryLimit < 0 {
		return status.InternalError("remote_execution.runner.max_memory_bytes must be non-negative")
	}
	cpu := tasksize.CpuComputeUnits(size.GetEstimatedMilliCpu())
	if cpuLimit > 0 && cpu > cpuLimit {
		return status.InvalidArgumentErrorf("Runner requests %g vCPUs, exceeding your organization's per-runner CPU limit of %g vCPUs. Reduce the runner size or contact support@buildbuddy.io to discuss your workload and request a higher limit.", cpu, cpuLimit)
	}
	if memoryLimit > 0 && size.GetEstimatedMemoryBytes() > memoryLimit {
		return status.InvalidArgumentErrorf("Runner requests %g GiB of memory, exceeding your organization's per-runner memory limit of %g GiB. Reduce the runner size or contact support@buildbuddy.io to discuss your workload and request a higher limit.", float64(size.GetEstimatedMemoryBytes())/tasksize.GiB, float64(memoryLimit)/tasksize.GiB)
	}
	return nil
}

func (s *ExecutionServer) Dispatch(ctx context.Context, req *repb.ExecuteRequest, action *repb.Action, executionID string) error {
	pool, err := s.dispatch(ctx, req, action, executionID, &dispatchOpts{recordActionMergingState: true})
	if err == nil && pool.IsShared && pool.Name == "" {
		if err := s.teeExecution(ctx, executionID, req, action); err != nil {
			log.CtxWarningf(ctx, "Could not tee execution: %s", err)
		}
	}
	return err
}

func (s *ExecutionServer) dispatchHedge(ctx context.Context, req *repb.ExecuteRequest, action *repb.Action, executionID string) error {
	_, err := s.dispatch(ctx, req, action, executionID, &dispatchOpts{recordActionMergingState: false})
	return err
}

type dispatchOpts struct {
	recordActionMergingState bool
	teedRequest              bool
}

func (s *ExecutionServer) dispatch(ctx context.Context, req *repb.ExecuteRequest, action *repb.Action, executionID string, opts *dispatchOpts) (*interfaces.PoolInfo, error) {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	tracing.AddStringAttributeToCurrentSpan(ctx, "task_id", executionID)
	ctx = log.EnrichContext(ctx, log.ExecutionIDKey, executionID)

	scheduler := s.env.GetSchedulerService()
	if scheduler == nil {
		return nil, status.FailedPreconditionErrorf("No scheduler service configured")
	}

	rmd := bazel_request.GetRequestMetadata(ctx)
	invocationID := rmd.GetToolInvocationId()
	if invocationID == "" {
		log.CtxInfof(ctx, "Execution %q is missing invocation ID metadata. Request metadata: %+v", executionID, rmd)
	}

	adInstanceDigest := digest.NewCASResourceName(req.GetActionDigest(), req.GetInstanceName(), req.GetDigestFunction())
	command, err := s.fetchCommand(ctx, adInstanceDigest, action)
	if err != nil {
		return nil, err
	}
	if wd := command.GetWorkingDirectory(); wd != "" {
		if filepath.IsAbs(wd) || !filepath.IsLocal(wd) || wd == "." {
			return nil, status.InvalidArgumentErrorf("working_directory %q must be a relative path within the input root", wd)
		}
	}
	if action.GetPlatform() == nil && command.GetPlatform() != nil {
		log.CtxInfof(ctx, "Execution %q has a platform in the command, but not the action. Request metadata: %v", executionID, rmd)
	}
	// Drop ToolDetails from the request metadata. Executors will include this
	// metadata in all app requests, but the ToolDetails identify the request as
	// being from bazel, which is not desired.
	if rmd != nil {
		rmd = rmd.CloneVT()
		rmd.ToolDetails = nil
	}

	executionTask := &repb.ExecutionTask{
		ExecuteRequest:  req,
		InvocationId:    invocationID,
		ExecutionId:     executionID,
		Action:          action,
		Command:         command,
		RequestMetadata: rmd,
	}
	// Allow execution worker to auth to cache (if necessary).
	if jwt, ok := ctx.Value(authutil.ContextTokenStringKey).(string); ok {
		executionTask.Jwt = jwt
	}

	overrides, err := platform.RemoteHeaderOverrides(ctx)
	if err != nil {
		return nil, err
	}
	if len(overrides) > 0 && !action.GetDoNotCache() && !opts.teedRequest {
		if c, err := claims.ClaimsFromContext(ctx); err == nil && !c.HasCapability(capability.Capability_CACHE_WRITE) && c.HasCapability(capability.Capability_RBE_CACHE_WRITE) && !rbeOnlyAPIKeyPlatformOverridesAllowed(overrides) {
			return nil, status.PermissionDeniedError("platform header overrides are not permitted on cacheable actions with an RBE-only API key")
		}
	}
	executionTask.PlatformOverrides = &repb.Platform{
		Properties: overrides,
	}
	s.applySnapshotSaveQuota(ctx, command, executionTask.PlatformOverrides)

	taskGroupID := interfaces.AuthAnonymousUser
	if user, err := s.authenticator.AuthenticatedUser(ctx); err == nil {
		taskGroupID = user.GetGroupID()
	}

	props, err := platform.ParseProperties(executionTask)
	if err != nil {
		return nil, err
	}

	pool, err := scheduler.GetPoolInfo(ctx, props.OS, props.Arch, props.Pool, props.OriginalPool, props.WorkflowID, props.PoolType)
	if err != nil {
		return nil, status.WrapError(err, "get executor pool info")
	}

	if err := s.insertExecution(ctx, executionID, invocationID, command, repb.ExecutionStage_UNKNOWN, props.Pool); err != nil {
		return nil, status.UnavailableErrorf("create execution: %s", err)
	}

	// Don't associate teed requests with the original invocation.
	if !opts.teedRequest {
		if err := s.insertInvocationLink(ctx, executionID, invocationID, sipb.StoredInvocationLink_NEW); err != nil {
			return nil, status.UnavailableErrorf("link execution to invocation: %s", err)
		}
	}

	// Check quota *after* insertExecution and insertInvocationLink so that we can mark the execution failed and
	// surface the quota error in the UI.
	if !pool.IsSelfHosted {
		if qm := s.env.GetQuotaManager(); qm != nil {
			// Usage isn't known until completion, so check without consuming
			// quota here and record actual usage afterwards.
			if platform.IsCIRunnerCommand(command) {
				if err := qm.Allow(ctx, quota.RemoteRunnerComputeNamespace, 0, enableWorkflowsQuota.Get(ctx)); err != nil {
					return nil, err
				}
			} else {
				if err := qm.Allow(ctx, quota.GetSKUKey(sku.RemoteExecutionExecuteWorkerCPUNanos), 0, false /* force */); err != nil {
					return nil, err
				}
			}
		}
	}

	// Check permissions for server admin-only properties.
	if props.ContainerRegistryBypass {
		if err := claims.AuthorizeServerAdmin(ctx); err != nil {
			return nil, status.WrapError(err, "authorize container-registry-bypass property")
		}
	}

	var workflowExperimentOpts []any
	if rmd.GetActionMnemonic() == "BuildBuddyWorkflowRun" {
		if actionName, ok := rexec.LookupEnv(command.GetEnvironmentVariables(), ci_runner_env.BuildBuddyActionNameEnvVarName); ok && actionName != "" {
			workflowExperimentOpts = append(workflowExperimentOpts, experiments.WithContext("workflow_action_name", actionName))
		}
	}

	if fp := s.env.GetExperimentFlagProvider(); fp != nil {
		const taskSizeOverridesExperiment = "remote_execution.task_size_overrides"
		requestedSize := tasksize.Requested(executionTask)
		experimentOpts := []any{
			// Set OriginalPool to allow configuring task sizing based on pool
			// names from another remote execution platform.
			experiments.WithContext("OriginalPool", props.OriginalPool),
			// Set user-requested task size in the experiment context.
			experiments.WithContext("EstimatedComputeUnits", props.EstimatedComputeUnits),
			experiments.WithContext("EstimatedMilliCPU", props.EstimatedMilliCPU),
			experiments.WithContext("EstimatedMemoryBytes", props.EstimatedMemoryBytes),
			// Set effective requested CPU and RAM in the experiment context.
			// requestedSize considers both the EstimatedComputeUnits and the EstimatedMilliCPU/ EstimatedMemoryBytes requests and returns
			// the value that will actually be applied to the task.
			experiments.WithContext("effective_requested_cpu", tasksize.CpuComputeUnits(requestedSize.GetEstimatedMilliCpu())),
			experiments.WithContext("effective_requested_ram_gib", float64(requestedSize.GetEstimatedMemoryBytes())/tasksize.GiB),
		}
		experimentOpts = append(experimentOpts, workflowExperimentOpts...)
		expOverrides, details := fp.ObjectDetails(ctx, taskSizeOverridesExperiment, nil, experimentOpts...)
		for propertyName, propertyValueAny := range expOverrides {
			if propertyValue, ok := propertyValueAny.(string); ok {
				executionTask.PlatformOverrides.Properties = append(executionTask.PlatformOverrides.Properties, &repb.Platform_Property{
					Name:  propertyName,
					Value: propertyValue,
				})
			} else {
				log.CtxWarningf(ctx, "Invalid platform property value %v (type %T) for property %q (expected string)", propertyValueAny, propertyValueAny, propertyName)
			}
		}
		if len(expOverrides) > 0 {
			// Re-parse props so experiment overrides (e.g. use-generic-snapshot
			// or explicit size overrides) take effect for task sizing below.
			props, err = platform.ParseProperties(executionTask)
			if err != nil {
				return nil, err
			}
		}
		if details.Variant() != "" {
			executionTask.Experiments = append(executionTask.Experiments, taskSizeOverridesExperiment+":"+details.Variant())
		}
	}

	// Inject use-oci-fetcher platform property via experiment. The executor
	// additionally gates this property on its executor.use_oci_fetcher flag.
	if fp := s.env.GetExperimentFlagProvider(); fp != nil {
		const disableOCIFetcherExperiment = "remote_execution.disable_oci_fetcher"
		disableOCIFetcher, details := fp.BooleanDetails(ctx, disableOCIFetcherExperiment, true)
		if details.Variant() != "" {
			executionTask.PlatformOverrides.Properties = append(
				executionTask.PlatformOverrides.Properties,
				&repb.Platform_Property{
					Name:  "use-oci-fetcher",
					Value: strconv.FormatBool(!disableOCIFetcher),
				})
			executionTask.Experiments = append(executionTask.Experiments, disableOCIFetcherExperiment+":"+details.Variant())
		}
	}

	efp := s.env.GetExperimentFlagProvider()
	uploadOutputsChunked := *chunkingEnabled
	downloadInputsChunked := *chunkingEnabled
	if efp != nil {
		uploadOutputsChunked = efp.Boolean(ctx, "executor.upload_outputs_chunked", uploadOutputsChunked)
		downloadInputsChunked = efp.Boolean(ctx, "executor.download_inputs_chunked", downloadInputsChunked)
	}
	if uploadOutputsChunked {
		executionTask.Experiments = append(executionTask.Experiments, "executor.upload_outputs_chunked")
		executionTask.FastCdc_2020Params = chunking.FastCDCWriteParams(ctx, efp)
		// TODO (go/bug/8651): remove this once we go through a single release
		// of the executors using execution_experiments.SpliceWithoutValidation.
		if efp != nil {
			// Always set because it's always enabled in flagd, and it only
			// affects executors during a short rollout period.
			executionTask.Experiments = append(executionTask.Experiments, "splice-without-validation")
		}

	}
	if downloadInputsChunked {
		executionTask.Experiments = append(executionTask.Experiments, "executor.download_inputs_chunked")
	}

	if efp != nil && efp.Boolean(ctx, "remote_execution.publish_post_completion_stats", false) {
		executionTask.Experiments = append(executionTask.Experiments, "remote_execution.publish_post_completion_stats")
	}

	if outputPath := primaryOutputPath(command); outputPath != "" {
		rn, err := usedInputsResourceName(ctx, outputPath, req.GetInstanceName(), adInstanceDigest.GetDigestFunction())
		if err != nil {
			log.CtxWarningf(ctx, "Could not compute used inputs resource name: %s", err)
		} else {
			executionTask.UsedInputsResourceName = rn.ActionCacheString()
		}
	}

	if efp != nil && platform.ContainerType(props.WorkloadIsolationType) == platform.FirecrackerContainerType {
		if efp.Boolean(ctx, "executor.remote_container_image_reads_enabled", false) {
			executionTask.Experiments = append(executionTask.Experiments, "executor.remote_container_image_reads_enabled")
		}
		if efp.Boolean(ctx, "executor.remote_container_image_writes_enabled", false) {
			executionTask.Experiments = append(executionTask.Experiments, "executor.remote_container_image_writes_enabled")
		}
	}

	// NOTE: compute the task size before applying any volatile env overrides below,
	// since the command hash is used as part of the task sizing key.
	defaultTaskSize := tasksize.Default(executionTask)
	requestedTaskSize := tasksize.Requested(executionTask)
	taskSize := tasksize.ApplyLimitsWithRequestedSize(ctx, s.env.GetExperimentFlagProvider(), command, props, defaultTaskSize, requestedTaskSize)
	measuredSize := s.taskSizer.Get(ctx, command, props)
	var predictedSize *scpb.TaskSize
	if measuredSize == nil {
		predictedSize = s.taskSizer.Predict(ctx, action, command, props)
	}

	if measuredSize != nil {
		// If we have a measured task size, make sure we associate the p90 cpu
		// experiment arm with the task, so we can later evaluate the experiment
		// results. Note, the first time this is evaluated, we'll use the avg
		// sample, so we'll probably want to ignore the first few days of data.
		if _, experiment := tasksize.EvaluateP90CPUTrial(ctx, s.env.GetExperimentFlagProvider(), command); experiment != "" {
			executionTask.Experiments = append(executionTask.Experiments, experiment)
		}
	}

	if !pool.IsSelfHosted {
		if err := validateRunnerSize(ctx, requestedTaskSize, workflowExperimentOpts...); err != nil {
			return nil, err
		}
	}

	// Add in secrets for any action explicitly requesting secrets, and all workflows.
	secretService := s.env.GetSecretService()
	if props.IncludeSecrets || len(props.EnvSecrets) > 0 {
		if secretService == nil {
			return nil, status.FailedPreconditionError("Secrets requested but secret service not available")
		}
		envVars, err := secretService.GetSecretEnvVars(ctx, taskGroupID, props.EnvSecrets...)
		if err != nil {
			return nil, err
		}
		isCIRunner := platform.IsCIRunner(command, platform.GetProto(action, command))
		envVars, err = gcplink.ExchangeRefreshTokenForAuthToken(ctx, envVars, isCIRunner /*=shouldExchangeToken*/)
		if err != nil {
			return nil, err
		}
		executionTask.Command.EnvironmentVariables = append(executionTask.Command.EnvironmentVariables, envVars...)
		secretEnvVarNames := make([]string, 0, len(envVars))
		for _, envVar := range envVars {
			secretEnvVarNames = append(secretEnvVarNames, envVar.GetName())
		}
		if len(secretEnvVarNames) > 0 {
			serializedNames, err := json.Marshal(secretEnvVarNames)
			if err != nil {
				return nil, status.WrapError(err, "marshal secret env var names")
			}
			executionTask.Command.EnvironmentVariables = append(executionTask.Command.EnvironmentVariables, &repb.Command_EnvironmentVariable{
				Name:  ci_runner_env.BuildBuddySecretEnvVarNamesForRedaction,
				Value: string(serializedNames),
			})
		}
	}

	executionTask.QueuedTimestamp = timestamppb.Now()
	var hostnamePattern string
	var routingConfig *scpb.RoutingConfig
	if exp := s.env.GetExperimentFlagProvider(); exp != nil {
		// TODO: delete this once we're only using routing_config.
		hostnamePattern = exp.String(ctx, "remote_execution.executor_hostname_pattern", "")
		const routingConfigExperimentName = "remote_execution.executor_routing_config"
		routingConfigObj, details := exp.ObjectDetails(ctx, routingConfigExperimentName, nil)
		if len(routingConfigObj) > 0 {
			routingConfig = &scpb.RoutingConfig{}
			if err := experiments.ObjectToProto(routingConfigObj, routingConfig); err != nil {
				alert.CtxUnexpectedEvent(ctx, "executor_routing_config_invalid", "Error converting routing config object %+#v to proto: %s", routingConfigObj, err)
			} else if v := details.Variant(); v != "" && v != "default" {
				executionTask.Experiments = append(executionTask.Experiments, routingConfigExperimentName+":"+v)
			}
		}
	}

	metrics.RemoteExecutionRequests.With(prometheus.Labels{metrics.GroupID: taskGroupID, metrics.OS: props.OS, metrics.Arch: props.Arch}).Inc()

	if s.enableRedisAvailabilityMonitoring {
		if err := s.streamPubSub.CreateMonitoredChannel(ctx, redisKeyForMonitoredTaskStatusStream(executionID)); err != nil {
			return nil, status.UnavailableErrorf("create pubsub channel for execution updates: %s", err)
		}
	}

	schedulingMetadata := &scpb.SchedulingMetadata{
		Os:                props.OS,
		Arch:              props.Arch,
		Pool:              pool.Name,
		HostnamePattern:   hostnamePattern,
		RoutingConfig:     routingConfig,
		TaskSize:          taskSize,
		DefaultTaskSize:   defaultTaskSize,
		MeasuredTaskSize:  measuredSize,
		PredictedTaskSize: predictedSize,
		RequestedTaskSize: requestedTaskSize,
		ExecutorGroupId:   pool.GroupID,
		TaskGroupId:       taskGroupID,
		Priority:          req.GetExecutionPolicy().GetPriority(),
		QueuedTimestamp:   executionTask.GetQueuedTimestamp(),
		// Read the effective value here rather than from props, which were
		// parsed before experiments appended their platform overrides above.
		// Pass along the raw value rather than coercing unknown types, so that
		// an unsupported request fails at scheduling time with a message
		// naming the type that no executor supports.
		RequestedIsolationType: platform.FindEffectiveValue(executionTask, platform.WorkloadIsolationPropertyName),
		OomResizeEnabled:       tasksize.OOMResizeEnabled(props),
	}
	if *writeExecutionProgressStateToRedis {
		// Record the scheduling metadata now rather than relying on getting it
		// back from the executor: since executions that fail before an executor
		// completes them never report it.
		executionProto := &repb.StoredExecution{ExecutionId: executionID}
		s.fillExecutionFromSchedulingMetadata(schedulingMetadata, executionProto)
		if err := s.executionCollector.UpdateInProgressExecution(ctx, executionProto); err != nil {
			log.CtxErrorf(ctx, "Failed to write execution update to redis: %s", err)
		}
	}
	serializedTask, err := proto.Marshal(executionTask)
	if err != nil {
		// Should never happen.
		return nil, status.InternalErrorf("marshal execution task %q: %s", executionID, err)
	}
	scheduleReq := &scpb.ScheduleTaskRequest{
		TaskId:         executionID,
		Metadata:       schedulingMetadata,
		SerializedTask: serializedTask,
	}
	if _, err := scheduler.ScheduleTask(ctx, scheduleReq); err != nil {
		ctx, cancel := background.ExtendContextForFinalization(ctx, deletePendingExecutionExtraTimeout)
		defer cancel()
		if opts.recordActionMergingState {
			_ = action_merger.DeletePendingExecution(ctx, s.rdb, executionID)
		}
		if s.enableRedisAvailabilityMonitoring {
			if err := s.streamPubSub.DeleteMonitoredChannel(ctx, redisKeyForMonitoredTaskStatusStream(executionID)); err != nil {
				log.CtxWarningf(ctx, "Failed to delete pubsub channel: %s", err)
			}
		}
		return nil, status.UnavailableErrorf("Error scheduling execution task %q: %s", executionID, err)
	}

	return pool, nil
}

// rbeOnlyAPIKeyPlatformOverridesAllowed reports whether all of the overrides
// only affect executor pool routing. Other overrides could change the action
// result without changing the action digest, allowing an RBE-only key to
// populate an incorrect action cache entry.
func rbeOnlyAPIKeyPlatformOverridesAllowed(overrides []*repb.Platform_Property) bool {
	for _, override := range overrides {
		switch strings.ToLower(override.GetName()) {
		case platform.UseSelfHostedExecutorsPropertyName, "pool":
		default:
			return false
		}
	}
	return true
}

const rejectAnonymousExecutionsExperiment = "remote_execution.reject_anonymous_executions"

// checkAnonymousExecutionExperiment returns an error if anonymous execution is
// disabled by experiment.
func (s *ExecutionServer) checkAnonymousExecutionExperiment(ctx context.Context) error {
	fp := s.env.GetExperimentFlagProvider()
	if fp == nil {
		return nil
	}
	if _, err := s.authenticator.AuthenticatedUser(ctx); !authutil.IsAnonymousUserError(err) {
		return nil
	}
	// Attach IP for fractional rollouts since there may not be an invocation_id
	// attached.
	var opts []any
	if ip := clientip.Get(ctx); ip != "" {
		opts = append(opts, experiments.WithContext("client_ip", ip))
	}
	if !fp.Boolean(ctx, rejectAnonymousExecutionsExperiment, false, opts...) {
		return nil
	}
	return status.PermissionDeniedError("Anonymous remote execution is no longer supported. Please create an account at https://buildbuddy.io and use an API key.")
}

func (s *ExecutionServer) execute(req *repb.ExecuteRequest, stream streamLike) error {
	// Enforce a priority range of -1000 to 1000 for now so that we have some
	// flexibility to assign different meanings to priority values later on.
	if req.GetExecutionPolicy().GetPriority() > capabilities_server.MaxExecutionPriority || req.GetExecutionPolicy().GetPriority() < capabilities_server.MinExecutionPriority {
		return status.InvalidArgumentErrorf("invalid execution priority %d; priority values must be between %d and %d (inclusive)", req.GetExecutionPolicy().GetPriority(), capabilities_server.MinExecutionPriority, capabilities_server.MaxExecutionPriority)
	}

	adInstanceDigest := digest.NewCASResourceName(req.GetActionDigest(), req.GetInstanceName(), req.GetDigestFunction())
	ctx, err := prefix.AttachUserPrefixToContext(stream.Context(), s.authenticator)
	if err != nil {
		return err
	}
	u, err := s.authenticator.AuthenticatedUser(ctx)
	if err != nil && !authutil.IsAnonymousUserError(err) {
		return err
	}
	if err == nil &&
		u.GetAPIKeyInfo().ID != "" &&
		!u.HasCapability(capability.Capability_CACHE_WRITE|capability.Capability_CAS_WRITE|capability.Capability_ORG_ADMIN) {
		return status.PermissionDeniedError("remote execution requires an API key with write capability")
	}

	if err := s.checkAnonymousExecutionExperiment(ctx); err != nil {
		return err
	}

	downloadString := adInstanceDigest.DownloadString()
	invocationID := bazel_request.GetInvocationID(stream.Context())

	if !req.GetSkipCacheLookup() {
		if actionResult, err := s.getActionResultFromCache(ctx, adInstanceDigest); err == nil {
			executionID := adInstanceDigest.NewUploadString()
			tracing.AddStringAttributeToCurrentSpan(ctx, "execution_result", "cached")
			tracing.AddStringAttributeToCurrentSpan(ctx, "execution_id", executionID)
			stateChangeFn := operation.GetStateChangeFunc(stream, executionID, adInstanceDigest.GetDigest())
			if err := stateChangeFn(repb.ExecutionStage_COMPLETED, operation.ExecuteResponseWithCachedResult(actionResult)); err != nil {
				return err // CHECK (these errors should not happen).
			}
			return nil
		}
	}

	action, err := s.fetchAction(ctx, adInstanceDigest)
	if err != nil {
		return err
	}

	// Check if there's already an identical action pending execution that this request can be merged into.
	executionID, op := action_merger.GetOrCreateExecutionID(ctx, s.rdb, s.env.GetSchedulerService(), adInstanceDigest, action.DoNotCache)
	if op == action_merger.New {
		log.CtxDebugf(ctx, "Scheduling new execution %s for %q for invocation %q", executionID, downloadString, invocationID)

		if err := s.Dispatch(ctx, req, action, executionID); err != nil {
			log.CtxWarningf(ctx, "Error dispatching execution for %q: %s", downloadString, err)
			if err := s.MarkExecutionFailed(ctx, executionID, err, nil /*=auxMeta*/); err != nil {
				log.CtxWarningf(ctx, "Error marking execution failed: %s", err)
			}
			return err
		}
		ctx = log.EnrichContext(ctx, log.ExecutionIDKey, executionID)
		log.CtxDebugf(ctx, "Scheduled execution %q for request %q for invocation %q", executionID, downloadString, invocationID)
		tracing.AddStringAttributeToCurrentSpan(ctx, "execution_result", "new")
		tracing.AddStringAttributeToCurrentSpan(ctx, "execution_id", executionID)
	} else {
		ctx = log.EnrichContext(ctx, log.ExecutionIDKey, executionID)
		log.CtxInfof(ctx, "Reusing execution %q for execution request %q for invocation %q", executionID, downloadString, invocationID)
		tracing.AddStringAttributeToCurrentSpan(ctx, "execution_result", "merged")
		tracing.AddStringAttributeToCurrentSpan(ctx, "execution_id", executionID)
		metrics.RemoteExecutionMergedActions.With(prometheus.Labels{metrics.GroupID: s.getGroupIDForMetrics(ctx)}).Inc()
		if err := s.insertInvocationLink(ctx, executionID, invocationID, sipb.StoredInvocationLink_MERGED); err != nil {
			return status.UnavailableErrorf("link merged execution to invocation: %s", err)
		}
		err = action_merger.RecordMergedExecution(ctx, s.rdb, adInstanceDigest, s.getGroupIDForMetrics(ctx))
		if err != nil {
			log.Debugf("Error recording merged execution in Redis: %s", err)
		}
		if op == action_merger.Hedge {
			// If the action_merger said to hedge this action, run another execution
			// in the background.
			action_merger.RecordHedgedExecution(ctx, s.rdb, adInstanceDigest, s.getGroupIDForMetrics(ctx))
			hedgedExecutionID := adInstanceDigest.NewUploadString()
			if err := s.dispatchHedge(ctx, req, action, hedgedExecutionID); err != nil {
				return status.WrapError(err, "dispatch hedged execution")
			}
			log.CtxInfof(ctx, "Dispatched new hedged execution %q for action %q and invocation %q", hedgedExecutionID, downloadString, invocationID)
			metrics.RemoteExecutionHedgedActions.With(prometheus.Labels{metrics.GroupID: s.getGroupIDForMetrics(ctx)}).Inc()
		}
	}

	waitReq := repb.WaitExecutionRequest{
		Name: executionID,
	}
	return s.waitExecution(ctx, &waitReq, stream, waitOpts{isExecuteRequest: true})
}

// WaitExecution waits for an execution operation to complete. When the client initially
// makes the request, the server immediately responds with the current status
// of the execution. The server will leave the request stream open until the
// operation completes, and then respond with the completed operation. The
// server MAY choose to stream additional updates as execution progresses,
// such as to provide an update as to the state of the execution.
func (s *ExecutionServer) WaitExecution(req *repb.WaitExecutionRequest, stream repb.Execution_WaitExecutionServer) error {
	ctx := log.EnrichContext(stream.Context(), log.ExecutionIDKey, req.GetName())
	return s.waitExecution(ctx, req, stream, waitOpts{isExecuteRequest: false})
}

type InProgressExecution struct {
	server       *ExecutionServer
	clientStream streamLike
	lastStage    repb.ExecutionStage_Value
	opName       string
	lastLogTime  time.Time
}

func (e *InProgressExecution) processOpUpdate(ctx context.Context, op *longrunningpb.Operation) (done bool, err error) {
	stage := operation.ExtractStage(op)
	// Log only on stage transitions or if it's been a while since we last
	// logged.
	if stage != e.lastStage || time.Since(e.lastLogTime) > 30*time.Second {
		log.CtxDebugf(ctx, "WaitExecution: %q in stage: %s", e.opName, stage)
		e.lastLogTime = time.Now()
	}
	if stage < e.lastStage {
		return false, nil
	}
	e.lastStage = stage
	err = e.clientStream.Send(op)
	if err == io.EOF {
		log.CtxWarningf(ctx, "Caller hung up on operation: %q.", e.opName)
		return true, nil // If the caller hung-up, bail out.
	}
	if err != nil {
		log.CtxWarningf(ctx, "Error sending operation to caller: %q: %s", e.opName, err.Error())
		return true, err // If some other err happened, bail out.
	}
	if stage == repb.ExecutionStage_COMPLETED {
		return true, nil // If the operation is complete, bail out.
	}
	executeResponse := operation.ExtractExecuteResponse(op)
	if executeResponse != nil {
		if executeResponse.GetStatus().GetCode() != 0 {
			log.CtxWarningf(ctx, "WaitExecution: %q errored, returning %+v", e.opName, executeResponse.GetStatus())
			return true, gstatus.ErrorProto(executeResponse.GetStatus())
		}
	}
	return false, nil
}

type waitOpts struct {
	// Indicates whether the wait is being called from Execute or WaitExecution RPC.
	isExecuteRequest bool
}

func (s *ExecutionServer) getGroupIDForMetrics(ctx context.Context) string {
	user, err := s.authenticator.AuthenticatedUser(ctx)
	if err != nil {
		return interfaces.AuthAnonymousUser
	}
	return user.GetGroupID()
}

func (s *ExecutionServer) waitExecution(ctx context.Context, req *repb.WaitExecutionRequest, stream streamLike, opts waitOpts) error {
	log.CtxDebugf(ctx, "WaitExecution called for: %q", req.GetName())
	ctx, err := prefix.AttachUserPrefixToContext(ctx, s.authenticator)
	if err != nil {
		return err
	}

	actionResource, err := digest.ParseUploadResourceName(req.GetName())
	if err != nil {
		log.CtxErrorf(ctx, "Could not extract digest from %q: %s", req.GetName(), err)
		return err
	}

	e := InProgressExecution{
		server:       s,
		clientStream: stream,
		opName:       req.GetName(),
	}

	subChan := s.pubSubChannelForExecutionID(req.GetName())

	var subscriber *pubsub.StreamSubscription
	if opts.isExecuteRequest {
		subscriber = s.streamPubSub.SubscribeHead(ctx, subChan)
	} else {
		// If this is a WaitExecution RPC, start the subscription from the last published status, inclusive.
		subscriber = s.streamPubSub.SubscribeTail(ctx, subChan)
	}
	defer subscriber.Close()
	streamPubSubChan := subscriber.Chan()

	if opts.isExecuteRequest {
		// Send a best-effort initial "in progress" update to client.
		// Once Bazel receives the initial update, it will use WaitExecution to handle retry on error instead of
		// requesting a new execution via Execute.
		stateChangeFn := operation.GetStateChangeFunc(stream, req.GetName(), actionResource.GetDigest())
		err = stateChangeFn(repb.ExecutionStage_QUEUED, operation.InProgressExecuteResponse())
		if err != nil && err != io.EOF {
			log.CtxWarningf(stream.Context(), "Could not send initial update: %s", err)
		}
	}

	groupID := s.getGroupIDForMetrics(ctx)
	metrics.RemoteExecutionWaitingExecutionResult.With(prometheus.Labels{metrics.GroupID: groupID}).Inc()
	defer metrics.RemoteExecutionWaitingExecutionResult.With(prometheus.Labels{metrics.GroupID: groupID}).Dec()

	// End the wait if the scheduler loses the task, since nobody would publish
	// a final update for it. See WatchTaskLiveness.
	taskLost := s.env.GetSchedulerService().WatchTaskLiveness(ctx, req.GetName())

	for {
		var msg *pubsub.Message
		ok := true
		// Set waitErr when the subscription fails (for example because a Redis
		// node went away) or the scheduler reports the task lost. Either way,
		// send Bazel a NOT_FOUND error so that it retries the execution.
		var waitErr error
		select {
		case msg, ok = <-streamPubSubChan:
		case <-taskLost:
			// select picks at random among ready cases, so before ending the
			// wait, take any update that is already waiting, since it may be
			// the final result.
			select {
			case msg, ok = <-streamPubSubChan:
			default:
				waitErr = status.NotFoundErrorf("the scheduler lost task %q before it completed", req.GetName())
			}
		}
		if ok && msg != nil && msg.Err != nil {
			waitErr = status.NotFoundErrorf("receive execution update: %s", msg.Err)
		}
		if !ok {
			if ctx.Err() != nil {
				log.CtxInfof(ctx, "WaitExecution %q: client disconnected before action completed: %s", req.GetName(), ctx.Err())
			}
			return status.UnavailableErrorf("Stream PubSub channel closed for %q", req.GetName())
		}
		var data string
		if waitErr != nil {
			op, err := operation.Assemble(
				req.GetName(),
				operation.Metadata(repb.ExecutionStage_COMPLETED, actionResource.GetDigest()),
				operation.ErrorResponse(waitErr),
			)
			if err != nil {
				return err
			}
			failedData, err := proto.Marshal(op)
			if err != nil {
				return err
			}
			data = base64.StdEncoding.EncodeToString(failedData)
		} else {
			data = msg.Data
		}
		op, err := operation.Decode(data)
		if err != nil {
			log.CtxWarningf(ctx, "Could not decode operation update for %q: %v", e.opName, err)
			// Continue to process further updates.
			continue
		}
		done, err := e.processOpUpdate(ctx, op)
		if done {
			log.CtxDebugf(ctx, "WaitExecution %q: progress loop exited: err: %v, done: %t", req.GetName(), err, done)
			if operation.ExtractStage(op) == repb.ExecutionStage_COMPLETED {
				if err := s.streamPubSub.Expire(ctx, subChan, completedPubSubChanExpiration); err != nil {
					log.CtxWarningf(ctx, "could not expire channel for %q: %s", req.GetName(), err)
				}
			}
			return err
		}
	}
}

func (s *ExecutionServer) MarkExecutionFailed(ctx context.Context, taskID string, reason error, auxMeta *espb.ExecutionAuxiliaryMetadata) error {
	r, err := digest.ParseUploadResourceName(taskID)
	if err != nil {
		log.CtxWarningf(ctx, "Could not parse taskID: %s", err)
		return err
	}
	rsp := operation.ErrorResponse(reason)
	op, err := operation.Assemble(taskID, operation.Metadata(repb.ExecutionStage_COMPLETED, r.GetDigest()), rsp)
	if err != nil {
		return err
	}
	data, err := proto.Marshal(op)
	if err != nil {
		return err
	}
	// The execution is over, so identical actions should start a new execution
	// instead of merging into this one.
	if err := action_merger.DeletePendingExecution(ctx, s.rdb, taskID); err != nil {
		log.CtxWarningf(ctx, "MarkExecutionFailed: could not delete pending execution %q: %s", taskID, err)
	}
	if err := s.streamPubSub.Publish(ctx, s.pubSubChannelForExecutionID(taskID), base64.StdEncoding.EncodeToString(data)); err != nil {
		log.CtxWarningf(ctx, "MarkExecutionFailed: error publishing task %q on stream pubsub: %s", taskID, err)
		return status.InternalErrorf("Error publishing task %q on stream pubsub: %s", taskID, err)
	}
	err = s.recordFailedExecution(ctx, taskID, rsp, auxMeta)
	if err != nil {
		log.CtxWarningf(ctx, "MarkExecutionFailed: %s", err)
		return err
	}
	if err := s.cacheExecuteResponse(ctx, taskID, rsp); err != nil {
		log.CtxWarningf(ctx, "MarkExecutionFailed: failed to cache execute response for execution %q: %s", taskID, err)
	}
	return nil
}

func (s *ExecutionServer) recordFailedExecution(ctx context.Context, taskID string, executeRsp *repb.ExecuteResponse, auxMeta *espb.ExecutionAuxiliaryMetadata) error {
	action, cmd, properties, err := s.metadataForClickhouse(ctx, taskID)
	// Even if we can't get the additional metadata, update the data we have.
	if err != nil {
		log.CtxWarningf(ctx, "MarkExecutionFailed: get additional metadata for %q for clickhouse: %s", taskID, err)
	}
	if err := s.updateExecution(ctx, taskID, repb.ExecutionStage_COMPLETED, executeRsp, auxMeta, properties, action, cmd); err != nil {
		return err
	}
	if _, err := s.flushExecutionToOLAP(ctx, taskID); err != nil {
		log.CtxWarningf(ctx, "MarkExecutionFailed: failed to flush execution to clickhouse: %s", err)
	}
	return nil
}

func (s *ExecutionServer) metadataForClickhouse(ctx context.Context, taskID string) (*repb.Action, *repb.Command, *platform.Properties, error) {
	actionRN, err := digest.ParseUploadResourceName(taskID)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("Failed to parse taskID: %s", err)
	}
	action, cmd, err := s.fetchActionAndCommand(ctx, actionRN)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("Failed to fetch action and command: %s", err)
	}
	properties, err := platform.ParseProperties(&repb.ExecutionTask{Action: action, Command: cmd})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("Failed to parse platform properties: %s", err)
	}
	return action, cmd, properties, nil
}

// PublishOperation is called by the executor to publish updates to the
// execution operation as the execution progresses. The server will stream these
// updates to the client via WaitExecution, and will also use these updates to
// keep the execution status in the database up-to-date.
func (s *ExecutionServer) PublishOperation(stream repb.Execution_PublishOperationServer) error {
	ctx, err := prefix.AttachUserPrefixToContext(stream.Context(), s.authenticator)
	if err != nil {
		return err
	}
	lastOp := &longrunningpb.Operation{}
	taskID := ""
	var cmd *repb.Command
	// Once the executor has called PublishOperation, we're in EXECUTING stage.
	stage := repb.ExecutionStage_EXECUTING
	mu := sync.Mutex{}
	// Most actions are fast so it doesn't make sense to write to the DB.
	// Delay the first write to the DB until either the execution has been
	// running for 5 seconds. We will write at most 2 times:
	// 1) An intermediary update after 5 seconds if the execution is still running, to capture long-running executions in the DB.
	// 2) A final update when the execution completes, to capture metadata that's only available at the end of the execution (e.g. cache hit/miss, detailed timing info, etc).
	// At least one of these writes will happen. The first write must not happen
	// if the second one did.
	start := s.clock.Now()
	go func(ctx context.Context) {
		ticker := s.clock.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.Chan():
				if func() (exit bool) {
					mu.Lock()
					defer mu.Unlock()
					if stage == repb.ExecutionStage_COMPLETED {
						// The main loop will handle this write. If it fails, the
						// client will retry the PublishOperation call.
						return true
					}
					if s.clock.Since(start) > 5*time.Second && taskID != "" {
						// We only write additional metadata when the operation has completed, so
						// we don't need to pass those fields here for intermediary updates.
						if err := s.updateExecution(ctx, taskID, stage, operation.ExtractExecuteResponse(lastOp), nil, nil, nil, nil); err != nil {
							ctx = log.EnrichContext(ctx, log.ExecutionIDKey, taskID)
							log.CtxWarningf(ctx, "PublishOperation: FlushWrite: error updating execution: %s", err)
						} else {
							return true // only write once
						}
					}
					return false
				}() {
					return
				}
			}
		}
	}(ctx) // pass in the ctx because the main loop will modify it and race against ctx.Done() otherwise.

	// Not deferred: the stream can end while the execution is still pending,
	// e.g. when the task is retried or the stream moves to another app.
	deletePendingExecutionOnce := sync.OnceFunc(func() {
		if taskID == "" {
			return
		}
		ctx, cancel := background.ExtendContextForFinalization(ctx, deletePendingExecutionExtraTimeout)
		defer cancel()
		if err := action_merger.DeletePendingExecution(ctx, s.rdb, taskID); err != nil {
			log.CtxWarningf(ctx, "could not delete pending execution %q: %s", taskID, err)
		}
	})

	flushExecutionsOnEOF := false
	if *writeExecutionProgressStateToRedis {
		// It only makes sense to flush on EOF if we're appending updates in
		// Redis.
		if fp := s.env.GetExperimentFlagProvider(); fp != nil {
			flushExecutionsOnEOF = fp.Boolean(ctx, "remote_execution.flush_executions_after_cleanup", false)
		}
	}

	authorized := false
	authorizedName := ""
	for {
		op, err := stream.Recv()
		if err == io.EOF {
			// Only flush if this stream completed the execution. A stream can
			// also end cleanly while the execution is still pending, e.g. when
			// the executor hands the task back to the scheduler to be retried.
			if flushExecutionsOnEOF && stage == repb.ExecutionStage_COMPLETED {
				s.flushAndRecordUsage(ctx, taskID, cmd)
			}
			return stream.SendAndClose(&repb.PublishOperationResponse{})
		}
		if err != nil {
			log.CtxErrorf(ctx, "PublishOperation: recv err: %s", err)
			return err
		}
		if !authorized {
			if err := s.env.GetSchedulerService().AuthorizeTaskWrites(ctx, op.GetName()); err != nil {
				return err
			}
			if s.shouldGrantRBECacheWrite(ctx) {
				ctx = claims.WithCapability(ctx, capability.Capability_CACHE_WRITE)
			}
			authorized = true
			authorizedName = op.GetName()
		} else if op.GetName() != authorizedName {
			return status.InvalidArgumentErrorf("operation name changed from %q to %q", authorizedName, op.GetName())
		}

		response := operation.ExtractExecuteResponse(op)
		currentStage := operation.ExtractStage(op)
		if currentStage == repb.ExecutionStage_COMPLETED {
			stats := new(espb.PostCompletionStats)
			ok, err := rexec.FindFirstAuxiliaryMetadata(response.GetResult().GetExecutionMetadata(), stats)
			if err != nil {
				log.CtxWarningf(ctx, "Failed to parse PostCompletionStats: %s", err)
			} else if ok {
				if !isTeedTaskID(op.GetName()) {
					s.recordSnapshotSaveQuota(ctx, cmd, stats.GetFirecrackerPostExecStats())
				}
				if d := stats.GetUsedInputsDigest(); d != nil {
					if err := s.storeUsedInputsDigest(ctx, op.GetName(), cmd, d); err != nil {
						log.CtxWarningf(ctx, "Failed to store used inputs digest: %s", err)
					}
				}
				if flushExecutionsOnEOF {
					if err := s.updateExecutionPostCompletion(ctx, taskID, stats); err != nil {
						log.CtxErrorf(ctx, "PublishOperation: error updating PostCompletionStats: %s", err)
					}
				}
				// Always skip the rest when we get PostCompletionStats. This
				// means that a previous COMPLETED message already should have
				// arrived and done all of the following:
				// - cached the action result
				// - marked the task as completed
				// - sent the result over pubsub (eventually to bazel)
				// - updated the execution in Redis with all data available at completion time
				// - cached the execution result
				// None of these need post exec stats. Even if we haven't
				// received a previous COMPLETED message and we haven't done the
				// above, we can't do them with just PostCompletionStats.
				continue
			}
		}

		trimmedResponse := response.CloneVT()
		if trimmedMetadata := trimmedResponse.GetResult().GetExecutionMetadata(); trimmedMetadata != nil {
			// Auxiliary metadata shouldn't be sent to bazel or saved in
			// the action cache.
			trimmedMetadata.AuxiliaryMetadata = nil
			// Don't send execution timelines to bazel or save them in the
			// action cache either.
			// TODO(bduffany): move these timelines to auxiliary metadata
			// and clean this up.
			if trimmedUsageStats := trimmedMetadata.GetUsageStats(); trimmedUsageStats != nil {
				trimmedUsageStats.Timeline = nil
			}
			if err := op.GetResponse().MarshalFrom(trimmedResponse); err != nil {
				return status.InternalErrorf("Failed to marshall trimmed response: %s", err)
			}
		}

		mu.Lock()
		lastOp = op
		taskID = op.GetName()
		stage = currentStage
		if taskID != "" {
			ctx = log.EnrichContext(ctx, log.ExecutionIDKey, taskID)
		} else {
			log.Warningf("Got empty name in operation. Operation=%v. RequestMetadata=%v", op, bazel_request.GetRequestMetadata(ctx))
		}
		mu.Unlock()

		log.CtxDebugf(ctx, "PublishOperation: stage: %s", stage)

		var auxMeta *espb.ExecutionAuxiliaryMetadata
		var properties *platform.Properties
		var action *repb.Action
		if stage == repb.ExecutionStage_COMPLETED && response != nil {
			auxMeta = new(espb.ExecutionAuxiliaryMetadata)
			ok, err := rexec.FindFirstAuxiliaryMetadata(response.GetResult().GetExecutionMetadata(), auxMeta)
			if err != nil {
				log.CtxWarningf(ctx, "Failed to parse ExecutionAuxiliaryMetadata: %s", err)
			} else if !ok {
				log.CtxInfof(ctx, "Failed to find ExecutionAuxiliaryMetadata. Executor is probably self-hosted and not updated since 2024-12-13.")
			}
			actionCASRN, err := digest.ParseUploadResourceName(taskID)
			if err != nil {
				return status.WrapErrorf(err, "Failed to parse taskID")
			}
			action, cmd, err = s.fetchActionAndCommand(ctx, actionCASRN)
			if err != nil {
				return status.UnavailableErrorf("Failed to fetch action and command: %s", err)
			}
			properties, err = platform.ParseProperties(&repb.ExecutionTask{Action: action, Command: cmd, PlatformOverrides: auxMeta.GetPlatformOverrides()})
			if err != nil {
				return status.InternalErrorf("Failed to parse platform properties: %s", err)
			}
			// Keep this close to, but before the cacheActionResult call: Since any action that can merge into this one
			// may specify skip_cache_lookup, we need to ensure that the result is not visible in the cache before the
			// action is merged. At the same time, we don't want the window between the calls to be too large to avoid
			// reducing the effectiveness of merging.
			deletePendingExecutionOnce()
			actionRN := digest.NewACResourceName(actionCASRN.GetDigest(), actionCASRN.GetInstanceName(), actionCASRN.GetDigestFunction())
			if err := s.cacheActionResult(ctx, actionRN, trimmedResponse, action); err != nil {
				return status.UnavailableErrorf("Error uploading action result: %s", err.Error())
			}
			if err := s.markTaskComplete(ctx, actionRN, response, auxMeta, action, cmd, properties, flushExecutionsOnEOF); err != nil {
				// Errors updating the router or recording usage are non-fatal.
				log.CtxErrorf(ctx, "Could not update post-completion metadata: %s", err)
			}

			recordResponseMetrics(response, auxMeta, s.getGroupIDForMetrics(ctx))
		}
		data, err := proto.Marshal(op)
		if err != nil {
			return status.InternalErrorf("Failed to marshal Operation: %s", err)
		}
		if err := s.streamPubSub.Publish(ctx, s.pubSubChannelForExecutionID(taskID), base64.StdEncoding.EncodeToString(data)); err != nil {
			log.CtxWarningf(ctx, "Error publishing task on stream pubsub: %s", err)
			return status.InternalErrorf("Error publishing task %q on stream pubsub: %s", taskID, err)
		}

		if stage == repb.ExecutionStage_COMPLETED {
			err := func() error {
				mu.Lock()
				defer mu.Unlock()

				if err := s.updateExecution(ctx, taskID, stage, response, auxMeta, properties, action, cmd); err != nil {
					log.CtxErrorf(ctx, "PublishOperation: error updating execution: %s", err)
					return status.WrapErrorf(err, "failed to update execution %q", taskID)
				}
				if !flushExecutionsOnEOF {
					if _, err := s.flushExecutionToOLAP(ctx, taskID); err != nil {
						log.CtxErrorf(ctx, "failed to flush execution %q to clickhouse: %s", taskID, err)
					}
				}
				return nil
			}()
			if err != nil {
				return err
			}

			if response != nil {
				// TODO(vanja) should this be done when the executor got a
				// cache hit?
				if err := s.cacheExecuteResponse(ctx, taskID, response); err != nil {
					log.CtxErrorf(ctx, "Failed to cache execute response: %s", err)
				}
			}
		}
	}
}

// records prometheus metrics about the response + metadata sizes.
func recordResponseMetrics(rsp *repb.ExecuteResponse, auxMD *espb.ExecutionAuxiliaryMetadata, groupID string) {
	if timeline := rsp.GetResult().GetExecutionMetadata().GetUsageStats().GetTimeline(); timeline != nil {
		metrics.RemoteExecutionResourceUsageTimelineMetadataSizeBytes.With(prometheus.Labels{
			metrics.GroupID: groupID,
		}).Observe(float64(proto.Size(timeline)))
	}
	if inputFetchMetadata := auxMD.GetInputFetchDetailedStats(); inputFetchMetadata != nil {
		metrics.RemoteExecutionInputDownloadBitmapMetadataSizeBytes.With(prometheus.Labels{
			metrics.GroupID: groupID,
		}).Observe(float64(proto.Size(inputFetchMetadata)))
	}
}

// shouldGrantRBECacheWrite reports whether the task's API key relies on
// RBE_CACHE_WRITE and the PublishOperation caller presents a valid
// REGISTER_EXECUTOR API key for the task's group or the shared executor pool.
func (s *ExecutionServer) shouldGrantRBECacheWrite(ctx context.Context) bool {
	c, err := claims.ClaimsFromContext(ctx)
	if err != nil || c.HasCapability(capability.Capability_CACHE_WRITE) || !c.HasCapability(capability.Capability_RBE_CACHE_WRITE) {
		return false
	}
	vals := metadata.ValueFromIncomingContext(ctx, authutil.ExecutorAPIKeyHeader)
	auth := s.env.GetAuthenticator()
	if auth == nil || len(vals) != 1 || vals[0] == "" {
		return false
	}
	execUser, err := auth.AuthenticatedUser(auth.AuthContextFromAPIKey(ctx, vals[0]))
	if err != nil || !execUser.HasCapability(capability.Capability_REGISTER_EXECUTOR) {
		return false
	}
	execGroup := execUser.GetGroupID()
	if execGroup == "" {
		return false
	}
	if execGroup == c.GetGroupID() {
		return true
	}
	ss := s.env.GetSchedulerService()
	return ss != nil && execGroup == ss.GetSharedExecutorPoolGroupID()
}

// cacheExecuteResponse caches the ExecuteResponse so that the client can see
// the exact response that was originally returned to Bazel.
func (s *ExecutionServer) cacheExecuteResponse(ctx context.Context, taskID string, response *repb.ExecuteResponse) error {
	taskRN, err := digest.ParseUploadResourceName(taskID)
	if err != nil {
		return err
	}

	// Store the response as an AC entry so that we don't have to explicitly
	// store the digest anywhere. The key is the hash of the task ID, and the
	// value is an ActionResult with stdout_raw set to the marshaled
	// ExecuteResponse.
	d, err := digest.Compute(strings.NewReader(taskID), taskRN.GetDigestFunction())
	if err != nil {
		return err
	}
	arn := digest.NewACResourceName(d, taskRN.GetInstanceName(), taskRN.GetDigestFunction())

	RedactCachedExecuteResponse(ctx, response)
	b, err := proto.Marshal(response)
	if err != nil {
		return err
	}
	ar := &repb.ActionResult{StdoutRaw: b}

	return cachetools.UploadActionResult(ctx, s.actionCacheClient, arn, ar)
}

// storeUsedInputsDigest stores the used inputs mask digest under an action
// cache resource name for the first output path in cmd. The app sends that
// resource name for tasks with a matching first output path so the executor can
// fetch the mask.
//
// This write is done on the app so that we can store the used inputs mask in
// the AC even if the execution claims do not have AC write permissions.
//
// TODO: This AC write works for RBE-only keys but not CAS-only keys. Make it
// work for CAS-only keys as well.
func (s *ExecutionServer) storeUsedInputsDigest(ctx context.Context, taskID string, cmd *repb.Command, usedInputsDigest *repb.Digest) error {
	outputPath := primaryOutputPath(cmd)
	if outputPath == "" {
		return nil
	}
	taskRN, err := digest.ParseUploadResourceName(taskID)
	if err != nil {
		return err
	}
	arn, err := usedInputsResourceName(ctx, outputPath, taskRN.GetInstanceName(), taskRN.GetDigestFunction())
	if err != nil {
		return err
	}

	ar := &repb.ActionResult{
		OutputFiles: []*repb.OutputFile{{Path: "used_inputs", Digest: usedInputsDigest}},
	}
	// Unset invocation ID metadata so that this request doesn't affect
	// invocation-level cache stats.
	ctx = bazel_request.WithoutInvocationID(ctx)
	return cachetools.UploadActionResult(ctx, s.actionCacheClient, arn, ar)
}

func (s *ExecutionServer) cacheActionResult(ctx context.Context, actionResourceName *digest.ACResourceName, response *repb.ExecuteResponse, action *repb.Action) error {
	if response.GetCachedResult() || action.GetDoNotCache() || response.GetStatus().GetCode() != 0 || response.GetResult().GetExitCode() != 0 {
		return nil
	}
	return cachetools.UploadActionResult(ctx, s.actionCacheClient, actionResourceName, response.GetResult())
}

// markTaskComplete contains logic to be run when the task is complete but
// before letting the client know that the task has completed.
//
// When flushExecutionsOnEOF is false (the legacy path, experiment off),
// usage is recorded here from the live ExecuteResponse + platform.Properties.
// When true, usage is recorded later by flushAndRecordUsage from the merged
// StoredExecution in Redis.
func (s *ExecutionServer) markTaskComplete(ctx context.Context, actionResourceName *digest.ACResourceName, executeResponse *repb.ExecuteResponse, auxMeta *espb.ExecutionAuxiliaryMetadata, action *repb.Action, cmd *repb.Command, properties *platform.Properties, flushExecutionsOnEOF bool) error {
	execErr := gstatus.ErrorProto(executeResponse.GetStatus())
	router := s.env.GetTaskRouter()
	if router != nil && !executeResponse.GetCachedResult() {
		executorHostID := executeResponse.GetResult().GetExecutionMetadata().GetWorker()
		if execErr == nil && executeResponse.GetResult().GetExitCode() == 0 {
			router.MarkSucceeded(ctx, action, cmd, actionResourceName.GetInstanceName(), executorHostID)
		} else {
			router.MarkFailed(ctx, action, cmd, actionResourceName.GetInstanceName(), executorHostID)
		}
	}

	// Skip sizer and usage updates for teed work.
	if isTeedInstanceName(actionResourceName.GetInstanceName()) {
		return nil
	}

	if execErr == nil && executeResponse.GetResult().GetExitCode() == 0 {
		// TODO(vanja) should this be done when the executor got a cache hit?
		md := executeResponse.GetResult().GetExecutionMetadata()
		if err := s.taskSizer.Update(ctx, cmd, properties, md); err != nil {
			log.CtxWarningf(ctx, "Failed to update task size: %s", err)
		}
	} else if details, ok := oom.DetailsFromError(execErr); ok {
		// The task was killed by the executor OOM killer. Record a higher memory
		// estimate so that the task is scheduled with more memory if the client
		// retries it.
		md := executeResponse.GetResult().GetExecutionMetadata()
		if err := s.taskSizer.UpdateForOOM(ctx, cmd, properties, md.GetEstimatedTaskSize(), details.ObservedMemoryBytes); err != nil {
			log.CtxWarningf(ctx, "Failed to update task size after OOM: %s", err)
		}
	}

	if !flushExecutionsOnEOF {
		if err := s.updateUsage(ctx, executeResponse, auxMeta, properties); err != nil {
			// TODO(vanja) should this be done when the executor got a cache hit?
			log.CtxWarningf(ctx, "Failed to update usage for ExecuteResponse %+v: %s", executeResponse, err)
		}
	}

	return nil
}

func (s *ExecutionServer) updateUsage(ctx context.Context, executeResponse *repb.ExecuteResponse, auxMeta *espb.ExecutionAuxiliaryMetadata, plat *platform.Properties) error {
	ut := s.env.GetUsageTracker()
	if ut == nil {
		return nil
	}
	dur, err := executionDuration(executeResponse.GetResult().GetExecutionMetadata())
	if err != nil {
		// If the task encountered an error, it's somewhat expected that the
		// execution duration will be unset, so don't return an error. For
		// example, we may have failed to pull the image, so execution could not
		// even begin. Note that an error doesn't necessarily imply a missing
		// exec duration though; we may get a DeadlineExceeded error if the task
		// times out, but still get an exec duration.
		if execErr := gstatus.ErrorProto(executeResponse.GetStatus()); execErr != nil {
			return nil
		}
		return err
	}

	pool, err := s.env.GetSchedulerService().GetPoolInfo(ctx, plat.OS, plat.Arch, plat.Pool, plat.OriginalPool, plat.WorkflowID, plat.PoolType)
	if err != nil {
		return status.InternalErrorf("failed to determine executor pool: %s", err)
	}

	counts := &tables.UsageCounts{}
	setExecutionDuration(counts, dur, pool.IsSelfHosted, plat.OS)
	usg := executeResponse.GetResult().GetExecutionMetadata().GetUsageStats()
	if !pool.IsSelfHosted && usg.GetCpuNanos() > 0 {
		counts.CPUNanos = usg.GetCpuNanos()

		// If quota is exceeded, the next execution will be blocked.
		if qm := s.env.GetQuotaManager(); qm != nil {
			namespace := quota.GetSKUKey(sku.RemoteExecutionExecuteWorkerCPUNanos)
			withinQuota, err := qm.RecordUsage(ctx, namespace, counts.CPUNanos, false /* force */)
			if err != nil {
				log.CtxWarningf(ctx, "Failed to record CPU time quota usage: %s", err)
			} else if !withinQuota {
				log.CtxInfof(ctx, "CPU time quota exhausted after execution")
			}
		}
	}
	labels, olapLabels, err := usageutil.LabelsForUsageRecording(ctx, usageutil.ServerName())
	if err != nil {
		return status.WrapError(err, "compute usage labels")
	}
	var lastErr error
	if err := ut.Increment(ctx, labels, counts); err != nil {
		log.CtxWarningf(ctx, "Failed to increment usage: %s", err)
		lastErr = err
	}

	// Project the live ExecuteResponse + aux metadata onto a StoredExecution
	// so we can reuse incrementOLAPExecutionUsage's accounting logic. Only
	// the fields that function reads are populated; snapshot stats arrive
	// via a second COMPLETED that this code path doesn't merge. The
	// Estimated* fields come from md.EstimatedTaskSize — same source the
	// stored path uses (via fillExecutionFromActionMetadata, line 107-108).
	md := executeResponse.GetResult().GetExecutionMetadata()
	estimatedTaskSize := md.GetEstimatedTaskSize()
	execution := &repb.StoredExecution{
		Os:                     plat.OS,
		Arch:                   plat.Arch,
		SelfHosted:             pool.IsSelfHosted,
		EffectiveIsolationType: auxMeta.GetIsolationType(),
		CpuNanos:               counts.CPUNanos,
		PeakMemoryBytes:        usg.GetPeakMemoryBytes(),
		RequestedComputeUnits:  plat.EstimatedComputeUnits,
		RequestedMilliCpu:      plat.EstimatedMilliCPU,
		RequestedMemoryBytes:   plat.EstimatedMemoryBytes,
		RequestedFreeDiskBytes: plat.EstimatedFreeDiskBytes,
		EstimatedMilliCpu:      estimatedTaskSize.GetEstimatedMilliCpu(),
		EstimatedMemoryBytes:   estimatedTaskSize.GetEstimatedMemoryBytes(),
		EstimatedFreeDiskBytes: estimatedTaskSize.GetEstimatedFreeDiskBytes(),
	}
	if err := incrementOLAPExecutionUsage(ctx, ut, olapLabels, execution, dur); err != nil {
		log.CtxWarningf(ctx, "Failed to increment OLAP usage: %s", err)
		lastErr = err
	}

	return lastErr
}

// updateUsageAndQuotaFromStoredExecution records usage and quota from a merged
// StoredExecution read out of Redis by flushExecutionToOLAP.
// If cmd is unavailable on a retried stream, quota recording is skipped.
func (s *ExecutionServer) updateUsageAndQuotaFromStoredExecution(ctx context.Context, execution *repb.StoredExecution, cmd *repb.Command) error {
	executionDuration, err := executionDurationFromStored(execution)
	if err != nil {
		// If the task encountered an error, it's somewhat expected that the
		// execution duration will be unset, so don't return an error. For
		// example, we may have failed to pull the image, so execution could not
		// even begin. Note that an error doesn't necessarily imply a missing
		// exec duration though; we may get a DeadlineExceeded error if the task
		// times out, but still get an exec duration.
		if execution.GetStatusCode() != 0 {
			return nil
		}
		return err
	}

	counts := &tables.UsageCounts{}
	setExecutionDuration(counts, executionDuration, execution.GetSelfHosted(), execution.GetOs())
	if !execution.GetSelfHosted() {
		if execution.GetCpuNanos() > 0 {
			counts.CPUNanos = execution.GetCpuNanos()
		}

		// If quota is exceeded, the next execution will be blocked.
		if qm := s.env.GetQuotaManager(); qm != nil {
			namespace := quota.GetSKUKey(sku.RemoteExecutionExecuteWorkerCPUNanos)
			quantity := counts.CPUNanos
			force := false
			if platform.IsCIRunnerCommand(cmd) {
				// The merged StoredExecution includes snapshot saving, so charge execution
				// and pause time together.
				totalDuration := executionDuration + time.Duration(max(execution.GetPauseDurationUsec(), 0))*time.Microsecond
				namespace = quota.RemoteRunnerComputeNamespace
				quantity = int64(fixedComputeUnits(execution) * float64(totalDuration.Nanoseconds()))
				force = enableWorkflowsQuota.Get(ctx)
			}
			if quantity > 0 {
				withinQuota, err := qm.RecordUsage(ctx, namespace, quantity, force)
				if err != nil {
					log.CtxWarningf(ctx, "Failed to record execution quota usage for %q: %s", namespace, err)
				} else if !withinQuota {
					log.CtxInfof(ctx, "Execution quota %q exhausted after execution", namespace)
				}
			}
		}
	}
	ut := s.env.GetUsageTracker()
	if ut == nil {
		return nil
	}
	labels, olapLabels, err := usageutil.LabelsForUsageRecording(ctx, usageutil.ServerName())
	if err != nil {
		return status.WrapError(err, "compute usage labels")
	}
	var lastErr error
	if err := ut.Increment(ctx, labels, counts); err != nil {
		log.CtxWarningf(ctx, "Failed to increment usage: %s", err)
		lastErr = err
	}
	if err := incrementOLAPExecutionUsage(ctx, ut, olapLabels, execution, executionDuration); err != nil {
		log.CtxWarningf(ctx, "Failed to increment OLAP usage: %s", err)
		lastErr = err
	}
	return lastErr
}

func incrementOLAPExecutionUsage(ctx context.Context, ut interfaces.UsageTracker, baseLabels sku.Labels, execution *repb.StoredExecution, duration time.Duration) error {
	executionLabels := make(sku.Labels, len(baseLabels)+4)
	maps.Copy(executionLabels, baseLabels)
	isolationLabel := sku.GetIsolationTypeLabel(execution.GetEffectiveIsolationType())
	executionLabels[sku.OS] = sku.GetOSLabel(execution.GetOs())
	executionLabels[sku.Arch] = sku.GetArchLabel(execution.GetArch())
	executionLabels[sku.SelfHosted] = sku.GetSelfHostedLabel(execution.GetSelfHosted())
	executionLabels[sku.IsolationType] = isolationLabel
	memoryGBNanos := int64(float64(execution.GetPeakMemoryBytes()) * float64(duration.Nanoseconds()) / 1e9)
	executionCounts := map[sku.SKU]int64{
		sku.RemoteExecutionExecuteWorkerCPUNanos:      execution.GetCpuNanos(),
		sku.RemoteExecutionExecuteWorkerDurationNanos: duration.Nanoseconds(),
		sku.RemoteExecutionExecuteWorkerMemoryGBNanos: memoryGBNanos,
	}
	if isolationLabel == string(platform.FirecrackerContainerType) || execution.GetRequestedComputeUnits() > 0 {
		// Fixed compute
		computeUnits := fixedComputeUnits(execution)
		executionCounts[sku.RemoteExecutionExecuteFixedComputeNanos] = int64(computeUnits * float64(duration.Nanoseconds()))
	} else {
		// Flexible compute
		computeUnits := max(
			tasksize.CpuComputeUnits(execution.GetEstimatedMilliCpu()),
			tasksize.MemoryComputeUnits(execution.GetEstimatedMemoryBytes()),
			tasksize.DiskComputeUnits(execution.GetEstimatedFreeDiskBytes()),
		)
		executionCounts[sku.RemoteExecutionExecuteFlexibleComputeNanos] = int64(computeUnits * float64(duration.Nanoseconds()))
	}
	if execution.GetSnapshotSavedRemotely() {
		executionCounts[sku.RemoteExecutionExecuteRemoteSnapshotSavedBytes] = execution.GetSnapshotSavedBytes()
	} else if execution.GetSnapshotSavedLocally() {
		// Charge for local saves only if the snapshot was saved locally and not
		// remotely, because remote implies local.
		executionCounts[sku.RemoteExecutionExecuteLocalSnapshotSavedBytes] = execution.GetSnapshotSavedBytes()
	}
	return ut.IncrementOLAP(ctx, executionLabels, executionCounts)
}

func fixedComputeUnits(execution *repb.StoredExecution) float64 {
	return max(
		execution.GetRequestedComputeUnits(),
		tasksize.CpuComputeUnits(execution.GetRequestedMilliCpu()),
		tasksize.MemoryComputeUnits(execution.GetRequestedMemoryBytes()),
		tasksize.DiskComputeUnits(execution.GetRequestedFreeDiskBytes()),
	)
}

func (s *ExecutionServer) fetchAction(ctx context.Context, actionResourceName *digest.CASResourceName) (*repb.Action, error) {
	actionBytes, err := s.cache.Get(ctx, actionResourceName.ToProto())
	if err != nil {
		if gstatus.Code(err) == gcodes.NotFound {
			err = digest.MissingDigestError(actionResourceName.GetDigest())
		}
		log.CtxWarningf(ctx, "Error fetching action: %s", err.Error())
		return nil, err
	}

	action := &repb.Action{}
	if err := proto.Unmarshal(actionBytes, action); err != nil {
		log.CtxWarningf(ctx, "Error fetching action: unmarshal: %s; bytes=%s", err, debugUserInputBytes(actionBytes))
		return nil, fmt.Errorf("unmarshal action: %w", err)
	}
	return action, nil
}

func (s *ExecutionServer) fetchCommand(ctx context.Context, actionResourceName *digest.CASResourceName, action *repb.Action) (*repb.Command, error) {
	cmdDigest := action.GetCommandDigest()
	cmdInstanceNameDigest := digest.NewCASResourceName(cmdDigest, actionResourceName.GetInstanceName(), actionResourceName.GetDigestFunction())
	cmd := &repb.Command{}
	if err := cachetools.ReadProtoFromCAS(ctx, s.cache, cmdInstanceNameDigest, cmd); err != nil {
		if gstatus.Code(err) == gcodes.NotFound {
			err = digest.MissingDigestError(actionResourceName.GetDigest())
		}
		log.CtxWarningf(ctx, "Error fetching command: %s", err.Error())
		return nil, err
	}
	return cmd, nil
}

func (s *ExecutionServer) fetchActionAndCommand(ctx context.Context, actionResourceName *digest.CASResourceName) (*repb.Action, *repb.Command, error) {
	action, err := s.fetchAction(ctx, actionResourceName)
	if err != nil {
		return nil, nil, err
	}
	cmd, err := s.fetchCommand(ctx, actionResourceName, action)
	if err != nil {
		return nil, nil, err
	}
	return action, cmd, nil
}

func RedactCachedExecuteResponse(ctx context.Context, rsp *repb.ExecuteResponse) {
	md := rsp.GetResult().GetExecutionMetadata()
	for _, auxAny := range md.GetAuxiliaryMetadata() {
		if auxAny.MessageIs(&espb.ExecutionAuxiliaryMetadata{}) {
			redactExecutionAuxiliaryMetadata(ctx, auxAny)
		}
	}
}

func redactExecutionAuxiliaryMetadata(ctx context.Context, auxAny *anypb.Any) {
	md := &espb.ExecutionAuxiliaryMetadata{}
	if err := auxAny.UnmarshalTo(md); err != nil {
		log.CtxErrorf(ctx, "Failed to unmarshal ExecutionAuxiliaryMetadata: %s", err)
		return
	}

	// Redact platform overrides.
	overrides := md.GetPlatformOverrides().GetProperties()
	for _, p := range overrides {
		name := strings.ToLower(p.GetName())
		if strings.Contains(name, "password") || strings.Contains(name, "username") || strings.Contains(name, "env-overrides") {
			p.Value = "<REDACTED>"
		}
	}

	if err := auxAny.MarshalFrom(md); err != nil {
		log.CtxErrorf(ctx, "Failed to marshal ExecutionAuxiliaryMetadata: %s", err)
	}
}

func executionDuration(md *repb.ExecutedActionMetadata) (time.Duration, error) {
	if err := md.GetWorkerStartTimestamp().CheckValid(); err != nil {
		return 0, err
	}
	if err := md.GetWorkerCompletedTimestamp().CheckValid(); err != nil {
		return 0, err
	}
	start := md.GetWorkerStartTimestamp().AsTime()
	end := md.GetWorkerCompletedTimestamp().AsTime()
	dur := end.Sub(start)
	if dur <= 0 {
		return 0, status.InternalErrorf("Execution duration is <= 0")
	}
	return dur, nil
}

func setExecutionDuration(counts *tables.UsageCounts, duration time.Duration, isSelfHosted bool, os string) {
	if duration < 0 {
		return
	}
	if isSelfHosted {
		if os == platform.LinuxOperatingSystemName {
			counts.SelfHostedLinuxExecutionDurationUsec += duration.Microseconds()
		} else if os == platform.DarwinOperatingSystemName {
			counts.SelfHostedMacExecutionDurationUsec += duration.Microseconds()
		}
	} else {
		if os == platform.LinuxOperatingSystemName {
			counts.LinuxExecutionDurationUsec += duration.Microseconds()
		} else if os == platform.DarwinOperatingSystemName {
			counts.MacExecutionDurationUsec += duration.Microseconds()
		}
	}
}

func executionDurationFromStored(execution *repb.StoredExecution) (time.Duration, error) {
	startUsec := execution.GetWorkerStartTimestampUsec()
	endUsec := execution.GetWorkerCompletedTimestampUsec()
	if startUsec == 0 || endUsec == 0 {
		return 0, status.InternalErrorf("Execution worker timestamps not set")
	}
	dur := time.UnixMicro(endUsec).Sub(time.UnixMicro(startUsec))
	if dur <= 0 {
		return 0, status.InternalErrorf("Execution duration is <= 0")
	}
	return dur, nil
}

func (s *ExecutionServer) Cancel(ctx context.Context, invocationID string) error {
	ctx, err := prefix.AttachUserPrefixToContext(ctx, s.authenticator)
	if err != nil {
		return err
	}

	ids, err := s.getInProgressExecutionIDsForInvocation(ctx, invocationID)
	if err != nil {
		return status.InternalErrorf("get in-progress execution IDs for invocation %q: %s", invocationID, err)
	}
	log.CtxInfof(ctx, "Cancelling invocation %q with %v in-progress executions", invocationID, len(ids))
	numCancelled := 0
	for _, id := range ids {
		ctx := log.EnrichContext(ctx, log.ExecutionIDKey, id)

		rn, err := digest.ParseUploadResourceName(id)
		if err == nil {
			merged, err := action_merger.CheckMerged(ctx, s.rdb, rn)
			if err != nil {
				log.CtxWarningf(ctx, "Error checking merge status of %q: %s", id, err)
			}
			// Don't cancel execution if it has been merged against.
			if merged {
				log.CtxInfof(ctx, "Skip cancellation for %q as it has been merged against.", id)
				continue
			}
		} else {
			log.CtxWarningf(ctx, "could not parse execution ID %q: %s", id, err)
		}

		log.CtxInfof(ctx, "Cancelling execution %q due to user request for invocation %q", id, invocationID)
		cancelled, auxMeta, err := s.env.GetSchedulerService().CancelTask(ctx, id)
		if cancelled {
			numCancelled++
		}
		if err != nil {
			log.CtxWarningf(ctx, "Failed to cancel task %q: %s", id, err)
		}
		if err == nil && cancelled {
			err = s.MarkExecutionFailed(ctx, id, status.CanceledError("invocation cancelled"), auxMeta)
			if err != nil {
				log.CtxWarningf(ctx, "Could not mark execution %q as cancelled: %s", id, err)
			}
		}
	}
	log.CtxInfof(ctx, "Cancelled %d executions for invocation %s", numCancelled, invocationID)

	if numCancelled > 0 {
		inv, err := s.markInvocationAsDisconnected(ctx, invocationID)
		if err != nil {
			return status.WrapErrorf(err, "Could not mark invocation %q as disconnected", invocationID)
		}

		if inv.RunID != "" {
			childrenInvocationIDs, err := s.invocationDB.LookupChildInvocations(ctx, inv.RunID)
			if err != nil {
				return err
			}
			for _, childIID := range childrenInvocationIDs {
				if _, err := s.markInvocationAsDisconnected(ctx, childIID); err != nil {
					return status.WrapErrorf(err, "Could not mark child invocation %q as disconnected", childIID)
				}
			}
		}
	}

	return nil
}

func (s *ExecutionServer) markInvocationAsDisconnected(ctx context.Context, invocationID string) (*tables.Invocation, error) {
	inv, err := s.invocationDB.LookupInvocation(ctx, invocationID)
	if err != nil {
		return nil, err
	}

	// If the invocation has completed in the meantime, don't overwrite its
	// completed status.
	if inv.InvocationStatus == int64(invocation_status.InvocationStatus_PARTIAL_INVOCATION_STATUS) {
		if _, err := s.invocationDB.UpdateInvocation(ctx, &tables.Invocation{
			InvocationID:     invocationID,
			Attempt:          inv.Attempt,
			InvocationStatus: int64(invocation_status.InvocationStatus_DISCONNECTED_INVOCATION_STATUS),
		}); err != nil {
			return nil, err
		}
	}
	return inv, nil
}

func (s *ExecutionServer) getInProgressExecutionIDsForInvocation(ctx context.Context, invocationID string) ([]string, error) {
	var ids []string

	if *writeExecutionProgressStateToRedis {
		executions, err := s.executionCollector.GetInProgressExecutions(ctx, invocationID)
		if err != nil {
			log.CtxWarningf(ctx, "Failed to get in-progress executions for invocation %q: %s", invocationID, err)
		} else {
			for _, e := range executions {
				ids = append(ids, e.GetExecutionId())
			}
		}
	}

	if !s.writeExecutionsToPrimaryDB {
		if *writeExecutionProgressStateToRedis {
			return ids, nil
		}
		return nil, status.UnimplementedErrorf("could not get in-progress execution IDs for invocation: in-progressexecution storage is not configured")
	}

	rq := s.dbHandle.NewQuery(ctx, "execution_server_get_executions_for_invocation").Raw(
		`SELECT execution_id FROM "Executions" WHERE invocation_id = ? AND stage != ?`,
		invocationID,
		repb.ExecutionStage_COMPLETED)
	err := db.ScanEach(rq, func(ctx context.Context, e *tables.Execution) error {
		ids = append(ids, e.ExecutionID)
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)
	return ids, nil
}

// Returns a debug representation of user-provided bytes suitable for logging.
// The given bytes are middle-truncated if they are too long. The returned
// string is guaranteed to be ASCII but is not guaranteed to follow any specific
// format.
func debugUserInputBytes(b []byte) string {
	const maxLength = 128
	if len(b) <= maxLength {
		return strconv.QuoteToASCII(string(b))
	}
	n := maxLength / 2
	return strconv.QuoteToASCII(string(b[:n]) + "..." + strconv.QuoteToASCII(string(b[len(b)-n:])))
}
