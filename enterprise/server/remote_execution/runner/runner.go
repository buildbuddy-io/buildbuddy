package runner

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	mrand "math/rand/v2"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/auth"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/block_io"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/commandutil"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/container"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/execution_experiments"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/executor/oomkiller"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/executorplatform"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/filecache"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/oom"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/persistentworker"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/workspace"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/tasksize"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/ci_runner_util"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/oci"
	"github.com/buildbuddy-io/buildbuddy/server/cache/dirtools"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/cachetools"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/resources"
	"github.com/buildbuddy-io/buildbuddy/server/util/alert"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/background"
	"github.com/buildbuddy-io/buildbuddy/server/util/cdc"
	"github.com/buildbuddy-io/buildbuddy/server/util/disk"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/fspath"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/platform"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/tracing"
	"github.com/buildbuddy-io/buildbuddy/server/util/uuid"
	"github.com/docker/go-units"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/types/known/durationpb"

	espb "github.com/buildbuddy-io/buildbuddy/proto/execution_stats"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rnpb "github.com/buildbuddy-io/buildbuddy/proto/runner"
	scpb "github.com/buildbuddy-io/buildbuddy/proto/scheduler"
)

var (
	rootDirectory          = flag.String("executor.root_directory", "/tmp/buildbuddy/remote_build", "The root directory to use for build files.")
	hostRootDirectory      = flag.String("executor.host_root_directory", "", "Path on the host where the executor container root directory is mounted.")
	warmupTimeoutSecs      = flag.Int64("executor.warmup_timeout_secs", 120, "The default time (in seconds) to wait for an executor to warm up i.e. download the default docker image. Default is 120s")
	warmupDefaultImages    = flag.Bool("executor.warmup_default_images", false, "Whether to warm up default container images on executor startup.")
	warmupWorkflowImages   = flag.Bool("executor.warmup_workflow_images", false, "Whether to warm up the Linux workflow images (firecracker only).")
	warmupAdditionalImages = flag.Slice[string]("executor.warmup_additional_images", []string{}, "List of container images to warm up alongside the executor default images on executor start up.")
	maxRunnerCount         = flag.Int("executor.runner_pool.max_runner_count", 0, "Maximum number of recycled RBE runners that can be pooled at once. Defaults to a value derived from estimated CPU usage, max RAM, allocated CPU, and allocated memory.")

	runnerPoolMaxTotalMemoryUsage = flag.Int64("executor.runner_pool.max_total_memory_usage_bytes", 0, "Max total memory usage for pooled runners.")
	// How big a runner's workspace is allowed to get before we decide that it
	// can't be added to the pool and must be cleaned up instead.
	maxRunnerDiskSizeBytes    = flag.Int64("executor.runner_pool.max_runner_disk_size_bytes", 16e9, "Maximum disk size for a recycled runner; runners exceeding this threshold are not recycled. Defaults to 16GB.")
	runnerDiskUsageSampleRate = flag.Float64("executor.runner_pool.runner_disk_usage_sample_rate", 1.0, "Sample rate of runner disk usage. Setting this to a lower value can reduce CPU usage due to runner disk space checking, but may increase the risk of running out of disk space.")
	// How much memory a runner is allowed to use before we decide that it
	// can't be added to the pool and must be cleaned up instead.
	maxRunnerMemoryUsageBytes = flag.Int64("executor.runner_pool.max_runner_memory_usage_bytes", 0, "Maximum memory usage for a recycled runner; runners exceeding this threshold are not recycled.")
	podmanWarmupDefaultImages = flag.Bool("executor.podman.warmup_default_images", false, "Whether to warmup the default podman images or not.")
	ociWarmupDefaultImages    = flag.Bool("executor.oci.warmup_default_images", false, "Whether to warmup the default oci images or not.")
	resolveImageDigests       = flag.Bool("executor.resolve_image_digests", false, "Whether to resolve image names with tags to digests.")

	overlayfsEnabled = flag.Bool("executor.workspace.overlayfs_enabled", false, "Enable overlayfs support for anonymous action workspaces. ** UNSTABLE **")

	// workspacePoolIsolationTypes are the isolation types whose containers stop
	// all of the task's processes when the runner removes them.
	workspacePoolIsolationTypes = []platform.ContainerType{platform.DockerContainerType, platform.PodmanContainerType, platform.OCIContainerType, platform.FirecrackerContainerType}
)

const (
	// Runner states

	// initial means the container struct has been created but no actual container
	// has been created yet.
	initial state = iota
	// ready means the container is created and ready to run commands.
	ready
	// paused means the container is frozen and is eligible for addition to the
	// container pool.
	paused
	// removed means the container has been removed and cannot execute any more
	// commands.
	removed

	// How long to spend waiting for a runner to be removed before giving up.
	runnerCleanupTimeout = 30 * time.Second
	// Allowed time to spend trying to pause a runner and add it to the pool.
	runnerRecycleTimeout = 10 * time.Minute

	// Default value of maxRunnerMemoryUsageBytes.
	defaultMaxRunnerMemoryUsageBytes = 2e9 // 2GiB

	// Memory usage estimate multiplier for pooled runners, relative to the
	// default memory estimate for execution tasks.
	runnerMemUsageEstimateMultiplierBytes = 6.5

	// If a runner exceeds this percentage of its total memory or disk allocation,
	// it should not be recycled, because it may cause failures if it's reused
	maxRecyclableResourceUtilization = .99

	// Special file that actions can create in the workspace directory to
	// prevent the runner from being recycled.
	doNotRecycleMarkerFile = ".BUILDBUDDY_DO_NOT_RECYCLE"
	// Special file that actions can create in the workspace directory to
	// invalidate the snapshot the action was run in. This can be written
	// if the action detects that the snapshot was corrupted upon startup.
	invalidateSnapshotMarkerFile = ".BUILDBUDDY_INVALIDATE_SNAPSHOT"
)

func GetBuildRoot() string {
	return *rootDirectory
}

// WarmupConfig specifies an image to be warmed up, for a specific isolation
// type.
type WarmupConfig struct {
	// Image is the image to be warmed up, NOT including the "docker://"
	// prefix.
	Image string

	// Isolation is the workload isolation type. An empty string corresponds
	// to the default isolation type.
	Isolation string
}

// state indicates the current state of a taskRunner.
type state int32

func (s state) String() string {
	switch s {
	case initial:
		return "initial"
	case paused:
		return "paused"
	case ready:
		return "ready"
	case removed:
		return "removed"
	default:
		return "unknown"
	}
}

func (s state) ShortString() string {
	switch s {
	case initial:
		return "I"
	case paused:
		return "P"
	case ready:
		return "R"
	case removed:
		return "X"
	default:
		return "?"
	}
}

type runnerSlice []*taskRunner

func (rs runnerSlice) String() string {
	descriptions := make([]string, 0, len(rs))
	for _, r := range rs {
		descriptions = append(descriptions, r.String())
	}
	return "[" + strings.Join(descriptions, ", ") + "]"
}

type taskRunner struct {
	env environment.Env
	p   *pool

	// key controls which tasks can execute on this runner.
	key *rnpb.RunnerKey

	// metadata holds metadata about the runner.
	metadata *espb.RunnerMetadata

	// PlatformProperties holds the parsed platform properties for the last task
	// executed by this runner.
	PlatformProperties *platform.Properties
	// debugID is a short debug ID used to identify this runner in logs without
	// adding too much noise. It is not necessarily globally unique (see
	// metadata.RunnerId for a unique id), but is highly likely to be unique
	// within each executor.
	debugID string

	// Container is the handle on the container (possibly the bare /
	// NOP container) that is used to execute commands.
	Container *container.TracedCommandContainer
	// Workspace holds the data which is used by this runner.
	Workspace *workspace.Workspace
	// lazyInputs is whether the container fetches each input file when the
	// task first reads it. The workspace directory has no input files then.
	lazyInputs bool

	// task is the current task assigned to the runner.
	task         *repb.ExecutionTask
	usedInputsCh <-chan *repb.TreeMask
	// schedulingMetadata is the current task's scheduling metadata.
	schedulingMetadata *scpb.SchedulingMetadata
	// State is the current state of the runner as it pertains to reuse. It is
	// atomic because in some cases we want to print runner metadata for debug
	// purposes but without having to hold the pool lock.
	state atomic.Int32
	// containerPaused is whether the container is paused. When Get takes a
	// runner from the pool, the container stays paused until Run, so that
	// nothing in the container runs while the executor prepares the workspace
	// for the task.
	containerPaused bool
	// containerRemoved is whether the container has been removed. This can
	// happen before the runner is removed, if the container could not be paused
	// before uploading outputs.
	containerRemoved bool

	worker *persistentworker.Worker

	// Keeps track of whether or not we encountered any errors that make the runner non-reusable.
	doNotReuse bool

	// A function that is invoked after the runner is removed. Controlled by the
	// runner pool.
	removeCallback func()

	// Cached resource usage values from the last time the runner was added to
	// the pool.

	memoryUsageBytes int64
	diskUsageBytes   int64

	// measuredWorkspaceDiskUsageBytes is the disk usage of the workspace
	// measured during the recycle/cleanup path (see measureWorkspaceDiskUsage).
	// Reported via PostCompletionStats.
	measuredWorkspaceDiskUsageBytes int64
}

func (r *taskRunner) Metadata() *espb.RunnerMetadata {
	return r.metadata.CloneVT()
}

func (r *taskRunner) String() string {
	return fmt.Sprintf("%s:%s:%d:%s", r.debugID, r.getState().ShortString(), r.metadata.GetTaskNumber(), keyString(r.key))
}

func (r *taskRunner) setState(s state) {
	r.state.Store(int32(s))
}
func (r *taskRunner) getState() state {
	return state(r.state.Load())
}

func (r *taskRunner) pullCredentials() (oci.Credentials, error) {
	return oci.CredentialsFromProperties(r.PlatformProperties)
}

func (r *taskRunner) PrepareForTask(ctx context.Context) error {
	r.Workspace.SetTask(ctx, r.task)
	// Clean outputs for the current task if applicable, in case
	// those paths were written as read-only inputs in a previous action.
	if r.PlatformProperties.RecycleRunner {
		if err := r.Workspace.Clean(); err != nil {
			log.CtxErrorf(ctx, "Failed to clean workspace: %s", err)
			return err
		}
	}
	// Pull the container image before Run() is called, so that we don't
	// use up the whole exec ctx timeout with a slow container pull.
	creds, err := r.pullCredentials()
	if err != nil {
		return err
	}
	err = container.PullImageIfNecessary(
		ctx, r.env,
		r.Container, creds, r.PlatformProperties.ContainerImage,
		r.PlatformProperties.UseOCIFetcher,
	)
	if err != nil {
		// Pull failures that only the caller can fix (the registry denied
		// access, the image doesn't exist, the image ref is invalid) won't
		// succeed on retry. Report them as InvalidArgument so that clients
		// don't retry them and they aren't counted as executor failures.
		if !container.ShouldCountImagePullError(err) {
			return status.InvalidArgumentErrorf("Error pulling container: %s", err)
		}
		return status.UnavailableErrorf("Error pulling container: %s", err)
	}

	return nil
}

func fillStatsFromTransferInfo(ioStats *repb.IOStats, rxInfo *dirtools.TransferInfo) {
	ioStats.FileDownloadCount = rxInfo.FileCount
	ioStats.FileDownloadDurationUsec = rxInfo.TransferDuration.Microseconds()
	ioStats.FileDownloadSizeBytes = rxInfo.BytesTransferred
	ioStats.LocalCacheHits = rxInfo.LinkCount
	ioStats.LocalCacheLinkDuration = durationpb.New(rxInfo.LinkDuration)
}

func (r *taskRunner) DownloadInputs(ctx context.Context) error {
	rootInstanceDigest := digest.NewCASResourceName(
		r.task.GetAction().GetInputRootDigest(),
		r.task.GetExecuteRequest().GetInstanceName(),
		r.task.GetExecuteRequest().GetDigestFunction())
	// NOTE: If we switch this code path to download inputs incrementally from
	// GetTree instead of buffering the full GetTree response from the server,
	// the downloadsBitmap implementation will probably break. The
	// implementation currently depends on the tree being fully buffered in
	// memory, in order for the bitmap indexes to be
	// deterministic (so that they can be interpreted properly by both clients
	// and servers)
	inputTree, err := cachetools.GetAndMaybeCacheTreeFromRootDirectoryDigest(
		ctx, r.env.GetContentAddressableStorageClient(), rootInstanceDigest, r.env.GetFileCache(), r.env.GetByteStreamClient())
	if err != nil {
		return status.WrapError(err, "could not get input tree")
	}

	r.Workspace.InputFetchMask = nil
	if r.usedInputsCh != nil {
		_, span := tracing.StartNamedSpan(ctx, "WaitForUsedInputs")
		r.Workspace.InputFetchMask = <-r.usedInputsCh
		span.End()
	}
	layout := &container.FileSystemLayout{
		RemoteInstanceName: r.task.GetExecuteRequest().GetInstanceName(),
		DigestFunction:     r.task.GetExecuteRequest().GetDigestFunction(),
		Inputs:             inputTree,
		WorkingDirectory:   r.task.GetCommand().GetWorkingDirectory(),
		OutputDirectories:  r.task.GetCommand().GetOutputDirectories(),
		OutputFiles:        r.task.GetCommand().GetOutputFiles(),
		OutputPaths:        r.task.GetCommand().GetOutputPaths(),
	}

	if r.PlatformProperties.EnableVFS || r.lazyInputs {
		// Unlike other "container" implementations, for Firecracker VFS is
		// mounted inside the guest VM so we need to pass the layout information
		// to the implementation. Firecracker also serves lazy inputs from the
		// layout.
		if vm, ok := r.Container.Delegate.(container.VM); ok {
			vm.SetTaskFileSystemLayout(layout)
		}
	}
	err = r.Workspace.DownloadInputs(ctx, layout)
	if err != nil {
		return err
	}
	if err := r.Workspace.CreateOutputDirs(); err != nil {
		return status.UnavailableErrorf("Error creating output directory: %s", err)
	}
	if platform.IsCIRunner(r.task.GetCommand(), platform.GetProto(r.task.GetAction(), r.task.GetCommand())) &&
		!ci_runner_util.CanInitFromCache(r.PlatformProperties.OS, r.PlatformProperties.Arch) {
		if err := r.Workspace.AddRemoteRunnerBinaries(ctx); err != nil {
			return err
		}
	}
	return nil
}

// killableTask registers a running task with the OOM killer.
type killableTask struct {
	r         *taskRunner
	startedAt time.Time
	cancel    context.CancelCauseFunc
}

func (k *killableTask) State(ctx context.Context) (*oomkiller.TaskState, error) {
	memBytes, err := k.r.Container.UnreclaimableHostMemoryBytes(ctx)
	if err != nil {
		return nil, err
	}
	var memoryBytes int64
	if memBytes != nil {
		memoryBytes = *memBytes
	}
	return &oomkiller.TaskState{
		EstimatedMemoryBytes:    k.r.schedulingMetadata.GetTaskSize().GetEstimatedMemoryBytes(),
		GroupID:                 k.r.schedulingMetadata.GetTaskGroupId(),
		InvocationID:            k.r.task.GetInvocationId(),
		ExecutionID:             k.r.task.GetExecutionId(),
		RemoteExecutionPriority: k.r.schedulingMetadata.GetPriority(),
		StartedAt:               k.startedAt,
		UsageStats:              &repb.UsageStats{MemoryBytes: memoryBytes},
		Active:                  true,
	}, nil
}

func (k *killableTask) Kill(ctx context.Context, err error) {
	k.cancel(err)
}

func (k *killableTask) String() string {
	return k.r.String()
}

// Run runs the task that is currently bound to the command runner.
func (r *taskRunner) Run(ctx context.Context, ioStats *repb.IOStats) (res *interfaces.CommandResult) {
	start := time.Now()
	if r.p.oomKiller != nil {
		var cancel context.CancelCauseFunc
		ctx, cancel = context.WithCancelCause(ctx)
		defer cancel(nil)
		killable := &killableTask{
			r:         r,
			startedAt: start,
			cancel:    cancel,
		}
		unregister := r.p.oomKiller.Register(ctx, killable)
		defer unregister()
	}
	defer func() {
		// res is nil only while a panic is unwinding; let it propagate
		// unmasked instead of panicking again on a nil dereference.
		if res == nil {
			return
		}
		// Discard nonsensical PSI full-stall durations which are greater
		// than the execution duration by a significant amount.
		// See https://bugzilla.kernel.org/show_bug.cgi?id=219194
		// TL;DR: very rarely, a kernel bug causes UINT32_MAX to be reported
		// instead of the actual value.
		// Also, skip recycling in this case, because the nonsensical result
		// will persist across tasks.
		runDuration := time.Since(start)
		stats := res.UsageStats
		const psiCheckDurationThreshold = 1 * time.Second
		// TODO(bduffany): remove this durationThreshold. This is needed because
		// we technically track stats for slightly longer than the execution
		// stage, because we reset the stats baseline relative to the last
		// measurement, not the current value at the start of the execution. We
		// should fix TrackExecution to take an initial baseline measurement
		// instead, but need to fix some container implementations to support
		// it. Podman in particular runs into a deadlock if we try to do this.
		if cpuStallDuration := time.Duration(stats.GetCpuPressure().GetFull().GetTotal()) * time.Microsecond; cpuStallDuration > runDuration && cpuStallDuration > psiCheckDurationThreshold {
			log.CtxWarningf(ctx, "Discarding CPU PSI stats: full-stall duration %s exceeds execution duration %s", cpuStallDuration, runDuration)
			stats.CpuPressure = nil
			res.DoNotRecycle = true
		}
		if memStallDuration := time.Duration(stats.GetMemoryPressure().GetFull().GetTotal()) * time.Microsecond; memStallDuration > runDuration && memStallDuration > psiCheckDurationThreshold {
			log.CtxWarningf(ctx, "Discarding memory PSI stats: full-stall duration %s exceeds execution duration %s", memStallDuration, runDuration)
			stats.MemoryPressure = nil
			res.DoNotRecycle = true
		}
		if ioStallDuration := time.Duration(stats.GetIoPressure().GetFull().GetTotal()) * time.Microsecond; ioStallDuration > runDuration && ioStallDuration > psiCheckDurationThreshold {
			log.CtxWarningf(ctx, "Discarding IO PSI stats: full-stall duration %s exceeds execution duration %s", ioStallDuration, runDuration)
			stats.IoPressure = nil
			res.DoNotRecycle = true
		}
		if slices.Contains(r.PlatformProperties.RunnerCrashedExitCodes, res.ExitCode) {
			log.CtxInfof(ctx, "Exit code is in runner-crashed-exit-codes list %v - not recycling", r.PlatformProperties.RunnerCrashedExitCodes)
			res.DoNotRecycle = true
		}
		if slices.Contains(r.PlatformProperties.TransientErrorExitCodes, res.ExitCode) {
			res.Error = status.UnavailableErrorf("command exited with code %d (listed in transient-error-exit-codes)", res.ExitCode)
			// Clear the exit code - should either return an exit code or an
			// error but not both.
			res.ExitCode = commandutil.NoExitCode
		}

		// Allow tasks to create a special file to skip recycling.
		exists, err := disk.FileExists(ctx, filepath.Join(r.Workspace.Path(), doNotRecycleMarkerFile))
		if err != nil {
			log.CtxWarningf(ctx, "Failed to check existence of %s: %s", doNotRecycleMarkerFile, err)
		} else if exists {
			log.CtxInfof(ctx, "Action created %q file in workspace root; not recycling", doNotRecycleMarkerFile)
			res.DoNotRecycle = true
		} else {
			exists, err = disk.FileExists(ctx, filepath.Join(r.Workspace.Path(), invalidateSnapshotMarkerFile))
			if err != nil {
				log.CtxWarningf(ctx, "Failed to check existence of %s: %s", invalidateSnapshotMarkerFile, err)
			} else if exists {
				log.CtxInfof(ctx, "Action created %q file in workspace root; not recycling", invalidateSnapshotMarkerFile)
				res.DoNotRecycle = true
			}
		}

		// If a VFS (FUSE) download failed, always return that as the command
		// error so that the task can be retried (even if the task ignored the
		// FS error and succeeded, it may have produced an incorrect result).
		if err := r.Workspace.VFSError(); err != nil {
			res.Error = err
			res.ExitCode = commandutil.NoExitCode
		}

		// If the task reported an error, and it was OOM-killed, make sure to
		// return the OOM error as the effective task error.
		if oomErr := context.Cause(ctx); res.Error != nil && oom.IsError(oomErr) {
			res.Error = oomErr
			res.ExitCode = commandutil.NoExitCode
			res.DoNotRecycle = true
		}
	}()

	wsPath := r.Workspace.Path()
	command := r.task.GetCommand()

	defer func() {
		txInfo, err := r.Workspace.TaskFinished()
		if err != nil {
			log.CtxWarningf(ctx, "failed to finish task: %s", err)
		}
		if txInfo != nil {
			fillStatsFromTransferInfo(ioStats, txInfo)
			if res != nil {
				res.InputFetchMetadata = txInfo.InputFetchMetadata
			}
		}
		if stats := r.Workspace.ComputeVFSStats(); stats != nil && res != nil {
			res.VfsStats = stats
		}
	}()

	if !r.PlatformProperties.RecycleRunner {
		// If the container is not recyclable, then use `Run` to walk through
		// the entire container lifecycle in a single step.
		// TODO: Remove this `Run` method and call lifecycle methods directly.
		creds, err := r.pullCredentials()
		if err != nil {
			return commandutil.ErrorResult(err)
		}
		return r.Container.Run(ctx, command, wsPath, creds)
	}

	// Get the container to "ready" state so that we can exec commands in it.
	r.p.mu.RLock()
	s := r.getState()
	r.p.mu.RUnlock()
	switch s {
	case initial:
		creds, err := r.pullCredentials()
		if err != nil {
			return commandutil.ErrorResult(err)
		}
		err = container.PullImageIfNecessary(
			ctx, r.env,
			r.Container, creds, r.PlatformProperties.ContainerImage,
			r.PlatformProperties.UseOCIFetcher,
		)
		if err != nil {
			return commandutil.ErrorResult(err)
		}
		if err := r.Container.Create(ctx, wsPath); err != nil {
			return commandutil.ErrorResult(err)
		}
		r.p.mu.Lock()
		r.setState(ready)
		r.p.mu.Unlock()
	case ready:
		if r.containerPaused {
			if err := r.Container.Unpause(ctx); err != nil {
				return commandutil.ErrorResult(status.UnavailableErrorf("unpause container: %s", err))
			}
			r.containerPaused = false
		}
	case removed:
		return commandutil.ErrorResult(status.UnavailableErrorf("Not starting new task since executor is shutting down"))
	default:
		return commandutil.ErrorResult(status.InternalErrorf("unexpected runner state %d; this should never happen", s))
	}

	if _, ok := persistentworker.Key(r.PlatformProperties, command.GetArguments()); ok {
		return r.sendPersistentWorkRequest(ctx, command)
	}

	execResult := r.Container.Exec(ctx, command, &interfaces.Stdio{})

	if r.hasMaxResourceUtilization(ctx, execResult.UsageStats) {
		r.doNotReuse = true
	}

	return execResult
}

// measureWorkspaceDiskUsage measures the disk space used by the task's
// workspace (buildroot) and stashes it so it can be reported via
// PostCompletionStats. It is called from the recycle/cleanup path (after the
// result has been returned to the client and before the workspace is cleaned
// up), so it doesn't add latency to task completion.
func (r *taskRunner) measureWorkspaceDiskUsage(ctx context.Context) {
	if !execution_experiments.MeasureWorkspaceDiskUsage.Get(ctx) {
		return
	}

	// VM runners report file system usage measured inside the VM. Their host's
	// workspace only holds the VM disk image, so they are skipped.
	if _, ok := r.Container.Delegate.(container.VM); ok {
		return
	}
	start := time.Now()
	usage, err := r.Workspace.DiskUsageBytes()
	if err != nil {
		log.CtxWarningf(ctx, "Failed to measure workspace disk usage: %s", err)
		return
	}
	metrics.RemoteExecutionBuildrootDiskUsageMeasurementDurationUsec.Observe(float64(time.Since(start).Microseconds()))
	r.measuredWorkspaceDiskUsageBytes = usage
}

func (r *taskRunner) GracefulTerminate(ctx context.Context) error {
	return r.Container.Signal(ctx, syscall.SIGTERM)
}

func (r *taskRunner) sendPersistentWorkRequest(ctx context.Context, command *repb.Command) *interfaces.CommandResult {
	// Mark the runner as doNotReuse until the task is completed without error.
	r.doNotReuse = true
	if r.worker == nil {
		log.CtxInfof(ctx, "Starting persistent worker")
		w, err := persistentworker.Start(r.env.GetServerContext(), r.Workspace, r.Container, r.PlatformProperties.PersistentWorkerProtocol, command)
		if err != nil {
			return commandutil.ErrorResult(status.WrapError(err, "start persistent worker"))
		}
		r.worker = w
	}
	res := r.worker.Exec(ctx, command)
	if res.Error == nil {
		r.doNotReuse = false
	}
	return res
}

func (r *taskRunner) UploadOutputs(ctx context.Context, ioStats *repb.IOStats, executeResponse *repb.ExecuteResponse, cmdResult *interfaces.CommandResult) error {
	if r.task.GetFastCdc_2020Params() != nil && execution_experiments.SpliceWithoutValidation.Get(ctx) {
		// SpliceWithoutValidation only makes sense for tasks instructed to use
		// chunking.
		ctx = cdc.ContextWithSpliceWithoutValidation(ctx)
	}
	// If the container can write to the host workspace, pause it so that nothing
	// in the container runs while the executor uploads outputs from the
	// workspace. Other containers are paused when the runner is added back to
	// the pool. Only runners in the ready state have a container that can be
	// paused.
	r.p.mu.RLock()
	s := r.getState()
	r.p.mu.RUnlock()
	if s == ready && !r.containerPaused && r.Container.ExecutionWritesHostWorkspace() {
		if err := r.Container.Pause(ctx); err != nil {
			// If pause failed (e.g. all processes have exited), remove
			// instead, and prevent recycling since the container cannot be
			// reused in this state.
			log.CtxWarningf(ctx, "Failed to pause container before uploading outputs, removing it instead: %s", err)
			r.doNotReuse = true
			if err := r.removeContainer(ctx); err != nil {
				return status.UnavailableErrorf("remove container: %s", err)
			}
		} else {
			r.containerPaused = true
		}
	}
	txInfo, err := r.Workspace.UploadOutputs(ctx, r.task.Command, executeResponse, cmdResult)
	if err != nil {
		return err
	}
	ioStats.FileUploadCount = txInfo.FileCount
	ioStats.FileUploadDurationUsec = txInfo.TransferDuration.Microseconds()
	ioStats.FileUploadSizeBytes = txInfo.BytesTransferred
	return nil
}

func (r *taskRunner) GetIsolationType() string {
	return r.PlatformProperties.WorkloadIsolationType
}

// PostCompletionStats returns observability data produced after Exec or Run
// have completed, including data gathered during the recycle/cleanup path.
func (r *taskRunner) PostCompletionStats() *espb.PostCompletionStats {
	stats := r.Container.PostCompletionStats()
	if r.measuredWorkspaceDiskUsageBytes > 0 {
		if stats == nil {
			stats = &espb.PostCompletionStats{}
		}
		stats.BuildrootDiskUsageBytes = r.measuredWorkspaceDiskUsageBytes
	}
	return stats
}

// shutdown runs any manual cleanup required to clean up processes before
// removing a runner from the pool. This has no effect for isolation types
// that fully isolate all processes started by the runner and remove them
// automatically via `Container.Remove`.
func (r *taskRunner) shutdown(ctx context.Context) error {
	r.p.mu.RLock()
	props := r.PlatformProperties
	r.p.mu.RUnlock()

	if props.WorkloadIsolationType != string(platform.BareContainerType) {
		return nil
	}

	if r.isCIRunner() {
		if err := r.cleanupCIRunner(ctx); err != nil {
			return err
		}
	}

	return nil
}

// removeContainer stops the persistent worker, if there is one, and removes
// the container, which kills any processes that are still running in it. It
// does nothing if the container was already removed.
func (r *taskRunner) removeContainer(ctx context.Context) error {
	if r.containerRemoved {
		return nil
	}
	errs := []error{}
	if r.worker != nil {
		if err := r.worker.Stop(); err != nil {
			errs = append(errs, err)
		}
	}
	if err := r.Container.Remove(ctx); err != nil {
		errs = append(errs, err)
	} else {
		r.containerRemoved = true
	}
	if len(errs) > 0 {
		return errSlice(errs)
	}
	return nil
}

func (r *taskRunner) Remove(ctx context.Context) error {
	r.p.mu.Lock()
	s := r.getState()
	r.setState(removed)
	r.p.mu.Unlock()
	if s == removed {
		return nil
	}

	if r.removeCallback != nil {
		defer r.removeCallback()
	}

	errs := []error{}
	if err := r.shutdown(ctx); err != nil {
		errs = append(errs, err)
	}
	if err := r.removeContainer(ctx); err != nil {
		errs = append(errs, err)
	}
	if r.containerRemoved {
		// Pool the workspace for later tasks, now that no container uses it.
		// Note: if we don't move the workspace to the pool dir here (e.g. if
		// the task is not eligible for pooling or if pooling fails), then
		// Remove below will remove the workspace at its original path.
		r.Workspace.ReturnToPool(ctx)
	}
	if err := r.Workspace.Remove(ctx); err != nil {
		errs = append(errs, err)
	}
	if len(errs) > 0 {
		return errSlice(errs)
	}
	return nil
}

func (r *taskRunner) RemoveWithTimeout(ctx context.Context) error {
	ctx, cancel := background.ExtendContextForFinalization(ctx, runnerCleanupTimeout)
	defer cancel()
	return r.Remove(ctx)
}

func (r *taskRunner) RemoveInBackground(ctx context.Context) {
	// TODO: Add to a cleanup queue instead of spawning a goroutine here.
	go func() {
		if err := r.RemoveWithTimeout(ctx); err != nil {
			log.Errorf("Failed to remove runner %s: %s", r.String(), err)
		}
	}()
}

// isCIRunner returns whether the task assigned to this runner is a BuildBuddy
// CI task.
func (r *taskRunner) isCIRunner() bool {
	r.p.mu.RLock()
	task := r.task
	r.p.mu.RUnlock()

	return platform.IsCIRunnerCommand(task.GetCommand())
}

func (r *taskRunner) cleanupCIRunner(ctx context.Context) error {
	// Run the currently assigned buildbuddy_ci_runner command, appending the
	// --shutdown_and_exit argument. We use this approach because we want to
	// preserve the configuration from the last run command, which may include the
	// configured Bazel path.
	cleanupCmd := r.task.GetCommand().CloneVT()
	cleanupCmd.Arguments = append(cleanupCmd.Arguments, "--shutdown_and_exit")

	res := commandutil.Run(ctx, cleanupCmd, r.Workspace.Path(), nil /*=statsListener*/, &interfaces.Stdio{})
	return res.Error
}

type PoolOptions struct {
	// ContainerProvider is an optional implementation overriding
	// newContainerImpl.
	ContainerProvider container.Provider

	// OOMKiller kills active tasks if the executor is running out of memory.
	OOMKiller oomkiller.Killer

	// CgroupParent is the parent cgroup under which all runner containers are
	// placed.
	CgroupParent string
}

type pool struct {
	env                environment.Env
	podID              string
	buildRoot          string
	caseInsensitiveFS  bool
	cgroupParent       string
	blockDevice        *block_io.Device
	cacheRoot          string
	overrideProvider   container.Provider
	oomKiller          oomkiller.Killer
	containerProviders map[platform.ContainerType]container.Provider
	// workspacePool holds finished tasks' workspaces for reuse, or is
	// nil if workspace reuse is disabled.
	workspacePool *workspace.Pool

	maxRunnerCount                 int
	maxTotalRunnerMemoryUsageBytes int64
	maxRunnerMemoryUsageBytes      int64
	maxRunnerDiskUsageBytes        int64

	// pendingRemovals keeps track of which runners are pending removal.
	pendingRemovals sync.WaitGroup

	mu             sync.RWMutex // protects(isShuttingDown), protects(runners)
	isShuttingDown bool
	// runners holds all runners managed by the pool.
	runners []*taskRunner

	resolver *oci.Resolver
}

func NewPool(env environment.Env, cacheRoot string, opts *PoolOptions) (*pool, error) {
	// Validate configured isolation types.
	if err := executorplatform.ValidateIsolationTypes(); err != nil {
		return nil, status.WrapError(err, "invalid configuration")
	}

	hc := env.GetHealthChecker()
	if hc == nil {
		return nil, status.FailedPreconditionError("Missing health checker")
	}
	podID, err := resources.GetK8sPodUID()
	if err != nil {
		return nil, status.FailedPreconditionErrorf("Failed to determine k8s pod ID: %s", err)
	}
	resolver, err := oci.NewResolver(env)
	if err != nil {
		return nil, status.InternalErrorf("Could not create OCI resolver: %s", err)
	}
	p := &pool{
		env:          env,
		podID:        podID,
		buildRoot:    *rootDirectory,
		cacheRoot:    cacheRoot,
		cgroupParent: opts.CgroupParent,
		oomKiller:    opts.OOMKiller,
		runners:      []*taskRunner{},
		resolver:     resolver,
	}
	if err := os.MkdirAll(p.buildRoot, fs.FileMode(0755)); err != nil {
		return nil, status.InternalErrorf("Failed to create build root directory %q: %s", p.buildRoot, err)
	}
	p.caseInsensitiveFS, err = fspath.IsCaseInsensitiveFS(p.buildRoot)
	if err != nil {
		return nil, status.InternalErrorf("test build root case sensitivity at path %q: %s", p.buildRoot, err)
	}
	p.workspacePool, err = workspace.NewPool(p.buildRoot)
	if err != nil {
		return nil, status.InternalErrorf("create workspace reuse pool: %s", err)
	}
	if opts.ContainerProvider != nil {
		p.overrideProvider = opts.ContainerProvider
	} else {
		providers := map[platform.ContainerType]container.Provider{}
		if err := p.registerContainerProviders(env.GetServerContext(), providers, executorplatform.GetExecutorProperties()); err != nil {
			return nil, err
		}
		if len(providers) == 0 {
			return nil, status.FailedPreconditionErrorf("no isolation types are enabled")
		}
		p.containerProviders = providers
	}

	dev, err := block_io.LookupDevice(*rootDirectory)
	if err != nil {
		log.Warningf("Failed to locate block device for build root directory %q - IO stats may not work properly: %s", *rootDirectory, err)
	} else {
		log.Infof("Detected block device %s from build root directory %q", dev, *rootDirectory)
		p.blockDevice = dev
	}

	p.setLimits()
	hc.RegisterShutdownFunction(p.Shutdown)
	return p, nil
}

func (p *pool) GetBuildRoot() string {
	return p.buildRoot
}

// Add pauses the runner and makes it available to be returned from the pool
// via Get.
//
// If an error is returned, the runner was not successfully added to the pool,
// and should be removed.
func (p *pool) Add(ctx context.Context, r *taskRunner) error {
	if err := p.add(ctx, r); err != nil {
		metrics.RunnerPoolFailedRecycleAttempts.With(prometheus.Labels{
			metrics.RunnerPoolFailedRecycleReason: err.Label,
		}).Inc()
		return err.Error
	}
	return nil
}

func (p *pool) checkAddPreconditions(r *taskRunner) *labeledError {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.isShuttingDown {
		return &labeledError{
			status.UnavailableError("pool is shutting down; new runners cannot be added."),
			"pool_shutting_down",
		}
	}
	// Note: shutdown can change the state to removed, so we need the lock to be
	// held for this check.
	if r.getState() != ready {
		alert.UnexpectedEvent("unexpected_runner_state", "Unexpected runner state %d during add()", r.getState())
		return &labeledError{
			status.InternalErrorf("unexpected runner state %d; this should never happen", r.getState()),
			"unexpected_runner_state",
		}
	}
	return nil
}

func (p *pool) add(ctx context.Context, r *taskRunner) *labeledError {
	if err := p.checkAddPreconditions(r); err != nil {
		return err
	}

	if !r.containerPaused {
		if err := r.Container.Pause(ctx); err != nil {
			return &labeledError{
				status.WrapError(err, "failed to pause container before adding to the pool"),
				"pause_failed",
			}
		}
		r.containerPaused = true
	}

	memBytes, err := r.Container.UnreclaimableHostMemoryBytes(ctx)
	if err != nil {
		return &labeledError{
			status.WrapError(err, "failed to read container memory usage"),
			"stats_failed",
		}
	}
	// If memory usage reporting is not implemented, use the configured
	// per-runner limit as a (very) rough estimate.
	memoryUsageBytes := p.maxRunnerMemoryUsageBytes
	if memBytes != nil {
		memoryUsageBytes = *memBytes
	}

	if memoryUsageBytes > p.maxRunnerMemoryUsageBytes {
		return &labeledError{
			status.ResourceExhaustedErrorf("runner memory usage of %d bytes exceeds limit of %d bytes", memoryUsageBytes, p.maxRunnerMemoryUsageBytes),
			"max_memory_exceeded",
		}
	}

	var diskUsageBytes int64
	if *runnerDiskUsageSampleRate >= 1.0 || mrand.Float64() < *runnerDiskUsageSampleRate {
		du, err := r.Workspace.DiskUsageBytes()
		if err != nil {
			return &labeledError{
				status.WrapError(err, "failed to compute runner disk usage"),
				"compute_disk_usage_failed",
			}
		}
		if du > p.maxRunnerDiskUsageBytes {
			return &labeledError{
				status.ResourceExhaustedErrorf("runner disk usage of %d bytes exceeds limit of %d bytes", du, p.maxRunnerDiskUsageBytes),
				"max_disk_usage_exceeded",
			}
		}
		diskUsageBytes = du
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	// The pool might have shut down while we were pausing the container. We don't
	// hold the lock while pausing since it is relatively slow, so need to re-check
	// whether the pool shut down here.
	if p.isShuttingDown {
		r.RemoveInBackground(ctx)
		return nil
	}

	if p.maxRunnerCount <= 0 {
		return &labeledError{
			status.InternalError("pool max runner count is <= 0; this should never happen"),
			"max_runner_count_zero",
		}
	}

	shouldEvict := func() (bool, string) {
		// If pooling this runner would put us over the max number of pooled
		// runners, we need to evict a runner.
		if p.maxRunnerCount > 0 && p.pausedRunnerCount()+1 > p.maxRunnerCount {
			return true, fmt.Sprintf("max runner count exceeded (max=%d)", p.maxRunnerCount)
		}
		// If pooling this runner would put us over the total memory limit,
		// we need to evict a runner.
		if p.maxTotalRunnerMemoryUsageBytes > 0 && p.pausedRunnerMemoryUsageBytes()+memoryUsageBytes > p.maxTotalRunnerMemoryUsageBytes {
			return true, fmt.Sprintf("max runner memory usage exceeded (max=%s)", units.BytesSize(float64(p.maxTotalRunnerMemoryUsageBytes)))
		}
		// Otherwise, we don't need to evict.
		return false, ""
	}
	for {
		evict, reason := shouldEvict()
		if !evict {
			break
		}
		// Evict the oldest (first) paused runner to make room for the new one.
		evictIndex := -1
		for i, r := range p.runners {
			if r.getState() == paused {
				evictIndex = i
				break
			}
		}
		if evictIndex == -1 {
			return &labeledError{
				status.InternalError("could not find runner to evict; this should never happen"),
				"evict_failed",
			}
		}

		r := p.runners[evictIndex]
		log.Infof("Evicting runner %s (%s)", r, reason)
		p.runners = append(p.runners[:evictIndex], p.runners[evictIndex+1:]...)

		metrics.RunnerPoolEvictions.Inc()
		metrics.RunnerPoolCount.Dec()
		metrics.RunnerPoolDiskUsageBytes.Sub(float64(r.diskUsageBytes))
		metrics.RunnerPoolMemoryUsageBytes.Sub(float64(r.memoryUsageBytes))

		r.RemoveInBackground(ctx)
	}

	// Shift this runner to the end of the list since we want to keep the list
	// sorted in increasing order of `Add` timestamp (per our LRU eviction policy).
	p.remove(r)
	p.runners = append(p.runners, r)

	// Cache resource usage values so we don't need to recompute them when
	// updating metrics upon removal.
	r.memoryUsageBytes = memoryUsageBytes
	r.diskUsageBytes = diskUsageBytes

	metrics.RunnerPoolDiskUsageBytes.Add(float64(r.diskUsageBytes))
	metrics.RunnerPoolMemoryUsageBytes.Add(float64(r.memoryUsageBytes))
	metrics.RunnerPoolCount.Inc()

	// Officially mark this runner paused and ready for reuse.
	r.setState(paused)

	return nil
}

func (p *pool) hostBuildRoot() string {
	// If host root dir is explicitly configured, prefer that.
	if *hostRootDirectory != "" {
		return filepath.Join(*hostRootDirectory, "remotebuilds")
	}
	if p.podID == "" {
		// Probably running on bare metal -- return the build root directly.
		return p.buildRoot
	}
	// Running on k8s -- return the path to the build root on the *host* node.
	// TODO(bduffany): Make this configurable in YAML, populating {{.PodID}} via template.
	// People might have conventions other than executor-data for the volume name + remotebuilds
	// for the build root dir.
	return fmt.Sprintf("/var/lib/kubelet/pods/%s/volumes/kubernetes.io~empty-dir/executor-data/remotebuilds", p.podID)
}

// resolveImageDigest replaces the ContainerImage property with an image name that includes a digest.
// This makes the ContainerImage property safe to use as a cache key.
func (p *pool) resolveImageDigest(ctx context.Context, props *platform.Properties) error {
	if props.ContainerImage == "" {
		return nil
	}
	creds, err := oci.CredentialsFromProperties(props)
	if err != nil {
		return err
	}
	imageNameWithDigest, err := p.resolver.ResolveImageDigest(ctx, props.ContainerImage, oci.RuntimePlatform(), creds)
	if err != nil {
		// As when pulling the image in PrepareForTask: failures that only the
		// caller can fix won't succeed on retry, so report them as
		// InvalidArgument.
		if !container.ShouldCountImagePullError(err) {
			return status.InvalidArgumentErrorf("Error resolving container image: %s", err)
		}
		return err
	}
	props.ContainerImage = imageNameWithDigest
	return nil
}

func (p *pool) warmupImage(ctx context.Context, cfg *WarmupConfig) error {
	start := time.Now()
	plat := &repb.Platform{
		Properties: []*repb.Platform_Property{
			{Name: "container-image", Value: platform.DockerPrefix + cfg.Image},
			{Name: "workload-isolation-type", Value: cfg.Isolation},
		},
	}
	task := &repb.ExecutionTask{
		Command: &repb.Command{
			Arguments: []string{"echo", "'warmup'"},
			Platform:  plat,
		},
	}
	platProps, err := platform.ParseProperties(task)
	if err != nil {
		return err
	}
	executorplatform.ApplyOverrides(ctx, p.env, executorplatform.GetExecutorProperties(), platProps, task)
	if *resolveImageDigests {
		if err := p.resolveImageDigest(ctx, platProps); err != nil {
			return err
		}
	}
	log.Infof("Warming up %s image %q", cfg.Isolation, platProps.ContainerImage)
	st := &repb.ScheduledTask{
		SchedulingMetadata: &scpb.SchedulingMetadata{
			// Note: this will use the default task size estimates and not
			// measurement-based task sizing, which requires the app.
			TaskSize: tasksize.ApplyLimits(ctx, p.env.GetExperimentFlagProvider(), task.GetCommand(), platProps, tasksize.Default(task)),
		},
		ExecutionTask: task,
	}

	ws, err := workspace.New(p.env, p.GetBuildRoot(), &workspace.Opts{
		CaseInsensitive: p.caseInsensitiveFS,
	})
	if err != nil {
		return err
	}
	defer func() {
		ctx, cancel := background.ExtendContextForFinalization(ctx, runnerCleanupTimeout)
		defer cancel()
		if err := ws.Remove(ctx); err != nil {
			log.CtxErrorf(ctx, "Failed to remove warmup workspace: %s", err)
		}
	}()
	c, err := p.newContainer(ctx, platProps, st, ws.Path())
	if err != nil {
		log.Errorf("Error warming up %q image %q: %s", cfg.Isolation, platProps.ContainerImage, err)
		return err
	}
	defer func() {
		ctx, cancel := background.ExtendContextForFinalization(ctx, runnerCleanupTimeout)
		defer cancel()
		if err := c.Remove(ctx); err != nil {
			log.CtxErrorf(ctx, "Failed to remove warmup container: %s", err)
		}
	}()

	creds, err := oci.CredentialsFromProperties(platProps)
	if err != nil {
		return err
	}
	// Note: intentionally bypassing PullImageIfNecessary here to avoid caching
	// the auth result, since it makes it tricker to debug per-action
	// misconfiguration.
	onDisk, _ := c.IsImageCached(ctx)
	pullStart := time.Now()
	pullErr := c.PullImage(ctx, creds)
	pullDuration := time.Since(pullStart)
	container.RecordImageFetchMetrics(
		c.IsolationType(),
		oci.RegistryETLDPlusOne(platProps.ContainerImage),
		metrics.ImageFetchTriggerWarmup,
		onDisk,
		!creds.IsEmpty(),
		platProps.UseOCIFetcher,
		pullErr,
		pullDuration,
	)
	container.LogImagePullError(ctx, platProps.ContainerImage, c.IsolationType(), metrics.ImageFetchTriggerWarmup, platProps.UseOCIFetcher, pullErr, pullDuration)
	if pullErr != nil {
		return pullErr
	}
	log.Infof("Warmup: %s pulled image %q in %s", cfg.Isolation, platProps.ContainerImage, time.Since(start))
	return nil
}

func (p *pool) Warmup(ctx context.Context) {
	start := time.Now()
	defer func() {
		log.Infof("Warmup: pulled all images in %s", time.Since(start))
	}()
	// Give the pull up to 2 minute to succeed.
	// In practice warmup take about 30 seconds for docker and 75 seconds for firecracker.
	timeout := 2 * time.Minute
	if *warmupTimeoutSecs > 0 {
		timeout = time.Duration(*warmupTimeoutSecs) * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	eg, ctx := errgroup.WithContext(ctx)
	for _, cfg := range WarmupConfigs() {
		eg.Go(func() error {
			return p.warmupImage(ctx, &cfg)
		})
	}
	if err := eg.Wait(); err != nil {
		log.Warningf("Error warming up containers: %s", err)
	}
}

// WarmupConfigs returns the images configured for executor startup warmup.
func WarmupConfigs() []WarmupConfig {
	var out []WarmupConfig
	for _, isolation := range executorplatform.GetExecutorProperties().SupportedIsolationTypes {
		// Bare/sandbox isolation types don't support container images.
		if isolation == platform.BareContainerType || isolation == platform.SandboxContainerType {
			continue
		}

		for _, image := range *warmupAdditionalImages {
			out = append(out, WarmupConfig{
				Image:     image,
				Isolation: string(isolation),
			})
		}

		if (isolation == platform.OCIContainerType) && !*ociWarmupDefaultImages {
			continue
		}
		if (isolation == platform.PodmanContainerType) && !*podmanWarmupDefaultImages {
			continue
		}
		if (isolation == platform.DockerContainerType || isolation == platform.FirecrackerContainerType) && !*warmupDefaultImages {
			continue
		}

		// Warm up the default execution image for all isolation types, as well
		// as the new Ubuntu 20.04 image.
		out = append(out, WarmupConfig{
			Image:     executorplatform.DefaultImage(),
			Isolation: string(isolation),
		})
		out = append(out, WarmupConfig{
			Image:     platform.Ubuntu20_04Image,
			Isolation: string(isolation),
		})

		// If firecracker is supported, additionally warm up the workflow images.
		if *warmupWorkflowImages && isolation == platform.FirecrackerContainerType {
			out = append(out, WarmupConfig{
				Image:     platform.Ubuntu18_04WorkflowsImage,
				Isolation: string(isolation),
			})
			out = append(out, WarmupConfig{
				Image:     platform.Ubuntu20_04WorkflowsImage,
				Isolation: string(isolation),
			})
		}
	}
	return out
}

func (p *pool) effectivePlatform(ctx context.Context, task *repb.ExecutionTask) (*platform.Properties, error) {
	props, err := platform.ParseProperties(task)
	if err != nil {
		return nil, err
	}
	// TODO: This mutates the task; find a cleaner way to do this.
	if err := executorplatform.ApplyOverrides(ctx, p.env, executorplatform.GetExecutorProperties(), props, task); err != nil {
		return nil, err
	}
	if *resolveImageDigests {
		if err := p.resolveImageDigest(ctx, props); err != nil {
			return nil, err
		}
	}
	return props, nil
}

// Get returns a runner bound to the the given task. The caller must call
// TryRecycle on the returned runner when done using it.
//
// If the task has runner recycling enabled then it attempts to find a runner
// from the pool that can execute the task. If runner recycling is disabled or
// if there are no eligible paused runners, it creates and returns a new runner.
//
// The returned runner is considered "active" and will be killed if the
// executor is shut down.
func (p *pool) Get(ctx context.Context, st *repb.ScheduledTask) (interfaces.Runner, error) {
	task := st.ExecutionTask
	props, err := p.effectivePlatform(ctx, task)
	if err != nil {
		return nil, err
	}
	// Fetch used inputs in the background (in parallel with runner setup and
	// GetTree).
	usedInputsCh := startUsedInputsFetch(ctx, p.env, props, task)
	user, err := auth.UserFromTrustedJWT(ctx)
	if err != nil && !authutil.IsAnonymousUserError(err) {
		return nil, err
	}
	groupID := ""
	if user != nil {
		groupID = user.GetGroupID()
	}
	if !container.AnonymousRecyclingEnabled() && (props.RecycleRunner && err != nil) {
		return nil, status.InvalidArgumentError(
			"runner recycling is not supported for anonymous builds " +
				`(recycling was requested via platform property "recycle-runner=true")`)
	}

	persistentWorkerKey, _ := persistentworker.Key(props, task.GetCommand().GetArguments())
	key := &rnpb.RunnerKey{
		GroupId:             groupID,
		InstanceName:        task.GetExecuteRequest().GetInstanceName(),
		Platform:            platform.GetProto(task.GetAction(), task.GetCommand()),
		PersistentWorkerKey: persistentWorkerKey,
	}
	if platform.ContainerType(props.WorkloadIsolationType) == platform.OCIContainerType {
		key.OciSeccompDisableNewUserns = execution_experiments.SeccompDisableNewUserNS.Get(ctx)
	}

	// A firecracker VM can be cloned from a snapshot in the
	// cache and does not rely on previous state set on the runner, so we can
	// circumvent the runner pool. In fact we *should* circumvent the runner pool
	// and create a new runner with data from the incoming task, which can be used
	// to find a better snapshot match than a runner created for a stale task
	// (Ex. If runner A was created for branch `feature_one` and an incoming
	// workload is for branch `feature_two`, we should create a new runner intended
	// for `feature_two`, rather than reuse the runner for branch `feature_one`, which would be more stale
	snapshotEnabledRunner := platform.ContainerType(props.WorkloadIsolationType) == platform.FirecrackerContainerType
	if props.RecycleRunner && !snapshotEnabledRunner {
		r := p.take(ctx, key)
		if r != nil {
			p.mu.Lock()
			r.task = task
			r.schedulingMetadata = st.GetSchedulingMetadata()
			r.metadata.TaskNumber++
			r.PlatformProperties = props
			r.usedInputsCh = nil
			if r.Workspace.SupportsInputPrefetch() {
				// Update the prefetch mode for the workspace to match the current
				// task's settings.
				r.Workspace.Opts.InputPrefetchMode = workspace.InputPrefetchMode(props.InputPrefetchMode)
				r.Workspace.Opts.InputPrefetchBlocking = *props.InputPrefetchBlocking
				r.usedInputsCh = usedInputsCh
			}
			p.mu.Unlock()
			log.CtxInfof(ctx, "Reusing existing runner %s for task", r)
			metrics.RecycleRunnerRequests.With(prometheus.Labels{
				metrics.RecycleRunnerRequestStatusLabel: metrics.HitStatusLabel,
			}).Inc()
			return r, nil
		}
	}

	if !snapshotEnabledRunner {
		// For snapshot enabled runners, the RecycleRunnerRequests metric
		// is emitted in snaploader.go
		metrics.RecycleRunnerRequests.With(prometheus.Labels{
			metrics.RecycleRunnerRequestStatusLabel: metrics.MissStatusLabel,
		}).Inc()
	}

	r, err := p.newRunner(ctx, key, props, st)
	if err != nil {
		return nil, err
	}
	r.usedInputsCh = usedInputsCh

	return r, nil
}

// newRunner creates a runner either for the given task (if set) or restores the
// runner from the given state.ContainerState.
func (p *pool) newRunner(ctx context.Context, key *rnpb.RunnerKey, props *platform.Properties, st *repb.ScheduledTask) (*taskRunner, error) {
	platformSHA256, err := digest.ComputeForMessage(key.GetPlatform(), repb.DigestFunction_SHA256)
	if err != nil {
		return nil, status.UnavailableErrorf("compute platform hash: %s", err)
	}

	useOverlayfs, err := isOverlayfsEnabledForAction(ctx, props)
	if err != nil {
		return nil, err
	}
	lazyInputs := lazyInputsEnabledForAction(ctx, props, st.GetExecutionTask())
	if lazyInputs {
		// Lazy inputs requires VEXT4. Ensure VFS is disabled
		props.EnableVFS = false
	}
	useHostVFS := props.EnableVFS && platform.ContainerType(props.WorkloadIsolationType) != platform.FirecrackerContainerType
	var inputPrefetchMode workspace.InputPrefetchMode
	inputPrefetchBlocking := false
	if props.EnableVFS || lazyInputs {
		inputPrefetchMode = workspace.InputPrefetchMode(props.InputPrefetchMode)
		inputPrefetchBlocking = *props.InputPrefetchBlocking
	}
	wsOpts := &workspace.Opts{
		Preserve:              props.PreserveWorkspace,
		CleanInputs:           props.CleanWorkspaceInputs,
		CaseInsensitive:       p.caseInsensitiveFS,
		UseOverlayfs:          useOverlayfs,
		UseVFS:                useHostVFS,
		InputPrefetchMode:     inputPrefetchMode,
		InputPrefetchBlocking: inputPrefetchBlocking,
	}
	// We only pool workspaces if all of these are true:
	//  - The executor.workspace_pool.enabled experiment is on for the task.
	//  - It's a "normal," ephemeral action workspace (non-FUSE, non-overlayfs,
	//    non-recycled, not preserved, with its inputs on the host).
	//  - It's a hardlinked workspace, not copy-on-write, with a file cache.
	//    When the workspace returns to the pool, we only detect inputs that
	//    the task added, removed or replaced, not inputs that it wrote to in
	//    place. Tasks can write to cloned inputs, or to inputs written directly
	//    when there's no file cache, in place, but writing to a hard-linked
	//    input would also change the file cache's copy, which the file cache
	//    already relies on tasks not doing.
	//  - Its isolation type is one of workspacePoolIsolationTypes. Other
	//    isolation types, such as bare and sandbox, run commands directly on
	//    the host, and removing their containers doesn't stop background
	//    processes that the task started, which could keep writing into the
	//    workspace after it's pooled.
	//  - The task isn't anonymous, unless the executor isn't shared. This is
	//    the same rule as for runner recycling, since on a shared executor,
	//    unrelated users can send anonymous tasks under one group.
	if p.workspacePool != nil && execution_experiments.WorkspacePoolEnabled.Get(ctx) &&
		!props.RecycleRunner && !props.PreserveWorkspace && !useOverlayfs && !props.EnableVFS && !lazyInputs &&
		!filecache.ClonesInputs(ctx) && p.env.GetFileCache() != nil &&
		slices.Contains(workspacePoolIsolationTypes, platform.ContainerType(props.WorkloadIsolationType)) &&
		(key.GetGroupId() != "" || container.AnonymousRecyclingEnabled()) {
		wsOpts.Pool = p.workspacePool
	}
	ws, err := workspace.New(p.env, p.buildRoot, wsOpts)
	if err != nil {
		return nil, err
	}
	ctr, err := p.newContainer(ctx, props, st, ws.Path())
	if err != nil {
		return nil, err
	}
	runnerID := uuid.New()
	r := &taskRunner{
		env:     p.env,
		p:       p,
		key:     key,
		debugID: strings.ReplaceAll(runnerID, "-", "")[:8],
		metadata: &espb.RunnerMetadata{
			RunnerId:            runnerID,
			TaskNumber:          1,
			PlatformHash:        platformSHA256.GetHash(),
			PersistentWorkerKey: key.GetPersistentWorkerKey(),
		},
		task:               st.GetExecutionTask(),
		schedulingMetadata: st.GetSchedulingMetadata(),
		PlatformProperties: props,
		Container:          ctr,
		Workspace:          ws,
		lazyInputs:         lazyInputs,
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.isShuttingDown {
		return nil, status.UnavailableErrorf("Could not get a new task runner because the executor is shutting down.")
	}
	p.runners = append(p.runners, r)
	p.pendingRemovals.Add(1)
	r.removeCallback = func() {
		p.pendingRemovals.Done()
	}

	log.CtxDebugf(ctx, "Created new runner for task (runner=%q, type=%s, recyclable=%v)", r, props.WorkloadIsolationType, props.RecycleRunner)
	return r, nil
}

func (p *pool) newContainer(ctx context.Context, props *platform.Properties, task *repb.ScheduledTask, workingDir string) (*container.TracedCommandContainer, error) {
	args := &container.Init{
		Props:        props,
		Task:         task,
		WorkDir:      workingDir,
		BlockDevice:  p.blockDevice,
		CgroupParent: p.cgroupParent,
	}

	// Overriding in tests.
	if p.overrideProvider != nil {
		c, err := p.overrideProvider.New(ctx, args)
		if err != nil {
			return nil, err
		}
		return container.NewTracedCommandContainer(c), nil
	}

	isolationType := platform.ContainerType(props.WorkloadIsolationType)
	containerProvider, ok := p.containerProviders[isolationType]
	if !ok {
		return nil, status.UnimplementedErrorf("no container provider registered for %q isolation", isolationType)
	}

	log.CtxDebugf(ctx, "creating new container for %q image", props.ContainerImage)
	c, err := containerProvider.New(ctx, args)
	if err != nil {
		return nil, err
	}
	return container.NewTracedCommandContainer(c), nil
}

func lazyInputsEnabledForAction(ctx context.Context, props *platform.Properties, task *repb.ExecutionTask) bool {
	if props.WorkloadIsolationType != string(platform.FirecrackerContainerType) {
		return false
	}
	if !execution_experiments.FirecrackerVEXT4LazyInputsEnabled.Get(ctx) {
		return false
	}
	// TODO: support lazy inputs when preserve-workspace=true
	if props.PreserveWorkspace {
		return false
	}
	// TODO: eagerly fetch flag files, and enable for persistent workers
	if _, ok := persistentworker.Key(props, task.GetCommand().GetArguments()); ok {
		return false
	}
	// TODO: simplify how the CI runner is provisioned so that we can remove
	// special cases like this.
	if platform.IsCIRunner(task.GetCommand(), platform.GetProto(task.GetAction(), task.GetCommand())) {
		return false
	}
	return true
}

// startUsedInputsFetch fetches the used inputs mask in a background goroutine
// and returns a buffered channel that delivers exactly one value, which is
// possibly nil if the mask is unavailable. It returns nil if the task does not
// prefetch in used-only mode or if the mask resource name is not set.
func startUsedInputsFetch(ctx context.Context, env environment.Env, props *platform.Properties, task *repb.ExecutionTask) <-chan *repb.TreeMask {
	if props.InputPrefetchMode != platform.InputPrefetchModeUsedOnly || task.GetUsedInputsResourceName() == "" {
		return nil
	}
	if !props.EnableVFS && !lazyInputsEnabledForAction(ctx, props, task) {
		return nil
	}
	ch := make(chan *repb.TreeMask, 1)
	go func() {
		ch <- workspace.FetchUsedInputs(ctx, env, task.GetUsedInputsResourceName())
	}()
	return ch
}

func isOverlayfsEnabledForAction(ctx context.Context, props *platform.Properties) (bool, error) {
	if !*overlayfsEnabled {
		// overlayfs is disabled executor-wide.
		// If explicitly requested via platform props, make it an error.
		if props.OverlayfsWorkspace {
			return false, status.InvalidArgumentError("overlayfs is not enabled by this executor")
		}
		return false, nil
	}

	if props.WorkloadIsolationType == string(platform.FirecrackerContainerType) {
		// overlayfs is not supported on firecracker
		return false, nil
	}
	if props.OverlayfsWorkspace {
		// overlayfs is enabled at the action level
		return true, nil
	}
	if _, err := auth.UserFromTrustedJWT(ctx); err != nil {
		return true, nil
	}
	return false, nil
}

func keyString(k *rnpb.RunnerKey) string {
	ph, err := platformHash(k.GetPlatform())
	if err != nil {
		ph = "<ERR!>"
	}
	pwk := ""
	if k.GetPersistentWorkerKey() != "" {
		pwk = ":w-" + truncate(k.GetPersistentWorkerKey(), 4, "")
	}
	return fmt.Sprintf(
		"%s:%s:%s%s",
		k.GetGroupId(),
		truncate(k.InstanceName, 8, "..."),
		truncate(ph, 8, ""),
		pwk,
	)
}

func (p *pool) String() string {
	return runnerSlice(p.runners).String()
}

// take finds the most recently used runner in the pool that matches the given
// query. If one is found, it is marked ready and returned. The container is
// still paused.
func (p *pool) take(ctx context.Context, key *rnpb.RunnerKey) *taskRunner {
	p.mu.Lock()
	defer p.mu.Unlock()

	log.CtxInfof(ctx, "Looking for match for %q in runner pool %s", keyString(key), p)
	taskKeyBytes, err := proto.Marshal(key)
	if err != nil {
		alert.UnexpectedEvent("proto_marshal_failure", "Failed to marshal runner key: %s", err)
		return nil
	}

	for _, r := range slices.Backward(p.runners) {
		if key.GroupId != r.key.GroupId || r.getState() != paused {
			continue
		}
		// Check for an exact match on the runner pool keys.
		runnerKeyBytes, err := proto.Marshal(r.key)
		if err != nil {
			alert.UnexpectedEvent("proto_marshal_failure", "Failed to marshal runner key for %s: %s", r, err)
			continue
		}
		if !bytes.Equal(taskKeyBytes, runnerKeyBytes) {
			continue
		}

		r.setState(ready)

		metrics.RunnerPoolCount.Dec()
		metrics.RunnerPoolDiskUsageBytes.Sub(float64(r.diskUsageBytes))
		metrics.RunnerPoolMemoryUsageBytes.Sub(float64(r.memoryUsageBytes))

		return r
	}

	return nil
}

// RunnerCount returns the total number of runners in the pool.
func (p *pool) RunnerCount() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.runners)
}

// PausedRunnerCount returns the current number of paused runners in the pool.
func (p *pool) PausedRunnerCount() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.pausedRunnerCount()
}

// ActiveRunnerCount returns the number of non-paused runners in the pool.
func (p *pool) ActiveRunnerCount() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.runners) - p.pausedRunnerCount()
}

func (p *pool) pausedRunnerCount() int {
	n := 0
	for _, r := range p.runners {
		if r.getState() == paused {
			n++
		}
	}
	return n
}

func (p *pool) pausedRunnerMemoryUsageBytes() int64 {
	b := int64(0)
	for _, r := range p.runners {
		if r.getState() == paused {
			b += r.memoryUsageBytes
		}
	}
	return b
}

// Shutdown removes all runners from the pool and prevents new ones from
// being added.
func (p *pool) Shutdown(ctx context.Context) error {
	p.mu.Lock()
	p.isShuttingDown = true
	var runnersToRemove []*taskRunner
	// Remove only paused runners, since active runners should be removed only
	// after their currently assigned task is canceled due to the shutdown
	// grace period expiring.
	var pausedRunners, activeRunners []*taskRunner
	for _, r := range p.runners {
		if r.getState() == paused {
			pausedRunners = append(pausedRunners, r)
		} else {
			activeRunners = append(activeRunners, r)
		}
	}
	runnersToRemove = pausedRunners
	p.runners = activeRunners
	if len(runnersToRemove) > 0 {
		log.Infof("Runner pool: removing %s", runnerSlice(runnersToRemove))
	}
	p.mu.Unlock()

	removeResults := make(chan error)
	for _, r := range runnersToRemove {
		// Remove runners in parallel, since each deletion is blocked on uploads
		// to finish (if applicable). A single runner that takes a long time to
		// upload its outputs should not block other runners from working on
		// workspace removal in the meantime.
		go func() {
			removeResults <- r.RemoveWithTimeout(ctx)
		}()
	}

	// Now wait for runners to finish removing.
	errs := make([]error, 0)
	for range runnersToRemove {
		if err := <-removeResults; err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		return status.InternalErrorf("failed to shut down runner pool: %s", errSlice(errs))
	}
	return nil
}

func (p *pool) Wait() {
	p.pendingRemovals.Wait()
}

func (p *pool) remove(r *taskRunner) {
	for i := range p.runners {
		if p.runners[i] == r {
			// Not using the "swap with last element" trick here because we need to
			// preserve ordering.
			p.runners = append(p.runners[:i], p.runners[i+1:]...)
			break
		}
	}
}

func (p *pool) finalize(ctx context.Context, r *taskRunner) {
	p.mu.Lock()
	p.remove(r)
	p.mu.Unlock()
	if err := r.RemoveWithTimeout(ctx); err != nil {
		log.CtxErrorf(ctx, "Failed to remove runner %s: %s", r, err)
	}
}

// TryRecycle either adds r back to the pool if appropriate, or removes it,
// freeing up any resources it holds.
func (p *pool) TryRecycle(ctx context.Context, r interfaces.Runner, finishedCleanly bool) {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()
	ctx, cancel := background.ExtendContextForFinalization(ctx, runnerRecycleTimeout)
	defer cancel()

	cr, ok := r.(*taskRunner)
	if !ok {
		alert.UnexpectedEvent("unexpected_runner_type", "unexpected runner type %T", r)
		return
	}

	// Measure workspace disk usage before the workspace is cleaned up or
	// removed below. This runs after the result has been returned to the
	// client, so it doesn't add latency to task completion.
	cr.measureWorkspaceDiskUsage(ctx)

	recycled := false
	defer func() {
		if !recycled {
			p.finalize(ctx, cr)
		}
	}()

	if !cr.PlatformProperties.RecycleRunner {
		return
	}
	p.mu.Lock()
	state := cr.getState()
	p.mu.Unlock()
	if !finishedCleanly || cr.doNotReuse || state != ready {
		log.CtxWarningf(ctx, "Failed to recycle runner %s due to previous execution error", cr)
		metrics.RunnerPoolFailedRecycleAttempts.With(prometheus.Labels{
			metrics.RunnerPoolFailedRecycleReason: "execution_error",
		}).Inc()
		return
	}
	// Clean the workspace before recycling the runner (to save on disk space).
	if err := cr.Workspace.Clean(); err != nil {
		log.CtxErrorf(ctx, "Failed to recycle runner %s: failed to clean workspace: %s", cr, err)
		metrics.RunnerPoolFailedRecycleAttempts.With(prometheus.Labels{
			metrics.RunnerPoolFailedRecycleReason: "clean_workspace_failed",
		}).Inc()
		return
	}

	// Don't add snapshot enabled runners back to the pool because we don't need
	// the pool logic for them. Just save the snapshot with `Container.Pause`,
	// which also removes the container.
	snapshotEnabledRunner := platform.ContainerType(cr.PlatformProperties.WorkloadIsolationType) == platform.FirecrackerContainerType
	if snapshotEnabledRunner {
		if err := cr.Container.Pause(ctx); err != nil {
			// TODO(vanja) maybe recycled should be set to true here?
			log.CtxErrorf(ctx, "Failed to save snapshot for runner %s: %s", cr, err)
			return
		}
		log.CtxInfof(ctx, "Successfully saved snapshot for runner %s", cr)
		return
	}

	if err := p.Add(ctx, cr); err != nil {
		if status.IsResourceExhaustedError(err) || status.IsUnavailableError(err) {
			log.CtxWarningf(ctx, "Failed to recycle runner %s: %s", cr, err)
		} else {
			// If not a resource limit exceeded error, probably it was an error
			// removing the directory contents or a docker daemon error.
			log.CtxErrorf(ctx, "Failed to recycle runner %s: %s", cr, err)
		}
		return
	}

	log.CtxInfof(ctx, "Successfully recycled runner %s", cr)
	recycled = true
}

func (p *pool) setLimits() {
	totalRAMBytes := int64(float64(resources.GetAllocatedRAMBytes()) * tasksize.MaxResourceCapacityRatio)
	estimatedRAMBytes := int64(float64(tasksize.DefaultMemEstimate) * runnerMemUsageEstimateMultiplierBytes)

	count := *maxRunnerCount
	if count == 0 {
		// Don't allow more paused runners than the max number of tasks that can be
		// executing at once, if they were all using the default memory estimate.
		if estimatedRAMBytes > 0 {
			count = int(float64(totalRAMBytes) / float64(estimatedRAMBytes))
		}
	} else if count < 0 {
		// < 0 means no limit.
		count = int(math.MaxInt32)
	}

	mem := *maxRunnerMemoryUsageBytes
	if mem == 0 {
		mem = defaultMaxRunnerMemoryUsageBytes
	} else if mem < 0 {
		// < 0 means no limit.
		mem = math.MaxInt64
	}
	// Per-runner limit shouldn't exceed total allocated RAM.
	if mem > totalRAMBytes {
		mem = totalRAMBytes
	}

	disk := *maxRunnerDiskSizeBytes
	if disk < 0 {
		// < 0 means no limit.
		disk = math.MaxInt64
	}

	p.maxRunnerCount = count
	p.maxTotalRunnerMemoryUsageBytes = *runnerPoolMaxTotalMemoryUsage
	p.maxRunnerMemoryUsageBytes = mem
	p.maxRunnerDiskUsageBytes = disk
	log.Infof(
		"Configured runner pool: max count=%d, max memory (per-runner, bytes)=%d, max disk (per-runner, bytes)=%d",
		p.maxRunnerCount, p.maxRunnerMemoryUsageBytes, p.maxRunnerDiskUsageBytes)
}

func platformHash(p *repb.Platform) (string, error) {
	// Note: we don't do any sort of canonicalization of the platform properties
	// (i.e. sorting by key), since in practice, bazel always sends us platform
	// properties sorted by key, and other clients are expected to send sorted
	// (or at least stable) platform properties as well.
	b, err := proto.Marshal(p)
	if err != nil {
		return "", err
	}
	sha := sha256.Sum256(b)
	return hex.EncodeToString(sha[:]), nil
}

type labeledError struct {
	// Error is the wrapped error.
	Error error
	// Label is a short label for Prometheus.
	Label string
}

type errSlice []error

func (es errSlice) Error() string {
	if len(es) == 1 {
		return es[0].Error()
	}
	msgs := []string{}
	for _, err := range es {
		msgs = append(msgs, err.Error())
	}
	return fmt.Sprintf("[multiple errors: %s]", strings.Join(msgs, "; "))
}

func truncate(text string, n int, truncateWith string) string {
	if len(text) > n {
		return text[:n] + truncateWith
	}
	return text
}
