package container

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/block_io"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/executor_auth"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/operation"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/oci"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/util/alert"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/background"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/hash"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/platform"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/tracing"
	"github.com/buildbuddy-io/buildbuddy/server/util/unixcred"
	"github.com/jonboulle/clockwork"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	gstatus "google.golang.org/grpc/status"

	espb "github.com/buildbuddy-io/buildbuddy/proto/execution_stats"
	fcpb "github.com/buildbuddy-io/buildbuddy/proto/firecracker"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	tspb "google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// Default TTL for tokens granting access to locally cached images, before
	// re-authentication with the remote registry is required.
	defaultImageCacheTokenTTL = 15 * time.Minute

	// Exit code used when returning an error instead of an actual exit code.
	// TODO: fix circular dependency with commandutil and reference that const
	// instead.
	noExitCode = -2

	// How long to extend the context deadline to allow the final container
	// stats to be collected once execution has completed.
	statsFinalMeasurementDeadlineExtension = 1 * time.Second

	// Max uncompressed size in bytes to retain for timeseries data. After this
	// limit is reached, samples are dropped.
	timeseriesSizeLimitBytes = 2_000_000
)

var (
	// ErrRemoved is returned by TracedCommandContainer operations when an
	// operation fails due to the container already being removed.
	ErrRemoved = status.UnavailableError("container has been removed")

	recordUsageTimelines          = flag.Bool("executor.record_usage_timelines", false, "Capture resource usage timeseries data in UsageStats for each task.")
	imagePullTimeout              = flag.Duration("executor.image_pull_timeout", 5*time.Minute, "How long to wait for the container image to be pulled before returning an Unavailable (retryable) error for an action execution attempt. Applies to all isolation types (docker, firecracker, etc.)")
	cgroupStatsPollInterval       = flag.Duration("executor.cgroup_stats_poll_interval", 500*time.Millisecond, "How often to poll container stats.")
	debugUseLocalImagesOnly       = flag.Bool("debug_use_local_images_only", false, "Do not pull OCI images and only used locally cached images. This can be set to test local image builds during development without needing to push to a container registry. Not intended for production use.")
	debugEnableAnonymousRecycling = flag.Bool("debug_enable_anonymous_runner_recycling", false, "Whether to enable runner recycling for unauthenticated requests. For debugging purposes only - do not use in production.")

	slowPullWarnOnce sync.Once

	// A map from isolation type + image name to a mutex that serializes
	// existence checks and image pulls.
	pullOperations sync.Map
)

type DockerDeviceMapping struct {
	PathOnHost        string `yaml:"path_on_host" usage:"path to device that should be mapped from the host."`
	PathInContainer   string `yaml:"path_in_container" usage:"path under which the device will be present in container."`
	CgroupPermissions string `yaml:"cgroup_permissions" usage:"cgroup permissions that should be assigned to device."`
}

// Provider constructs new CommandContainer instances
// for a specific isolation type.
//
// This approach is used instead of package-level
// `New` funcs because it allows the executor to avoid
// depending directly on platform-specific container
// implementations.
type Provider interface {
	New(context.Context, *Init) (CommandContainer, error)
}

// Init contains initialization parameters used well calling Provider.New.
//
// It's not strictly necessary to look at all of these params in order to create
// a working container implementation, but they might be useful.
type Init struct {
	// WorkDir is the working directory for the initially assigned task.
	WorkDir string

	// Task is the execution initially assigned to the container.
	Task *repb.ScheduledTask

	// Props contains parsed platform properties for the task, with
	// executor-level overrides and remote header overrides applied.
	Props *platform.Properties

	// BlockDevice is the block device where the build root dir is located.
	BlockDevice *block_io.Device

	// CgroupParent is the path relative to the cgroupfs root under which the
	// container's cgroup should be created. For example, if the cgroupfs is
	// rooted at "/sys/fs/cgroup" and all container cgroups are placed under
	// "/sys/fs/cgroup/buildbuddy.executor.containers" then this will be
	// "buildbuddy.executor.containers". The container implementation is
	// responsible for creating the cgroup, applying the CgroupSettings
	// from `Task.SchedulingMetadata.CgroupSettings`.
	CgroupParent string

	// Publisher can be used to send fine-grained execution progress updates.
	Publisher *operation.Publisher
}

// UsageStats holds usage stats for a container.
// It is useful for keeping track of usage relative to when the container
// last executed a task.
type UsageStats struct {
	Clock clockwork.Clock

	mu sync.RWMutex

	// last is the last stats update we observed.
	last *repb.UsageStats
	// taskStats is the usage stats relative to when Reset() was last called
	// (i.e. for the current task).
	taskStats *repb.UsageStats
	// peakMemoryUsageBytes is the max memory usage from the last task
	// execution. This is reset between tasks so that we can determine a task's
	// peak memory usage when using a recycled runner.
	peakMemoryUsageBytes int64
	// peakGPUUsage is the peak GPU memory usage observed during the current
	// task execution. It is tracked separately from the live reading, which
	// drops to zero once the task's processes exit. This is reset between
	// tasks so that we can determine a task's peak GPU usage when using a
	// recycled runner.
	peakGPUUsage *repb.GPUUsage
	// baselineCPUNanos is the CPU usage from when a task last finished
	// executing. This is needed so that we can determine a task's CPU usage
	// when using a recycled runner.
	baselineCPUNanos int64
	// Baseline PSI metrics from when a task last finished executing.
	// This is needed so that we can determine PSI stall totals when using
	// a recycled runner.
	baselineCPUPressure, baselineMemoryPressure, baselineIOPressure *repb.PSI
	// Baseline IO stats from when a task last finished executing.
	// This is needed so that we can determine total IO stats when using
	// a recycled runner.
	baselineIOStats *repb.CgroupIOStats

	timeline      *repb.UsageTimeline
	timelineState timelineState
}

// Delta-encoding state for timelines. We store the delta-encoding directly so
// that TaskStats() can just return a view of the data rather than requiring a
// full re-encoding.
type timelineState struct {
	lastTimestampUnixMillis int64
	lastCPUMillis           int64
	lastMemoryKB            int64
	lastGPUMemoryKB         int64
	lastDiskRbytes          int64
	lastWbytes              int64
	lastDiskRios            int64
	lastDiskWios            int64
	// When adding new fields here, also update:
	// - The size calculation in updateTimeline()
	// - The test
	// - The trace format adapter logic in execution_service.go
	// - TIME_SERIES_METADATA in trace_events.ts
}

// NewUsageStats returns usage stats initialized for a new task.
func NewUsageStats() *UsageStats {
	s := &UsageStats{}
	s.Reset()
	return s
}

func (s *UsageStats) clock() clockwork.Clock {
	if s.Clock == nil {
		s.Clock = clockwork.NewRealClock()
	}
	return s.Clock
}

// Reset resets resource usage counters in preparation for a new task, so that
// the new task's resource usage can be accounted for.
// TODO: make this private - it should only be used by TrackExecution.
func (s *UsageStats) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.last != nil {
		s.last.MemoryBytes = 0
		s.last.GpuUsage = nil
	}
	s.baselineCPUNanos = s.last.GetCpuNanos()
	s.baselineCPUPressure = s.last.GetCpuPressure()
	s.baselineMemoryPressure = s.last.GetMemoryPressure()
	s.baselineIOPressure = s.last.GetIoPressure()
	s.baselineIOStats = s.last.GetCgroupIoStats()
	s.peakMemoryUsageBytes = 0
	s.peakGPUUsage = nil

	now := s.clock().Now()
	if *recordUsageTimelines {
		s.timeline = &repb.UsageTimeline{StartTime: tspb.New(now)}
		s.timelineState = timelineState{}
		s.updateTimeline(now)
	}
}

// TaskStats returns the usage stats for an executed task, including the usage
// timeline if one was recorded. The returned timeline is not cloned, so callers
// that need to read stats while they are being updated should use
// BasicTaskStats.
func (s *UsageStats) TaskStats() *repb.UsageStats {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return s.taskStatsLocked(true /*=includeTimeline*/)
}

// BasicTaskStats returns the usage stats for an executed task without the
// usage timeline. This is intended for live stats polling while usage stats are
// being updated.
func (s *UsageStats) BasicTaskStats() *repb.UsageStats {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return s.taskStatsLocked(false /*=includeTimeline*/)
}

func (s *UsageStats) taskStatsLocked(includeTimeline bool) *repb.UsageStats {
	if s.last == nil {
		return &repb.UsageStats{}
	}

	taskStats := s.last.CloneVT()

	taskStats.CpuNanos -= s.baselineCPUNanos
	taskStats.PeakMemoryBytes = s.peakMemoryUsageBytes
	taskStats.GpuUsage = s.peakGPUUsage.CloneVT()

	// Update all IO stats to be relative to the baseline
	ioStats := taskStats.CgroupIoStats
	if ioStats != nil {
		ioStats.Rbytes -= s.baselineIOStats.GetRbytes()
		ioStats.Wbytes -= s.baselineIOStats.GetWbytes()
		ioStats.Rios -= s.baselineIOStats.GetRios()
		ioStats.Wios -= s.baselineIOStats.GetWios()
		ioStats.Dbytes -= s.baselineIOStats.GetDbytes()
		ioStats.Dios -= s.baselineIOStats.GetDios()
	}

	if taskStats.GetCpuPressure().GetSome().GetTotal() > 0 {
		taskStats.CpuPressure.Some.Total -= s.baselineCPUPressure.GetSome().GetTotal()
	}
	if taskStats.GetCpuPressure().GetFull().GetTotal() > 0 {
		taskStats.CpuPressure.Full.Total -= s.baselineCPUPressure.GetFull().GetTotal()
	}
	if taskStats.GetMemoryPressure().GetSome().GetTotal() > 0 {
		taskStats.MemoryPressure.Some.Total -= s.baselineMemoryPressure.GetSome().GetTotal()
	}
	if taskStats.GetMemoryPressure().GetFull().GetTotal() > 0 {
		taskStats.MemoryPressure.Full.Total -= s.baselineMemoryPressure.GetFull().GetTotal()
	}
	if taskStats.GetIoPressure().GetSome().GetTotal() > 0 {
		taskStats.IoPressure.Some.Total -= s.baselineIOPressure.GetSome().GetTotal()
	}
	if taskStats.GetIoPressure().GetFull().GetTotal() > 0 {
		taskStats.IoPressure.Full.Total -= s.baselineIOPressure.GetFull().GetTotal()
	}

	if includeTimeline {
		// Note: we don't clone the timeline because it's expensive. Callers
		// that need to access stats while they are being updated should use
		// BasicTaskStats instead.
		taskStats.Timeline = s.timeline
	}

	return taskStats
}

func (s *UsageStats) updateTimeline(now time.Time) {
	st := s.timeline
	totalLength := len(st.GetTimestamps()) +
		len(st.GetCpuSamples()) +
		len(st.GetMemoryKbSamples()) +
		len(st.GetWbytesTotalSamples()) +
		len(st.GetRbytesTotalSamples()) +
		len(st.GetWiosTotalSamples()) +
		len(st.GetRiosTotalSamples())
	if gpuTimeline := st.GetGpuUsage(); gpuTimeline != nil {
		totalLength += len(gpuTimeline.GetTotalMemoryKbSamples())
	}
	if 8*totalLength > timeseriesSizeLimitBytes {
		return
	}

	// Update timestamps
	ts := now.UnixMilli()
	tsDelta := ts - s.timelineState.lastTimestampUnixMillis
	s.timeline.Timestamps = append(s.timeline.Timestamps, tsDelta)
	s.timelineState.lastTimestampUnixMillis = ts

	// Update CPU samples with cumulative CPU milliseconds used.
	cpu := (s.last.GetCpuNanos() - s.baselineCPUNanos) / 1e6
	cpuDelta := cpu - s.timelineState.lastCPUMillis
	s.timeline.CpuSamples = append(s.timeline.CpuSamples, cpuDelta)
	s.timelineState.lastCPUMillis = cpu

	// Update memory samples with current memory in KB (1000 bytes).
	mem := s.last.GetMemoryBytes() / 1e3
	memDelta := mem - s.timelineState.lastMemoryKB
	s.timeline.MemoryKbSamples = append(s.timeline.MemoryKbSamples, memDelta)
	s.timelineState.lastMemoryKB = mem

	// Update GPU memory samples with the current total usage across GPUs, in
	// KB (1000 bytes).
	gpuUsage := s.last.GetGpuUsage()
	gpuTimeline := s.timeline.GetGpuUsage()
	if gpuUsage.GetTotalMemoryBytes() > 0 && gpuTimeline == nil {
		// Start the GPU series lazily on the first nonzero reading, so that
		// tasks which never use a GPU don't record an all-zero series.
		// Backfill zeros for the samples recorded before this one; the current
		// sample's timestamp was already appended above, hence the minus one.
		gpuTimeline = &repb.GPUUsageTimeline{
			TotalMemoryKbSamples: make([]int64, len(s.timeline.GetTimestamps())-1),
		}
		s.timeline.GpuUsage = gpuTimeline
	}
	if gpuTimeline != nil {
		// A nil reading means GPU usage was unavailable at this poll (e.g. an
		// NVML query failed), so carry the last observation forward rather
		// than record a false zero.
		gpuMemoryKB := s.timelineState.lastGPUMemoryKB
		if gpuUsage != nil {
			gpuMemoryKB = gpuUsage.GetTotalMemoryBytes() / 1e3
		}
		gpuTimeline.TotalMemoryKbSamples = append(gpuTimeline.TotalMemoryKbSamples, gpuMemoryKB-s.timelineState.lastGPUMemoryKB)
		s.timelineState.lastGPUMemoryKB = gpuMemoryKB
	}

	// Update disk rbytes samples with cumulative bytes read.
	diskRbytes := s.last.GetCgroupIoStats().GetRbytes()
	diskRbytesDelta := diskRbytes - s.timelineState.lastDiskRbytes
	s.timeline.RbytesTotalSamples = append(s.timeline.RbytesTotalSamples, diskRbytesDelta)
	s.timelineState.lastDiskRbytes = diskRbytes

	// Update disk wbytes samples with cumulative bytes written.
	diskWbytes := s.last.GetCgroupIoStats().GetWbytes()
	diskWbytesDelta := diskWbytes - s.timelineState.lastWbytes
	s.timeline.WbytesTotalSamples = append(s.timeline.WbytesTotalSamples, diskWbytesDelta)
	s.timelineState.lastWbytes = diskWbytes

	// Update disk rios samples with cumulative read operations.
	diskRios := s.last.GetCgroupIoStats().GetRios()
	diskRiosDelta := diskRios - s.timelineState.lastDiskRios
	s.timeline.RiosTotalSamples = append(s.timeline.RiosTotalSamples, diskRiosDelta)
	s.timelineState.lastDiskRios = diskRios

	// Update disk wios samples with cumulative write operations.
	diskWios := s.last.GetCgroupIoStats().GetWios()
	diskWiosDelta := diskWios - s.timelineState.lastDiskWios
	s.timeline.WiosTotalSamples = append(s.timeline.WiosTotalSamples, diskWiosDelta)
	s.timelineState.lastDiskWios = diskWios
}

// Update updates the usage for the current task, given a reading from the
// lifetime stats (e.g. cgroup created when the task container was initially
// created).
// TODO: make this private - it should only be used by TrackExecution.
func (s *UsageStats) Update(lifetimeStats *repb.UsageStats) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.last = lifetimeStats.CloneVT()
	if lifetimeStats.GetMemoryBytes() > s.peakMemoryUsageBytes {
		s.peakMemoryUsageBytes = lifetimeStats.GetMemoryBytes()
	}
	// Fold the latest point-in-time GPU reading into the task peaks. The
	// total tracks the largest sum observed in a single reading while each
	// device entry tracks its own high-water mark, so the total can be less
	// than the sum of device peaks.
	if gpuUsage := lifetimeStats.GetGpuUsage(); gpuUsage.GetTotalMemoryBytes() > 0 {
		if s.peakGPUUsage == nil {
			s.peakGPUUsage = &repb.GPUUsage{}
		}
		if gpuUsage.GetTotalMemoryBytes() > s.peakGPUUsage.GetPeakTotalMemoryBytes() {
			s.peakGPUUsage.PeakTotalMemoryBytes = gpuUsage.GetTotalMemoryBytes()
		}
		for _, device := range gpuUsage.GetDeviceUsage() {
			if device.GetMemoryBytes() <= 0 {
				continue
			}
			var peakDevice *repb.GPUDeviceUsage
			for _, d := range s.peakGPUUsage.GetDeviceUsage() {
				if d.GetId() == device.GetId() {
					peakDevice = d
					break
				}
			}
			if peakDevice == nil {
				peakDevice = &repb.GPUDeviceUsage{Id: device.GetId(), Vendor: device.GetVendor()}
				s.peakGPUUsage.DeviceUsage = append(s.peakGPUUsage.DeviceUsage, peakDevice)
			}
			if device.GetMemoryBytes() > peakDevice.GetPeakMemoryBytes() {
				peakDevice.PeakMemoryBytes = device.GetMemoryBytes()
			}
		}
	}
	if *recordUsageTimelines && s.timeline != nil {
		s.updateTimeline(s.clock().Now())
	}
}

// TrackExecution starts a goroutine to monitor a container's resource usage
// during an execution, periodically calling Update. It polls the given stats
// function to get the cumulative usage for the lifetime of the container (not
// just the current task).
//
// The returned func stops tracking resource usage. It must be called, or else a
// goroutine leak may occur. Monitoring can safely be stopped more than once.
func (s *UsageStats) TrackExecution(ctx context.Context, lifetimeStatsFn func(ctx context.Context) (*repb.UsageStats, error)) (stop func()) {
	// Since we're starting a new execution, set the stats baseline to the last
	// observed value.
	s.Reset()

	originalCtx := ctx

	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		var lastErr error

		start := time.Now()
		defer func() {
			// Only log an error if the task ran long enough that we could
			// reasonably expect to sample stats at least once while it was
			// executing.
			dur := time.Since(start)
			if dur > 1*time.Second && lastErr != nil && s.TaskStats() == nil {
				log.CtxWarningf(ctx, "Failed to read container stats: %s", lastErr)
			}
		}()

		t := time.NewTicker(*cgroupStatsPollInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				// Do one more stats collection right at the end of the
				// execution. This serves two purposes: first, it makes sure we
				// count any CPU usage that we might've missed at the very end
				// of the execution. Second, it ensures we update memory usage
				// to reflect what the task looks like at the very end, after
				// the main task process has exited, which is important since we
				// don't recycle runners if their current memory usage exceeds a
				// certain threshold.
				ctx, cancel := background.ExtendContextForFinalization(originalCtx, statsFinalMeasurementDeadlineExtension)
				defer cancel()
				stats, err := lifetimeStatsFn(ctx)
				if err != nil {
					log.CtxWarningf(ctx, "failed to read final container stats: %s", err)
				} else {
					s.Update(stats)
				}
				return
			case <-t.C:
				stats, err := lifetimeStatsFn(ctx)
				if err != nil {
					lastErr = err
					continue
				}
				s.Update(stats)
			}
		}
	}()
	stop = func() {
		cancel()
		<-done
	}
	return stop
}

type FileSystemLayout struct {
	RemoteInstanceName string
	DigestFunction     repb.DigestFunction_Value
	Inputs             *repb.Tree
	InputFetcher       InputFetcher
	WorkingDirectory   string
	OutputDirectories  []string
	OutputFiles        []string
	OutputPaths        []string
}

// InputFetcher ensures that an input file is available in the local file cache.
type InputFetcher interface {
	Fetch(ctx context.Context, node *repb.FileNode) error
}

// CommandContainer provides an execution environment for commands.
type CommandContainer interface {
	// Returns the isolation type of this container.
	IsolationType() string

	// ExecutionWritesHostWorkspace returns whether command execution may
	// actively write to the host workspace. It returns false for containers
	// that run commands against a separate copy of the workspace, such as VMs.
	//
	// Containers that allow host workspace writes during execution are paused
	// before outputs are uploaded.
	ExecutionWritesHostWorkspace() bool

	// Run the given command within the container. It is approximately the same
	// as calling PullImageIfNecessary, Create, then Exec. Some implementations
	// also remove the container, but callers must still call Remove.
	Run(ctx context.Context, command *repb.Command, workingDir string, creds oci.Credentials) *interfaces.CommandResult

	// IsImageCached returns whether the configured image is cached locally.
	IsImageCached(ctx context.Context) (bool, error)

	// PullImage pulls the container image from the remote. It always
	// re-authenticates the request, but may serve the image from a local cache
	// if needed.
	PullImage(ctx context.Context, creds oci.Credentials) error

	// Create creates a new container and starts a top-level process inside it
	// (`sleep infinity`) so that it stays alive and running until explicitly
	// removed. Note, this works slightly differently than commands like
	// `docker create` or `ctr containers create` -- in addition to creating the
	// container, it also puts it in a "ready to execute" state by starting the
	// top level process.
	Create(ctx context.Context, workingDir string) error

	// Exec runs a command inside a container, with the same working dir set when
	// creating the container.
	//
	// If stdin is non-nil, the contents of stdin reader will be piped to the
	// stdin of the executed process. If stdout is non-nil, the stdout of the
	// executed process will be written to the stdout writer rather than being
	// written to the command result's stdout field (same for stderr).
	//
	// Implementations should populate UsageStats for the execution. If stats
	// are reported, they must reflect only the particular command executed.
	//
	// Implementations should NOT record usage stats for long-lived persistent
	// worker executions, and should instead implement [StatsTracker] so that
	// stats can be tracked while each work request is being fulfilled.
	Exec(ctx context.Context, command *repb.Command, stdio *interfaces.Stdio) *interfaces.CommandResult

	// Signal sends the given signal to all containerized processes.
	//
	// For now, only processes spawned via Run() are required to be signaled,
	// since it is more difficult to handle the Create()/Exec() case.
	//
	// If no processes are currently running, an error may be returned.
	Signal(ctx context.Context, sig syscall.Signal) error

	// Unpause un-freezes a container so that it can be used to execute commands.
	Unpause(ctx context.Context) error

	// Pause freezes a container so that it no longer consumes CPU resources.
	// Implementations must wait until all execution in the container has
	// stopped before returning.
	Pause(ctx context.Context) error

	// Remove kills any processes currently running inside the container and
	// removes any resources associated with the container itself. It is safe to
	// call remove if Create has not been called. If Create has been called but
	// failed, then Remove should remove any created resources if applicable.
	Remove(ctx context.Context) error

	// UnreclaimableHostMemoryBytes returns the container's current
	// unreclaimable host memory usage in bytes (excluding host-reclaimable
	// clean file page cache, while including guest page cache for VMs, which
	// is anonymous memory on the host).
	//
	// A `nil` value may be returned if memory usage is unknown.
	//
	// This is used by the OOM killer to select victims when the executor is
	// running low on memory, and by the runner pool for paused runner memory
	// accounting.
	UnreclaimableHostMemoryBytes(ctx context.Context) (*int64, error)
}

// StatsRecorder is an optional interface implemented by a [CommandContainer]
// that allows tracking usage stats outside of normal execution.
//
// Specifically, this can be used to report stats for persistent worker
// requests, in which tasks are executed by writing work requests to stdin then
// reading work requests from stdout, rather than calling Exec or Run (which
// would normally be responsible for reporting stats).
type StatsRecorder interface {
	RecordStats(ctx context.Context) (stop func() (*repb.UsageStats, error))
}

// VM is an interface implemented by containers backed by VMs (i.e. just
// Firecracker). This just exists to avoid depending on the Firecracker package
// on non-linux/amd64 platforms.
type VM interface {
	// SetTaskFileSystemLayout sets the input tree layout for the next task.
	// This is needed for isolation types that support lazy fetching, which
	// currently is only Firecracker.
	SetTaskFileSystemLayout(layout *FileSystemLayout)

	// SnapshotDebugString returns a string representing the cache key used for
	// VM snapshots, if applicable.
	SnapshotDebugString(ctx context.Context) string

	// VMConfig returns the VM's initialization config.
	VMConfig() *fcpb.VMConfiguration
}

// LiveRecyclable is an optional interface implemented by containers that
// normally recycle via external snapshots (e.g. Firecracker) when an instance
// should instead stay alive and paused in runner.pool between tasks.
type LiveRecyclable interface {
	// LiveRecyclable reports whether this container should be pooled live in
	// runner.pool rather than recycled via snapshots.
	LiveRecyclable() bool

	// Alive reports whether the underlying live container is still healthy
	// enough to be reused from the pool.
	Alive() bool

	// SetTask updates per-task state before reusing a pooled container.
	SetTask(task *repb.ScheduledTask)
}

// RecordImageFetchMetrics records the image fetch duration histogram.
// Counts are available via the histogram's _count suffix.
func RecordImageFetchMetrics(isolation, registry, trigger string, onDisk, hasCreds, useOCIFetcher bool, err error, duration time.Duration) {
	labels := prometheus.Labels{
		metrics.IsolationTypeLabel:           isolation,
		metrics.ImageFetchRegistryLabel:      registry,
		metrics.StatusLabel:                  ImagePullMetricStatus(err),
		metrics.ImageFetchOnDiskLabel:        strconv.FormatBool(onDisk),
		metrics.ImageFetchHasCredsLabel:      strconv.FormatBool(hasCreds),
		metrics.ImageFetchTriggerLabel:       trigger,
		metrics.ImageFetchUseOCIFetcherLabel: strconv.FormatBool(useOCIFetcher),
	}
	metrics.ImageFetchDurationUsec.With(labels).Observe(float64(duration.Microseconds()))
}

func LogImagePullError(ctx context.Context, imageRef, isolation, trigger string, useOCIFetcher bool, err error, duration time.Duration) {
	if !ShouldCountImagePullError(err) {
		return
	}
	log.CtxWarningf(ctx,
		"image_pull_error: image=%q registry=%s isolation=%s trigger=%s use_oci_fetcher=%v duration=%s err=%s",
		imageRef, oci.RegistryETLDPlusOne(imageRef), isolation, trigger, useOCIFetcher, duration, err)
}

// ImagePullMetricStatus returns the metrics status label for an image pull result.
func ImagePullMetricStatus(err error) string {
	if err == nil {
		return metrics.OCIFetcherStatusOK
	}
	if errors.Is(err, context.DeadlineExceeded) || status.IsDeadlineExceededError(err) {
		return metrics.OCIFetcherStatusTimeout
	}
	if errors.Is(err, context.Canceled) || status.IsCanceledError(err) {
		return metrics.OCIFetcherStatusCanceled
	}
	if !ShouldCountImagePullError(err) {
		return metrics.OCIFetcherStatusUserError
	}
	return metrics.OCIFetcherStatusError
}

// ShouldCountImagePullError reports whether a failed image pull should count as
// an image pull error in metrics and logs. This is based on the gRPC status code
// intentionally constructed at the call site, not the error message text.
func ShouldCountImagePullError(err error) bool {
	if err == nil {
		return false
	}
	switch gstatus.Code(err) {
	case codes.InvalidArgument, codes.NotFound, codes.AlreadyExists, codes.PermissionDenied, codes.Unauthenticated, codes.FailedPrecondition, codes.OutOfRange:
		return false
	default:
		return true
	}
}

// PullImageIfNecessary pulls the image configured for the container if it
// is not cached locally.
func PullImageIfNecessary(ctx context.Context, env environment.Env, ctr CommandContainer, creds oci.Credentials, imageRef string, useOCIFetcher bool) error {
	if *debugUseLocalImagesOnly || imageRef == "" {
		return nil
	}

	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	if *imagePullTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *imagePullTimeout)
		defer cancel()
	}

	start := time.Now()
	cached, err := pullImageIfNecessary(ctx, env, ctr, creds, imageRef)
	duration := time.Since(start)
	RecordImageFetchMetrics(
		ctr.IsolationType(),
		oci.RegistryETLDPlusOne(imageRef),
		metrics.ImageFetchTriggerExecution,
		cached,
		!creds.IsEmpty(),
		useOCIFetcher,
		err,
		duration,
	)
	LogImagePullError(ctx, imageRef, ctr.IsolationType(), metrics.ImageFetchTriggerExecution, useOCIFetcher, err, duration)
	if err != nil {
		// make sure we always return Unavailable if the context deadline
		// was exceeded
		if err == context.DeadlineExceeded || ctx.Err() != nil {
			return status.UnavailableErrorf("%s", status.Message(err))
		}
		return err
	}
	return nil
}

// pullImageIfNecessary returns (cached, err) where cached indicates whether
// the image was already present on the executor.
func pullImageIfNecessary(ctx context.Context, env environment.Env, ctr CommandContainer, creds oci.Credentials, imageRef string) (bool, error) {
	cacheAuth := env.GetImageCacheAuthenticator()
	if cacheAuth == nil || env.GetAuthenticator() == nil {
		// If we don't have an authenticator available, fall back to
		// authenticating the creds with the image registry on every request.
		slowPullWarnOnce.Do(func() {
			log.CtxWarningf(ctx, "Authentication is not properly configured; this will result in slower image pulls.")
		})
		return false, ctr.PullImage(ctx, creds)
	}

	// TODO(iain): the auth/existence/pull synchronization is getting unruly.
	// TODO: this (and the similar map in podman.go) can theoretically leak
	// memory, though in practice it shouldn't be a problem.
	uncastmu, _ := pullOperations.LoadOrStore(hash.Strings(ctr.IsolationType(), imageRef), &sync.Mutex{})
	mu, ok := uncastmu.(*sync.Mutex)
	if !ok {
		alert.UnexpectedEvent("loaded mutex from sync.map that isn't a mutex!")
		return false, status.InternalError("PullImageIfNecessary failed: cannot obtain mutex")
	}
	mu.Lock()
	defer mu.Unlock()
	onDisk, err := ctr.IsImageCached(ctx)
	if err != nil {
		return false, err
	}
	cacheToken, err := NewImageCacheToken(ctx, env, creds, imageRef)
	if err != nil {
		return false, status.WrapError(err, "create image cache token")
	}
	// If the image is cached and these credentials have been used recently
	// by this group to pull the image, no need to re-auth.
	if onDisk && cacheAuth.IsAuthorized(cacheToken) {
		return true, nil
	}
	if err := ctr.PullImage(ctx, creds); err != nil {
		return onDisk, err
	}
	// Pull was successful, which means auth was successful. Refresh the token so
	// we don't have to keep re-authenticating on every action until the token
	// expires.
	cacheAuth.Refresh(cacheToken)
	return onDisk, nil
}

// NewImageCacheToken returns the token representing the authenticated group ID,
// pull credentials, and image ref. For the same sets of those values, the
// same token is always returned.
func NewImageCacheToken(ctx context.Context, env environment.Env, creds oci.Credentials, imageRef string) (interfaces.ImageCacheToken, error) {
	groupID := ""
	u, err := env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		if !authutil.IsAnonymousUserError(err) {
			return interfaces.ImageCacheToken{}, err
		}
	} else {
		groupID = u.GetGroupID()
	}
	return interfaces.ImageCacheToken{
		GroupID:  groupID,
		ImageRef: imageRef,
	}, nil
}

// imageCacheAuthenticator grants access to short-lived tokens for accessing
// locally cached images without needing to re-authenticate with the remote
// registry (which can be slow).
type imageCacheAuthenticator struct {
	opts ImageCacheAuthenticatorOpts

	mu               sync.Mutex // protects(tokenExpireTimes)
	tokenExpireTimes map[interfaces.ImageCacheToken]time.Time
}

type ImageCacheAuthenticatorOpts struct {
	// TokenTTL controls how long tokens can be used to access locally cached
	// images until re-authentication with the remote registry is required.
	TokenTTL time.Duration
}

func NewImageCacheAuthenticator(opts ImageCacheAuthenticatorOpts) *imageCacheAuthenticator {
	if opts.TokenTTL == 0 {
		opts.TokenTTL = defaultImageCacheTokenTTL
	}
	return &imageCacheAuthenticator{
		opts:             opts,
		tokenExpireTimes: map[interfaces.ImageCacheToken]time.Time{},
	}
}

func (a *imageCacheAuthenticator) IsAuthorized(token interfaces.ImageCacheToken) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.purgeExpiredTokens()
	_, ok := a.tokenExpireTimes[token]
	return ok
}

func (a *imageCacheAuthenticator) Refresh(token interfaces.ImageCacheToken) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.tokenExpireTimes[token] = time.Now().Add(a.opts.TokenTTL)
}

func (a *imageCacheAuthenticator) purgeExpiredTokens() {
	for token, expireTime := range a.tokenExpireTimes {
		if time.Now().After(expireTime) {
			delete(a.tokenExpireTimes, token)
		}
	}
}

// Parses a "USER[:GROUP]" string, which has the same semantics as docker/
// podman's '--user' flag.
func ParseUserGroup(input string) (user *unixcred.NameOrID, group *unixcred.NameOrID, err error) {
	if input == "" {
		return nil, nil, fmt.Errorf("input string is empty")
	}
	parts := strings.Split(input, ":")
	if len(parts) > 2 {
		return nil, nil, fmt.Errorf("invalid format, too many colons in input %q", input)
	}
	u := parts[0]
	var g string
	if len(parts) == 2 {
		g = parts[1]
	}
	if u == "" {
		return nil, nil, fmt.Errorf("user part is required in input %q", input)
	}
	if uid, err := strconv.ParseUint(u, 10, 32); err == nil {
		user = &unixcred.NameOrID{ID: uint32(uid)}
	} else {
		user = &unixcred.NameOrID{Name: u}
	}
	if g != "" {
		if gid, err := strconv.ParseUint(g, 10, 32); err == nil {
			group = &unixcred.NameOrID{ID: uint32(gid)}
		} else {
			group = &unixcred.NameOrID{Name: g}
		}
	}
	return user, group, nil
}

// TracedCommandContainer is a wrapper that creates tracing spans for all
// CommandContainer methods. It also provides some basic protection against race
// conditions, such as preventing Remove() from being called twice or while
// other operations are in progress.
type TracedCommandContainer struct {
	implAttr attribute.KeyValue

	// This mutex is used only to prevent Remove() from being called
	// concurrently with other operations. Exec() may be called concurrently
	// with Pause() and Unpause() because persistent workers are implemented
	// using a long-running Exec() operation.
	mu       sync.RWMutex
	removed  bool
	Delegate CommandContainer

	pauseDuration time.Duration
}

func (t *TracedCommandContainer) IsolationType() string {
	return t.Delegate.IsolationType()
}

func (t *TracedCommandContainer) ExecutionWritesHostWorkspace() bool {
	return t.Delegate.ExecutionWritesHostWorkspace()
}

func (t *TracedCommandContainer) Run(ctx context.Context, command *repb.Command, workingDir string, creds oci.Credentials) *interfaces.CommandResult {
	t.pauseDuration = 0
	ctx, span := tracing.StartSpan(ctx, trace.WithAttributes(t.implAttr))
	defer span.End()

	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.removed {
		return &interfaces.CommandResult{ExitCode: noExitCode, Error: ErrRemoved}
	}

	return t.Delegate.Run(ctx, command, workingDir, creds)
}

func (t *TracedCommandContainer) IsImageCached(ctx context.Context) (bool, error) {
	ctx, span := tracing.StartSpan(ctx, trace.WithAttributes(t.implAttr))
	defer span.End()

	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.removed {
		return false, ErrRemoved
	}

	return t.Delegate.IsImageCached(ctx)
}

func (t *TracedCommandContainer) PullImage(ctx context.Context, creds oci.Credentials) error {
	ctx, span := tracing.StartSpan(ctx, trace.WithAttributes(t.implAttr))
	defer span.End()

	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.removed {
		return ErrRemoved
	}

	return t.Delegate.PullImage(ctx, creds)
}

func (t *TracedCommandContainer) Create(ctx context.Context, workingDir string) error {
	ctx, span := tracing.StartSpan(ctx, trace.WithAttributes(t.implAttr))
	defer span.End()

	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.removed {
		return ErrRemoved
	}

	return t.Delegate.Create(ctx, workingDir)
}

func (t *TracedCommandContainer) Exec(ctx context.Context, command *repb.Command, opts *interfaces.Stdio) *interfaces.CommandResult {
	t.pauseDuration = 0
	ctx, span := tracing.StartSpan(ctx, trace.WithAttributes(t.implAttr))
	defer span.End()

	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.removed {
		return &interfaces.CommandResult{ExitCode: noExitCode, Error: ErrRemoved}
	}

	return t.Delegate.Exec(ctx, command, opts)
}

func (t *TracedCommandContainer) Signal(ctx context.Context, sig syscall.Signal) error {
	ctx, span := tracing.StartSpan(ctx, trace.WithAttributes(t.implAttr))
	defer span.End()

	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.removed {
		return ErrRemoved
	}

	return t.Delegate.Signal(ctx, sig)
}

func (t *TracedCommandContainer) Unpause(ctx context.Context) error {
	ctx, span := tracing.StartSpan(ctx, trace.WithAttributes(t.implAttr))
	defer span.End()

	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.removed {
		return ErrRemoved
	}

	return t.Delegate.Unpause(ctx)
}

func (t *TracedCommandContainer) Pause(ctx context.Context) error {
	ctx, span := tracing.StartSpan(ctx, trace.WithAttributes(t.implAttr))
	defer span.End()

	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.removed {
		return ErrRemoved
	}

	start := time.Now()
	err := t.Delegate.Pause(ctx)
	t.pauseDuration = time.Since(start)
	return err
}

func (t *TracedCommandContainer) Remove(ctx context.Context) error {
	ctx, span := tracing.StartSpan(ctx, trace.WithAttributes(t.implAttr))
	defer span.End()

	// Get an *exclusive* lock here to ensure any other concurrent operations
	// are completed before we remove.
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.removed {
		return ErrRemoved
	}
	t.removed = true

	return t.Delegate.Remove(ctx)
}

func (t *TracedCommandContainer) RecordStats(ctx context.Context) func() (*repb.UsageStats, error) {
	if st, ok := t.Delegate.(StatsRecorder); ok {
		return st.RecordStats(ctx)
	} else {
		return func() (*repb.UsageStats, error) { return nil, nil }
	}
}

func (t *TracedCommandContainer) UnreclaimableHostMemoryBytes(ctx context.Context) (*int64, error) {
	ctx, span := tracing.StartSpan(ctx, trace.WithAttributes(t.implAttr))
	defer span.End()

	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.removed {
		return nil, ErrRemoved
	}

	return t.Delegate.UnreclaimableHostMemoryBytes(ctx)
}

func (t *TracedCommandContainer) PostCompletionStats() *espb.PostCompletionStats {
	type postCompletionStatsProvider interface {
		PostCompletionStats() *espb.PostCompletionStats
	}
	stats := &espb.PostCompletionStats{}
	if p, ok := t.Delegate.(postCompletionStatsProvider); ok {
		if s := p.PostCompletionStats(); s != nil {
			stats = s
		} else {
			log.Debugf("container type %T returned nil PostCompletionStats", t.Delegate)
		}
	}
	stats.PauseDurationUsec = t.pauseDuration.Microseconds()
	return stats
}

func NewTracedCommandContainer(delegate CommandContainer) *TracedCommandContainer {
	return &TracedCommandContainer{
		Delegate: delegate,
		implAttr: attribute.String("container.impl", fmt.Sprintf("%T", delegate)),
	}
}

func AnonymousRecyclingEnabled() bool {
	// If the executor is registered to the app without auth, then anonymous
	// recycling should be enabled. Otherwise, it's only enabled if the debug
	// flag is set.
	return executor_auth.APIKey() == "" || *debugEnableAnonymousRecycling
}
