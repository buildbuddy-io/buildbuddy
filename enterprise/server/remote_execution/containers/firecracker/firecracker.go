package firecracker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	crand "crypto/rand"
	_ "embed"

	"github.com/armon/circbuf"
	"github.com/bazelbuild/rules_go/go/runfiles"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/auth"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/oci/ociconv"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/block_io"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/cgroup"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/commandutil"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/container"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/copy_on_write"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/execution_experiments"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/oom"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/snaploader"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/snaputil"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/uffd"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/vbd"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/vmexec_client"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/tasksize"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/cpuset"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/diskimage"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/ext4"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/oci"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/usernet"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/vext4"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/vfs_server"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/vsock"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/resources"
	"github.com/buildbuddy-io/buildbuddy/server/util/background"
	"github.com/buildbuddy-io/buildbuddy/server/util/disk"
	"github.com/buildbuddy-io/buildbuddy/server/util/error_util"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/hash"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/networking"
	"github.com/buildbuddy-io/buildbuddy/server/util/platform"
	"github.com/buildbuddy-io/buildbuddy/server/util/retry"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/tracing"
	"github.com/buildbuddy-io/buildbuddy/server/util/uuid"
	"github.com/buildbuddy-io/buildbuddy/third_party/singleflight"
	"github.com/firecracker-microvm/firecracker-go-sdk/client/operations"
	"github.com/klauspost/cpuid/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"

	vmsupport_bundle "github.com/buildbuddy-io/buildbuddy/enterprise/vmsupport"
	cappb "github.com/buildbuddy-io/buildbuddy/proto/capability"
	espb "github.com/buildbuddy-io/buildbuddy/proto/execution_stats"
	fcpb "github.com/buildbuddy-io/buildbuddy/proto/firecracker"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	scpb "github.com/buildbuddy-io/buildbuddy/proto/scheduler"
	vmxpb "github.com/buildbuddy-io/buildbuddy/proto/vmexec"
	vmfspb "github.com/buildbuddy-io/buildbuddy/proto/vmvfs"
	fcclient "github.com/firecracker-microvm/firecracker-go-sdk"
	fcmodels "github.com/firecracker-microvm/firecracker-go-sdk/client/models"
	hlpb "google.golang.org/grpc/health/grpc_health_v1"
	tspb "google.golang.org/protobuf/types/known/timestamppb"
)

var (
	uffdNUMABinding                       = flag.Bool("executor.firecracker_uffd_numa_binding", false, "Prefer the VM NUMA node for UFFD allocations.")
	firecrackerCgroupVersion              = flag.String("executor.firecracker_cgroup_version", "", "Specifies the cgroup version for firecracker to use.")
	debugStreamVMLogs                     = flag.Bool("executor.firecracker_debug_stream_vm_logs", false, "Stream firecracker VM logs to the terminal.")
	debugTerminal                         = flag.Bool("executor.firecracker_debug_terminal", false, "Run an interactive terminal in the Firecracker VM connected to the executor's controlling terminal. For debugging only.")
	dieOnFirecrackerFailure               = flag.Bool("executor.die_on_firecracker_failure", false, "Makes the host executor process die if any command orchestrating or running Firecracker fails. Useful for capturing failures preemptively. WARNING: using this option MAY leave the host machine in an unhealthy state on Firecracker failure; some post-hoc cleanup may be necessary.")
	workspaceDiskSlackSpaceMB             = flag.Int64("executor.firecracker_workspace_disk_slack_space_mb", 2_000, "Extra space to allocate to firecracker workspace disks, in megabytes. ** Experimental **")
	healthCheckInterval                   = flag.Duration("executor.firecracker_health_check_interval", 10*time.Second, "How often to run VM health checks while tasks are executing.")
	healthCheckTimeout                    = flag.Duration("executor.firecracker_health_check_timeout", 30*time.Second, "Timeout for VM health check requests.")
	overprovisionCPUs                     = flag.Int("executor.firecracker_overprovision_cpus", 3, "Number of CPUs to overprovision for VMs. This allows VMs to more effectively utilize CPU resources on the host machine. Set to -1 to allow all VMs to use max CPU.")
	netPoolSize                           = flag.Int("executor.firecracker_network_pool_size", -1, "Limit on the number of networks to be reused between VMs, applied independently to each mode-specific pool (local, external). Setting to 0 disables pooling. Setting to -1 uses the recommended default.")
	firecrackerVMDockerMirrors            = flag.Slice("executor.firecracker_vm_docker_mirrors", []string{}, "Registry mirror hosts (and ports) for public Docker images. Only used if InitDockerd is set to true.")
	firecrackerVMDockerInsecureRegistries = flag.Slice("executor.firecracker_vm_docker_insecure_registries", []string{}, "Tell Docker to communicate over HTTP with these URLs. Only used if InitDockerd is set to true.")
	firecrackerVMResolvConfPath           = flag.String("executor.firecracker_vm_resolv_conf", "", "Path to a resolv.conf file to use inside firecracker VMs. If empty, VMs use default nameservers (8.8.8.8, 8.8.4.4, 1.1.1.1).")
	enableLinux6_18                       = flag.Bool("executor.firecracker_enable_linux_6_18", false, "Enable the 6.18 guest kernel for firecracker microVMs. x86_64 only.", flag.Internal)
	genericVMPoolMaxSize                  = flag.Int("executor.firecracker_generic_vm_pool_max_size", 0, "Max VMs per generic snapshot shape to restore ahead of time, so that tasks only need to attach their container root. Each pool grows when tasks arrive faster than it can restore VMs, and shrinks as demand falls. 0 disables pooling.")
	genericVMPoolIdleTTL                  = flag.Duration("executor.firecracker_generic_vm_pool_idle_ttl", 30*time.Minute, "Replace pooled generic VMs idle for longer than this. Pooled VMs hard-link their snapshot's chunks, so this bounds how long they keep disk space that the file cache has already evicted, including chunks of snapshots that have since been rebuilt.")
	genericVMPoolMaxRestores              = flag.Int("executor.firecracker_generic_vm_pool_max_concurrent_restores", 8, "Max pooled generic VMs restored at once, across all shapes.")
	uploadVMLogsOnSuccess                 = flag.Bool("executor.firecracker_upload_vm_logs_on_success", false, "Upload VM logs for successful actions. Failed actions always include VM logs.", flag.Internal)
	enableGenericSnapshots                = flag.Bool("executor.firecracker_enable_generic_snapshots", false, "Build generic snapshots on startup for each shape that fits on the executor. Actions with use-generic-snapshot are rounded up to the smallest shape that fits them.")
	requireACWriteForLocalSnapshots       = flag.Bool("executor.firecracker_require_ac_write_for_local_snapshots", false, "Require action cache write capability to save task snapshots locally.")
	genericErofsRoot                      = flag.Bool("executor.firecracker_generic_erofs_root", true, "Give generic snapshot VMs a read-only EROFS container root under an overlay whose writes go to a sparse ext4 scratch disk.", flag.Internal)
	enablePCI                             = flag.Bool("executor.firecracker_enable_pci", true, "Enable PCI for firecracker VMs. Should only be enabled if firecracker version is v1.14.4+.", flag.Internal)
	enableTransparentHugePages            = flag.Bool("executor.firecracker_transparent_huge_pages", false, "Enable transparent huge pages for non-recyclable Firecracker VMs.")
	dnsOverrides                          = flag.Slice("executor.firecracker_dns_overrides", []*networking.DNSOverride{}, "DNS entries to override in the guest.")

	forceRemoteSnapshotting = flag.Bool("debug_force_remote_snapshots", false, "When remote snapshotting is enabled, force remote snapshotting even for tasks which otherwise wouldn't support it.")
	disableWorkspaceSync    = flag.Bool("debug_disable_firecracker_workspace_sync", false, "Do not sync the action workspace to the guest, instead using the existing workspace from the VM snapshot.")
	debugDisableCgroup      = flag.Bool("debug_disable_cgroup", false, "Disable firecracker cgroup setup.")
	useVMExecReadySignal    = flag.Bool("executor.firecracker_vmexec_ready_signal", true, "Wait for a guest-initiated readiness signal before dialing vmexec after VM startup. Falls back to the existing polling dial if no signal arrives.")
)

//go:embed guest_api_hash.sha256
var GuestAPIHash string

const (
	mib = 1 << 20

	// goinitVersion determines the version of the go init binary that this
	// executor supports. This version needs to be bumped when making
	// incompatible changes to the goinit binary. This includes but is not
	// limited to:
	//
	// - Adding new platform prop based features that depend on goinit support,
	//   such as dockerd init options.
	// - Adding new features to the vmexec.Exec service.
	//
	// We manually maintain this version instead of using a hash of the goinit
	// binary because we expect the hash to be unstable, likely changing with
	// each executor release.
	//
	// NOTE: this is part of the snapshot cache key, so bumping this version
	// will make existing cached snapshots unusable.
	GuestAPIVersion = "20"

	// How long to wait when dialing the vmexec server inside the VM.
	vSocketDialTimeout = 60 * time.Second
	// Preserve compatibility with snapshots whose guest predates the readiness
	// notifier. When enabled, wait this long before falling back to polling.
	vmExecReadySignalFallbackTimeout = 1 * time.Second

	// How long to wait for the jailer directory to be created.
	jailerDirectoryCreationTimeout = 1 * time.Second

	// The firecracker socket path (will be relative to the chroot).
	firecrackerSocketPath = "/run/fc.sock"

	// The vSock path (also relative to the chroot).
	firecrackerVSockPath = "/run/v.sock"

	// UFFD socket path relative to the chroot.
	uffdSockName = "uffd.sock"

	// The names to use when creating snapshots (relative to chroot).
	vmStateSnapshotName = "vmstate.snap"
	fullMemSnapshotName = "full-mem.snap"
	diffMemSnapshotName = "diff-mem.snap"
	// Directory storing the memory file chunks.
	memoryChunkDirName = snaputil.MemoryFileName

	fullSnapshotType = "Full"
	diffSnapshotType = "Diff"
	noSnapshotType   = "None"

	mergeDiffSnapshotConcurrency = 4
	// Firecracker writes changed blocks in 4Kb blocks.
	mergeDiffSnapshotBlockSize = 4096

	// Size of machine log tail to retain in memory so that we can parse logs for
	// errors.
	vmLogTailBufSize = 1024 * 128 // 128 KB
	// File name of the VM logs in CommandResult.AuxiliaryLogs
	vmLogTailFileName = "vm_log_tail.txt"
	// Log prefix used by goinit when logging fatal errors.
	fatalInitLogPrefix = "die: "

	// Shared FUSE mount directory name inside the chroot.
	// Example:
	//	"{chrootPath}/fuse/rootfs.ext4"
	//	"{chrootPath}/fuse/rootfs.erofs"
	//	"{chrootPath}/fuse/scratchfs.ext4"
	//	"{chrootPath}/fuse/workspacefs.ext4"
	fuseDirName = "fuse"
	// Legacy chroot-relative path for EXT4 rootfs, symlinked to ../fuse/rootfs.ext4
	// so snapshots referencing the old path remain restorable.
	legacyRootVBDDir  = "rootfs.vbd"
	legacyRootVBDFile = "file"
	// Suffix for the separate memory-snapshot export VBD mount.
	vbdMountDirSuffix = ".vbd"

	// Name of the empty file used as a placeholder for the workspace drive.
	emptyFileName = "empty.bin"

	// The workspacefs image name and drive ID.
	workspaceFSName  = "workspacefs.ext4"
	workspaceDriveID = "workspacefs"

	// The scratchfs image name and drive ID.
	scratchFSName  = "scratchfs.ext4"
	scratchDriveID = "scratchfs"
	// The rootfs image names and drive ID (merged containerfs + scratchfs).
	rootFSName    = "rootfs.ext4"
	rootErofsName = "rootfs.erofs"
	rootDriveID   = "rootfs"
	// minScratchDiskSizeBytes is the minimum size needed for the scratch disk.
	// This is needed because the init binary needs some space to copy files around.
	minScratchDiskSizeBytes = 64e6

	// genericScratchDiskSizeBytes is the size of the sparse scratch disk that
	// holds root filesystem writes in VMs with an EROFS root. It fits
	// tasksize.MaxEstimatedFreeDiskRecycleFalse plus ext4 metadata.
	genericScratchDiskSizeBytes = 200 << 30

	// genericGuestKernelReserveBytes is memory left outside the guest /task
	// cgroup so the guest kernel and vmexec aren't starved or panicked when a
	// task hits its memory limit.
	genericGuestKernelReserveBytes = 256 * mib

	// Growth buffer added to a task's memory estimate when picking a generic
	// snapshot shape or non-generic fallback VM size.
	genericSizeBufferFraction = 0.2

	// Guest /task memory.max bounds relative to the task's estimate so small or
	// CPU-heavy VMs don't fill gigabytes of unreclaimable host RAM with guest
	// page cache.
	genericGuestMemLimitMultiplier = 1.5
	genericGuestMemLimitAddBytes   = 512 * mib

	// Chunk size to use when creating COW images from files.
	cowChunkSizeInPages = 1000

	// The containerfs image name.
	containerFSName = "containerfs.ext4"

	// The networking deets for host and vm interfaces.
	// All VMs are configured with the same IP and tap device via boot args,
	// but because they run inside of a network namespace, they do not
	// conflict. More details here:
	// https://github.com/firecracker-microvm/firecracker/blob/main/docs/snapshotting/network-for-clones.md
	tapDeviceName = "vmtap0"
	tapDeviceMac  = "7a:a8:fa:dc:76:b7"
	tapIP         = "192.168.241.1"
	tapAddr       = tapIP + "/29"

	vmIP    = "192.168.241.2"
	vmAddr  = vmIP + "/29"
	vmIface = "eth0"

	// https://access.redhat.com/documentation/en-us/red_hat_enterprise_linux/7/html/networking_guide/sec-configuring_ip_networking_from_the_kernel_command_line
	// ip<client-IP-number>:[<server-id>]:<gateway-IP-number>:<netmask>:<client-hostname>:<interface>:{dhcp|dhcp6|auto6|on|any|none|off}
	machineIPBootArgs = "ip=" + vmIP + ":::255.255.255.48::" + vmIface + ":off"

	// This is pretty arbitrary limit -- when vmIdx gets this big it will
	// roll over to 0, causing new VMs to start re-using old local IPs. But
	// net namespaces are deleted upon VM removal, so this should not cause
	// any issue. If more than this many VMs were active on a single host at
	// once -- it would cause an error.
	maxVMSPerHost = 1000

	// The default path in the guest where the workspace is mounted.
	defaultWorkspaceMountDir = "/workspace"

	// The path in the guest where VFS is mounted.
	guestVFSMountDir = "/vfs"

	// Timeout when mounting/unmounting the workspace within the guest.
	mountTimeout = 1 * time.Minute

	// Timeout when waiting for dockerd to initialize within the guest.
	dockerdInitTimeout = 30 * time.Second

	// How long to allow for the VM to be finalized (paused, outputs copied, etc.)
	finalizationTimeout = 10 * time.Second

	// Firecracker does not allow VMs over a certain size.
	// See MAX_SUPPORTED_VCPUS in firecracker repo.
	firecrackerMaxCPU = 32

	// The max amount of time we'll wait for the balloon to expand to the target size.
	maxUpdateBalloonDuration = 30 * time.Second

	// Stop waiting for the balloon early if it has made no meaningful
	// progress toward its target size for this long. Gives the balloon a
	// second chance in case resource contention temporarily stalls it.
	balloonStallTimeout = 5 * time.Second

	// Special file that actions can create in the workspace directory to
	// invalidate the snapshot the action was run in. This can be written
	// if the action detects that the snapshot was corrupted upon startup.
	invalidateSnapshotMarkerFile = ".BUILDBUDDY_INVALIDATE_SNAPSHOT"
)

var (
	vmIdx   int
	vmIdxMu sync.Mutex

	fatalErrPattern             = regexp.MustCompile(`\b` + fatalInitLogPrefix + `(.*)`)
	slowInterruptWarningPattern = regexp.MustCompile(`hrtimer: interrupt took \d+ ns`)
)

func isExplicitFirecracker(task *repb.ExecutionTask) bool {
	return platform.FindEffectiveValue(task, platform.WorkloadIsolationPropertyName) == string(platform.FirecrackerContainerType)
}

// networkMode derives the desired Firecracker NetworkMode from the task's
// platform properties.
//
// Tasks that explicitly request workload-isolation-type=firecracker preserve
// existing Firecracker semantics (only "network" is consulted, defaulting to
// external). Tasks without an explicit firecracker isolation type follow
// OCI/Docker networking semantics and default to off.
func networkMode(props *platform.Properties, explicitFirecracker bool) (fcpb.NetworkMode, error) {
	if explicitFirecracker {
		return firecrackerNetworkMode(props.Network, props.InitDockerd)
	}
	effective, err := platform.GetEffectiveDockerNetwork(props.Network, props.DockerNetwork)
	if err != nil {
		return fcpb.NetworkMode_NETWORK_MODE_UNSPECIFIED, err
	}
	switch effective {
	case "", "off", "none":
		if props.InitDockerd {
			return fcpb.NetworkMode_NETWORK_MODE_LOCAL, nil
		}
		return fcpb.NetworkMode_NETWORK_MODE_OFF, nil
	case "bridge":
		return fcpb.NetworkMode_NETWORK_MODE_EXTERNAL, nil
	default:
		return fcpb.NetworkMode_NETWORK_MODE_UNSPECIFIED, status.InvalidArgumentErrorf("unsupported network option %q", effective)
	}
}

func firecrackerNetworkMode(network string, initDockerd bool) (fcpb.NetworkMode, error) {
	if network == "external" || network == "" {
		return fcpb.NetworkMode_NETWORK_MODE_EXTERNAL, nil
	}
	if network == "off" {
		if initDockerd {
			return fcpb.NetworkMode_NETWORK_MODE_LOCAL, nil
		}
		return fcpb.NetworkMode_NETWORK_MODE_OFF, nil
	}
	return fcpb.NetworkMode_NETWORK_MODE_UNSPECIFIED, status.InvalidArgumentErrorf("unsupported network option %q", network)
}

// networkingEnabled returns true if the VM has any networking capability.
func networkingEnabled(mode fcpb.NetworkMode) bool {
	// UNSPECIFIED defaults to EXTERNAL for backward compatibility.
	return mode != fcpb.NetworkMode_NETWORK_MODE_OFF
}

// externalNetworkingEnabled returns true if the VM can access external networks.
func externalNetworkingEnabled(mode fcpb.NetworkMode) bool {
	// UNSPECIFIED defaults to EXTERNAL for backward compatibility.
	return mode == fcpb.NetworkMode_NETWORK_MODE_UNSPECIFIED || mode == fcpb.NetworkMode_NETWORK_MODE_EXTERNAL
}

func init() {
	// Configure firecracker request timeout (default: 500ms).
	//
	// We're increasing it from the default here since we do some remote reads
	// during ResumeVM to handle page faults with UFFD.
	os.Setenv("FIRECRACKER_GO_SDK_REQUEST_TIMEOUT_MILLISECONDS", fmt.Sprint(60_000))
}

func openFile(ctx context.Context, fsys fs.FS, fileName string) (io.ReadCloser, error) {
	// If the file exists on the filesystem, use that.
	if path, err := exec.LookPath(fileName); err == nil {
		log.CtxDebugf(ctx, "Located %q at %s", fileName, path)
		return os.Open(path)
	}

	// Otherwise try to find it in the provided fs
	return fsys.Open(fileName)
}

// Returns the cgroup version available on this machine, which is determined by
// reading the filesystem type of /sys/fs/cgroup/.
//
// More info here: https://kubernetes.io/docs/concepts/architecture/cgroups/
// TODO(iain): preemptively get this in a provider a la Provider in podman.go.
func getCgroupVersion() (string, error) {
	if *firecrackerCgroupVersion != "" {
		return *firecrackerCgroupVersion, nil
	}
	var stat unix.Statfs_t
	if err := unix.Statfs("/sys/fs/cgroup/", &stat); err != nil {
		return "", status.UnavailableErrorf("Error determining system cgroup version: %v", err)
	}

	switch stat.Type {
	case unix.CGROUP2_SUPER_MAGIC: // 0x63677270
		return "2", nil
	case unix.CGROUP_SUPER_MAGIC /* 0x27e0eb */, unix.TMPFS_MAGIC /* 0x01021994 */ :
		return "1", nil
	default:
		return "", status.InternalErrorf("No cgroup version found (system reported unsupported filesystem magic 0x%x)", stat.Type)
	}
}

// vmConfigurationHash computes a hash of the VM configuration.
// This hash is used in the snapshot key, as it contains details about VM properties
// that cannot be changed across snapshot/resume cycles.
func vmConfigurationHash(config *fcpb.VMConfiguration) string {
	configClone := config.CloneVT()
	// Exclude the guest kernel version from the snapshot key so workloads can
	// continue to resume existing snapshots after the default guest kernel changes.
	// Restoring a snapshot resumes the kernel captured in its memory, so a series of snapshots
	// will always resume from the same guest kernel the VM was originally created with.
	configClone.GuestKernelVersion = ""
	cd, err := digest.ComputeForMessage(configClone, repb.DigestFunction_SHA256)
	if err != nil {
		return ""
	}
	return cd.GetHash()
}

// putFileIntoDir finds "fileName" on the local filesystem, in runfiles, or
// in the bundle. It then puts that file into destdir (via hardlink or copying)
// and returns a path to the file in the new location. Files are written in
// a content-addressable-storage-based location, so when files are updated they
// will be put into new paths.
func putFileIntoDir(ctx context.Context, fsys fs.FS, fileName, destDir string, mode fs.FileMode) (string, error) {
	f, err := openFile(ctx, fsys, fileName)
	if err != nil {
		return "", err
	}
	// If fileReader is still nil, the file was not found, so return an error.
	if f == nil {
		return "", status.NotFoundErrorf("File %q not found on fs, in runfiles or in bundle.", fileName)
	}
	defer f.Close()

	// Compute the file hash to determine the new location where it should be written.
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	fileHash := hex.EncodeToString(h.Sum(nil))
	fileHome := filepath.Join(destDir, "executor", fileHash)
	if err := disk.EnsureDirectoryExists(fileHome); err != nil {
		return "", err
	}
	casPath := filepath.Join(fileHome, filepath.Base(fileName))
	if exists, err := disk.FileExists(ctx, casPath); err == nil && exists {
		log.CtxDebugf(ctx, "Found existing %q in path: %q", fileName, casPath)
		return casPath, nil
	}
	// Write the file to the new location if it does not exist there already.
	f, err = openFile(ctx, fsys, fileName)
	if err != nil {
		return "", err
	}
	defer f.Close()
	writer, err := disk.FileWriter(ctx, casPath)
	if err != nil {
		return "", err
	}
	if _, err := io.Copy(writer, f); err != nil {
		return "", err
	}
	if err := writer.Commit(); err != nil {
		return "", err
	}
	if err := writer.Close(); err != nil {
		return "", err
	}
	log.CtxDebugf(ctx, "Put %q into new path: %q", fileName, casPath)
	return casPath, nil
}

func getLogrusLogger() *logrus.Entry {
	logrusLogger := logrus.New()
	logrusLogger.SetLevel(logrus.ErrorLevel)
	if *debugStreamVMLogs {
		logrusLogger.SetLevel(logrus.TraceLevel)
	}
	return logrus.NewEntry(logrusLogger)
}

func checkIfFilesExist(targetDir string, files ...string) bool {
	for _, f := range files {
		fileName := filepath.Base(f)
		newPath := filepath.Join(targetDir, fileName)
		if _, err := os.Stat(newPath); err != nil {
			return false
		}
	}
	return true
}

// ExecutorConfig contains configuration that is computed once at executor
// startup and applies to all VMs created by the executor.
type ExecutorConfig struct {
	JailerRoot string
	CacheRoot  string

	InitrdImagePath       string
	GuestKernelImagePath  string
	FirecrackerBinaryPath string
	JailerBinaryPath      string

	// DefaultGuestKernelVersion is the guest kernel version from deps.bzl that we use
	// to create new VMs.
	// Workloads can still resume from snapshots built with a different guest kernel version.
	DefaultGuestKernelVersion string
	HostKernelVersion         string
	FirecrackerVersion        string
	GuestAPIVersion           string
	InitrdVersion             string

	GuestKernelImagePath6_18 string
	GuestKernelVersion6_18   string
}

var (
	// set by x_defs in BUILD file
	initrdRunfilePath      string
	vmlinuxRunfilePath     string
	vmlinux6_18RunfilePath string
)

// GetExecutorConfig computes the ExecutorConfig for this executor instance.
//
// WARNING: The given buildRootDir will be used as the jailer root dir. Because
// of the limitation on the length of unix sock file paths (103), this directory
// path needs to be short. Specifically, a full sock path will look like:
// /tmp/firecracker/217d4de0-4b28-401b-891b-18e087718ad1/root/run/fc.sock
// everything after "/tmp" is 65 characters, so 38 are left for the jailerRoot.
func GetExecutorConfig(ctx context.Context, buildRootDir, cacheRootDir string) (*ExecutorConfig, error) {
	bundle := vmsupport_bundle.Get()
	initrdRunfileLocation, err := runfiles.Rlocation(initrdRunfilePath)
	if err != nil {
		return nil, fmt.Errorf("get initrd runfile path: %w", err)
	}
	initrdPath, err := putFileIntoDir(ctx, bundle, initrdRunfileLocation, buildRootDir, 0755)
	if err != nil {
		return nil, fmt.Errorf("put initrd into build root dir: %w", err)
	}

	vmlinuxRunfileLocation6_18, err := runfiles.Rlocation(vmlinux6_18RunfilePath)
	if err != nil {
		return nil, fmt.Errorf("get vmlinux 6.18 runfile path: %w", err)
	}
	guestKernelPath6_18, err := putFileIntoDir(ctx, bundle, vmlinuxRunfileLocation6_18, buildRootDir, 0755)
	if err != nil {
		return nil, fmt.Errorf("put vmlinux 6.18 into build root dir: %w", err)
	}
	guestKernelDigest6_18, err := digest.ComputeForFile(guestKernelPath6_18, repb.DigestFunction_SHA256)
	if err != nil {
		return nil, fmt.Errorf("compute digest for vmlinux 6.18: %w", err)
	}

	vmlinuxRunfileLocation5_15, err := runfiles.Rlocation(vmlinuxRunfilePath)
	if err != nil {
		return nil, fmt.Errorf("get vmlinux 5.15 runfile path: %w", err)
	}
	guestKernelPath5_15, err := putFileIntoDir(ctx, bundle, vmlinuxRunfileLocation5_15, buildRootDir, 0755)
	if err != nil {
		return nil, fmt.Errorf("put vmlinux 5.15 into build root dir: %w", err)
	}
	// TODO: when running as root, these should come from the bundle instead of
	// $PATH, since we don't need to rely on the user having configured special
	// perms on these binaries.
	firecrackerPath, err := exec.LookPath("firecracker")
	if err != nil {
		return nil, fmt.Errorf("look up firecracker in PATH: %w", err)
	}
	jailerPath, err := exec.LookPath("jailer")
	if err != nil {
		return nil, fmt.Errorf("look up jailer in PATH: %w", err)
	}
	guestKernelDigest5_15, err := digest.ComputeForFile(guestKernelPath5_15, repb.DigestFunction_SHA256)
	if err != nil {
		return nil, fmt.Errorf("compute digest for vmlinux 5.15: %w", err)
	}
	firecrackerDigest, err := digest.ComputeForFile(firecrackerPath, repb.DigestFunction_SHA256)
	if err != nil {
		return nil, fmt.Errorf("compute digest for firecracker: %w", err)
	}
	initrdDigest, err := digest.ComputeForFile(initrdPath, repb.DigestFunction_SHA256)
	if err != nil {
		return nil, fmt.Errorf("compute digest for initrd: %w", err)
	}
	hostKernelVersion, err := getHostKernelVersion()
	if err != nil {
		return nil, fmt.Errorf("get host kernel version: %w", err)
	}
	guestKernelImagePath := guestKernelPath5_15
	guestKernelVersion := guestKernelDigest5_15.GetHash()
	if *enableLinux6_18 {
		guestKernelImagePath = guestKernelPath6_18
		guestKernelVersion = guestKernelDigest6_18.GetHash()
	}
	return &ExecutorConfig{
		// For now just use the build root dir as the jailer root dir, since
		// these are guaranteed to be on the same FS.
		JailerRoot:                buildRootDir,
		CacheRoot:                 cacheRootDir,
		InitrdImagePath:           initrdPath,
		GuestKernelImagePath:      guestKernelImagePath,
		FirecrackerBinaryPath:     firecrackerPath,
		JailerBinaryPath:          jailerPath,
		DefaultGuestKernelVersion: guestKernelVersion,
		HostKernelVersion:         hostKernelVersion,
		FirecrackerVersion:        firecrackerDigest.GetHash(),
		InitrdVersion:             initrdDigest.GetHash(),
		GuestAPIVersion:           GuestAPIVersion,
		GuestKernelImagePath6_18:  guestKernelPath6_18,
		GuestKernelVersion6_18:    guestKernelDigest6_18.GetHash(),
	}, nil
}

func getHostKernelVersion() (string, error) {
	var uts unix.Utsname
	if err := unix.Uname(&uts); err != nil {
		return "", err
	}
	return unix.ByteSliceToString(uts.Release[:]), nil
}

type Provider struct {
	env                    environment.Env
	executorConfig         *ExecutorConfig
	externalNetworkPool    *networking.VMNetworkPool
	localNetworkPool       *networking.VMNetworkPool
	marshalledDNSOverrides string
	hostResolvConf         string

	// genericRebuilds rebuilds generic snapshots, keyed by configuration hash.
	genericRebuilds singleflight.Group[string, struct{}]

	// poolsCtx is done once the executor starts shutting down.
	poolsCtx    context.Context
	cancelPools context.CancelFunc
	poolsMu     sync.Mutex
	stopPools   []func()
}

// startGenericVMPool starts a VM pool for the generic snapshot, unless the
// executor is shutting down.
func (p *Provider) startGenericVMPool(experiments []string, opts ContainerOpts) {
	p.poolsMu.Lock()
	defer p.poolsMu.Unlock()
	if p.poolsCtx.Err() != nil {
		return
	}
	p.stopPools = append(p.stopPools, StartGenericVMPool(p.poolsCtx, p.env, experiments, opts))
}

// shutdownGenericVMPools stops building snapshots and removes pooled VMs.
func (p *Provider) shutdownGenericVMPools(ctx context.Context) error {
	p.poolsMu.Lock()
	p.cancelPools()
	stops := p.stopPools
	p.poolsMu.Unlock()
	for _, stop := range stops {
		stop()
	}
	return nil
}

// NewProvider returns a Firecracker provider. It builds any generic snapshots
// before returning, so the executor doesn't accept tasks until they're ready.
func NewProvider(ctx context.Context, env environment.Env, buildRoot, cacheRoot, cgroupParent string) (*Provider, error) {
	executorConfig, err := GetExecutorConfig(env.GetServerContext(), buildRoot, cacheRoot)
	if err != nil {
		return nil, err
	}

	if err := ext4.EnsureDependencies(); err != nil {
		return nil, status.WrapError(err, "verify ext4 tooling")
	}

	if _, err := os.Stat("/dev/kvm"); err != nil {
		return nil, status.WrapError(err, "Firecracker isolation requires kvm")
	}

	// Enable masquerading on the host once on startup.
	if err := networking.EnableMasquerading(env.GetServerContext()); err != nil {
		return nil, status.WrapError(err, "enable masquerading")
	}

	var externalNetworkPool, localNetworkPool *networking.VMNetworkPool
	if *netPoolSize != 0 {
		externalNetworkPool = networking.NewVMNetworkPool(*netPoolSize)
		env.GetHealthChecker().RegisterShutdownFunction(externalNetworkPool.Shutdown)
		localNetworkPool = networking.NewVMNetworkPool(*netPoolSize)
		env.GetHealthChecker().RegisterShutdownFunction(localNetworkPool.Shutdown)
	}

	dns, err := parseDNSOverrides()
	if err != nil {
		return nil, err
	}

	var hostResolvConf string
	if *firecrackerVMResolvConfPath != "" {
		b, err := os.ReadFile(*firecrackerVMResolvConfPath)
		if err != nil {
			return nil, status.WrapErrorf(err, "read resolv.conf %s", *firecrackerVMResolvConfPath)
		}
		hostResolvConf = string(b)
	}
	p := &Provider{
		env:                    env,
		executorConfig:         executorConfig,
		externalNetworkPool:    externalNetworkPool,
		localNetworkPool:       localNetworkPool,
		marshalledDNSOverrides: dns,
		hostResolvConf:         hostResolvConf,
	}
	p.poolsCtx, p.cancelPools = context.WithCancel(env.GetServerContext())
	env.GetHealthChecker().RegisterShutdownFunction(p.shutdownGenericVMPools)
	if err := p.buildGenericSnapshots(ctx, cgroupParent); err != nil {
		return nil, status.WrapError(err, "build generic snapshots")
	}
	return p, nil
}

// vcpuCount returns the minimum whole number of vCPUs for a VM reserving
// milliCPU.
func vcpuCount(milliCPU int64) int64 {
	numCPUs := int64(max(1.0, float64(milliCPU)/1000))
	if *overprovisionCPUs == -1 {
		numCPUs = int64(runtime.NumCPU())
	} else {
		numCPUs = min(numCPUs+int64(*overprovisionCPUs), int64(runtime.NumCPU()))
	}
	return min(numCPUs, firecrackerMaxCPU)
}

// genericSnapshotCPUs are the CPU counts of the generic snapshot shapes, each
// with 2.5GB of memory per CPU.
var genericSnapshotCPUs = []int64{1, 2, 3, 4, 5, 6, 7, 8, 10, 12, 14, 16}

// GenericSnapshotShape rounds size up to the smallest generic snapshot shape
// that fits on the executor, or returns nil if none fits. Memory is rounded to
// 2 MiB because transparent huge pages require an even MiB guest memory size.
func GenericSnapshotShape(size *scpb.TaskSize) *scpb.TaskSize {
	if size == nil {
		return nil
	}
	for _, cpus := range genericSnapshotCPUs {
		memory := ((cpus*int64(tasksize.ComputeUnitsToRAMBytes) + 2*mib - 1) / (2 * mib)) * 2 * mib
		if cpus*1000 > resources.GetAllocatedCPUMillis() || memory > resources.GetAllocatedRAMBytes() {
			return nil
		}
		if cpus*1000 < size.GetEstimatedMilliCpu() || memory < size.GetEstimatedMemoryBytes() {
			continue
		}
		res := size.CloneVT()
		res.EstimatedMilliCpu = cpus * 1000
		res.EstimatedMemoryBytes = memory
		return res
	}
	return nil
}

// bufferedGenericSnapshotSize adds memory headroom to size when selecting a
// generic snapshot shape so tasks can grow naturally without immediately
// OOM-ing. CPU is already overprovisioned by vcpuCount.
func bufferedGenericSnapshotSize(size *scpb.TaskSize) *scpb.TaskSize {
	if size == nil {
		return nil
	}
	res := size.CloneVT()
	memBuf := int64(float64(res.GetEstimatedMemoryBytes()) * genericSizeBufferFraction)
	res.EstimatedMemoryBytes += memBuf + genericGuestKernelReserveBytes
	return res
}

// GenericSnapshotShapeForTask returns the generic snapshot shape used for
// sizeEstimate, applying the growth buffer when it fits on the executor.
func GenericSnapshotShapeForTask(sizeEstimate *scpb.TaskSize) *scpb.TaskSize {
	shape := GenericSnapshotShape(bufferedGenericSnapshotSize(sizeEstimate))
	if shape == nil {
		// If the buffer pushed the task past the largest shape, fall back to
		// the unbuffered estimate so it still uses a generic snapshot when it fits.
		shape = GenericSnapshotShape(sizeEstimate)
	}
	return shape
}

// genericGuestMemoryLimit computes the guest /task cgroup memory limit,
// retryOnGuestOOM flag, and host cgroup settings (with MemoryLimitBytes
// cleared so the host doesn't enforce a limit below the guest's VM RAM).
func genericGuestMemoryLimit(shapeMemBytes int64, md *scpb.SchedulingMetadata) (int64, bool, *scpb.CgroupSettings) {
	cgroupSettings := md.GetCgroupSettings().CloneVT()
	guestMemLimit := shapeMemBytes - genericGuestKernelReserveBytes
	if estMem := md.GetTaskSize().GetEstimatedMemoryBytes(); estMem > 0 {
		estCap := int64(float64(estMem)*genericGuestMemLimitMultiplier) + genericGuestMemLimitAddBytes
		guestMemLimit = min(guestMemLimit, estCap)
	}
	retryOnGuestOOM := md.GetOomResizeEnabled()
	if cgroupSettings != nil {
		if cgroupLimit := cgroupSettings.GetMemoryLimitBytes(); cgroupLimit > 0 && cgroupLimit < guestMemLimit {
			guestMemLimit = cgroupLimit
			retryOnGuestOOM = false
		}
		cgroupSettings.MemoryLimitBytes = nil
	}
	return guestMemLimit, retryOnGuestOOM, cgroupSettings
}

// genericVMConfig returns the configuration for generic snapshot VMs with the given shape.
func genericVMConfig(ctx context.Context, shape *scpb.TaskSize, networkMode fcpb.NetworkMode) *fcpb.VMConfiguration {
	// Generic VMs always have a network interface, so one snapshot serves
	// every network mode.
	if networkMode == fcpb.NetworkMode_NETWORK_MODE_OFF {
		networkMode = fcpb.NetworkMode_NETWORK_MODE_LOCAL
	}
	return &fcpb.VMConfiguration{
		NumCpus:        vcpuCount(shape.GetEstimatedMilliCpu()),
		MemSizeMb:      shape.GetEstimatedMemoryBytes() / mib,
		NetworkMode:    networkMode,
		HostCpuid:      getCPUID(),
		EnablePci:      *enablePCI,
		EnableKvmClock: execution_experiments.FirecrackerGuestKvmClock.Get(ctx),
	}
}

// buildGenericSnapshots builds a generic snapshot for each shape that fits on
// the executor. Shapes that fail to build are skipped, so their tasks boot
// normally.
func (p *Provider) buildGenericSnapshots(ctx context.Context, cgroupParent string) error {
	if !*enableGenericSnapshots {
		return nil
	}
	var eg errgroup.Group
	eg.SetLimit(4)
	for _, cpus := range genericSnapshotCPUs {
		shape := GenericSnapshotShape(&scpb.TaskSize{EstimatedMilliCpu: cpus * 1000})
		if shape == nil {
			break
		}
		eg.Go(func() error {
			vmConfig := genericVMConfig(ctx, shape, fcpb.NetworkMode_NETWORK_MODE_OFF)
			vmConfig.BootArgs = getBootArgs(vmConfig, true /*=genericSnapshot*/)
			p.buildGenericSnapshot(ctx, cgroupParent, nil /*=experiments*/, vmConfig)
			return nil
		})
	}
	return eg.Wait()
}

// buildGenericSnapshot builds the generic snapshot for vmConfig and the
// task experiments.
func (p *Provider) buildGenericSnapshot(ctx context.Context, cgroupParent string, experiments []string, vmConfig *fcpb.VMConfiguration) {
	start := time.Now()
	err := BuildGenericSnapshot(ctx, p.env, experiments, ContainerOpts{
		VMConfiguration:        vmConfig,
		CgroupParent:           cgroupParent,
		ExecutorConfig:         p.executorConfig,
		MarshalledDNSOverrides: p.marshalledDNSOverrides,
		HostResolvConf:         p.hostResolvConf,
	})
	if err != nil {
		log.CtxErrorf(ctx, "Failed to build %d vCPU generic snapshot: %s", vmConfig.GetNumCpus(), err)
		return
	}
	log.CtxInfof(ctx, "Built %d vCPU generic snapshot in %s", vmConfig.GetNumCpus(), time.Since(start))
	p.startGenericVMPool(experiments, ContainerOpts{
		VMConfiguration:        vmConfig,
		CgroupParent:           cgroupParent,
		ExecutorConfig:         p.executorConfig,
		MarshalledDNSOverrides: p.marshalledDNSOverrides,
		HostResolvConf:         p.hostResolvConf,
	})
}

// rebuildGenericSnapshot builds c's generic snapshot in the background.
func (p *Provider) rebuildGenericSnapshot(c *FirecrackerContainer, cgroupParent string) {
	hash := c.snapshotKeySet.GetWriteKey().GetConfigurationHash()
	experiments := c.task.GetExperiments()
	vmConfig := c.vmConfig.CloneVT()
	go p.genericRebuilds.Do(p.poolsCtx, hash, func(ctx context.Context) (struct{}, error) {
		vmConfig.InitDockerd = false
		vmConfig.EnableDockerdTcp = false
		// Match the startup build, since network mode isn't in the snapshot key.
		vmConfig.NetworkMode = fcpb.NetworkMode_NETWORK_MODE_LOCAL
		vmConfig.BootArgs = getBootArgs(vmConfig, true /*=genericSnapshot*/)
		p.buildGenericSnapshot(ctx, cgroupParent, experiments, vmConfig)
		return struct{}{}, nil
	})
}

func containerUser(props *platform.Properties) string {
	if props.DockerForceRoot {
		return ""
	}
	return props.DockerUser
}

func (p *Provider) New(ctx context.Context, args *container.Init) (container.CommandContainer, error) {
	if c, err := p.newFromGenericSnapshot(ctx, args); err == nil {
		return c, nil
	}
	sizeEstimate := args.Task.GetSchedulingMetadata().GetTaskSize()
	retryOnGuestOOM := args.Task.GetSchedulingMetadata().GetOomResizeEnabled()
	memBytes := sizeEstimate.GetEstimatedMemoryBytes()
	cgroupSettings := args.Task.GetSchedulingMetadata().GetCgroupSettings()
	if retryOnGuestOOM {
		// Measured/predicted sizes are raw peaks without guest kernel/dockerd
		// overhead or growth headroom.
		overhead := tasksize.FirecrackerAdditionalMemEstimateBytes
		if args.Props.InitDockerd {
			overhead += tasksize.DockerInFirecrackerAdditionalMemEstimateBytes
		}
		buffered := memBytes + int64(float64(memBytes)*genericSizeBufferFraction) + overhead
		if maxRAM := resources.GetAllocatedRAMBytes(); maxRAM > 0 {
			buffered = min(buffered, max(memBytes, maxRAM))
		}
		// Enforce any cgroup memory limit via guest VM RAM rather than the host
		// cgroup so the guest OOM killer fires before the host crashes the VM.
		if cgroupSettings != nil {
			cgroupSettings = cgroupSettings.CloneVT()
			if cgroupLimit := cgroupSettings.GetMemoryLimitBytes(); cgroupLimit > 0 {
				if capped := max(overhead, cgroupLimit); capped < buffered {
					buffered = capped
					retryOnGuestOOM = false
				}
			}
			cgroupSettings.MemoryLimitBytes = nil
		}
		memBytes = buffered
	}
	networkMode, err := networkMode(args.Props, isExplicitFirecracker(args.Task.GetExecutionTask()))
	if err != nil {
		return nil, err
	}
	vmConfig := &fcpb.VMConfiguration{
		NumCpus:           vcpuCount(sizeEstimate.GetEstimatedMilliCpu()),
		MemSizeMb:         int64(math.Max(1.0, float64(memBytes)/1e6)),
		ScratchDiskSizeMb: int64(float64(sizeEstimate.GetEstimatedFreeDiskBytes()) / 1e6),
		EnableLogging:     platform.IsTrue(platform.FindEffectiveValue(args.Task.GetExecutionTask(), "debug-enable-vm-logs")),
		NetworkMode:       networkMode,
		InitDockerd:       args.Props.InitDockerd,
		EnableDockerdTcp:  args.Props.EnableDockerdTCP,
		HostCpuid:         getCPUID(),
		EnableVfs:         args.Props.EnableVFS,
		Ipv6Enabled:       args.Props.NetworkEnableIPv6,
		EnablePci:         *enablePCI,
		EnableKvmClock:    execution_experiments.FirecrackerGuestKvmClock.Get(ctx),
	}
	// Transparent huge pages require an even MiB memory size. Recycled VMs
	// keep the exact size so their snapshot keys don't change.
	if !args.Props.RecycleRunner && args.Props.OverrideSnapshotKey == nil && *enableTransparentHugePages && vmConfig.MemSizeMb%2 == 1 {
		vmConfig.MemSizeMb++
	}
	vmConfig.BootArgs = getBootArgs(vmConfig, false /*=genericSnapshot*/)
	opts := ContainerOpts{
		VMConfiguration:        vmConfig,
		EstimatedMemoryBytes:   sizeEstimate.GetEstimatedMemoryBytes(),
		RetryOnGuestOOM:        retryOnGuestOOM,
		ContainerImage:         args.Props.ContainerImage,
		User:                   containerUser(args.Props),
		ActionWorkingDirectory: args.WorkDir,
		ExecrootPath:           args.Props.ExecrootPath,
		CgroupParent:           args.CgroupParent,
		CgroupSettings:         cgroupSettings,
		BlockDevice:            args.BlockDevice,
		OverrideSnapshotKey:    args.Props.OverrideSnapshotKey,
		ExecutorConfig:         p.executorConfig,
		ExternalNetworkPool:    p.externalNetworkPool,
		LocalNetworkPool:       p.localNetworkPool,
		MarshalledDNSOverrides: p.marshalledDNSOverrides,
		HostResolvConf:         p.hostResolvConf,
		UseOCIFetcher:          args.Props.UseOCIFetcher,
		GroupID:                args.Task.GetSchedulingMetadata().GetTaskGroupId(),
	}
	c, err := NewContainer(ctx, p.env, args.Task.GetExecutionTask(), opts)
	if err != nil {
		return nil, err
	}
	return c, nil
}

// newFromGenericSnapshot returns a container that starts from one of this
// executor's generic snapshots, or an error if the task can't use one.
func (p *Provider) newFromGenericSnapshot(ctx context.Context, args *container.Init) (*FirecrackerContainer, error) {
	props := args.Props
	task := args.Task.GetExecutionTask()
	enableLogging := platform.IsTrue(platform.FindEffectiveValue(task, "debug-enable-vm-logs"))
	taskPlatform := platform.GetProto(task.GetAction(), task.GetCommand())
	allowsRemoteSnapshots := platform.AllowsRemoteSnapshots(task.GetCommand(), taskPlatform, task.GetPlatformOverrides())
	// Generic VMs use userspace networking, which doesn't support IPv6.
	// Snapshots are built without logging, so VMs with logging never match one.
	// Recycled tasks needing remote snapshots stay on snapshot-based recycling,
	// and persistent workers require live workspace sync (not yet implemented).
	if !props.UseGenericSnapshot || props.EnableVFS ||
		props.NetworkEnableIPv6 || props.OverrideSnapshotKey != nil || enableLogging || *debugTerminal ||
		(props.RecycleRunner && (allowsRemoteSnapshots || *forceRemoteSnapshotting || props.PersistentWorkerKey != "" || props.PersistentWorker)) {
		return nil, status.FailedPreconditionError("task can't use a generic snapshot")
	}
	sizeEstimate := args.Task.GetSchedulingMetadata().GetTaskSize()
	// The VM gets the rounded shape, but the scheduler only reserves the
	// scheduled size. This is fine because CPU and memory are lazily allocated.
	shape := GenericSnapshotShapeForTask(sizeEstimate)
	if shape == nil {
		return nil, status.FailedPreconditionError("no generic snapshot shape fits the task")
	}
	networkMode, err := networkMode(props, isExplicitFirecracker(args.Task.GetExecutionTask()))
	if err != nil {
		return nil, err
	}
	vmConfig := genericVMConfig(ctx, shape, networkMode)
	vmConfig.ScratchDiskSizeMb = int64(float64(sizeEstimate.GetEstimatedFreeDiskBytes()) / 1e6)
	vmConfig.BootArgs = getBootArgs(vmConfig, true /*=genericSnapshot*/)
	vmConfig.InitDockerd = props.InitDockerd
	vmConfig.EnableDockerdTcp = props.EnableDockerdTCP
	// The host memory limit is computed from the scheduled size, which the
	// guest's memory exceeds, so the guest enforces a limit inside /task that
	// gives room for growth while bounding guest page cache and keeping 256 MiB
	// below VM RAM so the guest kernel doesn't panic.
	guestMemLimit, retryOnGuestOOM, cgroupSettings := genericGuestMemoryLimit(shape.GetEstimatedMemoryBytes(), args.Task.GetSchedulingMetadata())
	c, err := NewContainer(ctx, p.env, args.Task.GetExecutionTask(), ContainerOpts{
		VMConfiguration:        vmConfig,
		GenericSnapshot:        true,
		LiveRecycle:            props.RecycleRunner,
		GuestMemoryLimitBytes:  guestMemLimit,
		EstimatedMemoryBytes:   sizeEstimate.GetEstimatedMemoryBytes(),
		RetryOnGuestOOM:        retryOnGuestOOM,
		ContainerImage:         props.ContainerImage,
		User:                   containerUser(props),
		ActionWorkingDirectory: args.WorkDir,
		ExecrootPath:           props.ExecrootPath,
		CgroupParent:           args.CgroupParent,
		CgroupSettings:         cgroupSettings,
		BlockDevice:            args.BlockDevice,
		ExecutorConfig:         p.executorConfig,
		ExternalNetworkPool:    p.externalNetworkPool,
		LocalNetworkPool:       p.localNetworkPool,
		MarshalledDNSOverrides: p.marshalledDNSOverrides,
		HostResolvConf:         p.hostResolvConf,
		UseOCIFetcher:          props.UseOCIFetcher,
		GroupID:                args.Task.GetSchedulingMetadata().GetTaskGroupId(),
	})
	if err != nil {
		return nil, err
	}
	if !c.hasGenericSnapshot() {
		p.rebuildGenericSnapshot(c, args.CgroupParent)
		return nil, status.NotFoundError("no generic snapshot for the task's shape")
	}
	return c, nil
}

// parseDNSOverrides validates the `dnsOverrides` flag and marshalls it to a string.
func parseDNSOverrides() (string, error) {
	if len(*dnsOverrides) == 0 {
		return "", nil
	}
	for _, o := range *dnsOverrides {
		if o.HostnameToOverride == "" {
			return "", status.InvalidArgumentErrorf("invalid empty dns override %+v", o)
		}
		// Ensure hostnames end with '.' so they are not resolved as relative names.
		if !strings.HasSuffix(o.HostnameToOverride, ".") {
			return "", status.InvalidArgumentErrorf("hostname_to_override %s should end with a '.'", o.HostnameToOverride)
		}
	}
	marshalledOverrides, err := json.Marshal(*dnsOverrides)
	if err != nil {
		return "", status.WrapError(err, "marshall dns overrides")
	}
	return string(marshalledOverrides), nil
}

// FirecrackerContainer executes commands inside of a firecracker VM.
type FirecrackerContainer struct {
	id         string // a random GUID, unique per-run of firecracker
	snapshotID string // a random GUID, unique per-run of firecracker
	vmIdx      int    // the index of this vm on the host machine
	loader     *snaploader.FileCacheLoader

	vmConfig         *fcpb.VMConfiguration
	containerImage   string // the OCI container image. ex "alpine:latest"
	actionWorkingDir string // the action directory with inputs / outputs
	execrootPath     string // custom guest workspace mount path, or "" for /workspace
	pulled           bool   // whether the container ext4 image has been pulled
	user             string // user to execute all commands as

	rmOnce *sync.Once
	rmErr  error

	externalNetworkPool *networking.VMNetworkPool
	localNetworkPool    *networking.VMNetworkPool
	network             networking.Network

	// Whether the VM was recycled.
	recycled bool

	// The following snapshot-related fields are initialized in NewContainer
	// based on the incoming task. If there is a new task, you may want to call
	// NewContainer again rather than directly unpausing a pre-existing container,
	// to make sure these fields are updated and the best snapshot match is used
	snapshotKeySet          *fcpb.SnapshotKeySet
	createFromSnapshot      bool
	supportsRemoteSnapshots bool
	recyclingEnabled        bool

	// genericSnapshot is set if the VM boots without a container root, which
	// attachContainerRoot adds later. This lets one snapshot of the booted VM
	// serve any container image.
	genericSnapshot         bool
	liveRecycle             bool
	livePaused              bool
	chunksFetched           bool
	buildingGenericSnapshot bool
	guestMemoryLimitBytes   int64
	estimatedMemoryBytes    int64
	retryOnGuestOOM         bool

	// TODO: Cleanup after remote container image reads/writes are fully rolled out.
	// remoteContainerImageAccess is resolved once per container so the remote
	// cache is used consistently for its chunked container image.
	remoteContainerImageAccess snaploader.RemoteContainerImageAccessOptions

	// If set, the snapshot used to load the VM
	snapshot *snaploader.Snapshot

	// If set, the snapshot for the container image that can be used for the root filesystem.
	containerfsSnapshot     *snaploader.Snapshot
	containerfsSnapshotOnce sync.Once

	// The current task assigned to the VM.
	task *repb.ExecutionTask
	// When the VM was initialized (i.e. created or unpaused) for the command
	// it is currently executing
	//
	// This can be used to understand the total time it takes to execute a task,
	// including VM startup time
	currentTaskInitTime time.Time

	executorConfig         *ExecutorConfig
	marshalledDNSOverrides string
	hostResolvConf         string

	// when VFS is enabled, this contains the layout for the next execution
	vfsLayout *container.FileSystemLayout
	vfsServer *vfs_server.Server

	scratchStore            *copy_on_write.COWStore
	rootStore               *copy_on_write.COWStore
	vbd                     *vbd.FS
	memorySnapshotExportVBD *vbd.FS
	// workspaceStore serves the VEXT4 workspace image as a file on the root
	// VBD mount, or is nil. The workspace drive points at it until we detach
	// the workspace in Pause, Remove, or the next Exec.
	workspaceStore *vext4.Store
	// vext4Layout is the layout of the current task if the task has lazy
	// inputs. See SetTaskFileSystemLayout.
	vext4Layout *container.FileSystemLayout
	// lazyInputOpener opens the input files that the workspace image serves,
	// when the current task has lazy inputs.
	// TODO: move InputFileOpener somewhere more generic.
	lazyInputOpener      *vfs_server.InputFileOpener
	cancelWorkspaceFetch func()

	uffdHandler *uffd.Handler
	memoryStore *copy_on_write.COWStore

	jailerRoot     string               // the root dir the jailer will work in
	cgroupParent   string               // parent cgroup path (root-relative)
	cgroupSettings *scpb.CgroupSettings // jailer cgroup settings
	blockDevice    *block_io.Device     // block device for cgroup IO settings
	machine        *fcclient.Machine    // the firecracker machine object.
	vmLog          *VMLog
	env            environment.Env
	resolver       *oci.Resolver

	vmCtx context.Context
	// cancelVmCtx cancels the Machine context, stopping the VMM if it hasn't
	// already been stopped manually.
	cancelVmCtx context.CancelCauseFunc

	// releaseCPUs returns any CPUs that were leased for running the VM with.
	releaseCPUs func()

	vmExec struct {
		conn                  *grpc.ClientConn
		err                   error
		dialDuration          time.Duration
		transportDialDuration time.Duration
		dialAttempts          int64
		ready                 <-chan struct{}
		readySignalReceived   bool
	}

	// latestGuestStats is the latest UsageStats sample streamed from vmexec.
	latestGuestStatsMu sync.Mutex
	latestGuestStats   *repb.UsageStats
	liveCgroupPath     atomic.Pointer[string]

	useOCIFetcher bool

	// groupID is the group of the task that the container was created for.
	groupID string

	// postCompletionStats accumulates firecracker snapshot save stats
	// during the latest Pause.
	postCompletionStats *espb.PostCompletionStats
}

var (
	_ container.VM             = (*FirecrackerContainer)(nil)
	_ container.LiveRecyclable = (*FirecrackerContainer)(nil)
)

// newMachineMu serializes fcclient.NewMachine, which writes a global logger in
// go-openapi.
var newMachineMu sync.Mutex

func newMachine(ctx context.Context, cfg fcclient.Config, opts ...fcclient.Opt) (*fcclient.Machine, error) {
	newMachineMu.Lock()
	defer newMachineMu.Unlock()
	return fcclient.NewMachine(ctx, cfg, opts...)
}

func NewContainer(ctx context.Context, env environment.Env, task *repb.ExecutionTask, opts ContainerOpts) (*FirecrackerContainer, error) {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	if opts.VMConfiguration == nil {
		return nil, status.InvalidArgumentError("missing VMConfiguration")
	}
	if opts.LiveRecycle && !opts.GenericSnapshot {
		return nil, status.InvalidArgumentError("LiveRecycle requires GenericSnapshot")
	}
	if opts.VMConfiguration.InitDockerd && !networkingEnabled(opts.VMConfiguration.NetworkMode) {
		return nil, status.FailedPreconditionError("InitDockerd set to true but NetworkMode set to OFF. Networking must be enabled to pass dockerd configuration over MMDS.")
	}
	var execrootPath string
	if opts.ExecrootPath != "" {
		if !filepath.IsAbs(opts.ExecrootPath) {
			return nil, status.InvalidArgumentErrorf("execroot-path platform property must be an absolute path, got %q", opts.ExecrootPath)
		}
		execrootPath = filepath.Clean(opts.ExecrootPath)
		if execrootPath == "/" {
			return nil, status.InvalidArgumentError("execroot-path platform property cannot be \"/\"")
		}
		if opts.VMConfiguration.GetEnableVfs() {
			return nil, status.InvalidArgumentError("execroot-path platform property is not supported when enable-vfs is true")
		}
		if execrootPath == defaultWorkspaceMountDir {
			execrootPath = ""
		}
	}

	vmLog, err := NewVMLog(vmLogTailBufSize)
	if err != nil {
		return nil, err
	}
	if opts.ExecutorConfig == nil {
		return nil, status.InvalidArgumentError("missing opts.ExecutorConfig")
	}
	if len(opts.ExecutorConfig.JailerRoot) > 38 {
		return nil, status.InvalidArgumentErrorf("build root dir %q length %d exceeds 38 character limit", opts.ExecutorConfig.JailerRoot, len(opts.ExecutorConfig.JailerRoot))
	}
	if err := disk.EnsureDirectoryExists(opts.ExecutorConfig.JailerRoot); err != nil {
		return nil, err
	}

	loader, err := snaploader.New(env)
	if err != nil {
		return nil, err
	}

	resolver, err := oci.NewResolver(env)
	if err != nil {
		return nil, err
	}

	c := &FirecrackerContainer{
		vmConfig:               opts.VMConfiguration.CloneVT(),
		genericSnapshot:        opts.GenericSnapshot,
		liveRecycle:            opts.LiveRecycle,
		guestMemoryLimitBytes:  opts.GuestMemoryLimitBytes,
		estimatedMemoryBytes:   opts.EstimatedMemoryBytes,
		retryOnGuestOOM:        opts.RetryOnGuestOOM,
		executorConfig:         opts.ExecutorConfig,
		marshalledDNSOverrides: opts.MarshalledDNSOverrides,
		hostResolvConf:         opts.HostResolvConf,
		jailerRoot:             opts.ExecutorConfig.JailerRoot,
		containerImage:         opts.ContainerImage,
		user:                   opts.User,
		actionWorkingDir:       opts.ActionWorkingDirectory,
		execrootPath:           execrootPath,
		cgroupParent:           opts.CgroupParent,
		externalNetworkPool:    opts.ExternalNetworkPool,
		localNetworkPool:       opts.LocalNetworkPool,
		cgroupSettings:         &scpb.CgroupSettings{},
		blockDevice:            opts.BlockDevice,
		env:                    env,
		resolver:               resolver,
		task:                   task,
		loader:                 loader,
		vmLog:                  vmLog,
		cancelVmCtx:            func(err error) {},
		useOCIFetcher:          opts.UseOCIFetcher,
		groupID:                opts.GroupID,
	}

	if opts.CgroupSettings != nil {
		c.cgroupSettings = opts.CgroupSettings
	}

	c.vmConfig.HostKernelVersion = c.executorConfig.HostKernelVersion
	c.vmConfig.FirecrackerVersion = c.executorConfig.FirecrackerVersion
	c.vmConfig.GuestApiVersion = c.executorConfig.GuestAPIVersion

	if opts.ForceVMIdx != 0 {
		c.vmIdx = opts.ForceVMIdx
	}

	taskPlatform := platform.GetProto(task.GetAction(), task.GetCommand())
	allowsRemoteSnapshots := platform.AllowsRemoteSnapshots(task.GetCommand(), taskPlatform, task.GetPlatformOverrides())
	c.supportsRemoteSnapshots = *snaputil.EnableRemoteSnapshotSharing && (allowsRemoteSnapshots || *forceRemoteSnapshotting)
	c.remoteContainerImageAccess = snaploader.GetRemoteContainerImageAccessOptions(ctx, task, c.supportsRemoteSnapshots)
	if span.IsRecording() {
		span.SetAttributes(attribute.Bool("supports_remote_snapshots", c.supportsRemoteSnapshots))
	}

	if c.genericSnapshot {
		key, err := c.genericSnapshotKey()
		if err != nil {
			return nil, err
		}
		// PullImage writes into the chroot before any VM starts, so Remove
		// must clean up even if no VM is ever created.
		c.rmOnce = &sync.Once{}
		if err := c.newID(ctx); err != nil {
			return nil, err
		}
		c.snapshotKeySet = &fcpb.SnapshotKeySet{BranchKey: key, WriteKey: key}
		c.supportsRemoteSnapshots = false
		return c, nil
	}

	if c.execrootPath != "" {
		// Key custom execroot-path snapshots separately so we don't resume
		// pre-existing snapshots whose vmexec ignores MountWorkspaceRequest.mount_path.
		c.vmConfig.GuestApiVersion = c.executorConfig.GuestAPIVersion + "-execroot"
	}

	if opts.OverrideSnapshotKey == nil {
		c.vmConfig.DebugMode = *debugTerminal

		if err := c.newID(ctx); err != nil {
			return nil, err
		}

		vmConfigHash := vmConfigurationHash(c.vmConfig)
		c.snapshotKeySet, err = loader.SnapshotKeySet(ctx, task, vmConfigHash, "" /*=runnerID*/)
		if err != nil {
			return nil, err
		}
		// If recycling is enabled and a snapshot exists, then when calling
		// Create(), load the snapshot instead of creating a new VM.

		recyclingEnabled := platform.IsRecyclingEnabled(task)
		c.recyclingEnabled = recyclingEnabled
		if recyclingEnabled {
			readPolicy, err := snapshotReadPolicy(task)
			if err != nil {
				return nil, err
			}
			snap, err := loader.GetSnapshot(ctx, c.snapshotKeySet, &snaploader.GetSnapshotOptions{
				SupportsRemoteChunks:   c.supportsRemoteSnapshots,
				SupportsRemoteManifest: c.supportsRemoteSnapshots,
				ReadPolicy:             readPolicy,
			})
			c.createFromSnapshot = err == nil
			label := ""
			if err != nil {
				label = metrics.MissStatusLabel
				log.CtxInfof(ctx, "Failed to get VM snapshot for keyset %s: %s", snaploader.KeysetDebugString(ctx, c.env, c.SnapshotKeySet(), c.supportsRemoteSnapshots), err)
			} else {
				label = metrics.HitStatusLabel
				log.CtxInfof(ctx, "Found snapshot %s", snaploader.SnapshotDebugString(ctx, c.env, snap))
			}
			metrics.RecycleRunnerRequests.With(prometheus.Labels{
				metrics.RecycleRunnerRequestStatusLabel: label,
			}).Inc()
		}
	} else {
		writeSnapshotID := uuid.New()
		writeKey := opts.OverrideSnapshotKey.CloneVT()
		writeKey.SnapshotId = writeSnapshotID
		c.snapshotKeySet = &fcpb.SnapshotKeySet{BranchKey: opts.OverrideSnapshotKey, WriteKey: writeKey}
		c.createFromSnapshot = true
		c.recyclingEnabled = true
	}

	return c, nil
}

// MergeDiffSnapshot reads from diffSnapshotPath and writes all non-zero blocks
// into the baseSnapshotPath file or the baseSnapshotStore if non-nil.
func MergeDiffSnapshot(ctx context.Context, baseSnapshotPath string, baseSnapshotStore *copy_on_write.COWStore, diffSnapshotPath string, concurrency int, bufSize int) error {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	metrics.SnapshotSaveWorkloadsExecuting.With(prometheus.Labels{
		metrics.Stage: "merge_diff_snapshot",
	}).Inc()
	defer metrics.SnapshotSaveWorkloadsExecuting.With(prometheus.Labels{
		metrics.Stage: "merge_diff_snapshot",
	}).Dec()

	var out io.WriterAt
	var storeChunkSizeBytes int64
	if baseSnapshotStore == nil {
		f, err := os.OpenFile(baseSnapshotPath, os.O_WRONLY, 0644)
		if err != nil {
			return status.UnavailableErrorf("Could not open base snapshot file %q: %s", baseSnapshotPath, err)
		}
		defer f.Close()
		out = f
	} else {
		out = baseSnapshotStore
		storeChunkSizeBytes = baseSnapshotStore.ChunkSizeBytes()
	}

	in, err := os.Open(diffSnapshotPath)
	if err != nil {
		return status.UnavailableErrorf("Could not open diff snapshot file %q: %s", diffSnapshotPath, err)
	}
	defer in.Close()

	inInfo, err := in.Stat()
	if err != nil {
		return status.UnavailableErrorf("Could not stat diff snapshot file %q: %s", diffSnapshotPath, err)
	}

	eg, ctx := errgroup.WithContext(ctx)

	perThreadBytes := int64(math.Ceil(float64(inInfo.Size()) / float64(concurrency)))
	perThreadBytes = alignToMultiple(perThreadBytes, int64(bufSize))
	if baseSnapshotStore != nil {
		// Ensure goroutines don't cross chunk boundaries and cause race conditions when writing
		perThreadBytes = alignToMultiple(perThreadBytes, storeChunkSizeBytes)
	}
	for i := range concurrency {
		offset := perThreadBytes * int64(i)
		regionEnd := perThreadBytes * int64(i+1)
		if regionEnd > inInfo.Size() {
			regionEnd = inInfo.Size()
		}
		eg.Go(func() error {
			gin, err := os.Open(diffSnapshotPath)
			if err != nil {
				return status.UnavailableErrorf("Could not open diff snapshot file %q: %s", diffSnapshotPath, err)
			}
			defer gin.Close()
			buf := make([]byte, bufSize)
			for {
				select {
				case <-ctx.Done():
					return context.Cause(ctx)
				default:
					// continue with for loop
				}
				// 3 is the Linux constant for the SEEK_DATA option to lseek.
				newOffset, err := syscall.Seek(int(gin.Fd()), offset, 3)
				if err != nil {
					// ENXIO is expected when the offset is within a hole at the end of
					// the file.
					if err == syscall.ENXIO {
						if baseSnapshotStore != nil {
							if err := baseSnapshotStore.UnmapChunk(offset); err != nil {
								return err
							}
						}
						break
					}
					return err
				}

				if baseSnapshotStore != nil {
					ogChunkStartOffset := baseSnapshotStore.ChunkStartOffset(offset)
					newChunkStartOffset := baseSnapshotStore.ChunkStartOffset(newOffset)

					// If we've seeked to a new chunk, unmap the previous chunk to save memory
					// usage on the executor
					if newChunkStartOffset != ogChunkStartOffset {
						if err := baseSnapshotStore.UnmapChunk(offset); err != nil {
							return err
						}
					}
				}

				offset = newOffset
				if offset >= regionEnd {
					break
				}
				n, readErr := gin.ReadAt(buf, offset)
				if readErr != nil && readErr != io.EOF {
					return readErr
				}
				endOfDiffSnapshot := readErr == io.EOF

				if _, err := out.WriteAt(buf[:n], offset); err != nil {
					return err
				}

				if baseSnapshotStore != nil {
					// If we've finished processing a chunk, unmap it to save memory
					// usage on the executor
					currentChunkStartOffset := baseSnapshotStore.ChunkStartOffset(offset)
					newChunkStartOffset := baseSnapshotStore.ChunkStartOffset(offset + int64(n))

					nextOffsetInNextChunk := newChunkStartOffset != currentChunkStartOffset
					if nextOffsetInNextChunk || endOfDiffSnapshot {
						if err := baseSnapshotStore.UnmapChunk(offset); err != nil {
							return err
						}
					}
				}

				offset += int64(n)
				if endOfDiffSnapshot {
					break
				}
			}
			return nil
		})
	}

	return eg.Wait()
}

// alignToMultiple aligns the value n to a multiple of `multiple`
// It will round up if necessary
func alignToMultiple(n int64, multiple int64) int64 {
	remainder := n % multiple

	// If remainder is zero, n is already aligned
	if remainder == 0 {
		return n
	}
	// Otherwise, adjust n to the next multiple of size
	return n + multiple - remainder
}

func (c *FirecrackerContainer) SnapshotKeySet() *fcpb.SnapshotKeySet {
	return c.snapshotKeySet
}

func (c *FirecrackerContainer) genericSnapshotKey() (*fcpb.SnapshotKey, error) {
	config := c.vmConfig.CloneVT()
	// When using a generic snapshot, it will already have a running guest kernel.
	// Include the kernel version in the snapshot key to ensure that workloads
	// hit snapshots for the intended version.
	config.GuestKernelVersion = c.defaultGuestKernelVersion()
	config.ScratchDiskSizeMb = 0
	// Only the host side of the network depends on the network mode.
	config.NetworkMode = fcpb.NetworkMode_NETWORK_MODE_UNSPECIFIED
	config.InitDockerd = false
	config.EnableDockerdTcp = false
	configurationDigest, err := digest.ComputeForMessage(config, repb.DigestFunction_SHA256)
	if err != nil {
		return nil, err
	}
	configurationHash := hash.Strings(
		"generic-v1",
		configurationDigest.GetHash(),
		c.executorConfig.InitrdVersion,
		c.marshalledDNSOverrides,
		c.hostResolvConf,
	)
	return &fcpb.SnapshotKey{ConfigurationHash: configurationHash}, nil
}

func (c *FirecrackerContainer) SnapshotID() string {
	return c.snapshotID
}

func (c *FirecrackerContainer) pauseVM(ctx context.Context) error {
	if c.machine == nil {
		return status.InternalError("failed to pause VM: machine is not started")
	}
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	if err := c.machine.PauseVM(ctx); err != nil {
		log.CtxErrorf(ctx, "Error pausing VM: %s", err)
		return err
	}

	return nil
}

func (c *FirecrackerContainer) saveSnapshot(ctx context.Context, snapshotDetails *snapshotDetails) error {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	start := time.Now()
	defer func() {
		log.CtxDebugf(ctx, "SaveSnapshot took %s", time.Since(start))
	}()

	if c.snapshotKeySet.GetWriteKey() == nil {
		return status.InvalidArgumentErrorf("write key required to save snapshot")
	}

	vmd := c.getVMMetadata().CloneVT()
	vmd.SavedSnapshotVersionNumber++
	vmd.LastExecutedTask = c.getVMTask()

	if *log.LogLevel == "debug" {
		encoded, err := json.Marshal(vmd)
		if err == nil {
			log.CtxDebugf(ctx, "Caching snapshot with VM metadata: %s", string(encoded))
		} else {
			log.CtxDebugf(ctx, "Error marshalling VM metadata: %s", err)
		}
	}

	// We always use a local manifest if it exists, so only write one if
	// we don't want to prioritize reading a remote manifest.
	readPolicy, err := snapshotReadPolicy(c.task)
	if err != nil {
		return err
	}
	writeManifestLocally := snapshotDetails.saveLocalSnapshot && (!snapshotDetails.saveRemoteSnapshot ||
		readPolicy != platform.AlwaysReadNewestSnapshot)

	// Only trunk-based runs that had no better snapshot to resume from update
	// the universal snapshot, so repos that maintain a default branch snapshot
	// never write it and pay none of its cost.
	var resumedFrom *fcpb.SnapshotKey
	if c.snapshot != nil {
		resumedFrom = c.snapshot.GetKey()
	}
	writeUniversalManifest := snaploader.IsEligibleToUpdateUniversalSnapshot(c.task, resumedFrom)

	opts := &snaploader.CacheSnapshotOptions{
		VMMetadata:                       vmd,
		VMConfiguration:                  c.vmConfig,
		VMStateSnapshotPath:              filepath.Join(c.getChroot(), snapshotDetails.vmStateSnapshotName),
		KernelImagePath:                  c.executorConfig.GuestKernelImagePath,
		InitrdImagePath:                  c.executorConfig.InitrdImagePath,
		ChunkedFiles:                     map[string]*copy_on_write.COWStore{},
		Recycled:                         c.recycled,
		CacheSnapshotRemotely:            snapshotDetails.saveRemoteSnapshot,
		CacheSnapshotLocally:             snapshotDetails.saveLocalSnapshot,
		WriteManifestLocally:             writeManifestLocally,
		EligibleToWriteUniversalManifest: writeUniversalManifest,
		GroupID:                          c.groupID,
	}
	if c.rootStore != nil {
		opts.ChunkedFiles[rootDriveID] = c.rootStore
	} else if !c.genericSnapshot {
		opts.ContainerFSPath = filepath.Join(c.getChroot(), containerFSName)
		opts.ChunkedFiles[scratchDriveID] = c.scratchStore
	} else if c.scratchStore != nil {
		opts.ChunkedFiles[scratchDriveID] = c.scratchStore
	}
	opts.ChunkedFiles[memoryChunkDirName] = c.memoryStore

	snaploaderStart := time.Now()
	if err := c.loader.CacheSnapshot(c.genericSnapshotCtx(ctx), c.snapshotKeySet.GetWriteKey(), opts); err != nil {
		return status.WrapError(err, "add snapshot to cache")
	}
	log.CtxDebugf(ctx, "snaploader.CacheSnapshot took %s", time.Since(snaploaderStart))

	return nil
}

func (c *FirecrackerContainer) getVMMetadata() *fcpb.VMMetadata {
	if c.snapshot == nil || c.snapshot.GetVMMetadata() == nil {
		return &fcpb.VMMetadata{
			VmId:             c.id,
			SnapshotId:       c.snapshotID,
			SnapshotKey:      c.SnapshotKeySet().GetBranchKey(),
			CreatedTimestamp: tspb.New(c.currentTaskInitTime),
		}
	}
	return c.snapshot.GetVMMetadata()
}

func (c *FirecrackerContainer) getVMTask() *fcpb.VMMetadata_VMTask {
	d, _ := digest.Compute(strings.NewReader(c.task.GetExecutionId()), c.task.GetExecuteRequest().GetDigestFunction())
	return &fcpb.VMMetadata_VMTask{
		InvocationId:          c.task.GetInvocationId(),
		ExecutionId:           c.task.GetExecutionId(),
		ActionDigest:          c.task.GetExecuteRequest().GetActionDigest(),
		ExecuteResponseDigest: d,
		SnapshotId:            c.snapshotID, // Unique ID pertaining to this execution run
		CompletedTimestamp:    tspb.New(c.env.GetClock().Now()),
	}
}

func checkSnapshotACWriteCapability(ctx context.Context, destination string) bool {
	user, err := auth.UserFromTrustedJWT(ctx)
	if err != nil {
		log.CtxWarningf(ctx, "Skipping %s snapshot save: failed to read authenticated claims: %s", destination, err)
		return false
	}
	if !user.HasCapability(cappb.Capability_CACHE_WRITE) {
		log.CtxInfof(ctx, "Skipping %s snapshot save: missing AC write capability", destination)
		return false
	}
	return true
}

func (c *FirecrackerContainer) shouldSaveRemoteSnapshot(ctx context.Context) bool {
	if !c.supportsRemoteSnapshots || !c.recyclingEnabled {
		return false
	}
	if platform.FindEffectiveValue(c.task, platform.SkipRemoteSnapshotSavePropertyName) == "true" {
		log.CtxInfof(ctx, "Skipping remote snapshot save: over snapshot save quota")
		return false
	}

	// Remote snapshot saves require an authenticated caller with AC write
	// permission, since manifests are stored in the action cache.
	if !checkSnapshotACWriteCapability(ctx, "remote") {
		return false
	}

	remoteSavePolicy := platform.FindEffectiveValue(c.task, platform.SnapshotSavePolicyPropertyName)

	if remoteSavePolicy == platform.AlwaysSaveSnapshot {
		return true
	}
	if remoteSavePolicy == platform.NeverSaveSnapshot {
		return false
	}

	// We want to more frequently save the default snapshot, because it is used as a fallback for
	// runs on other branches, so we want it to stay relatively up-to-date.
	if snaploader.IsLikelyDefaultSnapshot(c.SnapshotKeySet(), c.task) {
		// Limit how often we write snapshots on the default branch.
		manifest, _, err := c.loader.FetchRemoteManifest(ctx, c.SnapshotKeySet().GetWriteKey())
		if err != nil {
			log.CtxInfof(ctx, "Failed to fetch remote manifest for key %+v - writing a remote snapshot: %s", c.SnapshotKeySet().GetWriteKey(), err)
			return true
		}
		snapshotLastSavedTime := manifest.GetVmMetadata().GetLastExecutedTask().GetCompletedTimestamp()
		if snapshotLastSavedTime == nil {
			log.CtxErrorf(ctx, "Snapshot metadata missing completion timestamp for key %+v - writing a remote snapshot", c.SnapshotKeySet().GetWriteKey())
			return true
		}
		minWriteDuration := snapshotWriteInterval(ctx, c.task)
		age := c.env.GetClock().Since(snapshotLastSavedTime.AsTime())
		if age > minWriteDuration {
			log.CtxInfof(ctx, "Should write remote snapshot for key %+v; existing snapshot is %s old (> %s)", c.SnapshotKeySet().GetWriteKey(), age, minWriteDuration)
			return true
		}
		log.CtxDebugf(ctx, "Skipping remote snapshot write for key %+v; existing snapshot is %s old (< %s)", c.SnapshotKeySet().GetWriteKey(), age, minWriteDuration)
		return false
	}

	if remoteSavePolicy == platform.OnlySaveFirstNonDefaultSnapshot {
		return !c.hasRemoteSnapshotForKey(ctx, c.loader, c.SnapshotKeySet().GetWriteKey(), false /*isFallback*/)
	}

	// By default, savePolicy=OnlySaveNonDefaultSnapshotIfNoneAvailable
	return !c.hasRemoteSnapshot(ctx, c.loader)
}

func (c *FirecrackerContainer) shouldSaveLocalSnapshot(ctx context.Context) bool {
	if !c.recyclingEnabled {
		return false
	}
	if platform.FindEffectiveValue(c.task, platform.SkipLocalSnapshotSavePropertyName) == "true" {
		log.CtxInfof(ctx, "Skipping local snapshot save: over snapshot save quota")
		return false
	}
	// For RBE actions, we don't save another snapshot if one already exists.
	taskPlatform := platform.GetProto(c.task.GetAction(), c.task.GetCommand())
	if c.createFromSnapshot && !platform.AllowsRemoteSnapshots(c.task.GetCommand(), taskPlatform, c.task.GetPlatformOverrides()) {
		return false
	}
	if *requireACWriteForLocalSnapshots && !checkSnapshotACWriteCapability(ctx, "local") {
		return false
	}

	// We don't have a separate platform property for local snapshot save policy, so we use the remote snapshot save policy,
	// as it should be a good proxy for the user's intent on snapshot behavior.
	savePolicy := platform.FindEffectiveValue(c.task, platform.SnapshotSavePolicyPropertyName)

	if savePolicy == platform.AlwaysSaveSnapshot {
		return true
	}
	if savePolicy == platform.NeverSaveSnapshot {
		return false
	}

	// We want to more frequently save the default snapshot, because it is used as a fallback for
	// runs on other branches, so we want it to stay relatively up-to-date.
	if snaploader.IsLikelyDefaultSnapshot(c.SnapshotKeySet(), c.task) {
		// Limit how often we write snapshots on the default branch.
		manifest, err := c.loader.GetLocalManifest(ctx, c.SnapshotKeySet().GetWriteKey(), c.supportsRemoteSnapshots)
		if err != nil {
			log.CtxInfof(ctx, "Failed to get local manifest for key %+v - writing a local snapshot: %s", c.SnapshotKeySet().GetWriteKey(), err)
			return true
		}
		snapshotLastSavedTime := manifest.GetVmMetadata().GetLastExecutedTask().GetCompletedTimestamp()
		if snapshotLastSavedTime == nil {
			log.CtxErrorf(ctx, "Snapshot metadata missing completion timestamp for key %+v - writing a local snapshot", c.SnapshotKeySet().GetWriteKey())
			return true
		}
		minWriteDuration := snapshotWriteInterval(ctx, c.task)
		age := c.env.GetClock().Since(snapshotLastSavedTime.AsTime())
		if age > minWriteDuration {
			log.CtxInfof(ctx, "Should write local snapshot for key %+v; existing snapshot is %s old (> %s)", c.SnapshotKeySet().GetWriteKey(), age, minWriteDuration)
			return true
		}
		log.CtxDebugf(ctx, "Skipping local snapshot write for key %+v; existing snapshot is %s old (< %s)", c.SnapshotKeySet().GetWriteKey(), age, minWriteDuration)
		return false
	}

	// By default (applies if save policy is unset or invalid) or if
	// savePolicy=OnlySaveFirstNonDefaultSnapshot, only save a snapshot if one for the primary key
	// doesn't already exist.
	return !c.hasLocalSnapshotForKey(ctx, c.loader, c.SnapshotKeySet().GetWriteKey())
}

func snapshotWriteInterval(ctx context.Context, task *repb.ExecutionTask) time.Duration {
	interval := platform.FindEffectiveValue(task, platform.MinTimeBetweenSnapshotWritesPropertyName)
	if interval == "" {
		return snaputil.DefaultSnapshotWriteInterval
	}
	d, err := time.ParseDuration(interval)
	if err != nil {
		log.CtxErrorf(ctx, "Invalid snapshot write interval %s - using default: %s", interval, err)
		return snaputil.DefaultSnapshotWriteInterval
	}
	return d
}

// LoadSnapshot looks up the container's snapshot and resumes the VM from it.
func (c *FirecrackerContainer) LoadSnapshot(ctx context.Context) error {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	getSnapshotOpts, err := c.getSnapshotOptions()
	if err != nil {
		return err
	}
	snap, err := c.loader.GetSnapshot(ctx, c.snapshotKeySet, getSnapshotOpts)
	if err != nil {
		return error_util.SnapshotNotFoundError(fmt.Sprintf("failed to get snapshot %s: %s", snaploader.KeysetDebugString(ctx, c.env, c.snapshotKeySet, c.supportsRemoteSnapshots), err))
	}

	metrics.SnapshotSourceCount.With(prometheus.Labels{
		metrics.ChunkSource: snap.GetManifestFetchSource().String(),
	}).Inc()

	return c.loadSnapshot(ctx, snap)
}

// loadSnapshot resumes the VM from snap. It modifies snap's VM metadata and
// keeps a reference to snap, so snap must not be shared with another VM.
func (c *FirecrackerContainer) loadSnapshot(ctx context.Context, snap *snaploader.Snapshot) error {
	start := time.Now()
	defer func() {
		log.CtxDebugf(ctx, "LoadSnapshot took %s", time.Since(start))
	}()

	c.rmOnce = &sync.Once{}
	c.rmErr = nil

	vmCtx, cancelVmCtx := context.WithCancelCause(context.WithoutCancel(ctx))
	c.vmCtx = vmCtx
	c.cancelVmCtx = cancelVmCtx

	// A generic VM restores into the chroot NewContainer gave it, where
	// PullImage may have already put the image.
	if !c.genericSnapshot {
		if err := c.newID(ctx); err != nil {
			return err
		}
	}

	c.vmConfig.GuestKernelVersion = snap.GetVMConfiguration().GetGuestKernelVersion()

	if err := c.setupCgroup(ctx); err != nil {
		return status.UnavailableErrorf("setup cgroup: %s", err)
	}

	if err := c.setupNetworking(ctx); err != nil {
		return err
	}

	var netnsPath string
	if c.network != nil {
		netnsPath = c.network.NamespacePath()
	}

	// We start firecracker with this reduced config because we will load a
	// snapshot that is already configured.
	jailerCfg, err := c.getJailerConfig(ctx, "" /*=kernelImagePath*/)
	if err != nil {
		return status.WrapError(err, "get jailer config")
	}
	useTHP := c.genericSnapshot && c.useTransparentHugePages()
	cfg := fcclient.Config{
		SocketPath:        firecrackerSocketPath,
		NetNS:             netnsPath,
		Seccomp:           fcclient.SeccompConfig{Enabled: true},
		DisableValidation: true,
		JailerCfg:         jailerCfg,
		Snapshot: fcclient.SnapshotConfig{
			// Generic VMs are never snapshotted again, so they don't need
			// dirty page tracking.
			EnableDiffSnapshots: !c.genericSnapshot,
			// With THP, keep the VM paused until UFFD prep (hole unregistration
			// and PMD seeding) finishes, then resume below.
			ResumeVM: !useTHP,
		},
		ForwardSignals: make([]os.Signal, 0),
	}
	if useTHP {
		cfg.Snapshot.HugePages = "Transparent"
	}
	if c.vmConfig.GetEnablePci() {
		cfg.FirecrackerArgs = []string{"--enable-pci"}
	}

	if err := c.setupVFSServer(ctx); err != nil {
		return err
	}

	uffdType := fcclient.WithMemoryBackend(fcmodels.MemoryBackendBackendTypeUffd, uffdSockName)
	machineOpts := []fcclient.Opt{
		fcclient.WithLogger(getLogrusLogger()),
		fcclient.WithSnapshot("" /*=memFilePath*/, vmStateSnapshotName, uffdType),
	}

	machine, err := newMachine(vmCtx, cfg, machineOpts...)
	if err != nil {
		return status.UnavailableErrorf("Failed creating machine: %s", err)
	}
	log.CtxDebugf(ctx, "Command: %v", reflect.Indirect(reflect.Indirect(reflect.ValueOf(machine)).FieldByName("cmd")).FieldByName("Args"))

	// Set unique per-run identifier on the vm metadata so this exact snapshot
	// run can be identified
	if snap.GetVMMetadata() == nil {
		log.CtxWarningf(ctx, "No VM metadata found in snapshot")
		md := &fcpb.VMMetadata{
			VmId:        c.id,
			SnapshotKey: snap.GetKey(),
		}
		snap.SetVMMetadata(md)
	} else if snap.GetVMMetadata().GetLastExecutedTask() == nil {
		log.CtxWarningf(ctx, "No last executed task found in snapshot metadata")
	}
	snap.GetVMMetadata().SnapshotId = c.snapshotID
	c.snapshot = snap

	if err := os.MkdirAll(c.getChroot(), 0777); err != nil {
		return status.UnavailableErrorf("make chroot dir: %s", err)
	}
	if err := c.setupVMExecReadySignal(ctx); err != nil {
		return err
	}

	// Write the workspace drive placeholder file. Firecracker will expect this
	// file to exist since we stubbed out the workspace drive with this
	// placeholder file just before saving the snapshot, so the snapshot will
	// include a reference to this file.
	if err := os.WriteFile(filepath.Join(c.getChroot(), emptyFileName), nil, 0644); err != nil {
		return status.UnavailableErrorf("write empty file: %s", err)
	}

	// Use vmCtx for COWs since IO may be done outside of the task ctx.
	unpacked, err := c.loader.UnpackSnapshot(c.genericSnapshotCtx(vmCtx), snap, c.getChroot())
	if err != nil {
		return status.WrapError(err, "failed to unpack snapshot")
	}
	for name, cow := range unpacked.ChunkedFiles {
		switch name {
		case rootDriveID:
			c.rootStore = cow
		case scratchDriveID:
			c.scratchStore = cow
		case memoryChunkDirName:
			c.memoryStore = cow
		default:
			return status.InternalErrorf("snapshot contains unsupported chunked artifact %q", name)
		}
	}

	if err := c.setupVBDMounts(ctx); err != nil {
		return status.WrapError(err, "failed to init virtual block devices")
	}

	if err := c.setupUFFDHandler(ctx); err != nil {
		return err
	}

	ctx, cancel := c.monitorVMContext(ctx)
	defer cancel()

	err = (func() error {
		_, span := tracing.StartSpan(ctx)
		defer span.End()
		span.SetName("StartMachine")
		// Note: using vmCtx here, which outlives the ctx above and is not
		// cancelled until calling Remove().
		return machine.Start(vmCtx)
	})()
	if err != nil {
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
		return status.UnavailableErrorf("start machine: %s. vmlog: %s", err, c.vmLog.Tail())
	}
	c.machine = machine

	if useTHP && c.uffdHandler != nil {
		if err := c.uffdHandler.WaitReady(ctx); err != nil {
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
			return status.WrapError(err, "wait for uffd handler")
		}
	}

	if err := c.machine.ResumeVM(ctx); err != nil {
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
		return status.UnavailableErrorf("error resuming VM: %s", err)
	}
	c.createFromSnapshot = true

	return nil
}

// erofsRoot reports whether the VM's container root is a read-only EROFS image
// with writes going to the scratch disk.
func (c *FirecrackerContainer) erofsRoot() bool {
	return erofsRoot(c.genericSnapshot)
}

func erofsRoot(genericSnapshot bool) bool {
	return genericSnapshot && *genericErofsRoot
}

// imageFormat is the disk image format of the VM's container root.
func (c *FirecrackerContainer) imageFormat() diskimage.Format {
	if c.erofsRoot() {
		return diskimage.Erofs
	}
	return diskimage.Ext4
}

// initErofsScratchDisk creates the sparse ext4 scratch disk that holds root
// filesystem writes in VMs with an EROFS root.
func (c *FirecrackerContainer) initErofsScratchDisk(ctx context.Context) error {
	path := filepath.Join(c.getChroot(), scratchFSName)
	// The overlay is mounted volatile, so a journal buys nothing. Don't
	// reserve blocks for root, which nonroot tasks couldn't use.
	if err := ext4.MakeEmptyImage(ctx, path, genericScratchDiskSizeBytes, "-O", "^has_journal", "-m", "0"); err != nil {
		return err
	}
	cow, err := c.convertToCOW(ctx, path, filepath.Join(c.getChroot(), scratchDriveID), snaputil.ConvertToCOWConcurrency)
	if err != nil {
		return err
	}
	c.scratchStore = cow
	return nil
}

// imageInstanceName is the remote instance that container images are cached
// under. Generic snapshot keys have no instance, so use the task's.
func (c *FirecrackerContainer) imageInstanceName() string {
	if c.genericSnapshot {
		return c.task.GetExecuteRequest().GetInstanceName()
	}
	return c.snapshotKeySet.GetBranchKey().GetInstanceName()
}

// cachedContainerfs returns the snapshot for the container image.
func (c *FirecrackerContainer) cachedContainerfs(ctx context.Context) *snaploader.Snapshot {
	c.containerfsSnapshotOnce.Do(func() {
		snap, err := snaploader.GetCachedContainerImage(ctx, c.loader, c.imageInstanceName(), c.containerImage, c.imageFormat(), c.remoteContainerImageAccess.RemoteReadsEnabled)
		if err != nil {
			if !status.IsNotFoundError(err) {
				log.CtxWarningf(ctx, "Failed to look up cached containerfs for image %q: %s", c.containerImage, err)
			}
			return
		}
		c.containerfsSnapshot = snap
	})
	return c.containerfsSnapshot
}

// initRootfsStore creates the initial rootfs chunk layout in the chroot.
func (c *FirecrackerContainer) initRootfsStore(ctx context.Context) error {
	cowChunkDir := filepath.Join(c.getChroot(), rootFSName)
	if err := os.MkdirAll(cowChunkDir, 0755); err != nil {
		return status.UnavailableErrorf("failed to create rootfs chunk dir: %s", err)
	}
	var cf *copy_on_write.COWStore
	var err error
	if snap := c.cachedContainerfs(ctx); snap != nil {
		// If a chunked containerfs snapshot is in the cache, unpack it directly.
		cf, err = snaploader.UnpackContainerImageSnapshot(c.vmCtx, c.loader, snap, cowChunkDir)
	} else {
		// If a chunked containerfs is not cached, we need to convert the disk image into chunks.
		containerFSPath := filepath.Join(c.getChroot(), containerFSName)
		cf, err = snaploader.UnpackContainerImage(c.vmCtx, c.loader, c.imageInstanceName(), c.containerImage, c.imageFormat(), containerFSPath, cowChunkDir, cowChunkSizeBytes(), c.remoteContainerImageAccess)
	}
	if err != nil {
		return status.WrapError(err, "unpack container image")
	}
	// An EROFS root is read-only; its writes go to the scratch disk.
	if !c.erofsRoot() {
		if err := c.resizeRootfs(ctx, cf); err != nil {
			cf.Close()
			return err
		}
	}
	c.rootStore = cf
	return nil
}

// Resizes the rootfs store to match the disk size requested for the action.
// Note, this operation doesn't mutate the original containerfs, and is also
// cheap (just updates size metadata). Also note that this does not update the
// ext4 superblock to be aware of the increased block device size - instead, the
// guest does that by issuing an EXT4_IOC_RESIZE_FS syscall.
func (c *FirecrackerContainer) resizeRootfs(ctx context.Context, cf *copy_on_write.COWStore) error {
	curSize, err := cf.SizeBytes()
	if err != nil {
		return status.WrapError(err, "get container image size")
	}
	newSize := curSize + minScratchDiskSizeBytes + c.vmConfig.ScratchDiskSizeMb*1e6
	newSize = alignToMultiple(newSize, int64(os.Getpagesize()))
	if _, err := cf.Resize(newSize); err != nil {
		return status.WrapError(err, "resize root fs")
	}
	log.Debugf("Resized rootfs from %d => %d bytes", curSize, newSize)
	return nil
}

// createWorkspaceImage creates a new ext4 image from the action working dir.
func (c *FirecrackerContainer) createWorkspaceImage(ctx context.Context, workspaceDir, ext4ImagePath string) error {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	start := time.Now()
	defer func() {
		c.observeStageDuration("create_workspace_image", time.Since(start))
	}()

	// The existing workspace disk may still be mounted in the VM, so we unlink
	// it then create a new file rather than overwriting the existing file
	// to avoid corruption.
	if err := os.RemoveAll(ext4ImagePath); err != nil {
		return status.WrapError(err, "failed to delete existing workspace disk image")
	}
	workspaceSizeBytes, err := ext4.DiskSizeBytes(ctx, workspaceDir)
	if err != nil {
		return err
	}
	workspaceDiskSizeBytes := ext4.MinDiskImageSizeBytes + workspaceSizeBytes + *workspaceDiskSlackSpaceMB*1e6
	workspaceDiskSizeBytes = alignToMultiple(workspaceDiskSizeBytes, int64(os.Getpagesize()))
	if err := ext4.DirectoryToImage(ctx, workspaceDir, ext4ImagePath, workspaceDiskSizeBytes); err != nil {
		return status.WrapError(err, "failed to convert workspace dir to ext4 image")
	}
	return nil
}

// createVEXT4WorkspaceImage creates a VEXT4 image from the action working dir
// and adds it as a file on the root VBD mount. The image file at imagePath only contains metadata.
// File contents are served from workspaceDir when the guest reads them.
// Returns the image size in bytes.
//
// If the task has lazy inputs, createVEXT4WorkspaceImage creates the image
// from the input tree instead, and ignores workspaceDir.
func (c *FirecrackerContainer) createVEXT4WorkspaceImage(ctx context.Context, workspaceDir, imagePath string) (int64, error) {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	// The image is served from the VM's VBD mount.
	if c.vbd == nil {
		return 0, status.FailedPreconditionError("VBD is not mounted")
	}

	start := time.Now()
	defer func() {
		c.observeStageDuration("create_workspace_image", time.Since(start))
	}()

	// The previous workspace is normally detached in Pause. But if Exec is
	// called twice in a row, it's still attached, so detach it now.
	if err := c.detachVEXT4Workspace(ctx); err != nil {
		return 0, status.WrapError(err, "detach previous workspace")
	}
	if err := os.RemoveAll(imagePath); err != nil {
		return 0, status.WrapError(err, "delete existing workspace disk image")
	}
	c.lazyInputOpener = nil
	var store *vext4.Store
	var opener *vfs_server.InputFileOpener
	if c.vext4Layout != nil {
		s, o, err := c.inputTreeToImage(ctx, imagePath)
		if err != nil {
			return 0, status.WrapError(err, "convert input tree to VEXT4 image")
		}
		store, opener = s, o
	} else {
		s, err := vext4.DirectoryToImage(ctx, workspaceDir, imagePath, *workspaceDiskSlackSpaceMB*1e6)
		if err != nil {
			return 0, status.WrapError(err, "convert workspace dir to VEXT4 image")
		}
		store = s
	}
	if err := c.vbd.AddFile(ctx, workspaceFSName, store); err != nil {
		store.Close()
		return 0, status.WrapError(err, "add workspace to VBD")
	}
	c.workspaceStore = store
	c.lazyInputOpener = opener
	return store.SizeBytes()
}

// fusePath returns the chroot-relative path of a file on the shared FUSE mount.
func fusePath(name string) string {
	return filepath.Join(fuseDirName, name)
}

func (c *FirecrackerContainer) rootVBDFileName() string {
	if c.erofsRoot() {
		return rootErofsName
	}
	return rootFSName
}

func (c *FirecrackerContainer) rootDriveVBDPath() string {
	if c.erofsRoot() {
		return fusePath(rootErofsName)
	}
	// TODO: Switch to fusePath(rootFSName) once the fuse/ layout and
	// rootfs.vbd/file symlink are deployed everywhere.
	return filepath.Join(legacyRootVBDDir, legacyRootVBDFile)
}

// inputTreeToImage creates a VEXT4 image from the input tree for the current
// task, with the output directories added. The returned Store opens each input
// file from the file cache when the guest reads the file, downloading the file
// first if the file cache doesn't have it. The Store opens files with the
// returned InputFileOpener, which keeps the first download error for the task.
func (c *FirecrackerContainer) inputTreeToImage(ctx context.Context, imagePath string) (*vext4.Store, *vfs_server.InputFileOpener, error) {
	layout := c.vext4Layout
	// For a regular workspace, the runner creates the parent directory of each
	// output path, and each output directory, before the task runs. This image
	// is created from the input tree and not from the workspace directory, so
	// add those directories here.
	outputPaths := layout.OutputPaths
	if len(outputPaths) == 0 {
		outputPaths = slices.Concat(layout.OutputFiles, layout.OutputDirectories)
	}
	var dirs []string
	for _, outputPath := range outputPaths {
		dirs = append(dirs, filepath.Dir(filepath.Join(layout.WorkingDirectory, outputPath)))
	}
	for _, outputDirectory := range layout.OutputDirectories {
		dirs = append(dirs, filepath.Join(layout.WorkingDirectory, outputDirectory))
	}
	opener := vfs_server.NewInputFileOpener(c.env, layout.RemoteInstanceName, layout.DigestFunction, layout.InputFetcher)
	// Use a task-authenticated context that outlives the task deadline (for
	// copying outputs after Exec finishes) while stopping if the VM exits.
	fetchCtx, cancelFetch := context.WithCancelCause(context.WithoutCancel(ctx))
	stopWatch := context.AfterFunc(c.vmCtx, func() { cancelFetch(context.Cause(c.vmCtx)) })
	c.cancelWorkspaceFetch = func() {
		stopWatch()
		cancelFetch(nil)
	}
	openFile := func(path string, node *repb.FileNode) (*os.File, error) {
		return opener.OpenForTask(fetchCtx, path, node)
	}
	store, err := vext4.InputTreeToImage(ctx, layout.Inputs, layout.DigestFunction, dirs, openFile, imagePath, *workspaceDiskSlackSpaceMB*1e6)
	if err != nil {
		c.cancelWorkspaceFetch()
		c.cancelWorkspaceFetch = nil
		return nil, nil, err
	}
	return store, opener, nil
}

// detachVEXT4Workspace points the workspace drive at an empty file, then
// removes the workspace image from the root VBD. It's a no-op if the workspace
// isn't VEXT4 or is already detached.
//
// The VM must be running, and the guest should have already unmounted the
// workspace.
func (c *FirecrackerContainer) detachVEXT4Workspace(ctx context.Context) error {
	if c.workspaceStore == nil {
		return nil
	}
	start := time.Now()
	defer func() {
		log.CtxDebugf(ctx, "Detached VEXT4 workspace image in %s", time.Since(start))
	}()
	// Firecracker has the image open while it's the workspace drive, so point
	// the drive at the empty file before closing the image.
	if err := c.updateWorkspaceDriveToEmptyFile(ctx); err != nil {
		return err
	}
	c.removeVEXT4Workspace(ctx)
	return nil
}

// removeVEXT4Workspace removes the workspace image from the root VBD and
// closes it. It's a no-op if there is no VEXT4 workspace.
//
// The VM must not have the image open.
func (c *FirecrackerContainer) removeVEXT4Workspace(ctx context.Context) {
	if c.cancelWorkspaceFetch != nil {
		c.cancelWorkspaceFetch()
		c.cancelWorkspaceFetch = nil
	}
	if c.workspaceStore == nil {
		return
	}
	if c.vbd != nil {
		c.vbd.RemoveFile(workspaceFSName)
	}
	if err := c.workspaceStore.Close(); err != nil {
		log.CtxWarningf(ctx, "Failed to close VEXT4 workspace image: %s", err)
	}
	c.workspaceStore = nil
}

func (c *FirecrackerContainer) convertToCOW(ctx context.Context, filePath, chunkDir string, concurrency int) (*copy_on_write.COWStore, error) {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	metrics.SnapshotSaveWorkloadsExecuting.With(prometheus.Labels{
		metrics.Stage: "convert_to_cow",
	}).Inc()
	defer metrics.SnapshotSaveWorkloadsExecuting.With(prometheus.Labels{
		metrics.Stage: "convert_to_cow",
	}).Dec()

	start := time.Now()
	if err := os.Mkdir(chunkDir, 0755); err != nil {
		return nil, status.WrapError(err, "make chunk dir")
	}
	// Use vmCtx for the COW since IO may be done outside of the task ctx.
	cow, err := copy_on_write.ConvertFileToCOW(c.vmCtx, c.env, filePath, cowChunkSizeBytes(), chunkDir, c.snapshotKeySet.GetBranchKey().GetInstanceName(), c.supportsRemoteSnapshots, concurrency)
	if err != nil {
		return nil, status.WrapError(err, "convert file to COW")
	}
	// Original non-chunked file is no longer needed.
	go func() {
		if err := os.Remove(filePath); err != nil && !errors.Is(err, os.ErrNotExist) {
			log.CtxWarningf(ctx, "Failed to delete COWStore source %q: %s", filePath, err)
		}
	}()
	size, _ := cow.SizeBytes()
	log.CtxInfof(ctx, "COWStore conversion for %q (%d MB) completed in %s", filepath.Base(chunkDir), size/1e6, time.Since(start))
	return cow, nil
}

func cowChunkSizeBytes() int64 {
	return int64(os.Getpagesize() * cowChunkSizeInPages)
}

// updateWorkspaceDriveToEmptyFile updates the workspace device to point to an
// empty file, which is located at /empty.bin relative to the chroot dir.
//
// This lets us avoid saving the workspace contents as part of the VM snapshot,
// which would be wasteful - the workspace contents aren't needed for the next
// action to be executed in the VM, because we create a clean workspace for each
// action.
//
// Note that the guest should not mount this file, since it is not a valid ext4
// filesystem.
func (c *FirecrackerContainer) updateWorkspaceDriveToEmptyFile(ctx context.Context) error {
	chrootRelativePath := emptyFileName
	fullPath := filepath.Join(c.getChroot(), emptyFileName)
	if err := os.WriteFile(fullPath, nil, 0644); err != nil {
		return status.UnavailableErrorf("write file: %s", err)
	}
	if err := c.machine.UpdateGuestDrive(ctx, workspaceDriveID, chrootRelativePath); err != nil {
		return status.UnavailableErrorf("update guest drive: %s", err)
	}
	return nil
}

// createAndAttachWorkspace creates a new disk image from the given working
// directory, updates the workspace drive attached to the VM, and mounts the
// workspace contents in the guest.
//
// The workspace drive must not be mounted in the guest when calling this
// function.
//
// This is intended to be called just before Exec, so that the inputs to the
// executed action will be made available to the VM.
func (c *FirecrackerContainer) createAndAttachWorkspace(ctx context.Context) error {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	if *disableWorkspaceSync {
		return nil
	}

	workspaceExt4Path := filepath.Join(c.getChroot(), workspaceFSName)
	// chrootRelativeImagePath is the file that backs the workspace drive.
	chrootRelativeImagePath := workspaceFSName
	var imageSizeBytes int64
	if c.vext4Layout != nil || execution_experiments.FirecrackerVEXT4Enabled.Get(ctx) {
		sizeBytes, err := c.createVEXT4WorkspaceImage(ctx, c.actionWorkingDir, workspaceExt4Path)
		if err != nil {
			return status.WrapError(err, "failed to create workspace image")
		}
		imageSizeBytes = sizeBytes
		// The VM has to read the image through VBD, since the image file
		// doesn't contain any file data.
		chrootRelativeImagePath = fusePath(workspaceFSName)
	} else {
		if err := c.createWorkspaceImage(ctx, c.actionWorkingDir, workspaceExt4Path); err != nil {
			return status.WrapError(err, "failed to create workspace image")
		}
		info, err := os.Stat(workspaceExt4Path)
		if err != nil {
			return status.UnavailableErrorf("stat workspace image: %s", err)
		}
		imageSizeBytes = info.Size()
	}

	conn, err := c.vmExecConn(ctx)
	if err != nil {
		return err
	}
	execClient := vmxpb.NewExecClient(conn)

	// UpdateGuestDrive can only be called after the VM boots (https://github.com/firecracker-microvm/firecracker/blob/c862760999f15d27034098a53a4d5bee3fba829d/src/firecracker/swagger/firecracker.yaml#L256-L260)
	// The only way to tell if the VM booted seems to be monitoring its stdout.
	// Instead we'll just wait for the vm exec server to start above, which
	// happens after boot.
	if err := c.machine.UpdateGuestDrive(ctx, workspaceDriveID, chrootRelativeImagePath); err != nil {
		return status.UnavailableErrorf("error updating workspace drive attached to snapshot: %s", err)
	}

	if err := c.mountWorkspace(ctx, execClient, imageSizeBytes); err != nil {
		// Translate deadline-exceeded to unavailable so the caller retries.
		if status.IsDeadlineExceededError(err) {
			return status.UnavailableErrorf("failed to remount workspace after update: %v", err)
		}
		return status.WrapError(err, "failed to remount workspace after update")
	}

	return nil
}

func nonCmdExit(ctx context.Context, err error) *interfaces.CommandResult {
	if *dieOnFirecrackerFailure {
		log.CtxFatalf(ctx, "dying on firecracker error: %s", err)
	} else {
		log.CtxErrorf(ctx, "nonCmdExit returning error: %s", err)
	}
	return &interfaces.CommandResult{
		Error:    err,
		ExitCode: -2,
	}
}

func (c *FirecrackerContainer) newID(ctx context.Context) error {
	vmIdxMu.Lock()
	defer vmIdxMu.Unlock()
	uuid1 := uuid.New()
	uuid2 := uuid.New()

	vmIdx += 1
	log.CtxDebugf(ctx, "Container id changing from %q (%d) to %q (%d)", c.id, c.vmIdx, uuid1, vmIdx)
	c.id = uuid1
	c.snapshotID = uuid2
	c.vmIdx = vmIdx

	if vmIdx > maxVMSPerHost {
		vmIdx = 0
	}

	return nil
}

// TestOnlyChroot returns the container's chroot path for tests.
func (c *FirecrackerContainer) TestOnlyChroot() string {
	return c.getChroot()
}

func (c *FirecrackerContainer) getChroot() string {
	// This path matches the path the jailer will use when jailing
	// firecracker. Because we need to copy some (snapshot) files into
	// this directory before starting firecracker, we need to compute
	// the same path.
	return filepath.Join(c.jailerRoot, "firecracker", c.id, "root")
}

func getBootArgs(vmConfig *fcpb.VMConfiguration, genericSnapshot bool) string {
	kernelArgs := []string{
		"ro",
		"console=ttyS0",
		"reboot=k",
		"panic=1",
		"nomodules=1",
		"random.trust_cpu=on",
		"i8042.noaux",
		"i8042.nomux",
		"i8042.nopnp",
		"i8042.dumbkbd",
	}
	if vmConfig.GetEnableKvmClock() {
		// Use kvm-clock instead of the TSC as the guest clocksource.
		//
		// Firecracker restores the TSC of each vCPU separately when loading a
		// snapshot. If the restore stalls for more than a second between two
		// vCPUs (for example on a slow UFFD page fault), KVM gives the remaining
		// vCPUs a different TSC offset. With the tsc clocksource, CLOCK_MONOTONIC
		// then runs backwards whenever a thread migrates between vCPUs, which
		// breaks anything in the guest that measures elapsed time. See
		// https://github.com/buildbuddy-io/buildbuddy/issues/13988.
		//
		// kvm-clock is derived from the host's clock and only uses the vCPU's
		// TSC for the interval since the host last refreshed it, so per-vCPU
		// TSC skew cancels out.
		kernelArgs = append(kernelArgs, "clocksource=kvm-clock")
	} else {
		// tsc=reliable disables the guest's own TSC sanity checks.
		kernelArgs = append(kernelArgs, "tsc=reliable")
	}
	if !vmConfig.GetIpv6Enabled() {
		kernelArgs = append(kernelArgs, "ipv6.disable=1")
	}
	if networkingEnabled(vmConfig.NetworkMode) {
		kernelArgs = append(kernelArgs, machineIPBootArgs)
	}

	if !vmConfig.EnablePci {
		kernelArgs = append(kernelArgs, "pci=off")
	}

	var initArgs []string
	if vmConfig.DebugMode {
		initArgs = append(initArgs, "-debug_mode")
	}
	if vmConfig.EnableLogging {
		initArgs = append(initArgs, "-enable_logging")
	}
	if networkingEnabled(vmConfig.NetworkMode) {
		initArgs = append(initArgs, "-set_default_route")
	}
	if !genericSnapshot {
		if vmConfig.InitDockerd {
			initArgs = append(initArgs, "-init_dockerd")
		}
		if vmConfig.EnableDockerdTcp {
			initArgs = append(initArgs, "-enable_dockerd_tcp")
		}
	}
	initArgs = append(initArgs, "-enable_rootfs")
	if genericSnapshot {
		initArgs = append(initArgs, "-defer_rootfs_mount")
	}
	if erofsRoot(genericSnapshot) {
		initArgs = append(initArgs, "-scratch_ext4")
	}
	if vmConfig.EnableVfs {
		initArgs = append(initArgs, "-enable_vfs")
	}
	return strings.Join(append(initArgs, kernelArgs...), " ")
}

// getConfig returns the firecracker config for the current container and given
// filesystem image paths. The image paths are not expected to be in the chroot;
// they will be hardlinked to the chroot when starting the machine (see
// NaiveChrootStrategy).
func (c *FirecrackerContainer) getConfig(ctx context.Context, rootFS, scratchFS, workspaceFS string) (*fcclient.Config, error) {
	var netnsPath string
	if c.network != nil {
		netnsPath = c.network.NamespacePath()
	}
	bootArgs := getBootArgs(c.vmConfig, c.genericSnapshot)
	guestKernelPath := c.executorConfig.GuestKernelImagePath
	if c.shouldUpgradeGuestKernel() {
		guestKernelPath = c.executorConfig.GuestKernelImagePath6_18
	}
	jailerCfg, err := c.getJailerConfig(ctx, c.executorConfig.GuestKernelImagePath)
	if err != nil {
		return nil, status.WrapError(err, "get jailer config")
	}
	cfg := &fcclient.Config{
		VMID:            c.id,
		SocketPath:      firecrackerSocketPath,
		KernelImagePath: guestKernelPath,
		InitrdPath:      c.executorConfig.InitrdImagePath,
		KernelArgs:      bootArgs,
		ForwardSignals:  make([]os.Signal, 0),
		NetNS:           netnsPath,
		Seccomp:         fcclient.SeccompConfig{Enabled: true},
		// Note: ordering in this list determines the device lettering
		// (/dev/vda, /dev/vdb, /dev/vdc, ...)
		Drives: []fcmodels.Drive{
			{
				DriveID:      new(rootDriveID),
				PathOnHost:   &rootFS,
				IsRootDevice: new(false),
				IsReadOnly:   new(false),
			},
			{
				DriveID:      new(workspaceDriveID),
				PathOnHost:   &workspaceFS,
				IsRootDevice: new(false),
				IsReadOnly:   new(false),
			},
		},
		VsockDevices: []fcclient.VsockDevice{
			{Path: firecrackerVSockPath},
		},
		JailerCfg: jailerCfg,
		MachineCfg: fcmodels.MachineConfiguration{
			VcpuCount:       new(c.vmConfig.NumCpus),
			MemSizeMib:      new(c.vmConfig.MemSizeMb),
			Smt:             new(false),
			TrackDirtyPages: new(c.recyclingEnabled || c.buildingGenericSnapshot),
		},
	}
	if c.useTransparentHugePages() {
		cfg.MachineCfg.HugePages = "Transparent"
	}
	// The EROFS root's scratch disk is /dev/vdc.
	if c.erofsRoot() {
		cfg.Drives = append(cfg.Drives, fcmodels.Drive{
			DriveID:      new(scratchDriveID),
			PathOnHost:   &scratchFS,
			IsRootDevice: new(false),
			IsReadOnly:   new(false),
		})
	}

	if networkingEnabled(c.vmConfig.NetworkMode) {
		cfg.NetworkInterfaces = []fcclient.NetworkInterface{
			{
				StaticConfiguration: &fcclient.StaticNetworkConfiguration{
					HostDevName: tapDeviceName,
					MacAddress:  tapDeviceMac,
				},
				AllowMMDS: true,
			},
		}
	}
	if *debugTerminal {
		cfg.JailerCfg.Stdin = os.Stdin
	}
	return cfg, nil
}

func (c *FirecrackerContainer) cgroupPath() string {
	return filepath.Join("/sys/fs/cgroup", c.cgroupParent, c.id)
}

func (c *FirecrackerContainer) getJailerConfig(ctx context.Context, kernelImagePath string) (*fcclient.JailerConfig, error) {
	cgroupVersion, err := getCgroupVersion()
	if err != nil {
		return nil, status.WrapError(err, "get cgroup version")
	}

	numaNode := 0
	if c.cgroupSettings.NumaNode != nil {
		numaNode = int(c.cgroupSettings.GetNumaNode())
	}
	return &fcclient.JailerConfig{
		JailerBinary:   c.executorConfig.JailerBinaryPath,
		ChrootBaseDir:  c.jailerRoot,
		ID:             c.id,
		UID:            new(unix.Geteuid()),
		GID:            new(unix.Getegid()),
		NumaNode:       new(numaNode),
		ExecFile:       c.executorConfig.FirecrackerBinaryPath,
		ChrootStrategy: fcclient.NewNaiveChrootStrategy(kernelImagePath),
		Stdout:         c.vmLogWriter(),
		Stderr:         c.vmLogWriter(),
		CgroupVersion:  cgroupVersion,
		// We normally set cpuset.cpus in cgroup.Setup(), but the go
		// SDK clobbers our setting when applying the NUMA node setting.
		// Override this manually for now.
		CgroupArgs: []string{
			fmt.Sprintf("cpuset.cpus=%s", cpuset.Format(c.cgroupSettings.GetCpusetCpus()...)),
			fmt.Sprintf("cpuset.mems=%d", numaNode),
		},
		// The jailer computes the full cgroup path by appending three path
		// components:
		// 1. The cgroup FS root: "/sys/fs/cgroup"
		// 2. This ParentCgroup setting
		// 3. The ID setting
		ParentCgroup: new(c.cgroupParent),
	}, nil
}

func (c *FirecrackerContainer) vmLogWriter() io.Writer {
	if *debugStreamVMLogs || *debugTerminal {
		return io.MultiWriter(c.vmLog, os.Stderr)
	}
	return c.vmLog
}

// copyOutputsToWorkspace copies output files from the workspace filesystem
// image to the local filesystem workdir. It does not overwrite existing files.
//
// Callers should ensure that the workspace block device is not mounted in the
// guest before calling this. If the workspace is still mounted, then some of
// the blocks may not be synchronized with the kernel's in-memory state,
// resulting in the file potentially containing invalid contents.
func (c *FirecrackerContainer) copyOutputsToWorkspace(ctx context.Context) error {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	start := time.Now()
	defer func() {
		log.CtxDebugf(ctx, "copyOutputsToWorkspace took %s", time.Since(start))
		c.observeStageDuration("copy_outputs", time.Since(start))
	}()
	if exists, err := disk.FileExists(ctx, c.actionWorkingDir); err != nil || !exists {
		return status.FailedPreconditionErrorf("actionWorkingDir path %q not found", c.actionWorkingDir)
	}

	wsDir, err := os.MkdirTemp(c.jailerRoot, "workspacefs-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(wsDir) // clean up

	outputPaths := workspacePathsToExtract(c.task)
	if c.workspaceStore != nil && ext4.GoExtractorEnabled() {
		size, err := c.workspaceStore.SizeBytes()
		if err != nil {
			return err
		}
		if err := ext4.ImageReaderToDirectory(ctx, c.workspaceStore, size, wsDir, outputPaths); err != nil {
			return err
		}
	} else {
		workspaceExt4Path := filepath.Join(c.getChroot(), workspaceFSName)
		if c.workspaceStore != nil {
			// The workspace is VEXT4, so read the image through VBD. The image
			// file is missing any file data that the guest didn't write.
			workspaceExt4Path = filepath.Join(c.getChroot(), fusePath(workspaceFSName))
		}
		if exists, err := disk.FileExists(ctx, workspaceExt4Path); err != nil || !exists {
			return status.FailedPreconditionErrorf("workspacefs path %q not found", workspaceExt4Path)
		}
		if err := ext4.ImageToDirectory(ctx, workspaceExt4Path, wsDir, outputPaths); err != nil {
			return err
		}
	}

	root, err := os.OpenRoot(c.actionWorkingDir)
	if err != nil {
		return fmt.Errorf("open action working dir: %w", err)
	}
	defer root.Close()

	walkErr := fs.WalkDir(os.DirFS(wsDir), ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		_, err = root.Lstat(path)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		alreadyExists := err == nil
		if alreadyExists {
			return nil
		}
		if d.IsDir() {
			return root.Mkdir(path, 0755)
		}
		dir, err := root.Open(filepath.Dir(path))
		if err != nil {
			return err
		}
		defer dir.Close()
		if err := unix.Renameat(unix.AT_FDCWD, filepath.Join(wsDir, path), int(dir.Fd()), d.Name()); err != nil {
			return fmt.Errorf("move %q to action working dir: %w", path, err)
		}
		return nil
	})
	return walkErr
}

func (c *FirecrackerContainer) setupNetworking(ctx context.Context) error {
	if !networkingEnabled(c.vmConfig.NetworkMode) {
		return nil
	}
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	externalNetworking := externalNetworkingEnabled(c.vmConfig.NetworkMode)

	if c.genericSnapshot || execution_experiments.UserspaceNetworking.Get(ctx) {
		network, err := usernet.NewVMNetwork(ctx, tapDeviceName, tapAddr, externalNetworking)
		if err != nil {
			return status.UnavailableErrorf("create userspace VM network: %s", err)
		}
		c.network = network
		return nil
	}

	if pool := c.vmNetworkPool(); pool != nil {
		if network := pool.Get(ctx); network != nil {
			c.network = network
			return nil
		}
	}

	network, err := networking.CreateVMNetwork(ctx, tapDeviceName, tapAddr, vmIP, externalNetworking)
	if err != nil {
		return status.UnavailableErrorf("create VM network: %s", err)
	}
	c.network = network

	return nil
}

// vmNetworkPool returns the network pool matching the VM's networking mode,
// or nil if pooling is disabled. Networks with and without external
// networking must not be mixed: the host firewall rules installed when the
// network is created differ between the two modes and last for the lifetime
// of the network, so a network pooled by a VM without external networking
// would silently break egress for a VM that expects it.
func (c *FirecrackerContainer) vmNetworkPool() *networking.VMNetworkPool {
	if externalNetworkingEnabled(c.vmConfig.NetworkMode) {
		return c.externalNetworkPool
	}
	return c.localNetworkPool
}

func (c *FirecrackerContainer) setupUFFDHandler(ctx context.Context) error {
	if c.memoryStore == nil {
		// No memory file to serve over UFFD; do nothing.
		return nil
	}
	if c.uffdHandler != nil {
		return status.InternalErrorf("uffd handler is already running")
	}
	var numaNode *int32
	if *uffdNUMABinding {
		numaNode = c.cgroupSettings.NumaNode
	}
	useTHP := c.genericSnapshot && c.useTransparentHugePages()
	h, err := uffd.NewHandler(numaNode, useTHP)
	if err != nil {
		return status.WrapError(err, "create uffd handler")
	}
	sockAbsPath := filepath.Join(c.getChroot(), uffdSockName)
	if err := h.Start(ctx, sockAbsPath, c.memoryStore); err != nil {
		return status.WrapError(err, "start uffd handler")
	}
	go func() {
		// If we fail to handle a uffd request, terminate the VM.
		if err := h.Wait(); err != nil {
			c.cancelVmCtx(err)
		}
	}()
	c.uffdHandler = h
	return nil
}

func (c *FirecrackerContainer) setupVBDMounts(ctx context.Context) error {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()
	start := time.Now()
	defer func() {
		log.CtxDebugf(ctx, "Set up VBD mounts in %s", time.Since(start))
	}()

	// Root, scratch, and workspace devices share a single VBD FUSE mount.
	// Generic VMs call this first when only scratch is present, then again
	// after attaching the container root.
	for _, drive := range []struct {
		name  string
		store *copy_on_write.COWStore
	}{{c.rootVBDFileName(), c.rootStore}, {scratchFSName, c.scratchStore}} {
		if drive.store == nil {
			continue
		}
		if c.vbd == nil {
			d := vbd.New()
			mountPath := filepath.Join(c.getChroot(), fuseDirName)
			if err := d.Mount(c.vmCtx, mountPath); err != nil {
				return err
			}
			log.CtxDebugf(ctx, "Mounted VBD FUSE filesystem to %s", mountPath)
			c.vbd = d
		}
		if existing := c.vbd.GetFile(drive.name); existing != nil {
			if existing != vbd.BlockDevice(drive.store) {
				return status.InternalErrorf("%s VBD is mounted from a different store", drive.name)
			}
			continue
		}
		if err := c.vbd.AddFile(c.vmCtx, drive.name, drive.store); err != nil {
			return err
		}
		if drive.name == rootFSName {
			legacyDir := filepath.Join(c.getChroot(), legacyRootVBDDir)
			if err := os.MkdirAll(legacyDir, 0755); err != nil {
				return status.WrapError(err, "create legacy rootfs VBD symlink dir")
			}
			symlinkPath := filepath.Join(legacyDir, legacyRootVBDFile)
			if err := os.Symlink(filepath.Join("..", fuseDirName, rootFSName), symlinkPath); err != nil && !os.IsExist(err) {
				return status.WrapError(err, "create legacy rootfs VBD symlink")
			}
		}
	}
	return nil
}

func (c *FirecrackerContainer) setupVFSServer(ctx context.Context) error {
	if c.vfsLayout == nil {
		return nil
	}
	if c.vfsServer != nil {
		return nil
	}
	ctx, span := tracing.StartSpan(ctx) // nolint:SA4006
	defer span.End()

	vsockServerPath := vsock.HostListenSocketPath(filepath.Join(c.getChroot(), firecrackerVSockPath), vsock.HostVFSServerPort)
	if err := os.MkdirAll(filepath.Dir(vsockServerPath), 0755); err != nil {
		return err
	}
	vfsScratchDir := c.actionWorkingDir + ".vfs-scratch"
	if err := os.MkdirAll(vfsScratchDir, 0755); err != nil {
		return status.WrapError(err, "create VFS scratch directory")
	}
	vfsSrv, err := vfs_server.New(c.env, vfsScratchDir)
	if err != nil {
		return err
	}
	c.vfsServer = vfsSrv
	lis, err := net.Listen("unix", vsockServerPath)
	if err != nil {
		return err
	}
	if err := c.vfsServer.Start(lis); err != nil {
		return status.InternalErrorf("Could not start VFS server: %s", err)
	}
	return nil
}

func (c *FirecrackerContainer) setupVMExecReadySignal(ctx context.Context) error {
	_, span := tracing.StartSpan(ctx)
	defer span.End()

	serverPath := vsock.HostListenSocketPath(filepath.Join(c.getChroot(), firecrackerVSockPath), vsock.HostVMExecReadyPort)
	if err := os.MkdirAll(filepath.Dir(serverPath), 0755); err != nil {
		return status.WrapError(err, "create vmexec readiness socket directory")
	}
	lis, err := net.Listen("unix", serverPath)
	if err != nil {
		return status.WrapError(err, "listen for vmexec readiness signal")
	}
	ready := make(chan struct{})
	c.vmExec.ready = ready
	vmCtx := c.vmCtx
	go func() {
		<-vmCtx.Done()
		_ = lis.Close()
	}()
	go serveVMExecReadySignal(vmCtx, lis, ready)
	return nil
}

func serveVMExecReadySignal(ctx context.Context, lis net.Listener, ready chan<- struct{}) {
	defer lis.Close()
	for {
		conn, err := lis.Accept()
		if err != nil {
			if ctx.Err() == nil {
				log.CtxWarningf(ctx, "Failed to accept vmexec readiness signal: %s", err)
			}
			return
		}
		signalReceived := func() bool {
			defer conn.Close()
			if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
				return false
			}
			message := make([]byte, len(vsock.VMExecReadyMessage))
			_, err = io.ReadFull(conn, message)
			if err != nil || string(message) != vsock.VMExecReadyMessage {
				return false
			}
			_ = conn.SetReadDeadline(time.Time{})
			// No second signal is needed during this VM lifecycle. The restored VM
			// gets a new listener in its new chroot.
			_ = lis.Close()
			close(ready)
			log.CtxDebugf(ctx, "Received vmexec readiness signal from guest")

			// Keep the connection alive until this VM lifecycle ends. Its reset is
			// what wakes the notifier captured in a snapshot and makes a restored
			// guest signal its new host.
			<-ctx.Done()
			return true
		}()
		if signalReceived {
			return
		}
	}
}

func (c *FirecrackerContainer) cleanupNetworking(ctx context.Context) error {
	if c.network == nil {
		return nil
	}
	network := c.network
	c.network = nil

	// Even if the context was canceled, allow a little bit of extra time to
	// clean up networking. If we fail to clean up networking, then the IP
	// address will remain locked and won't be usable by other VMs in the
	// future.
	ctx, cancel := background.ExtendContextForFinalization(ctx, 5*time.Second)
	defer cancel()

	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	// Userspace networks are cheap to create, so only VM networks are pooled.
	vmNetwork, isVMNetwork := network.(*networking.VMNetwork)
	if pool := c.vmNetworkPool(); pool != nil && isVMNetwork {
		if ok := pool.Add(ctx, vmNetwork); ok {
			return nil
		}
		log.CtxInfof(ctx, "Failed to add network to pool - cleaning up network.")
	}

	return network.Cleanup(ctx)
}

func (c *FirecrackerContainer) SetTaskFileSystemLayout(fsLayout *container.FileSystemLayout) {
	if c.vmConfig.GetEnableVfs() {
		c.vfsLayout = fsLayout
		return
	}
	c.vext4Layout = fsLayout
}

func (c *FirecrackerContainer) IsolationType() string {
	return "firecracker"
}

// ExecutionWritesHostWorkspace returns false because commands write to the
// guest's workspace. The executor copies their outputs to the host workspace
// after they finish.
func (c *FirecrackerContainer) ExecutionWritesHostWorkspace() bool {
	return false
}

// Run creates the VM if needed and runs the command in it. The caller must call
// Remove afterwards.
func (c *FirecrackerContainer) Run(ctx context.Context, command *repb.Command, actionWorkingDir string, creds oci.Credentials) *interfaces.CommandResult {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	start := time.Now()
	defer func() {
		log.CtxInfof(ctx, "Run took %s", time.Since(start))
	}()

	// If a snapshot was already loaded, then c.machine will be set, so
	// there's no need to Create the machine.
	if c.machine == nil {
		log.CtxInfof(ctx, "Pulling image %q", c.containerImage)
		if err := container.PullImageIfNecessary(ctx, c.env, c, creds, c.containerImage, c.useOCIFetcher); err != nil {
			return nonCmdExit(ctx, err)
		}

		log.CtxInfof(ctx, "Creating VM.")
		if err := c.Create(ctx, actionWorkingDir); err != nil {
			return nonCmdExit(ctx, err)
		}
	}

	return c.Exec(ctx, command, &interfaces.Stdio{})
}

// Create creates a new VM and starts a top-level process inside it listening
// for commands to execute.
func (c *FirecrackerContainer) Create(ctx context.Context, actionWorkingDir string) error {
	c.actionWorkingDir = actionWorkingDir

	if c.createFromSnapshot {
		log.Debugf("Create: will unpause snapshot")
		return c.Unpause(ctx)
	}

	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	start := time.Now()
	var err error
	if c.genericSnapshot {
		err = c.createFromGenericSnapshot(ctx)
	} else {
		err = c.create(ctx)
	}

	createTime := time.Since(start)
	log.CtxDebugf(ctx, "Create took %s", createTime)

	c.observeStageDuration("create", createTime)
	return err
}

// genericSnapshots is the set of generic snapshots built by this executor,
// keyed by snapshot key configuration hash (string) with struct{} values.
// Generic VMs with other configurations boot from scratch.
var genericSnapshots sync.Map

// useTransparentHugePages reports whether the VM should back guest memory with
// transparent huge pages. Firecracker requires an even MiB memory size and
// cannot combine THP with dirty page tracking.
func (c *FirecrackerContainer) useTransparentHugePages() bool {
	return *enableTransparentHugePages && !c.recyclingEnabled && !c.buildingGenericSnapshot && c.vmConfig.GetMemSizeMb()%2 == 0
}

// BuildGenericSnapshot boots a VM with opts' generic configuration and no
// container root, and saves it as the snapshot that VMs with that
// configuration start from.
func BuildGenericSnapshot(ctx context.Context, env environment.Env, experiments []string, opts ContainerOpts) error {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()
	opts.GenericSnapshot = true
	c, err := NewContainer(ctx, env, &repb.ExecutionTask{Experiments: experiments}, opts)
	if err != nil {
		return err
	}
	c.buildingGenericSnapshot = true
	defer func() {
		ctx, cancel := background.ExtendContextForFinalization(ctx, finalizationTimeout)
		defer cancel()
		if err := c.Remove(ctx); err != nil {
			log.CtxWarningf(ctx, "Failed to remove generic snapshot builder VM: %s", err)
		}
	}()
	if err := c.create(ctx); err != nil {
		return err
	}
	if err := c.resetGuestState(ctx); err != nil {
		return err
	}
	c.postCompletionStats = &espb.PostCompletionStats{FirecrackerPostExecStats: &espb.FirecrackerPostExecStats{}}
	details, err := c.newSnapshotDetails(ctx, false /*=saveRemoteSnapshot*/, true /*=saveLocalSnapshot*/)
	if err != nil {
		return err
	}
	if err := c.pauseWithSnapshotDetails(ctx, details); err != nil {
		return err
	}
	genericSnapshots.Store(c.snapshotKeySet.GetWriteKey().GetConfigurationHash(), struct{}{})
	return nil
}

func (c *FirecrackerContainer) createFromGenericSnapshot(ctx context.Context) (retErr error) {
	c.currentTaskInitTime = time.Now()
	defer func() {
		if retErr != nil {
			cleanupCtx, cancel := background.ExtendContextForFinalization(ctx, finalizationTimeout)
			defer cancel()
			if err := c.Remove(cleanupCtx); err != nil {
				log.CtxWarningf(ctx, "Remove failed generic snapshot VM: %s", err)
			}
		}
	}()
	var restored bool
	// Live-recyclable VMs restore directly (with UFFD) rather than pulling from
	// the generic VM pool, keeping the pool decoupled for non-recycled VMs.
	if !c.liveRecycle {
		var err error
		restored, err = c.adoptPooledVM(ctx)
		if err != nil {
			return err
		}
	}
	if !restored && c.hasGenericSnapshot() {
		if err := c.restoreGenericSnapshot(ctx); err != nil {
			if ctx.Err() != nil {
				return err
			}
			// Later tasks boot normally while the snapshot is rebuilt.
			if status.IsNotFoundError(err) {
				genericSnapshots.Delete(c.snapshotKeySet.GetWriteKey().GetConfigurationHash())
			}
			log.CtxErrorf(ctx, "Failed to restore generic snapshot, booting from scratch: %s", err)
			if err := c.resetFailedRestore(ctx); err != nil {
				return err
			}
		} else {
			restored = true
		}
	}
	if !restored {
		if err := c.create(ctx); err != nil {
			return err
		}
	}
	return c.attachContainerRoot(ctx)
}

// genericVMPools maps each generic snapshot's configuration hash to its
// *genericVMPool.
var genericVMPools sync.Map

// genericVMPoolDecay is how quickly a pool's target size falls after a burst.
const genericVMPoolDecay = 5 * time.Minute

// genericVMRestoreSlots limits concurrent pooled VM restores across shapes.
var genericVMRestoreSlots = sync.OnceValue(func() chan struct{} {
	return make(chan struct{}, max(1, *genericVMPoolMaxRestores))
})

// vmDemand estimates how many VMs a pool needs: the most takes seen within
// one restore time, so a burst is covered while its replacements restore.
// The estimate rises immediately and decays exponentially.
type vmDemand struct {
	restore time.Duration // moving average, including waits for a slot
	takes   []time.Time   // takes within the last restore time
	peak    float64
	peakAt  time.Time
}

func (d *vmDemand) take(now time.Time) {
	d.takes = append(d.takes, now)
	i := 0
	for now.Sub(d.takes[i]) > d.restore {
		i++
	}
	d.takes = d.takes[i:]
	d.peak = max(d.decayedPeak(now), float64(len(d.takes)))
	d.peakAt = now
}

func (d *vmDemand) restored(dur time.Duration) {
	d.restore += (dur - d.restore) / 10
}

func (d *vmDemand) decayedPeak(now time.Time) float64 {
	return d.peak * math.Exp(-now.Sub(d.peakAt).Seconds()/genericVMPoolDecay.Seconds())
}

// target returns how many VMs the pool should hold, idle or restoring.
func (d *vmDemand) target(now time.Time, maxSize int) int {
	return min(int(math.Floor(d.decayedPeak(now)))+1, maxSize)
}

type genericVMPool struct {
	mu        sync.Mutex
	idle      []idleVM // oldest first
	restoring int
	failures  int       // consecutive failed restores
	retryAt   time.Time // no restores start before this, after a failure
	gen       int       // incremented when the generic snapshot is rebuilt
	demand    vmDemand
	wake      chan struct{}
}

type idleVM struct {
	vm         *FirecrackerContainer
	restoredAt time.Time
}

func (v idleVM) expired(now time.Time) bool {
	return v.vm.vmCtx.Err() != nil || now.Sub(v.restoredAt) >= *genericVMPoolIdleTTL
}

// take removes the newest unexpired idle VM from the pool, or returns nil if
// there is none. resize removes expired VMs.
func (p *genericVMPool) take() *FirecrackerContainer {
	p.mu.Lock()
	// Read the time under the lock, so takes are recorded in order.
	now := time.Now()
	p.demand.take(now)
	var v *FirecrackerContainer
	for i, idle := range slices.Backward(p.idle) {
		if !idle.expired(now) {
			v = idle.vm
			p.idle = slices.Delete(p.idle, i, i+1)
			break
		}
	}
	p.mu.Unlock()
	p.signal()
	return v
}

// drain removes the idle VMs and discards restores in progress, after the
// generic snapshot is rebuilt.
func (p *genericVMPool) drain() {
	p.mu.Lock()
	p.gen++
	p.failures = 0
	p.retryAt = time.Time{}
	idle := p.idle
	p.idle = nil
	p.mu.Unlock()
	removePooledVMs(idle)
	p.signal()
}

func recordGenericVMPoolTake(hit bool) {
	result := metrics.MissStatusLabel
	if hit {
		result = metrics.HitStatusLabel
	}
	metrics.FirecrackerGenericVMPoolTakes.With(prometheus.Labels{metrics.CacheHitMissStatus: result}).Inc()
}

func (p *genericVMPool) signal() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// resize restores or removes VMs to match the pool's target size, until ctx is
// done.
func (p *genericVMPool) resize(ctx context.Context, env environment.Env, experiments []string, opts ContainerOpts) {
	for ctx.Err() == nil {
		p.mu.Lock()
		now := time.Now()
		var extra []idleVM
		p.idle = slices.DeleteFunc(p.idle, func(v idleVM) bool {
			if v.expired(now) {
				extra = append(extra, v)
				return true
			}
			return false
		})
		target := p.demand.target(now, *genericVMPoolMaxSize)
		n := min(max(len(p.idle)+p.restoring-target, 0), len(p.idle))
		extra = append(extra, p.idle[:n]...)
		p.idle = slices.Clone(p.idle[n:])
		need := 0
		if !now.Before(p.retryAt) {
			need = max(target-len(p.idle)-p.restoring, 0)
		}
		p.restoring += need
		p.mu.Unlock()
		removePooledVMs(extra)
		for range need {
			go p.restore(ctx, env, experiments, opts)
		}
		select {
		case <-ctx.Done():
			return
		case <-p.wake:
		case <-time.After(time.Second):
		}
	}
}

func (p *genericVMPool) restore(ctx context.Context, env environment.Env, experiments []string, opts ContainerOpts) {
	start := time.Now()
	p.mu.Lock()
	gen := p.gen
	p.mu.Unlock()
	v, err := func() (*FirecrackerContainer, error) {
		select {
		case genericVMRestoreSlots() <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		defer func() { <-genericVMRestoreSlots() }()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return newPooledGenericVM(ctx, env, experiments, opts)
	}()
	if err != nil && ctx.Err() == nil && !status.IsNotFoundError(err) {
		log.CtxWarningf(ctx, "Failed to restore pooled generic VM: %s", err)
	}
	// After ctx is done, the shutdown loop removes idle VMs.
	p.mu.Lock()
	if v != nil && gen != p.gen {
		// Restored from the snapshot that was rebuilt. Remove it before
		// decrementing restoring, so stop waits for it.
		p.mu.Unlock()
		v.Remove(context.Background())
		v = nil
		p.mu.Lock()
	}
	p.restoring--
	if err != nil && gen == p.gen {
		p.failures++
		p.retryAt = time.Now().Add(min(time.Second<<min(p.failures-1, 6), time.Minute))
	} else if v != nil {
		p.failures = 0
		p.retryAt = time.Time{}
		p.idle = append(p.idle, idleVM{vm: v, restoredAt: time.Now()})
		p.demand.restored(time.Since(start))
		metrics.FirecrackerGenericVMPoolRestoreDurationUsec.Observe(float64(time.Since(start).Microseconds()))
	}
	p.mu.Unlock()
	p.signal()
}

func removePooledVMs(vms []idleVM) {
	for _, v := range vms {
		v.vm.Remove(context.Background())
	}
}

// StartGenericVMPool keeps VMs restored from the generic snapshot for
// experiments and opts until ctx is done or stop is called, sized by recent
// demand up to executor.firecracker_generic_vm_pool_max_size. stop returns
// after the pooled VMs are removed.
func StartGenericVMPool(ctx context.Context, env environment.Env, experiments []string, opts ContainerOpts) (stop func()) {
	if *genericVMPoolMaxSize <= 0 {
		return func() {}
	}
	opts.GenericSnapshot = true
	// NewContainer computes the snapshot key without starting a VM.
	v, err := NewContainer(ctx, env, &repb.ExecutionTask{Experiments: experiments}, opts)
	if err != nil {
		log.CtxWarningf(ctx, "Failed to start generic VM pool: %s", err)
		return func() {}
	}
	hash := v.snapshotKeySet.GetWriteKey().GetConfigurationHash()
	v.Remove(ctx)
	p := &genericVMPool{
		demand: vmDemand{restore: 100 * time.Millisecond},
		wake:   make(chan struct{}, 1),
	}
	if existing, loaded := genericVMPools.LoadOrStore(hash, p); loaded {
		existing.(*genericVMPool).drain()
		return func() {}
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.resize(ctx, env, experiments, opts)
		genericVMPools.CompareAndDelete(hash, p)
		for {
			p.mu.Lock()
			idle, restoring := p.idle, p.restoring
			p.idle = nil
			p.mu.Unlock()
			removePooledVMs(idle)
			if restoring == 0 {
				return
			}
			<-p.wake
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

// newPooledGenericVM restores a VM from the generic snapshot for experiments
// and opts, and waits until vmexec is ready.
func newPooledGenericVM(ctx context.Context, env environment.Env, experiments []string, opts ContainerOpts) (*FirecrackerContainer, error) {
	v, err := NewContainer(ctx, env, &repb.ExecutionTask{Experiments: experiments}, opts)
	if err != nil {
		return nil, err
	}
	if !v.hasGenericSnapshot() {
		v.Remove(context.WithoutCancel(ctx))
		return nil, status.NotFoundError("generic snapshot not built")
	}
	if err := v.restoreGenericSnapshot(ctx); err != nil {
		v.Remove(context.WithoutCancel(ctx))
		return nil, err
	}
	if _, err := v.vmExecConn(ctx); err != nil {
		v.Remove(context.WithoutCancel(ctx))
		return nil, err
	}
	// Link every chunk, so the VM survives cache eviction while pooled.
	start := time.Now()
	for _, s := range []*copy_on_write.COWStore{v.memoryStore, v.rootStore, v.scratchStore} {
		if s == nil {
			continue
		}
		if err := s.FetchAll(); err != nil {
			v.Remove(context.WithoutCancel(ctx))
			return nil, status.WrapError(err, "fetch snapshot chunks")
		}
	}
	log.CtxDebugf(ctx, "Fetched pooled VM snapshot chunks in %s", time.Since(start))
	// Idle VMs use no CPU, so don't count them as load. Adoption leases CPUs on
	// the same NUMA node.
	v.releaseCPUs()
	v.releaseCPUs = nil
	return v, nil
}

// adoptPooledVM takes over a pooled VM restored from c's generic snapshot, if
// one is available, and reports whether it did. The VM's chroot takes the
// container image pulled into c's chroot.
func (c *FirecrackerContainer) adoptPooledVM(ctx context.Context) (bool, error) {
	p, ok := genericVMPools.Load(c.snapshotKeySet.GetWriteKey().GetConfigurationHash())
	if !ok {
		return false, nil
	}
	adopted := false
	defer func() { recordGenericVMPoolTake(adopted) }()
	v := p.(*genericVMPool).take()
	if v == nil {
		return false, nil
	}
	if err := os.Rename(filepath.Join(c.getChroot(), containerFSName), filepath.Join(v.getChroot(), containerFSName)); err != nil && !os.IsNotExist(err) {
		log.CtxWarningf(ctx, "Failed to move container image into pooled VM chroot: %s", err)
		v.Remove(context.Background())
		return false, nil
	}
	if err := os.RemoveAll(filepath.Dir(c.getChroot())); err != nil {
		log.CtxWarningf(ctx, "Failed to remove chroot: %s", err)
	}
	c.id, c.snapshotID, c.vmIdx, c.rmOnce, c.rmErr = v.id, v.snapshotID, v.vmIdx, v.rmOnce, nil
	c.vmLog, c.network, c.machine, c.snapshot = v.vmLog, v.network, v.machine, v.snapshot
	// New image I/O needs task credentials, but must retain the VM's lifetime.
	vmCtx, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	stop := context.AfterFunc(v.vmCtx, func() { cancel(context.Cause(v.vmCtx)) })
	c.vmCtx = vmCtx
	c.cancelVmCtx = func(cause error) {
		v.cancelVmCtx(cause)
		cancel(context.Cause(v.vmCtx))
		stop()
	}
	c.uffdHandler, c.memoryStore = v.uffdHandler, v.memoryStore
	c.rootStore, c.vbd, c.scratchStore = v.rootStore, v.vbd, v.scratchStore
	// The task didn't dial vmexec, so it reports no dial stats.
	c.vmExec.conn, c.vmExec.ready = v.vmExec.conn, v.vmExec.ready
	c.vmConfig.GuestKernelVersion = v.vmConfig.GuestKernelVersion
	c.postCompletionStats = nil
	c.network.(*usernet.Network).SetExternalNetworking(externalNetworkingEnabled(c.vmConfig.NetworkMode))
	// Keep the restored VM's NUMA node, so its memory isn't migrated.
	numaNode, cpus, release := c.env.GetCPULeaser().Acquire(c.vmConfig.NumCpus*1000, uuid.New(), cpuset.WithNoOverhead(), cpuset.WithNumaNode(int(v.cgroupSettings.GetNumaNode())))
	c.releaseCPUs = release
	c.cgroupSettings.CpusetCpus = toInt32s(cpus)
	c.cgroupSettings.NumaNode = new(int32(numaNode))
	if !*debugDisableCgroup {
		if err := os.MkdirAll(c.cgroupPath(), 0755); err != nil {
			log.CtxWarningf(ctx, "Failed to create cgroup for pooled VM: %s", err)
			return false, c.resetFailedRestore(ctx)
		}
		settings := c.cgroupSettings.CloneVT()
		settings.NumaNode = nil
		if err := cgroup.Setup(ctx, c.cgroupPath(), settings, c.blockDevice); err != nil {
			log.CtxWarningf(ctx, "Failed to set up cgroup for pooled VM: %s", err)
			return false, c.resetFailedRestore(ctx)
		}
		c.liveCgroupPath.Store(new(c.cgroupPath()))
	}
	c.createFromSnapshot = true
	adopted = true
	return true, nil
}

func (c *FirecrackerContainer) hasGenericSnapshot() bool {
	_, ok := genericSnapshots.Load(c.snapshotKeySet.GetWriteKey().GetConfigurationHash())
	return ok
}

// resetFailedRestore removes the VM from a failed restore and moves the
// pulled image into a new chroot, so the next VM gets a fresh ID.
func (c *FirecrackerContainer) resetFailedRestore(ctx context.Context) error {
	image := filepath.Join(c.getChroot(), containerFSName)
	savedImage := filepath.Join(c.jailerRoot, c.id+"-"+containerFSName)
	if err := os.Rename(image, savedImage); err != nil && !os.IsNotExist(err) {
		return status.UnavailableErrorf("save container image: %s", err)
	}
	if err := c.remove(ctx); err != nil {
		log.CtxWarningf(ctx, "Failed to clean up generic snapshot restore: %s", err)
	}
	c.snapshot = nil
	if err := c.newID(ctx); err != nil {
		return err
	}
	if err := os.MkdirAll(c.getChroot(), 0755); err != nil {
		return status.UnavailableErrorf("create chroot dir: %s", err)
	}
	if err := os.Rename(savedImage, filepath.Join(c.getChroot(), containerFSName)); err != nil && !os.IsNotExist(err) {
		return status.UnavailableErrorf("restore container image: %s", err)
	}
	return nil
}

func (c *FirecrackerContainer) restoreGenericSnapshot(ctx context.Context) error {
	opts := &snaploader.GetSnapshotOptions{ReadPolicy: platform.ReadLocalSnapshotOnly}
	snap, err := c.loader.GetSnapshot(c.genericSnapshotCtx(ctx), c.snapshotKeySet, opts)
	if err != nil {
		return err
	}
	c.postCompletionStats = nil
	return c.loadSnapshot(ctx, snap)
}

// genericSnapshotCtx scopes storage for generic snapshots to the executor,
// since they are captured before any group data enters the VM.
func (c *FirecrackerContainer) genericSnapshotCtx(ctx context.Context) context.Context {
	if !c.genericSnapshot {
		return ctx
	}
	return snaploader.WithGenericSnapshotNamespace(ctx, c.env)
}

func (c *FirecrackerContainer) attachContainerRoot(ctx context.Context) error {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()
	containerFSPath := filepath.Join(c.getChroot(), containerFSName)
	if exists, err := disk.FileExists(ctx, containerFSPath); err != nil {
		return status.UnavailableErrorf("check containerfs exists: %s", err)
	} else if !exists && c.cachedContainerfs(ctx) == nil {
		if err := ociconv.LinkCachedImage(ctx, c.env.GetFileCache(), c.executorConfig.CacheRoot, c.containerImage, c.imageFormat(), containerFSPath); err != nil {
			return status.UnavailableErrorf("link cached image: %s", err)
		}
	}
	if err := c.initRootfsStore(ctx); err != nil {
		return status.WrapError(err, "create root image")
	}
	if err := c.setupVBDMounts(ctx); err != nil {
		return status.WrapError(err, "failed to init VBD mounts")
	}
	if err := c.machine.UpdateGuestDrive(ctx, rootDriveID, c.rootDriveVBDPath()); err != nil {
		return status.UnavailableErrorf("update guest drive: %s", err)
	}
	rootSizeBytes, err := c.rootStore.SizeBytes()
	if err != nil {
		return status.WrapError(err, "get container root size")
	}
	conn, err := c.vmExecConn(ctx)
	if err != nil {
		return err
	}
	entropy := make([]byte, 64)
	if _, err := crand.Read(entropy); err != nil {
		return err
	}
	timeout := mountTimeout
	if c.vmConfig.InitDockerd {
		timeout += dockerdInitTimeout
	}
	mountCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var dockerd *vmxpb.Dockerd
	if c.vmConfig.InitDockerd {
		dockerDaemonConfig, err := getDockerDaemonConfig()
		if err != nil {
			return status.UnavailableErrorf("get Docker daemon config: %s", err)
		}
		dockerd = &vmxpb.Dockerd{
			DaemonJson: dockerDaemonConfig,
			EnableTcp:  c.vmConfig.EnableDockerdTcp,
		}
	}
	rsp, err := vmxpb.NewExecClient(conn).Initialize(mountCtx, &vmxpb.InitializeRequest{
		Entropy:                  entropy,
		MountContainerRoot:       true,
		ContainerRootSizeBytes:   rootSizeBytes,
		OverlayContainerRoot:     c.erofsRoot(),
		MemoryLimitBytes:         c.guestMemoryLimitBytes,
		ClearArpCache:            true,
		UnixTimestampNanoseconds: time.Now().UnixNano(),
		Dockerd:                  dockerd,
	})
	if err != nil {
		if status.IsDeadlineExceededError(err) && ctx.Err() == nil {
			if strings.Contains(err.Error(), "docker") {
				return status.UnavailableErrorf("init dockerd: %s", err)
			}
			return status.UnavailableErrorf("mount container root: %s", err)
		}
		return err
	}
	if !rsp.GetContainerRootMounted() {
		return status.FailedPreconditionError("guest did not mount the container root")
	}
	return nil
}

func withMetadata(metadata any) fcclient.Opt {
	return func(m *fcclient.Machine) {
		// Set metadata during init, before the VM instance is created,
		// since goinit expects metadata to be available on startup.
		m.Handlers.FcInit = m.Handlers.FcInit.AppendAfter(fcclient.ConfigMmdsHandlerName, fcclient.NewSetMetadataHandler(metadata))
	}
}

func (c *FirecrackerContainer) create(ctx context.Context) error {
	c.currentTaskInitTime = time.Now()
	c.rmOnce = &sync.Once{}
	c.rmErr = nil

	c.vmConfig.GuestKernelVersion = c.defaultGuestKernelVersion()

	vmCtx, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	c.vmCtx = vmCtx
	c.cancelVmCtx = cancel

	if err := os.MkdirAll(c.getChroot(), 0755); err != nil {
		return status.InternalErrorf("failed to create chroot dir: %s", err)
	}
	log.CtxInfof(ctx, "Created chroot dir %q", c.getChroot())

	containerFSPath := filepath.Join(c.getChroot(), containerFSName)
	var rootFSPath string
	scratchFSPath := filepath.Join(c.getChroot(), scratchFSName)
	workspacePlaceholderPath := filepath.Join(c.getChroot(), emptyFileName)

	// Hardlink the ext4 image to the chroot at containerFSPath, if we haven't
	// already. Normally it will only exist if we got a cache miss and had to
	// call PullImage; otherwise we expect to find it in cache.
	//
	// If the chunked containerfs is already cached then the image was never
	// pulled or converted, and the VM reads the rootfs chunks over VBD instead,
	// so there is no EXT4 image to link.
	if !c.genericSnapshot && c.cachedContainerfs(ctx) == nil {
		if exists, err := disk.FileExists(ctx, containerFSPath); err != nil {
			return status.UnavailableErrorf("check containerfs exists: %s", err)
		} else if !exists {
			err := ociconv.LinkCachedImage(ctx, c.env.GetFileCache(), c.executorConfig.CacheRoot, c.containerImage, c.imageFormat(), containerFSPath)
			if err != nil {
				return status.UnavailableErrorf("link cached image: %s", err)
			}
		}
	}

	if c.genericSnapshot {
		rootFSPath = workspacePlaceholderPath
		if c.erofsRoot() {
			if err := c.initErofsScratchDisk(ctx); err != nil {
				return status.WrapError(err, "create scratch disk")
			}
			scratchFSPath = filepath.Join(c.getChroot(), fusePath(scratchFSName))
		}
	} else {
		rootFSPath = filepath.Join(c.getChroot(), c.rootDriveVBDPath())
		if err := c.initRootfsStore(ctx); err != nil {
			return status.WrapError(err, "create root image")
		}
	}

	// Create the workspace drive placeholder contents.
	if err := os.WriteFile(workspacePlaceholderPath, nil, 0644); err != nil {
		return status.UnavailableErrorf("write workspace placeholder file: %s", err)
	}

	if err := c.setupCgroup(ctx); err != nil {
		return status.UnavailableErrorf("setup cgroup: %s", err)
	}

	if err := c.setupNetworking(ctx); err != nil {
		return err
	}

	fcCfg, err := c.getConfig(ctx, rootFSPath, scratchFSPath, workspacePlaceholderPath)
	if err != nil {
		return err
	}

	if err := c.setupVFSServer(ctx); err != nil {
		return err
	}
	if err := c.setupVMExecReadySignal(ctx); err != nil {
		return err
	}

	if err := c.setupVBDMounts(ctx); err != nil {
		return status.WrapError(err, "failed to init VBD mounts")
	}

	machineOpts := []fcclient.Opt{
		fcclient.WithLogger(getLogrusLogger()),
	}

	// The /init script unconditionally checks for this key if networking is
	// enabled and will fail if it isn't set, so make sure to always set it,
	// even if it's empty.
	metadata := map[string]string{}
	if networkingEnabled(c.vmConfig.NetworkMode) {
		metadata["dns_overrides"] = c.marshalledDNSOverrides
	}
	// Pass the host's resolv.conf to the VM so it can use the same DNS
	// configuration. goinit will fall back to default nameservers if unavailable.
	metadata["resolv_conf"] = c.hostResolvConf

	if c.vmConfig.InitDockerd && !c.genericSnapshot {
		dockerDaemonConfig, err := getDockerDaemonConfig()
		if err != nil {
			return status.UnavailableErrorf("get Docker daemon config: %s", err)
		}
		metadata["dockerd_daemon_json"] = string(dockerDaemonConfig)
	}
	if len(metadata) > 0 {
		machineOpts = append(machineOpts, withMetadata(metadata))
	}
	if c.isBalloonEnabled() {
		balloon := fcclient.NewCreateBalloonHandler(1, true, 1)
		machineOpts = append(machineOpts,
			func(m *fcclient.Machine) {
				m.Handlers.FcInit = m.Handlers.FcInit.AppendAfter(fcclient.CreateMachineHandlerName, balloon)
			})
	}

	m, err := newMachine(vmCtx, *fcCfg, machineOpts...)
	if err != nil {
		return status.UnavailableErrorf("create machine: %s", err)
	}
	log.CtxDebugf(ctx, "Command: %v", reflect.Indirect(reflect.Indirect(reflect.ValueOf(m)).FieldByName("cmd")).FieldByName("Args"))

	err = (func() error {
		_, span := tracing.StartSpan(ctx)
		defer span.End()
		span.SetName("StartMachine")
		return m.Start(vmCtx)
	})()
	if err != nil {
		return status.UnavailableErrorf("start machine: %s. vmlog: %s", err, c.vmLog.Tail())
	}
	c.machine = m
	return nil
}

func getDockerDaemonConfig() ([]byte, error) {
	config := map[string][]string{}
	if len(*firecrackerVMDockerMirrors) > 0 {
		config["registry-mirrors"] = *firecrackerVMDockerMirrors
	}
	if len(*firecrackerVMDockerInsecureRegistries) > 0 {
		config["insecure-registries"] = *firecrackerVMDockerInsecureRegistries
	}
	configJSON, err := json.MarshalIndent(config, "", "  ")
	if err != nil {
		return nil, err
	}
	return configJSON, nil
}

func (c *FirecrackerContainer) sendExecRequestToGuest(ctx context.Context, conn *grpc.ClientConn, cmd *repb.Command, workDir string, stdio *interfaces.Stdio) (_ *interfaces.CommandResult, healthy bool) {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	execDone := make(chan struct{})
	defer close(execDone)
	go func() {
		t := time.NewTimer(1 * time.Hour)
		defer t.Stop()
		select {
		case <-execDone:
			return
		case <-t.C:
			log.CtxWarningf(ctx, "execution possibly stuck. vm log:\n%s", string(c.vmLog.Tail()))
			return
		}
	}()

	client := vmxpb.NewExecClient(conn)
	health := hlpb.NewHealthClient(conn)

	resultCh := make(chan *interfaces.CommandResult, 1)
	healthCheckErrCh := make(chan error, 1)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		log.CtxDebug(ctx, "Starting Execute stream.")
		statsListener := func(stats *repb.UsageStats) {
			c.updateLatestGuestStats(stats)
		}
		res := vmexec_client.Execute(ctx, client, cmd, workDir, c.user, statsListener, stdio)
		resultCh <- res
	}()
	// While we're executing the task in the VM, also track cgroup stats on the
	// host. Some stats such as disk capacity are better tracked in the guest;
	// other stats such as CPU pressure stalling are better tracked on the
	// host.
	hostCgroupStats := &container.UsageStats{}
	cancelCgroupPoll := hostCgroupStats.TrackExecution(ctx, func(ctx context.Context) (*repb.UsageStats, error) {
		return cgroup.Stats(ctx, c.cgroupPath(), nil /*=blockDevice*/)
	})

	go func() {
		for {
			select {
			case <-time.After(*healthCheckInterval):
			case <-ctx.Done():
				// Task completed; stop health checking.
				return
			}
			checkCtx, cancel := context.WithTimeout(ctx, *healthCheckTimeout)
			_, err := health.Check(checkCtx, &hlpb.HealthCheckRequest{Service: "vmexec"})
			cancel()
			if err != nil {
				// If the parent context was canceled, don't report it as a health check failure
				// so that the underlying error is surfaced instead.
				if ctx.Err() != nil {
					return
				}
				healthCheckErrCh <- err
				return
			}
		}
	}()
	select {
	case res := <-resultCh:
		cancelCgroupPoll()
		res.UsageStats = combineHostAndGuestStats(hostCgroupStats.TaskStats(), res.UsageStats)
		c.fillNetStats(ctx, res.UsageStats)
		if c.createFromSnapshot && res.VMMetrics != nil {
			// The guest reports boot timings for the original boot, so they're
			// not meaningful when starting from a snapshot.
			res.VMMetrics.DockerdWaitDurationUsec = 0
			res.VMMetrics.VmDnsWaitDurationUsec = 0
			res.VMMetrics.VmExecInitDurationUsec = 0
		}
		return res, true
	case err := <-healthCheckErrCh:
		cancelCgroupPoll()

		errMsg := "VM health check failed (possibly crashed?)"
		usage := combineHostAndGuestStats(hostCgroupStats.TaskStats(), c.getLatestGuestStats())

		// If the guest used more than 95% of the memory, add a more detailed error message.
		usedMemoryBytes := usage.GetPeakMemoryBytes()
		totalMemoryBytes := c.VMConfig().GetMemSizeMb() * 1024 * 1024
		if totalMemoryBytes > 0 && usedMemoryBytes >= int64(float64(totalMemoryBytes)*0.95) {
			errMsg = fmt.Sprintf("VM health check failed after guest used %d/%d B memory (%.0f%%); likely out of memory", usedMemoryBytes, totalMemoryBytes, 100*float64(usedMemoryBytes)/float64(totalMemoryBytes))
		}

		res := commandutil.ErrorResult(status.UnavailableErrorf("%s: %s", errMsg, err))
		res.UsageStats = usage
		c.fillNetStats(ctx, res.UsageStats)
		return res, false
	}
}

func (c *FirecrackerContainer) fillNetStats(ctx context.Context, usageStats *repb.UsageStats) {
	if c.network == nil {
		return
	}
	netStats, err := c.network.Stats(ctx)
	if err != nil {
		log.CtxWarningf(ctx, "Failed to get network stats: %s", err)
		return
	}
	usageStats.NetworkStats = netStats
}

func (c *FirecrackerContainer) updateLatestGuestStats(stats *repb.UsageStats) {
	c.latestGuestStatsMu.Lock()
	defer c.latestGuestStatsMu.Unlock()
	if stats == nil {
		c.latestGuestStats = nil
		return
	}
	c.latestGuestStats = stats.CloneVT()
}

func (c *FirecrackerContainer) getLatestGuestStats() *repb.UsageStats {
	c.latestGuestStatsMu.Lock()
	defer c.latestGuestStatsMu.Unlock()
	if c.latestGuestStats == nil {
		return &repb.UsageStats{}
	}
	return c.latestGuestStats.CloneVT()
}

func (c *FirecrackerContainer) vmExecConn(ctx context.Context) (*grpc.ClientConn, error) {
	if c.vmExec.conn == nil && c.vmExec.err == nil {
		c.vmExec.conn, c.vmExec.err = c.dialVMExecServer(ctx)
	}
	return c.vmExec.conn, c.vmExec.err
}

func (c *FirecrackerContainer) closeVMExecConn(ctx context.Context) {
	if c.vmExec.conn != nil {
		if err := c.vmExec.conn.Close(); err != nil {
			log.CtxErrorf(ctx, "Failed to close vm exec connection: %s", err)
		}
	}
	c.vmExec.conn, c.vmExec.err = nil, nil
}

func (c *FirecrackerContainer) dialVMExecServer(ctx context.Context) (*grpc.ClientConn, error) {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	start := time.Now()
	defer func() {
		c.vmExec.dialDuration = time.Since(start)
		metrics.FirecrackerExecDialDurationUsec.With(prometheus.Labels{
			metrics.CreatedFromSnapshot: strconv.FormatBool(c.createFromSnapshot),
		}).Observe(float64(c.vmExec.dialDuration.Microseconds()))
	}()

	ctx, cancel := context.WithTimeout(ctx, vSocketDialTimeout)
	defer cancel()
	c.vmExec.readySignalReceived = false
	if *useVMExecReadySignal && c.vmExec.ready != nil {
		timer := time.NewTimer(vmExecReadySignalFallbackTimeout)
		select {
		case <-c.vmExec.ready:
			c.vmExec.readySignalReceived = true
			if !timer.Stop() {
				<-timer.C
			}
		case <-timer.C:
			log.CtxWarningf(ctx, "Timed out waiting for guest vmexec readiness signal; falling back to polling")
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return nil, ctx.Err()
		}
	}

	vsockPath := filepath.Join(c.getChroot(), firecrackerVSockPath)
	transportDialStart := time.Now()
	conn, attempts, err := vsock.SimpleGRPCDialWithAttempts(ctx, vsockPath, vsock.VMExecPort)
	c.vmExec.transportDialDuration = time.Since(transportDialStart)
	c.vmExec.dialAttempts = attempts
	if err != nil {
		tail := string(c.vmLog.Tail())
		if err := context.Cause(ctx); err != nil {
			// If the context was cancelled for any reason (timed out or VM
			// crashed), check the VM logs which might have more relevant crash
			// info, otherwise return the context error.
			if err := parseFatalInitError(tail); err != nil {
				return nil, err
			}
			// Intentionally not returning DeadlineExceededError here since it
			// is not a Bazel-retryable error, but this particular timeout
			// should be retryable.
			return nil, status.UnavailableErrorf("failed to connect to VM: %s. vmlog: %s", err, tail)
		}
		return nil, status.UnavailableErrorf("failed to connect to VM: %s. vmlog: %s", err, tail)
	}
	return conn, nil
}

func (c *FirecrackerContainer) SendPrepareFileSystemRequestToGuest(ctx context.Context, req *vmfspb.PrepareRequest) (*vmfspb.PrepareResponse, error) {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	if c.vfsServer == nil || c.vfsLayout == nil {
		return nil, status.FailedPreconditionError("Firecracker VFS server is not configured")
	}
	if _, err := c.vfsServer.Prepare(ctx, c.vfsLayout, c.vfsLayout.InputFetcher); err != nil {
		return nil, status.WrapError(err, "prepare host VFS server")
	}

	dialCtx, cancel := context.WithTimeout(ctx, vSocketDialTimeout)
	defer cancel()
	vsockPath := filepath.Join(c.getChroot(), firecrackerVSockPath)
	conn, err := vsock.SimpleGRPCDial(dialCtx, vsockPath, vsock.VMVFSPort)
	if err != nil {
		if cause := context.Cause(ctx); cause != nil {
			return nil, cause
		}
		return nil, status.WrapError(err, "dial guest VFS server")
	}
	defer conn.Close()

	client := vmfspb.NewFileSystemClient(conn)
	rsp, err := client.Prepare(ctx, req)
	if err != nil {
		return nil, status.WrapError(err, "prepare guest VFS")
	}
	return rsp, nil
}

// monitorVMContext returns a context that is cancelled if the VM exits. The
// returned cancel func should be called after any VM requests are completed, to
// clean up the goroutine that monitors the VM context. Otherwise, the goroutine
// will stay running until the VM exits, which may not be desirable in some
// situations.
func (c *FirecrackerContainer) monitorVMContext(ctx context.Context) (context.Context, context.CancelFunc) {
	vmCtx := c.vmCtx
	ctx, cancel := context.WithCancelCause(ctx)
	go func() {
		select {
		case <-ctx.Done():
		case <-vmCtx.Done():
			cancel(context.Cause(vmCtx))
		}
	}()
	return ctx, func() { cancel(nil) }
}

// Exec runs a command inside a container, with the same working dir set when
// creating the container.
// If stdin is non-nil, the contents of stdin reader will be piped to the stdin of
// the executed process.
// If stdout is non-nil, the stdout of the executed process will be written to the
// stdout writer.
func (c *FirecrackerContainer) Exec(ctx context.Context, cmd *repb.Command, stdio *interfaces.Stdio) *interfaces.CommandResult {
	log.CtxInfof(ctx, "Executing command.")

	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	start := time.Now()

	// Ensure that ctx gets cancelled if the VM crashes.
	ctx, cancel := c.monitorVMContext(ctx)
	defer cancel()

	stage := "init"
	result := &interfaces.CommandResult{ExitCode: commandutil.NoExitCode, DoNotRecycle: c.genericSnapshot && !c.liveRecycle}
	if c.vfsLayout != nil {
		// Recycling is not supported for firecracker + fuse yet.
		result.DoNotRecycle = true
	}
	defer func() {
		ctx, cancel = background.ExtendContextForFinalization(ctx, finalizationTimeout)
		defer cancel()
		if result.VMMetrics == nil {
			result.VMMetrics = &espb.VMMetrics{}
		}
		result.VMMetrics.VmExecDialDurationUsec = c.vmExec.dialDuration.Microseconds()
		result.VMMetrics.VmExecTransportDialDurationUsec = c.vmExec.transportDialDuration.Microseconds()
		result.VMMetrics.VmExecDialAttempts = c.vmExec.dialAttempts
		result.VMMetrics.VmExecReadySignalReceived = c.vmExec.readySignalReceived
		result.VMMetrics.GuestKernelImageHash = c.vmConfig.GetGuestKernelVersion()

		// If a VFS (FUSE) or lazy input download failed, always return that as
		// the command error so that the task can be retried (even if the task
		// ignored the FS error and succeeded, it may have produced an incorrect
		// result).
		if c.vfsLayout != nil && c.vfsServer != nil {
			if err := c.vfsServer.TaskError(); err != nil {
				result.Error = err
				result.ExitCode = commandutil.NoExitCode
			}
		}
		if c.lazyInputOpener != nil {
			result.VfsStats = &repb.VfsStats{}
			c.lazyInputOpener.UpdateIOStats(result.VfsStats)
			if err := c.lazyInputOpener.TaskError(); err != nil {
				result.Error = err
				result.ExitCode = commandutil.NoExitCode
			}

			// Report which inputs the guest read. The host reads ahead in the
			// image when the guest reads a file sequentially, so this can also
			// include files right after that one in the image.
			result.AccessedPaths = c.lazyInputOpener.AccessedPaths()
		}

		// Attach VM metadata to the result
		result.VMMetadata = c.getVMMetadata()
		// Include whether the snapshot will be saved, so it can be displayed in the UI.
		result.VMMetadata.SavedLocalSnapshot = c.shouldSaveLocalSnapshot(ctx)
		result.VMMetadata.SavedRemoteSnapshot = c.shouldSaveRemoteSnapshot(ctx)

		logTail := c.vmLog.Tail()
		if *uploadVMLogsOnSuccess || result.Error != nil || result.ExitCode != 0 {
			if result.AuxiliaryLogs == nil {
				result.AuxiliaryLogs = map[string][]byte{}
			}
			result.AuxiliaryLogs[vmLogTailFileName] = logTail
		}

		execDuration := time.Since(start)
		log.CtxDebugf(ctx, "Exec took %s", execDuration)

		timeSinceContainerInit := time.Since(c.currentTaskInitTime)
		c.observeStageDuration("task_lifecycle", timeSinceContainerInit)
		c.observeStageDuration("exec", execDuration)
		c.emitCOWAndUFFDMetrics(stage) // Emit metrics for the current stage, even if it failed.
		c.emitFirecrackerErrorMetric(result, string(logTail))
	}()

	if c.vfsLayout == nil {
		if err := c.createAndAttachWorkspace(ctx); err != nil {
			result.Error = status.WrapError(err, "failed to sync workspace")
			return result
		}
	} else {
		req := &vmfspb.PrepareRequest{}
		_, err := c.SendPrepareFileSystemRequestToGuest(ctx, req)
		if err != nil {
			result.Error = err
			return result
		}
	}
	// For generic snapshots, attachContainerRoot already reset guest state.
	if c.createFromSnapshot && !c.genericSnapshot {
		err := c.resetGuestState(ctx)
		if err != nil {
			result.Error = status.WrapError(err, "Failed to initialize firecracker VM exec client")
			return result
		}
	}

	guestWorkspaceMountDir := c.workspaceMountDir()

	defer func() {
		// Once the execution is complete, look for certain interesting errors
		// in the VM logs and log them as warnings.
		logTail := string(c.vmLog.Tail())
		// Logs end with "\r\n"; convert these to universal line endings.
		logTail = strings.ReplaceAll(logTail, "\r\n", "\n")

		oomErr := c.parseOOMError(logTail)
		if result.Error != nil {
			if !status.IsDeadlineExceededError(result.Error) && !status.IsCanceledError(result.Error) {
				log.CtxWarningf(ctx, "Execution error occurred: %s. VM logs: %s", result.Error, string(c.vmLog.Tail()))
			}
		} else if oomErr != nil {
			log.CtxWarningf(ctx, "OOM error occurred during task execution: %s", oomErr)
		}
		if c.hasTaskOOM(logTail) && c.retryOnGuestOOM && result.ExitCode != 0 &&
			!status.IsDeadlineExceededError(result.Error) && !status.IsCanceledError(result.Error) && !oom.IsError(result.Error) {
			limitBytes := c.guestMemoryLimitBytes
			if limitBytes == 0 {
				limitBytes = c.vmConfig.GetMemSizeMb() * mib
			}
			estimatedMemoryBytes := c.estimatedMemoryBytes
			if estimatedMemoryBytes == 0 {
				estimatedMemoryBytes = limitBytes
			}
			// Guest OOM confirms the task exceeded its enforced limit even if
			// stats polling missed the spike or MemTotal is below the estimate.
			floorBytes := max(estimatedMemoryBytes, limitBytes)
			observedMemoryBytes := result.UsageStats.GetPeakMemoryBytes()
			if floorBytes > 0 && observedMemoryBytes <= floorBytes {
				observedMemoryBytes = floorBytes + 1
			}
			result.Error = oom.Error(oom.Details{
				EstimatedMemoryBytes: estimatedMemoryBytes,
				ObservedMemoryBytes:  observedMemoryBytes,
			})
			result.ExitCode = commandutil.NoExitCode
			result.DoNotRecycle = true
		}
		if err := c.parseSegFault(logTail, result); err != nil {
			log.CtxWarningf(ctx, "Segfault occurred during task execution (recycled=%v) : %s", c.recycled, err)
		}
		// Slow hrtimer interrupts can happen during periods of high contention
		// and may help explain action failures - surface these in the executor
		// logs.
		if warning := slowInterruptWarningPattern.FindString(logTail); warning != "" {
			log.CtxWarningf(ctx, "Slow interrupt warning reported in kernel logs: %q", warning)
		}
	}()

	conn, err := c.vmExecConn(ctx)
	if err != nil {
		result.Error = status.InternalErrorf("Firecracker exec failed: failed to dial VM exec port: %s", err)
		return result
	}
	// Emit metrics to track time spent preparing VM to execute a command
	c.emitCOWAndUFFDMetrics(stage)

	// Deflate the balloon so the execution has access to full memory.
	//
	// Updating the balloon must happen after the balloon has been activated
	// during VM boot. Wait for the VM exec server to start above, which happens
	// after boot.
	if c.isBalloonEnabled() && c.machineHasBalloon(ctx) {
		stage = "update_balloon"
		if _, err := c.updateBalloon(ctx, 0); err != nil {
			result.Error = status.WrapError(err, "deflate balloon")
			return result
		}
		c.emitCOWAndUFFDMetrics(stage)
	}

	stage = "exec"
	result, vmHealthy := c.sendExecRequestToGuest(ctx, conn, cmd, filepath.Join(guestWorkspaceMountDir, cmd.GetWorkingDirectory()), stdio)
	// Recycling is not supported for firecracker + fuse or non-live-recycled generic snapshots.
	if c.vfsLayout != nil || (c.genericSnapshot && !c.liveRecycle) {
		result.DoNotRecycle = true
	}

	ctx, cancel = background.ExtendContextForFinalization(ctx, finalizationTimeout)
	defer cancel()

	if c.vfsLayout != nil {
		stage = "materialize_vfs_outputs"
		if err := c.vfsServer.MaterializeOutputs(ctx, c.vfsLayout, c.actionWorkingDir); err != nil {
			result.Error = status.WrapError(err, "materialize VFS outputs")
			return result
		}
		result.VfsStats = c.vfsServer.ComputeStats()
	} else if !*disableWorkspaceSync {
		c.emitCOWAndUFFDMetrics(stage)
		stage = "copy_workspace_outputs"
		// Unmount the workspace and pause the VM before syncing to ensure that
		// the guest's FS cache is flushed to the backing file on the host and
		// that no concurrent operations can occur while we're reading the
		// workspace disk.
		//
		// TODO(bduffany): after notifying users of these warnings below,
		// make it a hard failure if we fail to unmount or if the workspace disk
		// is still busy after unmounting.
		client := vmxpb.NewExecClient(conn)

		// If the healthcheck failed then the vmexec server has probably crashed
		// and unmounting will most likely not work - skip unmounting, but still
		// do a best-effort attempt to copy outputs from the image.
		if vmHealthy {
			if rsp, err := c.unmountWorkspace(ctx, client); err != nil {
				log.CtxWarningf(ctx, "Failed to unmount workspace - not recycling VM")
				result.DoNotRecycle = true
			} else {
				if rsp.GetBusy() {
					// Do not recycle the VM if the workspace device is still busy after
					// unmounting.
					result.DoNotRecycle = true
					log.CtxWarningf(ctx, "Workspace device is still busy after unmounting - not recycling VM")
				}
			}
		}
		if err := c.pauseVM(ctx); err != nil {
			result.Error = status.UnavailableErrorf("error pausing VM: %s", err)
			return result
		}
		if err := c.copyOutputsToWorkspace(ctx); err != nil {
			result.Error = status.WrapError(err, "failed to copy action outputs from VM workspace")
			return result
		}
		if err := c.machine.ResumeVM(ctx); err != nil {
			result.Error = status.UnavailableErrorf("error resuming VM after copying workspace outputs: %s", err)
			return result
		}
	}

	return result
}

func (c *FirecrackerContainer) emitCOWAndUFFDMetrics(stage string) {
	if c.memoryStore != nil {
		c.memoryStore.EmitUsageMetrics(stage)
	}
	if c.uffdHandler != nil {
		c.uffdHandler.EmitSummaryMetrics(stage)
	}
	if c.rootStore != nil {
		c.rootStore.EmitUsageMetrics(stage)
	}
}

func (c *FirecrackerContainer) resetGuestState(ctx context.Context) error {
	conn, err := c.vmExecConn(ctx)
	if err != nil {
		return err
	}

	execClient := vmxpb.NewExecClient(conn)
	_, err = execClient.Initialize(ctx, &vmxpb.InitializeRequest{
		UnixTimestampNanoseconds: time.Now().UnixNano(),
		ClearArpCache:            true,
		MemoryLimitBytes:         c.guestMemoryLimitBytes,
	})
	if err != nil {
		return err
	}
	return nil
}

func (c *FirecrackerContainer) Signal(ctx context.Context, sig syscall.Signal) error {
	// TODO: forward the signal as a message on any currently running vmexec
	// stream.
	return status.UnimplementedError("not implemented")
}

func (c *FirecrackerContainer) IsImageCached(ctx context.Context) (bool, error) {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	// Checking for the EXT4 image on local disk is cheap, so do it first.
	cached, err := ociconv.IsImageCached(ctx, c.env.GetFileCache(), c.executorConfig.CacheRoot, c.containerImage, c.imageFormat())
	if err != nil || cached {
		return cached, err
	}

	// The image also doesn't need to be pulled if the chunked containerfs is
	// cached, since then the VM reads rootfs chunks over VBD rather than
	// reading the EXT4 image.
	return c.cachedContainerfs(ctx) != nil, nil
}

// PullImage pulls the container image from the remote. It always
// re-authenticates the request, but may serve the image from a local cache
// in order to avoid re-downloading the image.
func (c *FirecrackerContainer) PullImage(ctx context.Context, creds oci.Credentials) error {
	if c.pulled {
		return nil
	}
	c.pulled = true

	// If we're creating from a snapshot, we don't need to pull the base image
	// since the rootfs image contains our full desired disk contents.
	if c.createFromSnapshot && !c.genericSnapshot {
		return nil
	}

	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	start := time.Now()
	defer func() {
		c.observeStageDuration("pull_image", time.Since(start))
		log.CtxDebugf(ctx, "PullImage took %s", time.Since(start))
	}()

	if err := c.resolver.AuthenticateWithRegistry(ctx, c.containerImage, oci.RuntimePlatform(), creds); err != nil {
		return status.WrapError(err, "authenticate with registry")
	}

	// If the chunked containerfs is already cached, the VM reads its rootfs
	// chunks lazily over VBD, so we don't need to pull the image.
	// Note that we still authenticate with the
	// registry above, so skipping the pull doesn't grant access to an image the
	// caller can't pull.
	if c.cachedContainerfs(ctx) != nil {
		log.CtxInfof(ctx, "Skipping pull of %q: chunked containerfs is already cached", c.containerImage)
		return nil
	}

	containerFSPath := filepath.Join(c.getChroot(), containerFSName)

	// We normally don't expect the containerFSPath to already exist at this
	// point, but handle this case gracefully anyway.
	exists, err := disk.FileExists(ctx, containerFSPath)
	if err != nil {
		return status.UnavailableErrorf("stat container FS path: %s", err)
	} else if exists {
		return nil
	}

	if err := os.MkdirAll(c.getChroot(), 0755); err != nil {
		return status.UnavailableErrorf("create chroot dir: %s", err)
	}
	err = ociconv.CreateDiskImage(ctx, c.resolver, c.env.GetFileCache(), c.executorConfig.CacheRoot, c.containerImage, c.imageFormat(), creds, c.useOCIFetcher, containerFSPath)
	if err != nil {
		return err
	}

	return nil
}

// Remove kills any processes currently running inside the container and
// removes any resources associated with the container itself.
func (c *FirecrackerContainer) Remove(ctx context.Context) error {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	start := time.Now()
	defer func() {
		c.observeStageDuration("remove", time.Since(start))
		log.CtxDebugf(ctx, "Remove took %s", time.Since(start))
	}()

	if c.rmOnce == nil {
		// Container was probably loaded from persisted state and never
		// unpaused; ignore this type of error.
		return nil
	}
	c.rmOnce.Do(func() {
		c.rmErr = c.remove(ctx)
	})
	return c.rmErr
}

func (c *FirecrackerContainer) remove(ctx context.Context) error {
	// Make sure we don't get stuck for too long trying to remove.
	ctx, cancel := context.WithTimeout(ctx, finalizationTimeout)
	defer cancel()

	c.closeVMExecConn(ctx)

	defer c.cancelVmCtx(fmt.Errorf("VM removed"))

	var lastErr error

	// Note: we don't attempt any kind of clean shutdown here, because at this
	// point either (a) the VM should be paused and we should have already taken
	// a snapshot, or (b) we are just calling Remove() to force a cleanup
	// regardless of VM state (e.g. executor shutdown).
	if err := c.stopMachine(ctx); err != nil {
		log.CtxErrorf(ctx, "Error stopping machine: %s", err)
		lastErr = err
	}
	if err := c.cleanupNetworking(ctx); err != nil {
		log.CtxErrorf(ctx, "Error cleaning up networking: %s\n%s", err, string(c.vmLog.Tail()))
		lastErr = err
	}

	if c.vfsServer != nil {
		vfsScratchDir := c.vfsServer.Path()
		c.vfsServer.Stop()
		c.vfsServer = nil
		if err := os.RemoveAll(vfsScratchDir); err != nil {
			log.CtxWarningf(ctx, "Failed to remove VFS scratch directory %q: %s", vfsScratchDir, err)
		}
	}

	if err := c.unmountAllVBDs(ctx, true /*fromRemove*/); err != nil {
		// Don't log the err - unmountAllVBDs logs it internally.
		lastErr = err
	}
	if c.scratchStore != nil {
		c.scratchStore.Close()
		c.scratchStore = nil
	}
	if c.rootStore != nil {
		c.rootStore.Close()
		c.rootStore = nil
	}

	if c.uffdHandler != nil {
		if err := c.stopUffdHandler(ctx); err != nil {
			lastErr = err
		}
	}
	if c.memoryStore != nil {
		c.closeMemoryStore(ctx)
	}

	// Generic snapshots are shared, so actions can't invalidate them.
	if !c.genericSnapshot {
		exists, err := disk.FileExists(ctx, filepath.Join(c.actionWorkingDir, invalidateSnapshotMarkerFile))
		if err != nil {
			log.CtxWarningf(ctx, "Failed to check existence of %s: %s", invalidateSnapshotMarkerFile, err)
		} else if exists {
			log.CtxInfof(ctx, "Action created %s file in workspace root; invalidating snapshot for key %v", invalidateSnapshotMarkerFile, c.SnapshotKeySet().GetBranchKey())
			_, err = snaploader.NewSnapshotService(c.env).InvalidateSnapshot(ctx, c.SnapshotKeySet().GetBranchKey())
			if err != nil {
				log.CtxWarningf(ctx, "Failed to invalidate snapshot despite existence of %s: %s", invalidateSnapshotMarkerFile, err)
			}
		}
	}

	if err := os.RemoveAll(filepath.Dir(c.getChroot())); err != nil {
		log.CtxErrorf(ctx, "Error removing chroot %q: %s", c.getChroot(), err)
		lastErr = err
	} else {
		log.CtxInfof(ctx, "Removed chroot %q", c.getChroot())
	}

	if c.releaseCPUs != nil {
		c.releaseCPUs()
		c.releaseCPUs = nil
	}
	return lastErr
}

func (c *FirecrackerContainer) closeMemoryStore(ctx context.Context) {
	_, span := tracing.StartSpan(ctx)
	defer span.End()
	c.memoryStore.Close()
	c.memoryStore = nil
}

func (c *FirecrackerContainer) stopUffdHandler(ctx context.Context) error {
	_, span := tracing.StartSpan(ctx)
	defer span.End()
	if err := c.uffdHandler.Stop(); err != nil {
		log.CtxErrorf(ctx, "Error stopping uffd handler: %s", err)
		return err
	}
	c.uffdHandler = nil
	return nil
}

// Unmounts any mounted VBD filesystems.
// If this func returns a nil error, then the VBD filesystems were successfully
// unmounted and the backing COWStores can no longer be accessed using
// VBD file handles.
func (c *FirecrackerContainer) unmountAllVBDs(ctx context.Context, fromRemove bool) error {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()
	var lastErr error
	logErr := func(name string, err error) {
		format := "Failed to unmount VBD %q"
		if ctx.Err() != nil {
			format += " before the context was canceled - it may still be unmounted in the background, or there may be a goroutine leak"
		}
		format += ": %s"
		if fromRemove {
			log.CtxErrorf(ctx, format, name, err)
		} else {
			log.CtxWarningf(ctx, format, name, err)
		}
	}
	c.removeVEXT4Workspace(ctx)
	if c.vbd != nil {
		if err := c.vbd.Unmount(ctx); err != nil {
			logErr("vbd", err)
			lastErr = err
		}
		c.vbd = nil
	}
	if c.memorySnapshotExportVBD != nil {
		if err := c.memorySnapshotExportVBD.Unmount(ctx); err != nil {
			logErr("memory", err)
			lastErr = err
		}
		c.memorySnapshotExportVBD = nil
	}
	return lastErr
}

func (c *FirecrackerContainer) stopMachine(ctx context.Context) error {
	if c.machine == nil {
		c.liveCgroupPath.Store(nil)
		return nil
	}
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	if err := c.machine.StopVMM(); err != nil {
		return status.WrapError(err, "kill firecracker")
	}
	// StopVMM just sends SIGTERM to firecracker; wait for the firecracker
	// process to exit. SIGTERM error is expected, so ignore it.
	if err := c.machine.Wait(ctx); err != nil && !isExitErrorSIGTERM(err) {
		return status.WrapError(err, "wait for firecracker to exit")
	}
	c.machine = nil

	// Once the VM exits, delete the cgroup.
	// Jailer docs say that this cleanup must be handled by us:
	// https://github.com/firecracker-microvm/firecracker/blob/main/docs/jailer.md#observations
	c.liveCgroupPath.Store(nil)
	if err := os.Remove(c.cgroupPath()); err != nil && !os.IsNotExist(err) {
		log.CtxWarningf(ctx, "Failed to remove jailer cgroup: %s", err)
	}
	c.updateLatestGuestStats(nil)

	return nil
}

// Pause freezes the container so that it no longer consumes CPU resources.
// It also takes a snapshot and saves it to the cache
//
// If the VM is resumed after this point, the VM state and memory snapshots
// immediately become invalid and another call to SaveSnapshot is required. This
// is because we don't save a copy of the disk when taking a snapshot, and
// instead reuse the same disk image across snapshots (for performance reasons).
// Resuming the VM may change the disk state, causing the original VM state to
// become invalid (e.g., the kernel's page cache may no longer be in sync with
// the disk, which can cause all sorts of issues).
func (c *FirecrackerContainer) LiveRecyclable() bool {
	return c.liveRecycle
}

func (c *FirecrackerContainer) Alive() bool {
	return c.machine != nil && c.vmCtx != nil && c.vmCtx.Err() == nil
}

func (c *FirecrackerContainer) SetTask(st *repb.ScheduledTask) {
	c.task = st.GetExecutionTask()
	shapeMemBytes := c.vmConfig.GetMemSizeMb() * mib
	guestMemLimit, retryOnGuestOOM, cgroupSettings := genericGuestMemoryLimit(shapeMemBytes, st.GetSchedulingMetadata())
	c.guestMemoryLimitBytes = guestMemLimit
	c.estimatedMemoryBytes = st.GetSchedulingMetadata().GetTaskSize().GetEstimatedMemoryBytes()
	c.retryOnGuestOOM = retryOnGuestOOM
	if cgroupSettings == nil {
		cgroupSettings = &scpb.CgroupSettings{}
	}
	// Preserve the VM's NUMA node so Unpause re-leases CPUs on the same node.
	if c.cgroupSettings != nil && c.cgroupSettings.NumaNode != nil {
		cgroupSettings.NumaNode = new(c.cgroupSettings.GetNumaNode())
	}
	c.cgroupSettings = cgroupSettings
	c.vext4Layout = nil
	c.lazyInputOpener = nil
}

func (c *FirecrackerContainer) Pause(ctx context.Context) error {
	if c.liveRecycle {
		return c.livePause(ctx)
	}
	if c.genericSnapshot {
		return status.FailedPreconditionError("generic snapshot VMs cannot be recycled")
	}
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	c.postCompletionStats = &espb.PostCompletionStats{
		FirecrackerPostExecStats: &espb.FirecrackerPostExecStats{},
	}
	start := time.Now()
	err := c.pause(ctx)

	if c.releaseCPUs != nil {
		c.releaseCPUs()
	}
	// Close after pause(), because it may use the connection.
	c.closeVMExecConn(ctx)

	pauseTime := time.Since(start)
	log.CtxDebugf(ctx, "Pause took %s", pauseTime)

	c.observeStageDuration("pause", pauseTime)
	return err
}

// PostCompletionStats returns observability data accumulated during the most
// recent call to Pause. Returns nil if Pause has not yet been called on this
// container.
func (c *FirecrackerContainer) PostCompletionStats() *espb.PostCompletionStats {
	return c.postCompletionStats
}

func (c *FirecrackerContainer) pause(ctx context.Context) error {
	log.CtxInfof(ctx, "Pausing VM")

	snapDetails, err := c.snapshotDetails(ctx)
	if err != nil {
		return status.WrapError(err, "prepare snapshot details")
	}
	return c.pauseWithSnapshotDetails(ctx, snapDetails)
}

func (c *FirecrackerContainer) pauseWithSnapshotDetails(ctx context.Context, snapDetails *snapshotDetails) error {
	ctx, cancel := c.monitorVMContext(ctx)
	defer cancel()

	shouldSaveSnapshot := snapDetails.saveRemoteSnapshot || snapDetails.saveLocalSnapshot

	if shouldSaveSnapshot && !c.genericSnapshot && c.isBalloonEnabled() && c.machineHasBalloon(ctx) {
		if err := c.reclaimMemoryWithBalloon(ctx); err != nil {
			return status.WrapErrorf(err, "reclaiming memory with the balloon failed, not saving snapshot for key %v", c.SnapshotKeySet().GetWriteKey())
		}
	}

	// Before taking a snapshot, set the workspace drive to point to an empty
	// file, so that we don't have to persist the workspace contents.
	//
	// If the workspace is VEXT4, detach it here either way. We don't detach in
	// Exec because that would delay the task result. It's fine if the
	// workspace files were already cleaned up, since the guest unmounted the
	// workspace during Exec and won't read from it again.
	if c.workspaceStore != nil {
		if err := c.detachVEXT4Workspace(ctx); err != nil {
			return status.WrapError(err, "detach workspace")
		}
	} else if shouldSaveSnapshot {
		if err := c.updateWorkspaceDriveToEmptyFile(ctx); err != nil {
			return status.WrapError(err, "update workspace drive to empty file")
		}
	}

	if err := c.pauseVM(ctx); err != nil {
		return err
	}

	if shouldSaveSnapshot {
		// If an older snapshot is present -- nuke it since we're writing a new one.
		if err := c.cleanupOldSnapshots(ctx, snapDetails); err != nil {
			return err
		}

		if err := c.createSnapshot(ctx, snapDetails); err != nil {
			return err
		}
	}

	// Stop the VM, UFFD page fault handler, and VBD servers to ensure nothing
	// is modifying the snapshot files as we save them
	if err := c.stopMachine(ctx); err != nil {
		return err
	}
	if c.uffdHandler != nil {
		if err := c.uffdHandler.Stop(); err != nil {
			return status.WrapError(err, "stop uffd handler")
		}
		c.uffdHandler = nil
	}

	// Note: If the unmount fails, we will retry in `c.Remove`.
	if err := c.unmountAllVBDs(ctx, false /*fromRemove*/); err != nil {
		return status.WrapError(err, "unmount vbds")
	}

	c.postCompletionStats.FirecrackerPostExecStats.SnapshotIsDiff = snapDetails.snapshotType == diffSnapshotType
	if shouldSaveSnapshot {
		if err := c.saveSnapshot(ctx, snapDetails); err != nil {
			if err := c.emitChunkedSnapshotMetrics(ctx, snapDetails.snapshotType == diffSnapshotType); err != nil {
				log.CtxWarningf(ctx, "Failed to emit snapshot metrics: %s", err)
			}
			return err
		}
		c.postCompletionStats.FirecrackerPostExecStats.SnapshotSavedLocally = snapDetails.saveLocalSnapshot
		c.postCompletionStats.FirecrackerPostExecStats.SnapshotSavedRemotely = snapDetails.saveRemoteSnapshot
	}

	if err := c.emitChunkedSnapshotMetrics(ctx, snapDetails.snapshotType == diffSnapshotType); err != nil {
		log.CtxWarningf(ctx, "Failed to emit snapshot metrics: %s", err)
	}

	// Finish cleaning up VM resources
	if err := c.Remove(ctx); err != nil {
		return err
	}

	return nil
}

func (c *FirecrackerContainer) emitChunkedSnapshotMetrics(ctx context.Context, isDiff bool) error {
	chunkedStores := make(map[string]*copy_on_write.COWStore, 0)
	if c.rootStore != nil {
		chunkedStores[rootDriveID] = c.rootStore
	}
	if c.scratchStore != nil {
		chunkedStores[scratchDriveID] = c.scratchStore
	}
	if c.memoryStore != nil {
		chunkedStores[memoryChunkDirName] = c.memoryStore
	}

	var totalSnapshotBytes int64

	for name, store := range chunkedStores {
		chunks := store.SortedChunks()
		chunkSourceCounter := make(map[snaputil.ChunkSource]int, 0)
		bytesReadPerSource := make(map[snaputil.ChunkSource]int64, 0)
		var dirtyBytes, dirtyChunkCount, allBytes int64
		for _, chunk := range chunks {
			chunkSrc := chunk.Source()
			chunkSourceCounter[chunkSrc]++

			chunkSize, err := chunk.SizeBytes()
			if err != nil {
				return status.WrapError(err, "chunk size")
			}

			bytesReadPerSource[chunkSrc] += chunkSize
			allBytes += chunkSize
			dirty := store.Dirty(chunk.Offset)
			if dirty {
				dirtyBytes += chunkSize
				dirtyChunkCount++
			}
		}
		if isDiff {
			totalSnapshotBytes += dirtyBytes
		} else {
			totalSnapshotBytes += allBytes
		}

		var chunkSrcLog strings.Builder
		for chunkSrc, count := range chunkSourceCounter {
			sourceLabel := snaputil.ChunkSourceLabel(chunkSrc)
			bytesRead := bytesReadPerSource[chunkSrc]
			metrics.COWSnapshotChunkSourceRatio.With(prometheus.Labels{
				metrics.FileName:    name,
				metrics.ChunkSource: sourceLabel,
			}).Observe(float64(count) / float64(len(chunks)))
			metrics.COWSnapshotBytesRead.With(prometheus.Labels{
				metrics.FileName:    name,
				metrics.ChunkSource: sourceLabel,
			}).Add(float64(bytesReadPerSource[chunkSrc]))
			chunkSrcLog.WriteString(fmt.Sprintf(", %d MB read from %s", bytesRead/(1024*1024), sourceLabel))
		}

		metrics.COWSnapshotDirtyChunkRatio.With(prometheus.Labels{
			metrics.FileName: name,
		}).Observe(float64(dirtyChunkCount) / float64(len(chunks)))
		metrics.COWSnapshotDirtyBytes.With(prometheus.Labels{
			metrics.FileName: name,
		}).Add(float64(dirtyBytes))

		log.CtxDebugf(ctx, "For chunked %s snapshot, %d MB (%d chunks) were dirty%s", name, dirtyBytes/(1024*1024), dirtyChunkCount, chunkSrcLog.String())
	}
	c.postCompletionStats.FirecrackerPostExecStats.SnapshotSavedBytes = totalSnapshotBytes
	return nil
}

// reclaimMemoryWithBalloon attempts to decrease memory snapshot size by expanding
// the memory balloon to 80% of available memory.
func (c *FirecrackerContainer) reclaimMemoryWithBalloon(ctx context.Context) error {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	metrics.SnapshotSaveWorkloadsExecuting.With(prometheus.Labels{
		metrics.Stage: "balloon_memory_reclaim",
	}).Inc()
	defer metrics.SnapshotSaveWorkloadsExecuting.With(prometheus.Labels{
		metrics.Stage: "balloon_memory_reclaim",
	}).Dec()

	conn, err := c.vmExecConn(ctx)
	if err != nil {
		return status.InternalErrorf("failed to dial VM exec port: %s", err)
	}
	// TODO(Maggie): Don't depend on sh existing within the container image
	client := vmxpb.NewExecClient(conn)
	// Read available memory in the guest to determine the target balloon size.
	// /proc/meminfo reports amounts in KiB, and we're converting to MiB.
	cmd := &repb.Command{
		Arguments: []string{"awk", "/MemAvailable/ {print $2 / 1024}", "/proc/meminfo"},
	}
	res := vmexec_client.Execute(ctx, client, cmd, "/workspace/", "0:0", nil /* statsListener*/, &interfaces.Stdio{})
	if res.Error != nil {
		return res.Error
	}

	availableMemMB, err := strconv.ParseFloat(strings.TrimSpace(string(res.Stdout)), 32)
	if err != nil {
		return status.WrapErrorf(err, "failed to parse available memory %s", string(res.Stdout))
	}
	balloonTargetMB := int64(float64(availableMemMB) * .8)
	if _, err := c.updateBalloon(ctx, balloonTargetMB); err != nil {
		return status.WrapError(err, "inflate balloon")
	}
	balloonSizeMB, err := c.updateBalloon(ctx, 0)
	if err != nil {
		return status.WrapError(err, "deflate balloon")
	} else if balloonSizeMB > int64(float64(availableMemMB)*0.2) {
		// If the balloon was unable to deflate, something is likely broken in the VM and the runner shouldn't
		// be reused, or workloads will have less memory than expected.
		return fmt.Errorf("failed to deflate balloon, stalled at %d MB. vmlog: %s", balloonSizeMB, c.vmLog.Tail())
	}
	return nil
}

// Best effort update the balloon to the target size.
func (c *FirecrackerContainer) updateBalloon(ctx context.Context, targetSizeMib int64) (int64, error) {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	start := time.Now()
	err := c.machine.UpdateBalloon(ctx, targetSizeMib)
	if err != nil {
		return 0, err
	}

	var currentBalloonSize int64
	defer func() {
		log.CtxInfof(ctx, "Update balloon to %d MB (target %d MB) took %s", currentBalloonSize, targetSizeMib, time.Since(start).String())
	}()

	// Poll until the balloon reaches its target size. Updates often complete
	// almost immediately (deflating to zero especially), so poll with
	// exponential backoff: quickly at first, capped at once per second.
	r := retry.New(ctx, &retry.Options{
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     1 * time.Second,
		Multiplier:     2,
		// Polling is bounded by maxUpdateBalloonDuration and
		// balloonStallTimeout below, not by an attempt count.
		MaxRetries: math.MaxInt,
	})
	lastProgressTime := start
	lastProgressSize := int64(-1)
	for r.Next() {
		stats, err := c.machine.GetBalloonStats(ctx)
		if err != nil {
			return 0, err
		}
		currentBalloonSize = *stats.ActualMib
		if currentBalloonSize == targetSizeMib {
			return currentBalloonSize, nil
		} else if time.Since(start) >= maxUpdateBalloonDuration {
			return currentBalloonSize, nil
		}

		// If the balloon stops making meaningful progress, stop early.
		if lastProgressSize == -1 || math.Abs(float64(currentBalloonSize-lastProgressSize)) >= 100 {
			lastProgressSize = currentBalloonSize
			lastProgressTime = time.Now()
		} else if time.Since(lastProgressTime) >= balloonStallTimeout {
			return currentBalloonSize, nil
		}
	}
	// The context was canceled while waiting (possibly before the balloon
	// was observed even once, in which case currentBalloonSize is zero and
	// must not be reported as a successful update).
	return currentBalloonSize, ctx.Err()
}

func toInt32s(in []int) []int32 {
	out := make([]int32, len(in))
	for i, l := range in {
		out[i] = int32(l)
	}
	return out
}

type snapshotDetails struct {
	snapshotType        string
	memSnapshotName     string
	vmStateSnapshotName string
	saveRemoteSnapshot  bool
	saveLocalSnapshot   bool
}

// Firecracker exports snapshots sequentially, so we should limit the number of chunks mmapped at a time
// because they won't be accessed again.
// We use the same concurrency as with snapshot writes (plus a little buffer) because that's the max number of chunks we expect to be
// accessed at a time.
func (c *FirecrackerContainer) snapshotWriteMaxMmappedChunks() int64 {
	snapshotWriteConcurrency := int64(math.Max(snaputil.WriteSnapshotChunkConcurrency, float64(c.vmConfig.GetNumCpus())))
	return snapshotWriteConcurrency + 4
}

func (c *FirecrackerContainer) snapshotDetails(ctx context.Context) (*snapshotDetails, error) {
	saveRemoteSnapshot := c.shouldSaveRemoteSnapshot(ctx)
	saveLocalSnapshot := c.shouldSaveLocalSnapshot(ctx)

	if c.supportsRemoteSnapshots && !saveRemoteSnapshot {
		log.CtxInfof(ctx, "Not saving remote snapshot under policy %q", platform.FindEffectiveValue(c.task, platform.SnapshotSavePolicyPropertyName))
	}
	if !saveLocalSnapshot {
		log.CtxInfof(ctx, "Not saving local snapshot under policy %q", platform.FindEffectiveValue(c.task, platform.SnapshotSavePolicyPropertyName))
	}
	return c.newSnapshotDetails(ctx, saveRemoteSnapshot, saveLocalSnapshot)
}

// newSnapshotDetails prepares to save a snapshot locally and/or remotely as
// requested, without applying the task's save policy.
func (c *FirecrackerContainer) newSnapshotDetails(ctx context.Context, saveRemoteSnapshot, saveLocalSnapshot bool) (*snapshotDetails, error) {
	if !saveRemoteSnapshot && !saveLocalSnapshot {
		return &snapshotDetails{
			snapshotType:        noSnapshotType,
			memSnapshotName:     "",
			vmStateSnapshotName: "",
			saveRemoteSnapshot:  false,
			saveLocalSnapshot:   false,
		}, nil
	}
	// Check these before the VM is paused and its memory exported.
	if saveRemoteSnapshot && !c.supportsRemoteSnapshots {
		return nil, status.InvalidArgumentError("remote snapshots are not supported for this VM")
	}
	if c.snapshotKeySet.GetWriteKey() == nil {
		return nil, status.InvalidArgumentError("write key required to save snapshot")
	}

	snapshotType := fullSnapshotType
	memSnapshotName := fullMemSnapshotName
	// A freshly booted VM's unwritten memory is zero, so a diff onto an empty
	// store captures it without writing every page of guest memory.
	diffFromBoot := c.genericSnapshot && !c.createFromSnapshot
	if c.recycled || diffFromBoot {
		snapshotType = diffSnapshotType
		memSnapshotName = diffMemSnapshotName
	}

	// We export full snapshots directly to a COWStore. Create the COWStore here.
	// For diff snapshots, we'll use the existing memoryStore.
	if snapshotType == fullSnapshotType || diffFromBoot {
		memChunkDir := filepath.Join(c.getChroot(), memoryChunkDirName)
		if err := os.Mkdir(memChunkDir, 0755); err != nil {
			return nil, status.WrapError(err, "make memory chunk dir")
		}
		memorySizeBytes := c.vmConfig.GetMemSizeMb() * 1024 * 1024
		if memorySizeBytes <= 0 {
			return nil, status.InternalErrorf("invalid memory snapshot size %d bytes", memorySizeBytes)
		}

		memoryStore, err := copy_on_write.NewCOWStore(c.vmCtx, c.env, memoryChunkDirName, nil, copy_on_write.COWOptions{
			ChunkSizeBytes:     cowChunkSizeBytes(),
			TotalSizeBytes:     memorySizeBytes,
			DataDir:            memChunkDir,
			RemoteInstanceName: c.snapshotKeySet.GetBranchKey().GetInstanceName(),
			RemoteEnabled:      c.supportsRemoteSnapshots,
			MaxMmappedChunks:   c.snapshotWriteMaxMmappedChunks(),
		})
		if err != nil {
			return nil, status.WrapError(err, "create memory COWStore")
		}
		c.memoryStore = memoryStore
	}

	if c.memoryStore == nil {
		return nil, status.InternalErrorf("memory store not created when exporting snapshot to COW")
	}

	// Create a FUSE-backed VBD for the memory snapshot so that we can capture writes
	// as it's being exported by firecracker and write them directly to the COWStore.
	d := vbd.New()
	relVBDPath := memSnapshotName + vbdMountDirSuffix
	mountPath := filepath.Join(c.getChroot(), relVBDPath)
	if err := d.Mount(c.vmCtx, mountPath); err != nil {
		return nil, status.WrapError(err, "mount memory snapshot VBD")
	}
	c.memorySnapshotExportVBD = d
	if err := d.AddFile(c.vmCtx, memSnapshotName, c.memoryStore); err != nil {
		return nil, status.WrapError(err, "add memory snapshot VBD file")
	}

	memSnapshotName = filepath.Join(relVBDPath, memSnapshotName)
	log.CtxDebugf(ctx, "Mounted memory snapshot VBD to %s", mountPath)

	return &snapshotDetails{
		snapshotType:        snapshotType,
		memSnapshotName:     memSnapshotName,
		vmStateSnapshotName: vmStateSnapshotName,
		saveRemoteSnapshot:  saveRemoteSnapshot,
		saveLocalSnapshot:   saveLocalSnapshot,
	}, nil
}

func (c *FirecrackerContainer) createSnapshot(ctx context.Context, snapshotDetails *snapshotDetails) error {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	metrics.SnapshotSaveWorkloadsExecuting.With(prometheus.Labels{
		metrics.Stage: "create_snapshot",
	}).Inc()
	defer metrics.SnapshotSaveWorkloadsExecuting.With(prometheus.Labels{
		metrics.Stage: "create_snapshot",
	}).Dec()

	// When exporting snapshots, we limit the number of chunks mmapped at a time.
	// Snapshots are exported sequentially, so we don't want recently touched
	// chunks to stay mmapped longer than necessary.
	//
	// Full snapshots create a fresh memoryStore that snapshotDetails already
	// constructs with this limit (via COWOptions.MaxMmappedChunks), so there's
	// nothing to do here. Only diff snapshots reuse a store that uses the shared
	// executor LRU, so we apply a limit here.
	//
	// Re-limiting the full-snapshot store would allocate a second,
	// identically-sized LRU and orphan the first, leaking its evictor
	// goroutines.
	if snapshotDetails.snapshotType == diffSnapshotType && c.recycled {
		if err := c.memoryStore.LimitMmappedChunks(c.snapshotWriteMaxMmappedChunks()); err != nil {
			return status.WrapError(err, "set limited LRU for snapshot export")
		}
	}

	machineStart := time.Now()
	snapshotTypeOpt := func(params *operations.CreateSnapshotParams) {
		params.Body.SnapshotType = snapshotDetails.snapshotType
	}
	if err := c.machine.CreateSnapshot(ctx, snapshotDetails.memSnapshotName, snapshotDetails.vmStateSnapshotName, snapshotTypeOpt); err != nil {
		log.CtxErrorf(ctx, "Error creating %s snapshot after %v: %s", snapshotDetails.snapshotType, time.Since(machineStart), err)
		return err
	}

	log.CtxDebugf(ctx, "VMM CreateSnapshot %s took %s", snapshotDetails.snapshotType, time.Since(machineStart))
	return nil
}

func (c *FirecrackerContainer) cleanupOldSnapshots(ctx context.Context, snapshotDetails *snapshotDetails) error {
	_, span := tracing.StartSpan(ctx)
	defer span.End()
	memSnapshotPath := filepath.Join(c.getChroot(), snapshotDetails.memSnapshotName)
	vmStateSnapshotPath := filepath.Join(c.getChroot(), snapshotDetails.vmStateSnapshotName)

	// If exporting the snapshot to a COWstore, the mem snapshot path points to a mounted VBD.
	// Don't remove that, or the export will fail.
	if c.memorySnapshotExportVBD == nil {
		if err := disk.RemoveIfExists(memSnapshotPath); err != nil {
			return status.WrapError(err, "failed to remove existing memory snapshot")
		}
	}
	if err := disk.RemoveIfExists(vmStateSnapshotPath); err != nil {
		return status.WrapError(err, "failed to remove existing VM state snapshot")
	}
	return nil
}

func (c *FirecrackerContainer) setupCgroup(ctx context.Context) error {
	// Lease CPUs for task execution, and set cleanup function.
	leaseID := uuid.New()
	numaNode, leasedCPUs, cleanupFunc := c.env.GetCPULeaser().Acquire(c.vmConfig.NumCpus*1000, leaseID, cpuset.WithNoOverhead())
	log.CtxInfof(ctx, "Lease %s granted %+v cpus on numa node: %d", leaseID, leasedCPUs, numaNode)
	c.releaseCPUs = cleanupFunc
	c.cgroupSettings.CpusetCpus = toInt32s(leasedCPUs)
	c.cgroupSettings.NumaNode = new(int32(numaNode))

	if *debugDisableCgroup {
		return nil
	}
	if err := os.MkdirAll(c.cgroupPath(), 0755); err != nil {
		return status.UnavailableErrorf("create cgroup: %s", err)
	}
	if err := cgroup.Setup(ctx, c.cgroupPath(), c.cgroupSettings, c.blockDevice); err != nil {
		return status.UnavailableErrorf("setup cgroup: %s", err)
	}
	c.liveCgroupPath.Store(new(c.cgroupPath()))
	return nil
}

func (c *FirecrackerContainer) livePause(ctx context.Context) error {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	if c.livePaused {
		return nil
	}
	if c.machine == nil {
		return status.FailedPreconditionError("cannot pause VM that is not started")
	}
	if err := c.vmCtx.Err(); err != nil {
		return status.UnavailableErrorf("VM is not healthy: %s", context.Cause(c.vmCtx))
	}

	start := time.Now()
	defer func() {
		pauseTime := time.Since(start)
		log.CtxDebugf(ctx, "Live pause took %s", pauseTime)
		c.observeStageDuration("pause", pauseTime)
	}()

	// Detach the task's workspace drive so its files can be cleaned up while
	// the VM sits paused in the runner pool.
	if c.workspaceStore != nil {
		if err := c.detachVEXT4Workspace(ctx); err != nil {
			return status.WrapError(err, "detach workspace")
		}
	} else if !*disableWorkspaceSync {
		if err := c.updateWorkspaceDriveToEmptyFile(ctx); err != nil {
			return status.WrapError(err, "update workspace drive to empty file")
		}
		if err := os.Remove(filepath.Join(c.getChroot(), workspaceFSName)); err != nil && !os.IsNotExist(err) {
			log.CtxWarningf(ctx, "Failed to remove workspace disk image: %s", err)
		}
	}

	if err := c.pauseVM(ctx); err != nil {
		return err
	}
	c.livePaused = true

	// Pin all backing chunks once so the VM survives file cache eviction while
	// idle in the runner pool.
	if !c.chunksFetched {
		for _, s := range []*copy_on_write.COWStore{c.memoryStore, c.rootStore, c.scratchStore} {
			if s == nil {
				continue
			}
			if err := s.FetchAll(); err != nil {
				return status.WrapError(err, "fetch VM snapshot chunks")
			}
		}
		c.chunksFetched = true
	}

	// Paused VMs consume no CPU; liveUnpause re-leases CPUs on the same NUMA node.
	if c.releaseCPUs != nil {
		c.releaseCPUs()
		c.releaseCPUs = nil
	}
	return nil
}

func (c *FirecrackerContainer) liveUnpause(ctx context.Context) error {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	if c.machine == nil {
		return status.FailedPreconditionError("cannot unpause VM that is not started")
	}
	if err := c.vmCtx.Err(); err != nil {
		return status.UnavailableErrorf("VM is not healthy: %s", context.Cause(c.vmCtx))
	}

	c.recycled = true
	c.currentTaskInitTime = time.Now()
	c.postCompletionStats = nil
	c.vmLog.Reset()
	c.vmExec.dialDuration = 0
	c.vmExec.transportDialDuration = 0
	c.vmExec.dialAttempts = 0

	acquireOpts := []any{cpuset.WithNoOverhead()}
	if c.cgroupSettings != nil && c.cgroupSettings.NumaNode != nil {
		acquireOpts = append(acquireOpts, cpuset.WithNumaNode(int(c.cgroupSettings.GetNumaNode())))
	}
	numaNode, leasedCPUs, release := c.env.GetCPULeaser().Acquire(c.vmConfig.NumCpus*1000, uuid.New(), acquireOpts...)
	c.releaseCPUs = release
	if c.cgroupSettings == nil {
		c.cgroupSettings = &scpb.CgroupSettings{}
	}
	c.cgroupSettings.CpusetCpus = toInt32s(leasedCPUs)
	c.cgroupSettings.NumaNode = new(int32(numaNode))

	if !*debugDisableCgroup {
		settings := c.cgroupSettings.CloneVT()
		settings.NumaNode = nil
		if err := cgroup.Setup(ctx, c.cgroupPath(), settings, c.blockDevice); err != nil {
			return status.UnavailableErrorf("setup cgroup on unpause: %s", err)
		}
	}

	ctx, cancel := c.monitorVMContext(ctx)
	defer cancel()

	if err := c.machine.ResumeVM(ctx); err != nil {
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
		return status.UnavailableErrorf("resume VM: %s", err)
	}
	c.livePaused = false

	if err := c.resetGuestState(ctx); err != nil {
		return status.WrapError(err, "reset guest state")
	}
	return nil
}

// Unpause un-freezes a container so that it can be used to execute commands.
func (c *FirecrackerContainer) Unpause(ctx context.Context) error {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	start := time.Now()
	var err error
	if c.liveRecycle {
		err = c.liveUnpause(ctx)
	} else {
		err = c.unpause(ctx)
	}

	unpauseTime := time.Since(start)
	log.CtxDebugf(ctx, "Unpause took %s", unpauseTime)
	c.observeStageDuration("unpause", unpauseTime)
	return err
}

func (c *FirecrackerContainer) unpause(ctx context.Context) error {
	c.recycled = true
	c.currentTaskInitTime = time.Now()

	log.CtxInfof(ctx, "Unpausing VM")

	// Don't hot-swap the workspace into the VM since we haven't yet downloaded inputs.
	return c.LoadSnapshot(ctx)
}

func (c *FirecrackerContainer) workspaceMountDir() string {
	if c.vfsLayout != nil {
		return guestVFSMountDir
	}
	if c.execrootPath != "" {
		return c.execrootPath
	}
	return defaultWorkspaceMountDir
}

func (c *FirecrackerContainer) mountWorkspace(ctx context.Context, client vmxpb.ExecClient, sizeBytes int64) error {
	ctx, cancel := context.WithTimeout(ctx, mountTimeout)
	defer cancel()
	rsp, err := client.MountWorkspace(ctx, &vmxpb.MountWorkspaceRequest{
		SizeBytes: sizeBytes,
		MountPath: c.execrootPath,
	})
	if err != nil {
		return err
	}
	if c.execrootPath != "" && rsp.GetMountPath() != c.execrootPath {
		return status.FailedPreconditionErrorf("guest mounted workspace at %q, expected %q", rsp.GetMountPath(), c.execrootPath)
	}
	return nil
}

func (c *FirecrackerContainer) unmountWorkspace(ctx context.Context, client vmxpb.ExecClient) (*vmxpb.UnmountWorkspaceResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, mountTimeout)
	defer cancel()
	return client.UnmountWorkspace(ctx, &vmxpb.UnmountWorkspaceRequest{})
}

// Wait waits until the underlying VM exits. It returns an error if one is
// encountered while waiting.
func (c *FirecrackerContainer) Wait(ctx context.Context) error {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()
	if c.machine == nil {
		return nil
	}
	return c.machine.Wait(ctx)
}

// UnreclaimableHostMemoryBytes returns the VM's current unreclaimable host
// cgroup memory in bytes, including guest page cache (which is anonymous
// memory on the host). Returns 0 when no VM cgroup is active, or falls back
// to the latest guest stats when host cgroup memory accounting is unavailable.
func (c *FirecrackerContainer) UnreclaimableHostMemoryBytes(ctx context.Context) (*int64, error) {
	if *debugDisableCgroup {
		return c.guestFallbackMemoryBytes(), nil
	}
	dir := c.liveCgroupPath.Load()
	if dir == nil {
		return new(int64(0)), nil
	}
	memBytes, err := cgroup.ComputeUnreclaimableMemoryBytes(*dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if _, statErr := os.Stat(*dir); os.IsNotExist(statErr) {
				return new(int64(0)), nil
			}
			// The cgroup exists but the memory controller is unavailable; fall
			// back to the latest guest stats so OOM victim selection still has
			// an estimate.
			return c.guestFallbackMemoryBytes(), nil
		}
		return nil, err
	}
	return new(memBytes), nil
}

func (c *FirecrackerContainer) guestFallbackMemoryBytes() *int64 {
	if memBytes := c.getLatestGuestStats().GetMemoryBytes(); memBytes > 0 {
		return new(memBytes)
	}
	return nil
}

// parseFatalInitError looks for a fatal error logged by the init binary, and
// returns an InternalError with the fatal error message if one is found;
// otherwise it returns nil.
func parseFatalInitError(tail string) error {
	if !strings.Contains(tail, fatalInitLogPrefix) {
		return nil
	}
	// Logs contain "\r\n"; convert these to universal line endings.
	tail = strings.ReplaceAll(tail, "\r\n", "\n")
	lines := strings.SplitSeq(tail, "\n")
	for line := range lines {
		if m := fatalErrPattern.FindStringSubmatch(line); len(m) >= 1 {
			return status.UnavailableErrorf("Firecracker VM crashed: %s", m[1])
		}
	}
	return nil
}

// hasTaskOOM reports whether logTail contains a guest kernel OOM kill caused by
// the task's own memory limit (/task memcg or VM-wide OOM), ignoring OOM kills
// inside nested sub-cgroups such as docker containers with their own limit.
func (c *FirecrackerContainer) hasTaskOOM(logTail string) bool {
	if !strings.Contains(logTail, "oom-kill:") {
		return false
	}
	for line := range strings.SplitSeq(logTail, "\n") {
		if !strings.Contains(line, "oom-kill:") {
			continue
		}
		if strings.Contains(line, "constraint=CONSTRAINT_NONE") {
			return true
		}
		if c.guestMemoryLimitBytes > 0 && strings.Contains(line, "oom_memcg=/task,") {
			return true
		}
	}
	return false
}

// parseOOMError looks for oom-kill entries in the kernel logs and returns an
// error if found.
func (c *FirecrackerContainer) parseOOMError(logTail string) error {
	if !strings.Contains(logTail, "oom-kill:") {
		return nil
	}
	lines := strings.Split(logTail, "\n")
	var oomLines strings.Builder
	for _, line := range lines {
		if strings.Contains(line, "oom-kill:") || strings.Contains(line, "Out of memory: Killed process") {
			oomLines.WriteString(line + "\n")
		}
	}
	return status.ResourceExhaustedErrorf("some processes ran out of memory, and were killed:\n%s", oomLines.String())
}

func (c *FirecrackerContainer) emitFirecrackerErrorMetric(result *interfaces.CommandResult, logTail string) {
	if result == nil || result.Error == nil {
		return
	}
	if status.IsDeadlineExceededError(result.Error) ||
		status.IsCanceledError(result.Error) ||
		errors.Is(result.Error, context.DeadlineExceeded) ||
		errors.Is(result.Error, context.Canceled) {
		return
	}

	reasons := c.firecrackerErrorReasons(result.Error, logTail)
	for _, reason := range reasons {
		metrics.FirecrackerErrorCount.With(prometheus.Labels{
			metrics.FirecrackerErrorReason: reason,
		}).Inc()
	}
}

func (c *FirecrackerContainer) firecrackerErrorReasons(execErr error, logTail string) []string {
	errorReasons := []string{}
	msg := strings.ToLower(execErr.Error())

	if oom.IsError(execErr) {
		errorReasons = append(errorReasons, "guest_oom")
	}
	if strings.Contains(msg, "vm health check failed") && !strings.Contains(msg, "likely out of memory") {
		errorReasons = append(errorReasons, "vm_health_check_failed")
	}
	if strings.Contains(msg, "likely out of memory") {
		errorReasons = append(errorReasons, "vm_health_check_oom")
	}
	if strings.Contains(msg, "signal: killed") {
		errorReasons = append(errorReasons, "signal_killed")
	}
	if strings.Contains(logTail, "connection reset by peer") {
		errorReasons = append(errorReasons, "connection_reset_by_peer")
	}
	if strings.Contains(logTail, "vsock: error reading from backing stream") {
		errorReasons = append(errorReasons, "vsock_connection_reset")
	}
	if strings.Contains(logTail, "failed to update balloon stats, missing descriptor.") {
		errorReasons = append(errorReasons, "balloon_stats_missing_descriptor")
	}

	if len(errorReasons) == 0 {
		errorReasons = append(errorReasons, "unknown")
	}

	return errorReasons
}

// parseSegFault looks for segfaults in the kernel logs and returns an error if found.
func (c *FirecrackerContainer) parseSegFault(logTail string, cmdResult *interfaces.CommandResult) error {
	if !strings.Contains(string(cmdResult.Stderr), "SIGSEGV") {
		return nil
	}
	return status.UnavailableErrorf("process hit a segfault:\n%s", logTail)
}

func (c *FirecrackerContainer) observeStageDuration(taskStage string, d time.Duration) {
	metrics.FirecrackerStageDurationUsec.With(prometheus.Labels{
		metrics.Stage: taskStage,
	}).Observe(float64(d.Microseconds()))
}

func (c *FirecrackerContainer) SnapshotDebugString(ctx context.Context) string {
	if c.snapshot == nil {
		return ""
	}
	return snaploader.SnapshotDebugString(ctx, c.env, c.snapshot)
}

func (c *FirecrackerContainer) VMConfig() *fcpb.VMConfiguration {
	return c.vmConfig
}

func (c *FirecrackerContainer) isBalloonEnabled() bool {
	// The balloon is intended to reduce memory snapshot size. If recycling is not
	// enabled and we don't plan to generate a snapshot, don't enable it.
	// Also disable the balloon for firecracker actions with local-only-snapshot-sharing
	// (i.e. not workflows), as there seems to be negative performance implications.
	return *snaputil.EnableBalloon && c.recyclingEnabled && c.supportsRemoteSnapshots
}

// machineHasBalloon returns whether a balloon was initialized in a machine.
// The balloon must be initialized at the time of machine creation (i.e. it can't
// be initialized in a resumed VM, if the original VM didn't have one).
func (c *FirecrackerContainer) machineHasBalloon(ctx context.Context) bool {
	if c.machine == nil {
		return false
	}
	_, err := c.machine.GetBalloonConfig(ctx)
	return err == nil
}

// getSnapshotOptions builds the options describing which snapshots this task
// is willing to read
func (c *FirecrackerContainer) getSnapshotOptions() (*snaploader.GetSnapshotOptions, error) {
	readPolicy, err := snapshotReadPolicy(c.task)
	if err != nil {
		return nil, err
	}
	maxFallbackAgeStr := platform.FindEffectiveValue(c.task, platform.MaxStaleFallbackSnapshotAgePropertyName)
	maxFallbackAge := snaputil.DefaultMaxStaleFallbackSnapshotAge
	if maxFallbackAgeStr != "" {
		d, err := time.ParseDuration(maxFallbackAgeStr)
		if err != nil {
			return nil, status.InvalidArgumentErrorf("invalid max fallback snapshot age %s: %s", maxFallbackAgeStr, err)
		}
		maxFallbackAge = d
	}
	return &snaploader.GetSnapshotOptions{
		SupportsRemoteChunks:        c.supportsRemoteSnapshots,
		SupportsRemoteManifest:      c.supportsRemoteSnapshots,
		ReadPolicy:                  readPolicy,
		MaxStaleFallbackSnapshotAge: maxFallbackAge,
	}, nil
}

// hasRemoteSnapshot returns whether a remote snapshot exists for any
// valid snapshot keys, including fallback keys.
func (c *FirecrackerContainer) hasRemoteSnapshot(ctx context.Context, loader *snaploader.FileCacheLoader) bool {
	if !c.supportsRemoteSnapshots {
		return false
	}

	// We intentionally check the write key here and not the branch key. They only
	// differ for merge queue runs, where the write key is rewritten to the default
	// branch. Merge queue snapshots are never written under the
	// gh-readonly-queue/... ref, so checking the branch key would always miss and
	// incorrectly make us think no remote snapshot exists yet.
	if c.hasRemoteSnapshotForKey(ctx, loader, c.SnapshotKeySet().GetWriteKey(), false /*isFallback*/) {
		return true
	}
	for _, k := range c.SnapshotKeySet().GetFallbackKeys() {
		if c.hasRemoteSnapshotForKey(ctx, loader, k, true /*isFallback*/) {
			return true
		}
	}

	return false
}

func (c *FirecrackerContainer) hasRemoteSnapshotForKey(ctx context.Context, loader *snaploader.FileCacheLoader, key *fcpb.SnapshotKey, isFallback bool) bool {
	manifest, _, err := loader.FetchRemoteManifest(ctx, key)
	if err != nil {
		return false
	}
	opts, err := c.getSnapshotOptions()
	if err != nil {
		log.CtxWarningf(ctx, "Failed to compute snapshot options: %s", err)
		return false
	}
	return loader.ValidateSnapshot(ctx, manifest, key, opts, true /*isRemote*/, isFallback)
}

func (c *FirecrackerContainer) hasLocalSnapshotForKey(ctx context.Context, loader *snaploader.FileCacheLoader, key *fcpb.SnapshotKey) bool {
	_, err := loader.GetLocalManifest(ctx, key, c.supportsRemoteSnapshots)
	return err == nil
}

func isExitErrorSIGTERM(err error) bool {
	err = errors.Unwrap(err)
	exitErr, ok := err.(*exec.ExitError)
	if !ok {
		return false
	}
	ws, ok := exitErr.ProcessState.Sys().(syscall.WaitStatus)
	if !ok {
		return false
	}
	return ws.Signal() == syscall.SIGTERM
}

// VMLog retains the tail of the VM log.
type VMLog struct {
	buf *circbuf.Buffer
	mu  sync.RWMutex
}

func NewVMLog(size int64) (*VMLog, error) {
	buf, err := circbuf.NewBuffer(size)
	if err != nil {
		return nil, err
	}
	return &VMLog{buf: buf}, nil
}

func (log *VMLog) Write(p []byte) (int, error) {
	log.mu.Lock()
	defer log.mu.Unlock()
	return log.buf.Write(p)
}

// Tail returns the tail of the log.
func (log *VMLog) Tail() []byte {
	log.mu.RLock()
	defer log.mu.RUnlock()
	b := log.buf.Bytes()
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

// Reset clears the buffered VM log tail between recycled tasks.
func (log *VMLog) Reset() {
	log.mu.Lock()
	defer log.mu.Unlock()
	log.buf.Reset()
}

func getCPUID() *fcpb.CPUID {
	return &fcpb.CPUID{
		VendorId: int64(cpuid.CPU.VendorID),
		Family:   int64(cpuid.CPU.Family),
		// Don't include the model number, so that different models can share snapshots.
	}
}

func getRandomNUMANode() (int, error) {
	b, err := os.ReadFile("/sys/devices/system/node/online")
	if err != nil {
		return 0, err
	}
	s := strings.TrimSpace(string(b))
	if s == "" {
		return 0, fmt.Errorf("unexpected empty file")
	}

	// Parse file contents
	// Example: "0-1,3" is parsed as []int{0, 1, 3}
	var nodes []int
	nodeRanges := strings.SplitSeq(s, ",")
	for r := range nodeRanges {
		startStr, endStr, _ := strings.Cut(r, "-")
		start, err := strconv.Atoi(startStr)
		if err != nil {
			return 0, fmt.Errorf("malformed file contents")
		}
		end := start
		if endStr != "" {
			n, err := strconv.Atoi(endStr)
			if err != nil {
				return 0, fmt.Errorf("malformed file contents")
			}
			if n < start {
				return 0, fmt.Errorf("malformed file contents")
			}
			end = n
		}
		for node := start; node <= end; node++ {
			nodes = append(nodes, node)
		}
	}

	return nodes[rand.IntN(len(nodes))], nil
}

func combineHostAndGuestStats(host, guest *repb.UsageStats) *repb.UsageStats {
	stats := host.CloneVT()
	// The guest exports some disk usage stats which we can't easily track on
	// the host without introspection into the ext4 metadata blocks - just
	// continue to get these from the guest for now.
	stats.PeakFileSystemUsage = guest.GetPeakFileSystemUsage()
	// Host memory usage stats might be confusing to the user, because the
	// firecracker process might hold some extra memory that isn't visible to
	// the guest. Use guest stats for memory usage too, for now.
	stats.MemoryBytes = guest.GetMemoryBytes()
	stats.PeakMemoryBytes = guest.GetPeakMemoryBytes()
	return stats
}

// Returns the paths relative to the workspace root that should be copied back
// to the action workspace directory after execution has completed.
//
// For performance reasons, we only extract the action's declared outputs,
// unless the action is running with preserve-workspace=true.
func workspacePathsToExtract(task *repb.ExecutionTask) []string {
	if platform.IsTrue(platform.FindEffectiveValue(task, platform.PreserveWorkspacePropertyName)) {
		return []string{"/"}
	}

	// Special files
	// TODO: declare this list as a constant somewhere?
	paths := []string{
		".BUILDBUDDY_DO_NOT_RECYCLE",
		".BUILDBUDDY_INVALIDATE_SNAPSHOT",
	}

	// Declared paths
	paths = append(paths, task.GetCommand().GetOutputDirectories()...)
	paths = append(paths, task.GetCommand().GetOutputFiles()...)
	paths = append(paths, task.GetCommand().GetOutputPaths()...)

	return paths
}

// defaultGuestKernelVersion returns the guest kernel version used to boot new VMs.
func (c *FirecrackerContainer) defaultGuestKernelVersion() string {
	if c.shouldUpgradeGuestKernel() {
		return c.executorConfig.GuestKernelVersion6_18
	}
	return c.executorConfig.DefaultGuestKernelVersion
}

func (c *FirecrackerContainer) shouldUpgradeGuestKernel() bool {
	return c.executorConfig.GuestKernelImagePath6_18 != "" && slices.Contains(c.task.Experiments, "upgrade-fc-guest-kernel")
}

func snapshotReadPolicy(task *repb.ExecutionTask) (string, error) {
	policy := platform.FindEffectiveValue(task, platform.SnapshotReadPolicyPropertyName)
	switch policy {
	case "":
		// By default, prefer local snapshots.
		return platform.ReadLocalSnapshotFirst, nil
	case platform.ReadLocalSnapshotOnly, platform.ReadLocalSnapshotFirst, platform.AlwaysReadNewestSnapshot:
		return policy, nil
	default:
		return "", status.InvalidArgumentErrorf("invalid snapshot read policy %s", policy)
	}
}
