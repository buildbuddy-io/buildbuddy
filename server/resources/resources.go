package resources

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/compute/metadata"
	"github.com/aws/aws-sdk-go-v2/feature/ec2/imds"
	"github.com/buildbuddy-io/buildbuddy/server/util/disk"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/flagutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/platform"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/elastic/gosigar"

	scpb "github.com/buildbuddy-io/buildbuddy/proto/scheduler"
)

var (
	customResources   = flag.Slice("executor.custom_resources", []CustomResource{}, "Optional allocatable custom resources. This works similarly to bazel's local_extra_resources flag. Request these resources in exec_properties using the 'resources:<name>': '<value>' syntax. Resource names are case-insensitive.")
	memoryBytes       = flag.Int64("executor.memory_bytes", 0, "Optional maximum memory to allocate to execution tasks (approximate). Cannot set both this option and the SYS_MEMORY_BYTES env var.")
	mmapMemoryBytes   = flag.Int64("executor.mmap_memory_bytes", 10e9, "Maximum memory to be allocated towards mmapped files for Firecracker copy-on-write functionality. This is subtraced from the configured memory_bytes. Has no effect if firecracker is disabled or snapshot sharing is disabled.")
	uffdMmapLRUBytes  = flag.Int64("executor.uffd_mmap_lru_bytes", 0, "Memory for Firecracker memory snapshot chunks kept mapped between UFFD page faults, across all VMs. This is subtracted from the configured memory_bytes. Zero unmaps chunks after every fault. Has no effect if firecracker is disabled or snapshot sharing is disabled.")
	milliCPU          = flag.Int64("executor.millicpu", 0, "Optional maximum CPU milliseconds to allocate to execution tasks (approximate). Cannot set both this option and the SYS_CPU env var.")
	gpuMemoryBytes    = flag.Int64("executor.gpu_memory_bytes", 0, "Optional total GPU memory in bytes across all GPUs available to execution tasks. If unset, this is read from the SYS_GPU_MEMORY_BYTES env var, or else detected from the GPUs on the executor. Cannot set both this option and the SYS_GPU_MEMORY_BYTES env var. Requires executor.gpu_memory_tracking_enabled.")
	diskBytes         = flag.Int64("executor.disk_bytes", 0, "Optional maximum disk bytes to allocate to execution task workspaces (approximate). If unset, this is derived from the capacity of the filesystem holding the build root, scaled by executor.disk_capacity_ratio.")
	diskCapacityRatio = flag.Float64("executor.disk_capacity_ratio", 0.9, "Fraction of the build root filesystem's total capacity to report as assignable to task workspaces. Leaves headroom for the OS, the local filecache, and root-reserved blocks. Ignored if executor.disk_bytes is set.")
	zoneOverride      = flag.String("zone_override", "", "A value that will override the auto-detected zone. Ignored if empty")
)

const (
	cpuEnvVarName       = "SYS_CPU"
	memoryEnvVarName    = "SYS_MEMORY_BYTES"
	gpuMemoryEnvVarName = "SYS_GPU_MEMORY_BYTES"
	nodeNameEnvVarName  = "MY_NODE_NAME"
	hostnameEnvVarName  = "MY_HOSTNAME"
	namespaceEnvVarName = "MY_NAMESPACE"
	podNameEnvVarName   = "MY_POD_NAME"
	portEnvVarName      = "MY_PORT"
	poolEnvVarName      = "MY_POOL"
	podUIDVarName       = "K8S_POD_UID"

	// SYS_MILLICPU is deprecated because it is misnamed - it expects CPU cores
	// rather than CPU-millis as the name implies.
	deprecatedCPUEnvVarName = "SYS_MILLICPU"
)

const (
	ZoneHeader = "zone"
)

var (
	allocatedRAMBytes       int64
	allocatedMmapRAMBytes   int64
	allocatedUFFDMmapBytes  int64
	allocatedCPUMillis      int64
	allocatedGPUMemoryBytes int64
	allocatedDiskBytes      int64
)

var (
	podIDFromCpusetRegexp = regexp.MustCompile(`/kubepods(/.*?)?/pod([a-z0-9\-]{36})/`)
)

func init() {
	// Note: we only read the env/system here because flags aren't yet
	// parsed. The flag values can be picked up by calling
	// resources.Configure() after flag.Parse().
	_ = setSysRAMBytesFromEnvOrSystem()
	_ = setSysMilliCPUCapacityFromEnvOrSystem()
}

func setSysRAMBytesFromEnvOrSystem() error {
	if v := os.Getenv(memoryEnvVarName); v != "" {
		i, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return fmt.Errorf("parse %s: %w", memoryEnvVarName, err)
		}
		allocatedRAMBytes = i
		return nil
	}

	mem := gosigar.Mem{}
	if err := mem.Get(); err != nil {
		return fmt.Errorf("get memory: %w", err)
	}
	allocatedRAMBytes = int64(mem.Total)
	return nil
}

func setSysMilliCPUCapacityFromEnvOrSystem() error {
	if v := os.Getenv(deprecatedCPUEnvVarName); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return fmt.Errorf("parse %s: %w", deprecatedCPUEnvVarName, err)
		}
		allocatedCPUMillis = int64(f * 1000)
		return nil
	}

	if v := os.Getenv(cpuEnvVarName); v != "" {
		millis, err := ParseCPU(v)
		if err != nil {
			return fmt.Errorf("parse %s: %w", cpuEnvVarName, err)
		}
		allocatedCPUMillis = int64(millis)
		return nil
	}

	cpuList := gosigar.CpuList{}
	if err := cpuList.Get(); err != nil {
		return fmt.Errorf("get CPU list: %w", err)
	}
	numCores := len(cpuList.List)
	allocatedCPUMillis = int64(numCores * 1000)
	return nil
}

// ParseCPU parses a CPU string like "1.5" (fractional core count) or "1500m"
// (milli-CPU) and returns the amount in milli-CPU.
func ParseCPU(v string) (cpuMillis int64, _ error) {
	if s, ok := strings.CutSuffix(v, "m"); ok {
		// Parse as milli-CPU
		m, err := strconv.Atoi(s)
		if err != nil {
			return 0, fmt.Errorf("invalid milli-CPU count: parse int: %w", err)
		}
		return int64(m), nil
	}

	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid CPU core count: parse float: %w", err)
	}
	// Reject values that don't fit in int64 milliCPU. Converting them would
	// overflow, with a result that differs between platforms.
	if math.IsNaN(f) || math.Abs(f) > math.MaxInt64/1000 {
		return 0, fmt.Errorf("invalid CPU core count %q", v)
	}

	return int64(f * 1000), nil
}

func Configure(mmapLRUEnabled bool) error {
	if *memoryBytes > 0 {
		if os.Getenv(memoryEnvVarName) != "" {
			return status.InvalidArgumentErrorf("Only one of the 'executor.memory_bytes' config option and 'SYS_MEMORY_BYTES' environment variable may be set")
		}
		allocatedRAMBytes = *memoryBytes
	} else {
		// If flag is not set, fall back to env var, or total memory.
		if err := setSysRAMBytesFromEnvOrSystem(); err != nil {
			return fmt.Errorf("configure memory: %w", err)
		}
	}
	if *milliCPU > 0 {
		if os.Getenv(cpuEnvVarName) != "" {
			return status.InvalidArgumentErrorf("Only one of the 'executor.millicpu' config option and '%s' environment variable may be set", cpuEnvVarName)
		}
		if os.Getenv(deprecatedCPUEnvVarName) != "" {
			return status.InvalidArgumentErrorf("Only one of the 'executor.millicpu' config option and '%s' environment variable may be set", deprecatedCPUEnvVarName)
		}
		allocatedCPUMillis = *milliCPU
	} else {
		// If flag is not set, fall back to env var, or available cores.
		if err := setSysMilliCPUCapacityFromEnvOrSystem(); err != nil {
			return fmt.Errorf("configure CPU: %w", err)
		}
	}

	allocatedUFFDMmapBytes = 0
	if mmapLRUEnabled {
		// Check for too little or too much mmap memory.
		if *mmapMemoryBytes < 64*1024*1024 || *mmapMemoryBytes > allocatedRAMBytes {
			return status.InvalidArgumentErrorf("invalid mmap_memory_bytes %d (must be >= 64MB and <= allocated memory bytes %d)", *mmapMemoryBytes, allocatedRAMBytes)
		}
		allocatedMmapRAMBytes = *mmapMemoryBytes
		allocatedRAMBytes -= allocatedMmapRAMBytes
		if *uffdMmapLRUBytes < 0 || *uffdMmapLRUBytes > allocatedRAMBytes {
			return status.InvalidArgumentErrorf("invalid uffd_mmap_lru_bytes %d (must be >= 0 and <= %d bytes remaining after mmap_memory_bytes)", *uffdMmapLRUBytes, allocatedRAMBytes)
		}
		allocatedUFFDMmapBytes = *uffdMmapLRUBytes
		allocatedRAMBytes -= allocatedUFFDMmapBytes
	}

	// Note: disk capacity is configured separately via ConfigureDiskCapacity,
	// which must run after the build root directory exists.
	allocatedDiskBytes = *diskBytes

	for _, r := range *customResources {
		if r.Name == platform.BazelCPUResourceName || r.Name == platform.BazelMemoryResourceName {
			log.Warningf("executor.custom_resources registers %q, but the %q exec property is now interpreted as a task size estimate and no longer claims a custom resource. Rename this resource if tasks should still be gated on it.",
				r.Name, "resources:"+r.Name)
		}
	}

	log.Debugf("Set allocatedRAMBytes to %d", allocatedRAMBytes)
	log.Debugf("Set allocatedCPUMillis to %d", allocatedCPUMillis)

	return nil
}

// GPUMemoryDetector detects the total GPU memory capacity of the executor.
// This interface exists since the GPU package is currently an enterprise dep
// and also has transitive enterprise deps.
type GPUMemoryDetector interface {
	GetTotalGPUMemoryBytes() (int64, error)
}

// ConfigureGPU sets the GPU memory capacity available to execution tasks from
// the executor.gpu_memory_bytes flag, the SYS_GPU_MEMORY_BYTES env var, or the
// detector, in that order. A nil detector means GPU memory tracking is
// disabled. Any configured capacity is then rejected rather than ignored,
// because for now GPU memory is only scheduled on executors that also measure
// it.
func ConfigureGPU(detector GPUMemoryDetector) error {
	if *gpuMemoryBytes < 0 {
		return status.InvalidArgumentErrorf("executor.gpu_memory_bytes must not be negative (got %d)", *gpuMemoryBytes)
	}
	if detector == nil {
		if *gpuMemoryBytes > 0 || os.Getenv(gpuMemoryEnvVarName) != "" {
			return status.InvalidArgumentErrorf("executor.gpu_memory_bytes and %s require GPU memory tracking (executor.gpu_memory_tracking_enabled)", gpuMemoryEnvVarName)
		}
		allocatedGPUMemoryBytes = 0
		return nil
	}
	if *gpuMemoryBytes > 0 {
		if os.Getenv(gpuMemoryEnvVarName) != "" {
			return status.InvalidArgumentErrorf("Only one of the 'executor.gpu_memory_bytes' config option and '%s' environment variable may be set", gpuMemoryEnvVarName)
		}
		allocatedGPUMemoryBytes = *gpuMemoryBytes
		return nil
	}
	if v := os.Getenv(gpuMemoryEnvVarName); v != "" {
		i, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return fmt.Errorf("parse %s: %w", gpuMemoryEnvVarName, err)
		}
		if i < 0 {
			return status.InvalidArgumentErrorf("%s must not be negative (got %d)", gpuMemoryEnvVarName, i)
		}
		allocatedGPUMemoryBytes = i
		return nil
	}
	total, err := detector.GetTotalGPUMemoryBytes()
	if err != nil {
		return fmt.Errorf("detect total GPU memory: %w", err)
	}
	allocatedGPUMemoryBytes = total
	log.Debugf("Set allocatedGPUMemoryBytes to %d (detected)", allocatedGPUMemoryBytes)
	return nil
}

// ConfigureDiskCapacity sets the disk capacity reported as assignable to task
// workspaces. If executor.disk_bytes is set, that value is used directly.
// Otherwise the capacity is derived from the total size of the filesystem
// holding buildRoot, scaled by executor.disk_capacity_ratio.
//
// This is separate from Configure because it needs the build root to exist.
func ConfigureDiskCapacity(buildRoot string) error {
	if *diskBytes > 0 {
		allocatedDiskBytes = *diskBytes
		log.Debugf("Set allocatedDiskBytes to %d (from executor.disk_bytes)", allocatedDiskBytes)
		return nil
	}
	if *diskCapacityRatio <= 0 || *diskCapacityRatio > 1 {
		return status.InvalidArgumentError("executor.disk_capacity_ratio must be in (0, 1]")
	}
	du, err := disk.GetDirUsage(buildRoot)
	if err != nil {
		return fmt.Errorf("get disk usage for build root %q: %w", buildRoot, err)
	}
	allocatedDiskBytes = int64(float64(du.TotalBytes) * *diskCapacityRatio)
	log.Debugf("Set allocatedDiskBytes to %d (%.2f of %d total bytes on %q)",
		allocatedDiskBytes, *diskCapacityRatio, du.TotalBytes, buildRoot)
	return nil
}

// GetSysTotalRAMBytes returns the total system memory. Note that in a
// container this reflects the host, not the container's cgroup.
func GetSysTotalRAMBytes() (int64, error) {
	mem := gosigar.Mem{}
	if err := mem.Get(); err != nil {
		return 0, fmt.Errorf("get memory info: %w", err)
	}
	return int64(mem.Total), nil
}

// GetSysFreeRAMBytes returns the system memory available to new workloads,
// including reclaimable page cache (MemAvailable from /proc/meminfo), not
// strictly free memory. Note that in a container this reflects the host, not
// the container's cgroup.
func GetSysFreeRAMBytes() (int64, error) {
	mem := gosigar.Mem{}
	if err := mem.Get(); err != nil {
		return 0, fmt.Errorf("get memory info: %w", err)
	}
	return int64(mem.ActualFree), nil
}

func GetAllocatedRAMBytes() int64 {
	return allocatedRAMBytes
}

func GetAllocatedMmapRAMBytes() int64 {
	return allocatedMmapRAMBytes
}

// GetAllocatedUFFDMmapRAMBytes returns the memory reserved for memory snapshot
// chunks kept mapped between UFFD page faults.
func GetAllocatedUFFDMmapRAMBytes() int64 {
	return allocatedUFFDMmapBytes
}

func GetAllocatedCPUMillis() int64 {
	return allocatedCPUMillis
}

// GetAllocatedGPUMemoryBytes returns the total GPU memory available to execution
// tasks across all GPUs. A value of 0 means no GPU memory is available.
func GetAllocatedGPUMemoryBytes() int64 {
	return allocatedGPUMemoryBytes
}

// GetAllocatedDiskBytes returns the disk capacity allocated to task workspaces,
// or 0 if it could not be determined (in which case disk should not be used as
// a scheduling constraint).
func GetAllocatedDiskBytes() int64 {
	return allocatedDiskBytes
}

// Struct version of scpb.CustomResource (for YAML configuration).
type CustomResource struct {
	Name             string  `yaml:"name" json:"name"`
	Value            float64 `yaml:"value" json:"value"`
	Parent           string  `yaml:"parent" json:"parent"`
	ParentAccounting string  `yaml:"parent_accounting" json:"parent_accounting"`
}

func GetAllocatedCustomResources() ([]*scpb.CustomResource, error) {
	out := make([]*scpb.CustomResource, 0, len(*customResources))
	for _, r := range *customResources {
		// Bazel doesn't support custom resource names that contain periods:
		// https://github.com/bazelbuild/bazel/issues/27911
		if strings.Contains(r.Name, ".") {
			return []*scpb.CustomResource{}, status.InvalidArgumentError("Custom resource names may not contain periods")
		}
		out = append(out, &scpb.CustomResource{
			Name:  strings.ToLower(r.Name),
			Value: float32(r.Value),
		})
	}
	return out, nil
}

// CustomResourceParent describes how a child's usage is charged to its parent.
type CustomResourceParent struct {
	Name       string
	Accounting string
}

const (
	ParentAccountingSum  = "sum"
	ParentAccountingCeil = "ceil"
)

func GetCustomResourceParentMap() (map[string]CustomResourceParent, error) {
	configured := make(map[string]CustomResource, len(*customResources))
	for _, r := range *customResources {
		configured[r.Name] = r
	}

	parentByChild := make(map[string]CustomResourceParent)
	for _, r := range *customResources {
		if r.Parent == "" {
			if r.ParentAccounting != "" {
				return nil, status.InvalidArgumentErrorf("Custom resource %q sets parent_accounting without a parent", r.Name)
			}
			continue
		}
		parent, ok := configured[r.Parent]
		if !ok {
			return nil, status.InvalidArgumentErrorf("Custom resource %q parent %q is not configured", r.Name, r.Parent)
		}
		if r.Parent == r.Name {
			return nil, status.InvalidArgumentErrorf("Custom resource %q cannot be its own parent", r.Name)
		}
		if parent.Parent != "" {
			return nil, status.InvalidArgumentErrorf("Custom resource %q parent %q cannot itself have a parent", r.Name, r.Parent)
		}
		if r.ParentAccounting == "" {
			r.ParentAccounting = ParentAccountingSum
		}
		if r.ParentAccounting != ParentAccountingSum && r.ParentAccounting != ParentAccountingCeil {
			return nil, status.InvalidArgumentErrorf("Custom resource %q has unsupported parent_accounting %q", r.Name, r.ParentAccounting)
		}
		parentByChild[r.Name] = CustomResourceParent{Name: r.Parent, Accounting: r.ParentAccounting}
	}
	return parentByChild, nil
}

func GetK8sNodeName() string {
	return os.Getenv(nodeNameEnvVarName)
}

func GetPoolName() string {
	return os.Getenv(poolEnvVarName)
}

func GetArch() string {
	return runtime.GOARCH
}

func GetOSFamily() string {
	return runtime.GOOS
}

func GetOSDisplayName() string {
	switch runtime.GOOS {
	case "darwin":
		name, err := exec.Command("sw_vers", "-productName").Output()
		if err != nil {
			log.Warningf("Error getting operating system display name: %v", err)
			break
		}
		version, err := exec.Command("sw_vers", "-productVersion").Output()
		if err != nil {
			log.Warningf("Error getting operating system display name: %v", err)
			break
		}
		return strings.TrimSpace(string(name)) + " " + strings.TrimSpace(string(version))
	case "linux":
		f, err := os.Open("/etc/os-release")
		if err != nil {
			log.Warningf("Error getting operating system display name: %v", err)
			break
		}
		s := bufio.NewScanner(f)
		for s.Scan() {
			line := s.Text()
			if name, ok := strings.CutPrefix(line, "PRETTY_NAME="); ok {
				name = strings.Trim(name, "\"")
				return strings.TrimSpace(name)
			}
		}
		log.Warning("Error getting operating system display name: PRETTY_NAME not found in /etc/os-release")
	case "windows":
		// Calling PowerShell 7 (or newer) which include OS information.
		name, err := exec.Command("pwsh", "-Command", "$PSVersionTable.OS").Output()
		if err != nil {
			log.Warningf("Error getting operating system display name: %v", err)
			break
		}
		return strings.TrimSpace(string(name))
	}
	return runtime.GOOS
}

func GetMyHostname() (string, error) {
	if v := os.Getenv(hostnameEnvVarName); v != "" {
		// Strip brackets from IPv6 literals like "[::1]" so callers can
		// safely use net.JoinHostPort.
		if strings.HasPrefix(v, "[") && strings.HasSuffix(v, "]") {
			v = v[1 : len(v)-1]
		}
		return v, nil
	}
	return os.Hostname()
}

func GetMyPort() (int32, error) {
	portStr := ""
	if v := os.Getenv(portEnvVarName); v != "" {
		portStr = v
	} else if p, err := flagutil.GetDereferencedValue[int]("grpc_port"); err == nil {
		portStr = strconv.Itoa(p)
	}
	i, err := strconv.ParseInt(portStr, 10, 32)
	if err != nil {
		return 0, err
	}
	return int32(i), nil
}

// GetZone returns the zone this process runs in: the zone_override flag if
// set, else the GCE zone (e.g. "us-west1-b") or the EC2 availability zone
// (e.g. "us-west-2a"), or "" if neither can be determined.
//
// Zones are only comparable within one deployment. GCE zone names are
// global, but AWS maps availability zone names to physical zones
// independently per account, so "us-west-2a" in two accounts is generally
// two different zones. The account-independent AZ IDs (e.g. "usw2-az1")
// would avoid that, but callers only compare zones among peers in one
// account, and the name is what appears in the AWS console and in metrics.
func GetZone() string {
	if *zoneOverride != "" {
		return *zoneOverride
	}
	if metadata.OnGCE() {
		if z, err := metadata.Zone(); err == nil {
			return z
		}
		return ""
	}
	return awsZone()
}

// awsZone is the EC2 availability zone, or "" off EC2 or if the lookup fails.
var awsZone = sync.OnceValue(func() string {
	if !onEC2() {
		return ""
	}
	z, err := ec2AvailabilityZone()
	if err != nil {
		log.Warningf("Failed to get availability zone from EC2 instance metadata: %s", err)
		return ""
	}
	return z
})

// onEC2 reports whether this is a (Nitro-based) EC2 instance, per
// https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/identify_ec2_instances.html.
// It only reads sysfs, so unlike metadata.OnGCE it cannot hang on a host
// where the metadata service address is unroutable.
func onEC2() bool {
	b, err := os.ReadFile("/sys/class/dmi/id/sys_vendor")
	return err == nil && strings.TrimSpace(string(b)) == "Amazon EC2"
}

// ec2AvailabilityZone reads the zone from the EC2 instance metadata service.
func ec2AvailabilityZone() (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client := imds.New(imds.Options{})
	out, err := client.GetMetadata(ctx, &imds.GetMetadataInput{Path: "placement/availability-zone"})
	if err != nil {
		return "", err
	}
	defer out.Content.Close()
	b, err := io.ReadAll(out.Content)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(b)), nil
}

func GetK8sNamespace() string {
	return os.Getenv(namespaceEnvVarName)
}

func GetK8sPodName() string {
	return os.Getenv(podNameEnvVarName)
}

func GetK8sPodUID() (string, error) {
	if podID := os.Getenv(podUIDVarName); podID != "" {
		return podID, nil
	}
	if _, err := os.Stat("/proc/1/cpuset"); err != nil {
		if os.IsNotExist(err) {
			return "", nil
		}
		return "", err
	}
	buf, err := os.ReadFile("/proc/1/cpuset")
	if err != nil {
		return "", err
	}
	cpuset := string(buf)
	if m := podIDFromCpusetRegexp.FindStringSubmatch(cpuset); m != nil {
		return m[2], nil
	}
	return "", nil
}
