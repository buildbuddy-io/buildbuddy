// Package platform provides the basic data model for platform properties that
// are accepted by BuildBuddy. It mostly provides a Go representation of the
// Platform.Properties proto (from remote_execution.proto), as well as the
// related parsing and validation logic.
//
// For executor-specific platform handling, see the executorplatform package.
package platform

import (
	"cmp"
	"context"
	"encoding/base64"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protojson"

	fcpb "github.com/buildbuddy-io/buildbuddy/proto/firecracker"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	scpb "github.com/buildbuddy-io/buildbuddy/proto/scheduler"
	units "github.com/docker/go-units"
)

const (
	// CIRunnerExecutableBaseName is the platform-independent CI runner binary name.
	CIRunnerExecutableBaseName = "buildbuddy_ci_runner"

	// BuildBuddy ubuntu images. When adding images here, also update
	// the image aliases in enterprise/server/workflow/service/service.go
	Ubuntu16_04Image = "gcr.io/flame-public/executor-docker-default:enterprise-v1.6.0"
	Ubuntu20_04Image = "gcr.io/flame-public/rbe-ubuntu20-04@sha256:09261f2019e9baa7482f7742cdee8e9972a3971b08af27363a61816b2968f622"
	Ubuntu22_04Image = "gcr.io/flame-public/rbe-ubuntu22-04@sha256:c3ea6288672add20a50fafbbeba27752731b24fe6cd4d20bac6c755a0619cc80"
	Ubuntu24_04Image = "gcr.io/flame-public/rbe-ubuntu24-04@sha256:be9853fc45092d2cf2bda3abed30d22182881659a50bf35c7125161d7cfc8a75"

	Ubuntu18_04WorkflowsImage = "gcr.io/flame-public/buildbuddy-ci-runner@sha256:8cf614fc4695789bea8321446402e7d6f84f6be09b8d39ec93caa508fa3e3cfc"
	Ubuntu20_04WorkflowsImage = "gcr.io/flame-public/rbe-ubuntu20-04-workflows@sha256:ba28945426fcdf4310f18e8a8e3c47af670bdcf9ba76bd76b269898c0579089e"
	// Images from 22.04+ do not have separate images for workflows.
	Ubuntu22_04WorkflowsImage = Ubuntu22_04Image
	Ubuntu24_04WorkflowsImage = Ubuntu24_04Image

	// DeprecatedOverrideHeaderPrefix is a prefix used to override platform
	// props via remote headers. The property name immediately follows the
	// prefix in the header key, and the header value is used as the property
	// value.
	//
	// Example header:
	//     x-buildbuddy-platform.container-registry-username: _json_key
	//
	// Deprecated: Use OverrideHeader instead. Headers with this prefix are
	// still accepted because existing clients send them, but OverrideHeader
	// takes precedence if both set the same property.
	DeprecatedOverrideHeaderPrefix = "x-buildbuddy-platform."

	// OverrideHeader is a header used to override platform props via remote
	// headers, where each header value has the form NAME=VALUE. Unlike
	// DeprecatedOverrideHeaderPrefix, it supports property names containing
	// characters that are not allowed in gRPC header keys, such as
	// "resources:foo". Bazel crashes if a --remote_header key contains these
	// characters.
	//
	// If both headers set the same property, the value from OverrideHeader
	// takes precedence. If OverrideHeader sets a property more than once, the
	// last value takes precedence.
	//
	// Example header:
	//     x-buildbuddy-platform: resources:foo=1
	OverrideHeader = "x-buildbuddy-platform"

	poolPropertyName = "Pool"

	originalPoolPropertyName = "OriginalPool"

	// DefaultPoolValue is the value for the "Pool" platform property that selects
	// the default executor pool for remote execution.
	DefaultPoolValue = "default"

	ContainerImagePropertyName = "container-image"
	DockerPrefix               = "docker://"

	containerRegistryUsernamePropertyName = "container-registry-username"
	containerRegistryPasswordPropertyName = "container-registry-password"
	containerRegistryBypassPropertyName   = "container-registry-bypass"
	useOCIFetcherPropertyName             = "use-oci-fetcher"

	// container-image prop value which behaves the same way as if the prop were
	// empty or unset.
	unsetContainerImageVal = "none"

	recycleRunnerPropertyName = "recycle-runner"
	// dockerReuse is treated as an alias for recycle-runner.
	dockerReusePropertyName = "dockerReuse"

	RunnerRecyclingKey                  = "runner-recycling-key"
	RunnerRecyclingMaxWaitPropertyName  = "runner-recycling-max-wait"
	runnerCrashedExitCodesPropertyName  = "runner-crashed-exit-codes"
	transientErrorExitCodes             = "transient-error-exit-codes"
	AllowRemoteSnapshotsPropertyName    = "allow-remote-snapshots"
	EnableUniversalSnapshotPropertyName = "allow-universal-snapshot"
	SnapshotSavePolicyPropertyName      = "remote-snapshot-save-policy"
	SnapshotReadPolicyPropertyName      = "snapshot-read-policy"
	SkipLocalSnapshotSavePropertyName   = "skip-local-snapshot-save"
	SkipRemoteSnapshotSavePropertyName  = "skip-remote-snapshot-save"
	// Warning: Do not manually set the `snapshot-salt` property. It may be automatically overwritten by the server.
	SnapshotSaltPropertyName                 = "snapshot-salt"
	MaxStaleFallbackSnapshotAgePropertyName  = "max-stale-fallback-snapshot-age"
	MinTimeBetweenSnapshotWritesPropertyName = "min-time-between-snapshot-writes"
	PreserveWorkspacePropertyName            = "preserve-workspace"
	overlayfsWorkspacePropertyName           = "overlayfs-workspace"
	cleanWorkspaceInputsPropertyName         = "clean-workspace-inputs"
	persistentWorkerPropertyName             = "persistent-workers"
	PersistentWorkerKeyPropertyName          = "persistentWorkerKey"
	persistentWorkerProtocolPropertyName     = "persistentWorkerProtocol"
	WorkflowIDPropertyName                   = "workflow-id"
	WorkloadIsolationPropertyName            = "workload-isolation-type"
	VFSPrefetchModePropertyName              = "vfs-prefetch-mode"
	initDockerdPropertyName                  = "init-dockerd"
	enableDockerdTCPPropertyName             = "enable-dockerd-tcp"
	enableVFSPropertyName                    = "enable-vfs"
	HostedBazelAffinityKeyPropertyName       = "hosted-bazel-affinity-key"
	UseSelfHostedExecutorsPropertyName       = "use-self-hosted-executors"
	disableMeasuredTaskSizePropertyName      = "debug-disable-measured-task-size"
	disablePredictedTaskSizePropertyName     = "debug-disable-predicted-task-size"
	extraArgsPropertyName                    = "extra-args"
	EnvOverridesPropertyName                 = "env-overrides"
	EnvOverridesBase64PropertyName           = "env-overrides-base64"
	SecretEnvOverridesPropertyName           = "secret-env-overrides"
	SecretEnvOverridesBase64PropertyName     = "secret-env-overrides-base64"
	IncludeSecretsPropertyName               = "include-secrets"
	EnvSecretsPropertyName                   = "env-secrets"
	DefaultTimeoutPropertyName               = "default-timeout"
	TerminationGracePeriodPropertyName       = "termination-grace-period"
	SnapshotKeyOverridePropertyName          = "snapshot-key-override"
	RetryPropertyName                        = "retry"
	PersistentVolumesPropertyName            = "persistent-volumes"
	execrootPathPropertyName                 = "execroot-path"

	// RunUnderPropertyName specifies a wrapper command to run the action
	// under. The value is shell-tokenized and the resulting tokens are
	// prepended to the command arguments, so the original executable becomes
	// the first argument of the wrapper.
	//
	// The path to the wrapper must be either relative to the execroot or
	// absolute.
	//
	// When using exec_properties in a BUILD file, use "test.run-under" to
	// restrict this property to test actions only.
	RunUnderPropertyName = "run-under"

	OperatingSystemPropertyName = "OSFamily"
	LinuxOperatingSystemName    = "linux"
	defaultOperatingSystemName  = LinuxOperatingSystemName
	DarwinOperatingSystemName   = "darwin"
	// macOSOperatingSystemName is the spelling of DarwinOperatingSystemName
	// standardized by the REAPI platform lexicon.
	macOSOperatingSystemName   = "macos"
	WindowsOperatingSystemName = "windows"

	CPUArchitecturePropertyName = "Arch"
	AMD64ArchitectureName       = "amd64"
	ARM64ArchitectureName       = "arm64"
	defaultCPUArchitecture      = AMD64ArchitectureName

	// InstructionSetArchitecturePropertyName is the property standardized by
	// the REAPI platform lexicon to request a CPU architecture. It is an
	// alternative to the Arch property.
	InstructionSetArchitecturePropertyName = "ISA"

	DockerInitPropertyName = "dockerInit"
	DockerUserPropertyName = "dockerUser"
	// Using the property defined here: https://github.com/bazelbuild/bazel-toolchains/blob/v5.1.0/rules/exec_properties/exec_properties.bzl#L164
	dockerRunAsRootPropertyName = "dockerRunAsRoot"
	// Using the property defined here: https://github.com/bazelbuild/bazel-toolchains/blob/v5.1.0/rules/exec_properties/exec_properties.bzl#L156
	dockerNetworkPropertyName = "dockerNetwork"

	// ShmSizePropertyName specifies the size of the /dev/shm tmpfs mount for OCI
	// containers. Values are parsed as byte sizes, such as "1GB" or "1MB".
	ShmSizePropertyName = "shm-size"

	// Whether external network access should be enabled. Valid values are:
	// - "off": no network access
	// - "external": network access via a network namespace routed thru the host
	//
	// By default, this property is not set. If it is set, its value always
	// applies (even if "dockerNetwork" is set). If this property is not set,
	// the isolated action's network settings will be applied from the
	// "dockerNetwork" platform property EXCEPT for Firecracker actions which
	// will have "external" network access (for backwards compatibility).
	networkPropertyName = "network"

	// NetworkEnableIPv6PropertyName specifies whether Firecracker guests should
	// boot with IPv6 enabled, and whether OCI containers using userspace
	// networking get an IPv6 address.
	NetworkEnableIPv6PropertyName = "network-enable-ipv6"

	UseGenericSnapshotPropertyName = "use-generic-snapshot"

	// A BuildBuddy Compute Unit is defined as 1 cpu and 2.5GB of memory.
	EstimatedComputeUnitsPropertyName = "EstimatedComputeUnits"

	// EstimatedFreeDiskPropertyName specifies how much "scratch space" beyond the
	// input files a task requires to be able to function. This is useful for
	// managed Bazel + Firecracker because for Firecracker we need to decide ahead
	// of time how big the workspace filesystem is going to be, and managed Bazel
	// requires a relatively large amount of free space compared to typical actions.
	EstimatedFreeDiskPropertyName = "EstimatedFreeDiskBytes"

	EstimatedCPUPropertyName    = "EstimatedCPU"
	EstimatedMemoryPropertyName = "EstimatedMemory"

	// Property name prefix indicating a custom resource assignment.
	customResourcePrefix = "resources:"

// If you add a container type, also add it to KnownContainerTypes
)

const (
	VFSPrefetchModeAll  = "all"
	VFSPrefetchModeNone = "none"
)

// KnownContainerTypes are all the types that are currently supported, or were
// previously supported.
var KnownContainerTypes []ContainerType = []ContainerType{BareContainerType, PodmanContainerType, DockerContainerType, FirecrackerContainerType, OCIContainerType, SandboxContainerType}

// CoerceContainerType returns t if it's empty or in KnownContainerTypes.
// Otherwise it returns "Unknown". It returns true only if t is known.
func CoerceContainerType(t string) (string, bool) {
	if t == "" {
		return "", false
	}
	if slices.Contains(KnownContainerTypes, ContainerType(t)) {
		return t, true
	}
	return "unknown", false
}

// PoolType represents the user's requested executor pool type for an executed
// action.
type PoolType int

const (
	PoolTypeDefault    PoolType = 1 // Respect org preference.
	PoolTypeShared     PoolType = 2 // Use shared executors.
	PoolTypeSelfHosted PoolType = 3 // Use self-hosted executors.
)

// Values for platform.SnapshotSavePolicyPropertyName
const (
	// Every run will save a snapshot.
	AlwaysSaveSnapshot = "always"
	// Only the first run on a non-default ref will save a snapshot.
	// All runs on default refs will save a snapshot.
	OnlySaveFirstNonDefaultSnapshot = "first-non-default-ref"
	// Default. Will only save a snapshot on a non-default ref if there are no
	// snapshots available. If there is a fallback default snapshot, still will not save
	// a snapshot.
	// All runs on default refs will save a snapshot.
	OnlySaveNonDefaultSnapshotIfNoneAvailable = "none-available"
	// Never save a snapshot, remote or local, on any ref.
	NeverSaveSnapshot = "never"
)

// Values for platform.SnapshotReadPolicyPropertyName:
const (
	// Every run will use the newest snapshot available.
	// For snapshots that are only cached locally (i.e. depending on the remote
	// snapshot save policy), a local manifest will be used.
	// For snapshots that are cached remotely, a remote manifest will be used,
	// to guarantee that newer snapshots from other executors are considered.
	AlwaysReadNewestSnapshot = "newest"
	// If a local manifest exists, the local snapshot should be used, even if
	// there is a newer manifest for the snapshot key available in the
	// remote cache.
	ReadLocalSnapshotFirst = "local-first"
	// Only local snapshots should be used.
	ReadLocalSnapshotOnly = "local-only"
)

// Properties represents the platform properties parsed from a command.
type Properties struct {
	OS                        string
	Arch                      string
	Pool                      string
	PoolType                  PoolType
	EstimatedComputeUnits     float64
	EstimatedMilliCPU         int64
	EstimatedMemoryBytes      int64
	EstimatedFreeDiskBytes    int64
	CustomResources           []*scpb.CustomResource
	ContainerImage            string
	ContainerRegistryUsername string
	ContainerRegistryPassword string
	WorkloadIsolationType     string
	DockerForceRoot           bool
	DockerInit                bool
	DockerUser                string
	DockerNetwork             string
	ExecrootPath              string
	Network                   string
	NetworkEnableIPv6         bool

	// ShmSizeBytes is the requested size of the /dev/shm tmpfs mount.
	ShmSizeBytes           *int64
	UseGenericSnapshot     bool
	RecycleRunner          bool
	RunnerRecyclingMaxWait time.Duration

	// Exit codes indicating a runner crashed and should not be recycled since
	// it may be corrupted in some way.
	RunnerCrashedExitCodes []int

	// Exit codes that should be translated to an Unavailable gRPC error so that
	// they can be retried automatically by the client.
	TransientErrorExitCodes []int

	EnableVFS       bool
	VFSPrefetchMode string
	IncludeSecrets  bool
	// EnvSecrets is a list of specific secret names to inject as env vars.
	// Takes precedence over IncludeSecrets for targeted injection.
	EnvSecrets []string

	// OriginalPool can be set to inform BuildBuddy about the original pool name
	// from another remote execution platform. This allows configuring task
	// sizing/routing based on the original pool name without needing to create
	// dedicated executor pools with each original pool name.
	OriginalPool string

	// DefaultTimeout specifies a remote action timeout to be used if
	// `action.Timeout` is unset. This works around an issue that bazel does not
	// have a way to set timeouts on regular build actions.
	DefaultTimeout time.Duration

	// TerminationGracePeriod is the time to wait between terminating a remote
	// action due to timeout and forcefully shutting it down.
	// This is the remote analog of Bazel's `--local_termination_grace_seconds`.
	TerminationGracePeriod time.Duration

	// InitDockerd specifies whether to initialize dockerd within the execution
	// environment if it is available in the execution image, allowing Docker
	// containers to be spawned by actions. Only available with
	// `workload-isolation-type=firecracker`.
	InitDockerd bool

	// EnableDockerdTCP specifies whether the dockerd initialized by InitDockerd
	// is started with support for connections over TCP.
	EnableDockerdTCP bool

	// PreserveWorkspace specifies whether to delete all files in the workspace
	// before running each action. If true, all files are kept except for output
	// files and directories.
	PreserveWorkspace bool

	// OverlayfsWorkspace specifies whether the action should use an
	// overlayfs-based copy-on-write filesystem for workspace inputs.
	OverlayfsWorkspace bool

	CleanWorkspaceInputs     string
	PersistentWorker         bool
	PersistentWorkerKey      string
	PersistentWorkerProtocol string
	WorkflowID               string
	HostedBazelAffinityKey   string
	RemoteSnapshotSavePolicy string
	SnapshotReadPolicy       string

	// EnableUniversalSnapshot controls whether a run may resume from, and
	// write to, the "universal" snapshot. It is only ever consulted as a last resort,
	// for remote runs that don't write default branch snapshots and have no other fallback snapshots available.
	//
	// Defaults to true if unset.
	EnableUniversalSnapshot bool

	// DisableMeasuredTaskSize disables measurement-based task sizing, even if
	// it is enabled via flag, and instead uses the default / platform based
	// sizing. Intended for debugging purposes only and should not generally
	// be used.
	// TODO(bduffany): remove this once measured task sizing is battle-tested
	// and this is no longer needed for debugging
	DisableMeasuredTaskSize bool

	// DisablePredictedTaskSize disables model-based task sizing, even if it
	// is enabled via flag, and instead uses the default / platform based
	// sizing.
	DisablePredictedTaskSize bool

	// ExtraArgs contains arguments to append to the action.
	ExtraArgs []string

	// EnvOverrides contains environment variables in the form NAME=VALUE to be
	// applied as overrides to the action.
	EnvOverrides []string

	// SecretEnvOverrides contains environment variables in the form NAME=VALUE to be
	// applied as overrides to the action. These are always redacted in logs/UI.
	SecretEnvOverrides []string

	// OverrideSnapshotKey specifies a snapshot key that the action should start
	// from.
	// Only applies to recyclable firecracker actions.
	OverrideSnapshotKey *fcpb.SnapshotKey

	// Retry determines whether the scheduler should automatically retry
	// transient errors.
	// Should be set to false for non-idempotent commands, and clients should
	// handle more fine-grained retry behavior.
	// This property is ignored for bazel executions, because the bazel client
	// handles retries itself.
	Retry bool

	// Persistent volumes shared across all actions within a group. Requires
	// `executor.enable_persistent_volumes` to be enabled.
	PersistentVolumes []PersistentVolume

	// ContainerRegistryBypass skips pulling images from the container registry
	// and pulls images only from the cache instead. Note that this does not
	// skip cache authentication.
	//
	// This property can only be used by server admins, otherwise the execution
	// request will be rejected.
	ContainerRegistryBypass bool

	// UseOCIFetcher enables using the OCI fetcher service for pulling container
	// images instead of pulling directly from the registry.
	UseOCIFetcher bool

	// RunUnder specifies a wrapper command (shell-tokenized) to prepend to
	// the command arguments. The original executable becomes the first
	// argument of the wrapper. The wrapper path must be relative to the
	// execroot or absolute.
	RunUnder string
}

type PersistentVolume struct {
	name          string
	containerPath string
}

// Name is the name of the persistent volume. The returned value is non-empty
// and contains only alphanumeric characters, hyphens, and underscores.
func (v *PersistentVolume) Name() string {
	return v.name
}

// ContainerPath is the path in the container where the persistent volume is
// mounted. The returned value is guaranteed to be non-empty.
func (v *PersistentVolume) ContainerPath() string {
	return v.containerPath
}

// ContainerType indicates the type of containerization required by an executor.
type ContainerType string

const (
	BareContainerType        ContainerType = "none"
	PodmanContainerType      ContainerType = "podman"
	DockerContainerType      ContainerType = "docker"
	FirecrackerContainerType ContainerType = "firecracker"
	OCIContainerType         ContainerType = "oci"
	SandboxContainerType     ContainerType = "sandbox"
)

// ParseProperties parses the client provided properties into a struct.
//
// Within the executor, the returned properties should only be used *after*
// calling executorplatform.ApplyOverrides.
func ParseProperties(task *repb.ExecutionTask) (*Properties, error) {
	m := map[string]string{}
	for _, prop := range GetProto(task.GetAction(), task.GetCommand()).GetProperties() {
		m[strings.ToLower(prop.GetName())] = strings.TrimSpace(prop.GetValue())
	}
	for _, prop := range task.GetPlatformOverrides().GetProperties() {
		m[strings.ToLower(prop.GetName())] = strings.TrimSpace(prop.GetValue())
	}

	// The architecture may be requested via either Arch or ISA, so it can't be
	// looked up in m. An architecture requested via overrides takes precedence
	// regardless of the property used to request it.
	actionArch, err := RequestedArch(GetProto(task.GetAction(), task.GetCommand()).GetProperties())
	if err != nil {
		return nil, err
	}
	overrideArch, err := RequestedArch(task.GetPlatformOverrides().GetProperties())
	if err != nil {
		return nil, err
	}

	pool := stringProp(m, poolPropertyName, "")
	// Treat the explicit default pool value as empty string
	if pool == DefaultPoolValue {
		pool = ""
	}
	// Runner recycling is enabled if any of the following are true:
	// - recycle-runner is true
	// - dockerReuse is true (supported for compatibility reasons)
	// - persistentWorkerKey is set (persistent workers are implemented using
	//   runner recycling)
	recycleRunner := boolProp(m, recycleRunnerPropertyName, false) ||
		boolProp(m, dockerReusePropertyName, false) ||
		stringProp(m, PersistentWorkerKeyPropertyName, "") != ""
	isolationType := stringProp(m, WorkloadIsolationPropertyName, "")

	vfsEnabled := boolProp(m, enableVFSPropertyName, false)
	vfsPrefetchMode := stringProp(m, VFSPrefetchModePropertyName, VFSPrefetchModeAll)
	switch vfsPrefetchMode {
	case VFSPrefetchModeAll, VFSPrefetchModeNone:
	default:
		return nil, status.InvalidArgumentErrorf("%s is not a valid value for the %q platform property", vfsPrefetchMode, VFSPrefetchModePropertyName)
	}
	envOverrides := stringListProp(m, EnvOverridesPropertyName)
	for _, prop := range stringListProp(m, EnvOverridesBase64PropertyName) {
		b, err := base64.StdEncoding.DecodeString(prop)
		if err != nil {
			return nil, status.InvalidArgumentErrorf("decode env override as base64: %s", err)
		}
		envOverrides = append(envOverrides, string(b))
	}
	if err := validateEnvAssignments(EnvOverridesPropertyName, envOverrides); err != nil {
		return nil, err
	}

	secretEnvOverrides := stringListProp(m, SecretEnvOverridesPropertyName)
	for _, prop := range stringListProp(m, SecretEnvOverridesBase64PropertyName) {
		b, err := base64.StdEncoding.DecodeString(prop)
		if err != nil {
			return nil, status.InvalidArgumentErrorf("decode secret env override as base64: %s", err)
		}
		secretEnvOverrides = append(secretEnvOverrides, string(b))
	}
	if err := validateEnvAssignments(SecretEnvOverridesPropertyName, secretEnvOverrides); err != nil {
		return nil, err
	}

	timeout, err := durationProp(m, DefaultTimeoutPropertyName, 0*time.Second)
	if err != nil {
		return nil, err
	}
	terminationGracePeriod, err := durationProp(m, TerminationGracePeriodPropertyName, 0*time.Second)
	if err != nil {
		return nil, err
	}
	runnerRecyclingMaxWait, err := durationProp(m, RunnerRecyclingMaxWaitPropertyName, 0*time.Second)
	if err != nil {
		return nil, err
	}

	// Parse custom resources
	var customResources []*scpb.CustomResource
	for k, v := range m {
		if after, ok := strings.CutPrefix(k, customResourcePrefix); ok {
			name := after
			value, err := strconv.ParseFloat(v, 32)
			if err != nil {
				return nil, status.InvalidArgumentErrorf("parse execution property %q: value is not a valid float32", k)
			}
			customResources = append(customResources, &scpb.CustomResource{
				Name:  name,
				Value: float32(value),
			})
		}
	}

	poolType := PoolTypeDefault
	if val, ok := m[strings.ToLower(UseSelfHostedExecutorsPropertyName)]; ok {
		if strings.EqualFold(val, "true") {
			poolType = PoolTypeSelfHosted
		} else {
			poolType = PoolTypeShared
		}
	}

	var overrideSnapshotKey *fcpb.SnapshotKey
	if v, ok := m[strings.ToLower(SnapshotKeyOverridePropertyName)]; ok && v != "" {
		key, err := parseSnapshotKeyJSON(v)
		if err != nil {
			return nil, err
		}
		overrideSnapshotKey = key
	}

	persistentVolumes, err := ParsePersistentVolumes(stringListProp(m, PersistentVolumesPropertyName)...)
	if err != nil {
		return nil, err
	}

	snapshotSavePolicy := stringProp(m, SnapshotSavePolicyPropertyName, "")
	switch snapshotSavePolicy {
	case AlwaysSaveSnapshot, OnlySaveFirstNonDefaultSnapshot, OnlySaveNonDefaultSnapshotIfNoneAvailable, NeverSaveSnapshot, "":
	default:
		return nil, status.InvalidArgumentErrorf("%s is not a valid value for the `remote-snapshot-save-policy` platform property", snapshotSavePolicy)
	}

	snapshotReadPolicy := stringProp(m, SnapshotReadPolicyPropertyName, "")
	switch snapshotReadPolicy {
	case AlwaysReadNewestSnapshot, ReadLocalSnapshotFirst, ReadLocalSnapshotOnly, "":
	default:
		return nil, status.InvalidArgumentErrorf("%s is not a valid value for the `snapshot-read-policy` platform property", snapshotReadPolicy)
	}

	var shmSizeBytes *int64
	if shmSizeString := stringProp(m, ShmSizePropertyName, ""); shmSizeString != "" {
		n, err := parseIECBytes(shmSizeString)
		if err != nil || strings.HasPrefix(shmSizeString, "-") || n < 0 {
			return nil, status.InvalidArgumentError("shm-size must be either `0` (for no explicit limit) or a size in bytes like `64k`, `100m`, or `1g`")
		}
		shmSizeBytes = &n
	}

	return &Properties{
		UseGenericSnapshot:        boolProp(m, UseGenericSnapshotPropertyName, false),
		OS:                        NormalizeOS(stringProp(m, OperatingSystemPropertyName, defaultOperatingSystemName)),
		Arch:                      cmp.Or(overrideArch, actionArch, defaultCPUArchitecture),
		Pool:                      strings.ToLower(pool),
		PoolType:                  poolType,
		OriginalPool:              stringProp(m, originalPoolPropertyName, ""),
		EstimatedComputeUnits:     float64Prop(m, EstimatedComputeUnitsPropertyName, 0),
		EstimatedMemoryBytes:      iecBytesProp(m, EstimatedMemoryPropertyName, 0),
		EstimatedMilliCPU:         milliCPUProp(m, EstimatedCPUPropertyName, 0),
		EstimatedFreeDiskBytes:    iecBytesProp(m, EstimatedFreeDiskPropertyName, 0),
		CustomResources:           customResources,
		ContainerImage:            stringProp(m, ContainerImagePropertyName, ""),
		ContainerRegistryUsername: stringProp(m, containerRegistryUsernamePropertyName, ""),
		ContainerRegistryPassword: stringProp(m, containerRegistryPasswordPropertyName, ""),
		WorkloadIsolationType:     isolationType,
		InitDockerd:               boolProp(m, initDockerdPropertyName, false),
		EnableDockerdTCP:          boolProp(m, enableDockerdTCPPropertyName, false),
		DockerForceRoot:           boolProp(m, dockerRunAsRootPropertyName, false),
		DockerInit:                boolProp(m, DockerInitPropertyName, false),
		DockerUser:                stringProp(m, DockerUserPropertyName, ""),
		DockerNetwork:             stringProp(m, dockerNetworkPropertyName, ""),
		ExecrootPath:              stringProp(m, execrootPathPropertyName, ""),
		Network:                   stringProp(m, networkPropertyName, ""),
		NetworkEnableIPv6:         boolProp(m, NetworkEnableIPv6PropertyName, false),
		ShmSizeBytes:              shmSizeBytes,
		RecycleRunner:             recycleRunner,
		DefaultTimeout:            timeout,
		TerminationGracePeriod:    terminationGracePeriod,
		RunnerRecyclingMaxWait:    runnerRecyclingMaxWait,
		EnableVFS:                 vfsEnabled,
		VFSPrefetchMode:           vfsPrefetchMode,
		IncludeSecrets:            boolProp(m, IncludeSecretsPropertyName, false),
		EnvSecrets:                stringListProp(m, EnvSecretsPropertyName),
		PreserveWorkspace:         boolProp(m, PreserveWorkspacePropertyName, false),
		OverlayfsWorkspace:        boolProp(m, overlayfsWorkspacePropertyName, false),
		CleanWorkspaceInputs:      stringProp(m, cleanWorkspaceInputsPropertyName, ""),
		PersistentWorker:          boolProp(m, persistentWorkerPropertyName, false),
		PersistentWorkerKey:       stringProp(m, PersistentWorkerKeyPropertyName, ""),
		PersistentWorkerProtocol:  stringProp(m, persistentWorkerProtocolPropertyName, ""),
		WorkflowID:                stringProp(m, WorkflowIDPropertyName, ""),
		HostedBazelAffinityKey:    stringProp(m, HostedBazelAffinityKeyPropertyName, ""),
		DisableMeasuredTaskSize:   boolProp(m, disableMeasuredTaskSizePropertyName, false),
		DisablePredictedTaskSize:  boolProp(m, disablePredictedTaskSizePropertyName, false),
		ExtraArgs:                 stringListProp(m, extraArgsPropertyName),
		EnvOverrides:              envOverrides,
		SecretEnvOverrides:        secretEnvOverrides,
		OverrideSnapshotKey:       overrideSnapshotKey,
		Retry:                     boolProp(m, RetryPropertyName, true),
		PersistentVolumes:         persistentVolumes,
		SnapshotReadPolicy:        snapshotReadPolicy,
		EnableUniversalSnapshot:   boolProp(m, EnableUniversalSnapshotPropertyName, true),
		RemoteSnapshotSavePolicy:  snapshotSavePolicy,
		ContainerRegistryBypass:   boolProp(m, containerRegistryBypassPropertyName, false),
		UseOCIFetcher:             boolProp(m, useOCIFetcherPropertyName, false),
		RunnerCrashedExitCodes:    intListProp(m, runnerCrashedExitCodesPropertyName),
		TransientErrorExitCodes:   intListProp(m, transientErrorExitCodes),
		RunUnder:                  stringProp(m, RunUnderPropertyName, ""),
	}, nil
}

func validateEnvAssignments(propertyName string, assignments []string) error {
	for _, assignment := range assignments {
		if _, _, ok := strings.Cut(assignment, "="); !ok {
			return status.InvalidArgumentErrorf("%q entries must be NAME=VALUE assignments", propertyName)
		}
	}
	return nil
}

// RemoteHeaderOverrides returns the platform properties that should override
// the command's platform properties.
//
// Each property is returned at most once, so that code which reads the first
// value of a property agrees with code which reads the last value. If both
// OverrideHeader and DeprecatedOverrideHeaderPrefix set a property, the
// OverrideHeader value is returned. If a header sets a property more than once,
// the last value is returned.
func RemoteHeaderOverrides(ctx context.Context) ([]*repb.Platform_Property, error) {
	overrides := &repb.Platform{}
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return overrides.Properties, nil
	}
	mdMap := map[string][]string(md)
	for headerName, headerValues := range mdMap {
		if !strings.HasPrefix(headerName, DeprecatedOverrideHeaderPrefix) {
			continue
		}
		propName := strings.TrimPrefix(headerName, DeprecatedOverrideHeaderPrefix)
		for _, propValue := range headerValues {
			SetValue(overrides, propName, propValue)
		}
	}
	// Set OverrideHeader values last, so that they replace values that were set
	// using DeprecatedOverrideHeaderPrefix.
	for _, override := range md.Get(OverrideHeader) {
		name, value, ok := strings.Cut(override, "=")
		if !ok {
			// Don't include the header value, since it may contain a secret.
			return nil, status.InvalidArgumentErrorf("%s header values must have the form NAME=VALUE", OverrideHeader)
		}
		SetValue(overrides, name, value)
	}

	return overrides.Properties, nil
}

// WithRemoteHeaderOverride sets a remote header for an Execute request that
// overrides the given platform property to the given value. This can be used to
// set platform properties for an execution independently of the cached Action.
func WithRemoteHeaderOverride(ctx context.Context, propertyName, propertyValue string) context.Context {
	// TODO: set OverrideHeader instead, once every app that may receive the
	// request supports it.
	return metadata.AppendToOutgoingContext(ctx, DeprecatedOverrideHeaderPrefix+propertyName, propertyValue)
}

// NormalizeOS returns the name used by BuildBuddy for the given value of the
// OSFamily platform property, which also accepts the spelling standardized by
// the REAPI platform lexicon. An empty value is returned unchanged.
func NormalizeOS(os string) string {
	os = strings.ToLower(strings.TrimSpace(os))
	if os == macOSOperatingSystemName {
		return DarwinOperatingSystemName
	}
	return os
}

// isaArchitectures maps the supported values of the ISA platform property, as
// standardized by the REAPI platform lexicon, to the equivalent values of the
// Arch platform property. The alternative spellings are added to the lexicon
// by https://github.com/bazelbuild/remote-apis/pull/408 since they are the ones
// commonly supported by remote execution services.
var isaArchitectures = map[string]string{
	"x86-64":  AMD64ArchitectureName,
	"x86_64":  AMD64ArchitectureName,
	"arm-a64": ARM64ArchitectureName,
	"arm64":   ARM64ArchitectureName,
	"aarch64": ARM64ArchitectureName,
}

// RequestedArch returns the CPU architecture requested by the given platform
// properties via either the Arch or the ISA platform property, or "" if no
// architecture is requested. An error is returned if the ISA property has an
// unsupported value or if the properties request conflicting architectures.
func RequestedArch(props []*repb.Platform_Property) (string, error) {
	arch := ""
	isaArch, isaValue := "", ""
	for _, prop := range props {
		value := strings.ToLower(strings.TrimSpace(prop.GetValue()))
		if strings.EqualFold(prop.GetName(), CPUArchitecturePropertyName) {
			// Like for any other property, the last value wins.
			arch = value
			continue
		}
		if !strings.EqualFold(prop.GetName(), InstructionSetArchitecturePropertyName) || value == "" {
			continue
		}
		a, ok := isaArchitectures[value]
		if !ok {
			return "", status.InvalidArgumentErrorf("unsupported value %q for platform property %q (supported values: %q)", prop.GetValue(), InstructionSetArchitecturePropertyName, slices.Sorted(maps.Keys(isaArchitectures)))
		}
		if isaArch != "" && isaArch != a {
			return "", status.InvalidArgumentErrorf("platform property %q requests conflicting architectures %q and %q", InstructionSetArchitecturePropertyName, isaValue, value)
		}
		isaArch, isaValue = a, value
	}
	if isaArch == "" {
		return arch, nil
	}
	if arch != "" && arch != isaArch {
		return "", status.InvalidArgumentErrorf("platform properties %q and %q request conflicting architectures %q and %q", CPUArchitecturePropertyName, InstructionSetArchitecturePropertyName, arch, isaValue)
	}
	return isaArch, nil
}

// AddCanonicalOverrides adds platform overrides to the given task that request
// the OS and CPU architecture of the given properties via the canonical values
// of the OSFamily and Arch properties if the task requests them via aliases,
// such as "macos" or the ISA property. This ensures that executors that don't
// support these aliases yet handle the task in the same way.
func AddCanonicalOverrides(task *repb.ExecutionTask, props *Properties) {
	// This mirrors how OS and Arch were parsed before aliases were supported.
	legacyOS := strings.ToLower(cmp.Or(strings.TrimSpace(FindEffectiveValue(task, OperatingSystemPropertyName)), defaultOperatingSystemName))
	legacyArch := strings.ToLower(cmp.Or(strings.TrimSpace(FindEffectiveValue(task, CPUArchitecturePropertyName)), defaultCPUArchitecture))
	if legacyOS == props.OS && legacyArch == props.Arch {
		return
	}
	if task.PlatformOverrides == nil {
		task.PlatformOverrides = &repb.Platform{}
	}
	if legacyOS != props.OS {
		SetValue(task.PlatformOverrides, OperatingSystemPropertyName, props.OS)
	}
	if legacyArch != props.Arch {
		SetValue(task.PlatformOverrides, CPUArchitecturePropertyName, props.Arch)
	}
}

func stringProp(props map[string]string, name string, defaultValue string) string {
	val := props[strings.ToLower(name)]
	if val == "" {
		return defaultValue
	}
	return val
}

func boolProp(props map[string]string, name string, defaultValue bool) bool {
	val := props[strings.ToLower(name)]
	if val == "" {
		return defaultValue
	}
	return strings.EqualFold(val, "true")
}

func int64Prop(props map[string]string, name string, defaultValue int64) int64 {
	val := props[strings.ToLower(name)]
	if val == "" {
		return defaultValue
	}
	i, err := strconv.ParseInt(val, 10, 64)
	if err != nil {
		log.Warningf("Could not parse platform property %q as int64: %s", name, err)
		return defaultValue
	}
	return i
}

func float64Prop(props map[string]string, name string, defaultValue float64) float64 {
	val := props[strings.ToLower(name)]
	if val == "" {
		return defaultValue
	}
	f, err := strconv.ParseFloat(val, 64)
	if err != nil {
		log.Warningf("Could not parse platform property %q as float64: %s", name, err)
		return defaultValue
	}
	return f
}

func iecBytesProp(props map[string]string, name string, defaultValue int64) int64 {
	val := props[strings.ToLower(name)]
	if val == "" {
		return defaultValue
	}
	n, err := parseIECBytes(val)
	if err != nil {
		// TODO: return an error here
		return defaultValue
	}
	return n
}

func parseIECBytes(val string) (int64, error) {
	// If it looks like a float (e.g. 1e9), convert to an integer number of
	// bytes.
	f, err := strconv.ParseFloat(val, 64)
	if err == nil {
		return int64(f), nil
	}
	// Otherwise attempt to parse as an IEC number of bytes.
	// Example: 4GB = 4*(1024^3) bytes
	n, err := units.RAMInBytes(val)
	if err != nil {
		return 0, err
	}
	return n, nil
}

func milliCPUProp(props map[string]string, name string, defaultValue int64) int64 {
	val := props[strings.ToLower(name)]
	if val == "" {
		return defaultValue
	}
	// Handle "m" suffix - specifies milliCPU directly
	if val[len(val)-1] == 'm' {
		mcpu, err := strconv.ParseFloat(val[:len(val)-1], 64)
		if err != nil {
			log.Debugf("Failed to parse %s=%q", name, val)
			return defaultValue
		}
		return int64(mcpu)
	}
	// Otherwise parse as a float number of CPU cores.
	cpu, err := strconv.ParseFloat(val, 64)
	if err != nil {
		log.Debugf("Failed to parse %s=%q", name, val)
		return defaultValue
	}
	return int64(cpu * 1000)
}

func stringListProp(props map[string]string, name string) []string {
	vals := []string{}
	for item := range strings.SplitSeq(props[strings.ToLower(name)], ",") {
		item := strings.TrimSpace(item)
		if item != "" {
			vals = append(vals, item)
		}
	}
	return vals
}

func intListProp(props map[string]string, name string) []int {
	p := strings.TrimSpace(props[strings.ToLower(name)])
	if p == "" {
		return nil
	}
	vals := []int{}
	for item := range strings.SplitSeq(p, ",") {
		item := strings.TrimSpace(item)
		i, err := strconv.Atoi(item)
		if err != nil {
			return nil // TODO: make this fatal
		}
		vals = append(vals, i)
	}
	return vals
}

func durationProp(props map[string]string, name string, defaultValue time.Duration) (time.Duration, error) {
	val := props[strings.ToLower(name)]
	if val == "" {
		return defaultValue, nil
	}
	d, err := time.ParseDuration(val)
	if err != nil {
		return 0, status.InvalidArgumentErrorf("execution property value %q: invalid duration format", name)
	}
	return d, nil
}

var volumeNameRegex = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

func ParsePersistentVolumes(values ...string) ([]PersistentVolume, error) {
	volumes := make([]PersistentVolume, 0, len(values))
	for _, v := range values {
		name, containerPath, ok := strings.Cut(v, ":")
		if !ok || name == "" || containerPath == "" {
			return nil, status.InvalidArgumentErrorf(`invalid persistent volume %q: expected "<name>:<container_path>"`, v)
		}
		// Name can only contain alphanumeric characters, hyphens, and
		// underscores. In particular it cannot contain path separators or
		// relative directory references.
		if !volumeNameRegex.MatchString(name) {
			return nil, status.InvalidArgumentErrorf(`invalid persistent volume %q: name can only contain alphanumeric characters, hyphens, and underscores`, v)
		}
		volumes = append(volumes, PersistentVolume{
			name:          name,
			containerPath: containerPath,
		})
	}
	return volumes, nil
}

func parseSnapshotKeyJSON(in string) (*fcpb.SnapshotKey, error) {
	pk := &fcpb.SnapshotKey{}
	if err := protojson.Unmarshal([]byte(in), pk); err != nil {
		return nil, status.WrapError(err, "unmarshal SnapshotKey")
	}
	return pk, nil
}

func findValue(platform *repb.Platform, name string) (value string, ok bool) {
	name = strings.ToLower(name)
	for _, prop := range platform.GetProperties() {
		if strings.ToLower(prop.GetName()) == name {
			return strings.TrimSpace(prop.GetValue()), true
		}
	}
	return "", false
}

// GetProto returns the platform proto from the action if it's present.
// Otherwise it returns the platform from the command. This is the desired
// behaviour as of REAPI 2.2.
func GetProto(action *repb.Action, cmd *repb.Command) *repb.Platform {
	if plat := action.GetPlatform(); plat != nil {
		return plat
	}
	return cmd.GetPlatform()
}

// FindValue scans the platform properties for the given property name (ignoring
// case) and returns the value of that property if it exists, otherwise "".
func FindValue(platform *repb.Platform, name string) string {
	value, _ := findValue(platform, name)
	return value
}

// FindEffectiveValue returns the effective platform property value for the
// given task. If the property was overridden via a remote header, then that
// value will be returned. Otherwise, it returns the original platform property
// from the action proto.
func FindEffectiveValue(task *repb.ExecutionTask, name string) string {
	override, ok := findValue(task.GetPlatformOverrides(), name)
	if ok {
		return override
	}
	return FindValue(GetProto(task.GetAction(), task.GetCommand()), name)
}

// SetValue sets the given property to the given value, replacing any existing
// values or else inserting it in name-sorted position.
func SetValue(platform *repb.Platform, name, value string) {
	found := false
	for _, p := range platform.Properties {
		if strings.EqualFold(p.GetName(), name) {
			p.Value, found = value, true
		}
	}
	if found {
		return
	}
	i := slices.IndexFunc(platform.Properties, func(p *repb.Platform_Property) bool { return p.GetName() > name })
	if i < 0 {
		i = len(platform.Properties)
	}
	platform.Properties = slices.Insert(platform.Properties, i, &repb.Platform_Property{Name: name, Value: value})
}

// SetValueForTask sets the given platform property on the execution task,
// updating the action's platform as well as the deprecated command platform if
// applicable.
func SetValueForTask(task *repb.ExecutionTask, name, value string) {
	// Never create just one: GetProto prefers Action.Platform, hiding Command.Platform.
	if task.GetAction().GetPlatform() == nil && task.GetCommand().GetPlatform() == nil {
		if task.Action == nil {
			task.Action = &repb.Action{}
		}
		if task.Command == nil {
			task.Command = &repb.Command{}
		}
		task.Action.Platform = &repb.Platform{}
		task.Command.Platform = &repb.Platform{}
	}
	if p := task.GetAction().GetPlatform(); p != nil {
		SetValue(p, name, value)
	}
	if p := task.GetCommand().GetPlatform(); p != nil {
		SetValue(p, name, value)
	}
}

// IsTrue returns whether the given platform property value is truthy.
func IsTrue(value string) bool {
	return strings.EqualFold(value, "true")
}

// IsRecyclingEnabled returns whether runner recycling is enabled for the given
// task.
func IsRecyclingEnabled(task *repb.ExecutionTask) bool {
	parsed, err := ParseProperties(task)
	if err != nil {
		return false
	}
	return parsed.RecycleRunner
}

// AllowsRemoteSnapshots returns whether the given command may use remote
// snapshots. This is true if the `allow-remote-snapshots` platform property is
// set, and for CI runner commands, which have always been allowed to use them.
// Platform overrides take precedence over the command platform.
func AllowsRemoteSnapshots(cmd *repb.Command, platform, platformOverrides *repb.Platform) bool {
	value := FindValue(platform, AllowRemoteSnapshotsPropertyName)
	if override, ok := findValue(platformOverrides, AllowRemoteSnapshotsPropertyName); ok {
		value = override
	}
	if IsTrue(value) {
		return true
	}
	return IsCIRunner(cmd, platform)
}

// IsCIRunner returns whether the given command is either a BuildBuddy workflow
// or a GitHub Actions runner task. These commands are longer-running and may
// themselves invoke bazel.
func IsCIRunner(cmd *repb.Command, platform *repb.Platform) bool {
	if IsCIRunnerCommand(cmd) {
		return true
	}
	if FindValue(platform, "github-actions-runner-labels") != "" {
		return true
	}
	return false
}

// IsCIRunnerCommand returns whether the command invokes the BuildBuddy CI runner.
func IsCIRunnerCommand(cmd *repb.Command) bool {
	args := cmd.GetArguments()
	if len(args) == 0 {
		return false
	}
	commandPath := strings.ReplaceAll(args[0], `\`, "/")
	return commandPath == "./"+CIRunnerExecutableBaseName ||
		commandPath == "./"+CIRunnerExecutableBaseName+".exe"
}

func Retryable(task *repb.ExecutionTask) bool {
	v := FindEffectiveValue(task, RetryPropertyName)
	return v == "true" || v == ""
}

func GetEffectiveDockerNetwork(network, dockerNetwork string) (string, error) {
	// The network platform property takes precedence and values are renamed
	// for backwards compatibility.
	if network == "off" {
		return "none", nil
	} else if network == "external" {
		return "bridge", nil
	} else if network != "" {
		return "", status.InvalidArgumentErrorf(
			"Unsupported network property value: %s", network)
	}

	if dockerNetwork == "" || dockerNetwork == "off" ||
		dockerNetwork == "none" || dockerNetwork == "bridge" ||
		dockerNetwork == "host" {
		return dockerNetwork, nil
	}

	return "", status.InvalidArgumentErrorf(
		"Unsupported dockerNetwork property value: %s", dockerNetwork)
}
