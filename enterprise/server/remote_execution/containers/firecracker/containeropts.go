package firecracker

import (
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/block_io"
	"github.com/buildbuddy-io/buildbuddy/server/util/networking"

	fcpb "github.com/buildbuddy-io/buildbuddy/proto/firecracker"
	scpb "github.com/buildbuddy-io/buildbuddy/proto/scheduler"
)

type ContainerOpts struct {
	// The static VM configuration which is applied to the VM once and does not
	// change across snapshots/resumes etc. This is computed from task platform
	// properties and possibly executor-level properties/configuration that is
	// applied to all tasks.
	//
	// This is not required if SnapshotKey is specified, since the configuration
	// is stored in the snapshot.
	VMConfiguration *fcpb.VMConfiguration

	// GenericSnapshot boots the VM without a container root, which is
	// attached afterwards. The VM starts from this executor's generic snapshot
	// for VMConfiguration if one was built. It isn't part of VMConfiguration,
	// so it isn't saved in snapshots.
	GenericSnapshot bool

	// LiveRecycle keeps a generic-snapshot VM alive and paused in runner.pool
	// between tasks rather than saving/restoring Firecracker snapshots.
	LiveRecycle bool

	// GuestMemoryLimitBytes limits the memory of commands run inside the VM.
	// This value is used to configure the cgroup memory.max value if set.
	GuestMemoryLimitBytes int64

	// EstimatedMemoryBytes is the task's scheduled memory estimate.
	EstimatedMemoryBytes int64

	// RetryOnGuestOOM reports guest OOM kills as retryable OOM errors so the
	// task sizer can increase the estimate before the next attempt.
	RetryOnGuestOOM bool

	// OverrideSnapshotKey is an optional snapshot key to resume from, which
	// overrides the snapshot key that is normally computed from task platform
	// properties. If it is not found in cache, then an error will be returned
	// when attempting to create the VM.
	OverrideSnapshotKey *fcpb.SnapshotKey

	// ExecutorConfig contains executor-level configuration, such as firecracker
	// and jailer paths / versioning info. This is required.
	ExecutorConfig *ExecutorConfig

	// The OCI container image. ex "alpine:latest".
	ContainerImage string

	// The "USER[:GROUP]" spec to run commands as (optional).
	User string

	// The action directory with inputs / outputs.
	ActionWorkingDirectory string

	// ExecrootPath is the absolute path in the guest where the workspace is
	// mounted. Defaults to /workspace if empty.
	ExecrootPath string

	// CgroupParent is the parent cgroup path relative to the cgroup root.
	CgroupParent string

	// CgroupSettings are settings applied to cgroup in which jailer executes.
	CgroupSettings *scpb.CgroupSettings

	// BlockDevice sets the block device for restricting IO via cgroup. Note
	// that the firecracker cgroup does not affect IO for virtual block devices
	// (VBD) or memory snapshots (UFFD) since the server for these devices runs
	// in the executor process.
	BlockDevice *block_io.Device

	// ExternalNetworkPool and LocalNetworkPool are optional network pools
	// which allow reusing networks across multiple VM instances. Networks
	// with and without external networking are pooled separately, because
	// the host firewall rules installed at network creation time differ
	// between the two modes and last for the lifetime of the network.
	ExternalNetworkPool *networking.VMNetworkPool
	LocalNetworkPool    *networking.VMNetworkPool

	// MarshalledDNSOverrides is an optional field to overrides DNS responses
	// in the guest. It is the marshalled form of []*networking.DNSOverride
	MarshalledDNSOverrides string

	// HostResolvConf is the contents of the host's /etc/resolv.conf, passed
	// to the VM via MMDS so it uses the same DNS configuration. Empty if the
	// file could not be read; goinit falls back to hardcoded nameservers.
	HostResolvConf string

	// Optional flags -- these will default to sane values.
	// They are here primarily for debugging and running
	// VMs outside of the normal action-execution framework.

	// ForceVMIdx forces a machine to use a particular vm index,
	// allowing for multiple locally-started VMs to avoid using
	// conflicting network interfaces.
	ForceVMIdx int

	// UseOCIFetcher enables using the OCI fetcher service for pulling container
	// images instead of pulling directly from the registry.
	UseOCIFetcher bool

	// GroupID is the group of the task that the container is created for.
	GroupID string
}
