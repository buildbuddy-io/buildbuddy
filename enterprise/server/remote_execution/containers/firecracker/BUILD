load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")
load(
    "//enterprise/server/remote_execution/containers/firecracker/testdata:defs.bzl",
    "BUSYBOX_IMAGE",
    "DOCKER_DIND_IMAGE",
    "DOCKER_ENABLED_IMAGE",
    "DOCKER_HUB_BUSYBOX_IMAGE",
    "UBUNTU_20_04_IMAGE",
    "UBUNTU_24_04_IMAGE",
    "WORKFLOWS_IMAGE",
)

package(default_visibility = ["//enterprise:__subpackages__"])

# Tell gazelle to make each file a separate test target,
# so that tests that don't need firecracker don't have to be run on the special pool.
# gazelle:go_test file

go_library(
    name = "firecracker",
    srcs = [
        "containeropts.go",
        "firecracker.go",
        "memory_snapshot_export_monitor.go",
        "sequential_chunk_write_monitor.go",
    ],
    data = select({
        "//platforms/configs:linux_x86_64": [
            "//enterprise/vmsupport/bin:initrd.cpio",
            "//enterprise/vmsupport/bin:vmlinux",
            "//enterprise/vmsupport/bin:vmlinux_6.18",
        ],
        "//platforms/configs:linux_arm64": [
            "//enterprise/vmsupport/bin:initrd.cpio",
            "//enterprise/vmsupport/bin:vmlinux",
            "//enterprise/vmsupport/bin:vmlinux_6.18",
        ],
    }),
    embedsrcs = ["guest_api_hash.sha256"],
    importpath = "github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/containers/firecracker",
    target_compatible_with = [
        "@platforms//os:linux",
    ],
    x_defs = select({
        "//platforms/configs:linux_x86_64": {
            "initrdRunfilePath": "$(rlocationpath //enterprise/vmsupport/bin:initrd.cpio)",
            "vmlinuxRunfilePath": "$(rlocationpath //enterprise/vmsupport/bin:vmlinux)",
            "vmlinux6_18RunfilePath": "$(rlocationpath //enterprise/vmsupport/bin:vmlinux_6.18)",
        },
        "//platforms/configs:linux_arm64": {
            "initrdRunfilePath": "$(rlocationpath //enterprise/vmsupport/bin:initrd.cpio)",
            "vmlinuxRunfilePath": "$(rlocationpath //enterprise/vmsupport/bin:vmlinux)",
            "vmlinux6_18RunfilePath": "$(rlocationpath //enterprise/vmsupport/bin:vmlinux_6.18)",
        },
    }),
    deps = [
        "//enterprise/server/auth",
        "//enterprise/server/oci/ociconv",
        "//enterprise/server/remote_execution/block_io",
        "//enterprise/server/remote_execution/cgroup",
        "//enterprise/server/remote_execution/commandutil",
        "//enterprise/server/remote_execution/container",
        "//enterprise/server/remote_execution/copy_on_write",
        "//enterprise/server/remote_execution/execution_experiments",
        "//enterprise/server/remote_execution/oom",
        "//enterprise/server/remote_execution/snaploader",
        "//enterprise/server/remote_execution/snaputil",
        "//enterprise/server/remote_execution/uffd",
        "//enterprise/server/remote_execution/vbd",
        "//enterprise/server/remote_execution/vmexec_client",
        "//enterprise/server/tasksize",
        "//enterprise/server/util/cpuset",
        "//enterprise/server/util/diskimage",
        "//enterprise/server/util/ext4",
        "//enterprise/server/util/oci",
        "//enterprise/server/util/usernet",
        "//enterprise/server/util/vext4",
        "//enterprise/server/util/vfs_server",
        "//enterprise/server/util/vsock",
        "//enterprise/vmsupport:bundle",
        "//proto:capability_go_proto",
        "//proto:execution_stats_go_proto",
        "//proto:firecracker_go_proto",
        "//proto:remote_execution_go_proto",
        "//proto:scheduler_go_proto",
        "//proto:vmexec_go_proto",
        "//proto:vmvfs_go_proto",
        "//server/environment",
        "//server/interfaces",
        "//server/metrics",
        "//server/remote_cache/digest",
        "//server/resources",
        "//server/util/background",
        "//server/util/disk",
        "//server/util/error_util",
        "//server/util/flag",
        "//server/util/hash",
        "//server/util/log",
        "//server/util/networking",
        "//server/util/platform",
        "//server/util/retry",
        "//server/util/status",
        "//server/util/tracing",
        "//server/util/uuid",
        "//third_party/singleflight",
        "@com_github_armon_circbuf//:circbuf",
        "@com_github_firecracker_microvm_firecracker_go_sdk//:firecracker-go-sdk",
        "@com_github_firecracker_microvm_firecracker_go_sdk//client/models",
        "@com_github_firecracker_microvm_firecracker_go_sdk//client/operations",
        "@com_github_klauspost_cpuid_v2//:cpuid",
        "@com_github_prometheus_client_golang//prometheus",
        "@com_github_sirupsen_logrus//:logrus",
        "@io_bazel_rules_go//go/runfiles",
        "@io_opentelemetry_go_otel//attribute",
        "@org_golang_google_grpc//:grpc",
        "@org_golang_google_grpc//health/grpc_health_v1",
        "@org_golang_google_protobuf//types/known/timestamppb",
        "@org_golang_x_sync//errgroup",
        "@org_golang_x_sys//unix",
    ],
)

genrule(
    name = "guest_api_hash",
    srcs = [
        "//enterprise/server/cmd/goinit:main.go",
        "//enterprise/server/vmexec:vmexec.go",
    ],
    outs = ["guest_api_hash.sha256"],
    cmd_bash = """
    if type sha256sum &>/dev/null; then
      # Linux
      sha256sum $(SRCS) | sha256sum | awk '{printf "%s", $$1}' > $@
    else
      # macOS
      shasum -a 256 $(SRCS) | shasum -a 256 | awk '{printf "%s", $$1}' > $@
    fi
    """,
    target_compatible_with = [
        "@platforms//os:linux",
    ],
)

_TEST_IMAGE_X_DEFS = {
    "busyboxImage": BUSYBOX_IMAGE,
    "busyboxOCIImageRlocationpath": "$(rlocationpath @busybox)",
    "dockerDindImage": DOCKER_DIND_IMAGE,
    "dockerHubBusyboxImage": DOCKER_HUB_BUSYBOX_IMAGE,
    "imageWithDockerInstalled": DOCKER_ENABLED_IMAGE,
    "imageWithDockerV28Installed": UBUNTU_24_04_IMAGE,
    "ubuntuImage": UBUNTU_20_04_IMAGE,
    "workflowsImage": WORKFLOWS_IMAGE,
    "busyboxExt4ImageRlocationpath": "$(rlocationpath //enterprise/server/remote_execution/containers/firecracker/testdata:busybox.ext4)",
    "dockerDindExt4ImageRlocationpath": "$(rlocationpath //enterprise/server/remote_execution/containers/firecracker/testdata:docker_dind.ext4)",
    "ubuntu20_04Ext4ImageRlocationpath": "$(rlocationpath //enterprise/server/remote_execution/containers/firecracker/testdata:ubuntu_20_04.ext4)",
    "ubuntu24_04Ext4ImageRlocationpath": "$(rlocationpath //enterprise/server/remote_execution/containers/firecracker/testdata:ubuntu_24_04.ext4)",
}

# NOTE: to run this test locally, use `test.sh` or `bench.sh`
#
# To remotely execute this test, select the bare test suite:
# bazel test --config=remote --config=tests-bare \
# //enterprise/server/remote_execution/containers/firecracker:firecracker_test
go_test(
    name = "firecracker_test",
    timeout = "long",
    srcs = ["firecracker_test.go"],
    args = [
        "--executor.enable_remote_snapshot_sharing=true",
        # Run every test with VEXT4 workspace images.
        "--executor.firecracker_vext4_enabled=true",
        # Uncomment to test the 6.18 kernel.
        # TODO: turn this on by default once the 6.18 kernel is used everywhere
        # "--executor.firecracker_enable_linux_6_18=true",
    ],
    data = [
        "//enterprise/server/remote_execution/containers/firecracker/testdata:busybox.ext4",
        "//enterprise/server/remote_execution/containers/firecracker/testdata:docker_dind.ext4",
        "//enterprise/server/remote_execution/containers/firecracker/testdata:ubuntu_20_04.ext4",
        "//enterprise/server/remote_execution/containers/firecracker/testdata:ubuntu_24_04.ext4",
        "@busybox",
    ] + select({
        "@platforms//cpu:x86_64": [
            "//enterprise/server/remote_execution/containers/firecracker/testdata:docker_enabled.ext4",
            "//enterprise/server/remote_execution/containers/firecracker/testdata:workflows.ext4",
        ],
        "//conditions:default": [],
    }),
    exec_properties = {
        "test.Pool": "bare",
        # Firecracker startup and timing tests are sensitive to contention when
        # too many shards share an executor.
        "test.EstimatedComputeUnits": "10",
        "test.use-self-hosted-executors": "true",
        "test.container-image": "none",
        "test.no-sandbox": "",  # Firecracker is not compatible with Bazel's sandbox environment
    },
    shard_count = 30,
    tags = [
        "bare",  # Firecracker tests must be run with bare execution so they aren't nested within another container
    ],
    target_compatible_with = [
        "@platforms//os:linux",
    ],
    x_defs = select({
        "@platforms//cpu:x86_64": _TEST_IMAGE_X_DEFS | {
            "dockerEnabledExt4ImageRlocationpath": "$(rlocationpath //enterprise/server/remote_execution/containers/firecracker/testdata:docker_enabled.ext4)",
            "workflowsExt4ImageRlocationpath": "$(rlocationpath //enterprise/server/remote_execution/containers/firecracker/testdata:workflows.ext4)",
        },
        "//conditions:default": _TEST_IMAGE_X_DEFS,
    }),
    deps = [
        ":firecracker",
        "//enterprise/server/action_cache_server_proxy",
        "//enterprise/server/auth",
        "//enterprise/server/byte_stream_server_proxy",
        "//enterprise/server/clientidentity",
        "//enterprise/server/oci/ociconv",
        "//enterprise/server/oci/ociregistry",
        "//enterprise/server/remote_execution/commandutil",
        "//enterprise/server/remote_execution/container",
        "//enterprise/server/remote_execution/copy_on_write",
        "//enterprise/server/remote_execution/filecache",
        "//enterprise/server/remote_execution/oom",
        "//enterprise/server/remote_execution/snaploader",
        "//enterprise/server/remote_execution/snaputil",
        "//enterprise/server/remote_execution/workspace",
        "//enterprise/server/tasksize",
        "//enterprise/server/testutil/testcontainer",
        "//enterprise/server/testutil/testregistry",
        "//enterprise/server/util/cpuset",
        "//enterprise/server/util/diskimage",
        "//enterprise/server/util/ext4",
        "//enterprise/server/util/oci",
        "//proto:bytestream_go_proto",
        "//proto:capability_go_proto",
        "//proto:firecracker_go_proto",
        "//proto:remote_execution_go_proto",
        "//proto:scheduler_go_proto",
        "//server/backends/disk_cache",
        "//server/interfaces",
        "//server/metrics",
        "//server/remote_cache/action_cache_server",
        "//server/remote_cache/byte_stream_server",
        "//server/remote_cache/content_addressable_storage_server",
        "//server/resources",
        "//server/rpc/interceptors",
        "//server/testutil/testauth",
        "//server/testutil/testdigest",
        "//server/testutil/testenv",
        "//server/testutil/testfs",
        "//server/testutil/testmetrics",
        "//server/testutil/testnetworking",
        "//server/testutil/testport",
        "//server/util/authutil",
        "//server/util/claims",
        "//server/util/disk",
        "//server/util/log",
        "//server/util/networking",
        "//server/util/platform",
        "//server/util/prefix",
        "//server/util/proto",
        "//server/util/random",
        "//server/util/status",
        "//server/util/testing/flags",
        "@com_github_google_go_cmp//cmp",
        "@com_github_jonboulle_clockwork//:clockwork",
        "@com_github_prometheus_client_golang//prometheus",
        "@com_github_prometheus_client_model//io/prometheus/client:go",
        "@com_github_stretchr_testify//assert",
        "@com_github_stretchr_testify//require",
        "@io_bazel_rules_go//go/runfiles",
        "@org_golang_google_protobuf//testing/protocmp",
        "@org_golang_x_sync//errgroup",
    ],
)

go_test(
    name = "sequential_chunk_write_monitor_test",
    srcs = ["sequential_chunk_write_monitor_test.go"],
    embed = [":firecracker"],
    deps = [
        "//enterprise/server/remote_execution/copy_on_write",
        "@com_github_stretchr_testify//require",
    ],
)

go_test(
    name = "memory_snapshot_export_monitor_test",
    srcs = ["memory_snapshot_export_monitor_test.go"],
    embed = [":firecracker"],
    deps = [
        "//enterprise/server/remote_execution/copy_on_write",
        "//proto:remote_execution_go_proto",
        "@com_github_stretchr_testify//require",
    ],
)
