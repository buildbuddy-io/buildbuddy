load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")
load("@rules_shell//shell:sh_test.bzl", "sh_test")
load("//dockerfiles/test_images:defs.bzl", "NET_TOOLS_IMAGE")

package(default_visibility = ["//enterprise:__subpackages__"])

go_library(
    name = "ociruntime",
    srcs = ["ociruntime.go"],
    data = [":crun"],
    embedsrcs = [
        "hosts",
        "tini",
    ],
    importpath = "github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/containers/ociruntime",
    target_compatible_with = ["@platforms//os:linux"],
    visibility = ["//visibility:public"],
    x_defs = {
        "crunRlocationpath": "$(rlocationpath :crun)",
    },
    deps = [
        "//enterprise/server/oci/ociconv",
        "//enterprise/server/remote_execution/block_io",
        "//enterprise/server/remote_execution/cgroup",
        "//enterprise/server/remote_execution/commandutil",
        "//enterprise/server/remote_execution/container",
        "//enterprise/server/remote_execution/containers/ociruntime/fileaccess",
        "//enterprise/server/remote_execution/containers/ociruntime/seccomp",
        "//enterprise/server/remote_execution/execution_experiments",
        "//enterprise/server/remote_execution/executor_auth",
        "//enterprise/server/remote_execution/gpu",
        "//enterprise/server/util/oci",
        "//enterprise/server/util/usernet",
        "//proto:remote_execution_go_proto",
        "//proto:scheduler_go_proto",
        "//server/environment",
        "//server/interfaces",
        "//server/util/claims",
        "//server/util/disk",
        "//server/util/flag",
        "//server/util/fsync",
        "//server/util/hash",
        "//server/util/ioutil",
        "//server/util/log",
        "//server/util/networking",
        "//server/util/platform",
        "//server/util/proto",
        "//server/util/status",
        "//server/util/statusz",
        "//server/util/unixcred",
        "//server/util/uuid",
        "//third_party/singleflight",
        "@com_github_google_go_containerregistry//pkg/v1:pkg",
        "@com_github_opencontainers_runtime_spec//specs-go",
        "@io_bazel_rules_go//go/runfiles",
        "@io_cncf_tags_container_device_interface//pkg/cdi",
        "@org_golang_x_sync//errgroup",
        "@org_golang_x_sys//unix",
    ],
)

genrule(
    name = "tini_binary",
    srcs = ["//enterprise/server/cmd/executor:tini"],
    outs = ["tini"],
    cmd = "cp $(SRCS) $@",
)

go_test(
    name = "ociruntime_test",
    srcs = ["ociruntime_test.go"],
    data = [
        ":crun",
        "//enterprise/server/cmd/executor:tini",
        "//enterprise/server/remote_execution/containers/ociruntime/testsyscall:testsyscall_no_cov",
        "//enterprise/server/remote_execution/runner/testworker",
        "@busybox",
        "@net_tools",
    ],
    exec_properties = {
        "test.workload-isolation-type": "firecracker",
        "test.container-image": "docker://" + NET_TOOLS_IMAGE,
        "test.EstimatedComputeUnits": "2",
        "test.EstimatedFreeDiskBytes": "10GB",
        "test.no-sandbox": "",
    },
    # NOTE: if testing locally, use --test_sharding_strategy=disabled to work
    # around the networking package not supporting cross-process locks.
    shard_count = 4,
    tags = [
        "docker",
    ],
    target_compatible_with = [
        "@platforms//os:linux",
        # TODO: GitHub Actions arm runners are running into cgroup-related issues;
        # fix and re-enable on arm64.
        "@platforms//cpu:x86_64",
    ],
    x_defs = {
        "runtimeRlocationpath": "$(rlocationpath :crun)",
        "busyboxImageRlocationpath": "$(rlocationpath @busybox)",
        "netToolsImageRlocationpath": "$(rlocationpath @net_tools)",
        "testworkerRlocationpath": "$(rlocationpath //enterprise/server/remote_execution/runner/testworker)",
        "testsyscallRlocationpath": "$(rlocationpath //enterprise/server/remote_execution/containers/ociruntime/testsyscall:testsyscall_no_cov)",
    },
    deps = [
        ":ociruntime",
        "//enterprise/server/remote_execution/cgroup",
        "//enterprise/server/remote_execution/container",
        "//enterprise/server/remote_execution/containers/ociruntime/fileaccess",
        "//enterprise/server/remote_execution/filecache",
        "//enterprise/server/remote_execution/persistentworker",
        "//enterprise/server/remote_execution/workspace",
        "//enterprise/server/testutil/testregistry",
        "//enterprise/server/util/cpuset",
        "//enterprise/server/util/oci",
        "//proto:remote_execution_go_proto",
        "//proto:scheduler_go_proto",
        "//proto:worker_go_proto",
        "//server/interfaces",
        "//server/real_environment",
        "//server/testutil/testauth",
        "//server/testutil/testenv",
        "//server/testutil/testfs",
        "//server/testutil/testnetworking",
        "//server/testutil/testshell",
        "//server/testutil/testtar",
        "//server/util/disk",
        "//server/util/log",
        "//server/util/networking",
        "//server/util/platform",
        "//server/util/proto",
        "//server/util/status",
        "//server/util/testing/flags",
        "//server/util/uuid",
        "@com_github_google_go_containerregistry//pkg/crane",
        "@com_github_google_go_containerregistry//pkg/v1:pkg",
        "@com_github_google_go_containerregistry//pkg/v1/empty",
        "@com_github_google_go_containerregistry//pkg/v1/mutate",
        "@com_github_opencontainers_runtime_spec//specs-go",
        "@com_github_stretchr_testify//assert",
        "@com_github_stretchr_testify//require",
        "@io_bazel_rules_go//go/runfiles",
        "@org_golang_x_sys//unix",
    ],
)

# Manual test for NVIDIA GPU support.
#
# From a Linux machine with an NVIDIA GPU:
# - Install `nvidia-container-toolkit` (need `nvidia-ctk` in PATH)
# - Run `sudo nvidia-ctk cdi generate --output=/var/run/cdi/nvidia.yaml` which
#   creates a CDI spec.
# - Run the executor with OCI runtime enabled and these flags:
#   --executor.oci.cdi_devices=nvidia.com/gpu=all
#   --executor.gpu_memory_tracking_enabled
#   --executor.record_usage_timelines
# - Run this test against the executor with bazel, e.g. --config=local-rbe-linux
sh_test(
    name = "nvidia_gpu_test",
    srcs = ["nvidia_gpu_test.sh"],
    # Bazel sets PATH on the action, which overrides the CUDA image's PATH.
    # Preserve the image's declared PATH so nvcc and entrypoint tools such as
    # ldconfig remain available.
    env = {
        "PATH": "/usr/local/nvidia/bin:/usr/local/cuda/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
    },
    exec_properties = {
        "test.workload-isolation-type": "oci",
        "test.container-image": "docker://nvidia/cuda:12.4.1-devel-ubuntu22.04",
    },
    tags = ["manual"],
    target_compatible_with = ["@platforms//os:linux"],
)

alias(
    name = "crun",
    actual = select({
        "@platforms//cpu:x86_64": "@com_github_containers_crun_crun-linux-amd64//file:crun",
        "@platforms//cpu:aarch64": "@com_github_containers_crun_crun-linux-arm64//file:crun",
    }),
)

alias(
    name = "runsc",
    actual = select({
        "@platforms//cpu:x86_64": "@com_github_gvisor_gvisor-linux-amd64//:runsc",
        "@platforms//cpu:aarch64": "@com_github_gvisor_gvisor-linux-arm64//:runsc",
    }),
)

alias(
    name = "runsc_sidecars",
    actual = select({
        "@platforms//cpu:x86_64": "@com_github_gvisor_gvisor-linux-amd64//:sidecars",
        "@platforms//cpu:aarch64": "@com_github_gvisor_gvisor-linux-arm64//:sidecars",
    }),
)

alias(
    name = "busybox",
    actual = select({
        "@platforms//cpu:x86_64": "@net_busybox_busybox-linux-amd64//file:busybox",
        "@platforms//cpu:aarch64": "@net_busybox_busybox-linux-arm64//file:busybox",
    }),
)

# Same tests as ociruntime_test, run with gVisor (runsc).
go_test(
    name = "ociruntime_runsc_test",
    srcs = ["ociruntime_test.go"],
    data = [
        ":runsc",
        ":runsc_sidecars",
        "//enterprise/server/cmd/executor:tini",
        "//enterprise/server/remote_execution/containers/ociruntime/testsyscall:testsyscall_no_cov",
        "//enterprise/server/remote_execution/runner/testworker",
        "@busybox",
        "@net_tools",
    ],
    exec_properties = {
        "test.workload-isolation-type": "firecracker",
        "test.container-image": "docker://" + NET_TOOLS_IMAGE,
        "test.EstimatedComputeUnits": "2",
        "test.EstimatedFreeDiskBytes": "10GB",
        "test.no-sandbox": "",
    },
    # NOTE: if testing locally, use --test_sharding_strategy=disabled to work
    # around the networking package not supporting cross-process locks.
    shard_count = 4,
    tags = [
        "docker",
    ],
    target_compatible_with = [
        "@platforms//os:linux",
        # TODO: GitHub Actions arm runners are running into cgroup-related issues;
        # fix and re-enable on arm64.
        "@platforms//cpu:x86_64",
    ],
    x_defs = {
        "runtimeRlocationpath": "$(rlocationpath :runsc)",
        "busyboxImageRlocationpath": "$(rlocationpath @busybox)",
        "netToolsImageRlocationpath": "$(rlocationpath @net_tools)",
        "testworkerRlocationpath": "$(rlocationpath //enterprise/server/remote_execution/runner/testworker)",
        "testsyscallRlocationpath": "$(rlocationpath //enterprise/server/remote_execution/containers/ociruntime/testsyscall:testsyscall_no_cov)",
    },
    deps = [
        ":ociruntime",
        "//enterprise/server/remote_execution/cgroup",
        "//enterprise/server/remote_execution/container",
        "//enterprise/server/remote_execution/filecache",
        "//enterprise/server/remote_execution/persistentworker",
        "//enterprise/server/remote_execution/workspace",
        "//enterprise/server/testutil/testregistry",
        "//enterprise/server/util/cpuset",
        "//enterprise/server/util/oci",
        "//proto:remote_execution_go_proto",
        "//proto:scheduler_go_proto",
        "//proto:worker_go_proto",
        "//server/interfaces",
        "//server/real_environment",
        "//server/testutil/testauth",
        "//server/testutil/testenv",
        "//server/testutil/testfs",
        "//server/testutil/testnetworking",
        "//server/testutil/testshell",
        "//server/testutil/testtar",
        "//server/util/disk",
        "//server/util/log",
        "//server/util/networking",
        "//server/util/platform",
        "//server/util/proto",
        "//server/util/status",
        "//server/util/testing/flags",
        "//server/util/uuid",
        "@com_github_google_go_containerregistry//pkg/crane",
        "@com_github_google_go_containerregistry//pkg/v1:pkg",
        "@com_github_google_go_containerregistry//pkg/v1/empty",
        "@com_github_google_go_containerregistry//pkg/v1/mutate",
        "@com_github_opencontainers_runtime_spec//specs-go",
        "@com_github_stretchr_testify//assert",
        "@com_github_stretchr_testify//require",
        "@io_bazel_rules_go//go/runfiles",
        "@org_golang_x_sys//unix",
    ],
)
