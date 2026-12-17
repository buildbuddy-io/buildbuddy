load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

package(default_visibility = ["//cli:__subpackages__"])

go_library(
    name = "sidecar",
    srcs = [
        "peer_uid.go",
        "peer_uid_darwin.go",
        "peer_uid_linux.go",
        "sidecar.go",
    ],
    importpath = "github.com/buildbuddy-io/buildbuddy/cli/cmd/sidecar",
    deps = [
        "//cli/config",
        "//cli/devnull",
        "//cli/sidecar_proxy",
        "//proto:bytestream_go_proto",
        "//proto:publish_build_event_go_proto",
        "//proto:remote_execution_go_proto",
        "//proto:sidecar_go_proto",
        "//server/backends/disk_cache",
        "//server/build_event_protocol/build_event_proxy",
        "//server/build_event_protocol/build_event_server",
        "//server/nullauth",
        "//server/real_environment",
        "//server/rpc/interceptors",
        "//server/util/authutil",
        "//server/util/bazel_request",
        "//server/util/grpc_client",
        "//server/util/grpc_server",
        "//server/util/healthcheck",
        "//server/util/log",
        "//server/util/status",
        "@org_golang_google_grpc//:grpc",
        "@org_golang_google_grpc//metadata",
        "@org_golang_google_grpc//reflection",
    ] + select({
        "@io_bazel_rules_go//go/platform:android": [
            "@org_golang_x_sys//unix",
        ],
        "@io_bazel_rules_go//go/platform:darwin": [
            "@org_golang_x_sys//unix",
        ],
        "@io_bazel_rules_go//go/platform:ios": [
            "@org_golang_x_sys//unix",
        ],
        "@io_bazel_rules_go//go/platform:linux": [
            "@org_golang_x_sys//unix",
        ],
        "//conditions:default": [],
    }),
)

go_test(
    name = "sidecar_test",
    srcs = ["sidecar_test.go"],
    embed = [":sidecar"],
    deps = [
        "//proto:remote_execution_go_proto",
        "//proto:sidecar_go_proto",
        "//server/util/authutil",
        "//server/util/bazel_request",
        "//server/util/status",
        "@com_github_stretchr_testify//require",
        "@org_golang_google_grpc//metadata",
        "@org_golang_google_protobuf//proto",
    ],
)
