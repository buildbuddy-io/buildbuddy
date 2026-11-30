load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

package(default_visibility = ["//enterprise:__subpackages__"])

go_library(
    name = "gcs_referencer",
    srcs = ["gcs_referencer.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/enterprise/server/gcs_referencer",
    visibility = ["//visibility:public"],
    deps = [
        "//enterprise/server/filestore",
        "//proto:reference_go_proto",
        "//proto:remote_execution_go_proto",
        "//proto:resource_go_proto",
        "//proto:storage_go_proto",
        "//server/environment",
        "//server/interfaces",
        "//server/metrics",
        "//server/util/log",
        "//server/util/status",
        "@com_github_prometheus_client_golang//prometheus",
    ],
)

go_test(
    name = "gcs_referencer_test",
    srcs = ["gcs_referencer_test.go"],
    deps = [
        ":gcs_referencer",
        "//enterprise/server/filestore",
        "//proto:reference_go_proto",
        "//proto:remote_execution_go_proto",
        "//proto:resource_go_proto",
        "//server/interfaces",
        "//server/testutil/mockgcs",
        "//server/testutil/testauth",
        "//server/testutil/testdigest",
        "//server/testutil/testenv",
        "//server/util/compression",
        "//server/util/status",
        "@com_github_jonboulle_clockwork//:clockwork",
        "@com_github_stretchr_testify//require",
    ],
)
