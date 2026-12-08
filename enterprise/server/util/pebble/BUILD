load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

package(default_visibility = ["//enterprise:__subpackages__"])

go_library(
    name = "pebble",
    srcs = ["pebble.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/enterprise/server/util/pebble",
    visibility = ["//visibility:public"],
    deps = [
        "//server/metrics",
        "//server/util/alert",
        "//server/util/log",
        "//server/util/proto",
        "//server/util/status",
        "@com_github_cockroachdb_pebble//:pebble",
        "@com_github_cockroachdb_pebble//bloom",
        "@com_github_cockroachdb_pebble//vfs",
        "@com_github_prometheus_client_golang//prometheus",
    ],
)

go_test(
    name = "pebble_test",
    srcs = ["pebble_test.go"],
    deps = [
        ":pebble",
        "//server/metrics",
        "//server/testutil/testfs",
        "//server/testutil/testmetrics",
        "//server/util/status",
        "@com_github_cockroachdb_pebble//:pebble",
        "@com_github_prometheus_client_golang//prometheus",
        "@com_github_stretchr_testify//require",
        "@org_golang_x_sync//errgroup",
    ],
)
