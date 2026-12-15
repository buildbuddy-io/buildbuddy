load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

go_library(
    name = "tracker",
    srcs = ["tracker.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/server/util/rpcz/tracker",
    visibility = ["//visibility:public"],
    deps = [
        "//server/util/log",
        "@com_github_jonboulle_clockwork//:clockwork",
        "@com_github_prometheus_client_golang//prometheus",
        "@com_github_rs_zerolog//:zerolog",
    ],
)

go_test(
    name = "tracker_test",
    srcs = [
        "tracker_internal_test.go",
        "tracker_test.go",
    ],
    embed = [":tracker"],
    deps = [
        "//server/util/log",
        "@com_github_jonboulle_clockwork//:clockwork",
        "@com_github_prometheus_client_golang//prometheus",
        "@com_github_prometheus_client_golang//prometheus/testutil",
        "@com_github_rs_zerolog//:zerolog",
        "@com_github_rs_zerolog//log",
        "@com_github_stretchr_testify//require",
    ],
)
