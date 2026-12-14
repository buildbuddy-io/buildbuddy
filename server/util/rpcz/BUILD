load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

go_library(
    name = "rpcz",
    srcs = ["rpcz.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/server/util/rpcz",
    visibility = ["//visibility:public"],
    deps = [
        "//server/util/flag",
        "//server/util/log",
        "@com_github_jonboulle_clockwork//:clockwork",
        "@com_github_prometheus_client_golang//prometheus",
        "@com_github_rs_zerolog//:zerolog",
    ],
)

go_test(
    name = "rpcz_test",
    srcs = [
        "rpcz_internal_test.go",
        "rpcz_test.go",
    ],
    embed = [":rpcz"],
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
