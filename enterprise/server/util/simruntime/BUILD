load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

go_library(
    name = "simruntime",
    srcs = ["simruntime.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/enterprise/server/util/simruntime",
    visibility = ["//visibility:public"],
    deps = ["//server/util/log"],
)

go_test(
    name = "simruntime_test",
    srcs = ["simruntime_test.go"],
    embed = [":simruntime"],
    deps = ["@com_github_stretchr_testify//require"],
)
