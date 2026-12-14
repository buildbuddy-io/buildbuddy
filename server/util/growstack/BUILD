load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

package(default_visibility = ["//visibility:public"])

go_library(
    name = "growstack",
    srcs = ["growstack.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/server/util/growstack",
)

go_test(
    name = "growstack_test",
    size = "small",
    srcs = ["growstack_test.go"],
    deps = [
        ":growstack",
        "@com_github_stretchr_testify//require",
    ],
)
