load("@io_bazel_rules_go//go:def.bzl", "go_binary", "go_library")
load("//rules:coverage_transitions.bzl", "coverage_free_tool")

package(default_visibility = ["//enterprise:__subpackages__"])

go_library(
    name = "testsyscall_lib",
    srcs = [
        "int80_amd64.go",
        "int80_amd64.s",
        "int80_other.go",
        "testsyscall.go",
    ],
    importpath = "github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/containers/ociruntime/testsyscall",
    target_compatible_with = ["@platforms//os:linux"],
    visibility = ["//visibility:private"],
    deps = ["@org_golang_x_sys//unix"],
)

go_binary(
    name = "testsyscall",
    embed = [":testsyscall_lib"],
    pure = "on",
    static = "on",
)

coverage_free_tool(
    name = "testsyscall_no_cov",
    tags = ["manual"],
    target = ":testsyscall",
)
