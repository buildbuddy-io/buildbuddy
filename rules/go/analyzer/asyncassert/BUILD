load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

go_library(
    name = "asyncassert",
    srcs = ["asyncassert.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/rules/go/analyzer/asyncassert",
    visibility = ["//:__pkg__"],
    deps = [
        "@org_golang_x_tools//go/analysis",
        "@org_golang_x_tools//go/analysis/passes/inspect",
        "@org_golang_x_tools//go/ast/inspector",
        "@org_golang_x_tools//go/types/typeutil",
    ],
)

go_test(
    name = "asyncassert_test",
    srcs = ["asyncassert_test.go"],
    deps = [
        ":asyncassert",
        "@com_github_stretchr_testify//require",
        "@org_golang_x_tools//go/analysis",
        "@org_golang_x_tools//go/analysis/passes/inspect",
        "@org_golang_x_tools//go/ast/inspector",
    ],
)
