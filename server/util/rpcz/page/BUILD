load("@io_bazel_rules_go//go:def.bzl", "go_library")

go_library(
    name = "page",
    srcs = ["page.go"],
    embedsrcs = ["page.html"],
    importpath = "github.com/buildbuddy-io/buildbuddy/server/util/rpcz/page",
    visibility = ["//visibility:public"],
    deps = [
        "//server/util/log",
        "//server/util/rpcz",
    ],
)
