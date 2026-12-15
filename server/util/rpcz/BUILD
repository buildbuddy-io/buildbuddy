load("@io_bazel_rules_go//go:def.bzl", "go_library")

go_library(
    name = "rpcz",
    srcs = ["rpcz.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/server/util/rpcz",
    visibility = ["//visibility:public"],
    deps = [
        "//server/util/flag",
        "//server/util/rpcz/grpctrack",
        "//server/util/rpcz/page",
        "//server/util/rpcz/tracker",
        "@com_github_prometheus_client_golang//prometheus",
        "@org_golang_google_grpc//:grpc",
    ],
)
