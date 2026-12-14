load("@io_bazel_rules_go//go:def.bzl", "go_library")

go_library(
    name = "monitoring",
    srcs = ["monitoring.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/server/util/monitoring",
    visibility = ["//visibility:public"],
    deps = [
        "//server/environment",
        "//server/http/interceptors",
        "//server/util/basicauth",
        "//server/util/flag",
        "//server/util/flagz",
        "//server/util/grpc_server",
        "//server/util/log",
        "//server/util/rpcz",
        "//server/util/rpcz/page",
        "//server/util/status",
        "//server/util/statusz",
        "@com_github_prometheus_client_golang//prometheus",
        "@com_github_prometheus_client_golang//prometheus/collectors",
        "@com_github_prometheus_client_golang//prometheus/promhttp",
        "@com_github_rantav_go_grpc_channelz//:go-grpc-channelz",
        "@com_github_victoriametrics_metrics//:metrics",
        "@org_golang_google_grpc//:grpc",
        "@org_golang_x_net//trace",
    ],
)
