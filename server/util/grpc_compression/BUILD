load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

package(default_visibility = ["//visibility:public"])

go_library(
    name = "grpc_compression",
    srcs = ["grpc_compression.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/server/util/grpc_compression",
    deps = [
        "@org_golang_google_grpc//:grpc",
        "@org_golang_google_grpc//encoding/gzip",
    ],
)
