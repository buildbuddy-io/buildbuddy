load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

package(default_visibility = ["//visibility:public"])

go_library(
    name = "grpc_compression",
    srcs = [
        "grpc_compression.go",
        "zstd.go",
    ],
    importpath = "github.com/buildbuddy-io/buildbuddy/server/util/grpc_compression",
    deps = [
        "@com_github_klauspost_compress//zstd",
        "@org_golang_google_grpc//:grpc",
        "@org_golang_google_grpc//encoding",
        "@org_golang_google_grpc//encoding/gzip",
    ],
)

go_test(
    name = "grpc_compression_test",
    srcs = [
        "grpc_compression_test.go",
        "select_test.go",
    ],
    embed = [":grpc_compression"],
    deps = [
        "@com_github_stretchr_testify//require",
        "@org_golang_google_grpc//:grpc",
        "@org_golang_google_grpc//credentials/insecure",
        "@org_golang_google_grpc//stats",
        "@org_golang_google_protobuf//types/known/wrapperspb",
    ],
)
