load("@io_bazel_rules_go//go:def.bzl", "go_binary", "go_library")

go_binary(
    name = "demo",
    embed = [":demo_lib"],
    tags = ["manual"],
    visibility = ["//visibility:public"],
)

go_library(
    name = "demo_lib",
    srcs = ["demo.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/server/util/rpcz/demo",
    visibility = ["//visibility:private"],
    deps = [
        "//proto:ping_service_go_proto",
        "//server/util/log",
        "//server/util/rpcz",
        "//server/util/rpcz/grpctrack",
        "//server/util/rpcz/page",
        "//server/util/rpcz/tracker",
        "@org_golang_google_grpc//:grpc",
        "@org_golang_google_grpc//credentials/insecure",
        "@org_golang_google_protobuf//types/known/wrapperspb",
    ],
)
