load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

go_library(
    name = "rpcaudit",
    srcs = ["rpcaudit.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/server/util/rpcaudit",
    visibility = ["//visibility:public"],
    deps = [
        "//server/util/claims",
        "//server/util/clientip",
        "//server/util/log",
        "//server/util/useragent",
        "@org_golang_google_grpc//codes",
        "@org_golang_google_grpc//status",
        "@org_golang_google_protobuf//proto",
        "@org_golang_google_protobuf//reflect/protoreflect",
        "@org_golang_x_time//rate",
    ],
)

go_test(
    name = "rpcaudit_test",
    srcs = ["rpcaudit_test.go"],
    embed = [":rpcaudit"],
    deps = [
        "//proto:api_key_go_proto",
        "//proto:buildbuddy_service_go_proto",
        "//proto:invocation_go_proto",
        "//proto:runner_go_proto",
        "//proto:workflow_go_proto",
        "//proto/api/v1:api_v1_go_proto",
        "//server/util/claims",
        "//server/util/clientip",
        "//server/util/status",
        "//server/util/useragent",
        "@com_github_rs_zerolog//:zerolog",
        "@com_github_rs_zerolog//log",
        "@com_github_stretchr_testify//require",
        "@org_golang_google_grpc//:grpc",
        "@org_golang_x_time//rate",
    ],
)
