load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

go_library(
    name = "grpctrack",
    srcs = ["grpctrack.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/server/util/rpcz/grpctrack",
    visibility = ["//visibility:public"],
    deps = [
        "//server/util/log",
        "//server/util/rpcz/tracker",
        "@org_golang_google_grpc//:grpc",
        "@org_golang_google_grpc//codes",
        "@org_golang_google_grpc//peer",
        "@org_golang_google_grpc//stats",
        "@org_golang_google_grpc//status",
    ],
)

go_test(
    name = "grpctrack_test",
    srcs = ["grpctrack_test.go"],
    deps = [
        ":grpctrack",
        "//proto:ping_service_go_proto",
        "//server/util/log",
        "//server/util/rpcutil",
        "//server/util/rpcz/page",
        "//server/util/rpcz/tracker",
        "@com_github_jonboulle_clockwork//:clockwork",
        "@com_github_stretchr_testify//require",
        "@io_opentelemetry_go_contrib_instrumentation_google_golang_org_grpc_otelgrpc//:otelgrpc",
        "@org_golang_google_grpc//:grpc",
        "@org_golang_google_grpc//codes",
        "@org_golang_google_grpc//credentials/insecure",
        "@org_golang_google_grpc//status",
        "@org_golang_google_grpc//test/bufconn",
        "@org_golang_google_protobuf//types/known/wrapperspb",
    ],
)
