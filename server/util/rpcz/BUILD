load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

go_library(
    name = "rpcz",
    srcs = ["rpcz.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/server/util/rpcz",
    visibility = ["//visibility:public"],
    deps = [
        "//server/util/flag",
        "//server/util/log",
        "@com_github_jonboulle_clockwork//:clockwork",
        "@com_github_prometheus_client_golang//prometheus",
        "@com_github_rs_zerolog//:zerolog",
        "@org_golang_google_grpc//:grpc",
        "@org_golang_google_grpc//codes",
        "@org_golang_google_grpc//peer",
        "@org_golang_google_grpc//stats",
        "@org_golang_google_grpc//status",
    ],
)

go_test(
    name = "rpcz_test",
    srcs = [
        "rpcz_internal_test.go",
        "rpcz_test.go",
    ],
    embed = [":rpcz"],
    deps = [
        "//proto:ping_service_go_proto",
        "//server/util/log",
        "//server/util/rpcutil",
        "//server/util/rpcz/page",
        "@com_github_jonboulle_clockwork//:clockwork",
        "@com_github_prometheus_client_golang//prometheus",
        "@com_github_prometheus_client_golang//prometheus/testutil",
        "@com_github_rs_zerolog//:zerolog",
        "@com_github_rs_zerolog//log",
        "@com_github_stretchr_testify//require",
        "@io_opentelemetry_go_contrib_instrumentation_google_golang_org_grpc_otelgrpc//:otelgrpc",
        "@org_golang_google_grpc//:grpc",
        "@org_golang_google_grpc//codes",
        "@org_golang_google_grpc//credentials/insecure",
        "@org_golang_google_grpc//peer",
        "@org_golang_google_grpc//stats",
        "@org_golang_google_grpc//status",
        "@org_golang_google_grpc//test/bufconn",
        "@org_golang_google_protobuf//types/known/wrapperspb",
    ],
)
