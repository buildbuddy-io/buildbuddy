load("@io_bazel_rules_go//go:def.bzl", "go_test")

go_test(
    name = "grpc_prometheus_test",
    size = "small",
    srcs = ["grpc_prometheus_test.go"],
    deps = [
        "@com_github_grpc_ecosystem_go_grpc_middleware_providers_prometheus//:prometheus",
        "@com_github_prometheus_client_golang//prometheus",
        "@com_github_prometheus_client_model//io/prometheus/client:go",
        "@com_github_stretchr_testify//require",
        "@org_golang_google_grpc//:grpc",
        "@org_golang_google_grpc//codes",
        "@org_golang_google_grpc//status",
    ],
)
