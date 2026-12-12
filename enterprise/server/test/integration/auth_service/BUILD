load("@io_bazel_rules_go//go:def.bzl", "go_test")

package(default_visibility = ["//enterprise:__subpackages__"])

go_test(
    name = "auth_service_test",
    srcs = ["auth_service_test.go"],
    deps = [
        "//enterprise/server/testutil/buildbuddy_enterprise",
        "//proto:auth_go_proto",
        "//server/testutil/testkeys",
        "//server/util/grpc_client",
        "@com_github_stretchr_testify//require",
    ],
)
