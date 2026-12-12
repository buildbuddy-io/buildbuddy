load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

package(default_visibility = ["//enterprise:__subpackages__"])

go_library(
    name = "jwtauth",
    srcs = ["jwtauth.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/enterprise/server/jwtauth",
    deps = [
        "//enterprise/server/auth",
        "//enterprise/server/remoteauth/publickeys",
        "//proto:auth_go_proto",
        "//server/real_environment",
        "//server/util/claims",
        "//server/util/flag",
        "//server/util/status",
        "@com_github_golang_jwt_jwt_v4//:jwt",
    ],
)

go_test(
    name = "jwtauth_test",
    size = "small",
    srcs = ["jwtauth_test.go"],
    embed = [":jwtauth"],
    deps = [
        "//enterprise/server/auth",
        "//enterprise/server/auth_service",
        "//enterprise/server/remoteauth/publickeys",
        "//proto:auth_go_proto",
        "//proto:capability_go_proto",
        "//server/interfaces",
        "//server/real_environment",
        "//server/testutil/testenv",
        "//server/testutil/testkeys",
        "//server/util/authutil",
        "//server/util/claims",
        "//server/util/status",
        "//server/util/testing/flags",
        "@com_github_golang_jwt_jwt_v4//:jwt",
        "@com_github_jonboulle_clockwork//:clockwork",
        "@com_github_stretchr_testify//require",
        "@org_golang_google_grpc//:grpc",
    ],
)
