load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

package(default_visibility = ["//enterprise:__subpackages__"])

go_library(
    name = "publickeys",
    srcs = ["publickeys.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/enterprise/server/remoteauth/publickeys",
    deps = [
        "//proto:auth_go_proto",
        "//server/util/claims",
        "//server/util/log",
        "//server/util/status",
        "@com_github_golang_jwt_jwt_v4//:jwt",
        "@com_github_jonboulle_clockwork//:clockwork",
    ],
)

go_test(
    name = "publickeys_test",
    size = "small",
    srcs = ["publickeys_test.go"],
    deps = [
        ":publickeys",
        "//proto:auth_go_proto",
        "//server/util/claims",
        "//server/util/status",
        "@com_github_golang_jwt_jwt_v4//:jwt",
        "@com_github_jonboulle_clockwork//:clockwork",
        "@com_github_stretchr_testify//require",
        "@org_golang_google_grpc//:grpc",
    ],
)
