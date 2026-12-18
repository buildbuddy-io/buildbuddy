load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

package(default_visibility = ["//enterprise:__subpackages__"])

go_library(
    name = "githubauth",
    srcs = ["githubauth.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/enterprise/server/githubauth",
    visibility = ["//visibility:public"],
    deps = [
        "//server/backends/github",
        "//server/environment",
        "//server/interfaces",
        "//server/tables",
        "//server/util/authutil",
        "//server/util/claims",
        "//server/util/cookie",
        "//server/util/log",
        "//server/util/status",
        "@com_github_golang_jwt_jwt_v4//:jwt",
        "@com_github_google_uuid//:uuid",
    ],
)

go_test(
    name = "githubauth_test",
    srcs = ["githubauth_test.go"],
    embed = [":githubauth"],
    deps = [
        "//enterprise/server/experiments",
        "//server/backends/github",
        "//server/testutil/testenv",
        "//server/util/testing/flags",
        "@com_github_golang_jwt_jwt_v4//:jwt",
        "@com_github_open_feature_go_sdk//openfeature",
        "@com_github_open_feature_go_sdk//openfeature/memprovider",
        "@com_github_open_feature_go_sdk//openfeature/testing",
        "@com_github_stretchr_testify//require",
    ],
)
