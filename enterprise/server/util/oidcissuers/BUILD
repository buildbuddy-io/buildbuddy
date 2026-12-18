load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

package(default_visibility = ["//enterprise:__subpackages__"])

go_library(
    name = "oidcissuers",
    srcs = ["oidcissuers.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/enterprise/server/util/oidcissuers",
    deps = [
        "//server/http/httpclient",
        "//server/util/log",
        "//server/util/lru",
        "//server/util/status",
        "//third_party/singleflight",
        "@com_github_coreos_go_oidc_v3//oidc",
        "@com_github_go_jose_go_jose_v4//:go-jose",
        "@com_github_jonboulle_clockwork//:clockwork",
    ],
)

go_test(
    name = "oidcissuers_test",
    srcs = ["oidcissuers_test.go"],
    embed = [":oidcissuers"],
    deps = [
        "//server/util/status",
        "//server/util/testing/flags",
        "@com_github_coreos_go_oidc_v3//oidc",
        "@com_github_golang_jwt_jwt_v4//:jwt",
        "@com_github_jonboulle_clockwork//:clockwork",
        "@com_github_stretchr_testify//require",
    ],
)
