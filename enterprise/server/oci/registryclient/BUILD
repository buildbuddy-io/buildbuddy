load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

package(default_visibility = ["//enterprise:__subpackages__"])

go_library(
    name = "registryclient",
    srcs = ["registryclient.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/enterprise/server/oci/registryclient",
    deps = [
        "//proto:oci_fetcher_go_proto",
        "//proto:registry_go_proto",
        "//server/http/httpclient",
        "//server/interfaces",
        "//server/util/flag",
        "//server/util/hash",
        "//server/util/log",
        "//server/util/lru",
        "//server/util/status",
        "@com_github_google_go_containerregistry//pkg/authn",
        "@com_github_google_go_containerregistry//pkg/name",
        "@com_github_google_go_containerregistry//pkg/v1:pkg",
        "@com_github_google_go_containerregistry//pkg/v1/remote",
        "@com_github_google_go_containerregistry//pkg/v1/remote/transport",
    ],
)

go_test(
    name = "registryclient_test",
    srcs = ["registryclient_test.go"],
    deps = [
        ":registryclient",
        "//server/http/httpclient",
        "//server/interfaces",
        "//server/util/status",
        "//server/util/testing/flags",
        "@com_github_google_go_containerregistry//pkg/v1/remote/transport",
        "@com_github_stretchr_testify//require",
    ],
)
