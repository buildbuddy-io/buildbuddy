load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

package(default_visibility = ["//enterprise:__subpackages__"])

go_library(
    name = "ocifetcher",
    srcs = ["ocifetcher.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/enterprise/server/oci/ocifetcher",
    deps = [
        "//enterprise/server/oci/ocicache",
        "//enterprise/server/oci/registryclient",
        "//proto:bytestream_go_proto",
        "//proto:oci_fetcher_go_proto",
        "//proto:registry_go_proto",
        "//proto:remote_execution_go_proto",
        "//server/metrics",
        "//server/real_environment",
        "//server/util/bytebufferpool",
        "//server/util/claims",
        "//server/util/flag",
        "//server/util/hash",
        "//server/util/log",
        "//server/util/lru",
        "//server/util/status",
        "//third_party/singleflight",
        "@com_github_google_go_containerregistry//pkg/name",
        "@com_github_google_go_containerregistry//pkg/v1:pkg",
    ],
)

go_test(
    name = "ocifetcher_test",
    srcs = ["ocifetcher_test.go"],
    deps = [
        ":ocifetcher",
        "//enterprise/server/oci/ocicache",
        "//enterprise/server/testutil/enterprise_testenv",
        "//enterprise/server/testutil/testregistry",
        "//proto:bytestream_go_proto",
        "//proto:capability_go_proto",
        "//proto:oci_fetcher_go_proto",
        "//proto:registry_go_proto",
        "//proto:remote_execution_go_proto",
        "//server/interfaces",
        "//server/testutil/testauth",
        "//server/testutil/testcache",
        "//server/testutil/testenv",
        "//server/testutil/testhttp",
        "//server/util/claims",
        "//server/util/status",
        "//server/util/testing/flags",
        "@com_github_google_go_cmp//cmp",
        "@com_github_google_go_containerregistry//pkg/name",
        "@com_github_google_go_containerregistry//pkg/v1:pkg",
        "@com_github_stretchr_testify//require",
        "@org_golang_google_grpc//:grpc",
    ],
)
