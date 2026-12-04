load("@io_bazel_rules_go//go:def.bzl", "go_library")

package(default_visibility = ["//enterprise:__subpackages__"])

go_library(
    name = "transcoder",
    srcs = ["transcoder.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/enterprise/server/transcoder",
    visibility = ["//visibility:public"],
    deps = [
        "//enterprise/server/filestore",
        "//proto:remote_execution_go_proto",
        "//proto:resource_go_proto",
        "//proto:storage_go_proto",
        "//server/environment",
        "//server/interfaces",
        "//server/remote_cache/digest",
        "//server/util/authutil",
        "//server/util/bytebufferpool",
        "//server/util/compression",
        "//server/util/ioutil",
        "//server/util/log",
        "//server/util/status",
        "@com_github_jonboulle_clockwork//:clockwork",
    ],
)
