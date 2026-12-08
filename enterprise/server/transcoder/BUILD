load("@io_bazel_rules_go//go:def.bzl", "go_library")

go_library(
    name = "transcoder",
    srcs = ["transcoder.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/enterprise/server/transcoder",
    visibility = ["//visibility:public"],
    deps = [
        "//proto:remote_execution_go_proto",
        "//proto:resource_go_proto",
        "//proto:storage_go_proto",
        "//server/environment",
        "//server/remote_cache/digest",
        "//server/util/bytebufferpool",
        "//server/util/compression",
        "//server/util/ioutil",
        "//server/util/status",
    ],
)
