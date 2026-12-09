load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

go_library(
    name = "shardedlru",
    srcs = ["shardedlru.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/server/util/shardedlru",
    visibility = ["//visibility:public"],
    deps = [
        "//server/util/lru",
        "//server/util/status",
    ],
)

go_test(
    name = "shardedlru_test",
    size = "small",
    srcs = ["shardedlru_test.go"],
    deps = [
        ":shardedlru",
        "//server/util/lru",
        "@com_github_stretchr_testify//require",
    ],
)
