load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

go_library(
    name = "rotatingbloom",
    srcs = ["rotatingbloom.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/server/util/rotatingbloom",
    visibility = ["//visibility:public"],
    deps = [
        "@com_github_bits_and_blooms_bloom_v3//:bloom",
        "@com_github_jonboulle_clockwork//:clockwork",
    ],
)

go_test(
    name = "rotatingbloom_test",
    srcs = ["rotatingbloom_test.go"],
    deps = [
        ":rotatingbloom",
        "@com_github_jonboulle_clockwork//:clockwork",
        "@com_github_stretchr_testify//assert",
    ],
)
