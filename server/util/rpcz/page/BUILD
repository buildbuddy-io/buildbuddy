load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

go_library(
    name = "page",
    srcs = ["page.go"],
    embedsrcs = ["page.html"],
    importpath = "github.com/buildbuddy-io/buildbuddy/server/util/rpcz/page",
    visibility = ["//visibility:public"],
    deps = [
        "//server/util/log",
        "//server/util/rpcz/tracker",
    ],
)

go_test(
    name = "page_test",
    srcs = ["page_test.go"],
    deps = [
        ":page",
        "//server/util/rpcz/tracker",
        "@com_github_jonboulle_clockwork//:clockwork",
        "@com_github_stretchr_testify//require",
        "@org_golang_x_net//html",
    ],
)
