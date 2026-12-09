load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

package(default_visibility = ["//enterprise:__subpackages__"])

go_library(
    name = "testutil",
    testonly = 1,
    srcs = ["testutil.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/testutil",
    visibility = ["//visibility:public"],
    deps = [
        "//enterprise/server/filestore",
        "//enterprise/server/raft/bringup",
        "//enterprise/server/raft/client",
        "//enterprise/server/raft/config",
        "//enterprise/server/raft/constants",
        "//enterprise/server/raft/header",
        "//enterprise/server/raft/logger",
        "//enterprise/server/raft/rbuilder",
        "//enterprise/server/raft/registry",
        "//enterprise/server/raft/replica",
        "//enterprise/server/raft/sender",
        "//enterprise/server/raft/store",
        "//enterprise/server/util/pebblev2",
        "//proto:raft_go_proto",
        "//proto:storage_go_proto",
        "//server/gossip",
        "//server/interfaces",
        "//server/testutil/mockgcs",
        "//server/testutil/testdigest",
        "//server/testutil/testenv",
        "//server/testutil/testfs",
        "//server/testutil/testport",
        "//server/util/disk",
        "//server/util/grpc_server",
        "//server/util/log",
        "//server/util/status",
        "@com_github_cockroachdb_pebble_v2//vfs",
        "@com_github_google_uuid//:uuid",
        "@com_github_jonboulle_clockwork//:clockwork",
        "@com_github_lni_dragonboat_v4//:dragonboat",
        "@com_github_lni_dragonboat_v4//client",
        "@com_github_lni_dragonboat_v4//config",
        "@com_github_lni_dragonboat_v4//raftio",
        "@com_github_lni_dragonboat_v4//statemachine",
        "@com_github_lni_goutils//random",
        "@com_github_stretchr_testify//require",
        "@org_golang_x_sync//errgroup",
    ],
)

go_test(
    name = "testutil_test",
    srcs = ["testutil_test.go"],
    exec_properties = {
        "test.EstimatedComputeUnits": "8",
        "test.EstimatedMemory": "8GB",
    } | select({
        "@io_bazel_rules_go//go/platform:linux": {
            "test.workload-isolation-type": "firecracker",
        },
        "//conditions:default": {},
    }),
    deps = [
        ":testutil",
        "@com_github_jonboulle_clockwork//:clockwork",
    ],
)
