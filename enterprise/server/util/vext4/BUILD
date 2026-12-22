load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

package(default_visibility = ["//enterprise:__subpackages__"])

go_library(
    name = "vext4",
    srcs = [
        "encode.go",
        "layout.go",
        "store.go",
        "tree.go",
        "vext4.go",
        "write.go",
    ],
    importpath = "github.com/buildbuddy-io/buildbuddy/enterprise/server/util/vext4",
    target_compatible_with = ["@platforms//os:linux"],
    deps = select({
        "@io_bazel_rules_go//go/platform:linux": [
            "//proto:remote_execution_go_proto",
            "//server/cache/dirtools",
            "//server/remote_cache/digest",
            "@org_golang_x_sync//errgroup",
        ],
        "//conditions:default": [],
    }),
)

go_test(
    name = "vext4_test",
    srcs = ["vext4_test.go"],
    exec_properties = {
        # The tests compare images with what mke2fs writes, and inspect them
        # with debugfs and e2fsck. Those tools are part of e2fsprogs, which the
        # plain Ubuntu image includes. Pin the image by digest (Ubuntu 26.04,
        # e2fsprogs 1.47.2) so that the tests always run the same version of
        # the tools.
        "test.container-image": "docker://mirror.gcr.io/library/ubuntu@sha256:da6fc2be547864451aa253836dd926da33623312df4a9a243e35dc877c378a78",
        # The tests mount images with VBD, which is a FUSE filesystem, and
        # through loop devices. Tests can only do that as root in a VM.
        "test.workload-isolation-type": "firecracker",
        # The tests write their files to /dev/shm (see tmpfsTempDir in the
        # test), which is in VM memory. Request enough memory for the trees
        # and the images.
        "test.EstimatedMemory": "4GB",
    },
    target_compatible_with = ["@platforms//os:linux"],
    deps = select({
        "@io_bazel_rules_go//go/platform:linux": [
            ":vext4",
            "//enterprise/server/remote_execution/vbd",
            "//enterprise/server/util/ext4",
            "//proto:remote_execution_go_proto",
            "//server/remote_cache/digest",
            "//server/testutil/testfs",
            "@com_github_stretchr_testify//require",
            "@org_golang_x_sys//unix",
        ],
        "//conditions:default": [],
    }),
)
