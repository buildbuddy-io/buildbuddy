load("@rules_cc//cc:cc_binary.bzl", "cc_binary")
load(":tsan_test.bzl", "tsan_test")

cc_binary(
    name = "initialization_test_binary",
    testonly = True,
    srcs = ["initialization_test.cc"],
    tags = ["manual"],
)

tsan_test(
    name = "initialization_test",
    size = "small",
    binary = ":initialization_test_binary",
    target_compatible_with = [
        "@platforms//os:linux",
    ],
)
