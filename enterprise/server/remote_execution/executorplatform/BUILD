load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

package(default_visibility = ["//enterprise:__subpackages__"])

go_library(
    name = "executorplatform",
    srcs = ["executorplatform.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/executorplatform",
    deps = [
        "//enterprise/server/auth",
        "//enterprise/server/remote_execution/execution_experiments",
        "//enterprise/server/util/ci_runner_env",
        "//proto:capability_go_proto",
        "//proto:remote_execution_go_proto",
        "//server/environment",
        "//server/interfaces",
        "//server/metrics",
        "//server/util/flag",
        "//server/util/log",
        "//server/util/platform",
        "//server/util/shlex",
        "//server/util/status",
        "//server/util/usageutil",
    ],
)

go_test(
    name = "executorplatform_test",
    srcs = ["executorplatform_test.go"],
    embed = [":executorplatform"],
    deps = [
        "//enterprise/server/auth",
        "//enterprise/server/clientidentity",
        "//enterprise/server/remote_execution/execution_experiments",
        "//enterprise/server/util/ci_runner_env",
        "//proto:capability_go_proto",
        "//proto:experiments_go_proto",
        "//proto:remote_execution_go_proto",
        "//server/interfaces",
        "//server/metrics",
        "//server/testutil/testenv",
        "//server/testutil/testmetrics",
        "//server/util/authutil",
        "//server/util/claims",
        "//server/util/expflag",
        "//server/util/platform",
        "//server/util/status",
        "//server/util/testing/flags",
        "@com_github_golang_jwt_jwt_v4//:jwt",
        "@com_github_google_go_cmp//cmp",
        "@com_github_jonboulle_clockwork//:clockwork",
        "@com_github_stretchr_testify//assert",
        "@com_github_stretchr_testify//require",
        "@org_golang_google_grpc//metadata",
        "@org_golang_google_protobuf//encoding/prototext",
        "@org_golang_google_protobuf//testing/protocmp",
    ],
)
