load("@io_bazel_rules_go//go:def.bzl", "go_library", "go_test")

package(default_visibility = ["//enterprise:__subpackages__"])

go_library(
    name = "oidc_trust",
    srcs = [
        "oidc_trust.go",
        "provider_cache.go",
    ],
    importpath = "github.com/buildbuddy-io/buildbuddy/enterprise/server/oidc_trust",
    deps = [
        "//proto:capability_go_proto",
        "//proto:oidc_go_proto",
        "//server/environment",
        "//server/http/httpclient",
        "//server/interfaces",
        "//server/real_environment",
        "//server/tables",
        "//server/util/authutil",
        "//server/util/capabilities",
        "//server/util/db",
        "//server/util/flag",
        "//server/util/log",
        "//server/util/lru",
        "//server/util/status",
        "//third_party/singleflight",
        "@com_github_coreos_go_oidc_v3//oidc",
        "@com_github_go_jose_go_jose_v4//:go-jose",
        "@com_github_jonboulle_clockwork//:clockwork",
        "@org_golang_google_protobuf//encoding/protojson",
    ],
)

go_test(
    name = "oidc_trust_test",
    srcs = [
        "export_test.go",
        "oidc_trust_test.go",
        "provider_cache_test.go",
    ],
    embed = [":oidc_trust"],
    deps = [
        "//enterprise/server/testutil/enterprise_testauth",
        "//enterprise/server/testutil/enterprise_testenv",
        "//proto:capability_go_proto",
        "//proto:oidc_go_proto",
        "//server/environment",
        "//server/tables",
        "//server/testutil/testauth",
        "//server/util/status",
        "//server/util/testing/flags",
        "@com_github_coreos_go_oidc_v3//oidc",
        "@com_github_go_jose_go_jose_v4//:go-jose",
        "@com_github_golang_jwt_jwt_v4//:jwt",
        "@com_github_google_go_cmp//cmp",
        "@com_github_jonboulle_clockwork//:clockwork",
        "@com_github_stretchr_testify//require",
        "@org_golang_google_grpc//codes",
        "@org_golang_google_grpc//status",
        "@org_golang_google_protobuf//testing/protocmp",
    ],
)
