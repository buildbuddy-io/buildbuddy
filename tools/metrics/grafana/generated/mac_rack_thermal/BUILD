load("@io_bazel_rules_go//go:def.bzl", "go_binary", "go_library")

go_library(
    name = "mac_rack_thermal_lib",
    srcs = ["mac_rack_thermal.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/tools/metrics/grafana/generated/mac_rack_thermal",
    visibility = ["//visibility:private"],
    deps = [
        "//tools/metrics/grafana/generated/dash",
        "@com_github_grafana_grafana_foundation_sdk_go//dashboard",
        "@com_github_grafana_grafana_foundation_sdk_go//timeseries",
    ],
)

go_binary(
    name = "mac_rack_thermal",
    embed = [":mac_rack_thermal_lib"],
    visibility = ["//visibility:public"],
)

genrule(
    name = "mac_rack_thermal_json",
    outs = ["mac-rack-thermal.json"],
    cmd = "$(execpath :mac_rack_thermal) > $@",
    tools = [":mac_rack_thermal"],
    visibility = ["//tools/metrics/grafana/generated:__pkg__"],
)
