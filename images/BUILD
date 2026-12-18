load("@bazel_skylib//rules:common_settings.bzl", "bool_flag")

bool_flag(
    name = "enable_update_latest_tag",
    build_setting_default = False,
)

config_setting(
    name = "update_latest_tag",
    flag_values = {":enable_update_latest_tag": "True"},
    visibility = ["//visibility:public"],
)
