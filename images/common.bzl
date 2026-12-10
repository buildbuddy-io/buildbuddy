"""Shared constants for BuildBuddy image rules."""

APP_PACKAGE_ROOT = "app"
EXECUTOR_PACKAGE_ROOT = "executor"

# Gets the configuration for a rules_img index without building the image.
# attach via: --aspects=//images:common.bzl%load_config_aspect --output_groups=load_config
def load_config_aspect_impl(target, ctx):
    return [OutputGroupInfo(load_config = depset([
        out for action in target.actions
        for out in action.outputs.to_list()
        if out.basename == ctx.rule.attr.name + ".configuration.json"
    ]))]
load_config_aspect = aspect(implementation = load_config_aspect_impl)
