"""Shared constants for BuildBuddy image rules."""

APP_PACKAGE_ROOT = "app"
EXECUTOR_PACKAGE_ROOT = "executor"

# Gets the configuration for a rules_img index without building the image.
# attach via:
# --aspects=//images:common.bzl%deploy_config_aspect --output_groups=load_config
# or:
# --aspects=//images:common.bzl%deploy_config_aspect --output_groups=manifest_tags
def deploy_config_aspect_impl(target, ctx):
    outs = [
        out
        for action in target.actions
        for out in action.outputs.to_list()
        if out.basename.endswith(".json") and not out.basename.endswith(".template_request.json")
    ]
    return [OutputGroupInfo(
        load_config = depset([
            out
            for out in outs
            if out.basename == ctx.rule.attr.name + ".configuration.json"
        ]),
        manifest_tags = depset([
            out
            for out in outs
            if out.basename.startswith(ctx.rule.attr.name + ".manifest_tags.")
        ]),
    )]

deploy_config_aspect = aspect(implementation = deploy_config_aspect_impl)
