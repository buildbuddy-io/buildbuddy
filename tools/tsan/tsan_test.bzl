"""Runs a prebuilt C++ test binary with ThreadSanitizer enabled."""

def _tsan_transition_impl(_settings, _attr):
    return {"@llvm//config:tsan": True}

_tsan_transition = transition(
    implementation = _tsan_transition_impl,
    inputs = [],
    outputs = ["@llvm//config:tsan"],
)

def _tsan_test_impl(ctx):
    executable = ctx.actions.declare_file(ctx.label.name)
    ctx.actions.symlink(
        output = executable,
        target_file = ctx.executable.binary,
        is_executable = True,
    )
    return [DefaultInfo(
        executable = executable,
        runfiles = ctx.attr.binary[0][DefaultInfo].default_runfiles,
    )]

tsan_test = rule(
    implementation = _tsan_test_impl,
    attrs = {
        "binary": attr.label(
            cfg = _tsan_transition,
            executable = True,
            mandatory = True,
        ),
    },
    test = True,
)
