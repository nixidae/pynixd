"""Compiles, a link, and where they run."""

REMOTE = read_root_config("reapi", "remote") == "true"
CC = read_root_config("reapi", "cc")

def _platforms(ctx):
    platform = ExecutionPlatformInfo(
        label = ctx.label.raw_target(),
        configuration = ConfigurationInfo(constraints = {}, values = {}),
        executor_config = CommandExecutorConfig(
            local_enabled = not REMOTE,
            remote_enabled = REMOTE,
            remote_execution_properties = {"OSFamily": "linux"} if REMOTE else None,
            remote_execution_use_case = "buck2-default" if REMOTE else None,
            remote_output_paths = "output_paths" if REMOTE else None,
        ),
    )
    return [DefaultInfo(), ExecutionPlatformRegistrationInfo(platforms = [platform])]

platforms = rule(impl = _platforms, attrs = {})

def _program(ctx):
    objects = []
    for src, headers in ctx.attrs.srcs.items():
        name = src.short_path.split("/")[-1].removesuffix(".c") + ".o"
        out = ctx.actions.declare_output(name)
        command = cmd_args(CC, "-O2", "-Iinclude", "-c", src, "-o", out.as_output(), hidden = headers)
        ctx.actions.run(command, category = "compile", identifier = name)
        objects.append(out)
    program = ctx.actions.declare_output("program")
    ctx.actions.run(cmd_args(CC, "-o", program.as_output(), objects), category = "link")
    built = ctx.actions.copied_dir("built", {file.short_path: file for file in objects + [program]})
    return [DefaultInfo(default_output = built)]

program = rule(
    impl = _program,
    attrs = {"srcs": attrs.dict(key = attrs.source(), value = attrs.list(attrs.source()))},
)
