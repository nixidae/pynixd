"""A compiler by its path, and where actions run."""

load("@prelude//cxx:cxx_toolchain_types.bzl", "LinkerType")
load("@prelude//toolchains:cxx.bzl", "CxxToolsInfo")

REMOTE = read_root_config("reapi", "remote") == "true"
CC = read_root_config("reapi", "cc")
AR = read_root_config("reapi", "ar")
PYTHON = read_root_config("reapi", "python")

def _tools(ctx):
    return [DefaultInfo(), CxxToolsInfo(
        archiver = AR,
        archiver_type = "gnu",
        asm_compiler = CC,
        asm_compiler_type = "gcc",
        compiler = CC,
        compiler_type = "gcc",
        cxx_compiler = CC,
        linker = CC,
        linker_type = LinkerType("gnu"),
    )]

tools = rule(impl = _tools, attrs = {})

def _platforms(ctx):
    constraints = dict()
    constraints.update(ctx.attrs.cpu[ConfigurationInfo].constraints)
    constraints.update(ctx.attrs.os[ConfigurationInfo].constraints)
    platform = ExecutionPlatformInfo(
        label = ctx.label.raw_target(),
        configuration = ConfigurationInfo(constraints = constraints, values = {}),
        executor_config = CommandExecutorConfig(
            # The prelude links and archives on the host.
            local_enabled = True,
            remote_enabled = REMOTE,
            use_limited_hybrid = REMOTE,
            remote_execution_properties = {"OSFamily": "linux"} if REMOTE else None,
            remote_execution_use_case = "buck2-default" if REMOTE else None,
            remote_output_paths = "output_paths" if REMOTE else None,
        ),
    )
    return [DefaultInfo(), ExecutionPlatformRegistrationInfo(platforms = [platform])]

platforms = rule(
    impl = _platforms,
    attrs = {"cpu": attrs.dep(), "os": attrs.dep()},
)
