load("@builtin//struct.star", "module")
load("@builtin//encoding.star", "json")

def init(ctx):
    return module(
        "config",
        step_config = json.encode({"rules": [
            {"name": n, "action": n, "remote": True, "strict_remote": True, "use_system_input": True,
             "platform": {"OSFamily": "linux"}, "timeout": "15m"}
            for n in ["cc", "cxx", "asm"]
        ]}),
        filegroups = {},
        handlers = {},
    )
