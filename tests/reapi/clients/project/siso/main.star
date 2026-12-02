load("@builtin//encoding.star", "json")
load("@builtin//struct.star", "module")

def init(ctx):
    rules = [
        {
            "name": name, "action": name, "remote": True, "strict_remote": True, "use_system_input": True,
            "platform": {"OSFamily": "linux"}, "timeout": "120s",
        }
        for name in ["cc", "link"]
    ]
    return module("config", step_config = json.encode({"rules": rules}), filegroups = {}, handlers = {})
