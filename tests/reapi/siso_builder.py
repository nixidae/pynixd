"""The builder of a `reapi` derivation: Siso compiles `$src/*.c` through the build's own REAPI socket.

`strict_remote` forbids a local compile. `$out/compiles.json` maps each object to whether the cache had it.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

MAIN_STAR = """
load("@builtin//encoding.star", "json")
load("@builtin//struct.star", "module")

def init(ctx):
    rule = {
        "name": "cc", "action": "cc", "remote": True, "strict_remote": True, "use_system_input": True,
        "platform": {"OSFamily": "linux"}, "timeout": "120s",
    }
    return module("config", step_config = json.encode({"rules": [rule]}), filegroups = {}, handlers = {})
"""


def main() -> int:
    env = os.environ
    root = Path(env["NIX_BUILD_TOP"]) / "root"
    (root / "build/config/siso").mkdir(parents=True)
    (root / "build/config/siso/main.star").write_text(MAIN_STAR)
    shutil.copytree(env["src"], root / "src", copy_function=shutil.copyfile)
    for directory, _, _ in os.walk(root / "src"):
        Path(directory).chmod(0o755)
    out = root / "out/x"
    out.mkdir(parents=True)
    sources = sorted(path.stem for path in (root / "src").glob("*.c"))
    ninja = [
        "rule cc",
        f"  command = {env['cc']}/bin/cc {env.get('flags', '')} -MD -MF $out.d -c $in -o $out",
        "  depfile = $out.d",
        "  deps = gcc",
        *(f"build obj/{name}.o: cc ../../src/{name}.c" for name in sources),
        "build build.ninja: phony",
        f"default {' '.join(f'obj/{name}.o' for name in sources)}",
    ]
    (out / "build.ninja").write_text("\n".join(ninja) + "\n")
    done = subprocess.run(
        [f"{env['siso']}/bin/siso", "ninja", "-strict_remote", "-reapi_insecure", "-reapi_instance", "", "-C", "out/x"],
        cwd=root,
        env={
            "HOME": env["NIX_BUILD_TOP"],
            "TMPDIR": env["NIX_BUILD_TOP"],
            "SISO_REAPI_ADDRESS": f"unix://{env['REAPI_SOCKET']}",
            "RBE_service_no_security": "true",
        },
        check=False,
    )
    if done.returncode:
        for log in (out / "siso_output", out / "siso_failed_commands.sh"):
            if log.exists():
                sys.stderr.write(log.read_text())
        return done.returncode
    if env.get("fail"):
        return 1
    steps = [json.loads(line) for line in (out / "siso_metrics.json").read_text().splitlines()]
    if env.get("check"):
        for name in sources:
            again = [f"{env['cc']}/bin/cc", *env["flags"].split(), "-c", f"../../src/{name}.c", "-o", "again.o"]
            subprocess.run(again, cwd=out, env={}, check=True)
            if (out / "again.o").read_bytes() != (out / f"obj/{name}.o").read_bytes():
                raise SystemExit(f"{name}.o is not what the compiler makes of it")
    result = Path(env["out"])
    result.mkdir()
    compiles = {step["outputs"][0]: bool(step.get("cached")) for step in steps if step.get("action") == "cc"}
    (result / "compiles.json").write_text(json.dumps(compiles))
    for name in sources:
        shutil.copyfile(out / f"obj/{name}.o", result / f"{name}.o")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
