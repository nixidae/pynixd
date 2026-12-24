"""One workload on one kind of builder, from the node: prints its times as JSON (nixidae/nixidae#1544).

Every time is ``/proc/uptime``'s, which a sandbox reads too: a small build writes the second it started, so
``started`` needs no log. The clock ticks in hundredths of a second.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Final

SMALL: Final = "read up _ < /proc/uptime; echo $up > $out"
HOLD: Final = (
    "read up _ < /proc/uptime; ($tools/bin/head -c 1024m /dev/zero; $tools/bin/sleep 15)"
    " | $tools/bin/tail -c 1024m > /dev/null; echo $up > $out"
)
"""``tail`` keeps 1 GiB until its input ends."""
LARGE: Final = "read up _ < /proc/uptime; echo $up $input > $out"


def uptime() -> float:
    return float(Path("/proc/uptime").read_text().split()[0])


def store_path(path: str) -> str:
    return f'"${{builtins.storePath "{path}"}}"'


def shell(kind: str, settings: dict[str, str], script: str, extra: str = "") -> str:
    return (
        f'derivation {{ name = "builders-${{nonce}}-${{toString i}}"; system = "{settings["system"]}";'
        f' builder = "${{builtins.storePath "{settings["busybox"]}"}}/bin/sh"; args = [ "-c" script ]; {extra}'
        f' requiredSystemFeatures = [ "{kind}" ]; }}'
    ).replace("script", json.dumps(script).replace("$", "\\$"), 1)


def compile_hello(kind: str, settings: dict[str, str]) -> str:
    """GNU hello by stdenv: unpack, configure, make, install."""
    return (
        f'derivation {{ name = "hello-${{nonce}}-${{toString i}}"; system = "{settings["system"]}";'
        f' builder = "${{builtins.storePath "{settings["bash"]}"}}/bin/bash";'
        ' args = [ "-e" "-c" "source $stdenv/setup; genericBuild" ];'
        f" stdenv = {store_path(settings['stdenv'])}; src = {store_path(settings['helloSrc'])};"
        ' enableParallelBuilding = "1";'
        f' requiredSystemFeatures = [ "{kind}" ]; }}'
    )


def run(command: list[str]) -> str:
    done = subprocess.run(command, capture_output=True, text=True, check=False)
    if done.returncode != 0:
        sys.exit(f"{command[0]} exited {done.returncode}:\n{done.stderr[-4000:]}")
    return done.stdout


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("kind")
    parser.add_argument("workload", choices=("small", "large", "compile", "hold"))
    parser.add_argument("count", type=int)
    parser.add_argument("settings", type=json.loads)
    options = parser.parse_args()
    settings = options.settings
    match options.workload:
        case "small":
            body = shell(options.kind, settings, SMALL)
        case "hold":
            body = shell(options.kind, settings, HOLD, f"tools = {store_path(settings['busybox'])};")
        case "large":
            body = shell(options.kind, settings, LARGE, f"input = {store_path(settings['large'])};")
        case _:
            body = compile_hello(options.kind, settings)
    expression = f'let nonce = "{uuid.uuid4().hex[:8]}"; in builtins.genList (i: {body}) {options.count}'
    drvs = run(["nix-instantiate", "--expr", expression]).split()
    asked = uptime()
    began = time.monotonic()
    outs = run(["nix-store", "--realise", "--max-jobs", str(options.count), *drvs]).split()
    seconds = time.monotonic() - began
    starts = (
        [] if options.workload == "compile" else sorted(float(Path(out).read_text().split()[0]) - asked for out in outs)
    )
    json.dump({"seconds": round(seconds, 2), "started": [round(at, 2) for at in starts]}, sys.stdout)


if __name__ == "__main__":
    main()
