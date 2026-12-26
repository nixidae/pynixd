"""Builds a user starts through the daemon socket, and what became of them: shared by tests.handover and tests.upgrade."""

from __future__ import annotations

import contextlib
import shlex
import signal
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence

import anyio
from daemon_helpers import as_tester, store_path
from vivarium_runner import Machine, MachineError

BUILD_SECONDS = 40
HOLD_LIMIT = 900
"""Seconds a held build waits for :func:`release` at most, so a phase that fails before it ends no later."""
HELD_LOOP = f"trap 'released=1' USR1; i=0; while [ -z \"$released\" ] && [ $i -lt {HOLD_LIMIT} ]"
"""The head of a held build's tick loop. A signal, not a file: the build runs in a sandbox, which sees no file of the
guest's. The shell may be the pid 1 of its namespace, which takes a signal from outside only through a handler."""


async def release(machines: Sequence[Machine], job: str) -> int:
    """End *job*'s held build on whichever of *machines* runs it: how many shells took the signal."""
    count = 0
    for vm in machines:
        for pid in await builder_pids(vm, job):
            # A build may end between the listing and the signal.
            with contextlib.suppress(MachineError):
                await vm.proc.signal(pid, signal.SIGUSR1)
                count += 1
    return count


async def long_drv(
    vm: Machine,
    settings: Mapping[str, str],
    job: str,
    seconds: int = BUILD_SECONDS,
    features: Sequence[str] = (),
    *,
    held: bool = False,
) -> tuple[str, str]:
    """A derivation that ticks once a second for `seconds`, needing *features*: its `.drv` and its output.

    *held* ticks until :func:`release` instead: a switch under load took 97 s, longer than any fixed build
    (nixidae/nixidae#2212).
    """
    head = HELD_LOOP if held else f"i=0; while [ $i -lt {seconds} ]"
    script = f"{head}; do echo tick {job} $i; ${{bb}}/bin/sleep 1; i=$((i+1)); done; echo {job} > $out"
    expression = (
        f'let bb = builtins.storePath "{settings["busybox"]}"; in derivation {{'
        f' name = "handover-{job}";'
        f' system = "{settings["system"]}";'
        ' builder = "${bb}/bin/sh";'
        f' args = [ "-c" {nix_string(script)} ];'
        f" requiredSystemFeatures = [ {' '.join(nix_string(feature) for feature in features)} ];"
        " }"
    )
    drv = store_path(await as_tester(vm, f"nix-instantiate --expr {shlex.quote(expression)}"))
    out = (await vm.succeed(f"nix-store -q --outputs {drv}")).stdout.strip()
    return drv, out


def nix_string(text: str) -> str:
    return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'


async def builder_pids(vm: Machine, job: str) -> list[int]:
    """The pids of the build's shells that still run. Their arguments carry the job's name."""
    return [p["pid"] for p in await vm.proc.find("sh", command=f"tick {job} ")]


async def builder_alive(vm: Machine, job: str) -> bool:
    return bool(await builder_pids(vm, job))


async def until(check: Callable[[], Awaitable[bool]], timeout: float, step: float = 0.5) -> float | None:
    """Seconds until `check` holds, or None when it never did."""
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        if await check():
            return time.monotonic() - start
        await anyio.sleep(step)
    return None


async def read(vm: Machine, path: str) -> str:
    """What *path* holds, or nothing when it is not there."""
    try:
        return (await vm.files.read_bytes(path)).decode(errors="replace").strip()
    except MachineError:
        return ""


async def background(vm: Machine, unit: str, command: str, *, user: str | None = None) -> None:
    """Start `command` in a transient unit; its exit status lands in /tmp/<unit>.rc.

    `KillMode=process`: a child the command forks outlives it. Under the
    default, the unit's end killed the child that held the connection.
    """
    wrapped = f"{command}; echo $? > /tmp/{unit}.rc"
    uid = f" --uid={user}" if user else ""
    for suffix in ("rc", "out"):
        await vm.files.remove(f"/tmp/{unit}.{suffix}")
    await vm.succeed(
        f"systemd-run --quiet --unit={unit}{uid} -p KillMode=process"
        f" -p StandardOutput=file:/tmp/{unit}.out -p StandardError=append:/tmp/{unit}.out"
        f" /bin/sh -c {shlex.quote(wrapped)}"
    )


async def client_build(vm: Machine, unit: str, drv: str) -> None:
    """A user's `nix-store --realise` through the default socket, which pynixd holds."""
    await background(vm, unit, f"/run/current-system/sw/bin/nix-store --realise {drv}", user="tester")


async def client_outcome(vm: Machine, unit: str, timeout: float) -> tuple[str, str]:
    """The client's exit status and the last lines of its output."""
    await until(lambda: exists(vm, f"/tmp/{unit}.rc"), timeout)
    rc = await read(vm, f"/tmp/{unit}.rc") or "still running"
    tail = (await read(vm, f"/tmp/{unit}.out")).splitlines()[-4:]
    return rc, " | ".join(line.strip() for line in tail if line.strip())


async def exists(vm: Machine, path: str) -> bool:
    return await vm.files.exists(path)


async def valid(vm: Machine, path: str) -> bool:
    rc = (await vm.execute(f"nix-store --check-validity {path}")).returncode
    return rc == 0


async def main_pid(vm: Machine, unit: str) -> str:
    return (await vm.units.info(unit))["MainPID"]
