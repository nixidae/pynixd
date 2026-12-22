"""A draining pynixd gives its idle Unix clients to the successor. docs/design/upgrade-handover.md, "Idle sessions".

Shared by the relay guest (Nix's collector reads the roots) and the owned guest (pynixd's collector reads them).
"""

from __future__ import annotations

import re
import shlex
import time
from typing import TYPE_CHECKING

from build_helpers import background, read, until, valid

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from vivarium_runner import Machine

MOVE_SECONDS = 30
"""The drain looks for idle sessions once a second; the rest is slack for a loaded host."""
REPL = "/run/current-system/sw/bin/nix repl --store daemon"
FEED_DELAY = "0.05"


async def processes_alive(vm: Machine, pid: str) -> bool:
    return any(p["pid"] == int(pid) for p in await vm.processes())


async def journal(vm: Machine) -> str:
    return (await vm.succeed("journalctl --no-pager -o cat -u pynixd.service")).stdout


async def root_configurations(vm: Machine) -> None:
    """Root the systems later phases switch to, as a machine's generations are: vivarium registers them, no more."""
    links = " && ".join(
        f"ln -sfn {shlex.quote(path)} /nix/var/nix/gcroots/vivarium-{name}"
        for name, path in vm.systems.configurations.items()
    )
    if links:
        await vm.succeed(links)


async def collect(vm: Machine, problems: list[str]) -> None:
    """A collection through pynixd's socket. Root would open the store itself, past pynixd."""
    await root_configurations(vm)
    done = await vm.execute("nix-store --store daemon --gc 2>&1")
    print(f"[test] nix-store --gc through pynixd: exit {done.returncode}\n{done.stdout[-1500:]}")
    if done.returncode != 0:
        problems.append(f"the collection failed: {done.stdout[-500:]}")


async def _says(vm: Machine, unit: str, text: str) -> bool:
    return text in await read(vm, f"/tmp/{unit}.out")


async def _repl(vm: Machine, unit: str) -> None:
    await vm.succeed(f"rm -f /tmp/{unit}.in; touch /tmp/{unit}.in; chmod 666 /tmp/{unit}.in")
    await background(vm, unit, f"/run/current-system/sw/bin/tail -f /tmp/{unit}.in | {REPL}", user="tester")


async def _ask(vm: Machine, unit: str, path: str) -> None:
    await vm.succeed(f"echo 'builtins.storePath \"{path}\"' >> /tmp/{unit}.in")


async def _feed(vm: Machine) -> None:
    """Ask the busy repl for each path of the system, one every :data:`FEED_DELAY` s, until ``/tmp/busy.stop``.

    Distinct paths, so each line is an operation: the client caches what it asked before.
    """
    await vm.succeed("rm -f /tmp/busy.stop /tmp/busy.fed; nix-store -qR /run/current-system > /tmp/busy.paths")
    loop = (
        "while read -r p; do [ -e /tmp/busy.stop ] && break;"
        ' echo "builtins.storePath \\"$p\\"" >> /tmp/busy.in; echo "$p" >> /tmp/busy.fed;'
        f" sleep {FEED_DELAY}; done < /tmp/busy.paths"
    )
    await background(vm, "feeder", loop)


type Switch = Callable[[str], Awaitable[tuple[str, str]]]
"""Switch the guest to a configuration by name: the main pid before and after."""


async def _hold(vm: Machine, unit: str, problems: list[str]) -> str | None:
    """Start a repl in *unit* that holds a new path by a temporary root alone: the path, or None."""
    await _repl(vm, unit)
    # `toFile` adds the path through the session, which roots it in pynixd's file in both cells. Not `storePath`:
    # Nix's `ensurePath` roots nothing for a valid path (`entry-points.cc:27`), so on the relay nothing held it.
    name = f"{unit}-held-{time.time_ns()}"
    await vm.succeed(f'echo \'builtins.toFile "{name}" "{name}"\' >> /tmp/{unit}.in')
    if await until(lambda: _says(vm, unit, f"-{name}"), 60) is None:
        problems.append(f"the {unit} repl did not answer before the switch: {await read(vm, f'/tmp/{unit}.out')}")
        return None
    held = _path_named(await read(vm, f"/tmp/{unit}.out"), name)
    print(f"[test] the {unit} client holds {held}")
    return held


async def _moved(vm: Machine, switch: Switch, target: str, units: list[str], held: str, problems: list[str]) -> bool:
    """Switch to *target*: the old process ends, each client keeps its socket, and the successor holds *held*."""
    connections = {unit: await _connections(vm, unit) for unit in units}
    print(f"[test] client connections: {connections}")
    old, new = await switch(target)
    if new == old:
        return False
    waited = await until(lambda: _gone(vm, old), MOVE_SECONDS)
    print(f"[test] the old process {old} ended after {waited} s")
    if waited is None:
        problems.append(f"the old process {old} still runs {MOVE_SECONDS} s after the switch: its clients did not move")
    for unit, before in connections.items():
        # The same socket: the client kept its connection, and did not reconnect from its pool.
        after = await _connections(vm, unit)
        if after != before or not after:
            problems.append(f"the {unit} client's connections went from {before} to {after}")
    log = await journal(vm)
    for failure in ("client_session_move_failed", "session_adoption_abandoned", "unix_adopted_client_refused"):
        if failure in log:
            problems.append(f"the journal says {failure}")
    if not await _holds(vm, new, held):
        problems.append(f"the successor {new} holds no roots file that names {held}")
    return True


async def sessions_move(vm: Machine, problems: list[str], switch: Switch, targets: tuple[str, str]) -> None:
    """An idle client and a busy one move to the successor: the old process ends while both stay connected.

    The idle client holds a path by a temporary root alone. Across the move and the old process's end, a
    collection keeps it; it moves once more, with the roots file named after the first pid; once the client is
    gone, the same collection deletes it (the control).
    """
    held = await _hold(vm, "idle", problems)
    if held is None:
        return
    await _repl(vm, "busy")
    await _feed(vm)
    if await until(lambda: _says(vm, "busy", "/nix/store/"), 60) is None:
        problems.append(f"the busy repl did not answer before the switch: {await read(vm, '/tmp/busy.out')}")
        return
    if not await _moved(vm, switch, targets[0], ["idle", "busy"], held, problems):
        return

    await collect(vm, problems)
    if not await valid(vm, held):
        problems.append("the collection deleted a path the moved client holds by a temporary root")
    system = (await vm.succeed("readlink -f /run/current-system")).stdout.strip()
    await _ask(vm, "idle", system)
    if await until(lambda: _says(vm, "idle", system), 60) is None:
        problems.append(f"the moved idle client got no answer: {await read(vm, '/tmp/idle.out')}")

    await vm.succeed("touch /tmp/busy.stop")
    await until(lambda: _exists(vm, "/tmp/feeder.rc"), 30)
    fed = (await read(vm, "/tmp/busy.fed")).split()
    if await until(lambda: _answered(vm, fed), 120) is None:
        out = await read(vm, "/tmp/busy.out")
        missing = [path for path in fed if f'"{path}"' not in out]
        problems.append(
            f"the busy client got {len(fed) - len(missing)} of {len(fed)} answers; first missing {missing[:3]}"
        )
    print(f"[test] the busy client asked {len(fed)} paths")
    # A second move: the roots file is named after a pid that is gone now.
    if await _moved(vm, switch, targets[1], ["idle", "busy"], held, problems):
        await collect(vm, problems)
        if not await valid(vm, held):
            problems.append("after a second move, the collection deleted the path the client holds")
        sw = (await vm.succeed("readlink -f /run/current-system/sw")).stdout.strip()
        await _ask(vm, "idle", sw)
        if await until(lambda: _says(vm, "idle", sw), 60) is None:
            problems.append(f"after a second move the idle client got no answer: {await read(vm, '/tmp/idle.out')}")
    for unit in ("idle", "busy"):
        if errors := _errors(await read(vm, f"/tmp/{unit}.out")):
            problems.append(f"the {unit} client saw errors: {errors[:3]}")

    # `kill`, not `stop`: the units have KillMode=process, and their pipelines outlive a stop.
    await vm.succeed("systemctl kill idle.service busy.service")
    if await until(lambda: _roots_released(vm, held), 30) is None:
        problems.append("the successor kept the moved client's roots after the client left")
    await collect(vm, problems)
    if await valid(vm, held):
        problems.append("the collection kept the path with no client: it proves nothing about the temporary root")


async def sessions_stay(vm: Machine, problems: list[str], switch: Switch, targets: tuple[str, str]) -> None:
    """With moves off, the old process keeps its idle client: its root holds against the successor's collection.

    *targets* are a configuration with ``drain_moves_sessions = false``, then any other. Sessions stay in the old
    process this way also while they run an op, over SSH, and with a successor that predates the move.
    """
    stays, after = targets
    await switch(stays)
    held = await _hold(vm, "stay", problems)
    if held is None:
        return
    connections = await _connections(vm, "stay")
    old, new = await switch(after)
    if new == old:
        return
    await collect(vm, problems)
    if not await valid(vm, held):
        problems.append("the successor collected a path the old process's client holds")
    if not await _holds(vm, old, held):
        problems.append(f"the old process {old} holds no roots file that names {held}")
    system = (await vm.succeed("readlink -f /run/current-system")).stdout.strip()
    await _ask(vm, "stay", system)
    if await until(lambda: _says(vm, "stay", system), 60) is None:
        problems.append(f"the idle client got no answer after the switch: {await read(vm, '/tmp/stay.out')}")
    if await _connections(vm, "stay") != connections:
        problems.append("the client's connection changed though the session stays")
    if not await processes_alive(vm, old):
        problems.append("the old process left while its client was connected")
    await vm.succeed("systemctl kill stay.service")
    if await until(lambda: _gone(vm, old), 60) is None:
        problems.append(f"the old process {old} still runs after its last client left")
        return
    # The control: with its client gone, nothing holds the path, and the same collection deletes it.
    await collect(vm, problems)
    if await valid(vm, held):
        problems.append("the collection kept the path with no root at all: it proves nothing about the temporary root")


async def _gone(vm: Machine, pid: str) -> bool:
    return not await processes_alive(vm, pid)


async def _exists(vm: Machine, path: str) -> bool:
    return (await vm.execute(f"test -e {path}")).returncode == 0


async def _answered(vm: Machine, fed: list[str]) -> bool:
    out = await read(vm, "/tmp/busy.out")
    return all(f'"{path}"' in out for path in fed)


async def _roots_released(vm: Machine, held: str) -> bool:
    """No roots file of pynixd names *held*. A dead nix-daemon worker's file stays until a collection reaps it."""
    done = await vm.execute(f"grep -lsa {shlex.quote(held)} /nix/var/nix/temproots/*-pynixd-*")
    return done.returncode != 0


async def _holds(vm: Machine, pid: str, held: str) -> bool:
    """Whether process *pid* has a roots file open that names *held*."""
    script = (
        f"for f in /proc/{pid}/fd/*; do t=$(readlink $f); case $t in *temproots*) "
        f"grep -qsa {shlex.quote(held)} $f && echo $t;; esac; done"
    )
    return bool((await vm.execute(script)).stdout.strip())


async def _connections(vm: Machine, unit: str) -> list[str]:
    """The socket inodes of the ``nix`` process in *unit*: the same ones after a move, new ones after a reconnect."""
    procs = (await read(vm, f"/sys/fs/cgroup/system.slice/{unit}.service/cgroup.procs")).split()
    pids = [p["pid"] for p in await vm.processes() if str(p["pid"]) in procs and p["name"] == "nix"]
    links = await vm.succeed(" ; ".join(f"readlink /proc/{pid}/fd/*" for pid in pids) or "true")
    return sorted(line for line in links.stdout.split() if line.startswith("socket:"))


def _path_named(out: str, name: str) -> str:
    return next(word.strip('"') for word in re.findall(r'"/nix/store/[^"]+"', out) if word.endswith(f'-{name}"'))


def _errors(out: str) -> list[str]:
    """Nix's errors, without its colours, each with the line after it: Nix often puts the reason there.

    A store path may hold the word (``libgpg-error``), so only a line that starts with ``error:`` counts.
    """
    lines = re.sub(r"\x1b\[[0-9;]*[A-Za-z]", "", out).splitlines()
    errors = [" ".join(lines[i : i + 2]) for i, line in enumerate(lines) if line.startswith("error:")]
    return [error for error in errors if "interrupted by the user" not in error]
