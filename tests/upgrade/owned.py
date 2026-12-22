"""One phase of tests.upgrade on a store pynixd manages (``managed = true``, no daemon): `vms.phase` names it.

Two processes serve the one store during a drain. docs/design/upgrade-handover.md, "Two processes on a store pynixd
manages", lists what each phase proves.
"""

from __future__ import annotations

from collections.abc import Mapping

from build_helpers import (
    background,
    builder_alive,
    client_build,
    client_outcome,
    long_drv,
    main_pid,
    read,
    until,
    valid,
)
from vivarium_runner import Machine, Machines

BUILD_SECONDS = 30
MARKER = "/nix/var/nix/pynixd-running"


async def alive(vm: Machine, pid: str) -> bool:
    return (await vm.execute(f"test -d /proc/{pid}")).returncode == 0


async def gone(vm: Machine, pid: str) -> bool:
    return not await alive(vm, pid)


async def journal(vm: Machine) -> str:
    return (await vm.succeed("journalctl --no-pager -o cat -u pynixd.service")).stdout


async def build_cgroups(vm: Machine, job: str) -> list[str]:
    """The cgroup of each running shell of *job*'s build."""
    processes = (await vm.succeed("ps -ww -eo pid,args")).stdout
    pids = [
        line.split()[0] for line in processes.splitlines() if line.split()[1:2] == ["sh"] and f"tick {job} " in line
    ]
    return [(await read(vm, f"/proc/{pid}/cgroup")) for pid in pids]


async def switch(vm: Machine, name: str, problems: list[str]) -> tuple[str, str]:
    """Switch to configuration *name*: the main pid before and after."""
    old = await main_pid(vm, "pynixd.service")
    before = len(_refusals(await journal(vm)))
    done = await vm.switch_to(name, check=False)
    print(f"[test] switch to {name}: exit {done.returncode}\n{done.stdout}\n{done.stderr}")
    if done.returncode != 0:
        problems.append(f"switch to {name} exited {done.returncode}")
    new = await main_pid(vm, "pynixd.service")
    print(f"[test] main pid {old} -> {new}")
    if new == old:
        problems.append(f"the main pid did not move on the switch to {name}")
    if refusals := _refusals(await journal(vm))[before:]:
        problems.append(f"the hand-over was refused: {refusals}")
    return old, new


def _refusals(text: str) -> list[str]:
    return [line for line in text.splitlines() if "handover_refused" in line or "refuses:" in line]


async def handover(vm: Machine, settings: Mapping[str, str], problems: list[str]) -> None:
    """A local build in the old process completes across the switch, and the successor takes new clients."""
    drv, out = await long_drv(vm, settings, "owned", BUILD_SECONDS)
    await client_build(vm, "client-owned", drv)
    if await until(lambda: builder_alive(vm, "owned"), 90) is None:
        problems.append(f"the build never started: {await read(vm, '/tmp/client-owned.out')}")
        return
    old, new = await switch(vm, "b", problems)
    if new == old:
        return
    if not await alive(vm, old):
        problems.append("the old main died at the switch")
    if "unclean_stop_checked" in await journal(vm):
        problems.append("the successor took the old process's marker for an unclean stop")
    # The successor builds under the unit's delegation, as the first main did, not under `.control`, where
    # systemd ran the reload that started it.
    second, second_out = await long_drv(vm, settings, "owned-second", 10)
    await client_build(vm, "client-owned-second", second)
    if await until(lambda: builder_alive(vm, "owned-second"), 60) is None:
        problems.append(f"the successor's build never started: {await read(vm, '/tmp/client-owned-second.out')}")
    else:
        cgroups = await build_cgroups(vm, "owned-second")
        print(f"[test] successor's build cgroups: {cgroups}")
        if any(".control" in cgroup for cgroup in cgroups):
            problems.append(f"the successor's build runs under the reload's control group: {cgroups}")
    if not await alive(vm, old):
        problems.append("the old main was gone before the second client")
    rc, tail = await client_outcome(vm, "client-owned", BUILD_SECONDS + 120)
    print(f"[test] client: rc {rc}: {tail}")
    if rc != "0" or not await valid(vm, out):
        problems.append(f"the build failed across the switch: rc {rc}: {tail}")
    count = (await read(vm, "/tmp/client-owned.out")).count("tick owned 0\n")
    if count != 1:
        problems.append(f"the build started {count} times")
    rc, tail = await client_outcome(vm, "client-owned-second", 120)
    if rc != "0" or not await valid(vm, second_out):
        problems.append(f"the successor's build failed: rc {rc}: {tail}")
    if await until(lambda: gone(vm, old), 60) is None:
        problems.append(f"the old process {old} still runs after its build")
        return
    # The old process stopped cleanly, and the successor still runs: a crash now must still be checked at boot.
    if (await vm.execute(f"test -e {MARKER}")).returncode != 0:
        problems.append("the old process's clean stop removed the marker of the running successor")
    state = (await vm.succeed("systemctl show -P ActiveState pynixd.service")).stdout.strip()
    if state != "active" or await main_pid(vm, "pynixd.service") != new:
        problems.append(f"after the drain the unit is {state} with main {await main_pid(vm, 'pynixd.service')}")


async def idle(vm: Machine, settings: Mapping[str, str], problems: list[str]) -> None:
    """An idle client of the old process keeps its temporary root while the successor collects garbage."""
    drv, out = await long_drv(vm, settings, "owned-held", 1)
    await client_build(vm, "client-owned-held", drv)
    rc, tail = await client_outcome(vm, "client-owned-held", 120)
    if rc != "0":
        problems.append(f"the path to hold did not build: rc {rc}: {tail}")
        return
    await vm.succeed("rm -f /tmp/repl.in; touch /tmp/repl.in; chmod 666 /tmp/repl.in")
    await background(
        vm,
        "repl",
        "/run/current-system/sw/bin/tail -f /tmp/repl.in | /run/current-system/sw/bin/nix repl --store daemon",
        user="tester",
    )
    # `storePath` adds a temporary root: the path has no other root.
    await vm.succeed(f"echo 'builtins.storePath \"{out}\"' >> /tmp/repl.in")
    if await until(lambda: _says(vm, out), 60) is None:
        problems.append(f"the repl did not answer before the switch: {await read(vm, '/tmp/repl.out')}")
        return
    old, new = await switch(vm, "c", problems)
    if new == old:
        return
    collected = await vm.execute("nix-store --gc 2>&1")
    print(f"[test] gc through the successor: exit {collected.returncode}\n{collected.stdout[-2000:]}")
    if collected.returncode != 0:
        problems.append(f"the successor's collection failed: {collected.stdout[-500:]}")
    if not await valid(vm, out):
        problems.append("the successor collected a path the old process's client holds")
    system = (await vm.succeed("readlink -f /run/current-system")).stdout.strip()
    await vm.succeed(f"echo 'builtins.storePath \"{system}\"' >> /tmp/repl.in")
    if await until(lambda: _says(vm, system), 60) is None:
        problems.append(f"the idle client got no answer after the switch: {await read(vm, '/tmp/repl.out')}")
    if not await alive(vm, old):
        problems.append("the old process left while its client was connected")
    # `kill`, not `stop`: the unit has KillMode=process, and its pipeline outlives a stop.
    await vm.succeed("systemctl kill repl.service")
    if await until(lambda: gone(vm, old), 60) is None:
        problems.append(f"the old process {old} still runs after its last client left")


async def _says(vm: Machine, text: str) -> bool:
    return text in await read(vm, "/tmp/repl.out")


PHASES = {
    "owned-handover": handover,
    "owned-idle": idle,
}


async def test(vms: Machines) -> None:
    problems: list[str] = []
    await PHASES[vms.phase or ""](vms.owned, vms.settings, problems)
    if problems:
        raise AssertionError("\n".join(problems))
