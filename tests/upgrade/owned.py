"""One phase of tests.upgrade on a store pynixd manages (``managed = true``, no daemon): `vms.phase` names it.

Two processes serve the one store during a drain. docs/design/upgrade-handover.md, "Two processes on a store pynixd
manages", lists what each phase proves.
"""

from __future__ import annotations

import shlex
from collections.abc import Mapping

from build_helpers import (
    builder_alive,
    builder_pids,
    client_build,
    client_outcome,
    long_drv,
    main_pid,
    nix_string,
    read,
    until,
    valid,
)
from daemon_helpers import as_tester, store_path
from session_move import root_configurations, sessions_move, sessions_stay
from vivarium_runner import Machine, Machines

BUILD_SECONDS = 30
MARKER = "/nix/var/nix/pynixd-running"


async def alive(vm: Machine, pid: str) -> bool:
    return any(p["pid"] == int(pid) for p in await vm.processes())


async def gone(vm: Machine, pid: str) -> bool:
    return not await alive(vm, pid)


async def journal(vm: Machine) -> str:
    return (await vm.succeed("journalctl --no-pager -o cat -u pynixd.service")).stdout


async def build_cgroups(vm: Machine, job: str) -> list[str]:
    """The cgroup of each running shell of *job*'s build. The agent's process list has no cgroup field."""
    return [(await read(vm, f"/proc/{pid}/cgroup")) for pid in await builder_pids(vm, job)]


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


async def idle(vm: Machine, _settings: Mapping[str, str], problems: list[str]) -> None:
    """Clients connected before the switch move to the successor; pynixd's collector reads the moved roots."""
    await sessions_move(vm, problems, lambda name: switch(vm, name, problems), ("c", "c2"))


async def stay(vm: Machine, _settings: Mapping[str, str], problems: list[str]) -> None:
    """With moves off the client stays in the old process, and pynixd's collector reads its roots there."""
    await sessions_stay(vm, problems, lambda name: switch(vm, name, problems), ("stay", "e"))


async def policy_collect(vm: Machine, problems: list[str]) -> str:
    """pynixd's own pass (op 101), as dynhetz's GC loop runs it: the daemon behind the socket plans and deletes."""
    await root_configurations(vm)
    done = await vm.execute(
        "pynixd gc --execute --show-paths --socket /nix/var/nix/daemon-socket/socket 2>&1", timeout=300
    )
    print(f"[test] pynixd gc: exit {done.returncode}\n{done.stdout[-1500:]}")
    if done.returncode != 0:
        problems.append(f"pynixd's collection failed: {done.stdout[-500:]}")
    return done.stdout


async def policy(vm: Machine, settings: Mapping[str, str], problems: list[str]) -> None:
    """The successor's own collection spares the input of a build that runs in the old process."""
    held_drv, held = await long_drv(vm, settings, "owned-input", 1)
    await client_build(vm, "client-owned-input", held_drv)
    rc, tail = await client_outcome(vm, "client-owned-input", 120)
    if rc != "0":
        problems.append(f"the input did not build: rc {rc}: {tail}")
        return
    # The input's client is gone: only the build below keeps the input, and only while it runs.
    drv, out = await input_drv(vm, settings, held)
    await client_build(vm, "client-owned-user", drv)
    if await until(lambda: builder_alive(vm, "owned-user"), 90) is None:
        problems.append(f"the build never started: {await read(vm, '/tmp/client-owned-user.out')}")
        return
    old, new = await switch(vm, "d", problems)
    if new == old:
        return
    await policy_collect(vm, problems)
    if not await valid(vm, held):
        problems.append("the successor's own collection deleted the input of the old process's running build")
    rc, tail = await client_outcome(vm, "client-owned-user", BUILD_SECONDS + 120)
    if rc != "0" or not await valid(vm, out):
        problems.append(f"the build failed across the switch and the collection: rc {rc}: {tail}")
    if await until(lambda: gone(vm, old), 60) is None:
        problems.append(f"the old process {old} still runs after its build")
        return
    # The control: no build runs, and the same pass deletes the input and the output.
    await policy_collect(vm, problems)
    if await valid(vm, held):
        problems.append("pynixd's collection kept the input with no build and no root: it proves nothing")


async def input_drv(vm: Machine, settings: Mapping[str, str], held: str) -> tuple[str, str]:
    """A build of `BUILD_SECONDS` that reads *held*, so *held* is its input."""
    script = (
        f"i=0; while [ $i -lt {BUILD_SECONDS} ]; do echo tick owned-user $i;"
        f" ${{bb}}/bin/sleep 1; i=$((i+1)); done; ${{bb}}/bin/cat ${{held}} > $out"
    )
    expression = (
        f'let bb = builtins.storePath "{settings["busybox"]}"; held = builtins.storePath "{held}"; in derivation {{'
        ' name = "handover-owned-user";'
        f' system = "{settings["system"]}";'
        ' builder = "${bb}/bin/sh";'
        f' args = [ "-c" {nix_string(script)} ];'
        " }"
    )
    drv = store_path(await as_tester(vm, f"nix-instantiate --expr {shlex.quote(expression)}"))
    out = (await vm.succeed(f"nix-store -q --outputs {drv}")).stdout.strip()
    return drv, out


PHASES = {
    "owned-handover": handover,
    "owned-idle": idle,
    "owned-policy": policy,
    "owned-stay": stay,
}


async def test(vms: Machines) -> None:
    problems: list[str] = []
    await PHASES[vms.phase or ""](vms.owned, vms.settings, problems)
    if problems:
        raise AssertionError("\n".join(problems))
