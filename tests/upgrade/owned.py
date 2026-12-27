"""One phase of tests.upgrade on a store pynixd manages (``managed = true``, no daemon): `vms.phase` names it.

Two processes serve the one store during a drain. docs/design/upgrade-handover.md, "Two processes on a store pynixd
manages", lists what each phase proves.
"""

from __future__ import annotations

import json
import shlex
from collections.abc import Mapping

from build_helpers import (
    HELD_LOOP,
    builder_alive,
    builder_pids,
    client_build,
    client_outcome,
    long_drv,
    main_pid,
    nix_string,
    read,
    release,
    until,
    valid,
)
from daemon_helpers import as_tester, restart_and_wait, start_and_wait, stop_and_wait, store_path
from session_move import collect, root_configurations, sessions_move, sessions_stay
from vivarium_runner import Machine, Machines

MARKERS = "/nix/var/nix/pynixd-running.d"
"""One marker for each pynixd on the store, named after its pid (``pynixd_store.unclean``)."""


async def on_disk(vm: Machine, path: str) -> bool:
    """Whether *path* is in the store directory, read without asking pynixd.

    Not :func:`valid`: with PostgreSQL, ``nix-store --check-validity`` asks pynixd, and a path that pynixd tells a
    client of is kept by every policy pass for 900 s (``pynixd_store.asked``, nixidae/nixidae#2248).
    """
    return await vm.files.exists(path)


async def alive(vm: Machine, pid: str) -> bool:
    return await vm.proc.alive(int(pid))


async def gone(vm: Machine, pid: str) -> bool:
    return not await alive(vm, pid)


async def journal(vm: Machine) -> str:
    return "\n".join(await vm.units.messages("pynixd"))


async def build_cgroups(vm: Machine, job: str) -> list[str]:
    """The cgroup of each running shell of *job*'s build. The agent's process list has no cgroup field."""
    return [(await read(vm, f"/proc/{pid}/cgroup")) for pid in await builder_pids(vm, job)]


async def marker_problems(vm: Machine, main: str) -> list[str]:
    """The running *main* keeps its marker and the lock on it, and no other process left one."""
    names = (await vm.succeed(f"ls {MARKERS}")).stdout.split()
    print(f"[test] unclean-stop markers with main {main}: {names}")
    markers = [name for name in names if not name.endswith(".lock")]
    if len(markers) != 1 or not markers[0].startswith(f"{main}-"):
        return [f"after the old process's clean stop the markers are {names}, not the one of the successor {main}"]
    inode = (await vm.succeed(f"stat --format %i {MARKERS}/{markers[0]}.lock")).stdout.strip()
    locks = [line.split() for line in (await vm.succeed("cat /proc/locks")).stdout.splitlines()]
    # `<n>: FLOCK ADVISORY WRITE <pid> <device>:<inode> 0 EOF`
    if not any(fields[1] == "FLOCK" and fields[5].endswith(f":{inode}") for fields in locks):
        return [f"no process holds the lock of the successor's marker {markers[0]}"]
    return []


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
    drv, out = await long_drv(vm, settings, "owned", held=True)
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
    await release([vm], "owned")
    rc, tail = await client_outcome(vm, "client-owned", 120)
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
    problems += await marker_problems(vm, new)
    state = (await vm.units.info("pynixd.service"))["ActiveState"]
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
    if not await on_disk(vm, held):
        problems.append("the successor's own collection deleted the input of the old process's running build")
    await release([vm], "owned-user")
    rc, tail = await client_outcome(vm, "client-owned-user", 120)
    if rc != "0" or not await on_disk(vm, out):
        problems.append(f"the build failed across the switch and the collection: rc {rc}: {tail}")
    if await until(lambda: gone(vm, old), 60) is None:
        problems.append(f"the old process {old} still runs after its build")
        return
    # The control: no build runs, and the same pass deletes the input and the output.
    await policy_collect(vm, problems)
    if await on_disk(vm, held):
        problems.append("pynixd's collection kept the input with no build and no root: it proves nothing")


async def input_drv(vm: Machine, settings: Mapping[str, str], held: str) -> tuple[str, str]:
    """A build that reads *held*, so *held* is its input, and runs until :func:`release`."""
    script = (
        f"{HELD_LOOP}; do echo tick owned-user $i;"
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


SETTINGS = "PYNIXD_CONFIG=/etc/pynixd/pynixd.json"
"""The CLI reads the settings the unit reads only through this variable."""


async def all_paths(vm: Machine) -> set[str]:
    return set((await vm.succeed("nix path-info --all")).stdout.split())


async def rooted(vm: Machine, name: str) -> str:
    """A new path, held by a root in ``gcroots``."""
    path = (await vm.succeed(f"echo {name} > /tmp/{name} && nix-store --add /tmp/{name}")).stdout.strip()
    await vm.files.link(f"/nix/var/nix/gcroots/{name}", path)
    return path


async def says(vm: Machine, text: str, since: int) -> bool:
    return text in (await journal(vm))[since:]


async def move(vm: Machine, _settings: Mapping[str, str], problems: list[str]) -> None:
    """The operator's steps of docs/design/database-move.md on a store that NixOS filled: switch, the new pynixd
    refuses, stop, move, start. Then a path from before and one from after survive a collection and a restart, and
    settings that name an empty database make pynixd refuse (the control of the guard)."""
    held = await rooted(vm, "held-before-move")
    before = await all_paths(vm)
    mark = len(await journal(vm))
    done = await vm.switch_to("pg", check=False)
    print(f"[test] switch to pg: exit {done.returncode}")
    if await until(lambda: says(vm, "pynixd store move-to-postgres", mark), 120) is None:
        problems.append("pynixd on the PostgreSQL settings did not refuse the filled db.sqlite")
        return
    await stop_and_wait(vm)
    moved = await vm.execute(f"{SETTINGS} pynixd store move-to-postgres")
    print(f"[test] move: exit {moved.returncode}\n{moved.stdout}\n{moved.stderr}")
    if moved.returncode != 0:
        problems.append(f"the move failed: {moved.stderr}")
        return
    report = json.loads(moved.stdout)
    if report["tables"]["ValidPaths"]["copied"] != len(before):
        problems.append(f"the move copied {report['tables']['ValidPaths']} paths of {len(before)}")
    await start_and_wait(vm)
    # A start adds its `probe-system-*` derivations, so the store may gain paths; it loses none.
    if lost := before - await all_paths(vm):
        problems.append(f"the move lost {len(lost)} valid paths: {sorted(lost)[:5]}")
    added = await rooted(vm, "held-after-move")
    await collect(vm, problems)
    await restart_and_wait(vm)
    for path in (held, added):
        if not await valid(vm, path):
            problems.append(f"{path}, held by a root, is gone after a collection and a restart")
    mark = len(await journal(vm))
    await vm.switch_to("pgother", check=False)
    if await until(lambda: says(vm, "the settings name another database", mark), 120) is None:
        problems.append("pynixd opened the moved store on an empty database")
    # Back as an operator must: every Nix command, `nix-env --set` of a switch included, waits for the daemon that
    # refuses to start. `test` runs the earlier system's `switch-to-configuration` alone, with no Nix.
    await vm.switch_to("pg", "test", check=False)
    await vm.units.wait("pynixd.service", 120)
    if not await valid(vm, held):
        problems.append(f"{held} is not valid after the control")


async def queued(vm: Machine, settings: Mapping[str, str], problems: list[str]) -> None:
    """A build that waits for the old process's only slot at the switch starts in the successor.

    docs/design/handover-queue.md, step 1 (nixidae/nixidae#2253). Configuration ``q1`` gives the local store one build
    slot. A held build takes it; a second client's build waits; the switch to ``q2`` hands over. The waiting build
    must start in the successor while the held one still runs in the old process: its cgroup names the successor's
    pid. Today it waits in the old process until the held build ends.
    """
    await switch(vm, "q1", problems)
    first, first_out = await long_drv(vm, settings, "queued-first", held=True)
    await client_build(vm, "client-queued-first", first)
    if await until(lambda: builder_alive(vm, "queued-first"), 90) is None:
        problems.append(f"the first build never started: {await read(vm, '/tmp/client-queued-first.out')}")
        return
    waiting, waiting_out = await long_drv(vm, settings, "queued-waiting", 5)
    await client_build(vm, "client-queued-waiting", waiting)
    # The precondition: one slot, so the second build waits. Without it the check after the switch proves nothing.
    if await until(lambda: builder_alive(vm, "queued-waiting"), 10) is not None:
        problems.append("the second build started beside the first: the store has more than one slot")
        await release([vm], "queued-first")
        return
    mark = len(await journal(vm))
    old, new = await switch(vm, "q2", problems)
    if new == old:
        await release([vm], "queued-first")
        return
    if await until(lambda: builder_alive(vm, "queued-waiting"), 60) is None:
        problems.append("the waiting build did not start in the successor while the old process's build ran")
    else:
        cgroups = await build_cgroups(vm, "queued-waiting")
        print(f"[test] waiting build's cgroups: {cgroups}")
        if not any(f"/build-{new}-" in cgroup for cgroup in cgroups):
            problems.append(f"the waiting build does not run in the successor {new}: {cgroups}")
    if not await alive(vm, old):
        problems.append("the old main died before its build ended")
    await release([vm], "queued-first")
    for unit, out in (("client-queued-first", first_out), ("client-queued-waiting", waiting_out)):
        rc, tail = await client_outcome(vm, unit, 120)
        print(f"[test] {unit}: rc {rc}: {tail}")
        if rc != "0" or not await valid(vm, out):
            problems.append(f"{unit} failed across the switch: rc {rc}: {tail}")
    for job in ("queued-first", "queued-waiting"):
        count = (await read(vm, f"/tmp/client-{job}.out")).count(f"tick {job} 0\n")
        if count != 1:
            problems.append(f"the build {job} started {count} times")
    if await until(lambda: gone(vm, old), 60) is None:
        problems.append(f"the old process {old} still runs after its build")
    since = (await journal(vm))[mark:]
    if "drain_hands_off" not in since:
        problems.append("the old process never made the successor its hand-off target")
    # Both processes serve one store: the inputs and the outputs are valid for both, and nothing is copied.
    if "served_store_builder_copied" in since:
        problems.append("a build on the successor copied its inputs or outputs")


PHASES = {
    "move": move,
    "owned-handover": handover,
    "owned-idle": idle,
    "owned-policy": policy,
    "owned-stay": stay,
    "owned-queued": queued,
}


async def test(vms: Machines) -> None:
    """One phase on the phase's one guest: ``owned`` (SQLite) or ``ownedPg`` (PostgreSQL), whose phases are named
    ``pg-owned-*``."""
    problems: list[str] = []
    [vm] = vms.values()
    await PHASES[(vms.phase or "").removeprefix("pg-")](vm, vms.settings, problems)
    if problems:
        raise AssertionError("\n".join(problems))
