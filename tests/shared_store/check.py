"""One phase of tests.shared-store: `vms.phase` names it. nix-daemon, two pynixd and root's own Nix write one store at once.

Each case ends with :func:`intact`: every path that the test registered has its files and its hash.
"""

from __future__ import annotations

import re
import shlex
import signal
import struct
from collections.abc import Mapping, Sequence

from build_helpers import background, builder_alive, client_outcome, long_drv, read, release, until
from daemon_helpers import start_and_wait
from session_move import root_configurations
from vivarium_runner import Machine, Machines

SERVERS = {
    "nix-daemon": "unix:///nix/var/nix/daemon-socket/socket",
    "pynixd-a": "unix:///run/pynixd-a/pynixd.sock",
    "pynixd-b": "unix:///run/pynixd-b/pynixd.sock",
    # No daemon: root opens the store itself, as a deploy over SSH does.
    "root": "local",
}
PYNIXDS = ("pynixd-a", "pynixd-b")
NIX = "/run/current-system/sw/bin"


async def journal(vm: Machine, unit: str) -> str:
    return "\n".join(await vm.units.messages(unit))


async def pids(vm: Machine, unit: str) -> tuple[int, str]:
    """The pid of *unit*'s pynixd in the guest, and the one it has in its own namespace."""
    # pynixd moves itself to a control group below the unit's, away from its builds.
    tree = f"/sys/fs/cgroup/system.slice/{unit}.service"
    found = (await vm.succeed(f"find {tree} -name cgroup.procs -exec cat {{}} +")).stdout.split()
    for pid in sorted(map(int, found)):
        inner = re.search(r"^NSpid:\s+\d+\s+(\d+)$", await read(vm, f"/proc/{pid}/status"), re.MULTILINE)
        if inner is not None:
            return pid, inner.group(1)
    raise AssertionError(f"{unit} runs no pynixd in a pid namespace: {found}")


def asks_for(path: str) -> bytes:
    """What ``nix-store --serve`` reads to ask its store for the info of *path* (``serve-protocol.hh``), and no more.

    No evaluator: ``builtins.storePath`` calls ``ensurePath``, for which pynixd writes a temporary root, and every
    collector reads that.
    """
    name = path.encode()
    hello = struct.pack("<QQ", 0x390C9DEB, 2 << 8 | 7)
    query = struct.pack("<QQQ", 2, 1, len(name)) + name
    return hello + query + bytes(-len(name) % 8)


async def temporary_roots(vm: Machine, path: str) -> list[str]:
    """The files of temporary roots that name *path*."""
    done = await vm.execute(f"grep --files-with-matches --text --fixed-strings {path} /nix/var/nix/temproots/*")
    return done.stdout.split()


async def on_disk(vm: Machine, path: str) -> bool:
    """Whether *path* is in the store directory, read without asking a server: an answer may hold the path."""
    return await vm.files.exists(path)


async def add(vm: Machine, server: str, name: str) -> str:
    """A new path that nothing roots: *server* adds it, and the client that held it is gone."""
    await vm.files.write_text(f"/tmp/{name}", f"{name}\n", mode=0o644)
    return (await vm.succeed(f"nix-store --store {SERVERS[server]} --add /tmp/{name}")).stdout.strip()


async def collect(vm: Machine, server: str, problems: list[str]) -> None:
    done = await vm.execute(f"nix-store --store {SERVERS[server]} --gc 2>&1", timeout=300)
    print(f"[test] {server} collects: exit {done.returncode}\n{done.stdout[-800:]}")
    if done.returncode != 0:
        problems.append(f"the collection of {server} failed: {done.stdout[-500:]}")


async def policy_collect(vm: Machine, server: str, problems: list[str]) -> None:
    """pynixd's own pass (op 101), which the node's pynixd runs."""
    socket = SERVERS[server].removeprefix("unix://")
    done = await vm.execute(f"pynixd gc --execute --show-paths --socket {socket} 2>&1", timeout=300)
    print(f"[test] {server} runs its own pass: exit {done.returncode}\n{done.stdout[-800:]}")
    if done.returncode != 0:
        problems.append(f"the pass of {server} failed: {done.stdout[-500:]}")


async def intact(vm: Machine, paths: Sequence[str], problems: list[str]) -> None:
    """Each valid one of *paths* has its files and its hash, by Nix's own reading of the store."""
    for path in paths:
        if (await vm.execute(f"nix-store --store local --check-validity {path}")).returncode != 0:
            continue
        done = await vm.execute(f"nix-store --store local --verify-path {path} 2>&1")
        if done.returncode != 0:
            problems.append(f"{path} is valid and damaged: {done.stdout[-300:]}")


async def beside(vm: Machine, _settings: Mapping[str, str], problems: list[str]) -> None:
    """The second pynixd starts while the first and nix-daemon serve, and changes nothing for either."""
    await root_configurations(vm)
    made = [await add(vm, "nix-daemon", "from-nix-daemon")]
    await start_and_wait(vm, "pynixd-a.service")
    made.append(await add(vm, "pynixd-a", "from-a"))
    before, inner_a = await pids(vm, "pynixd-a")
    await start_and_wait(vm, "pynixd-b.service")
    made.append(await add(vm, "pynixd-b", "from-b"))
    _pid, inner_b = await pids(vm, "pynixd-b")
    print(f"[test] the pids in their own namespaces: a {inner_a}, b {inner_b}")
    if inner_a != inner_b:
        problems.append(f"the two pids differ ({inner_a}, {inner_b}): the phases no longer test equal ones")
    if (await pids(vm, "pynixd-a"))[0] != before:
        problems.append("the first pynixd was replaced when the second started")
    if "unclean_stop_checked" in await journal(vm, "pynixd-b"):
        problems.append("the second pynixd took the running first one for an unclean stop")
    for server, url in SERVERS.items():
        for path in made:
            if (await vm.execute(f"nix path-info --store {url} {path}")).returncode != 0:
                problems.append(f"{server} does not know {path}")
    await intact(vm, made, problems)


async def asked(vm: Machine, _settings: Mapping[str, str], problems: list[str]) -> None:
    """A client asked pynixd B for a path and holds it by nothing else: no other server may collect it."""
    made: list[str] = []
    for index, collector in enumerate(("pynixd-b", "pynixd-a", "pass of pynixd-a", "nix-daemon", "root")):
        path = await add(vm, "nix-daemon", f"asked-{index}")
        control = await add(vm, "nix-daemon", f"never-asked-{index}")
        made += [path, control]
        unit = f"asker-{index}"
        await vm.files.write_bytes(f"/tmp/{unit}.in", asks_for(path), mode=0o644)
        client = f"{NIX}/tail -c +1 -f /tmp/{unit}.in | {NIX}/nix-store --store {SERVERS['pynixd-b']} --serve"
        await background(vm, unit, client, user="tester")
        if await until(lambda unit=unit, path=path: _says(vm, unit, path), 60) is None:
            problems.append(f"the client of {collector} got no answer: {await read(vm, f'/tmp/{unit}.out')}")
            continue
        if files := await temporary_roots(vm, path):
            problems.append(f"a temporary root names the path, so its case proves nothing: {files}")
        if collector.startswith("pass of "):
            # `gc_max_age` is 1 s: the paths must be older.
            await vm.succeed("sleep 2")
            await policy_collect(vm, collector.removeprefix("pass of "), problems)
        else:
            await collect(vm, collector, problems)
        if not await on_disk(vm, path):
            problems.append(f"{collector} deleted a path that a connected client of pynixd-b asked for")
        if await on_disk(vm, control):
            problems.append(f"{collector} kept a path that nobody asked for: its case proves nothing")
        await vm.units.kill(f"{unit}.service", signal.SIGTERM)
    await intact(vm, made, problems)


async def _says(vm: Machine, unit: str, text: str) -> bool:
    return text in await read(vm, f"/tmp/{unit}.out")


async def together(vm: Machine, settings: Mapping[str, str], problems: list[str]) -> None:
    """All four build one derivation at once while each of them collects: it runs once, and all four get it."""
    drv, out = await long_drv(vm, settings, "together", held=True)
    for server, url in SERVERS.items():
        user = None if server == "root" else "tester"
        await background(vm, f"build-{server}", f"{NIX}/nix-store --store {url} --realise {drv}", user=user)
    if await until(lambda: builder_alive(vm, "together"), 120) is None:
        problems.append("the build never started: " + await read(vm, "/tmp/build-nix-daemon.out"))
        return
    # The others reach the lock of the output meanwhile.
    await vm.succeed("sleep 5")
    for server in SERVERS:
        await collect(vm, server, problems)
    if not await on_disk(vm, drv):
        problems.append("a collection deleted the derivation of a running build")
    count = 0
    for server in SERVERS:
        # Each round ends the shells that run now; a second build would start only after the first.
        await release([vm], "together")
        rc, tail = await client_outcome(vm, f"build-{server}", 120)
        count += (await read(vm, f"/tmp/build-{server}.out")).count("tick together 0\n")
        print(f"[test] the client of {server}: rc {rc}: {tail}")
        if rc != "0":
            problems.append(f"the build through {server} failed: rc {rc}: {tail}")
    if count != 1:
        problems.append(f"the build ran {count} times")
    await intact(vm, [drv, out], problems)


PHASES = {"beside": beside, "asked": asked, "together": together}


async def test(vms: Machines) -> None:
    [vm] = vms.values()
    problems: list[str] = []
    await PHASES[vms.phase or ""](vm, vms.settings, problems)
    for unit in PYNIXDS:
        for line in (await journal(vm, unit)).splitlines():
            if "Traceback" in line or "database is locked" in line:
                problems.append(f"{unit}: {shlex.quote(line[:300])}")
    if problems:
        raise AssertionError("\n".join(problems))
