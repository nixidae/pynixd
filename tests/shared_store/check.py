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


async def dead_roots_files(vm: Machine) -> list[str]:
    """The files of temporary roots that no process holds: each is a dead one's, and the next collection takes it."""
    # `flock` makes a file that is not there, so an empty directory must give it no name.
    each = "for f in $(find /nix/var/nix/temproots -type f); do flock --nonblock $f true && echo $f; done; true"
    return (await vm.succeed(each)).stdout.split()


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


async def beside(vm: Machine, settings: Mapping[str, str], problems: list[str]) -> None:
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
    # A pynixd older than nixidae/nixidae#2311 holds no lock on its marker, which then reads as a crash's.
    if not settings["older"] and "unclean_stop_checked" in await journal(vm, "pynixd-b"):
        problems.append("the second pynixd took the running first one for an unclean stop")
    for server, url in SERVERS.items():
        for path in made:
            if (await vm.execute(f"nix path-info --store {url} {path}")).returncode != 0:
                problems.append(f"{server} does not know {path}")
    await intact(vm, made, problems)


async def sql(vm: Machine, statement: str) -> str:
    return (await vm.succeed(f"sqlite3 /nix/var/nix/db/db.sqlite {shlex.quote(statement)}")).stdout.strip()


async def stepped(vm: Machine, _settings: Mapping[str, str], problems: list[str]) -> None:
    """`pynixd-b` has one additive step more, and `migrate = false`: `pynixd-a` can always start (nixidae/security#101)."""
    recorded = int(await sql(vm, "SELECT version FROM PynixdSchema"))
    if await sql(vm, "SELECT count(*) FROM PynixdAhead") != "0":
        problems.append("pynixd-b did not run its step")
    await vm.succeed("systemctl stop pynixd-a.service")
    await start_and_wait(vm, "pynixd-a.service")
    made = [await add(vm, "pynixd-a", "after-the-step")]
    if (after := int(await sql(vm, "SELECT version FROM PynixdSchema"))) != recorded:
        problems.append(f"the additive step moved the version from {recorded} to {after}")

    # A step that `pynixd-a` cannot ignore, and `pynixd-b` comes first.
    await vm.succeed("systemctl stop pynixd-a.service pynixd-b.service")
    await sql(vm, f"UPDATE PynixdSchema SET version = {recorded - 1}")
    seen = len(await vm.units.messages("pynixd-b"))

    async def waits() -> bool | None:
        return any("waiting_for_schema" in line for line in (await vm.units.messages("pynixd-b"))[seen:]) or None

    await vm.succeed("systemctl start --no-block pynixd-b.service")
    await vm.until("pynixd-b waits for the step", waits, 60)
    probe = "curl --silent --write-out ' %{http_code}' http://127.0.0.1:8080"
    for path, code in (("/healthz", "200"), ("/readyz", "503")):
        answer = (await vm.succeed(f"{probe}{path}")).stdout
        print(f"[test] {path} of the waiting pynixd-b: {answer}")
        if not answer.endswith(code) or f"schema version {recorded - 1}" not in answer:
            problems.append(f"{path} of the waiting pynixd-b answered {answer!r}")
    if int(await sql(vm, "SELECT version FROM PynixdSchema")) != recorded - 1:
        problems.append("pynixd-b made the step that it must leave to pynixd-a")
    await start_and_wait(vm, "pynixd-a.service")
    await vm.units.wait("pynixd-b.service", 60)
    made.append(await add(vm, "pynixd-b", "after-the-wait"))
    if not (await vm.succeed(f"{probe}/readyz")).stdout.endswith("200"):
        problems.append("pynixd-b is not ready after the step")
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
        # The client adds no root of its own, so the one file is of what its session named.
        if len(files := await temporary_roots(vm, path)) != 1:
            problems.append(f"the path that the client of {collector} asked for is in these roots files: {files}")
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


CHURN_ROUNDS = 12


def churn_loop(server: str, settings: Mapping[str, str]) -> str:
    """Builds through *server*, each with an input that only the evaluation made: one of its own a round, and one that
    all four servers build at once. A line ``built <path>`` or ``FAILED <round>`` for each."""
    expression = (
        "{ name, busybox, system }: let bb = builtins.storePath busybox;"
        ' dep = builtins.toFile "dep-${name}" "${name}\\n"; in derivation {'
        ' inherit name dep system; builder = "${bb}/bin/sh";'
        ' args = [ "-c" "read -r line < $dep; echo $line > $out" ]; }'
    )
    given = " ".join(f"--argstr {name} {settings[name]}" for name in ("busybox", "system"))
    build = f"{NIX}/nix-build --store {SERVERS[server]} --no-out-link --expr {shlex.quote(expression)} {given} --argstr name"
    return (
        f"for i in $({NIX}/seq {CHURN_ROUNDS}); do for name in churn-{server}-$i churn-all-$i; do"
        f' if out=$({build} "$name"); then echo "built $out"; else echo "FAILED $name"; fi; done; done'
    )


async def start_collecting(vm: Machine) -> None:
    """Every server collects again and again until :func:`stop_collecting`."""
    await vm.files.remove("/tmp/collect.stop")
    for server, url in SERVERS.items():
        collects = (
            f"n=0; while [ ! -e /tmp/collect.stop ]; do {NIX}/nix-store --store {url} --gc || echo FAILED;"
            f" n=$((n+1)); done; echo collections $n"
        )
        await background(vm, f"collect-{server}", collects)


async def stop_collecting(vm: Machine, problems: list[str]) -> None:
    await vm.files.write_text("/tmp/collect.stop", "")
    for server in SERVERS:
        rc, tail = await client_outcome(vm, f"collect-{server}", 120)
        out = await read(vm, f"/tmp/collect-{server}.out")
        rounds = re.findall(r"^collections (\d+)$", out, re.MULTILINE)
        print(f"[test] {server} collected {rounds} times: rc {rc}: {tail}")
        if rc != "0" or "FAILED" in out:
            problems.append(f"a collection of {server} failed: rc {rc}: {_errors(out)}")


async def churn(vm: Machine, settings: Mapping[str, str], problems: list[str]) -> None:
    """Every server builds small derivations while every server collects, without a pause: no build loses an input."""
    await start_collecting(vm)
    for server in SERVERS:
        user = None if server == "root" else "tester"
        await background(vm, f"churn-{server}", churn_loop(server, settings), user=user)
    made: set[str] = set()
    for server in SERVERS:
        rc, tail = await client_outcome(vm, f"churn-{server}", 400)
        out = await read(vm, f"/tmp/churn-{server}.out")
        built = re.findall(r"^built (\S+)$", out, re.MULTILINE)
        made.update(built)
        print(f"[test] {server}: rc {rc}, {len(built)} builds")
        if len(built) != 2 * CHURN_ROUNDS:
            problems.append(f"{server} made {len(built)} of {2 * CHURN_ROUNDS} builds: {_errors(out)} | {tail}")
    await stop_collecting(vm, problems)
    await intact(vm, sorted(made), problems)


def _errors(out: str) -> str:
    return " | ".join(line.strip() for line in out.splitlines() if "error" in line or "FAILED" in line)[:800]


async def killed(vm: Machine, settings: Mapping[str, str], problems: list[str]) -> None:
    """pynixd A dies in the middle of an import: the others add the same path, and A starts again beside them."""
    asked_for = await add(vm, "nix-daemon", "asked-of-the-dead")
    await vm.files.write_bytes("/tmp/asker-dead.in", asks_for(asked_for), mode=0o644)
    client = f"{NIX}/tail -c +1 -f /tmp/asker-dead.in | {NIX}/nix-store --store {SERVERS['pynixd-a']} --serve"
    await background(vm, "asker-dead", client, user="tester")
    if await until(lambda: _says(vm, "asker-dead", asked_for), 60) is None:
        problems.append(f"the asking client got no answer: {await read(vm, '/tmp/asker-dead.out')}")
    # In memory: the disk has room for the part that the dead process leaves and for the whole path.
    await vm.succeed("head -c 150M /dev/urandom > /dev/shm/large")
    # In the guest, because an import of this size ends within a few calls from the host.
    part = "find /nix/store -maxdepth 2 -size +1M -newer /dev/shm/large ! -path '/nix/store/.links*'"
    kills = f'until [ -n "$({NIX}/{part})" ]; do :; done; {NIX}/systemctl kill --signal=KILL pynixd-a.service'
    await background(vm, "killer", f"PATH={NIX}; {kills}")
    await background(vm, "import-large", f"{NIX}/nix-store --store {SERVERS['pynixd-a']} --add /dev/shm/large")
    rc, tail = await client_outcome(vm, "import-large", 60)
    print(f"[test] the client of the killed pynixd: rc {rc}: {tail}")
    if rc == "0":
        problems.append("the import ended before the kill: the case proves nothing")
    dead = await dead_roots_files(vm)
    # A pynixd older than nixidae/nixidae#2317 holds what a client asks for in memory alone.
    if not settings["older"] and not set(dead) & set(await temporary_roots(vm, asked_for)):
        problems.append(f"the killed process left no roots file for the path its client asked for: {dead}")
    # The path is not valid, whatever is left of it: this one replaces it, and the collection takes the rest.
    path = await add(vm, "pynixd-b", "large-copy")
    large = (await vm.succeed(f"nix-store --store {SERVERS['nix-daemon']} --add /dev/shm/large")).stdout.strip()
    await vm.files.link("/nix/var/nix/gcroots/large", large)
    await start_and_wait(vm, "pynixd-a.service")
    for server in SERVERS:
        await collect(vm, server, problems)
    if dead := await dead_roots_files(vm):
        problems.append(f"the collections left the roots files of a dead process: {dead}")
    if await on_disk(vm, asked_for):
        problems.append("the collections kept a path that only a client of the killed process asked for")
    await vm.units.kill("asker-dead.service", signal.SIGTERM)
    if not await on_disk(vm, large):
        problems.append("a collection deleted the rooted path that the killed process had begun")
    if left := (await vm.execute("ls -d /nix/store/tmp-* /nix/store/.tmp-*")).stdout.split():
        problems.append(f"the killed import left {left}")
    if await on_disk(vm, path):
        problems.append("the collections kept a path with no root")
    await intact(vm, [large], problems)
    await vm.files.remove("/nix/var/nix/gcroots/large")
    await vm.files.remove("/dev/shm/large")


async def optimised(vm: Machine, _settings: Mapping[str, str], problems: list[str]) -> None:
    """Every server links the files of what it adds while every server sweeps ``.links``: a kept path stays whole."""
    await vm.succeed(
        "rm -rf /tmp/twin-*; mkdir /tmp/twin-0; for i in $(seq 100); do echo twin $i > /tmp/twin-0/$i; done;"
        " for t in $(seq 60); do cp -r /tmp/twin-0 /tmp/twin-$t; echo $t > /tmp/twin-$t/own; done"
    )
    servers = list(SERVERS)
    kept: list[str] = []

    async def keep(index: int) -> None:
        url = SERVERS[servers[index % 4]]
        path = (await vm.succeed(f"nix-store --store {url} --add /tmp/twin-{index}")).stdout.strip()
        await vm.files.link(f"/nix/var/nix/gcroots/twin-{index}", path)
        kept.append(path)

    for index in range(4):
        await keep(index)
    await start_collecting(vm)
    for index, (server, url) in enumerate(SERVERS.items()):
        twins = " ".join(f"/tmp/twin-{t}" for t in range(8 + index, 61, 4))
        adds = f"for t in {twins}; do {NIX}/nix-store --store {url} --add $t || echo FAILED $t; done"
        await background(vm, f"link-{server}", adds)
    for server in SERVERS:
        rc, tail = await client_outcome(vm, f"link-{server}", 300)
        out = await read(vm, f"/tmp/link-{server}.out")
        print(f"[test] {server} added its twins: rc {rc}: {tail}")
        if rc != "0" or "FAILED" in out:
            problems.append(f"{server} did not add every twin: rc {rc}: {_errors(out)}")
    await stop_collecting(vm, problems)
    for index in range(4, 8):
        await keep(index)
    inodes = (await vm.succeed("stat --format %i " + " ".join(f"{path}/7" for path in kept))).stdout.split()
    if len(set(inodes)) != 1:
        problems.append(f"the equal files of the kept paths have the inodes {inodes}: a sweep lost a used link")
    await intact(vm, kept, problems)
    for index in range(8):
        await vm.files.remove(f"/nix/var/nix/gcroots/twin-{index}")


async def min_free(vm: Machine, settings: Mapping[str, str], problems: list[str]) -> None:
    """A build that finds too little free space collects (``autoGC``), and keeps what a build of another server needs."""
    for index, (server, url) in enumerate(SERVERS.items()):
        other = "pynixd-b" if server == "pynixd-a" else "pynixd-a"
        job = f"needs-{index}"
        needed, _out = await long_drv(vm, settings, job, held=True)
        await background(vm, job, f"{NIX}/nix-store --store {SERVERS[other]} --realise {needed}", user="tester")
        if await until(lambda job=job: builder_alive(vm, job), 60) is None:
            problems.append(f"the build through {other} never started: {await read(vm, f'/tmp/{job}.out')}")
            continue
        garbage = await add(vm, "nix-daemon", f"garbage-{index}")
        small, _out = await long_drv(vm, settings, f"small-{index}", 3)
        # Root is trusted, so the daemon takes the settings of its client.
        options = "--option min-free 1000000000000 --option min-free-check-interval 0"
        done = await vm.execute(f"nix-store --store {url} {options} --realise {small} 2>&1", timeout=120)
        print(f"[test] {server} builds with min-free: exit {done.returncode}\n{done.stdout[-600:]}")
        if done.returncode != 0:
            problems.append(f"the build of {server} failed: {done.stdout[-400:]}")
        if await until(lambda garbage=garbage: _gone(vm, garbage), 30) is None:
            problems.append(f"the build of {server} collected nothing: its case proves nothing")
        if not await on_disk(vm, needed):
            problems.append(f"the automatic collection of {server} deleted the derivation of a build of {other}")
        await release([vm], job)
        rc, tail = await client_outcome(vm, job, 60)
        if rc != "0":
            problems.append(f"the build through {other} failed beside {server}: rc {rc}: {tail}")


async def _gone(vm: Machine, path: str) -> bool:
    return not await on_disk(vm, path)


PHASES = {
    "beside": beside,
    "stepped": stepped,
    "asked": asked,
    "together": together,
    "churn": churn,
    "killed": killed,
    "optimised": optimised,
    "min-free": min_free,
}


async def test(vms: Machines) -> None:
    [vm] = vms.values()
    problems: list[str] = []
    before = {unit: len(await vm.units.messages(unit)) for unit in PYNIXDS}
    await PHASES[vms.phase or ""](vm, vms.settings, problems)
    for unit in PYNIXDS:
        for line in (await vm.units.messages(unit))[before[unit] :]:
            if "Traceback" in line or "database is locked" in line:
                problems.append(f"{unit}: {shlex.quote(line[:300])}")
    if problems:
        raise AssertionError("\n".join(problems))
