"""tests.upgrade on a bucket store: an add in the old process outlives the successor's start (nixidae/nixidae#2154).

The successor's first bucket listing (``Server._measure_bucket``) gives each unfinished row to ``BucketLossWatch``,
which finishes the delete of a path that is not valid. The old process's running upload has such a row. With path
locks in one process only, the successor removed the row and the narinfo under the upload, so the path was valid
with no row or no object. With shared locks the successor waits until the upload has made the path valid.

No release without shared locks runs here to show the race: ``test_bucket_content``'s control does. The phase
checks that the race was set up: the upload still runs once the successor has listed the bucket.
"""

from __future__ import annotations

import shlex

from build_helpers import main_pid, read, until
from vivarium_runner import Machine, Machines

STORE = "/var/lib/pynixd-bucket"
CACHE = "/var/lib/pynixd-bucket-cache"
SOURCE = "/tmp/src"
NIX = "/run/current-system/sw/bin/nix"
MEBIBYTES = 64
"""Random bytes compress slowly with ``xz``: the upload lasts past the successor's start."""


async def journal(vm: Machine) -> str:
    return (await vm.succeed("journalctl --no-pager -o cat -u pynixd.service")).stdout


async def query(vm: Machine, *, postgres: bool, sql: str) -> str:
    if postgres:
        command = f"psql -h /run/postgresql -U postgres -d store -tAc {shlex.quote(sql)}"
    else:
        command = f"sqlite3 {STORE}/nix/var/nix/db/db.sqlite {shlex.quote(sql)}"
    return (await vm.succeed(command)).stdout.strip()


async def alive(vm: Machine, pid: str) -> bool:
    return any(p["pid"] == int(pid) for p in await vm.processes())


async def test(vms: Machines) -> None:
    """``bucket-handover`` on ``bucket`` (SQLite), ``pg-bucket-handover`` on ``bucketPg`` (PostgreSQL, no lease)."""
    problems: list[str] = []
    [vm] = vms.values()
    postgres = (vms.phase or "").startswith("pg-")
    await vm.succeed(
        f"head -c {MEBIBYTES}M /dev/urandom > /tmp/big && {NIX} --store {SOURCE} store add --mode flat /tmp/big > /tmp/path"
    )
    path = await read(vm, "/tmp/path")
    want = (await vm.succeed(f"{NIX} --store {SOURCE} store dump-path {path} | sha256sum")).stdout.split()[0]
    copy = f"{NIX} copy --no-check-sigs --from {SOURCE} --to daemon {path} > /tmp/copy.out 2>&1; echo $? > /tmp/copy.rc"
    await vm.succeed(f"systemd-run --unit bucket-copy --property=Type=exec /bin/sh -c {shlex.quote(copy)}")
    unfinished = f"SELECT count(*) FROM PynixdBucketNar WHERE path = '{path}' AND fileHash IS NULL"

    async def uploading() -> bool:
        return await query(vm, postgres=postgres, sql=unfinished) == "1"

    if await until(uploading, 120) is None:
        raise AssertionError(f"the upload never started: {await read(vm, '/tmp/copy.out')}")
    old = await main_pid(vm, "pynixd.service")
    mark = len(await journal(vm))
    done = await vm.switch_to("b", check=False)
    print(f"[test] switch to b: exit {done.returncode}\n{done.stdout}\n{done.stderr}")
    new = await main_pid(vm, "pynixd.service")
    print(f"[test] main pid {old} -> {new}")
    since = (await journal(vm))[mark:]
    if done.returncode != 0:
        problems.append(f"the switch exited {done.returncode}")
    if new == old:
        problems.append("the main pid did not move")
    # `pynixd handover` says why it restarts instead in the unit's journal; the old main logs its own refusal.
    if refusals := [line for line in since.splitlines() if "handover_refused" in line or "pynixd handover:" in line]:
        problems.append(f"the hand-over was refused: {refusals}")

    async def listed() -> bool:
        return "gc_bucket_listed" in (await journal(vm))[mark:]

    if await until(listed, 60) is None:
        problems.append("the successor never listed the bucket")
    elif not await uploading():
        problems.append(f"the upload ended before the successor listed the bucket: raise MEBIBYTES ({MEBIBYTES})")
    elif not await alive(vm, old):
        problems.append("the old main is gone while its upload runs")

    async def copied() -> bool:
        return bool(await read(vm, "/tmp/copy.rc"))

    if await until(copied, 600) is None:
        raise AssertionError("\n".join([*problems, "the copy never ended"]))
    rc = await read(vm, "/tmp/copy.rc")
    print(f"[test] copy: rc {rc}: {await read(vm, '/tmp/copy.out')}")
    if rc != "0":
        problems.append(f"the copy across the hand-over failed: rc {rc}: {await read(vm, '/tmp/copy.out')}")
    # Through the bucket as a binary cache: its narinfo and object. The daemon's store reads /nix/store itself.
    got = (await vm.execute(f"{NIX} store dump-path --store file://{CACHE} {path} | sha256sum")).stdout.split()
    if got[:1] != [want]:
        problems.append(f"{path} reads back from the bucket as {got[:1]}, not {want}")
    if (await vm.execute(f"{NIX} path-info --store daemon {path}")).returncode != 0:
        problems.append(f"{path} is not valid")
    stored = f"SELECT count(*) FROM PynixdBucketNar WHERE path = '{path}' AND fileHash IS NOT NULL"
    if await query(vm, postgres=postgres, sql=stored) != "1":
        problems.append(f"{path} has no finished row")
    if "bucket_loss_" in (await journal(vm))[mark:]:
        problems.append("the successor's loss watch failed on a path")

    async def gone() -> bool:
        return not await alive(vm, old)

    if await until(gone, 120) is None:
        problems.append(f"the old process {old} still runs after its upload")
    if problems:
        raise AssertionError("\n".join(problems))
