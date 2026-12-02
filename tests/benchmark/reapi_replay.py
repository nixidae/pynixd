"""Replay recorded REAPI actions against a server, and print one JSON line per storm.

Usage, with pynixd's own interpreter: `reapi_replay.py <socket> <record dir> --jobs N --true PROGRAM`.

`compile` runs the recorded commands. `null-cold` and `null` run `--true` with the same toolchain, inputs and
outputs: what is left is the server's own cost per action. `null-cold` finds no input in the store, `null` finds every
one. `null-alone` drops the toolchain's closure. `reuse` asks for the results of the last `compile` again.
`ship` is one null action: it puts the toolchain on a builder. `--storm NAME:JOBS`, in order, replaces the list.
"""

from __future__ import annotations

import argparse
import contextlib
import dataclasses
import hashlib
import json
import os
import sqlite3
import statistics
import time
from pathlib import Path
from typing import Final

import anyio
import anyio.to_thread
from google.longrunning import operations_pb2
from grpclib.client import Channel
from reapi_proto import remote_execution_grpc, remote_execution_pb2 as re_pb2

BATCH: Final = 3 * 1024 * 1024


@dataclasses.dataclass(frozen=True, slots=True)
class Row:
    """One storm."""

    storm: str
    jobs: int
    actions: int
    seconds: float
    ms_per_action: float
    """Wall time of the storm over its actions."""
    median_ms: float
    """Of one action, from `Execute` to its result."""
    cached: int
    cpu_user_ms: float
    """Per action, of the whole guest, the replay included."""
    cpu_system_ms: float
    started_at: float
    """Seconds since the epoch, to join a builder's samples."""
    phases: dict[str, float]
    """Medians of the builds' observations, in ms: `queued`, `inputs`, `build`, `pull`. Empty without `--observations`."""


class Observations:
    """pynixd's record of each build on a builder, read while it runs: it keeps the newest 20 of one kind."""

    COLUMNS: Final = {"queued": "queuedMs", "inputs": "inputsMs", "build": "buildMs", "pull": "pullMs"}

    def __init__(self, database: Path) -> None:
        self._database = database
        self._last = 0
        self._rows: list[tuple[int | None, ...]] = []

    def poll(self) -> None:
        columns = ", ".join(self.COLUMNS.values())
        with contextlib.closing(sqlite3.connect(f"file:{self._database}?mode=ro", uri=True)) as db:
            rows = db.execute(
                f"SELECT id, {columns} FROM PynixdBuildObservation WHERE id > ? ORDER BY id", (self._last,)
            ).fetchall()
        for ident, *values in rows:
            self._last = ident
            self._rows.append(tuple(values))

    def take(self) -> dict[str, float]:
        rows, self._rows = self._rows, []
        taken: dict[str, float] = {"seen": len(rows)}
        for name, column in zip(self.COLUMNS, zip(*rows, strict=True), strict=False):
            values = [value for value in column if value is not None]
            if values:
                taken[name] = round(statistics.median(values), 1)
        return taken


def _machine_cpu() -> tuple[float, float]:
    """Seconds of user and system time of every process since boot."""
    fields = [int(field) for field in Path("/proc/stat").read_text().splitlines()[0].split()[1:]]
    ticks = os.sysconf("SC_CLK_TCK")
    return (fields[0] + fields[1]) / ticks, (fields[2] + fields[5] + fields[6]) / ticks


def _digest(data: bytes) -> re_pb2.Digest:
    return re_pb2.Digest(hash=hashlib.sha256(data).hexdigest(), size_bytes=len(data))


class Record:
    """The recorded blobs, and those this replay makes."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.actions = [
            re_pb2.Digest(hash=line.split()[0], size_bytes=int(line.split()[1]))
            for line in (root / "actions").read_text().splitlines()
        ]
        self.made: dict[str, bytes] = {}

    def salted(self, action: re_pb2.Digest, salt: bytes) -> re_pb2.Digest:
        changed = re_pb2.Action.FromString(self.read(action.hash))
        changed.salt = salt
        return self.put(changed.SerializeToString())

    def read(self, sha256: str) -> bytes:
        found = self.made.get(sha256)
        return found if found is not None else (self.root / "cas" / sha256).read_bytes()

    def put(self, data: bytes) -> re_pb2.Digest:
        digest = _digest(data)
        self.made[digest.hash] = data
        return digest

    def blobs(self) -> list[tuple[str, int]]:
        recorded = [(path.name, path.stat().st_size) for path in (self.root / "cas").iterdir()]
        return recorded + [(sha256, len(data)) for sha256, data in self.made.items()]

    def null(self, action: re_pb2.Digest, true: str, salt: bytes, *, wrapped: bool = True) -> re_pb2.Digest:
        """*action* with its command replaced by *true*, behind the same wrapper or alone.

        Alone, the action reads the closure of *true* and no toolchain.
        """
        changed = re_pb2.Action.FromString(self.read(action.hash))
        command = re_pb2.Command.FromString(self.read(changed.command_digest.hash))
        del command.arguments[1 if wrapped else 0 :]
        command.arguments.append(true)
        changed.command_digest.CopyFrom(self.put(command.SerializeToString()))
        changed.salt = salt
        return self.put(changed.SerializeToString())


async def _upload(channel: Channel, record: Record) -> None:
    cas = remote_execution_grpc.ContentAddressableStorageStub(channel)
    digests = [re_pb2.Digest(hash=sha256, size_bytes=size) for sha256, size in record.blobs()]
    missing: list[re_pb2.Digest] = []
    for start in range(0, len(digests), 10_000):
        answer = await cas.FindMissingBlobs(
            re_pb2.FindMissingBlobsRequest(blob_digests=digests[start : start + 10_000])
        )
        missing += answer.missing_blob_digests
    batch = re_pb2.BatchUpdateBlobsRequest()
    size = 0
    for digest in missing:
        if digest.size_bytes > BATCH:
            raise RuntimeError(f"blob {digest.hash} has {digest.size_bytes} bytes: the replay sends batches alone")
        if size + digest.size_bytes > BATCH:
            await _send(cas, batch)
            batch, size = re_pb2.BatchUpdateBlobsRequest(), 0
        batch.requests.add(digest=digest, data=await anyio.to_thread.run_sync(record.read, digest.hash))
        size += digest.size_bytes
    await _send(cas, batch)


async def _send(
    cas: remote_execution_grpc.ContentAddressableStorageStub, batch: re_pb2.BatchUpdateBlobsRequest
) -> None:
    for response in (await cas.BatchUpdateBlobs(batch)).responses:
        if response.status.code:
            raise RuntimeError(response.status.message)


async def _execute(channel: Channel, action: re_pb2.Digest) -> re_pb2.ExecuteResponse:
    stub = remote_execution_grpc.ExecutionStub(channel)
    last: operations_pb2.Operation | None = None
    async with stub.Execute.open() as stream:
        await stream.send_message(re_pb2.ExecuteRequest(action_digest=action), end=True)
        async for operation in stream:
            last = operation
    if last is None or not last.done:
        raise RuntimeError(f"no result of {action.hash}")
    response = re_pb2.ExecuteResponse()
    last.response.Unpack(response)
    if response.result.exit_code:
        raise RuntimeError(f"{action.hash}: exit {response.result.exit_code}\n{response.result.stderr_raw.decode()}")
    return response


async def _storm(
    channel: Channel, name: str, actions: list[re_pb2.Digest], jobs: int, observations: Observations | None
) -> Row:
    limit = anyio.CapacityLimiter(jobs)
    took: list[float] = []
    cached = 0

    user, system = await anyio.to_thread.run_sync(_machine_cpu)

    async def one(action: re_pb2.Digest) -> None:
        nonlocal cached
        async with limit:
            started = time.monotonic()
            response = await _execute(channel, action)
            took.append(time.monotonic() - started)
            cached += response.cached_result

    async def watch() -> None:
        while observations is not None:
            await anyio.to_thread.run_sync(observations.poll)
            await anyio.sleep(0.25)  # a database has no notification

    started_at, started = time.time(), time.monotonic()
    async with anyio.create_task_group() as watching:
        watching.start_soon(watch)
        async with anyio.create_task_group() as tg:
            for action in actions:
                tg.start_soon(one, action)
        seconds = time.monotonic() - started
        watching.cancel_scope.cancel()
    if observations is not None:
        await anyio.to_thread.run_sync(observations.poll)
    user_after, system_after = await anyio.to_thread.run_sync(_machine_cpu)
    return Row(
        storm=name,
        jobs=jobs,
        actions=len(actions),
        seconds=round(seconds, 3),
        ms_per_action=round(seconds * 1000 / len(actions), 1),
        median_ms=round(statistics.median(took) * 1000, 1),
        cached=cached,
        cpu_user_ms=round((user_after - user) * 1000 / len(actions), 1),
        cpu_system_ms=round((system_after - system) * 1000 / len(actions), 1),
        started_at=round(started_at, 3),
        phases=observations.take() if observations is not None else {},
    )


def _actions(record: Record, name: str, true: str, salt: str) -> list[re_pb2.Digest]:
    match name:
        case "ship":
            return [record.null(record.actions[0], true, salt.encode())]
        case "null" | "null-cold":
            return [record.null(action, true, salt.encode()) for action in record.actions]
        case "null-alone":
            return [record.null(action, true, salt.encode(), wrapped=False) for action in record.actions]
        case "compile":
            return [record.salted(action, salt.encode()) for action in record.actions]
        case _:
            raise RuntimeError(f"no storm {name!r}")


def _default_storms(jobs: int) -> list[tuple[str, int]]:
    return [
        ("null-cold", jobs),
        ("null", jobs),
        ("null", 1),
        ("null-alone", jobs),
        ("null-alone", 1),
        ("compile", jobs),
        ("reuse", jobs),
    ]


async def replay(
    socket: Path,
    record: Record,
    storms: list[tuple[str, int]],
    true: str,
    salt: str,
    observations: Observations | None,
) -> None:
    channel = Channel(path=str(socket))
    try:
        # What the null actions need, uploaded with the rest: no storm times an upload.
        planned: list[tuple[str, int, list[re_pb2.Digest]]] = []
        compiled: list[re_pb2.Digest] = []
        for index, (name, jobs) in enumerate(storms):
            actions = compiled if name == "reuse" else _actions(record, name, true, f"{salt}-{index}")
            if name == "compile":
                compiled = actions
            planned.append((name, jobs, actions))
        started = time.monotonic()
        await _upload(channel, record)
        print(json.dumps({"storm": "upload", "seconds": round(time.monotonic() - started, 3)}), flush=True)
        for name, at_once, actions in planned:
            row = await _storm(channel, name, actions, at_once, observations)
            print(json.dumps(dataclasses.asdict(row)), flush=True)
    finally:
        channel.close()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("socket", type=Path)
    parser.add_argument("record", type=Path)
    parser.add_argument("--jobs", type=int, required=True)
    parser.add_argument("--true", required=True)
    parser.add_argument("--storm", action="append", metavar="NAME:JOBS", help="one storm of the list, in order")
    parser.add_argument("--salt", default="", help="two replays with different salts share no action")
    parser.add_argument("--observations", type=Path, help="pynixd's database, for the phases of each build")
    options = parser.parse_args()
    storms = [(name, int(jobs)) for name, _, jobs in (text.partition(":") for text in options.storm or ())]
    anyio.run(
        replay,
        options.socket,
        Record(options.record),
        storms or _default_storms(options.jobs),
        options.true,
        options.salt,
        Observations(options.observations) if options.observations else None,
    )


if __name__ == "__main__":
    main()
