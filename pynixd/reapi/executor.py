"""Run REAPI actions as derivations of the local store."""

from __future__ import annotations

import time
import uuid
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Final

import anyio
import anyio.to_thread
import structlog
from google.protobuf import any_pb2
from reapi_proto import remote_execution_pb2 as re_pb2

from nix_daemon_protocol.build_derivation import BuildDerivationRequest
from nix_daemon_protocol.build_result import BuildMode
from nix_daemon_protocol.store_dir import store_prefix
from pynixd_store.content_address import Method

from ..build_result import result_succeeded
from ..exceptions import PynixdError
from .action import (
    DIRECTORY_NAME,
    ActionDerivation,
    InputDirectory,
    UnsupportedActionError,
    check_platform,
    derivation,
    directory_nar,
    hashes_in,
    manifest,
    named_hashes,
    output_names,
    walk,
)
from .blobs import Blobs, Digest
from .outputs import TIMEOUT, Collector

if TYPE_CHECKING:
    from collections.abc import Sequence

    from nix_daemon_protocol.build_result import BuildResult
    from nix_daemon_protocol.store_path import StorePath
    from pynixd_store.add import FlatFile, PlacedFile

    from ..scheduler import Scheduler
    from ..store.engine_store import EngineStore
    from .hold import Hold

log = structlog.get_logger(__name__)

NAMED_TYPE: Final = "type.pynixd/named-store-paths"
"""The auxiliary metadata of a kept result: the hash parts of the store paths its action names and read, by spaces."""
ABSENT_TYPE: Final = "type.pynixd/absent-store-paths"
"""The ones that its action names, and that the build did not have."""


class ActionError(PynixdError):
    """The action did not run to an end that is the command's own."""


class ActionTimeoutError(ActionError):
    """The command took longer than its action allows. *result* is what it left."""

    def __init__(self, result: re_pb2.ActionResult) -> None:
        super().__init__("the command took longer than its action allows")
        self.result = result


class _Data:
    """A :class:`Source` over bytes in memory."""

    def __init__(self, data: bytes) -> None:
        self._data = data
        self._at = 0

    async def read(self, n: int) -> bytes:
        piece = self._data[self._at : self._at + n]
        self._at += len(piece)
        return piece

    async def skip(self, n: int) -> None:
        self._at += n


@dataclass(frozen=True, slots=True)
class _Tools:
    """What an action reads of the store besides its input tree."""

    paths: frozenset[str]
    present: frozenset[str]
    absent: frozenset[str]

    def record(self, result: re_pb2.ActionResult) -> None:
        for kind, hashes in ((NAMED_TYPE, self.present), (ABSENT_TYPE, self.absent)):
            named = any_pb2.Any(type_url=kind, value=" ".join(sorted(hashes)).encode())
            result.execution_metadata.auxiliary_metadata.append(named)


@dataclass
class _Clock:
    """How long each step of one action took."""

    at: float = field(default_factory=time.monotonic)
    steps: dict[str, float] = field(default_factory=dict)

    def step(self, name: str) -> None:
        now = time.monotonic()
        self.steps[name] = round(now - self.at, 4)
        self.at = now


class Executor:
    """Actions in, results out; the blobs of both are in *blobs*.

    An action reads its input tree, and the closures of the store paths it names. It names each with the text of an
    argument, of an environment variable, or of an input file, as a derivation does: the action's digest then holds
    every path the action reads.
    """

    def __init__(
        self,
        *,
        blobs: Blobs,
        hold: Hold,
        store: EngineStore,
        scheduler: Scheduler,
        runner: str,
        platform: str,
        allowed: frozenset[StorePath] | None = None,
        slot_of: StorePath | None = None,
    ) -> None:
        """*allowed* is what the actions may read of the store, ``None`` for all. They may use the slot of *slot_of*."""
        self._blobs = blobs
        self._hold = hold
        self._store = store
        self._scheduler = scheduler
        self._runner = runner
        self._platform = platform
        self._allowed = allowed
        self._allowed_hashes = None if allowed is None else frozenset(path.hash_part() for path in allowed)
        self._slot_of = slot_of
        # These grow with the sources and live as long as the server. A path of `_paths` may have been collected.
        self._paths: dict[bytes, str] = {}
        self._named: dict[str, str | None] = {}
        self._mentions: dict[bytes, frozenset[str]] = {}
        self._adding: defaultdict[bytes, anyio.Lock] = defaultdict(anyio.Lock)

    # ── Inputs ──────────────────────────────────────────────────────

    def _directory(self, sha256: str, size: int) -> InputDirectory:
        # Not cached: Siso sends each action a subset of a directory, so a cache by digest held 1.17M file records
        # after 4,041 Chromium actions. Parsing every directory of an action again costs 12 ms.
        return InputDirectory.parse(re_pb2.Directory.FromString(self._blobs.read(Digest(sha256, size))))

    def _tree(self, root: Digest) -> tuple[tuple[str, InputDirectory], ...]:
        return tuple(walk(self._directory(root.sha256, root.size), self._directory))

    def _nar(self, directory: InputDirectory) -> bytes:
        files = ((file, self._blobs.read(Digest(file.sha256, file.size))) for file in directory.files)
        return b"".join(directory_nar(files, directory.symlinks))

    async def _root(self, path: str) -> None:
        await self._hold.add([path])

    async def _add(self, directory: InputDirectory, gone: str | None) -> None:
        lock = self._adding[directory.key]
        try:
            await self._add_once(lock, directory, gone)
        finally:
            # A lock per directory ever added was 36,590 locks after an hour of Chromium.
            idle = not lock.locked() and not lock.statistics().tasks_waiting
            if idle and self._adding.get(directory.key) is lock:
                del self._adding[directory.key]

    async def _add_once(self, lock: anyio.Lock, directory: InputDirectory, gone: str | None) -> None:
        async with lock:
            if self._paths.get(directory.key) not in {None, gone}:
                return  # another action added it since
            self._paths.pop(directory.key, None)
            nar = await anyio.to_thread.run_sync(self._nar, directory)
            self._mentions[directory.key] = frozenset(await anyio.to_thread.run_sync(hashes_in, nar))
            self._paths[directory.key] = await self._store.engine.add_to_store_from_dump(
                DIRECTORY_NAME, Method.NAR, "sha256", frozenset(), _Data(nar), root=self._root
            )

    async def _inputs(self, tree: Sequence[tuple[str, InputDirectory]]) -> tuple[list[tuple[str, str]], int]:
        """Each directory with the store path of its entries, and how many of them were new."""
        wanted = {directory.key: directory for _, directory in tree if not directory.empty}
        known = {key: path for key in wanted if (path := self._paths.get(key)) is not None}
        await self._hold.add(known.values())
        valid = {str(path) for path in await self._store.engine.query_valid_paths(known.values())} if known else set()
        self._store.db.mark_paths(valid)
        new = {key: directory for key, directory in wanted.items() if known.get(key) not in valid}
        async with anyio.create_task_group() as tg:
            for key, directory in new.items():
                tg.start_soon(self._add, directory, known.get(key))
        return [(at, "" if directory.empty else self._paths[directory.key]) for at, directory in tree], len(new)

    async def _available(self, hash_part: str) -> str | None:
        """The valid store path that *hash_part* names and that the actions may read."""
        if hash_part not in self._named:
            found = await self._store.engine.query_path_from_hash_part(hash_part)
            if found is not None and self._allowed is not None and found not in self._allowed:
                found = None
            if found is None and self._allowed is None:
                return None  # it may be valid later
            self._named[hash_part] = None if found is None else str(found)
        return self._named[hash_part]

    async def _tools(self, command: re_pb2.Command, tree: Sequence[tuple[str, InputDirectory]]) -> _Tools:
        """The store paths that an action names and the runner, held. Its command must have each that it names.

        Run without one, a command could succeed with another result (``__has_include``), and its digest would keep
        that. A file may name what no one reads, so what it names may be absent: the result says which.
        """
        prefix = store_prefix()
        paths = {prefix + self._runner.removeprefix(prefix).split("/", 1)[0]}
        wanted = named_hashes(command)
        present, absent = set[str](), set[str]()
        mentioned = (self._mentions[directory.key] for _, directory in tree if not directory.empty)
        for hash_part in wanted.union(*mentioned):
            path = await self._available(hash_part)
            if path is not None:
                present.add(hash_part)
                paths.add(path)
            elif hash_part not in wanted:
                absent.add(hash_part)
            elif (found := await self._store.engine.query_path_from_hash_part(hash_part)) is not None:
                raise ActionError(f"the command names {found}, which is no input of the build that asks")
            else:
                raise ActionError(f"the command names {prefix}{hash_part}-..., which is not valid here")
        await self._hold.add(paths)
        gone = paths - {str(path) for path in await self._store.engine.query_valid_paths(paths)}
        if gone:
            raise ActionError(f"the action needs {min(gone)}, which is not valid here")
        return _Tools(frozenset(paths), frozenset(present), frozenset(absent))

    # ── Execution ───────────────────────────────────────────────────

    async def action(self, digest: Digest) -> re_pb2.Action:
        data = await anyio.to_thread.run_sync(self._blobs.read, digest, 0, -1)
        action: re_pb2.Action = re_pb2.Action.FromString(data)
        return action

    async def run(self, action_digest: Digest, *, again: bool = False) -> re_pb2.ActionResult:
        """*again* runs the command though the store holds an output of it."""
        with self._hold.using():
            return await self._run(action_digest, again)

    async def _run(self, action_digest: Digest, again: bool) -> re_pb2.ActionResult:
        clock = _Clock()
        action = await self.action(action_digest)

        def load() -> tuple[re_pb2.Command, tuple[tuple[str, InputDirectory], ...]]:
            command = re_pb2.Command.FromString(self._blobs.read(Digest.parse(action.command_digest)))
            return command, self._tree(Digest.parse(action.input_root_digest))

        command, tree = await anyio.to_thread.run_sync(load)
        if not command.arguments:
            raise UnsupportedActionError("the command has no arguments")
        check_platform(action.platform if action.HasField("platform") else command.platform, self._platform)
        outputs = output_names(command)
        clock.step("load")

        inputs, added = await self._inputs(tree)
        clock.step("inputs")

        tools = await self._tools(command, tree)
        sources = {path for _, path in inputs if path} | tools.paths
        seconds = action.timeout.seconds + (action.timeout.nanos > 0)
        text = manifest(command, inputs, outputs, seconds)

        async def made(nonce: str) -> ActionDerivation:
            drv = await anyio.to_thread.run_sync(
                lambda: derivation(
                    manifest=text,
                    sources=sources,
                    runner=self._runner,
                    platform=self._platform,
                    salt=action.salt.hex() + nonce,
                    store_dir=str(self._store.layout.store_dir),
                )
            )
            await self._root(drv.output)
            return drv

        fresh = again or action.do_not_cache
        # An output that another action must not have is the output of another derivation.
        drv = await made(f"-{uuid.uuid4()}" if fresh else "")
        clock.step("derivation")
        built = fresh or not await self._store.engine.is_valid_path(drv.output)
        if not built and await anyio.Path(self._real(drv.output) / "exit").read_text() != "0":
            # The outputs of a failure are kept for the client that asked. The next one asks for a run.
            drv, built = await made(f"-{uuid.uuid4()}"), True
        if built:
            result = await self._build(drv)
            if not result_succeeded(result):
                raise ActionError(result.error_msg)
        clock.step("build")
        keys = (await self._store.engine.settings()).secret_key_files
        answer = await self._finished(
            action_digest, command, drv, outputs, keys, None if action.do_not_cache else tools
        )
        clock.step("outputs")
        log.info(
            "reapi_action",
            action=action_digest.sha256[:12],
            drv=drv.drv_path.name,
            session=None if self._slot_of is None else self._slot_of.name,
            output=outputs[0] if outputs else "",
            built=built,
            exit_code=answer.exit_code,
            directories=len(tree),
            added=added,
            files=sum(len(directory.files) for _, directory in tree),
            **clock.steps,
        )
        return answer

    async def _build(self, drv: ActionDerivation) -> BuildResult:
        request = BuildDerivationRequest(drv_path=drv.drv_path, derivation=drv.derivation, build_mode=BuildMode.NORMAL)
        _, answer = await self._scheduler.build_derivation(request, slot_of=self._slot_of)
        try:
            response = await answer.wait()
        finally:
            with anyio.CancelScope(shield=True):
                await self._scheduler.queue.prune()
        return response.result

    def _real(self, path: str) -> Path:
        return self._store.layout.real_store_dir / PurePosixPath(path).name

    async def _finished(
        self,
        action: Digest,
        command: re_pb2.Command,
        drv: ActionDerivation,
        outputs: Sequence[str],
        keys: Sequence[str],
        keep: _Tools | None,
    ) -> re_pb2.ActionResult:
        """The result, its blobs in the store. Kept for the next client when the command succeeded, unless *keep* is None."""
        out = self._real(drv.output)

        def collect() -> tuple[re_pb2.ActionResult, list[FlatFile], PlacedFile | None]:
            collector = Collector(self._blobs)
            result = collector.result(out, command, outputs)
            files = list(collector.files.values())
            if result.exit_code or keep is None:
                return result, files, None
            keep.record(result)
            blobs = [file.digest.hex() for file in files]
            data = result.SerializeToString(deterministic=True)
            return result, files, self._blobs.stage_result(action, data, blobs, keys)

        result, files, kept = await anyio.to_thread.run_sync(collect)
        await self._blobs.add(files, kept)
        if await anyio.Path(out / "exit").read_text() == TIMEOUT:
            raise ActionTimeoutError(result)
        return result

    # ── The action cache ────────────────────────────────────────────

    async def cached(self, action_digest: Digest) -> re_pb2.ActionResult | None:
        """The kept result of an action. The store holds every blob it names: the result references them.

        None when the action names a path that the build may not read and its run had, or the reverse.
        """
        data = await self._blobs.result(action_digest)
        if data is None:
            return None
        result: re_pb2.ActionResult = re_pb2.ActionResult.FromString(data)
        named, absent = recorded(result, NAMED_TYPE), recorded(result, ABSENT_TYPE)
        if named is None or absent is None:
            return None
        if self._allowed_hashes is not None and not named <= self._allowed_hashes:
            return None
        for hash_part in absent:
            if await self._available(hash_part) is not None:
                return None
        return result


def recorded(result: re_pb2.ActionResult, kind: str) -> frozenset[str] | None:
    """The hash parts of store paths that a kept *result* says of *kind*, ``None`` when it says none."""
    for data in result.execution_metadata.auxiliary_metadata:
        if data.type_url == kind:
            return frozenset(data.value.decode().split())
    return None
