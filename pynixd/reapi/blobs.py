"""The content-addressable storage and the action cache, in the Nix store.

A blob is a flat path that its SHA-256 alone names. A result is a path that its action's digest names, and that
references its blobs. Nothing here says which exist: ``ValidPaths`` does, and the collector treats each as any other
path.
"""

from __future__ import annotations

import contextlib
import hashlib
import itertools
import os
import re
import time
from dataclasses import dataclass
from functools import lru_cache
from itertools import batched
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Final, Self

import anyio
import anyio.to_thread
import structlog

from nix_daemon_protocol.nar_hash import NARHash
from pynixd_store.add import FlatFile, FlatHasher, PlacedFile, TempDir, flat, flat_path
from pynixd_store.drv_hash import make_output_path
from pynixd_store.register import Registration
from pynixd_store.signing import fingerprint, read_secret_keys

from ..exceptions import PynixdError

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence
    from typing import BinaryIO

    from reapi_proto import remote_execution_pb2 as re_pb2

    from ..store.engine_store import EngineStore
    from .hold import Hold

log = structlog.get_logger(__name__)

BLOB_NAME: Final = "reapi-blob"
RESULT_NAME: Final = "reapi-result"
RESULT_FORMAT: Final = 4
"""A valid path is never written again: results in another format need other paths."""
LOCKED_AT_ONCE: Final = 512
"""The most blobs one registration holds path locks for: each is a file descriptor."""
_SHA256: Final = re.compile(r"[0-9a-f]{64}")


class BlobError(PynixdError):
    """A digest that is malformed, or that its bytes do not match."""


class MissingBlobError(PynixdError):
    """A blob the storage does not hold."""

    def __init__(self, digest: Digest) -> None:
        super().__init__(f"missing blob {digest}")
        self.digest = digest


@dataclass(frozen=True, slots=True)
class Digest:
    """The SHA-256 and the size of a blob."""

    sha256: str
    size: int

    def __post_init__(self) -> None:
        # It becomes a file name.
        if not _SHA256.fullmatch(self.sha256) or self.size < 0:
            raise BlobError(f"not a SHA-256 digest: {self.sha256!r}/{self.size}")

    def __str__(self) -> str:
        return f"{self.sha256}/{self.size}"

    @classmethod
    def of(cls, data: bytes) -> Self:
        return cls(hashlib.sha256(data).hexdigest(), len(data))

    @classmethod
    def parse(cls, message: re_pb2.Digest) -> Self:
        return cls(message.hash, message.size_bytes)


EMPTY: Final = Digest(hashlib.sha256(b"").hexdigest(), 0)


class Upload:
    """A blob that is arriving. The store gets it when the digest is proved."""

    def __init__(self, digest: Digest, staged: Path, file: BinaryIO) -> None:
        self.digest = digest
        self.staged = staged
        self._file = file
        self._size = 0
        self._hasher = FlatHasher(digest.size)

    def write(self, data: bytes) -> None:
        self._file.write(data)
        self._size += len(data)
        self._hasher.update(data)

    def finish(self) -> FlatFile:
        self._file.close()
        file = self._hasher.finish(self.staged)
        if self._size != self.digest.size or file.digest.hex() != self.digest.sha256:
            raise BlobError(f"the data is not {self.digest}")
        return file

    def abandon(self) -> None:
        self._file.close()
        with contextlib.suppress(FileNotFoundError):  # the store took it
            self.staged.unlink()


@dataclass(eq=False, slots=True)
class _Adding:
    """The files of one :meth:`Blobs.add`."""

    files: list[PlacedFile]
    done: bool = False
    error: Exception | None = None


class Blobs:
    """The blobs of one local store. The methods that are not coroutines block."""

    def __init__(self, store: EngineStore, hold: Hold) -> None:
        self._store = store
        self._hold = hold
        self._temp: TempDir | None = None
        self._names = itertools.count()
        self._adding = anyio.Lock()
        self._waiting: list[_Adding] = []
        self._path = lru_cache(1 << 18)(self._path_of)

    def open(self) -> None:
        self._temp = TempDir.create(self._store.layout.real_store_dir)

    def close(self) -> None:
        if self._temp is not None:
            self._temp.remove()

    def _path_of(self, sha256: str) -> str:
        return flat_path(BLOB_NAME, bytes.fromhex(sha256), str(self._store.layout.store_dir))

    def _real(self, digest: Digest) -> Path:
        return self._store.layout.real_store_dir / PurePosixPath(self._path(digest.sha256)).name

    # ── Reading ─────────────────────────────────────────────────────

    async def missing(self, digests: Iterable[Digest]) -> list[Digest]:
        """The ones the store lacks. It holds the others: a client remembers the answer as long as it runs."""
        paths = await anyio.to_thread.run_sync(
            lambda: {digest: self._path(digest.sha256) for digest in digests if digest != EMPTY}
        )
        if not paths:
            return []
        # Held before the check: a path the collector takes in between is then missing, and not lost.
        await self._hold.add(paths.values())
        valid = {str(path) for path in await self._store.engine.query_valid_paths(paths.values())}
        self._store.db.mark_paths(valid)
        return [digest for digest, path in paths.items() if path not in valid]

    def read(self, digest: Digest, offset: int = 0, limit: int = -1) -> bytes:
        if digest == EMPTY:
            return b""
        try:
            with self._real(digest).open("rb") as file:
                if os.fstat(file.fileno()).st_size != digest.size:
                    raise MissingBlobError(digest)
                file.seek(offset)
                return file.read(limit)
        except FileNotFoundError:
            raise MissingBlobError(digest) from None

    # ── Writing ─────────────────────────────────────────────────────

    def _staged(self) -> Path:
        if self._temp is None:
            raise RuntimeError("the blobs are not open")
        return self._temp.path / str(next(self._names))

    def begin(self, digest: Digest) -> Upload:
        staged = self._staged()
        return Upload(digest, staged, staged.open("xb"))

    def stage(self, digest: Digest, data: bytes) -> FlatFile:
        upload = self.begin(digest)
        try:
            upload.write(data)
            return upload.finish()
        except BlobError:
            upload.abandon()
            raise

    def stage_file(self, path: Path) -> tuple[Digest, FlatFile]:
        """A copy of the file at *path*."""
        with path.open("rb") as source:
            size = os.fstat(source.fileno()).st_size
            hasher = FlatHasher(size)
            staged = self._staged()
            with staged.open("xb") as copy:
                while piece := source.read(1 << 20):
                    hasher.update(piece)
                    copy.write(piece)
        file = hasher.finish(staged)
        return Digest(file.digest.hex(), size), file

    async def add(self, files: Iterable[FlatFile], result: PlacedFile | None = None) -> None:
        """Make the staged *files* valid, and hold them; then *result*, which references them."""
        store_dir = str(self._store.layout.store_dir)
        placed = [flat(BLOB_NAME, file, store_dir) for file in files]
        if result is not None:
            placed.append(result)
        await self._hold.add(file.registration.path for file in placed)
        adding = _Adding(placed)
        # Shielded whole: the files may be in the registration of another client, and that client's in this one.
        with anyio.CancelScope(shield=True):
            self._waiting.append(adding)
            try:
                # One at a time, and each takes all that wait: a registration is a transaction, whatever it holds.
                async with self._adding:
                    if not adding.done:
                        await self._add_waiting()
            finally:
                await anyio.to_thread.run_sync(_unlink, placed)
        if adding.error is not None:
            raise BlobError(f"the store did not take the blobs: {adding.error}") from adding.error
        if result is not None:
            # It dates the blobs, which may be old: the collector takes what references a path that it takes.
            self._store.db.mark_paths([result.registration.path])

    async def _add_waiting(self) -> None:
        taken, self._waiting = self._waiting, []
        error: Exception | None = None
        try:
            for batch in batched([file for adding in taken for file in adding.files], LOCKED_AT_ONCE, strict=False):
                await self._store.engine.add_placed(batch)
        except Exception as failed:
            log.exception("reapi_blobs_not_added", files=sum(len(adding.files) for adding in taken))
            error = failed
        for adding in taken:
            adding.done, adding.error = True, error

    # ── The action cache ────────────────────────────────────────────

    def result_path(self, action: Digest) -> str:
        """The path of *action*'s result: input-addressed, by the action's digest and the format."""
        name = hashlib.sha256(f"{RESULT_NAME}:{RESULT_FORMAT}:{action}".encode()).digest()
        return make_output_path("out", name, RESULT_NAME, str(self._store.layout.store_dir))

    def stage_result(self, action: Digest, result: bytes, blobs: Iterable[str], keys: Sequence[str]) -> PlacedFile:
        """*result* as a path that references each of *blobs*, by SHA-256, signed with the key files *keys*.

        So no collector takes a blob and leaves the result, and a copy of the result takes the blobs along.
        """
        file = self.stage(Digest.of(result), result)
        path = self.result_path(action)
        references = frozenset(self._path(sha256) for sha256 in blobs)
        signed = fingerprint(path, NARHash(hash=file.nar_hash.hex()), file.nar_size, references)
        registration = Registration(
            path=path,
            nar_hash=file.nar_hash,
            registration_time=int(time.time()),
            deriver=None,
            nar_size=file.nar_size,
            ultimate=True,
            sigs=tuple(sorted(key.sign_fingerprint(signed) for key in read_secret_keys(keys))),
            ca=None,
            references=references,
            derivation_outputs={},
        )
        return PlacedFile(registration, file.staged)

    async def result(self, action: Digest) -> bytes | None:
        """The result of *action*. The store then holds it, and with it each blob it names."""
        path = self.result_path(action)
        await self._hold.add([path])
        if not await self._store.engine.is_valid_path(path):
            return None
        self._store.db.mark_paths([path])
        real = self._store.layout.real_store_dir / PurePosixPath(path).name
        return await anyio.to_thread.run_sync(real.read_bytes)


def _unlink(files: list[PlacedFile]) -> None:
    for file in files:
        file.staged.unlink(missing_ok=True)
