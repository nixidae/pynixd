"""A worker thread that waits for bytes holds no place that others need (nixidae/nixidae#2479).

pynixd stopped for ever with 40 unpacks at once: each held one of the 40 shared threads, and the decompression that it
waited for needed one more.
"""

from __future__ import annotations

import hashlib
import io
from typing import TYPE_CHECKING

import anyio
import anyio.to_thread
import compression.zstd
import pytest

from nix_daemon_protocol.content_address import ContentAddress as WireContentAddress
from nix_daemon_protocol.nar_hash import NARHash
from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from nix_daemon_protocol.wire_time import Time
from pynixd.store.binary_cache import NAR_PIECE, open_codec, pull
from pynixd.store.http_binary_cache import _SocketReader
from pynixd_store.add import add_dump
from pynixd_store.content_address import Method
from pynixd_store.nar_fs import dump_path
from pynixd_store.payload import Nar
from pynixd_store.source import Pieces
from tests._conftest.full_pool import full_pool_of_threads
from tests.unit.test_import_off_loop import _engine

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

THREADS = 2


@pytest.fixture
async def few_threads() -> AsyncIterator[anyio.CapacityLimiter]:
    limiter = anyio.to_thread.current_default_thread_limiter()
    before = limiter.total_tokens
    limiter.total_tokens = THREADS
    yield limiter
    limiter.total_tokens = before


def _nar(at: Path) -> bytes:
    """More than two pieces, so an unpack waits for a decompression after it began."""
    at.write_bytes(b"0123456789abcdef" * (3 * NAR_PIECE // 16))
    return b"".join(dump_path(at))


def _info(nar: bytes, n: int) -> ValidPathInfo:
    return ValidPathInfo(
        path=StorePath(path=f"/nix/store/{str(n) * 32}-large"),
        info=UnkeyedValidPathInfo(
            nar_hash=NARHash(hash=hashlib.sha256(nar).hexdigest()),
            references=set(),
            registration_time=Time(ts=0),
            nar_size=len(nar),
            ultimate=False,
            sigs=set(),
            ca=WireContentAddress(value=""),
        ),
    )


async def _nobody(_path: str) -> None:
    return


@pytest.mark.usefixtures("few_threads")
async def test_more_substitutions_than_shared_threads_end(tmp_path: Path) -> None:
    nar = _nar(tmp_path / "src")
    packed = compression.zstd.compress(nar)
    many = THREADS + 2

    async with _engine(tmp_path / "root") as engine:

        async def substitute(n: int) -> None:
            pieces = pull(open_codec("zstd", io.BufferedReader(io.BytesIO(packed))))
            await engine.add_to_store(
                _info(nar, n), Nar(Pieces(pieces)), repair=False, auto_optimise=False, fsync=False
            )

        with anyio.fail_after(20):
            async with anyio.create_task_group() as tg:
                for n in range(many):
                    tg.start_soon(substitute, n)
        for n in range(many):
            assert await engine.is_valid_path_uncached(str(_info(nar, n).path))


class _Silent:
    """The first bytes of a NAR, then nothing until *go* is set."""

    def __init__(self, nar: bytes) -> None:
        self.asked, self.go = anyio.Event(), anyio.Event()
        self._nar = nar

    async def pieces(self) -> AsyncIterator[bytes]:
        half = len(self._nar) // 2
        yield self._nar[:half]
        self.asked.set()
        await self.go.wait()
        yield self._nar[half:]


@pytest.mark.parametrize("way", ["nar", "dump"])
async def test_a_silent_source_takes_no_shared_thread(
    tmp_path: Path, few_threads: anyio.CapacityLimiter, way: str
) -> None:
    nar = _nar(tmp_path / "src")
    silent = _Silent(nar)
    async with _engine(tmp_path / "root") as engine:

        async def add() -> None:
            source = Pieces(silent.pieces())
            if way == "nar":
                await engine.add_to_store(_info(nar, 1), Nar(source), repair=False, auto_optimise=False, fsync=False)
            else:
                # `scan` reads the whole dump in a thread, and not its first bytes on the event loop.
                await add_dump(
                    engine,
                    "large",
                    Method.NAR,
                    "sha256",
                    frozenset(),
                    source,
                    root=_nobody,
                    auto_optimise=False,
                    fsync=False,
                    scan=True,
                )

        async with anyio.create_task_group() as tg:
            tg.start_soon(add)
            with anyio.fail_after(20):
                await silent.asked.wait()
            assert few_threads.borrowed_tokens == 0
            silent.go.set()


class _Body:
    """A response of a cache, which the event loop reads."""

    def __init__(self, data: bytes) -> None:
        self._data = io.BytesIO(data)

    async def read(self, n: int = -1) -> bytes:
        return self._data.read(n)


async def test_a_decompression_goes_on_while_the_shared_threads_wait() -> None:
    data = b"0123456789abcdef" * (NAR_PIECE // 8)
    body = _Body(compression.zstd.compress(data))
    codec = open_codec("zstd", io.BufferedReader(_SocketReader(body)))
    async with full_pool_of_threads():
        with anyio.fail_after(20):
            assert b"".join([piece async for piece in pull(codec)]) == data
