"""`NarReader` on the `pynixd` route: the dump of the store's files, held to the size its consumer promised.

An HTTP cache has sent `Content-Length` and a copy has framed the path info
before the first NAR byte, both from the path info's `narSize`. A dump of
another size must fail and name the path, not end short or run long.
"""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd.config import LocalSocketStoreSpec
from pynixd.exceptions import BackendError
from pynixd.nar import NarRegular, write_nar
from pynixd.serde import StorePath
from pynixd.store import local_store_for
from pynixd.store.local_daemon import LocalStore
from pynixd.store.nar_reader import NarReader
from pynixd.store.served import ServedLocalStore
from pynixd_store.source import Pieces

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

NAME = "00000000000000000000000000000001-hello"
PATH = StorePath(path=f"/nix/store/{NAME}")
NAR = write_nar(NarRegular(b"hello"))


def _store(root: Path) -> ServedLocalStore:
    (root / "nix" / "store").mkdir(parents=True)
    (root / "nix" / "store" / NAME).write_bytes(b"hello")
    store = local_store_for(LocalSocketStoreSpec(store_id=StoreId("nar-reader"), store_path=root))

    def _no_daemon() -> None:
        raise AssertionError("the pynixd route opened a daemon connection")

    store.transfer_conn = _no_daemon  # type: ignore[method-assign,assignment]  # the route must not reach it
    return store


def _relay(root: Path) -> LocalStore:
    """A store pynixd relays to a daemon: every NAR read takes a daemon connection."""
    return LocalStore(
        LocalSocketStoreSpec(
            store_id=StoreId("nar-reader"), store_path=root, managed=False, socket_path=root / "daemon.sock"
        )
    )


async def _read(store: ServedLocalStore, size: int) -> bytes:
    """The store's own read: it picks the route of op 38."""
    async with contextlib.aclosing(store.read_nar(PATH, size)) as pieces:
        return b"".join([piece async for piece in pieces])


@pytest.mark.anyio
async def test_the_dump_is_the_nar(tmp_path: Path) -> None:
    assert await _read(_store(tmp_path), len(NAR)) == NAR


@pytest.mark.anyio
@pytest.mark.parametrize("size", [len(NAR) - 1, len(NAR) + 1], ids=["shorter", "longer"])
async def test_a_dump_of_another_size_fails_naming_the_path(tmp_path: Path, size: int) -> None:
    with pytest.raises(BackendError, match=f"the NAR of '{PATH}' broke off"):
        await _read(_store(tmp_path), size)


class _Reader:
    async def drain_stderr(self) -> None:
        pass

    async def readexactly(self, n: int) -> bytes:
        return NAR[:n]


class _Writer:
    async def drain(self) -> None:
        pass


class _Conn:
    def __init__(self) -> None:
        self.r, self.w, self.dirty = _Reader(), _Writer(), False

    def download(self) -> contextlib.AbstractContextManager[None]:
        return contextlib.nullcontext()

    async def send_request(self, request: object) -> None:
        pass


@pytest.mark.anyio
@pytest.mark.parametrize(("size", "dirty"), [(len(NAR), False), (len(NAR) + 1, True)], ids=["whole", "short"])
async def test_a_daemon_connection_is_dirty_only_after_an_unfinished_read(
    tmp_path: Path, size: int, *, dirty: bool
) -> None:
    """The consumer stops at the last byte and closes the generator, as `Pieces` does."""
    store = _relay(tmp_path)
    conn = _Conn()

    @contextlib.asynccontextmanager
    async def _transfer_conn() -> AsyncIterator[_Conn]:
        yield conn

    store.transfer_conn = _transfer_conn  # type: ignore[method-assign,assignment]  # a fake connection
    async with NarReader(store) as nars, Pieces(nars.read(PATH, size)) as pieces:
        assert await pieces.read(len(NAR)) == NAR
    assert conn.dirty is dirty


@pytest.mark.anyio
@pytest.mark.parametrize(("size", "dirty"), [(len(NAR), False), (len(NAR) + 1, True)], ids=["whole", "short"])
async def test_a_substitution_gives_back_a_connection_dirty_only_after_an_unfinished_read(
    tmp_path: Path, size: int, *, dirty: bool
) -> None:
    """sg1, 2026-11-29: the substitution queue reads through `Store.read_nar`, and the consumer closes that
    generator at the last byte. Every connection went back dirty, and each path paid a new SSH connection.

    The fake marks itself dirty on any exception, as `Connection.__aexit__` does, and records the flag at
    the moment the pool gets it back."""
    store = _relay(tmp_path)
    conn = _Conn()
    given_back: list[bool] = []

    @contextlib.asynccontextmanager
    async def _transfer_conn() -> AsyncIterator[_Conn]:
        try:
            yield conn
        except BaseException:
            conn.dirty = True
            raise
        finally:
            given_back.append(conn.dirty)

    store.transfer_conn = _transfer_conn  # type: ignore[method-assign,assignment]  # a fake connection
    async with Pieces(store.read_nar(PATH, size)) as pieces:
        assert await pieces.read(len(NAR)) == NAR
    assert given_back == [dirty]


@pytest.mark.anyio
async def test_no_size_is_refused(tmp_path: Path) -> None:
    with pytest.raises(BackendError, match="no NAR size"):
        await _read(_store(tmp_path), 0)
