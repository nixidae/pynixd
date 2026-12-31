"""Every store reads a derivation as Nix's `readDerivationCommon` (`store-api.cc:1191`), from its file and from its NAR."""

from __future__ import annotations

import contextlib
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd.config import ExternalUnixStoreSpec, LocalSocketStoreSpec
from pynixd.store import ExternalUnixStore
from pynixd.store.no_daemon import NoDaemonStore
from pynixd_store.drv_parser import DerivationFormatError
from pynixd_store.hintfmt import magenta

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

NAME = "n5if4nl47axds2b63wa1w1nbg4rgnidf-x.drv"
PATH = f"/nix/store/{NAME}"
DRV = b'Derive([("out","","","")],[],[],"x86_64-linux","/bin/sh",[],[("name","x")])'
EMPTY = f"error parsing derivation '{magenta(PATH)}': file is empty (possible filesystem corruption)"


def _host(root: Path) -> NoDaemonStore:
    return NoDaemonStore(LocalSocketStoreSpec(store_id=StoreId("local"), store_path=root))


def _write(root: Path, contents: bytes) -> None:
    directory = root / "nix" / "store"
    directory.mkdir(parents=True)
    (directory / NAME).write_bytes(contents)


def _nar(contents: bytes) -> bytes:
    def string(value: bytes) -> bytes:
        return len(value).to_bytes(8, "little") + value + bytes(-len(value) % 8)

    parts = (b"nix-archive-1", b"(", b"type", b"regular", b"contents", contents, b")")
    return b"".join(map(string, parts))


def _daemon(monkeypatch: pytest.MonkeyPatch, contents: bytes, root: Path) -> ExternalUnixStore:
    """A client of a daemon that holds *contents* at `PATH`."""
    nar = _nar(contents)

    async def done(*_args: object) -> None:
        return None

    async def info(_path: object) -> Any:
        return SimpleNamespace(info=SimpleNamespace(nar_size=len(nar)))

    async def read(size: int) -> bytes:
        return nar[:size]

    @contextlib.asynccontextmanager
    async def conn() -> AsyncIterator[Any]:
        yield SimpleNamespace(
            send_request=done,
            download=contextlib.nullcontext,
            w=SimpleNamespace(drain=done),
            r=SimpleNamespace(drain_stderr=done, readexactly=read),
        )

    store = ExternalUnixStore(ExternalUnixStoreSpec(store_id=StoreId("peer"), store_path=root))
    monkeypatch.setattr(store, "query_path_info", info)
    monkeypatch.setattr(store, "transfer_conn", conn)
    return store


async def test_a_store_reads_the_file_in_its_own_directory(tmp_path: Path) -> None:
    """The store's layout says where the file is, and not the directory the process serves."""
    _write(tmp_path, DRV)
    drv = await _host(tmp_path).read_derivation(PATH)
    assert drv is not None
    assert drv.platform == "x86_64-linux"


async def test_a_file_that_is_not_there_is_no_derivation(tmp_path: Path) -> None:
    assert await _host(tmp_path).read_derivation(PATH) is None


async def test_an_empty_file_is_named(tmp_path: Path) -> None:
    _write(tmp_path, b"")
    with pytest.raises(DerivationFormatError) as refused:
        await _host(tmp_path).read_derivation(PATH)
    assert str(refused.value) == EMPTY


async def test_an_empty_file_from_a_daemon_is_named(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    with pytest.raises(DerivationFormatError) as refused:
        await _daemon(monkeypatch, b"", tmp_path).read_derivation(PATH)
    assert str(refused.value) == EMPTY


async def test_a_client_of_a_daemon_reads_what_the_daemon_holds(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    drv = await _daemon(monkeypatch, DRV, tmp_path).read_derivation(PATH)
    assert drv is not None
    assert drv.platform == "x86_64-linux"
