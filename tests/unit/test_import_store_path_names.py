"""An import refuses a path whose base name is no store path, and deletes nothing.

`_move_into_place` deletes the files of the path before the rename (`add.py`). Named by the last component of an
unchecked path, `/nix/store/.` and `/nix/store/` are the store directory and `/nix/store/..` its parent: the import
deleted them. `StoreLayout.real_path` parses the path as `parseStorePath` does (`store-dir-config.cc:9`) first.
"""

from __future__ import annotations

import hashlib
import os
import re
import struct
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

import anyio.to_thread
import pytest

from nix_daemon_protocol.context import ReadContext
from nix_daemon_protocol.io import BytesReader
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from pynixd_store.add import AddError
from pynixd_store.create_store import open_local_store
from pynixd_store.engine import StoreEngine
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.nar_fs import dump_path
from pynixd_store.payload import Nar
from pynixd_store.source import Pieces
from pynixd_store.store_layout import StoreLayout

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

CONFIG: dict[str, Any] = {
    name: {"value": value}
    for name, value in {
        "require-sigs": False,
        "trusted-public-keys": [],
        "secret-key-files": [],
        "auto-optimise-store": False,
        "fsync-store-paths": False,
        "experimental-features": [],
    }.items()
}
GOOD = f"{'a' * 32}-x"
ANSI = re.compile(r"\x1b\[[0-9;]*m")


async def _config() -> dict[str, Any]:
    return CONFIG


@asynccontextmanager
async def _engine(root: Path) -> AsyncIterator[StoreEngine]:
    layout = StoreLayout.chroot(root)
    big_lock = await anyio.to_thread.run_sync(open_local_store, layout, {}, "2.34.0")
    try:
        engine = StoreEngine(layout, writes=True, read_config=_config, on_change=lambda _: None, name="test")
        async with await LocalStoreDB.open(layout) as engine.db:
            yield engine
    finally:
        os.close(big_lock)


def _frame(token: bytes | int) -> bytes:
    if isinstance(token, int):
        return struct.pack("<Q", token)
    return struct.pack("<Q", len(token)) + token + b"\0" * (-len(token) % 8)


async def _pieces(data: bytes) -> AsyncIterator[bytes]:
    yield data


async def _import(tmp_path: Path, path: str) -> Path:
    """Import a one-file NAR as *path*; the real store directory.

    The wire's reader refuses such a path itself, so the info is read with a good one and given *path* after: the
    import must hold on its own.
    """
    (tmp_path / "file").write_bytes(b"payload")
    nar = b"".join(dump_path(tmp_path / "file"))
    digest = hashlib.sha256(nar).hexdigest().encode()
    wire = b"".join(map(_frame, [f"/nix/store/{GOOD}".encode(), b"", digest, 0, 0, len(nar), 0, 0, b""]))
    read = await ValidPathInfo.from_reader(ReadContext(reader=BytesReader(wire), version=(1 << 8) | 38))
    info = read.model_copy(update={"path": StorePath.unchecked(path)})
    async with _engine(tmp_path / "root") as engine:
        store = engine.layout.real_store_dir
        (store / "kept").write_text("")
        (store.parent / "kept").write_text("")
        try:
            await engine.add_to_store(info, Nar(Pieces(_pieces(nar))), repair=False, auto_optimise=False, fsync=False)
        finally:
            assert (store / "kept").exists()
            assert (store.parent / "kept").exists()
        return store


@pytest.mark.parametrize("base", [".", "..", "", f"{GOOD}/..", f"{GOOD}/x"])
async def test_an_import_refuses_a_path_that_names_no_store_path(base: str, tmp_path: Path) -> None:
    with pytest.raises(AddError):
        await _import(tmp_path, f"/nix/store/{base}")


async def test_an_import_of_a_store_path_writes_its_files(tmp_path: Path) -> None:
    store = await _import(tmp_path, f"/nix/store/{GOOD}")
    assert (store / GOOD).read_bytes() == b"payload"


@pytest.mark.parametrize(
    ("path", "words"),
    [
        ("/nix/store/.", 'path "/nix/store" is not in the Nix store'),
        ("/nix/store/..", 'path "/nix" is not in the Nix store'),
        (f"/nix/store/{GOOD}/y", f'path "/nix/store/{GOOD}/y" is not in the Nix store'),
        ("/other/" + GOOD, f'path "/other/{GOOD}" is not in the Nix store'),
        ("/nix/store/x", "'x' is too short to be a valid store path basename"),
    ],
)
def test_the_real_path_is_a_store_path_or_refused(path: str, words: str, tmp_path: Path) -> None:
    layout = StoreLayout.chroot(tmp_path)
    spellings: list[StorePath | str] = [path]
    if path.startswith("/nix/store/"):
        spellings.append(StorePath(path.removeprefix("/nix/store/")))
    for spelling in spellings:
        with pytest.raises(ValueError) as refused:
            layout.real_path(spelling)
        assert words in ANSI.sub("", str(refused.value))
