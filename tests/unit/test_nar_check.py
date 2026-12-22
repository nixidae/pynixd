"""`NarCheck` gives the verdict the on-disk add gives, from the NAR's bytes alone. nixidae/nixidae#1843.

Each NAR goes through `StoreEngine.add_to_store`, which restores it and hashes the files, and through `NarCheck`, which sees no
file. Both must accept it, or refuse it in the same words. That also holds the stream to be the dump of its
restore, which the NAR address hash over the stream assumes.
"""

from __future__ import annotations

import hashlib
import io
import os
import re
import struct
import threading
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any

import anyio.to_thread
import pytest

from nix_daemon_protocol.address import ContentAddress
from nix_daemon_protocol.context import ReadContext
from nix_daemon_protocol.io import BytesReader
from nix_daemon_protocol.store_dir_config import content_addressed_path
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from pynixd.nar import NarDirectory, NarDirectoryEntry, NarNode, NarRegular, NarSymlink, write_nar
from pynixd_store import nar_check
from pynixd_store.add import AddError, content_hash
from pynixd_store.content_address import Method
from pynixd_store.create_store import open_local_store
from pynixd_store.engine import StoreEngine
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.nar_check import CheckedSource, NarCheck, check_source
from pynixd_store.nar_fs import dump_path, restore_path
from pynixd_store.payload import Nar
from pynixd_store.source import Pieces
from pynixd_store.store_layout import StoreLayout

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable
    from pathlib import Path

HASH_PART = "0" * 31 + "1"
PATH = f"/nix/store/{HASH_PART}-checked"
GIT_HASHING = frozenset({"git-hashing"})
ANSI = re.compile(r"\x1b\[[0-9;]*m")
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


async def _config() -> dict[str, Any]:
    return CONFIG


@asynccontextmanager
async def _engine(root: Path, *, positions: bool) -> AsyncIterator[StoreEngine]:
    layout = StoreLayout.chroot(root)
    big_lock = await anyio.to_thread.run_sync(open_local_store, layout, {}, "2.35.0")
    try:
        engine = StoreEngine(layout, writes=True, read_config=_config, on_change=lambda _: None, name="test")
        engine.hashes_self_reference_positions = positions
        async with await LocalStoreDB.open(layout) as engine.db:
            yield engine
    finally:
        os.close(big_lock)


def _frame(token: bytes | int) -> bytes:
    if isinstance(token, int):
        return struct.pack("<Q", token)
    return struct.pack("<Q", len(token)) + token + b"\0" * (-len(token) % 8)


def _raw(*tokens: bytes | int) -> bytes:
    return b"".join(map(_frame, tokens))


async def _info(
    nar_hash: bytes, nar_size: int, ca: str = "", path: str = PATH, *, refers_to_itself: bool = False
) -> ValidPathInfo:
    refs: list[bytes | int] = [1, path.encode()] if refers_to_itself else [0]
    wire = _raw(path.encode(), b"", nar_hash.hex().encode(), *refs, 0, nar_size, 0, 0, ca.encode())
    context = ReadContext(reader=BytesReader(wire), version=(1 << 8) | 38, experimental_features=GIT_HASHING)
    return await ValidPathInfo.from_reader(context)


async def _pieces(data: bytes) -> AsyncIterator[bytes]:
    yield data


async def _on_disk(tmp_path: Path, info: ValidPathInfo, nar: bytes, *, positions: bool) -> str | None:
    async with _engine(tmp_path / "root", positions=positions) as engine:
        try:
            await engine.add_to_store(info, Nar(Pieces(_pieces(nar))), repair=False, auto_optimise=False, fsync=False)
        except AddError as error:
            return ANSI.sub("", str(error))
    return None


def _streamed(info: ValidPathInfo, nar: bytes, *, positions: bool) -> str | None:
    check = NarCheck(info, positions=positions)
    try:
        # One byte at a time: no refusal may depend on where a piece ends.
        for i in range(len(nar)):
            check.feed(nar[i : i + 1])
        if not check.complete:
            check.feed(b"")
        check.finish()
    except AddError as error:
        return ANSI.sub("", str(error))
    return None


def _wrong(ca: str) -> str:
    address = ContentAddress.parse(ca)
    return ContentAddress(address.method, address.algo, bytes(len(address.digest))).render()


PLACEHOLDER = "0" * 32


def _tree(hash_part: str) -> NarNode:
    """A tree that names the store path of *hash_part* twice, in one executable file."""
    named = f"refers to /nix/store/{hash_part}-checked and again /nix/store/{hash_part}-checked".encode()
    return NarDirectory(
        entries=[
            NarDirectoryEntry(
                "bin", NarDirectory(entries=[NarDirectoryEntry("run", NarRegular(named, executable=True))])
            ),
            NarDirectoryEntry("data", NarRegular(b"x" * 70000)),
            NarDirectoryEntry("link", NarSymlink("bin/run")),
        ]
    )


TREE = _tree(HASH_PART)
FILE = NarRegular(b"a file with no reference")


@dataclass(frozen=True)
class Case:
    nar: bytes
    nar_hash: bytes | None = None
    """The claimed hash; the NAR's own when `None`."""
    nar_size: int | None = None
    ca: str = ""
    path: str = PATH
    refers_to_itself: bool = False


def _addressed(
    tmp_path: Path, method: Method, node: Callable[[str], NarNode], *, positions: bool, refers_to_itself: bool
) -> Case:
    """*node* at the path its address makes, hashed from its files on disk.

    A self-reference is hashed zeroed, so the digest of the tree that names a placeholder is the digest of the tree
    that names the path: the path follows from the digest, then takes the placeholder's place.
    """
    tmp_path.mkdir(parents=True, exist_ok=True)
    tree = tmp_path / "tree"
    restore_path(tree, io.BytesIO(write_nar(node(PLACEHOLDER))).read)
    digest = content_hash(ContentAddress(method, "sha256", b""), tree, PLACEHOLDER, dump_path, positions=positions)
    address = ContentAddress(method, "sha256", digest)
    path = content_addressed_path(address, "checked", (), "/nix/store", self_reference=refers_to_itself)
    nar = write_nar(node(path.removeprefix("/nix/store/")[:32]))
    return Case(nar, ca=address.render(), path=path, refers_to_itself=refers_to_itself)


def _deep(depth: int) -> bytes:
    node: NarNode = NarRegular(b"")
    for _ in range(depth):
        node = NarDirectory(entries=[NarDirectoryEntry("d", node)])
    return write_nar(node)


GRAMMAR: dict[str, bytes] = {
    "bad-magic": _raw(b"nix-archive-2", b"(", b"type", b"regular", b"contents", 0, b")"),
    "truncated": write_nar(TREE)[:-20],
    "unsorted": _raw(
        b"nix-archive-1",
        *(b"(", b"type", b"directory"),
        *(b"entry", b"(", b"name", b"b", b"node", b"(", b"type", b"regular", b"contents", 0, b")", b")"),
        *(b"entry", b"(", b"name", b"a", b"node", b"(", b"type", b"regular", b"contents", 0, b")", b")"),
        b")",
    ),
    "padding": _raw(b"nix-archive-1", b"(", b"type", b"regular", b"contents")
    + struct.pack("<Q", 1)
    + b"x\1"
    + b"\0" * 6,
    "too-deep": _deep(65),
    "bad-target": _raw(b"nix-archive-1", b"(", b"type", b"symlink", b"target", b"a\0b", b")"),
}


def _cases(tmp_path: Path, positions: bool) -> dict[str, Case]:
    tree = write_nar(TREE)
    cases = {
        "plain": Case(tree),
        "wrong-hash": Case(tree, nar_hash=bytes(32)),
        "wrong-size": Case(tree, nar_size=len(tree) + 8),
        "nar-ca": _addressed(tmp_path / "nar", Method.NAR, _tree, positions=positions, refers_to_itself=True),
        "flat-ca": _addressed(
            tmp_path / "flat", Method.FLAT, lambda _: FILE, positions=positions, refers_to_itself=False
        ),
        "text-ca": _addressed(
            tmp_path / "text", Method.TEXT, lambda _: FILE, positions=positions, refers_to_itself=False
        ),
        "git-ca": _addressed(
            tmp_path / "git", Method.GIT, lambda _: _tree(PLACEHOLDER), positions=positions, refers_to_itself=False
        ),
    }
    for method in ("nar", "flat", "text", "git"):
        cases[f"{method}-ca-wrong"] = replace(cases[f"{method}-ca"], ca=_wrong(cases[f"{method}-ca"].ca))
    cases.update({name: Case(nar) for name, nar in GRAMMAR.items()})
    return cases


NAMES = [
    "plain",
    "wrong-hash",
    "wrong-size",
    "nar-ca",
    "nar-ca-wrong",
    "flat-ca",
    "flat-ca-wrong",
    "text-ca",
    "text-ca-wrong",
    "git-ca",
    "git-ca-wrong",
    *GRAMMAR,
]


@pytest.mark.parametrize("positions", [True, False], ids=["positions", "no-positions"])
@pytest.mark.parametrize("name", NAMES)
async def test_the_stream_and_the_files_agree(name: str, positions: bool, tmp_path: Path) -> None:
    case = _cases(tmp_path / "cases", positions)[name]
    nar_hash = case.nar_hash if case.nar_hash is not None else hashlib.sha256(case.nar).digest()
    nar_size = case.nar_size if case.nar_size is not None else len(case.nar)
    info = await _info(nar_hash, nar_size, case.ca, case.path, refers_to_itself=case.refers_to_itself)
    on_disk = await _on_disk(tmp_path, info, case.nar, positions=positions)
    assert _streamed(info, case.nar, positions=positions) == on_disk
    good = name in {"plain", "nar-ca", "flat-ca", "text-ca", "git-ca"}
    assert (on_disk is None) == good, on_disk


async def test_the_check_takes_the_stores_positions(tmp_path: Path) -> None:
    """A self-referencing path's address differs with and without offsets, so *positions* has no safe default."""
    case = _addressed(tmp_path, Method.NAR, _tree, positions=True, refers_to_itself=True)
    nar_hash = hashlib.sha256(case.nar).digest()
    info = await _info(nar_hash, len(case.nar), case.ca, case.path, refers_to_itself=True)
    assert _streamed(info, case.nar, positions=True) is None
    refusal = _streamed(info, case.nar, positions=False)
    assert refusal is not None
    assert refusal.startswith(f"ca hash mismatch importing path '{case.path}'")


async def test_a_flat_address_refuses_a_directory(tmp_path: Path) -> None:
    """The on-disk add names its temporary copy; the stream names the store path. Both refuse."""
    tree = write_nar(TREE)
    flat = _addressed(tmp_path, Method.FLAT, lambda _: FILE, positions=True, refers_to_itself=False)
    info = await _info(hashlib.sha256(tree).digest(), len(tree), flat.ca, flat.path)
    on_disk = await _on_disk(tmp_path, info, tree, positions=True)
    assert on_disk is not None
    assert on_disk.endswith("is not a regular file")
    assert _streamed(info, tree, positions=True) == f"file '{flat.path}' is not a regular file"


async def test_a_drained_source_keeps_what_follows_the_nar() -> None:
    nar = write_nar(TREE)
    source = Pieces(_pieces(nar + b"the next record"))
    info = await _info(hashlib.sha256(nar).digest(), len(nar))
    assert (await check_source(info, source, positions=True)).drv is None
    assert await source.read(100) == b"the next record"


async def test_a_drained_source_is_refused_as_the_files_are() -> None:
    nar = write_nar(TREE)
    info = await _info(bytes(32), len(nar))
    with pytest.raises(AddError, match="hash mismatch importing path"):
        await check_source(info, Pieces(_pieces(nar)), positions=True)


async def _consume(source: CheckedSource, got: list[bytes]) -> None:
    """A transport: it reads in pieces of 1000 bytes until the source ends, then commits."""
    while data := await source.read(1000):
        got.append(data)


def _bad_tail(nar: bytes) -> bytes:
    """*nar* with its last tag, `)`, spelt `]`."""
    return nar[:-8] + b"]" + nar[-7:]


@pytest.mark.parametrize("fault", ["none", "hash", "ca", "grammar", "longer", "shorter"])
async def test_a_checked_source_withholds_the_last_byte_of_a_refused_nar(fault: str, tmp_path: Path) -> None:
    case = _addressed(tmp_path, Method.NAR, _tree, positions=True, refers_to_itself=True)
    nar, ca, claimed = case.nar, case.ca, len(case.nar)
    if fault == "ca":
        ca = _wrong(ca)
    if fault == "grammar":
        nar = _bad_tail(nar)
    nar_hash = bytes(32) if fault == "hash" else hashlib.sha256(nar).digest()
    if fault == "longer":
        claimed -= 8
    if fault == "shorter":
        claimed += 8
        nar += bytes(8)
    info = await _info(nar_hash, claimed, ca, case.path, refers_to_itself=True)
    source = CheckedSource(Pieces(_pieces(nar)), NarCheck(info, positions=True), claimed)
    got: list[bytes] = []
    if fault == "none":
        await _consume(source, got)
        assert b"".join(got) == nar
        assert source.checked is not None
        return
    with pytest.raises(AddError):
        await _consume(source, got)
    assert len(b"".join(got)) < min(len(nar), claimed)


async def test_a_drv_keeps_its_bytes() -> None:
    nar = write_nar(NarRegular(b"Derive([])"))
    wire = _raw(f"{PATH}.drv".encode(), b"", hashlib.sha256(nar).hexdigest().encode(), 0, 0, len(nar), 0, 0, b"")
    info = await ValidPathInfo.from_reader(ReadContext(reader=BytesReader(wire), version=(1 << 8) | 38))
    check = NarCheck(info, positions=True)
    assert check.feed(nar + b"next") == len(nar)
    assert check.finish().drv == b"Derive([])"


_FED_ON: set[int] = set()


class _Threads(NarCheck):
    """A check that records the thread of each `feed`."""

    def feed(self, data: bytes) -> int:
        _FED_ON.add(threading.get_ident())
        return super().feed(data)


@pytest.mark.parametrize("way", ["upload", "drain"])
async def test_the_hash_and_the_parse_run_off_the_loop(way: str, monkeypatch: pytest.MonkeyPatch) -> None:
    nar = write_nar(NarRegular(b"x" * 300_000))
    info = await _info(hashlib.sha256(nar).digest(), len(nar))
    _FED_ON.clear()
    if way == "upload":
        source = CheckedSource(Pieces(_pieces(nar)), _Threads(info, positions=True), len(nar))
        await _consume(source, [])
        assert source.checked is not None
    else:
        monkeypatch.setattr(nar_check, "NarCheck", _Threads)
        await check_source(info, Pieces(_pieces(nar)), positions=True)
    assert _FED_ON
    assert threading.get_ident() not in _FED_ON
