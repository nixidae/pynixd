"""A store whose NARs are in a bucket: the add, the read and the `.drv` read of an engine over `BucketContent`. nixidae/nixidae#1845.

The bucket is a `file://` binary cache, the transport with no server. What it holds after an add is checked as a
cache: the NAR object, the narinfo and its signature.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import functools
import hashlib
import lzma
import os
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

import anyio
import anyio.lowlevel
import anyio.to_thread
import pytest

from nix_daemon_protocol.context import ReadContext
from nix_daemon_protocol.io import BytesReader
from nix_daemon_protocol.protocol import GCAction, Verbosity
from nix_daemon_protocol.signature import Signature
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from pynixd.config import LocalBinaryCacheSpec
from pynixd.nar import NarDirectory, NarRegular, write_nar
from pynixd_store.add import AddError
from pynixd_store.bucket_content import (
    ID_OBJECT,
    BucketContent,
    ForeignBucket,
    Listed,
    NarBucket,
    NoFiles,
    StoredFile,
    epoch_key,
    foreign,
)
from pynixd_store.bucket_id_tables import CatalogId
from pynixd_store.build_log import BuildLogError, log_path
from pynixd_store.collect import GCOptions, GCSettings
from pynixd_store.content import Placed, PutOptions
from pynixd_store.content_address import Method
from pynixd_store.create_store import open_local_store
from pynixd_store.database import DatabaseError, SharedLockLost
from pynixd_store.engine import StoreEngine
from pynixd_store.errors import BucketFault, BucketObjectGone, PynixdError
from pynixd_store.hintfmt import magenta
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.nar_fs import dump_path
from pynixd_store.payload import Nar
from pynixd_store.register import RegistrationError
from pynixd_store.shared_locks import FileSharedLocks
from pynixd_store.signing import SecretKey, sign_path_info
from pynixd_store.source import Pieces
from pynixd_store.store_layout import StoreLayout
from pynixd_store.store_path import StorePath
from pynixd_store.utils import nix32_encode
from tests._conftest.sqlite import sqlite_backend
from tests.unit.test_nix_golden_derivation_invariants import golden

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator
    from pathlib import Path

    from pynixd.store import LocalBinaryCacheStore
    from pynixd_store.bucket_nar_tables import BucketNar
    from pynixd_store.source import Source

ENTERS = 5.0
HELLO = "/nix/store/" + "1" * 32 + "-hello"
TWIN = "/nix/store/" + "2" * 32 + "-twin"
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
async def _lab(tmp_path: Path) -> AsyncIterator[tuple[StoreEngine, LocalBinaryCacheStore]]:
    key = tmp_path / "cache.sec"
    key.write_text(SecretKey.generate("bucket-test").to_string())  # noqa: ASYNC240 -- test setup
    cache = LocalBinaryCacheSpec(path=tmp_path / "cache", secret_key=key).to_store("bucket")
    await cache.start()
    layout = StoreLayout.chroot(tmp_path / "root")
    big_lock = await anyio.to_thread.run_sync(open_local_store, layout, {}, "2.35.0")
    try:
        engine = StoreEngine(
            layout,
            writes=True,
            read_config=_config,
            on_change=lambda _: None,
            name="bucket",
            content=BucketContent(layout, cache, name="bucket"),
        )
        async with await LocalStoreDB.open(layout) as engine.db:
            yield engine, cache
    finally:
        os.close(big_lock)


def _content(engine: StoreEngine) -> BucketContent:
    assert isinstance(engine.content, BucketContent)
    return engine.content


def _nar(contents: bytes) -> bytes:
    return write_nar(NarRegular(contents))


async def _info(path: str, nar: bytes, *, ca: str = "", nar_hash: bytes | None = None) -> ValidPathInfo:
    """The info of *path* as the wire carries it: no deriver, no reference, no signature."""

    def frame(token: bytes | int) -> bytes:
        if isinstance(token, int):
            return token.to_bytes(8, "little")
        return len(token).to_bytes(8, "little") + token + b"\0" * (-len(token) % 8)

    digest = nar_hash if nar_hash is not None else hashlib.sha256(nar).digest()
    tokens: list[bytes | int] = [path.encode(), b"", digest.hex().encode(), 0, 0, len(nar), 0, 0, ca.encode()]
    context = ReadContext(reader=BytesReader(b"".join(map(frame, tokens))), version=(1 << 8) | 38)
    return await ValidPathInfo.from_reader(context)


async def _pieces(data: bytes) -> AsyncIterator[bytes]:
    yield data


async def _add(engine: StoreEngine, info: ValidPathInfo, nar: bytes) -> None:
    await engine.add_to_store(info, Nar(Pieces(_pieces(nar))), repair=False)


async def _read(engine: StoreEngine, path: str) -> bytes:
    return b"".join([piece async for piece in engine.nar_pieces(path)])


async def test_an_added_path_is_valid_and_its_nar_reads_back(tmp_path: Path) -> None:
    nar = _nar(b"hello from the bucket\n")
    async with _lab(tmp_path) as (engine, cache):
        await _add(engine, await _info(HELLO, nar), nar)
        assert await engine.is_valid_path(HELLO)
        assert await _read(engine, HELLO) == nar
        stored = await engine.db.bucket_nar.find(HELLO)
        assert stored is not None
        assert stored.file_hash is not None
        assert stored.url.startswith("nar/")
        assert stored.url.endswith(".nar.xz")
        # The narinfo a client of the cache reads names the same object, and carries the cache's signature.
        narinfo = await cache.get_narinfo(StorePath(path=HELLO))
        assert narinfo is not None
        assert (narinfo.url, narinfo.file_size) == (stored.url, stored.file_size)
        assert narinfo.file_hash.endswith(stored.file_hash)
        registered = await engine.query_path_info(HELLO)
        assert registered is not None
        assert registered.info.sigs == narinfo.valid_path_info.info.sigs
        assert {str(sig).split(":")[0] for sig in registered.info.sigs} == {"bucket-test"}


async def _signers(cache: LocalBinaryCacheStore) -> set[str]:
    narinfo = await cache.get_narinfo(StorePath(path=HELLO))
    assert narinfo is not None
    return {str(sig).split(":")[0] for sig in narinfo.valid_path_info.info.sigs}


async def _other_signature(engine: StoreEngine) -> Signature:
    info = await engine.query_path_info(HELLO)
    assert info is not None
    return Signature(sign_path_info(SecretKey.generate("other"), info))


async def test_added_signatures_reach_the_narinfo(tmp_path: Path) -> None:
    nar = _nar(b"hello from the bucket\n")
    async with _lab(tmp_path) as (engine, cache):
        await _add(engine, await _info(HELLO, nar), nar)
        await engine.add_signatures(HELLO, {await _other_signature(engine)})
        assert await _signers(cache) == {"bucket-test", "other"}


async def test_a_narinfo_that_fails_to_go_changes_nothing_and_goes_at_the_next_signing(tmp_path: Path) -> None:
    """`nix store sign` sends only a signature the path info lacks (`sigs.cc:137`): a row that took it stays stale."""
    nar = _nar(b"hello from the bucket\n")
    async with _lab(tmp_path) as (engine, cache):
        await _add(engine, await _info(HELLO, nar), nar)
        sig = await _other_signature(engine)
        _content(engine).bucket = _Failing(cache, "publish_narinfo")
        with pytest.raises(BucketFault):
            await engine.add_signatures(HELLO, {sig})
        registered = await engine.query_path_info(HELLO)
        assert registered is not None
        assert sig not in registered.info.sigs
        assert await _signers(cache) == {"bucket-test"}
        await engine.add_signatures(HELLO, {sig})
        assert await _signers(cache) == {"bucket-test", "other"}


async def test_signing_an_invalid_path_publishes_nothing(tmp_path: Path) -> None:
    async with _lab(tmp_path) as (engine, cache):
        with pytest.raises(RegistrationError):
            await engine.add_signatures(HELLO, {Signature("other:" + "A" * 88)})
        assert await cache.get_narinfo(StorePath(path=HELLO)) is None


async def test_a_build_log_goes_to_the_bucket_and_not_to_the_disk(tmp_path: Path) -> None:
    drv = "00000000000000000000000000000003-hello.drv"
    async with _lab(tmp_path) as (engine, cache):
        await engine.add_build_log(drv, [b"building\n", b"done\n"])
        assert (cache.path / "log" / drv).read_bytes() == b"building\ndone\n"  # noqa: ASYNC240 -- test check
        await engine.add_build_log(drv, b"again\n")
        assert (cache.path / "log" / drv).read_bytes() == b"again\n"  # noqa: ASYNC240 -- test check
        assert not log_path(engine.layout.log_dir, drv).exists()  # noqa: ASYNC240 -- test check
        with pytest.raises(BuildLogError):
            await engine.add_build_log("not-a-derivation", b"x")


async def test_a_valid_path_reads_nothing_of_the_source(tmp_path: Path) -> None:
    nar = _nar(b"once\n")
    async with _lab(tmp_path) as (engine, _cache):
        info = await _info(HELLO, nar)
        await _add(engine, info, nar)
        await engine.add_to_store(info, Nar(Pieces(_pieces(b"not read"))), repair=False)
        assert await _read(engine, HELLO) == nar


async def test_a_nar_with_a_wrong_hash_leaves_nothing(tmp_path: Path) -> None:
    nar = _nar(b"the claimed bytes\n")
    async with _lab(tmp_path) as (engine, cache):
        info = await _info(HELLO, nar, nar_hash=bytes(32))
        with pytest.raises(AddError, match="hash mismatch"):
            await _add(engine, info, nar)
        assert not await engine.is_valid_path(HELLO)
        assert await engine.db.bucket_nar.find(HELLO) is None
        # The cache writes `nix-cache-info` before its first write; no NAR object and no part of one stays.
        assert sorted(p.name for p in cache.path.rglob("*") if p.is_file()) == ["nix-cache-info"]
        assert await cache.get_narinfo(StorePath(path=HELLO)) is None


async def test_two_paths_with_one_nar_share_one_object(tmp_path: Path) -> None:
    nar = _nar(b"the same bytes\n")
    async with _lab(tmp_path) as (engine, cache):
        await _add(engine, await _info(HELLO, nar), nar)
        await _add(engine, await _info(TWIN, nar), nar)
        hello, twin = await engine.db.bucket_nar.find(HELLO), await engine.db.bucket_nar.find(TWIN)
        assert hello == twin
        assert hello is not None
        assert await engine.db.bucket_nar.sharers(hello.url, HELLO) == 1
        assert len(list((cache.path / "nar").iterdir())) == 1
        assert await _read(engine, TWIN) == nar


async def test_the_second_path_of_an_object_is_still_checked(tmp_path: Path) -> None:
    nar = _nar(b"the same bytes\n")
    async with _lab(tmp_path) as (engine, _cache):
        await _add(engine, await _info(HELLO, nar), nar)
        # The claimed hash names the stored object, and the stream is another NAR.
        with pytest.raises(AddError, match="hash mismatch"):
            await _add(engine, await _info(TWIN, nar), _nar(b"other bytes!!!!\n"))
        assert not await engine.is_valid_path(TWIN)
        assert await engine.db.bucket_nar.find(TWIN) is None


async def test_a_derivation_registers_from_its_bytes_and_reads_back(tmp_path: Path) -> None:
    drv = golden("filled-in-idempotent")
    text = drv.serialize().encode()
    path = str(drv.compute_store_path("filled-in-already"))
    ca = f"text:sha256:{nix32_encode(hashlib.sha256(text).digest())}"
    nar = _nar(text)
    async with _lab(tmp_path) as (engine, _cache):
        await _add(engine, await _info(path, nar, ca=ca), nar)
        outputs = await engine.query_static_derivation_outputs(path)
        assert outputs is not None
        assert {name: str(out) for name, out in outputs.items()} == {"out": drv.outputs[0].path}
        read = await engine.read_derivation(path)
        assert read is not None
        assert read.serialize() == drv.serialize()


async def test_a_directory_is_no_derivation(tmp_path: Path) -> None:
    """The refusal of a store on disk (`read_drv_file`), with the store path: the bucket holds no file to name."""
    nar = write_nar(NarDirectory())
    async with _lab(tmp_path) as (engine, _cache):
        await _add(engine, await _info(HELLO, nar), nar)
        with pytest.raises(PynixdError) as refused:
            await engine.read_derivation(HELLO)
    assert str(refused.value) == f"'{magenta(HELLO)}' is not a regular file"


async def test_contents_good_hashes_the_object_again(tmp_path: Path) -> None:
    nar = _nar(b"kept whole\n")
    async with _lab(tmp_path) as (engine, cache):
        await _add(engine, await _info(HELLO, nar), nar)
        assert await engine.contents_good(HELLO)
        stored = await engine.db.bucket_nar.find(HELLO)
        assert stored is not None
        # Another NAR under the same name: the object no longer holds the path's NAR.
        (cache.path / stored.url).write_bytes(lzma.compress(_nar(b"damaged!!!\n"), format=lzma.FORMAT_XZ))  # noqa: ASYNC240 -- test setup
        assert not await engine.contents_good(HELLO)
        (cache.path / stored.url).unlink()  # noqa: ASYNC240 -- test setup
        assert not await engine.contents_good(HELLO)
        assert not await engine.contents_good(TWIN)


async def test_no_files_of_a_bucket_path(tmp_path: Path) -> None:
    async with _lab(tmp_path) as (engine, _cache):
        with pytest.raises(NoFiles):
            engine.files_of(HELLO)
        assert await engine.read_derivation(HELLO + ".drv") is None


class _Failing:
    """*cache* as a bucket whose step *fail* raises once, such as `put_nar` or `delete_nar`."""

    def __init__(self, cache: LocalBinaryCacheStore, fail: str) -> None:
        self._cache = cache
        self._fail = fail

    def _maybe(self, step: str) -> None:
        if step == self._fail:
            self._fail = ""
            raise BucketFault(f"{step} failed on purpose")

    @property
    def compression(self) -> str:
        return self._cache.compression

    def nar_object(self, info: ValidPathInfo) -> str:
        return self._cache.nar_object(info)

    def sign(self, info: ValidPathInfo) -> ValidPathInfo:
        return self._cache.sign(info)

    async def put_nar(self, url: str, source: Source, *, size: int) -> StoredFile:
        self._maybe("put_nar")
        return await self._cache.put_nar(url, source, size=size)

    async def publish_narinfo(self, info: ValidPathInfo, nar: BucketNar) -> None:
        self._maybe("publish_narinfo")
        await self._cache.publish_narinfo(info, nar)

    def stream_object(self, url: str, compression: str) -> AsyncGenerator[bytes]:
        self._maybe("stream_object")
        return self._cache.stream_object(url, compression)

    async def has_file(self, name: str) -> bool:
        self._maybe("has_file")
        return await self._cache.has_file(name)

    async def read_file(self, name: str) -> str | None:
        self._maybe("read_file")
        return await self._cache.read_file(name)

    async def put_file(self, name: str, text: str) -> None:
        self._maybe("put_file")
        await self._cache.put_file(name, text)

    def listing(self) -> AsyncGenerator[Listed]:
        return self._cache.listing()

    async def put_log(self, drv: str, log: bytes) -> None:
        self._maybe("put_log")
        await self._cache.put_log(drv, log)

    async def delete_file(self, name: str) -> bool:
        if name.startswith("nar/"):
            self._maybe("delete_nar")
        return await self._cache.delete_file(name)


def _objects(cache: LocalBinaryCacheStore) -> list[str]:
    """The NAR objects and narinfos in the cache."""
    return sorted(
        str(p.relative_to(cache.path))
        for p in cache.path.rglob("*")
        if p.is_file() and p.name not in {"nix-cache-info", ID_OBJECT}
    )


async def _say_nothing(_level: Verbosity, _text: str) -> None:
    pass


async def _verify(engine: StoreEngine, *, check_contents: bool) -> tuple[bool, list[str]]:
    lines: list[str] = []

    async def report(_level: Verbosity, text: str) -> None:
        lines.append(text)

    return await engine.verify_store(check_contents=check_contents, report=report), lines


async def _two_paths(engine: StoreEngine) -> BucketNar:
    """HELLO and TWIN, each with an object of its own; the row of HELLO."""
    for path, contents in ((HELLO, b"hello\n"), (TWIN, b"twin\n")):
        nar = _nar(contents)
        await _add(engine, await _info(path, nar), nar)
    stored = await engine.db.bucket_nar.find(HELLO)
    assert stored is not None
    return stored


async def test_verify_finds_a_whole_bucket_whole(tmp_path: Path) -> None:
    async with _lab(tmp_path) as (engine, _cache):
        await _two_paths(engine)
        errors, lines = await _verify(engine, check_contents=True)
        assert not errors
        assert lines == [
            "reading the Nix store...",
            "checking path existence...",
            "checking store hashes...",
            f"checking contents of '{HELLO}'",
            f"checking contents of '{TWIN}'",
        ]


async def test_verify_retires_a_path_whose_object_is_gone(tmp_path: Path) -> None:
    async with _lab(tmp_path) as (engine, cache):
        stored = await _two_paths(engine)
        (cache.path / stored.url).unlink()  # noqa: ASYNC240 -- test setup
        errors, lines = await _verify(engine, check_contents=False)
        assert not errors
        assert f"path '{HELLO}' disappeared, removing from database..." in lines
        assert not await engine.is_valid_path_uncached(HELLO)
        assert await engine.db.bucket_nar.find(HELLO) is None
        # A client of the cache is not sent to the NAR that went.
        assert await cache.get_narinfo(StorePath(path=HELLO)) is None
        assert await engine.is_valid_path_uncached(TWIN)
        assert await cache.get_narinfo(StorePath(path=TWIN)) is not None


async def test_a_bucket_that_cannot_answer_stops_verify_and_keeps_every_path(tmp_path: Path) -> None:
    async with _lab(tmp_path) as (engine, cache):
        await _two_paths(engine)
        _content(engine).bucket = _Failing(cache, "has_file")
        with pytest.raises(BucketFault):
            await _verify(engine, check_contents=False)
        for path in (HELLO, TWIN):
            assert await engine.is_valid_path_uncached(path)
            assert await cache.get_narinfo(StorePath(path=path)) is not None


async def test_verify_finds_a_modified_object(tmp_path: Path) -> None:
    async with _lab(tmp_path) as (engine, cache):
        stored = await _two_paths(engine)
        (cache.path / stored.url).write_bytes(lzma.compress(_nar(b"damaged!!!\n"), format=lzma.FORMAT_XZ))  # noqa: ASYNC240 -- test setup
        errors, lines = await _verify(engine, check_contents=True)
        assert errors
        assert any(line.startswith(f"path '{HELLO}' was modified! expected hash") for line in lines)
        assert await engine.is_valid_path_uncached(HELLO)


async def test_verify_reports_an_object_it_cannot_decode_and_goes_on(tmp_path: Path) -> None:
    async with _lab(tmp_path) as (engine, cache):
        stored = await _two_paths(engine)
        (cache.path / stored.url).write_bytes(b"not xz at all")  # noqa: ASYNC240 -- test setup
        errors, lines = await _verify(engine, check_contents=True)
        assert errors
        assert [line for line in lines if line.startswith("error:")] == [
            f"error: store bucket cannot decode '{stored.url}' of '{magenta(HELLO)}': it is damaged"
        ]
        assert f"checking contents of '{TWIN}'" in lines
        assert await engine.is_valid_path_uncached(HELLO)


async def test_a_lost_object_is_an_answer_and_not_a_fault(tmp_path: Path) -> None:
    async with _lab(tmp_path) as (engine, cache):
        stored = await _two_paths(engine)
        (cache.path / stored.url).unlink()  # noqa: ASYNC240 -- test setup
        with pytest.raises(BucketObjectGone):
            await _content(engine).hash_of(HELLO)


async def test_a_read_notes_the_path_whose_object_is_gone(tmp_path: Path) -> None:
    async with _lab(tmp_path) as (engine, cache):
        stored = await _two_paths(engine)
        await _read(engine, TWIN)
        (cache.path / stored.url).unlink()  # noqa: ASYNC240 -- test setup
        with pytest.raises(BucketObjectGone):
            await _read(engine, HELLO)
        with anyio.fail_after(5):
            assert await _content(engine).lost_nars.take() == {HELLO}


async def test_a_bucket_that_does_not_answer_a_read_loses_nothing(tmp_path: Path) -> None:
    async with _lab(tmp_path) as (engine, cache):
        await _two_paths(engine)
        _content(engine).bucket = _Failing(cache, "stream_object")
        with pytest.raises(BucketFault):
            await _read(engine, HELLO)
        with anyio.move_on_after(0.1) as scope:
            await _content(engine).lost_nars.take()
        assert scope.cancelled_caught


async def test_an_add_puts_back_a_shared_object_the_bucket_lost(tmp_path: Path) -> None:
    """The other path's row says the object is there. Trusted, it made the new path valid with nothing to read."""
    nar = _nar(b"the same bytes\n")
    async with _lab(tmp_path) as (engine, cache):
        await _add(engine, await _info(TWIN, nar), nar)
        stored = await engine.db.bucket_nar.find(TWIN)
        assert stored is not None
        (cache.path / stored.url).unlink()  # noqa: ASYNC240 -- test setup
        await _add(engine, await _info(HELLO, nar), nar)
        assert await _read(engine, HELLO) == nar
        assert await _read(engine, TWIN) == nar


async def test_a_published_path_gets_its_row_though_its_client_leaves(tmp_path: Path) -> None:
    """The readers of the bucket have its narinfo by then, and a collection would take what it refers to."""
    async with _lab(tmp_path) as (engine, _cache):
        content, writers = _content(engine), sqlite_backend(engine.db).writers
        publish = content.publish
        published, go = anyio.Event(), anyio.Event()

        async def then_wait(placed: Placed) -> None:
            await publish(placed)
            published.set()
            await go.wait()

        content.publish = then_wait  # type: ignore[method-assign]
        nar = _nar(b"hello")
        async with anyio.create_task_group() as tg:
            tg.start_soon(_add, engine, await _info(HELLO, nar), nar)
            await published.wait()
            turn = await writers.acquire()
            go.set()
            while not writers.waiting:
                await anyio.sleep(0.01)
            tg.cancel_scope.cancel()
            with anyio.CancelScope(shield=True):
                await anyio.sleep(0.05)
                writers.release(turn)
        assert await engine.is_valid_path_uncached(HELLO)


async def test_an_add_whose_question_fails_leaves_no_row(tmp_path: Path) -> None:
    nar = _nar(b"the same bytes\n")
    async with _lab(tmp_path) as (engine, cache):
        await _add(engine, await _info(TWIN, nar), nar)
        _content(engine).bucket = _Failing(cache, "has_file")
        with pytest.raises(BucketFault, match="on purpose"):
            await _add(engine, await _info(HELLO, nar), nar)
        assert await engine.db.bucket_nar.find(HELLO) is None


async def test_a_shared_object_goes_with_its_last_path(tmp_path: Path) -> None:
    nar = _nar(b"the same bytes\n")
    async with _lab(tmp_path) as (engine, cache):
        await _add(engine, await _info(HELLO, nar), nar)
        await _add(engine, await _info(TWIN, nar), nar)
        stored = await engine.db.bucket_nar.find(HELLO)
        assert stored is not None
        await engine.db.nix.invalidate_path(HELLO)
        assert await engine.delete_store_path(StorePath(path=HELLO).name) == 0
        assert _objects(cache) == sorted([stored.url, f"{'2' * 32}.narinfo"])
        assert await _read(engine, TWIN) == nar
        await engine.db.nix.invalidate_path(TWIN)
        assert await engine.delete_store_path(StorePath(path=TWIN).name) == stored.file_size
        assert _objects(cache) == []
        assert await engine.db.bucket_nar.find(TWIN) is None


async def test_a_collection_deletes_every_dead_path_from_the_bucket(tmp_path: Path) -> None:
    shared, own = _nar(b"the same bytes\n"), _nar(b"its own bytes\n")
    lost = "/nix/store/" + "3" * 32 + "-lost"
    async with _lab(tmp_path) as (engine, cache):
        await _add(engine, await _info(HELLO, shared), shared)
        await _add(engine, await _info(TWIN, shared), shared)
        await _add(engine, await _info(lost, own), own)
        dead = await engine.collect_garbage(GCOptions(GCAction.RETURN_DEAD), settings=GCSettings(), report=_say_nothing)
        assert dead.paths == {HELLO, TWIN, lost}
        sizes = sum(nar.file_size or 0 for nar in {await engine.db.bucket_nar.find(p) for p in (HELLO, lost)} if nar)
        results = await engine.collect_garbage(
            GCOptions(GCAction.DELETE_DEAD), settings=GCSettings(), report=_say_nothing
        )
        assert results.paths == {HELLO, TWIN, lost}
        assert results.bytes_freed == sizes
        assert _objects(cache) == []
        assert await engine.query_all_valid_paths() == set()
        assert await engine.db.bucket_nar.unfinished() == []


@pytest.mark.parametrize("fail", ["put_nar", "publish_narinfo"])
async def test_an_add_that_stops_leaves_nothing_after_the_sweep(tmp_path: Path, fail: str) -> None:
    nar = _nar(b"half way\n")
    async with _lab(tmp_path) as (engine, cache):
        _content(engine).bucket = _Failing(cache, fail)
        with pytest.raises(BucketFault, match="on purpose"):
            await _add(engine, await _info(HELLO, nar), nar)
        assert not await engine.is_valid_path(HELLO)
        # A row is left only when the object may be in the bucket.
        left = await engine.db.bucket_nar.unfinished()
        assert bool(left) == bool(_objects(cache))
        # With no marker of an older pynixd.
        repaired = await engine.check_after_unclean_stop()
        assert repaired == ([HELLO] if left else [], [])
        assert _objects(cache) == []
        assert await engine.db.bucket_nar.find(HELLO) is None
        # The add goes through once the bucket answers.
        await _add(engine, await _info(HELLO, nar), nar)
        assert await _read(engine, HELLO) == nar


async def test_a_delete_that_stops_is_finished_by_the_sweep(tmp_path: Path) -> None:
    nar = _nar(b"half deleted\n")
    async with _lab(tmp_path) as (engine, cache):
        await _add(engine, await _info(HELLO, nar), nar)
        _content(engine).bucket = _Failing(cache, "delete_nar")
        await engine.db.nix.invalidate_path(HELLO)
        with pytest.raises(BucketFault, match="on purpose"):
            await engine.delete_store_path(StorePath(path=HELLO).name)
        stored = await engine.db.bucket_nar.find(HELLO)
        assert stored is not None
        # The narinfo went first: no client is sent to a NAR that goes.
        assert _objects(cache) == [stored.url]
        assert await engine.check_after_unclean_stop(0) == ([HELLO], [])
        assert _objects(cache) == []


async def test_a_sweep_the_bucket_refuses_keeps_the_row_and_the_store_starts(tmp_path: Path) -> None:
    # A refused DELETE in recovery made every start of central fail again: CrashLoopBackOff.
    nar = _nar(b"half deleted\n")
    async with _lab(tmp_path) as (engine, cache):
        await _add(engine, await _info(HELLO, nar), nar)
        _content(engine).bucket = _Failing(cache, "delete_nar")
        await engine.db.nix.invalidate_path(HELLO)
        with pytest.raises(BucketFault, match="on purpose"):
            await engine.delete_store_path(StorePath(path=HELLO).name)
        _content(engine).bucket = _Failing(cache, "delete_nar")
        assert await engine.check_after_unclean_stop(0) == ([], [])
        assert await engine.db.bucket_nar.find(HELLO) is not None
        # The next start, with a bucket that answers, finishes it.
        assert await engine.check_after_unclean_stop(0) == ([HELLO], [])
        assert _objects(cache) == []


@asynccontextmanager
async def _disk(root: Path) -> AsyncIterator[StoreEngine]:
    """A store with files, the oracle of a dump add."""
    layout = StoreLayout.chroot(root)
    big_lock = await anyio.to_thread.run_sync(open_local_store, layout, {}, "2.35.0")
    try:
        engine = StoreEngine(layout, writes=True, read_config=_config, on_change=lambda _: None, name="disk")
        async with await LocalStoreDB.open(layout) as engine.db:
            yield engine
    finally:
        os.close(big_lock)


async def _no_root(_path: str) -> None:
    pass


async def _dump(engine: StoreEngine, method: Method, algo: str, dump: bytes, *, scan: bool = False) -> str:
    """*dump* added, with `hello` as its one reference, or as its candidate with *scan*.

    A fixed-output path, flat or not SHA-256, may have no reference (`content_addressed_path`).
    """
    refers = method is Method.TEXT or (method is Method.NAR and algo == "sha256")
    return await engine.add_to_store_from_dump(
        "dumped",
        method,
        algo,
        frozenset(({HELLO, TWIN} if scan else {HELLO}) if refers else ()),
        Pieces(_pieces(dump)),
        root=_no_root,
        scan=scan,
    )


DUMPS = [
    (Method.FLAT, "sha256", b"a flat file\n"),
    (Method.FLAT, "sha1", b"a flat file, sha1\n"),
    (Method.TEXT, "sha256", f"text that names {HELLO}\n".encode()),
    (Method.NAR, "sha256", _nar(f"a NAR dump that names {HELLO}\n".encode())),
    (Method.NAR, "sha512", _nar(b"a NAR dump, sha512\n")),
]


@pytest.mark.parametrize(("method", "algo", "dump"), DUMPS, ids=[f"{m.name}-{a}" for m, a, _d in DUMPS])
@pytest.mark.parametrize("scan", [False, True])
async def test_a_dump_adds_the_path_and_nar_the_disk_store_adds(
    tmp_path: Path, method: Method, algo: str, dump: bytes, scan: bool
) -> None:
    hello = _nar(b"hello\n")
    async with _disk(tmp_path / "disk") as disk:
        await disk.add_to_store(await _info(HELLO, hello), Nar(Pieces(_pieces(hello))), repair=False)
        want = await _dump(disk, method, algo, dump, scan=scan)
        want_nar = await anyio.to_thread.run_sync(lambda: b"".join(dump_path(disk.files_of(want))))
        want_info = await disk.query_path_info(want)
    async with _lab(tmp_path) as (engine, _cache):
        await _add(engine, await _info(HELLO, hello), hello)
        got = await _dump(engine, method, algo, dump, scan=scan)
        assert got == want
        assert await _read(engine, got) == want_nar
        got_info = await engine.query_path_info(got)
        assert got_info is not None
        assert want_info is not None
        assert (got_info.info.nar_hash, got_info.info.references, got_info.info.ca) == (
            want_info.info.nar_hash,
            want_info.info.references,
            want_info.info.ca,
        )
        # A second add of the same dump finds the path valid and reads the dump only.
        assert await _dump(engine, method, algo, dump, scan=scan) == got


async def _info_with_reference(path: str, nar: bytes, reference: str) -> ValidPathInfo:
    info = await _info(path, nar)
    return ValidPathInfo(path=info.path, info=info.info.model_copy(update={"references": {StorePath(path=reference)}}))


async def test_an_absent_reference_refuses_before_the_bucket_sees_a_byte(tmp_path: Path) -> None:
    nar = _nar(b"refers to nothing valid\n")
    async with _lab(tmp_path) as (engine, cache):
        with pytest.raises(RegistrationError, match="is not valid"):
            await _add(engine, await _info_with_reference(HELLO, nar, TWIN), nar)
        assert _objects(cache) == []
        assert await engine.db.bucket_nar.find(HELLO) is None


async def test_a_repair_puts_the_object_again_and_a_refused_one_keeps_the_path(tmp_path: Path) -> None:
    nar = _nar(b"repaired\n")
    async with _lab(tmp_path) as (engine, cache):
        info = await _info(HELLO, nar)
        await _add(engine, info, nar)
        stored = await engine.db.bucket_nar.find(HELLO)
        assert stored is not None
        (cache.path / stored.url).write_bytes(lzma.compress(_nar(b"damaged!\n"), format=lzma.FORMAT_XZ))  # noqa: ASYNC240 -- test setup
        assert not await engine.contents_good(HELLO)
        # A refused repair: the path stays valid, its row and its reads as they were.
        with pytest.raises(AddError):
            await engine.add_to_store(info, Nar(Pieces(_pieces(_nar(b"wrong!!!\n")))), repair=True)
        assert await engine.is_valid_path(HELLO)
        assert await engine.db.bucket_nar.find(HELLO) == stored
        await engine.add_to_store(info, Nar(Pieces(_pieces(nar))), repair=True)
        assert await engine.contents_good(HELLO)
        assert await _read(engine, HELLO) == nar


class _Cut(_Failing):
    """A bucket whose narinfo put ends in an error, or cancels the task that asks for it."""

    def __init__(self, cache: LocalBinaryCacheStore, how: str, scope: anyio.CancelScope) -> None:
        super().__init__(cache, "publish_narinfo" if how == "fault" else "")
        self._how = how
        self._scope = scope

    async def publish_narinfo(self, info: ValidPathInfo, nar: BucketNar) -> None:
        if self._how == "scope":
            self._scope.cancel()
        elif self._how == "task":
            task = asyncio.current_task()
            assert task is not None
            task.cancel()
        await anyio.lowlevel.checkpoint()
        await super().publish_narinfo(info, nar)
        if self._how == "lost answer":
            self._how = ""
            self._scope.cancel()  # Its client leaves too.
            raise BucketFault("the narinfo is there, and its answer is not")
        self._how = ""


@pytest.mark.parametrize(
    ("how", "repaired"),
    [
        ("fault", False),
        ("lost answer", False),
        ("task", False),
        ("scope", True),
        ("late scope", True),
        ("late task", True),
    ],
)
async def test_a_repair_that_ends_early_leaves_bytes_that_match_the_hash(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, how: str, *, repaired: bool
) -> None:
    """A build that is not reproducible brings other bytes. Their row and their hash change together, or not at all."""
    first, other = _nar(b"first bytes\n"), _nar(b"other bytes\n")
    async with _lab(tmp_path) as (engine, cache):
        await _add(engine, await _info(HELLO, first), first)
        before = await engine.db.bucket_nar.find(HELLO)
        info = await _info(HELLO, other)

        register = engine._register  # noqa: SLF001 -- the last step of the repair

        async def then_cancelled(*args: Any, **kwargs: Any) -> None:
            await register(*args, **kwargs)
            task = asyncio.current_task()
            assert task is not None
            task.cancel()
            await anyio.lowlevel.checkpoint()

        async def repair() -> None:
            with anyio.CancelScope() as scope, contextlib.suppress(BucketFault):
                if how == "late scope":
                    # Every write of the database has its COMMIT behind it when this is called.
                    monkeypatch.setattr(engine, "_on_change", lambda _path: scope.cancel())
                elif how == "late task":
                    monkeypatch.setattr(engine, "_register", then_cancelled)
                _content(engine).bucket = _Cut(cache, how, scope)
                await engine.add_to_store(info, Nar(Pieces(_pieces(other))), repair=True)

        # A task of its own: `Task.cancel()` would stay with the test's.
        await asyncio.wait([asyncio.create_task(repair())])  # noqa: TID251 -- `Task.cancel()` is the subject
        assert await _read(engine, HELLO) == (other if repaired else first)
        assert await engine.contents_good(HELLO)
        assert (await engine.db.bucket_nar.find(HELLO) == before) is not repaired

        narinfo = await cache.get_narinfo(StorePath(path=HELLO))
        now = await engine.db.bucket_nar.find(HELLO)
        assert narinfo is not None
        assert now is not None
        assert narinfo.url == now.url, "the narinfo names an object that no row names"

        # The next one ends well, and no object of the first bytes stays, but the one that `Task.cancel()` left behind.
        monkeypatch.undo()
        _content(engine).bucket = cache
        await engine.add_to_store(info, Nar(Pieces(_pieces(other))), repair=True)
        after = await engine.db.bucket_nar.find(HELLO)
        assert after is not None
        assert await _read(engine, HELLO) == other
        assert await engine.contents_good(HELLO)
        narinfo = await cache.get_narinfo(StorePath(path=HELLO))
        assert narinfo is not None
        assert narinfo.url == after.url
        assert before is not None
        left = [before.url] if how == "late task" else []
        assert [name for name in _objects(cache) if name.startswith("nar/")] == sorted([*left, after.url])


async def test_a_repair_with_the_same_bytes_under_a_new_epoch_serves_at_once(tmp_path: Path) -> None:
    """The object is lost, and the narinfo of its repair fails: the path reads again all the same."""
    nar = _nar(b"the same bytes\n")
    async with _lab(tmp_path) as (engine, cache):
        content = _content(engine)
        content.lease = _Lease(taken=1)
        info = await _info(HELLO, nar)
        await _add(engine, info, nar)
        lost = await engine.db.bucket_nar.find(HELLO)
        assert lost is not None
        await cache.delete_file(lost.url)
        content.lease = _Lease(taken=2)
        content.bucket = _Failing(cache, "publish_narinfo")
        with pytest.raises(BucketFault):
            await engine.add_to_store(info, Nar(Pieces(_pieces(nar))), repair=True)
        assert await _read(engine, HELLO) == nar


async def test_a_repair_of_the_same_object_writes_its_row_at_once(tmp_path: Path) -> None:
    """The object has other compressed bytes from then on, whether the repair ends or not."""
    nar = _nar(b"the same bytes\n")
    async with _lab(tmp_path) as (engine, cache):
        info = await _info(HELLO, nar)
        await _add(engine, info, nar)
        right = await engine.db.bucket_nar.find(HELLO)
        assert right is not None
        await engine.db.bucket_nar.stored(HELLO, dataclasses.replace(right, file_size=1))
        _content(engine).bucket = _Failing(cache, "publish_narinfo")
        with pytest.raises(BucketFault):
            await engine.add_to_store(info, Nar(Pieces(_pieces(nar))), repair=True)
        assert await engine.db.bucket_nar.find(HELLO) == right


async def test_a_repair_under_another_name_keeps_the_object_that_others_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The cache compresses another way now, so the repair puts a new object: the old one is still TWIN's."""
    nar = _nar(b"the same bytes\n")
    async with _lab(tmp_path) as (engine, cache):
        for path in (HELLO, TWIN):
            await _add(engine, await _info(path, nar), nar)
        old = await engine.db.bucket_nar.find(HELLO)
        monkeypatch.setattr(cache, "compression", "none")
        for path in (HELLO, TWIN):
            await engine.add_to_store(await _info(path, nar), Nar(Pieces(_pieces(nar))), repair=True)
            assert await _read(engine, HELLO) == await _read(engine, TWIN) == nar
        new = await engine.db.bucket_nar.find(HELLO)
        assert old is not None
        assert new is not None
        assert new.url != old.url
        assert [name for name in _objects(cache) if name.startswith("nar/")] == [new.url]


async def test_a_delete_that_waited_on_an_add_leaves_the_path_it_made_valid(tmp_path: Path) -> None:
    nar = _nar(b"made valid while the delete waited\n")
    async with _lab(tmp_path) as (engine, cache):
        freed: list[int] = []

        async def delete() -> None:
            freed.append(await engine.delete_store_path(StorePath(path=HELLO).name))

        async with anyio.create_task_group() as tg, _content(engine).locks.hold(HELLO):
            # The collector named the row of an add in flight; its delete waits on the path lock the add holds.
            await engine.db.bucket_nar.intend(HELLO, "nar/unused.nar.xz", "xz")
            tg.start_soon(delete)
            await anyio.wait_all_tasks_blocked()
            await engine.db.bucket_nar.forget(HELLO)
            await engine._put_held(  # noqa: SLF001 -- the add under the lock this test holds
                await _info(HELLO, nar),
                Nar(Pieces(_pieces(nar))),
                repair=False,
                valid=False,
                options=PutOptions(),
                report=None,
            )
        assert freed == [0]
        assert await _read(engine, HELLO) == nar
        assert await cache.get_narinfo(StorePath(path=HELLO)) is not None


@dataclasses.dataclass
class _Lease:
    """A :class:`~pynixd_store.bucket_content.BucketLease` with a fixed epoch and time left."""

    taken: int | None
    left: float = 60.0
    bucket_seconds: float = 5.0

    def remaining(self) -> float:
        return self.left


async def test_paths_of_two_epochs_hold_two_objects(tmp_path: Path) -> None:
    """A stale holder's delete names its own epoch's key, which a later holder's row never names.

    The control is ``test_two_paths_with_one_nar_share_one_object``: within one epoch the object is shared.
    """
    nar = _nar(b"the same bytes\n")
    async with _lab(tmp_path) as (engine, cache):
        content = _content(engine)
        content.lease = _Lease(taken=1)
        await _add(engine, await _info(HELLO, nar), nar)
        content.lease = _Lease(taken=2)
        await _add(engine, await _info(TWIN, nar), nar)
        hello, twin = await engine.db.bucket_nar.find(HELLO), await engine.db.bucket_nar.find(TWIN)
        assert hello is not None
        assert twin is not None
        assert (hello.url.split("/")[-1][:2], twin.url.split("/")[-1][:2]) == ("1-", "2-")
        assert epoch_key(cache.nar_object(await _info(TWIN, nar)), 2) == twin.url
        assert await engine.db.bucket_nar.sharers(twin.url, TWIN) == 0
        assert len(list((cache.path / "nar").iterdir())) == 2
        assert await _read(engine, TWIN) == nar


@pytest.mark.parametrize(("first", "second"), [(1, 2), (None, None)], ids=["two-epochs", "control-no-lease"])
async def test_a_stale_holder_s_delete_leaves_the_new_holder_s_path(
    tmp_path: Path, first: int | None, second: int | None
) -> None:
    """The holder of epoch 1 deletes the object of a path it saw die, after epoch 2 added the same NAR.

    A stale holder writes nothing to the database, but a bucket has no fence: its delete reaches the object. With
    the epoch in the key, that object is not the one epoch 2's row names. The control has no lease: both rows name
    one object, and the delete takes the other path's NAR with it.
    """
    nar = _nar(b"the same bytes\n")
    async with _lab(tmp_path) as (engine, cache):
        content = _content(engine)
        content.lease = None if first is None else _Lease(taken=first)
        await _add(engine, await _info(HELLO, nar), nar)
        content.lease = None if second is None else _Lease(taken=second)
        await _add(engine, await _info(TWIN, nar), nar)
        hello = await engine.db.bucket_nar.find(HELLO)
        assert hello is not None
        await cache.delete_file(hello.url)
        if first is None:
            with pytest.raises(BucketObjectGone):
                await _read(engine, TWIN)
        else:
            assert await _read(engine, TWIN) == nar


async def test_a_delete_with_too_little_lease_left_touches_nothing(tmp_path: Path) -> None:
    nar = _nar(b"its own bytes\n")
    async with _lab(tmp_path) as (engine, cache):
        content = _content(engine)
        content.lease = _Lease(taken=1)
        await _add(engine, await _info(HELLO, nar), nar)
        before = _objects(cache)
        await engine.db.nix.invalidate_path(HELLO)
        content.lease = _Lease(taken=1, left=4.0)
        with pytest.raises(BucketFault, match=r"4\.0s left"):
            await engine.delete_store_path(StorePath(path=HELLO).name)
        assert _objects(cache) == before
        content.lease = _Lease(taken=1, left=6.0)
        assert await engine.delete_store_path(StorePath(path=HELLO).name) > 0
        assert _objects(cache) == []


async def test_a_repair_without_a_lease_puts_no_byte(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Without an epoch in its key, the upload could replace an object that the next holder's rows name."""
    nar = _nar(b"its own bytes\n")
    async with _lab(tmp_path) as (engine, cache):
        info = await _info(HELLO, nar)
        await _add(engine, info, nar)
        content = _content(engine)
        lease = content.lease = _Lease(taken=1)
        check = content._check_references  # noqa: SLF001 -- the last wait before the key

        async def then_lost(info: ValidPathInfo) -> None:
            await check(info)
            lease.taken, lease.left = None, 0.0

        monkeypatch.setattr(content, "_check_references", then_lost)
        before = _objects(cache)
        read: list[bytes] = []

        async def source() -> AsyncIterator[bytes]:
            read.append(nar)
            yield nar

        with pytest.raises(BucketFault, match="holds no lease"):
            await engine.add_to_store(info, Nar(Pieces(source())), repair=True)
        assert (read, _objects(cache)) == ([], before)


async def test_a_narinfo_goes_only_under_the_lock_of_its_path(tmp_path: Path) -> None:
    """A holder that was suspended and lost its locks would replace the narinfo of the next holder."""
    nar = _nar(b"signed\n")
    async with _two_processes(tmp_path, shared=True) as (first, _second):
        await _add(first, await _info(HELLO, nar), nar)
        info = await first.query_path_info(HELLO)
        assert info is not None
        published: list[str] = []

        class Watched(_Failing):
            async def publish_narinfo(self, info: ValidPathInfo, nar: BucketNar) -> None:
                published.append(str(info.path))
                await super().publish_narinfo(info, nar)

        _content(first).bucket = Watched(_content(first).bucket, "")  # type: ignore[arg-type]  # it wraps any bucket
        async with _content(first).hold(HELLO):
            locks = first.db.backend.shared_locks()
            assert locks is not None
            await locks.close()
            with pytest.raises(SharedLockLost):
                await _content(first).publish(Placed(info))
        assert published == []


@asynccontextmanager
async def _two_processes(tmp_path: Path, *, shared: bool) -> AsyncIterator[tuple[StoreEngine, StoreEngine]]:
    """Two engines on one bucket and one database, as the old and the new process of a hand-over.

    With *shared* each takes the database's shared path locks, as :meth:`EngineStore.start` sets them up.
    """
    async with _lab(tmp_path) as (first, cache):
        second = StoreEngine(
            first.layout,
            writes=True,
            read_config=_config,
            on_change=lambda _: None,
            name="bucket",
            content=BucketContent(first.layout, cache, name="bucket"),
        )
        async with await LocalStoreDB.open(first.layout) as second.db:
            if shared:
                for engine in (first, second):
                    locks = engine.db.backend.shared_locks()
                    assert locks is not None
                    _content(engine).share_locks(locks)
            yield first, second


@pytest.mark.parametrize(("shared", "removed"), [(True, []), (False, [HELLO])], ids=["shared", "control"])
async def test_a_second_process_s_add_waits_for_the_first_s_upload(
    tmp_path: Path, *, shared: bool, removed: list[str]
) -> None:
    """nixidae/nixidae#2154: the second add took the first one's ``intended`` row for one that stopped, and removed it.

    Control: with in-process locks only, the second add removes the row while the first still uploads.
    """
    nar = _nar(b"uploaded by one process while the other adds it\n")
    async with _two_processes(tmp_path, shared=shared) as (first, second):
        info = await _info(HELLO, nar)
        uploading, finish = anyio.Event(), anyio.Event()
        errors: list[Exception] = []

        async def stalled() -> AsyncIterator[bytes]:
            yield nar[:8]
            uploading.set()
            await finish.wait()
            yield nar[8:]

        async def add(engine: StoreEngine, source: AsyncIterator[bytes]) -> None:
            try:
                await engine.add_to_store(info, Nar(Pieces(source)), repair=False)
            except Exception as ex:  # noqa: BLE001 -- the control's adds may fail; the test reads what they did
                errors.append(ex)

        seen: list[str] = []
        remove_locked = _content(second).remove_locked

        async def spied(path: str) -> int:
            seen.append(path)
            return await remove_locked(path)

        _content(second).remove_locked = spied  # type: ignore[method-assign]  # the test records the removal
        async with anyio.create_task_group() as tg:
            tg.start_soon(add, first, stalled())
            await uploading.wait()
            tg.start_soon(add, second, _pieces(nar))
            # The second add waits on a lock the other process holds: no event says it reached the wait.
            await anyio.sleep(0.5)
            removed_while_uploading = list(seen)
            finish.set()
        assert removed_while_uploading == removed
        if shared:
            assert errors == []
            assert await second.is_valid_path_uncached(HELLO)
            assert await _read(second, HELLO) == nar


class _Losable(FileSharedLocks):
    """A lost PostgreSQL session, modelled on a file: :meth:`lose` frees the locks at once, :meth:`notice` cancels
    the holders later, as the ping does. Found by review (nixidae/nixidae#2154)."""

    def __init__(self, path: Path) -> None:
        super().__init__(path)
        self.scopes: list[anyio.CancelScope] = []

    @asynccontextmanager
    async def hold(self, key: str) -> AsyncIterator[None]:
        scope = anyio.CancelScope()
        async with super().hold(key):
            self.scopes.append(scope)
            with scope:
                yield
        if scope.cancel_called:
            raise SharedLockLost(key)

    async def lose(self) -> None:
        await self.close()

    def notice(self) -> None:
        for scope in self.scopes:
            scope.cancel()


@asynccontextmanager
async def _losing(tmp_path: Path) -> AsyncIterator[tuple[StoreEngine, StoreEngine, _Losable]]:
    async with _two_processes(tmp_path, shared=False) as (first, second):
        losable = _Losable(tmp_path / "bucket.locks")
        _content(first).share_locks(losable)
        _content(second).share_locks(FileSharedLocks(tmp_path / "bucket.locks"))
        yield first, second, losable


async def test_an_add_that_lost_its_lock_removes_no_row_of_the_next_holder(tmp_path: Path) -> None:
    """The cancelled add's cleanup removed the row the other process's add had written since."""
    nar = _nar(b"uploaded by one process while the other adds it\n")
    async with _losing(tmp_path) as (first, second, losable):
        info = await _info(HELLO, nar)
        first_up, second_up, second_go = anyio.Event(), anyio.Event(), anyio.Event()

        async def stalled(up: anyio.Event, go: anyio.Event) -> AsyncIterator[bytes]:
            yield nar[:8]
            up.set()
            await go.wait()
            yield nar[8:]

        async def first_add() -> None:
            with pytest.raises(SharedLockLost):
                await first.add_to_store(info, Nar(Pieces(stalled(first_up, anyio.Event()))), repair=False)

        async def second_add() -> None:
            await second.add_to_store(info, Nar(Pieces(stalled(second_up, second_go))), repair=False)

        async with anyio.create_task_group() as tg:
            tg.start_soon(first_add)
            await first_up.wait()
            await losable.lose()
            tg.start_soon(second_add)
            await second_up.wait()
            losable.notice()
            # The first add's cleanup runs at its next step: no event says when.
            await anyio.sleep(0.3)
            row = await second.db.bucket_nar.find(HELLO)
            second_go.set()
        assert row is not None
        assert await _read(second, HELLO) == nar


class _LateDelete:
    """A bucket whose object deletes get no answer, and arrive only when the test says so. With *again* a second request
    does the work, and the first one is still on its way."""

    def __init__(self, bucket: NarBucket, *, hangs: bool = False, again: bool = False) -> None:
        self._bucket, self._hangs, self._again = bucket, hangs, again
        self.late: list[str] = []
        self.asked = anyio.Event()

    def __getattr__(self, name: str) -> Any:  # noqa: ANN401 -- every other call goes to the bucket as it is
        return getattr(self._bucket, name)

    async def delete_file(self, name: str) -> bool:
        if name.endswith(".narinfo"):
            return await self._bucket.delete_file(name)
        self.late.append(name)
        self.asked.set()
        if self._hangs:
            await anyio.sleep_forever()
        if self._again:
            return not await self._bucket.delete_file(name)
        raise BucketFault("no answer")

    async def arrive(self) -> None:
        for name in self.late:
            await self._bucket.delete_file(name)


@pytest.mark.parametrize("path", [HELLO, TWIN], ids=["same-path", "other-path"])
@pytest.mark.parametrize("ends", ["error", "cancelled", "lease", "sent-again"])
async def test_a_delete_with_no_answer_removes_no_object_of_a_later_add(tmp_path: Path, path: str, ends: str) -> None:
    """The delete arrived after an add put the object again under its key, and the valid path lost its NAR."""
    nar = _nar(b"deleted, and put again at once\n")
    async with _lab(tmp_path) as (engine, _cache):
        content = _content(engine)
        if ends == "lease":
            content.lease = _Lease(taken=1, bucket_seconds=0.05)
        await _add(engine, await _info(HELLO, nar), nar)
        first = await engine.db.bucket_nar.find(HELLO)
        assert first is not None
        await engine.db.nix.invalidate_path(HELLO)
        bucket = content.bucket
        late = _LateDelete(bucket, hangs=ends in {"cancelled", "lease"}, again=ends == "sent-again")
        content.bucket = late  # type: ignore[assignment]  # a stand-in bucket
        if ends == "cancelled":
            async with anyio.create_task_group() as tg:
                tg.start_soon(engine.delete_store_path, StorePath(path=HELLO).name)
                await late.asked.wait()
                tg.cancel_scope.cancel()
        elif ends == "sent-again":
            await engine.delete_store_path(StorePath(path=HELLO).name)
        else:
            with pytest.raises(BucketFault):
                await engine.delete_store_path(StorePath(path=HELLO).name)
        assert late.late == [first.url]
        content.bucket = bucket

        await _add(engine, await _info(path, nar), nar)
        await late.arrive()

        assert await _read(engine, path) == nar


async def test_a_repair_s_delete_with_no_answer_removes_no_object_of_a_later_add(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A repair under another name deletes the old object, with no answer. Then another path brings the old name back."""
    nar = _nar(b"repaired under another name\n")
    async with _lab(tmp_path) as (engine, cache):
        content = _content(engine)
        info = await _info(HELLO, nar)
        await _add(engine, info, nar)
        bucket, compression = content.bucket, cache.compression
        late = _LateDelete(bucket)
        content.bucket = late  # type: ignore[assignment]  # a stand-in bucket
        monkeypatch.setattr(cache, "compression", "none")
        with pytest.raises(BucketFault):
            await engine.add_to_store(info, Nar(Pieces(_pieces(nar))), repair=True)
        assert len(late.late) == 1
        content.bucket = bucket
        monkeypatch.setattr(cache, "compression", compression)

        await _add(engine, await _info(TWIN, nar), nar)
        await late.arrive()

        assert await _read(engine, HELLO) == await _read(engine, TWIN) == nar


async def test_an_add_that_waited_on_a_delete_with_no_answer_takes_another_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The add chose its key before the delete ended, and waited for the lock of that key."""
    nar = _nar(b"an add in the queue of a delete\n")
    async with _lab(tmp_path) as (engine, _cache):
        content = _content(engine)
        await _add(engine, await _info(HELLO, nar), nar)
        await engine.db.nix.invalidate_path(HELLO)
        bucket = content.bucket
        late = _LateDelete(bucket, hangs=True)
        content.bucket = late  # type: ignore[assignment]  # a stand-in bucket
        scope = anyio.CancelScope()
        queued, hold = anyio.Event(), content.locks.hold

        def spied(key: str) -> contextlib.AbstractAsyncContextManager[None]:
            if late.late == [key]:
                queued.set()
            return hold(key)

        monkeypatch.setattr(content.locks, "hold", spied)

        async def delete() -> None:
            with scope:
                await engine.delete_store_path(StorePath(path=HELLO).name)

        async with anyio.create_task_group() as tg:
            tg.start_soon(delete)
            await late.asked.wait()
            tg.start_soon(_add, engine, await _info(TWIN, nar), nar)
            with anyio.fail_after(ENTERS):
                await queued.wait()
            scope.cancel()
        await late.arrive()

        assert await _read(engine, TWIN) == nar


async def test_paths_share_the_object_that_stands_in_for_a_doubted_one(tmp_path: Path) -> None:
    """A bucket that answers no delete does not cost an object for each path. Once it answers, the doubted object goes."""
    nar = _nar(b"one object for two paths, under another key\n")
    third = "/nix/store/" + "3" * 32 + "-third"
    async with _lab(tmp_path) as (engine, cache):
        content = _content(engine)
        await _add(engine, await _info(HELLO, nar), nar)
        await engine.db.nix.invalidate_path(HELLO)
        bucket = content.bucket
        content.bucket = _LateDelete(bucket)  # type: ignore[assignment]  # a stand-in bucket
        with pytest.raises(BucketFault):
            await engine.delete_store_path(StorePath(path=HELLO).name)
        content.bucket = bucket

        await _add(engine, await _info(TWIN, nar), nar)
        await _add(engine, await _info(third, nar), nar)
        twin, other = await engine.db.bucket_nar.find(TWIN), await engine.db.bucket_nar.find(third)
        assert twin is not None
        assert other is not None
        assert twin.url == other.url
        assert len(list((cache.path / "nar").iterdir())) == 2

        await content.finish(StorePath(path=HELLO).name)
        assert [found.name for found in (cache.path / "nar").iterdir()] == [twin.url.removeprefix("nar/")]
        assert await _read(engine, TWIN) == nar


async def test_a_delete_with_an_answer_keeps_the_plain_key(tmp_path: Path) -> None:
    nar = _nar(b"deleted whole, then added again\n")
    async with _lab(tmp_path) as (engine, cache):
        info = await _info(HELLO, nar)
        for _ in range(2):
            await _add(engine, info, nar)
            row = await engine.db.bucket_nar.find(HELLO)
            assert row is not None
            assert row.url == cache.nar_object(info)
            await engine.db.nix.invalidate_path(HELLO)
            await engine.delete_store_path(StorePath(path=HELLO).name)


class _StallsAfter:
    """A bucket that stops after a narinfo delete until *go*: the lock goes before the next request starts."""

    def __init__(self, bucket: NarBucket, at: anyio.Event, go: anyio.Event) -> None:
        self._bucket, self._at, self._go = bucket, at, go

    def __getattr__(self, name: str) -> Any:  # noqa: ANN401 -- every other call goes to the bucket as it is
        return getattr(self._bucket, name)

    async def delete_file(self, name: str) -> bool:
        answered = await self._bucket.delete_file(name)
        if name.endswith(".narinfo") and not self._at.is_set():
            self._at.set()
            await self._go.wait()
        return answered


@pytest.mark.parametrize("lost", [True, False], ids=["lost", "control"])
async def test_a_delete_that_lost_its_lock_removes_no_object_of_a_valid_path(tmp_path: Path, *, lost: bool) -> None:
    """The delete went on after its lock went, and removed the object and the row of the other process's add.

    Control: with the lock kept, the add waits for the delete.
    """
    nar = _nar(b"deleted by one process while the other adds it\n")
    async with _losing(tmp_path) as (first, second, losable):
        info = await _info(HELLO, nar)
        await _add(first, info, nar)
        await first.db.nix.invalidate_path(HELLO)
        at, go = anyio.Event(), anyio.Event()
        content = _content(first)
        content.bucket = _StallsAfter(content.bucket, at, go)  # type: ignore[assignment]  # a stand-in bucket

        async def delete() -> None:
            # A lost PostgreSQL session grants the next hold on a new connection, and `holds` refuses the delete
            # (SharedLockLost); the closed file of this model refuses the hold itself (DatabaseError).
            try:
                await first.delete_store_path(StorePath(path=HELLO).name)
            except DatabaseError:
                assert lost

        async with anyio.create_task_group() as tg:
            tg.start_soon(delete)
            await at.wait()
            if lost:
                await losable.lose()
                with anyio.fail_after(ENTERS):
                    await _add(second, info, nar)
            else:
                tg.start_soon(_add, second, info, nar)
            go.set()
        await _add(second, info, nar)
        assert await second.is_valid_path_uncached(HELLO)
        assert await _read(second, HELLO) == nar


@pytest.mark.parametrize(
    ("catalog", "held", "refused"),
    [
        (None, None, False),
        (None, "b", False),
        (CatalogId("a", written=False), None, False),
        (CatalogId("a", written=False), "a", False),
        (CatalogId("a", written=False), "b", True),
        (CatalogId("a", written=True), "a", False),
        (CatalogId("a", written=True), None, True),
        (CatalogId("a", written=True), "b", True),
    ],
)
def test_a_catalog_refuses_only_a_bucket_another_catalog_wrote(
    catalog: CatalogId | None, held: str | None, *, refused: bool
) -> None:
    """nixidae/nixidae#1923: no id adopts, an id that only the catalog holds refuses another id alone."""
    assert foreign(catalog, held) is refused


async def _held(cache: LocalBinaryCacheStore) -> str | None:
    text = await cache.read_file(ID_OBJECT)
    return None if text is None else text.strip()


async def test_a_new_store_writes_its_id_into_the_bucket_and_starts_again(tmp_path: Path) -> None:
    async with _lab(tmp_path) as (engine, cache):
        await _content(engine).claim(writable=True)
        catalog = await engine.db.bucket_id.find()
        assert catalog is not None
        assert catalog.written
        assert await _held(cache) == catalog.bucket_id
        await _content(engine).claim(writable=True)
        assert await engine.db.bucket_id.find() == catalog


async def _wipe(cache: LocalBinaryCacheStore) -> None:
    """The bucket deleted and made again under its name: empty, but for what a cache needs to open."""
    for found in [found async for found in cache.listing()]:
        if found.name != "nix-cache-info":
            await cache.delete_file(found.name)


@pytest.mark.parametrize("recreated", [True, False], ids=["recreated", "control"])
async def test_a_catalog_refuses_its_re_created_bucket(tmp_path: Path, *, recreated: bool) -> None:
    """The live case of nixidae/nixidae#1923: the bucket went and came back empty, and the catalog kept its rows."""
    async with _lab(tmp_path) as (engine, cache):
        await _content(engine).claim(writable=True)
        nar = _nar(b"hello")
        await _add(engine, await _info(HELLO, nar), nar)
        if recreated:
            await _wipe(cache)
            # The NAR object and the narinfo.
            with pytest.raises(ForeignBucket, match=f"names 2 objects .* {ID_OBJECT} object is missing"):
                await _content(engine).claim(writable=True)
            assert await _held(cache) is None
        else:
            await _content(engine).claim(writable=True)
            assert await _read(engine, HELLO) == nar


async def test_a_catalog_refuses_a_bucket_with_another_id(tmp_path: Path) -> None:
    async with _lab(tmp_path) as (engine, cache):
        await _content(engine).claim(writable=True)
        await cache.put_file(ID_OBJECT, "another\n")
        with pytest.raises(ForeignBucket, match=f"{ID_OBJECT} object holds another"):
            await _content(engine).claim(writable=True)
        with pytest.raises(ForeignBucket):
            await _content(engine).claim(writable=False)


async def test_a_catalog_from_before_the_id_adopts_its_bucket(tmp_path: Path) -> None:
    """Every store from before schema step 21 has rows and no id: it takes the bucket it names."""
    async with _lab(tmp_path) as (engine, cache):
        nar = _nar(b"hello")
        await _add(engine, await _info(HELLO, nar), nar)
        assert await engine.db.bucket_id.find() is None
        await _content(engine).claim(writable=True)
        catalog = await engine.db.bucket_id.find()
        assert catalog is not None
        assert catalog.written
        assert await _held(cache) == catalog.bucket_id


async def test_an_empty_catalog_takes_the_id_the_bucket_holds(tmp_path: Path) -> None:
    async with _lab(tmp_path) as (engine, cache):
        await cache.put_file(ID_OBJECT, "theirs\n")
        await _content(engine).claim(writable=True)
        assert await engine.db.bucket_id.find() == CatalogId("theirs", written=True)


async def test_a_store_that_only_reads_writes_no_id(tmp_path: Path) -> None:
    async with _lab(tmp_path) as (engine, cache):
        await _content(engine).claim(writable=False)
        assert await engine.db.bucket_id.find() is None
        assert await _held(cache) is None


@pytest.mark.parametrize("fail", ["put_file", "written"])
async def test_a_claim_that_stops_part_way_completes_at_the_next_start(tmp_path: Path, fail: str) -> None:
    """The row is there and the object is not, or the object is there and the row is not marked: no refusal."""
    async with _lab(tmp_path) as (engine, cache):
        content = _content(engine)
        if fail == "put_file":
            content.bucket = _Failing(cache, "put_file")
            with pytest.raises(BucketFault, match="put_file failed on purpose"):
                await content.claim(writable=True)
            assert await _held(cache) is None
        else:
            intended = await engine.db.bucket_id.intend("mine")
            await cache.put_file(ID_OBJECT, f"{intended.bucket_id}\n")
        catalog = await engine.db.bucket_id.find()
        assert catalog is not None
        assert not catalog.written
        content.bucket = cache
        await content.claim(writable=True)
        assert await engine.db.bucket_id.find() == CatalogId(catalog.bucket_id, written=True)
        assert await _held(cache) == catalog.bucket_id


async def test_a_bucket_that_cannot_answer_the_claim_is_no_foreign_bucket(tmp_path: Path) -> None:
    async with _lab(tmp_path) as (engine, cache):
        await _content(engine).claim(writable=True)
        _content(engine).bucket = _Failing(cache, "read_file")
        with pytest.raises(BucketFault, match="read_file failed on purpose"):
            await _content(engine).claim(writable=True)


class _ReadsThenWaits:
    """A bucket whose first read of the id answers, then waits for *go*: the other process claims meanwhile."""

    def __init__(self, bucket: NarBucket, at: anyio.Event, go: anyio.Event) -> None:
        self._bucket, self._at, self._go = bucket, at, go

    def __getattr__(self, name: str) -> Any:  # noqa: ANN401 -- every other call goes to the bucket as it is
        return getattr(self._bucket, name)

    async def read_file(self, name: str) -> str | None:
        text = await self._bucket.read_file(name)
        if not self._at.is_set():
            self._at.set()
            await self._go.wait()
        return text


async def test_two_processes_that_claim_at_once_keep_one_id(tmp_path: Path) -> None:
    """A hand-over: the second reads no id, the first claims whole, then the second proposes its own and keeps the first's."""
    async with _two_processes(tmp_path, shared=False) as (first, second):
        cache = _content(first).bucket
        at, go = anyio.Event(), anyio.Event()
        _content(second).bucket = _ReadsThenWaits(cache, at, go)  # type: ignore[assignment]  # a stand-in bucket
        async with anyio.create_task_group() as tg:
            tg.start_soon(functools.partial(_content(second).claim, writable=True))
            await at.wait()
            await _content(first).claim(writable=True)
            go.set()
        catalog = await first.db.bucket_id.find()
        assert catalog is not None
        assert catalog.written
        assert await second.db.bucket_id.find() == catalog
        assert (await cache.read_file(ID_OBJECT) or "").strip() == catalog.bucket_id
