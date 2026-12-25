"""The blobs of the REAPI server are paths of the store: Nix gives them the same path and row, and the collector takes them."""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

import anyio
import anyio.to_thread
import pytest

from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.protocol import GCAction, Verbosity
from pynixd import Server
from pynixd.reapi.blobs import BLOB_NAME, EMPTY, BlobError, Blobs, Digest, MissingBlobError
from pynixd.reapi.hold import Hold
from pynixd.store import Store, local_store_for
from pynixd.store.served import ServedLocalStore
from pynixd_store.collect import GCOptions
from tests._conftest.import_lab import REFS, real, rows, run
from tests.conftest import NIX_BIN, make_test_spec

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterable
    from pathlib import Path

    from pynixd_store.add import PlacedFile

ROW = "select path, hash, narSize, sigs, ca from ValidPaths order by path"
DATA = [b"x", b"1234567", b"12345678", b"a\0b" * 100_000]


@asynccontextmanager
async def _blobs(
    root: Path, linger: float = 3600.0, *, nix_opens: bool = False
) -> AsyncIterator[tuple[ServedLocalStore, Blobs, Hold]]:
    """*nix_opens*: Nix's own client opens the store later, so it keeps `db.sqlite` in the PostgreSQL lane."""
    root.mkdir(exist_ok=True)
    database: dict[str, Any] = {"postgres": None} if nix_opens else {}  # a spec field, typed by the spec
    spec = make_test_spec(store_id="local", store_path=root, no_probe=True, managed=True, **database)
    store = local_store_for(spec)
    stores: dict[StoreId, Store] = {StoreId("local"): store}
    async with Server(stores=stores, ssh_port=None, http_port=None):
        hold = Hold(store.engine.temp_roots, linger)
        blobs = Blobs(store, hold)
        await anyio.to_thread.run_sync(blobs.open)
        try:
            yield store, blobs, hold
        finally:
            with anyio.CancelScope(shield=True):
                await hold.close()
                await anyio.to_thread.run_sync(blobs.close)


async def _put(blobs: Blobs, *data: bytes) -> list[Digest]:
    digests = [Digest.of(piece) for piece in data]
    await blobs.add([blobs.stage(digest, piece) for digest, piece in zip(digests, data, strict=True)])
    return digests


async def _quiet(_level: Verbosity, _line: str) -> None:
    """Every line the collector prints."""


async def _collect(store: ServedLocalStore) -> None:
    await store.engine.collect_garbage(
        GCOptions(GCAction.DELETE_DEAD), settings=await store.engine.gc_settings({}), report=_quiet
    )


async def test_a_blob_is_the_path_nix_gives_the_file(tmp_path: Path) -> None:
    nix_root, root = tmp_path / "nix", tmp_path / "store"
    for data in DATA:
        file = tmp_path / "file"
        file.write_bytes(data)  # noqa: ASYNC240 -- test setup
        await run(str(NIX_BIN), "store", "add-file", "--store", str(nix_root), "--name", BLOB_NAME, str(file))
    async with _blobs(root) as (_, blobs, _):
        digests = await _put(blobs, *DATA)
        assert await blobs.missing([*digests, EMPTY]) == []
        assert [blobs.read(digest) for digest in digests] == DATA
        # A second time writes nothing.
        await _put(blobs, *DATA)
        file_digest, staged = blobs.stage_file(tmp_path / "file")
        await blobs.add([staged])
        assert file_digest == digests[-1]
    ours = rows(root, ROW)
    assert ours == rows(nix_root, ROW)
    assert [(real(root, path).stat().st_mode & 0o777, real(root, path).stat().st_mtime) for path, *_ in ours] == [
        (0o444, 1)
    ] * len(DATA)
    assert not list((root / "nix" / "store").glob("*.lock"))
    assert not list((root / "nix" / "store").glob("tmp-*"))


async def test_data_that_is_not_its_digest_is_refused(tmp_path: Path) -> None:
    async with _blobs(tmp_path / "store") as (_, blobs, _):
        for digest in (Digest.of(b"other"), Digest(Digest.of(b"data").sha256, 5)):
            with pytest.raises(BlobError):
                blobs.stage(digest, b"data")
            assert await blobs.missing([digest]) == [digest]


async def test_a_file_the_store_does_not_know_is_missing(tmp_path: Path) -> None:
    """A crashed import leaves a file with no row: the next upload replaces it."""
    async with _blobs(tmp_path / "store") as (_, blobs, _):
        digest = Digest.of(b"data")
        blobs._real(digest).write_bytes(b"junk")
        assert await blobs.missing([digest]) == [digest]
        await _put(blobs, b"data")
        assert blobs.read(digest) == b"data"


async def test_the_collector_takes_a_blob_once_no_client_is_there(tmp_path: Path) -> None:
    async with _blobs(tmp_path / "store", linger=0.0) as (store, blobs, hold), anyio.create_task_group() as tg:
        hold.connected()
        tg.start_soon(hold.run)
        (digest,) = await _put(blobs, b"data")
        await _collect(store)
        assert await blobs.missing([digest]) == []

        held = hold._roots
        hold.disconnected()
        await anyio.wait_all_tasks_blocked()
        with anyio.fail_after(10):
            while hold._roots is held:  # noqa: ASYNC110 -- the writer thread closes the file, and nothing tells of it
                await anyio.sleep(0.01)
        await held.close()
        await _collect(store)
        assert await blobs.missing([digest]) == [digest]
        with pytest.raises(MissingBlobError):
            blobs.read(digest)
        tg.cancel_scope.cancel()


async def test_a_result_keeps_its_blobs(tmp_path: Path) -> None:
    """A root on the result holds each blob, and a result whose blobs could go is never there."""
    root, key = tmp_path / "store", tmp_path / "key"
    key.write_text(await run(str(NIX_BIN), "key", "generate-secret", "--key-name", "test-1"))  # noqa: ASYNC240 -- test setup
    async with _blobs(root, nix_opens=True) as (store, blobs, _):
        action = Digest.of(b"action")
        assert await blobs.result(action) is None
        output = blobs.stage(Digest.of(b"object"), b"object")
        await blobs.add([output], blobs.stage_result(action, b"result", [output.digest.hex()], [str(key)]))
        # The first result stays, and leaves no file behind.
        await blobs.add([], blobs.stage_result(action, b"other", [], []))
        await _collect(store)
        assert await blobs.result(action) == b"result"
        assert await blobs.result(Digest.of(b"another")) is None
        result, blob = blobs.result_path(action), blobs._path(output.digest.hex())
    assert rows(root, REFS) == [(result, blob)]
    # Another store takes the result by its signature, and its blob along. The address of the blob needs none.
    public = await run(str(NIX_BIN), "key", "convert-secret-to-public", stdin=key.read_bytes())  # noqa: ASYNC240 -- test setup
    other = tmp_path / "other"
    copy = [str(NIX_BIN), "copy", "--from", str(root), "--to", str(other), "--option", "require-sigs", "true"]
    refused = await anyio.run_process([*copy, "--option", "trusted-public-keys", "", result], check=False)
    assert refused.returncode != 0
    assert b"lacks a signature by a trusted key" in refused.stderr
    await run(*copy, "--option", "trusted-public-keys", public, result)
    async with _blobs(other) as (_, blobs, _):
        assert await blobs.result(action) == b"result"
        assert blobs.read(Digest.of(b"object")) == b"object"
    async with _blobs(root) as (store, blobs, _):
        # A root on the result alone.
        assert await blobs.result(action) == b"result"
        await _collect(store)
        assert blobs.read(Digest.of(b"object")) == b"object"


async def test_adds_that_wait_share_a_registration(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async with _blobs(tmp_path / "store") as (store, blobs, _):
        add_placed = store.engine.add_placed
        batches: list[int] = []
        started, go = anyio.Event(), anyio.Event()

        async def counted(files: Iterable[PlacedFile]) -> None:
            batch = list(files)
            batches.append(len(batch))
            if len(batches) == 1:
                started.set()
                await go.wait()
            await add_placed(batch)

        monkeypatch.setattr(store.engine, "add_placed", counted)
        data = [str(i).encode() for i in range(10)]
        async with anyio.create_task_group() as tg:
            with anyio.CancelScope() as first:
                async with anyio.create_task_group() as leader:
                    leader.start_soon(_put, blobs, data[0])
                    await started.wait()
                    for piece in data[1:]:
                        tg.start_soon(_put, blobs, piece)
                    await anyio.wait_all_tasks_blocked()
                    # The one in front leaves: its files and those of the others are all taken.
                    first.cancel()
                    go.set()
        assert batches == [1, 9]
        assert await blobs.missing([Digest.of(piece) for piece in data]) == []


async def test_a_failed_registration_fails_each_that_shared_it(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async with _blobs(tmp_path / "store") as (store, blobs, _):

        async def refused(files: Iterable[PlacedFile]) -> None:
            raise OSError("no space")

        with monkeypatch.context() as patch:
            patch.setattr(store.engine, "add_placed", refused)
            with pytest.raises(BlobError, match="no space"):
                await _put(blobs, b"data")
        assert await blobs.missing([Digest.of(b"data")]) == [Digest.of(b"data")]
        await _put(blobs, b"data")
        assert blobs.read(Digest.of(b"data")) == b"data"


async def test_a_hold_lives_while_one_of_two_clients_does(tmp_path: Path) -> None:
    async with _blobs(tmp_path / "store", linger=0.0) as (store, blobs, hold), anyio.create_task_group() as tg:
        tg.start_soon(hold.run)
        hold.connected()
        hold.connected()
        (digest,) = await _put(blobs, b"data")
        hold.disconnected()
        await anyio.wait_all_tasks_blocked()
        await _collect(store)
        assert await blobs.missing([digest]) == []
        tg.cancel_scope.cancel()
