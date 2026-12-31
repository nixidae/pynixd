"""QueryDeltaMissing (op 116) and AddDeltaFiles (op 117): a pynixd pushes a path as its manifest, and only the files
the receiver lacks cross.

``docs/design/delta-transfer.md``, nixidae/nixidae#1976. The receiver names the ops only to an administrator and only
when its store optimises, so Nix and every other store keep the NAR route.
"""

from __future__ import annotations

import logging
import os
from typing import TYPE_CHECKING

import pytest

from pynixd import delta
from pynixd.daemon_extensions import DELTA_ZSTD_FEATURE
from pynixd.delta import DeltaError, read_positions
from pynixd.exceptions import BackendError
from pynixd.proxy import DaemonProxy
from pynixd.serde import (
    AddDeltaFilesRequest,
    AddDeltaFilesResponse,
    DeltaCodec,
    QueryDeltaMissingRequest,
    QueryDeltaMissingResponse,
)
from pynixd.serde.context import ReadContext
from pynixd.store.daemon_writes import DaemonWrites
from pynixd.wire import FRAME_PIECE, FramedReader, send_framed
from pynixd_store.manifest import Kind, Outgoing, Scanned, encode, files_at, read_files
from pynixd_store.source import Pieces, on_a_thread
from pynixd_store.utils import nix32_encode
from tests._conftest.nix_config import for_test_store
from tests._conftest.reference_daemon import nix_daemon
from tests.conftest import NIX_BIN, make_test_spec, run_subproc
from tests.functional._delta import CHANGED, NEW, SAME, SCRIPT, add, client, copy, nar, pynixd, renamed, version

if TYPE_CHECKING:
    from collections.abc import Generator
    from pathlib import Path

    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd.connection import Connection
    from pynixd.store.engine_store import EngineStore
    from pynixd_store.store_path import StorePath


async def _sent(sender: EngineStore, path: str) -> tuple[ValidPathInfo, Outgoing]:
    info = await sender.engine.query_path_info(path)
    if info is None:
        raise AssertionError(f"the sender lacks {path}")
    return info, await sender.engine.outgoing(path)


async def _framed(conn: Connection, pieces: Generator[bytes]) -> None:
    async with Pieces(on_a_thread(pieces)) as body:
        await send_framed(body.read, conn.w)
    await conn.w.drain()


async def _query_missing(conn: Connection, info: ValidPathInfo, outgoing: Outgoing) -> list[int] | None:
    """The first op by hand, so a test can act between the two: the positions the receiver lacks, ``None`` when it
    holds the path."""
    await conn.send_request(QueryDeltaMissingRequest(info=info, codec=DeltaCodec.NONE))
    await _framed(conn, encode(outgoing.manifest))
    answer = await conn.read_reply(QueryDeltaMissingResponse, ReadContext.from_conn(conn))
    return None if answer.valid else await read_positions(FramedReader(conn.r))


async def _add_files(conn: Connection, info: ValidPathInfo, outgoing: Outgoing, positions: list[int]) -> None:
    await conn.send_request(AddDeltaFilesRequest(path=info.path, dont_check_sigs=True, codec=DeltaCodec.NONE))
    await _framed(conn, read_files(files_at(outgoing.scanned, positions)))
    await conn.read_reply(AddDeltaFilesResponse, ReadContext.from_conn(conn))


def _entry(outgoing: Outgoing, name: bytes) -> str:
    """The ``.links`` name of the file at *name* in *outgoing*."""
    return nix32_encode(next(item.digest for item in outgoing.manifest.items if item.path == name))


def _stages(store: EngineStore) -> list[Path]:
    """The temporary directories in the store: where an open delta keeps its tree."""
    return sorted(store.engine.layout.real_store_dir.glob("tmp-*"))


async def test_only_the_files_the_receiver_lacks_cross(tmp_path: Path) -> None:
    first = await add(tmp_path / "a", version(tmp_path, 1))
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (sender, sending),
        pynixd(tmp_path, "b", optimise=True) as (receiver, socket),
        client(socket, tmp_path / "b") as peer,
    ):
        await copy(tmp_path, sending, socket, first)
        assert peer.takes_deltas
        info, outgoing = await _sent(sender, second)
        info.info.ultimate = True
        crossed = await DaemonWrites(peer).push_delta(info, outgoing, dont_check_sigs=True)
        assert crossed.files == len(CHANGED[1]) + len(NEW)
        there = await receiver.engine.query_path_info(second)
        assert there is not None
        assert not there.info.ultimate, "the receiver did not build it"
        assert not _stages(receiver)
    assert nar(tmp_path / "b", second) == nar(tmp_path / "a", second)


async def test_a_receiver_with_no_links_takes_every_file(tmp_path: Path) -> None:
    """The negative control: nothing in ``.links`` means every distinct file crosses, once."""
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (sender, _socket),
        pynixd(tmp_path, "b", optimise=True) as (receiver, socket),
        client(socket, tmp_path / "b") as peer,
    ):
        info, outgoing = await _sent(sender, second)
        crossed = await DaemonWrites(peer).push_delta(info, outgoing, dont_check_sigs=True)
        assert crossed.files == sum(outgoing.manifest.digests().values())
        assert crossed.files == len(SAME) + len(CHANGED[1]) + len(NEW) + len(SCRIPT)
        assert await receiver.engine.is_valid_path_uncached(second)
    assert nar(tmp_path / "b", second) == nar(tmp_path / "a", second)


async def test_a_receiver_that_names_zstd_takes_the_files_compressed(tmp_path: Path) -> None:
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (sender, _socket),
        pynixd(tmp_path, "b", optimise=True) as (receiver, socket),
        client(socket, tmp_path / "b") as peer,
    ):
        assert peer.delta_codec == DeltaCodec.ZSTD
        info, outgoing = await _sent(sender, second)
        crossed = await DaemonWrites(peer).push_delta(info, outgoing, dont_check_sigs=True)
        assert crossed.files == len(SAME) + len(CHANGED[1]) + len(NEW) + len(SCRIPT)
        assert crossed.wire < crossed.files // 4
        assert await receiver.engine.is_valid_path_uncached(second)
    assert nar(tmp_path / "b", second) == nar(tmp_path / "a", second)


async def test_a_receiver_that_names_no_codec_takes_the_files_plain(tmp_path: Path) -> None:
    """An older pynixd refuses a codec it does not know, so it gets none."""
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (sender, _socket),
        pynixd(tmp_path, "b", optimise=True) as (receiver, socket),
        client(socket, tmp_path / "b") as peer,
    ):
        peer._features.discard(DELTA_ZSTD_FEATURE)  # noqa: SLF001 -- what an older pynixd names
        assert peer.delta_codec == DeltaCodec.NONE
        info, outgoing = await _sent(sender, second)
        crossed = await DaemonWrites(peer).push_delta(info, outgoing, dont_check_sigs=True)
        assert crossed.wire > crossed.files
        assert await receiver.engine.is_valid_path_uncached(second)
    assert nar(tmp_path / "b", second) == nar(tmp_path / "a", second)


async def test_a_path_the_receiver_holds_is_answered_valid(tmp_path: Path) -> None:
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (sender, sending),
        pynixd(tmp_path, "b", optimise=True) as (receiver, socket),
        client(socket, tmp_path / "b") as peer,
    ):
        await copy(tmp_path, sending, socket, second)
        info, outgoing = await _sent(sender, second)
        async with peer.transfer_conn() as conn:
            conn.holds_roots = True
            assert await _query_missing(conn, info, outgoing) is None
            assert not _stages(receiver)
        assert (await DaemonWrites(peer).push_delta(info, outgoing, dont_check_sigs=True)).files == 0


async def test_the_hits_stay_pinned_while_the_receiver_waits_for_the_files(tmp_path: Path) -> None:
    """Between the two ops a collection runs on the receiver, with the only path that held the hits deleted. The
    stage's links keep their contents, so the receiver still lacks only what it answered, and the add succeeds."""
    first = await add(tmp_path / "a", version(tmp_path, 1))
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (sender, sending),
        pynixd(tmp_path, "b", optimise=True) as (receiver, socket),
        client(socket, tmp_path / "b") as peer,
    ):
        store = f"unix://{socket}?root={tmp_path / 'b'}"
        await copy(tmp_path, sending, socket, first)
        info, outgoing = await _sent(sender, second)
        _, old = await _sent(sender, first)
        links_dir = receiver.engine.layout.links_dir
        same = links_dir / _entry(outgoing, b"same")
        old_changed = links_dir / _entry(old, b"changed")
        async with peer.transfer_conn() as conn:
            conn.holds_roots = True
            missing = await _query_missing(conn, info, outgoing)
            assert missing is not None
            await run_subproc([NIX_BIN, "store", "delete", "--store", store, first])
            await run_subproc([NIX_BIN, "store", "gc", "--store", store])
            assert not await receiver.engine.is_valid_path_uncached(first)
            # The control: the collection freed what only the deleted path held. The stage alone holds `same`.
            assert not old_changed.exists()
            assert same.stat().st_nlink == 1 + 2
            await _add_files(conn, info, outgoing, missing)
        assert sum(outgoing.scanned[position].item.size for position in missing) == len(CHANGED[1]) + len(NEW)
        assert await receiver.engine.is_valid_path_uncached(second)
    assert nar(tmp_path / "b", second) == nar(tmp_path / "a", second)


async def test_a_stage_the_session_never_used_is_removed_when_it_ends(tmp_path: Path) -> None:
    first = await add(tmp_path / "a", version(tmp_path, 1))
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (sender, sending),
        pynixd(tmp_path, "b", optimise=True) as (receiver, socket),
        client(socket, tmp_path / "b") as peer,
    ):
        await copy(tmp_path, sending, socket, first)
        info, outgoing = await _sent(sender, second)
        async with peer.transfer_conn() as conn:
            conn.holds_roots = True
            assert await _query_missing(conn, info, outgoing)
            assert _stages(receiver)
    # The server is down, so every session has ended and cleaned up.
    assert not _stages(receiver)


async def test_files_with_no_open_delta_are_refused(tmp_path: Path) -> None:
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (sender, _sending),
        pynixd(tmp_path, "b", optimise=True) as (receiver, socket),
        client(socket, tmp_path / "b") as peer,
        peer.transfer_conn() as conn,
    ):
        info, outgoing = await _sent(sender, second)
        positions = [i for i, entry in enumerate(outgoing.scanned) if entry.item.kind is Kind.REGULAR]
        with pytest.raises(BackendError, match=r"no delta of '.+' is open"):
            await _add_files(conn, info, outgoing, positions)
        assert not await receiver.engine.is_valid_path_uncached(second)


async def test_content_that_does_not_match_its_digest_is_refused(tmp_path: Path) -> None:
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (sender, _socket),
        pynixd(tmp_path, "b", optimise=True) as (receiver, socket),
        client(socket, tmp_path / "b") as peer,
    ):
        info, outgoing = await _sent(sender, second)
        changed = next(entry.disk for entry in outgoing.scanned if entry.disk.endswith(b"/changed"))
        damaged = (tmp_path / "damaged").resolve()
        damaged.write_bytes(bytes(len(CHANGED[1])))
        scanned = tuple(
            Scanned(entry.item, bytes(damaged), entry.inode, entry.device) if entry.disk == changed else entry
            for entry in outgoing.scanned
        )
        with pytest.raises(DeltaError, match="does not match its digest"):
            await DaemonWrites(peer).push_delta(info, Outgoing(outgoing.manifest, scanned), dont_check_sigs=True)
        assert not await receiver.engine.is_valid_path_uncached(second)
    assert not _stages(receiver)


@pytest.mark.parametrize(("optimise", "trusted"), [(False, True), (True, False), (True, True)])
async def test_pynixd_names_the_ops_only_to_an_administrator_of_a_store_that_optimises(
    tmp_path: Path, optimise: bool, trusted: bool
) -> None:
    async with (
        pynixd(tmp_path, "b", optimise=optimise, trusted=trusted) as (_receiver, socket),
        client(socket, tmp_path / "b") as peer,
    ):
        named = optimise and trusted
        assert ({"QueryDeltaMissing", "AddDeltaFiles"} <= peer.features) is named
        assert peer.takes_deltas is named


async def test_nix_daemon_names_no_delta_op(tmp_path: Path) -> None:
    root = tmp_path / "nix"
    spec = make_test_spec(
        store_id="local",
        store_path=root,
        no_probe=True,
        nix_config=for_test_store(substituters=()).model_copy(update={"auto_optimise_store": True}),
    )
    async with nix_daemon(spec) as socket, client(socket, root) as peer:
        assert not {"QueryDeltaMissing", "AddDeltaFiles", "QueryDeltaManifest", "ReadDeltaFiles"} & peer.features
        assert not peer.takes_deltas
        assert not peer.gives_deltas


async def test_a_store_that_does_not_optimise_refuses_a_delta_and_closes(tmp_path: Path) -> None:
    """A sender that pushes a delta unasked reads the refusal, and the session ends: the manifest was never read."""
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (sender, _socket),
        pynixd(tmp_path, "b", optimise=False) as (receiver, socket),
        client(socket, tmp_path / "b") as peer,
    ):
        info, outgoing = await _sent(sender, second)
        with pytest.raises(DeltaError, match="takes no delta"):
            await DaemonWrites(peer).push_delta(info, outgoing, dont_check_sigs=True)
        assert not await receiver.engine.is_valid_path_uncached(second)


async def test_an_untrusted_client_may_not_push_a_delta(tmp_path: Path) -> None:
    """A ``.links`` name is a file's NAR hash, so a delta could read a file by its hash alone. Administrators only."""
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (sender, _socket),
        pynixd(tmp_path, "b", optimise=True, trusted=False) as (receiver, socket),
        client(socket, tmp_path / "b") as peer,
    ):
        info, outgoing = await _sent(sender, second)
        with pytest.raises(DeltaError, match="requires administrative privileges"):
            await DaemonWrites(peer).push_delta(info, outgoing, dont_check_sigs=True)
        assert not await receiver.engine.is_valid_path_uncached(second)


async def test_the_session_goes_on_after_a_refused_manifest(tmp_path: Path) -> None:
    """The manifest is read whole before the refusal, so it is an error reply and the session serves the next op."""
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (sender, _socket),
        pynixd(tmp_path, "b", optimise=True) as (_receiver, socket),
        client(socket, tmp_path / "b") as peer,
        peer.transfer_conn() as conn,
    ):
        conn.holds_roots = True
        info, outgoing = await _sent(sender, second)
        await conn.send_request(QueryDeltaMissingRequest(info=info, codec=DeltaCodec.NONE))
        await _framed(conn, (piece for piece in [b"not a manifest"]))
        with pytest.raises(BackendError, match="ManifestError"):
            await conn.read_reply(QueryDeltaMissingResponse, ReadContext.from_conn(conn))
        assert await _query_missing(conn, info, outgoing)


async def test_a_manifest_over_the_cap_ends_the_session_unread(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A frame that declares 2^40 bytes: the receiver stops at the cap, a piece past it, and closes rather than
    drain the rest. Read whole, the frame would have filled memory before the cap saw a byte."""
    monkeypatch.setattr(delta, "MAX_MANIFEST_BYTES", 1024)
    # This client reads to the end before it closes, so the server waits the whole of it.
    monkeypatch.setattr("pynixd.proxy.CLOSING_LINGER_SECONDS", 0.2)
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (sender, _socket),
        pynixd(tmp_path, "b", optimise=True) as (receiver, socket),
        client(socket, tmp_path / "b") as peer,
        peer.transfer_conn() as conn,
    ):
        conn.holds_roots = True
        info, _ = await _sent(sender, second)
        await conn.send_request(QueryDeltaMissingRequest(info=info, codec=DeltaCodec.NONE))
        conn.w.write_uint64(1 << 40)
        conn.w.write(bytes(2 * FRAME_PIECE))
        await conn.w.drain()
        with pytest.raises(BackendError, match="a manifest over 1024 bytes"):
            await conn.read_reply(QueryDeltaMissingResponse, ReadContext.from_conn(conn))
        with pytest.raises(EOFError):
            await conn.r.read_uint64()
        assert not _stages(receiver)


async def test_a_failed_temp_root_leaves_the_session_in_step(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The temporary root comes after the manifest: rooted first, a failure there answered an error with the
    manifest's frames still unread, and the session read them as the next operation."""
    second = await add(tmp_path / "a", version(tmp_path, 2))
    refused: list[str] = []
    rooted = DaemonProxy.add_temp_root

    async def refuse_once(proxy: DaemonProxy, path: str | StorePath) -> None:
        if str(path) == second and not refused:
            refused.append(str(path))
            raise RuntimeError("no temporary root today")
        await rooted(proxy, path)

    monkeypatch.setattr(DaemonProxy, "add_temp_root", refuse_once)
    async with (
        pynixd(tmp_path, "a", optimise=True) as (sender, _socket),
        pynixd(tmp_path, "b", optimise=True) as (_receiver, socket),
        client(socket, tmp_path / "b") as peer,
        peer.transfer_conn() as conn,
    ):
        conn.holds_roots = True
        info, outgoing = await _sent(sender, second)
        with pytest.raises(BackendError, match="no temporary root today"):
            await _query_missing(conn, info, outgoing)
        assert refused
        assert await _query_missing(conn, info, outgoing)


async def test_a_path_whose_every_file_is_a_hit_takes_no_file(tmp_path: Path) -> None:
    """The receiver holds the files under another path: it answers no position, and the sender sends an empty
    stream."""
    second = await add(tmp_path / "a", version(tmp_path, 2))
    other = await add(tmp_path / "a", renamed(tmp_path / "tree-2", "other"))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (sender, sending),
        pynixd(tmp_path, "b", optimise=True) as (receiver, socket),
        client(socket, tmp_path / "b") as peer,
    ):
        await copy(tmp_path, sending, socket, other)
        info, outgoing = await _sent(sender, second)
        assert (await DaemonWrites(peer).push_delta(info, outgoing, dont_check_sigs=True)).files == 0
        assert await receiver.engine.is_valid_path_uncached(second)
    assert nar(tmp_path / "b", second) == nar(tmp_path / "a", second)


async def test_a_bad_first_file_closes_the_session_before_the_rest_crosses(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """The receiver refuses the first file while megabytes of the body are unread: it closes the session, and the
    sender reads the refusal beside its send and stops. Draining the rest would cost a whole send."""
    caplog.set_level(logging.INFO)
    tree = tmp_path / "large"
    tree.mkdir()
    (tree / "a-first").write_bytes(CHANGED[1])
    (tree / "z-large").write_bytes(os.urandom(32 * 1024 * 1024))
    path = await add(tmp_path / "a", tree)
    async with (
        pynixd(tmp_path, "a", optimise=True) as (sender, _socket),
        pynixd(tmp_path, "b", optimise=True) as (receiver, socket),
        client(socket, tmp_path / "b") as peer,
    ):
        info, outgoing = await _sent(sender, path)
        damaged = tmp_path / "damaged"
        damaged.write_bytes(bytes(len(CHANGED[1])))
        scanned = tuple(
            Scanned(entry.item, bytes(damaged), entry.inode, entry.device) if entry.item.path == b"a-first" else entry
            for entry in outgoing.scanned
        )
        with pytest.raises(DeltaError, match="does not match its digest"):
            await DaemonWrites(peer).push_delta(info, Outgoing(outgoing.manifest, scanned), dont_check_sigs=True)
        assert not await receiver.engine.is_valid_path_uncached(path)
    closing = [record.getMessage() for record in caplog.records if "handle_op_closing" in record.getMessage()]
    assert len(closing) == 1
    assert "AddDeltaFiles" in closing[0]
