"""QueryDeltaManifest (op 118) and ReadDeltaFiles (op 119): pynixd pulls a path as its manifest, and only the files
its own store lacks cross.

``docs/design/delta-transfer.md``, nixidae/nixidae#1976. The source names the ops only to an administrator and only
when its store optimises, so Nix and every other store keep the NAR route.
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING

import pytest

from pynixd import delta
from pynixd.daemon_extensions import DELTA_ZSTD_FEATURE
from pynixd.delta import DeltaError, send_positions
from pynixd.exceptions import BackendError
from pynixd.serde import DeltaCodec, ReadDeltaFilesRequest, ReadDeltaFilesResponse
from pynixd.serde.context import ReadContext
from pynixd.store.daemon_delta import pull_delta
from pynixd.store.engine_store import delta_sink
from pynixd.wire import FRAME_PIECE
from pynixd.write_router import WriteClient
from pynixd_store.nar_check import AddError
from pynixd_store.store_path import StorePath
from tests._conftest.invariants import Invariant
from tests.functional._delta import CHANGED, NEW, SAME, SCRIPT, add, client, copy, nar, pynixd, renamed, version

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd.store.engine_store import EngineStore
    from pynixd.write_router import EngineWrites, Write
    from pynixd_store.manifest import Manifest
    from pynixd_store.open_delta import OpenDelta


async def _info(source: EngineStore, path: str) -> ValidPathInfo:
    info = await source.engine.query_path_info(path)
    if info is None:
        raise AssertionError(f"the source lacks {path}")
    return info


def _sink(store: EngineStore) -> EngineWrites:
    sink = delta_sink(store)
    if sink is None:
        raise AssertionError("the local store takes no delta")
    return sink


def _after_open(sink: EngineWrites, act: Callable[[], None], monkeypatch: pytest.MonkeyPatch) -> None:
    """Run *act* once the delta is open: between the two ops of the pull."""
    open_delta = sink.open_delta

    async def opened_then_act(write: Write, found: Manifest) -> OpenDelta | None:
        opened = await open_delta(write, found)
        act()
        return opened

    monkeypatch.setattr(sink, "open_delta", opened_then_act)


async def test_only_the_files_the_local_store_lacks_cross(tmp_path: Path) -> None:
    first = await add(tmp_path / "a", version(tmp_path, 1))
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (source, sending),
        pynixd(tmp_path, "b", optimise=True) as (local, receiving),
        client(sending, tmp_path / "a") as peer,
    ):
        await copy(tmp_path, sending, receiving, first)
        assert peer.gives_deltas
        fetched = await pull_delta(
            peer, await _info(source, second), _sink(local), dont_check_sigs=True, client=WriteClient()
        )
        assert fetched.files == len(CHANGED[1]) + len(NEW)
        assert await local.engine.is_valid_path_uncached(second)
    assert nar(tmp_path / "b", second) == nar(tmp_path / "a", second)


async def test_a_local_store_with_no_links_takes_every_file(tmp_path: Path) -> None:
    """The negative control: nothing in ``.links`` means every distinct file crosses, once."""
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (source, sending),
        pynixd(tmp_path, "b", optimise=True) as (local, _receiving),
        client(sending, tmp_path / "a") as peer,
    ):
        fetched = await pull_delta(
            peer, await _info(source, second), _sink(local), dont_check_sigs=True, client=WriteClient()
        )
        assert fetched.files == len(SAME) + len(CHANGED[1]) + len(NEW) + len(SCRIPT)
        assert await local.engine.is_valid_path_uncached(second)
    assert nar(tmp_path / "b", second) == nar(tmp_path / "a", second)


async def test_a_source_that_names_zstd_sends_the_files_compressed(tmp_path: Path) -> None:
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (source, sending),
        pynixd(tmp_path, "b", optimise=True) as (local, _receiving),
        client(sending, tmp_path / "a") as peer,
    ):
        assert peer.delta_codec == DeltaCodec.ZSTD
        fetched = await pull_delta(
            peer, await _info(source, second), _sink(local), dont_check_sigs=True, client=WriteClient()
        )
        assert fetched.files == len(SAME) + len(CHANGED[1]) + len(NEW) + len(SCRIPT)
        assert fetched.wire < fetched.files // 4
        assert await local.engine.is_valid_path_uncached(second)
    assert nar(tmp_path / "b", second) == nar(tmp_path / "a", second)


async def test_a_source_that_names_no_codec_sends_the_files_plain(tmp_path: Path) -> None:
    """An older pynixd refuses a codec it does not know, so it is asked for none."""
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (source, sending),
        pynixd(tmp_path, "b", optimise=True) as (local, _receiving),
        client(sending, tmp_path / "a") as peer,
    ):
        peer._features.discard(DELTA_ZSTD_FEATURE)  # noqa: SLF001 -- what an older pynixd names
        assert peer.delta_codec == DeltaCodec.NONE
        fetched = await pull_delta(
            peer, await _info(source, second), _sink(local), dont_check_sigs=True, client=WriteClient()
        )
        assert fetched.wire > fetched.files
        assert await local.engine.is_valid_path_uncached(second)
    assert nar(tmp_path / "b", second) == nar(tmp_path / "a", second)


async def test_a_pull_of_a_path_the_local_store_holds_reads_no_file(tmp_path: Path) -> None:
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (source, sending),
        pynixd(tmp_path, "b", optimise=True) as (local, receiving),
        client(sending, tmp_path / "a") as peer,
    ):
        await copy(tmp_path, sending, receiving, second)
        fetched = await pull_delta(
            peer, await _info(source, second), _sink(local), dont_check_sigs=True, client=WriteClient()
        )
        assert fetched.files == 0
        assert await peer.is_valid_path(StorePath(path=second))


@pytest.mark.allows(
    Invariant.DIRTY_CONNECTION, reason="the local stage refuses a file, and the pull leaves the rest unread"
)
async def test_a_file_that_changed_after_the_manifest_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    second = await add(tmp_path / "a", version(tmp_path, 2))
    changed = tmp_path / "a" / second.removeprefix("/") / "changed"

    def damage() -> None:
        changed.chmod(0o644)
        changed.write_bytes(bytes(len(CHANGED[1])))

    async with (
        pynixd(tmp_path, "a", optimise=True) as (source, sending),
        pynixd(tmp_path, "b", optimise=True) as (local, _receiving),
        client(sending, tmp_path / "a") as peer,
    ):
        sink = _sink(local)
        _after_open(sink, damage, monkeypatch)
        with pytest.raises(DeltaError, match="does not match its digest") as caught:
            await pull_delta(peer, await _info(source, second), sink, dont_check_sigs=True, client=WriteClient())
        assert isinstance(caught.value.__cause__, AddError)
        assert not await local.engine.is_valid_path_uncached(second)
        # The source goes on serving: the broken pull's connection is gone, not back in the pool.
        assert await peer.is_valid_path(StorePath(path=second))


@pytest.mark.allows(Invariant.DIRTY_CONNECTION, reason="the source ends the session in the middle of its stream")
async def test_a_source_whose_file_breaks_off_ends_the_stream_at_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A file the source cannot open fails after ``STDERR_LAST``. No error fits in the stream, so the source closes the
    session, and the puller reads the end of it at once, not after the 5 s a refused request lingers."""
    second = await add(tmp_path / "a", version(tmp_path, 2))
    changed = tmp_path / "a" / second.removeprefix("/") / "changed"

    async with (
        pynixd(tmp_path, "a", optimise=True) as (source, sending),
        pynixd(tmp_path, "b", optimise=True) as (local, _receiving),
        client(sending, tmp_path / "a") as peer,
    ):
        sink = _sink(local)
        # The scan sees the file; the read, after `STDERR_LAST`, cannot open it.
        _after_open(sink, lambda: changed.chmod(0), monkeypatch)
        started = time.monotonic()
        with pytest.raises(DeltaError) as caught:
            await pull_delta(peer, await _info(source, second), sink, dont_check_sigs=True, client=WriteClient())
        assert isinstance(caught.value.__cause__, EOFError)
        assert time.monotonic() - started < 2
        assert not await local.engine.is_valid_path_uncached(second)


async def test_the_source_refuses_positions_its_manifest_lacks_and_the_session_goes_on(tmp_path: Path) -> None:
    """The manifest's items: ``""`` 0, ``changed`` 1, ``link`` 2, ``new`` 3, ... The refusal comes before
    ``STDERR_LAST``, so it is an error reply and the connection serves the next operation."""
    second = await add(tmp_path / "a", version(tmp_path, 2))
    store_dir, name = second.rsplit("/", 1)
    missing = f"{store_dir}/{'0' * 32}{name[32:]}"
    cases = [
        (second, [99], "out of range"),
        (second, [1, 1], "out of order"),
        (second, [3, 1], "out of order"),
        (second, [0], "not a regular file"),
        (second, [2], "not a regular file"),
        (missing, [1], "is not valid"),
    ]
    async with (
        pynixd(tmp_path, "a", optimise=True) as (_source, sending),
        client(sending, tmp_path / "a") as peer,
        peer.transfer_conn() as conn,
    ):
        conn.holds_roots = True
        for path, positions, message in cases:
            await conn.send_request(ReadDeltaFilesRequest(path=StorePath(path=path), codec=DeltaCodec.NONE))
            await send_positions(conn.w, positions)
            await conn.w.drain()
            with pytest.raises(BackendError, match=message):
                await conn.read_reply(ReadDeltaFilesResponse, ReadContext.from_conn(conn))


async def test_positions_over_the_cap_end_the_session_unread(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A frame that declares 2^40 bytes of positions: the source stops a piece past the cap and closes, rather than
    drain a stream the peer may make endless."""
    monkeypatch.setattr(delta, "MAX_POSITIONS_BYTES", 1024)
    # This client reads to the end before it closes, so the server waits the whole of it.
    monkeypatch.setattr("pynixd.proxy.CLOSING_LINGER_SECONDS", 0.2)
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (_source, sending),
        client(sending, tmp_path / "a") as peer,
        peer.transfer_conn() as conn,
    ):
        conn.holds_roots = True
        await conn.send_request(ReadDeltaFilesRequest(path=StorePath(path=second), codec=DeltaCodec.NONE))
        conn.w.write_uint64(1 << 40)
        conn.w.write(bytes(2 * FRAME_PIECE))
        await conn.w.drain()
        with pytest.raises(BackendError, match=r"the positions of .* failed: .*over \d+ positions"):
            await conn.read_reply(ReadDeltaFilesResponse, ReadContext.from_conn(conn))
        with pytest.raises(EOFError):
            await conn.r.read_uint64()


@pytest.mark.parametrize(("optimise", "trusted"), [(False, True), (True, False), (True, True)])
async def test_pynixd_names_the_ops_only_to_an_administrator_of_a_store_that_optimises(
    tmp_path: Path, optimise: bool, trusted: bool
) -> None:
    async with (
        pynixd(tmp_path, "a", optimise=optimise, trusted=trusted) as (_source, sending),
        client(sending, tmp_path / "a") as peer,
    ):
        named = optimise and trusted
        assert ({"QueryDeltaManifest", "ReadDeltaFiles"} <= peer.features) is named
        assert peer.gives_deltas is named
        assert (DELTA_ZSTD_FEATURE in peer.features) is named


async def test_an_untrusted_client_may_not_read_a_delta(tmp_path: Path) -> None:
    """A manifest names each file by its NAR hash, and ReadDeltaFiles reads any file of a path. Administrators only."""
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True, trusted=False) as (_source, sending),
        client(sending, tmp_path / "a") as peer,
        peer.transfer_conn() as conn,
    ):
        await conn.send_request(ReadDeltaFilesRequest(path=StorePath(path=second), codec=DeltaCodec.NONE))
        await send_positions(conn.w, [1])
        await conn.w.drain()
        with pytest.raises(BackendError, match="requires administrative privileges"):
            await conn.read_reply(ReadDeltaFilesResponse, ReadContext.from_conn(conn))


async def test_the_callers_client_roots_the_pulled_path_before_its_bytes(tmp_path: Path) -> None:
    second = await add(tmp_path / "a", version(tmp_path, 2))
    rooted: list[tuple[str, bool]] = []
    async with (
        pynixd(tmp_path, "a", optimise=True) as (source, sending),
        pynixd(tmp_path, "b", optimise=True) as (local, _receiving),
        client(sending, tmp_path / "a") as peer,
    ):

        async def root(path: str) -> None:
            rooted.append((path, await local.engine.is_valid_path_uncached(path)))

        await pull_delta(
            peer, await _info(source, second), _sink(local), dont_check_sigs=True, client=WriteClient(root)
        )
        assert await local.engine.is_valid_path_uncached(second)
    assert rooted == [(second, False)]


async def test_a_path_whose_every_file_is_a_hit_reads_no_file(tmp_path: Path) -> None:
    """The local store holds the files under another path: the pull sends no ReadDeltaFiles."""
    second = await add(tmp_path / "a", version(tmp_path, 2))
    other = await add(tmp_path / "a", renamed(tmp_path / "tree-2", "other"))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (source, sending),
        pynixd(tmp_path, "b", optimise=True) as (local, receiving),
        client(sending, tmp_path / "a") as peer,
    ):
        await copy(tmp_path, sending, receiving, other)
        fetched = await pull_delta(
            peer, await _info(source, second), _sink(local), dont_check_sigs=True, client=WriteClient()
        )
        assert fetched.files == 0
        assert await local.engine.is_valid_path_uncached(second)
    assert nar(tmp_path / "b", second) == nar(tmp_path / "a", second)
