"""QueryManifest (op 117) and ReadFiles (op 118): pynixd pulls a path as its manifest, and only the files its own
store lacks cross.

``docs/design/delta-transfer.md``, nixidae/nixidae#1976. The source names the ops only when its store optimises, so
Nix and every other store keep the NAR route.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from pynixd.exceptions import BackendError
from pynixd.serde import DeltaCodec, ReadFilesRequest, ReadFilesResponse
from pynixd.serde.context import ReadContext
from pynixd.store.daemon_delta import delta_of, pull_delta
from pynixd.store.engine_store import delta_sink
from pynixd.write_router import Write, WriteClient
from pynixd_store.nar_check import AddError
from pynixd_store.store_path import StorePath
from tests._conftest.invariants import Invariant
from tests.functional._delta import CHANGED, NEW, SAME, SCRIPT, add, client, copy, nar, pynixd, version

if TYPE_CHECKING:
    from pathlib import Path

    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd.store.engine_store import EngineStore
    from pynixd.write_router import EngineWrites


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
        fetched = await pull_delta(peer, await _info(source, second), _sink(local), dont_check_sigs=True)
        assert fetched == len(CHANGED[1]) + len(NEW)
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
        fetched = await pull_delta(peer, await _info(source, second), _sink(local), dont_check_sigs=True)
        assert fetched == len(SAME) + len(CHANGED[1]) + len(NEW) + len(SCRIPT)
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
        assert await pull_delta(peer, await _info(source, second), _sink(local), dont_check_sigs=True) == 0
        assert await peer.is_valid_path(StorePath(path=second))


@pytest.mark.allows(
    Invariant.DIRTY_CONNECTION, reason="the local stage refuses a file, and the pull leaves the rest unread"
)
async def test_a_file_that_changed_after_the_manifest_is_refused(tmp_path: Path) -> None:
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (source, sending),
        pynixd(tmp_path, "b", optimise=True) as (local, _receiving),
        client(sending, tmp_path / "a") as peer,
    ):
        info = await _info(source, second)
        with pytest.raises(AddError, match="does not match its digest"):
            async with delta_of(peer, second) as delta:
                changed = tmp_path / "a" / second.removeprefix("/") / "changed"
                changed.chmod(0o644)
                changed.write_bytes(bytes(len(CHANGED[1])))
                await _sink(local).add_delta(
                    Write(op="QueryManifest", info=info),
                    delta.manifest,
                    delta.fetch,
                    dont_check_sigs=True,
                    client=WriteClient(),
                )
        assert not await local.engine.is_valid_path_uncached(second)
        # The source goes on serving: the broken pull's connection is gone, not back in the pool.
        assert await peer.is_valid_path(StorePath(path=second))


async def test_the_source_refuses_positions_its_manifest_lacks_and_the_session_goes_on(tmp_path: Path) -> None:
    """The manifest's items: ``""`` 0, ``changed`` 1, ``link`` 2, ``new`` 3, ... The refusal comes before
    ``STDERR_LAST``, so it is an error reply and the connection serves the next operation."""
    second = await add(tmp_path / "a", version(tmp_path, 2))
    store_dir, name = second.rsplit("/", 1)
    missing = f"{store_dir}/{'0' * 32}{name[32:]}"
    cases = [
        (second, [99], "out of range"),
        (second, [1, 1], "given twice"),
        (second, [0], "not a regular file"),
        (second, [2], "not a regular file"),
        (missing, [1], "is not valid"),
    ]
    async with (
        pynixd(tmp_path, "a", optimise=True) as (_source, sending),
        client(sending, tmp_path / "a") as peer,
        peer.transfer_conn() as conn,
    ):
        for path, positions, message in cases:
            await conn.send_request(
                ReadFilesRequest(path=StorePath(path=path), codec=DeltaCodec.NONE, positions=positions)
            )
            await conn.w.drain()
            with pytest.raises(BackendError, match=message):
                await conn.read_reply(ReadFilesResponse, ReadContext.from_conn(conn))


@pytest.mark.parametrize("optimise", [False, True])
async def test_pynixd_names_the_ops_only_when_its_store_optimises(tmp_path: Path, optimise: bool) -> None:
    async with (
        pynixd(tmp_path, "a", optimise=optimise) as (_source, sending),
        client(sending, tmp_path / "a") as peer,
    ):
        assert ("QueryManifest" in peer.features) is optimise
        assert ("ReadFiles" in peer.features) is optimise
        assert peer.gives_deltas is optimise


async def test_an_untrusted_client_may_not_pull_a_delta(tmp_path: Path) -> None:
    """A manifest names each file by its NAR hash, and ReadFiles reads any file of a path. Administrators only."""
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True, trusted=False) as (source, sending),
        pynixd(tmp_path, "b", optimise=True) as (local, _receiving),
        client(sending, tmp_path / "a") as peer,
    ):
        with pytest.raises(BackendError, match="requires administrative privileges"):
            await pull_delta(peer, await _info(source, second), _sink(local), dont_check_sigs=True)
        assert not await local.engine.is_valid_path_uncached(second)
