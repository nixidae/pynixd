"""AddDelta (op 116): a pynixd sends a path as its manifest, and only the files the receiver lacks cross.

``docs/design/delta-transfer.md``, nixidae/nixidae#1976. The receiver names the op only when its store optimises,
so Nix and every other store keep the NAR route.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from pynixd.exceptions import BackendError
from pynixd.store.daemon_writes import DaemonWrites
from pynixd_store.manifest import Outgoing, Scanned
from pynixd_store.store_path import StorePath
from tests._conftest.nix_config import for_test_store
from tests._conftest.reference_daemon import nix_daemon
from tests.conftest import make_test_spec
from tests.functional._delta import CHANGED, NEW, SAME, SCRIPT, add, client, copy, nar, pynixd, version

if TYPE_CHECKING:
    from pathlib import Path

    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd.store.engine_store import EngineStore


async def _sent(sender: EngineStore, path: str) -> tuple[ValidPathInfo, Outgoing]:
    info = await sender.engine.query_path_info(path)
    if info is None:
        raise AssertionError(f"the sender lacks {path}")
    return info, await sender.engine.outgoing(path)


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
        crossed = await DaemonWrites(peer).add_delta(info, outgoing, dont_check_sigs=True)
        assert crossed == len(CHANGED[1]) + len(NEW)
        assert await receiver.engine.is_valid_path_uncached(second)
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
        crossed = await DaemonWrites(peer).add_delta(info, outgoing, dont_check_sigs=True)
        assert crossed == sum(outgoing.manifest.digests().values())
        assert crossed == len(SAME) + len(CHANGED[1]) + len(NEW) + len(SCRIPT)
        assert await receiver.engine.is_valid_path_uncached(second)
    assert nar(tmp_path / "b", second) == nar(tmp_path / "a", second)


async def test_a_path_the_receiver_holds_takes_no_file(tmp_path: Path) -> None:
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (sender, sending),
        pynixd(tmp_path, "b", optimise=True) as (_receiver, socket),
        client(socket, tmp_path / "b") as peer,
    ):
        await copy(tmp_path, sending, socket, second)
        info, outgoing = await _sent(sender, second)
        assert await DaemonWrites(peer).add_delta(info, outgoing, dont_check_sigs=True) == 0
        # The session goes on: the exchange ended where the next operation starts.
        assert await peer.is_valid_path(StorePath(path=second))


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
        with pytest.raises(BackendError, match="does not match its digest"):
            await DaemonWrites(peer).add_delta(info, Outgoing(outgoing.manifest, scanned), dont_check_sigs=True)
        assert not await receiver.engine.is_valid_path_uncached(second)


@pytest.mark.parametrize("optimise", [False, True])
async def test_pynixd_names_the_op_only_when_its_store_optimises(tmp_path: Path, optimise: bool) -> None:
    async with (
        pynixd(tmp_path, "b", optimise=optimise) as (_receiver, socket),
        client(socket, tmp_path / "b") as peer,
    ):
        assert ("AddDelta" in peer.features) is optimise
        assert peer.takes_deltas is optimise


async def test_nix_daemon_names_no_delta_op(tmp_path: Path) -> None:
    root = tmp_path / "nix"
    spec = make_test_spec(
        store_id="local",
        store_path=root,
        no_probe=True,
        nix_config=for_test_store(substituters=()).model_copy(update={"auto_optimise_store": True}),
    )
    async with nix_daemon(spec) as socket, client(socket, root) as peer:
        assert not {"AddDelta", "QueryManifest", "ReadFiles"} & peer.features
        assert not peer.takes_deltas
        assert not peer.gives_deltas


async def test_a_store_that_does_not_optimise_refuses_a_delta_and_closes(tmp_path: Path) -> None:
    """A sender that adds a delta unasked reads the refusal, and the session ends: the manifest was never read."""
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (sender, _socket),
        pynixd(tmp_path, "b", optimise=False) as (receiver, socket),
        client(socket, tmp_path / "b") as peer,
    ):
        info, outgoing = await _sent(sender, second)
        with pytest.raises(BackendError, match="takes no delta"):
            await DaemonWrites(peer).add_delta(info, outgoing, dont_check_sigs=True)
        assert not await receiver.engine.is_valid_path_uncached(second)


async def test_an_untrusted_client_may_not_add_a_delta(tmp_path: Path) -> None:
    """A ``.links`` name is a file's NAR hash, so a delta could read a file by its hash alone. Administrators only."""
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (sender, _socket),
        pynixd(tmp_path, "b", optimise=True, trusted=False) as (receiver, socket),
        client(socket, tmp_path / "b") as peer,
    ):
        info, outgoing = await _sent(sender, second)
        with pytest.raises(BackendError, match="requires administrative privileges"):
            await DaemonWrites(peer).add_delta(info, outgoing, dont_check_sigs=True)
        assert not await receiver.engine.is_valid_path_uncached(second)
