"""A copy between two pynixd stores sends a large path as a delta, and its NAR when the delta fails.

``docs/design/delta-transfer.md``, step 4; nixidae/nixidae#1976. Each test passes a threshold of 0, so the small trees
of :mod:`tests.functional._delta` take the delta route.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from prometheus_client import REGISTRY

from pynixd.store.delta_route import delta_route
from pynixd.store.engine_store import delta_sink
from pynixd.store.transfer import stream_paths_store_to_store
from pynixd_store.manifest import Outgoing, Scanned
from pynixd_store.store_path import StorePath
from tests._conftest.nix_config import for_test_store
from tests._conftest.reference_daemon import nix_daemon
from tests.conftest import make_test_spec
from tests.functional._delta import CHANGED, NEW, add, client, copy, nar, pynixd, version

if TYPE_CHECKING:
    from pathlib import Path

    import pytest

    from pynixd.write_router import Write
    from pynixd_store.manifest import Manifest
    from pynixd_store.open_delta import OpenDelta


def _sample(name: str, peer: str, direction: str) -> float:
    return REGISTRY.get_sample_value(name, {"store_id": peer, "direction": direction}) or 0.0


def _crossed(peer: str, direction: str) -> float:
    return _sample("pynixd_store_delta_crossed_bytes_total", peer, direction)


def _fallbacks(peer: str, direction: str) -> float:
    return _sample("pynixd_store_delta_fallbacks_total", peer, direction)


async def test_a_push_sends_only_the_files_the_peer_lacks(tmp_path: Path) -> None:
    label = f"push-{tmp_path.name}"
    first = await add(tmp_path / "a", version(tmp_path, 1))
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (sender, sending),
        pynixd(tmp_path, "b", optimise=True) as (receiver, receiving),
        client(receiving, tmp_path / "b") as peer,
    ):
        await copy(tmp_path, sending, receiving, first)
        assert delta_route(sender, peer) is not None
        moved = await stream_paths_store_to_store(
            sender, peer, [StorePath(path=second)], peer_store_id=label, direction="out", delta_min_nar_size=0
        )
        assert moved == len(nar(tmp_path / "a", second))
        assert _crossed(label, "out") == len(CHANGED[1]) + len(NEW)
        assert _fallbacks(label, "out") == 0
        assert await receiver.engine.is_valid_path_uncached(second)
    assert nar(tmp_path / "b", second) == nar(tmp_path / "a", second)


async def test_a_pull_reads_only_the_files_the_local_store_lacks(tmp_path: Path) -> None:
    label = f"pull-{tmp_path.name}"
    first = await add(tmp_path / "a", version(tmp_path, 1))
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (_source, sending),
        pynixd(tmp_path, "b", optimise=True) as (local, receiving),
        client(sending, tmp_path / "a") as peer,
    ):
        await copy(tmp_path, sending, receiving, first)
        assert delta_route(peer, local) is not None
        await stream_paths_store_to_store(
            peer, local, [StorePath(path=second)], peer_store_id=label, direction="in", delta_min_nar_size=0
        )
        assert _crossed(label, "in") == len(CHANGED[1]) + len(NEW)
        assert await local.engine.is_valid_path_uncached(second)
    assert nar(tmp_path / "b", second) == nar(tmp_path / "a", second)


async def test_a_path_under_the_threshold_goes_as_a_nar(tmp_path: Path) -> None:
    label = f"small-{tmp_path.name}"
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (sender, _sending),
        pynixd(tmp_path, "b", optimise=True) as (receiver, receiving),
        client(receiving, tmp_path / "b") as peer,
    ):
        await stream_paths_store_to_store(sender, peer, [StorePath(path=second)], peer_store_id=label, direction="out")
        assert _sample("pynixd_store_delta_nar_bytes_total", label, "out") == 0
        assert await receiver.engine.is_valid_path_uncached(second)
    assert nar(tmp_path / "b", second) == nar(tmp_path / "a", second)


async def test_a_push_the_peer_refuses_falls_back_to_the_nar(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The manifest names a file whose bytes the sender then misreads: the receiver refuses the digest, and the copy
    sends the NAR, which the receiver checks against the path's NAR hash."""
    label = f"push-refused-{tmp_path.name}"
    second = await add(tmp_path / "a", version(tmp_path, 2))
    damaged = (tmp_path / "damaged").resolve()
    damaged.write_bytes(bytes(len(CHANGED[1])))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (sender, _sending),
        pynixd(tmp_path, "b", optimise=True) as (receiver, receiving),
        client(receiving, tmp_path / "b") as peer,
    ):
        outgoing = sender.engine.outgoing

        async def misread(path: StorePath | str) -> Outgoing:
            real = await outgoing(path)
            scanned = tuple(
                Scanned(entry.item, bytes(damaged), entry.inode, entry.device)
                if entry.disk.endswith(b"/changed")
                else entry
                for entry in real.scanned
            )
            return Outgoing(real.manifest, scanned)

        monkeypatch.setattr(sender.engine, "outgoing", misread)
        await stream_paths_store_to_store(
            sender, peer, [StorePath(path=second)], peer_store_id=label, direction="out", delta_min_nar_size=0
        )
        assert _fallbacks(label, "out") == 1
        assert _crossed(label, "out") == 0
        assert await receiver.engine.is_valid_path_uncached(second)
    # The receiver removes the stage when the session that opened it ends.
    assert not list(receiver.engine.layout.real_store_dir.glob("tmp-*"))
    assert nar(tmp_path / "b", second) == nar(tmp_path / "a", second)


async def test_a_pull_the_source_refuses_falls_back_to_the_nar(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A position past the manifest's end: the source refuses ReadDeltaFiles, and the copy reads the NAR."""
    label = f"pull-refused-{tmp_path.name}"
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (_source, sending),
        pynixd(tmp_path, "b", optimise=True) as (local, _receiving),
        client(sending, tmp_path / "a") as peer,
    ):
        sink = delta_sink(local)
        assert sink is not None
        open_delta = sink.open_delta

        async def past_the_end(write: Write, found: Manifest) -> OpenDelta | None:
            opened = await open_delta(write, found)
            assert opened is not None
            opened.pending.positions.append(len(found.items) + 5)
            return opened

        monkeypatch.setattr(sink, "open_delta", past_the_end)
        await stream_paths_store_to_store(
            peer, local, [StorePath(path=second)], peer_store_id=label, direction="in", delta_min_nar_size=0
        )
        assert _fallbacks(label, "in") == 1
        assert await local.engine.is_valid_path_uncached(second)
        assert not list(local.engine.layout.real_store_dir.glob("tmp-*"))
    assert nar(tmp_path / "b", second) == nar(tmp_path / "a", second)


async def test_nix_daemon_has_no_delta_route_either_way(tmp_path: Path) -> None:
    root = tmp_path / "nix"
    spec = make_test_spec(
        store_id="local",
        store_path=root,
        no_probe=True,
        nix_config=for_test_store(substituters=()).model_copy(update={"auto_optimise_store": True}),
    )
    async with (
        pynixd(tmp_path, "a", optimise=True) as (store, _sending),
        nix_daemon(spec) as socket,
        client(socket, root) as peer,
    ):
        assert delta_route(store, peer) is None
        assert delta_route(peer, store) is None
