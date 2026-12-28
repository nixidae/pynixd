"""The collector deletes derivation plugins' state by the store paths' rules (nixidae/nixidae#1946).

`plan_plugin_state` is the rule, asserted pure. The pass tests run `Collector.run` over the fake store of
`test_gc_run_options` with a plugin that holds named pieces, and a disk whose usage drops as the plugin frees.
The containerfile plugin's own reclaim is `test_containerfile_plugin.py`.
"""

from __future__ import annotations

import contextlib
import re
import time
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

import pytest

from pynixd.daemon_extensions import PynixdGCAction
from pynixd.gc import Collector
from pynixd_store.builder.plugin import DerivationPlugins, Reclaimable, SandboxAdditions, SandboxShape
from pynixd_store.gc import GarbagePlanner, plan_plugin_state
from tests.unit.test_gc_run_options import FakeContext, FakeLayout, FakeLocal

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    from nix_daemon_protocol.basic_derivation import BasicDerivation
    from pynixd_store.builder.plugin import PluginBuild

STORE_DEVICE = 1
OTHER_DEVICE = 2
PIECE_BYTES = 30
NOW = 1_000_000.0


def _piece(name: str, idle: float, device: int = STORE_DEVICE, now: float | None = None) -> Reclaimable:
    """A piece last used *idle* seconds before *now*, or before the call: a pass reads the clock itself."""
    return Reclaimable(name, (time.time() if now is None else now) - idle, device)


def _at(name: str, idle: float, device: int = STORE_DEVICE) -> Reclaimable:
    return _piece(name, idle, device, NOW)


def _names(pairs: list[tuple[str, Reclaimable]]) -> list[str]:
    return [piece.name for _owner, piece in pairs]


def test_without_a_target_the_age_rule_takes_the_idle_pieces() -> None:
    pieces = [("p", _at("fresh", 10)), ("p", _at("idle", 120)), ("p", _at("older", 600))]

    plan = plan_plugin_state(pieces, now=NOW, max_age=60, target=None, store_device=STORE_DEVICE)

    assert (_names(plan.aged), plan.pressed) == (["older", "idle"], [])


def test_without_a_target_or_an_age_nothing_goes() -> None:
    plan = plan_plugin_state([("p", _at("idle", 600))], now=NOW, max_age=None, target=None, store_device=1)

    assert (plan.aged, plan.pressed) == ([], [])


def test_with_a_target_a_piece_on_the_store_disk_yields_to_pressure_alone() -> None:
    """An idle piece stays while the disk is under the target, as an idle dead path does: it is only pressed."""
    pieces = [("p", _at("fresh", 10)), ("p", _at("idle", 600))]

    plan = plan_plugin_state(pieces, now=NOW, max_age=60, target=0.8, store_device=STORE_DEVICE)

    assert (plan.aged, _names(plan.pressed)) == ([], ["idle", "fresh"])


def test_with_a_target_a_piece_on_another_disk_goes_by_age() -> None:
    """Deleting it frees nothing the target measures, so pressure would take every piece and gain nothing."""
    pieces = [("p", _at("idle", 600, OTHER_DEVICE)), ("p", _at("fresh", 10, OTHER_DEVICE))]

    plan = plan_plugin_state(pieces, now=NOW, max_age=60, target=0.8, store_device=STORE_DEVICE)

    assert (_names(plan.aged), plan.pressed) == (["idle"], [])


def test_garbage_goes_first_under_any_rule() -> None:
    """What an interrupted delete left: no build uses it, so neither the target nor a missing age keeps it."""
    left = Reclaimable("left", NOW, STORE_DEVICE, garbage=True)
    pieces = [("p", _at("idle", 600)), ("p", left)]

    for max_age, target in [(None, None), (60, 0.8)]:
        plan = plan_plugin_state(pieces, now=NOW, max_age=max_age, target=target, store_device=STORE_DEVICE)
        assert _names(plan.aged)[0] == "left"


@dataclass
class Holding:
    """A plugin holding named pieces. Each one it deletes frees `PIECE_BYTES` on `disk`."""

    pieces: list[Reclaimable]
    disk: list[int]
    busy: frozenset[str] = frozenset()
    frees_on_disk: bool = True
    broken: bool = False
    needs: list[tuple[str, int | None]] = field(default_factory=list)
    name: str = "holding"
    feature: str = "holding"

    def refusal(self, build: PluginBuild) -> str | None:
        return None

    def shape(self, drv: BasicDerivation) -> SandboxShape:
        return SandboxShape()

    @contextlib.asynccontextmanager
    async def prepare(self, build: PluginBuild) -> AsyncIterator[SandboxAdditions]:
        yield SandboxAdditions()

    async def reclaimable(self) -> list[Reclaimable]:
        if self.broken:
            raise RuntimeError("the plugin cannot read its state")
        return list(self.pieces)

    async def reclaim(self, piece: Reclaimable, need: int | None) -> int | None:
        if piece.name in self.busy:
            return None
        self.needs.append((piece.name, need))
        self.pieces.remove(piece)
        if piece.device == STORE_DEVICE and self.frees_on_disk:
            self.disk[0] -= PIECE_BYTES
        return PIECE_BYTES


@dataclass
class FakeBuilder:
    plugins: DerivationPlugins


@pytest.fixture(autouse=True)
def _nar_bound(monkeypatch: pytest.MonkeyPatch) -> None:
    """The fake store has no files to count, so a bound falls back to NAR sizes."""
    monkeypatch.setattr(GarbagePlanner, "take_until_freed", lambda *_args: None)


def _pass(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, pieces: list[Reclaimable], used: int, **kwargs: Any
) -> tuple[Collector, Holding, FakeLocal]:
    """A collector over a disk of 100 bytes with *used* in use, which only the plugin frees."""
    disk = [used]
    monkeypatch.setattr(GarbagePlanner, "disk_usage", lambda _self: (disk[0], 100))

    async def sync(_self: GarbagePlanner) -> None:
        pass

    monkeypatch.setattr(GarbagePlanner, "sync", sync)
    monkeypatch.setattr(GarbagePlanner, "device", lambda _self: STORE_DEVICE)
    state_dir = tmp_path / "state"
    (state_dir / "temproots").mkdir(parents=True)
    local = FakeLocal(layout=FakeLayout(state_dir=state_dir), **kwargs)
    plugin = Holding(pieces, disk)
    local.sandbox_builder = FakeBuilder(DerivationPlugins(MappingProxyType({plugin.feature: plugin})))  # type: ignore[assignment]  # fake
    return Collector(FakeContext(local=local)), plugin, local  # type: ignore[arg-type]  # fakes


def _texts(resp: Any) -> list[str]:
    return [str(msg.text) for msg in resp.logs.messages]


def _timeless(resp: Any) -> list[str]:
    """`_texts` without the idle seconds: the pass reads its own clock, later than the test's (nixidae/nixidae#2174)."""
    return [re.sub(r"idle \d+ s", "idle N s", text) for text in _texts(resp)]


@pytest.mark.anyio
async def test_an_idle_piece_goes_by_age_and_its_bytes_count(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    collector, plugin, local = _pass(
        tmp_path, monkeypatch, [_piece("fresh", 10), _piece("idle", 600)], used=50, gc_max_age=60
    )

    resp = await collector.run(PynixdGCAction.EXECUTE)

    assert [piece.name for piece in plugin.pieces] == ["fresh"]
    assert plugin.needs == [("idle", None)]
    assert resp.bytes == sum(local.sizes[path] for path in local.deleted) + PIECE_BYTES
    assert "deleted holding state 'idle', idle N s: 30 bytes freed" in _timeless(resp)


@pytest.mark.anyio
async def test_over_target_the_oldest_pieces_go_until_the_disk_is_under(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """90 of 100 against 0.5: the two oldest pieces free 60, and the newest stays. Each asks for what is left."""
    pieces = [_piece("newest", 10), _piece("oldest", 300), _piece("older", 200)]
    collector, plugin, _local = _pass(tmp_path, monkeypatch, pieces, used=90, gc_target_usage=0.5)

    resp = await collector.run(PynixdGCAction.EXECUTE)

    assert plugin.needs == [("oldest", 40), ("older", 10)]
    assert [piece.name for piece in plugin.pieces] == ["newest"]
    assert sum("deleted holding state" in text for text in _texts(resp)) == 2


@pytest.mark.anyio
async def test_under_target_an_idle_piece_on_the_store_disk_stays(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The age rule yields to the target, for plugin state as for paths; another disk's idle piece still goes."""
    pieces = [_piece("here", 600), _piece("elsewhere", 600, OTHER_DEVICE)]
    collector, plugin, _local = _pass(tmp_path, monkeypatch, pieces, used=40, gc_target_usage=0.5, gc_max_age=60)

    await collector.run(PynixdGCAction.EXECUTE)

    assert plugin.needs == [("elsewhere", None)]


@pytest.mark.anyio
async def test_a_piece_a_build_uses_stays_and_the_next_one_goes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    collector, plugin, _local = _pass(
        tmp_path, monkeypatch, [_piece("busy", 300), _piece("idle", 200)], used=90, gc_target_usage=0.5
    )
    plugin.busy = frozenset({"busy"})

    resp = await collector.run(PynixdGCAction.EXECUTE)

    assert plugin.needs == [("idle", 40)]
    assert "kept holding state 'busy': a build uses it" in _texts(resp)


@pytest.mark.anyio
async def test_a_piece_that_fails_to_go_costs_only_its_own_turn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    collector, plugin, _local = _pass(
        tmp_path, monkeypatch, [_piece("stuck", 300), _piece("idle", 200)], used=90, gc_target_usage=0.5
    )
    reclaim = plugin.reclaim

    async def fails(piece: Reclaimable, need: int | None) -> int | None:
        if piece.name == "stuck":
            raise PermissionError(1, "Operation not permitted")
        return await reclaim(piece, need)

    monkeypatch.setattr(plugin, "reclaim", fails)
    resp = await collector.run(PynixdGCAction.EXECUTE)

    assert plugin.needs == [("idle", 40)]
    assert "failed to delete holding state 'stuck'" in _texts(resp)


@pytest.mark.anyio
async def test_a_dry_run_lists_the_whole_plan_and_deletes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pieces = [_piece("here", 300), _piece("elsewhere", 600, OTHER_DEVICE)]
    collector, plugin, _local = _pass(tmp_path, monkeypatch, pieces, used=40, gc_target_usage=0.5, gc_max_age=60)

    resp = await collector.run(PynixdGCAction.DRY_RUN)

    assert plugin.needs == []
    # An execute deletes the piece on the store's disk only over the target, so the line says so.
    assert [text for text in _timeless(resp) if "would delete holding" in text] == [
        "would delete holding state 'elsewhere', idle N s",
        "over the target, would delete holding state 'here', idle N s",
    ]


@pytest.mark.anyio
async def test_a_delete_that_frees_nothing_on_disk_ends_the_eviction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A snapshot holds the blocks: one piece goes, the reading does not fall, and the rest stay."""
    pieces = [_piece("oldest", 300), _piece("older", 200), _piece("newest", 10)]
    collector, plugin, _local = _pass(tmp_path, monkeypatch, pieces, used=90, gc_target_usage=0.5)
    plugin.frees_on_disk = False

    resp = await collector.run(PynixdGCAction.EXECUTE)

    assert plugin.needs == [("oldest", 40)]
    assert _texts(resp)[-1] == "usage 0.900: deleting plugin state freed nothing on disk"


@pytest.mark.anyio
async def test_a_plugin_that_fails_to_list_keeps_the_pass_response(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The fake's substituter holds every path, so the store pass deletes both before the plugin fails."""
    collector, plugin, local = _pass(tmp_path, monkeypatch, [_piece("idle", 600)], used=50)
    plugin.broken = True

    resp = await collector.run(PynixdGCAction.EXECUTE)

    assert local.deleted, "the store pass deleted nothing, so the test shows nothing"
    assert {str(path) for path in resp.store_paths} == set(local.deleted)
    assert "failed to list holding state" in _texts(resp)


@pytest.mark.anyio
@pytest.mark.parametrize(("target", "readable"), [(None, True), (0.8, True), (0.8, False)])
async def test_a_limited_pass_leaves_plugin_state_alone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, target: float | None, *, readable: bool
) -> None:
    """`limit` counts paths: a pass bounded by it is about the store alone, also under the target or with no usage."""
    pieces = [_piece("idle", 600, OTHER_DEVICE)]
    collector, plugin, _local = _pass(tmp_path, monkeypatch, pieces, used=50, gc_max_age=60, gc_target_usage=target)
    if not readable:
        monkeypatch.setattr(GarbagePlanner, "disk_usage", lambda _self: None)

    await collector.run(PynixdGCAction.EXECUTE, limit=1)

    assert plugin.needs == []
