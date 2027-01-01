"""The pass vetoes fresh living roots, bounds itself per call, and narrates.

`run` re-walks the volatile roots just before planning and vetoes them
and their closure: a process that started after the last check must not
lose its libraries to this pass. `limit` and `target_usage` narrow one
pass without touching the store's rules, and every pass buffers its wire
lines into the response while streaming them to a client that rides
along. The fakes answer from two paths and a temproots file; guest
`/proc` mappings are real store paths but disjoint from the fake ones,
so they veto nothing here.
"""

from __future__ import annotations

import math
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, ClassVar

import pytest
import structlog

from nix_daemon_protocol import (
    GCAction,
    QueryAllValidPathsRequest,
    QueryAllValidPathsResponse,
    QueryValidPathsRequest,
    QueryValidPathsResponse,
)
from nix_daemon_protocol.content_address import ContentAddress
from nix_daemon_protocol.nar_hash import NARHash
from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
from nix_daemon_protocol.query_path_infos import QueryPathInfosRequest, QueryPathInfosResponse
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.wire_time import Time
from pynixd import gc as gc_module
from pynixd.daemon_extensions import (
    PynixdGCAction,
    QueryClosureRequest,
    QueryClosureResponse,
)
from pynixd.gc import Collector
from pynixd.gc_activity import GCActivity, GCPhase
from pynixd.serde import ValidPathInfo
from pynixd.session import Session, entered
from pynixd.store.abilities import DeadDeleted, IndexedStore, PolicyGcStore
from pynixd.store.base import marking
from pynixd_store.gc import GarbagePlanner
from tests._conftest.not_a_store import NotAStore
from tests._conftest.policy_gc import planner_over_layout
from tests._conftest.wire_answers import all_valid_over_execute, closure_over_execute, valid_over_execute
from tests.unit.temp_root_owner import live_temp_root

A = "/nix/store/00000000000000000000000000000000-a"
B = "/nix/store/11111111111111111111111111111111-b"


@pytest.fixture(autouse=True)
def _nar_bound(monkeypatch: pytest.MonkeyPatch) -> None:
    """The fake store has no files to count, so a bound falls back to NAR sizes; `test_gc_weights` counts real ones."""
    monkeypatch.setattr(GarbagePlanner, "take_until_freed", lambda *_args: None)


def _weighed(path: str, nar_size: int, references: set[str]) -> ValidPathInfo:
    """A path info carrying only what the collector weighs and orders by: size and references."""
    return ValidPathInfo(
        path=StorePath(path),
        info=UnkeyedValidPathInfo(
            deriver=None,
            nar_hash=NARHash(hash="abc123"),
            references={StorePath(reference) for reference in references},
            registration_time=Time(ts=0),
            nar_size=nar_size,
            ultimate=False,
            sigs=set(),
            ca=ContentAddress(value=""),
        ),
    )


@dataclass
class FakeLayout:
    """The three directories of a lab store, all under `tmp_path`."""

    state_dir: Path
    store_dir: str = "/nix/store"
    real_store_dir: Path | None = None

    def __post_init__(self) -> None:
        if self.real_store_dir is None:
            self.real_store_dir = self.state_dir


@dataclass
@IndexedStore.register
@PolicyGcStore.register
class FakeLocal(NotAStore):
    """A local store with two droppable paths and an open permit."""

    query_closure = closure_over_execute
    query_all_valid_paths = all_valid_over_execute
    garbage_planner = planner_over_layout

    layout: FakeLayout | None = None
    gc_max_age: int | None = None
    gc_min_life: int | None = None
    gc_allow_execute: bool = True
    gc_defer: bool = False
    gc_target_usage: float | None = None
    answers_closure: bool = True
    references: dict[str, set[str]] = field(default_factory=dict)
    live: set[str] = field(default_factory=set)
    sizes: dict[str, int] = field(default_factory=lambda: {A: 100, B: 200})
    calls: list[str] = field(default_factory=list)
    marks: list[tuple[str, bool]] = field(default_factory=list)
    weighed: list[set[str]] = field(default_factory=list)
    deleted: list[str] = field(default_factory=list)

    def forget_path_info(self, path: str) -> None:
        return None

    async def execute(self, request: Any, **_kwargs: Any) -> Any:
        self.calls.append(type(request).__name__)
        self.marks.append((type(request).__name__, marking()))
        if isinstance(request, QueryAllValidPathsRequest):
            return QueryAllValidPathsResponse(paths={StorePath(path) for path in (A, B) if path not in self.deleted})
        if isinstance(request, QueryClosureRequest):
            if not self.answers_closure:
                return QueryClosureResponse(paths=set())
            valid = {str(path) for path in request.paths} & set(self.sizes)
            closed = valid.union(*(self.references.get(path, set()) for path in valid))
            return QueryClosureResponse(paths={StorePath(path) for path in closed})
        if isinstance(request, QueryPathInfosRequest):
            return QueryPathInfosResponse(
                infos=[
                    _weighed(str(path), self.sizes[str(path)], self.references.get(str(path), set()))
                    for path in request.paths
                ]
            )
        raise AssertionError(f"unexpected request {type(request).__name__}")

    @property
    def db(self) -> Any:
        return self

    async def query_referrer_closure(self, seeds: set[str]) -> set[str]:
        """The seeds, and what refers to one of them: two paths have no longer chain."""
        return set(seeds) | {path for path, references in self.references.items() if references & seeds}

    async def query_weights(self, paths: set[str]) -> dict[str, tuple[int, int | None]]:
        """`B` is old and big, `A` is fresh and small: `B` leads at any pressure.

        Equal ages tie-break by path string, and a fresh tmpfs reports
        usage zero, so uniform timestamps would order by name instead of
        weight. The split timestamps keep the weight order total.
        """
        self.weighed.append(set(paths))
        now = int(time.time())
        return {path: (self.sizes[path], now if path == A else 0) for path in paths & self.sizes.keys()}

    async def retire_idle_connections(self) -> int:
        return 0

    async def probe(self) -> None:
        return None

    async def delete_dead(self, paths: list[str], on_delete: Any = None) -> DeadDeleted:
        self.deleted.extend(paths)
        if on_delete is not None:
            for path in paths:
                await on_delete(path, self.sizes[path])
        return DeadDeleted(frozenset(paths), sum(self.sizes[path] for path in paths), False)

    async def call(self, request: Any, **_kwargs: Any) -> Any:
        self.calls.append(f"call:{type(request).__name__}")
        if request.action == GCAction.RETURN_LIVE:
            return _Deleted({StorePath(path) for path in self.live})
        self.deleted.extend(str(path) for path in request.paths_to_delete)
        return _Deleted(
            set(request.paths_to_delete), bytes_freed=sum(self.sizes[str(p)] for p in request.paths_to_delete)
        )


@dataclass
class _Deleted:
    paths_deleted: set[Any]
    bytes_freed: int = 0


@dataclass
class FakeCache:
    """A substituter holding every path, so the plan drops the whole store."""

    gc_defer: bool = True
    store_id: str = "upstream"
    want_mass_query: bool = False

    query_valid_paths = valid_over_execute

    async def execute(self, request: Any, **_kwargs: Any) -> Any:
        if not isinstance(request, QueryValidPathsRequest):
            raise AssertionError(f"unexpected request {type(request).__name__}")
        return QueryValidPathsResponse(paths=set(request.paths))


@dataclass
class FakeContext:
    local: FakeLocal
    gc_activity: GCActivity = field(default_factory=GCActivity)

    @property
    def local_store(self) -> Any:
        return self.local

    @property
    def stores(self) -> dict[str, Any]:
        return {"local": self.local, "upstream": FakeCache()}

    cold_store: ClassVar[None] = None

    failed_starts: dict[str, Any] = field(default_factory=dict)

    def started(self, store: object) -> bool:
        del store
        return True


class FakeClient:
    """A downstream client collecting the streamed lines."""

    def __init__(self) -> None:
        self.sent: list[str] = []

    async def send(self, msg: Any) -> None:
        self.sent.append(msg.text)


def _collector(tmp_path: Path, **kwargs: Any) -> tuple[Collector, FakeLocal, Path]:
    state_dir = tmp_path / "state"
    (state_dir / "temproots").mkdir(parents=True)
    local = FakeLocal(layout=FakeLayout(state_dir=state_dir), **kwargs)
    return Collector(FakeContext(local=local)), local, state_dir  # type: ignore[arg-type]  # fakes


def _texts(resp: Any) -> list[str]:
    return [str(msg.text) for msg in resp.logs.messages]


@pytest.mark.anyio
async def test_a_fresh_temproot_vetoes_its_path(tmp_path: Path) -> None:
    """A living root read just now spares its path, and says so on the wire."""
    collector, local, state_dir = _collector(tmp_path)
    # NUL-terminated, the way Nix writes temp files (`gc.cc:163`), and held
    # by a living owner: an unlocked file is stale (`gc.cc:193`), and the
    # pass under test reaps those instead of vetoing them.
    with live_temp_root(state_dir, "99", f"{A}\x00".encode()):
        resp = await collector.run(PynixdGCAction.DRY_RUN)

    assert {str(path) for path in resp.store_paths} == {B}
    assert local.deleted == []
    assert any("volatile veto" in text and "spared 1" in text for text in _texts(resp))


@pytest.mark.anyio
async def test_an_unanswerable_closure_falls_back_to_the_seeds(tmp_path: Path) -> None:
    """No closure feature still spares the roots themselves, never nothing."""
    collector, _local, state_dir = _collector(tmp_path, answers_closure=False)
    # Held by a living owner, as above: the veto must see the root alive.
    with live_temp_root(state_dir, "99", f"{A}\x00".encode()):
        resp = await collector.run(PynixdGCAction.DRY_RUN)

    assert {str(path) for path in resp.store_paths} == {B}


@pytest.mark.anyio
async def test_a_path_that_a_spared_root_refers_to_stays(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Only the seed `A` is spared, and `B` cannot go while `A` refers to it."""
    _readings(monkeypatch, (80, 100))
    collector, local, state_dir = _collector(
        tmp_path, answers_closure=False, gc_target_usage=0.5, sizes={A: 30, B: 30}, references={A: {B}}
    )
    with live_temp_root(state_dir, "99", f"{A}\x00".encode()):
        planned = await collector.run(PynixdGCAction.DRY_RUN)
        await collector.run(PynixdGCAction.EXECUTE)

    assert (planned.store_paths, planned.would_take) == (set(), 0)
    assert local.deleted == []


@pytest.mark.anyio
async def test_an_invalid_seed_keeps_the_rest_of_the_closure(tmp_path: Path) -> None:
    """An in-flight build's output is not valid yet; its neighbours' closure still counts.

    The temp root names `A`, which references `B`, and an output that is
    not registered yet. The daemon answers `A`'s closure and drops the
    unknown seed, and that answer spares `B` as well.
    """
    collector, _local, state_dir = _collector(tmp_path, references={A: {B}})
    pending = "/nix/store/22222222222222222222222222222222-pending"
    with live_temp_root(state_dir, "99", f"{A}\x00{pending}\x00".encode()):
        resp = await collector.run(PynixdGCAction.DRY_RUN)

    assert resp.store_paths == set()


@pytest.mark.anyio
async def test_gc_bookkeeping_queries_do_not_mark_the_judged(tmp_path: Path) -> None:
    """Weighing and keep-closure name dead candidates; marking them would freshen the judged.

    Weighing reads the database and sends the store no request at all.

    A dry-run must not move what it measures: the paths a pass weighs and
    closes over are under judgment, and recording them as referenced would
    keep every candidate fresh for ever. The veto keeps its marks --
    volatile seeds are live roots, and recording last-seen-live is what
    the access table is for.
    """
    collector, local, state_dir = _collector(tmp_path)
    with live_temp_root(state_dir, "99", f"{A}\x00".encode()):
        await collector.run(PynixdGCAction.DRY_RUN)

    assert "QueryPathInfosRequest" not in local.calls
    closure_marks = sorted(mark for name, mark in local.marks if name == "QueryClosureRequest")
    assert closure_marks == [False, True]


@pytest.mark.anyio
async def test_limit_takes_the_weight_order_head(tmp_path: Path) -> None:
    """One path when asked for one: the heavier of the two, first."""
    collector, local, _state_dir = _collector(tmp_path)
    client = FakeClient()

    with entered(Session(client=client)):  # type: ignore[arg-type]  # fake client
        resp = await collector.run(PynixdGCAction.EXECUTE, limit=1)

    assert {str(path) for path in resp.store_paths} == {B}
    assert local.deleted == [B]
    assert sum(text.startswith("volatile veto") for text in client.sent) == 1
    assert f"deleting '{B}'" in client.sent
    assert f"deleting '{A}'" not in client.sent
    # Each line reaches the client once: the response is written to the same stream.
    assert _texts(resp) == []


@pytest.mark.anyio
async def test_a_long_delete_says_how_far_it_is(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A pass that deletes for minutes is not silent, and the state report shows it (nixidae/nixidae#2016)."""
    monkeypatch.setattr(gc_module, "PROGRESS_SECONDS", 0.0)
    collector, local, _state_dir = _collector(tmp_path)
    seen: list[tuple[str, int | None, int]] = []

    class Watching(FakeClient):
        async def send(self, msg: Any) -> None:
            await super().send(msg)
            (run,) = collector.ctx.gc_activity.running
            seen.append((run.phase, run.batch, run.batch_done))

    client = Watching()
    with entered(Session(client=client)):  # type: ignore[arg-type]  # fake client
        resp = await collector.run(PynixdGCAction.EXECUTE)

    assert local.deleted == [B, A]
    assert "deleted 1 of 2 paths so far, 0.2 KiB" in client.sent
    assert "deleted 2 of 2 paths so far, 0.3 KiB" in client.sent
    assert (GCPhase.PLANNING, None, 0) in seen
    assert (GCPhase.DELETING, 2, 1) in seen
    activity = collector.ctx.gc_activity
    assert activity.running == []
    assert activity.last is not None
    assert (activity.last.paths, activity.last.bytes, activity.last.error) == (2, resp.bytes, None)


@pytest.mark.anyio
async def test_a_dry_run_is_not_the_last_pass(tmp_path: Path) -> None:
    """The state report's last pass is the last one that could delete."""
    collector, _local, _state_dir = _collector(tmp_path)

    await collector.run(PynixdGCAction.DRY_RUN)

    assert collector.ctx.gc_activity.last is None


@pytest.mark.anyio
async def test_a_failed_pass_is_the_last_one_with_its_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    collector, _local, _state_dir = _collector(tmp_path)

    async def broken(*_args: Any) -> DeadDeleted:
        raise RuntimeError("the disk is gone")

    monkeypatch.setattr(FakeLocal, "delete_dead", broken)
    with pytest.raises(RuntimeError, match="the disk is gone"):
        await collector.run(PynixdGCAction.EXECUTE)

    activity = collector.ctx.gc_activity
    assert activity.running == []
    assert activity.last is not None
    assert activity.last.error == "RuntimeError: the disk is gone"


@pytest.mark.anyio
async def test_target_usage_override_wins_over_the_store(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The store says fuller-than-full (nothing), the call says half (one).

    Disk usage is mocked: a fresh tmpfs reports zero used, which already
    meets every positive target and would make the override unobservable.
    Thirty bytes a path against eighty of a hundred needs exactly one.

    The override narrows execute passes only: a dry-run answers the whole
    plan under either bound, so an under-target disk does not read as
    clean (#73).
    """
    collector, local, _state_dir = _collector(tmp_path, gc_target_usage=0.9, sizes={A: 30, B: 30})
    monkeypatch.setattr(GarbagePlanner, "disk_usage", lambda _self: (80 - 30 * len(local.deleted), 100))

    assert {str(path) for path in (await collector.run(PynixdGCAction.DRY_RUN)).store_paths} == {A, B}

    assert (await collector.run(PynixdGCAction.EXECUTE)).store_paths == set()

    resp = await collector.run(PynixdGCAction.EXECUTE, target_usage=0.5)

    assert {str(path) for path in resp.store_paths} == {B}
    assert local.deleted == [B]


def _readings(monkeypatch: pytest.MonkeyPatch, *usages: tuple[int, int]) -> list[str]:
    """Disk readings in order, the last one repeating; returns the log of syncs."""
    queue = list(usages)
    syncs: list[str] = []

    def reading(_local: Any) -> tuple[int, int]:
        return queue.pop(0) if len(queue) > 1 else queue[0]

    monkeypatch.setattr(GarbagePlanner, "disk_usage", reading)

    async def sync(_self: GarbagePlanner) -> None:
        syncs.append("sync")

    monkeypatch.setattr(GarbagePlanner, "sync", sync)
    return syncs


@pytest.mark.anyio
async def test_a_pass_that_frees_less_than_counted_plans_again_from_the_settled_reading(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """30 bytes counted freed 5 on disk: the next pass plans from 75, and the run syncs once per pass.

    Readings: the run's, then per pass the one ahead of the deletes and the
    settled one. `B` alone reaches the target by count; the settled reading
    says the disk is still over, so the next pass takes `A` as well. The
    third plan is empty and deletes nothing, so no third sync follows.
    """
    syncs = _readings(monkeypatch, (80, 100), (80, 100), (75, 100), (75, 100), (70, 100))
    collector, local, _state_dir = _collector(tmp_path, gc_target_usage=0.5, sizes={A: 30, B: 30})

    resp = await collector.run(PynixdGCAction.EXECUTE)

    assert local.deleted == [B, A]
    assert {str(path) for path in resp.store_paths} == {A, B}
    assert syncs == ["sync", "sync"]


@pytest.mark.anyio
@pytest.mark.parametrize("passes", [1, 2])
async def test_passes_that_free_nothing_on_disk_end_the_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, passes: int
) -> None:
    """A snapshot holds the blocks: the run says so and stops instead of emptying the plan."""
    monkeypatch.setattr(gc_module, "_FRUITLESS_PASSES", passes)
    syncs = _readings(monkeypatch, (80, 100))
    collector, local, _state_dir = _collector(tmp_path, gc_target_usage=0.5, sizes={A: 30, B: 30})

    resp = await collector.run(PynixdGCAction.EXECUTE)

    assert local.deleted == [B, A][:passes]
    assert syncs == ["sync"] * passes
    assert _texts(resp)[-1].startswith(f"usage 0.800 did not fall in the last {passes} passes")


@pytest.mark.anyio
async def test_a_settled_disk_under_target_ends_the_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The reading that ends the run is logged: it is the evidence the pass reached its target."""
    syncs = _readings(monkeypatch, (80, 100), (80, 100), (40, 100))
    collector, local, _state_dir = _collector(tmp_path, gc_target_usage=0.5, sizes={A: 30, B: 30})

    with structlog.testing.capture_logs() as logs:
        await collector.run(PynixdGCAction.EXECUTE)

    assert local.deleted == [B]
    assert syncs == ["sync"]
    settled = [entry for entry in logs if entry["event"] == "gc_settled"]
    assert [(entry["freed"], entry["usage"]) for entry in settled] == [(40, 0.4)]


@pytest.mark.anyio
async def test_a_writer_that_outran_one_pass_does_not_end_the_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """On dynhetz such a run ended with 142000 paths left to take, and the store stayed over its target for an hour."""
    syncs = _readings(monkeypatch, (80, 100), (80, 100), (82, 100), (82, 100), (45, 100))
    collector, local, _state_dir = _collector(tmp_path, gc_target_usage=0.5, sizes={A: 30, B: 40})

    with structlog.testing.capture_logs() as logs:
        await collector.run(PynixdGCAction.EXECUTE)

    assert local.deleted == [B, A]
    assert syncs == ["sync", "sync"]
    assert [entry["usage"] for entry in logs if entry["event"] == "gc_settled"] == [0.82, 0.45]
    assert not [entry for entry in logs if entry["event"] == "gc_freed_nothing"]


def _one_at_a_time(monkeypatch: pytest.MonkeyPatch, freed: int) -> list[float]:
    """A disk so slow that a pass counts one path, of *freed* bytes, in its time; returns the times it had."""
    allowed: list[float] = []

    def take(_self: Any, ordered: list[str], _need: int, seconds: float) -> tuple[list[str], int]:
        allowed.append(seconds)
        return ordered[:1], freed

    monkeypatch.setattr(GarbagePlanner, "take_until_freed", take)
    return allowed


@pytest.mark.anyio
async def test_a_pass_deletes_what_it_counted_in_its_time_and_the_run_goes_on(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """On dynhetz a pass counted for 9 minutes before a full disk got its first byte back (nixidae/nixidae#2353).

    Two passes of 10 bytes with no fall do not end a run that needs 30: other programs can write as much meanwhile.
    """

    def counted_again(_self: Any, _paths: Any) -> int:
        raise AssertionError("the pass has counted these files")

    allowed = _one_at_a_time(monkeypatch, freed=10)
    monkeypatch.setattr(GarbagePlanner, "space_of", counted_again)
    syncs = _readings(monkeypatch, (80, 100))
    collector, local, _state_dir = _collector(tmp_path, gc_target_usage=0.5, sizes={A: 30, B: 30})

    with structlog.testing.capture_logs() as logs:
        resp = await collector.run(PynixdGCAction.EXECUTE)

    assert local.deleted == [B, A]
    assert resp.bytes == 20
    assert syncs == ["sync", "sync"]
    assert set(allowed) == {gc_module.MEASURE_SECONDS}
    assert "gc_freed_nothing" not in {entry["event"] for entry in logs}
    passes = [entry["seconds"].keys() for entry in logs if entry["event"] == "gc_pass_done"]
    assert passes == [{GCPhase.PLANNING, GCPhase.MEASURING, GCPhase.DELETING}] * 2


@pytest.mark.anyio
@pytest.mark.parametrize(("action", "limit"), [(PynixdGCAction.DRY_RUN, None), (PynixdGCAction.EXECUTE, 2)])
async def test_a_run_of_one_pass_counts_to_the_end(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, action: PynixdGCAction, limit: int | None
) -> None:
    allowed = _one_at_a_time(monkeypatch, freed=10)
    _readings(monkeypatch, (80, 100))
    collector, _local, _state_dir = _collector(tmp_path, gc_target_usage=0.5, sizes={A: 30, B: 30})

    await collector.run(action, limit=limit)

    assert allowed == [math.inf]


@pytest.mark.anyio
async def test_an_execute_pass_under_target_weighs_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A disk at its target takes nothing, so the pass returns before weighing the plan.

    The dry-run beside it still weighs and answers the whole plan (#73).
    """
    monkeypatch.setattr(GarbagePlanner, "disk_usage", lambda _self: (80, 100))
    collector, local, _state_dir = _collector(tmp_path, gc_target_usage=0.8)

    resp = await collector.run(PynixdGCAction.EXECUTE)

    assert resp.store_paths == set()
    assert local.weighed == []
    assert local.deleted == []
    assert {str(path) for path in (await collector.run(PynixdGCAction.DRY_RUN)).store_paths} == {A, B}
    assert local.weighed == [{A, B}]


@pytest.mark.anyio
async def test_a_target_without_a_reading_deletes_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The bound is gone, not the target: a pass without one took its whole plan. The dry run says the same."""
    monkeypatch.setattr(GarbagePlanner, "disk_usage", lambda _self: None)
    collector, local, _state_dir = _collector(tmp_path, gc_target_usage=0.5, sizes={A: 30, B: 30})

    foretold = await collector.run(PynixdGCAction.DRY_RUN)
    resp = await collector.run(PynixdGCAction.EXECUTE)

    assert (len(foretold.store_paths), foretold.would_take, foretold.would_free) == (2, 0, 0)
    assert resp.store_paths == set()
    assert local.deleted == []


@pytest.mark.anyio
async def test_without_a_target_no_reading_is_needed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(GarbagePlanner, "disk_usage", lambda _self: None)
    collector, local, _state_dir = _collector(tmp_path, sizes={A: 30, B: 30})

    await collector.run(PynixdGCAction.EXECUTE)

    assert set(local.deleted) == {A, B}


@pytest.mark.anyio
async def test_a_dry_run_over_target_foretells_the_execute(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """80 of 100 against 0.5: both paths may go, `B` alone reaches the target, and `B` is what goes."""
    _readings(monkeypatch, (80, 100), (80, 100), (80, 100), (50, 100))
    collector, local, _state_dir = _collector(tmp_path, gc_target_usage=0.5, sizes={A: 30, B: 30})

    planned = await collector.run(PynixdGCAction.DRY_RUN)
    assert local.deleted == []
    done = await collector.run(PynixdGCAction.EXECUTE)

    assert {str(path) for path in planned.store_paths} == {A, B}
    assert (planned.would_take, planned.would_free, planned.may_execute) == (1, 30, True)
    assert local.deleted == [B]
    assert (len(done.store_paths), done.bytes) == (planned.would_take, planned.would_free)


@pytest.mark.anyio
async def test_the_bytes_of_a_referrer_count_toward_the_target(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """`B` leads by weight and `A` refers to it, so `A` goes first, and its 30 bytes reach the target alone."""
    _readings(monkeypatch, (80, 100), (80, 100), (80, 100), (50, 100))
    collector, local, _state_dir = _collector(tmp_path, gc_target_usage=0.5, sizes={A: 30, B: 30}, references={A: {B}})

    planned = await collector.run(PynixdGCAction.DRY_RUN)
    await collector.run(PynixdGCAction.EXECUTE)

    assert (planned.would_take, planned.would_free) == (1, 30)
    assert local.deleted == [A]


@pytest.mark.anyio
async def test_a_referrer_too_small_for_the_target_takes_its_reference_along(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _readings(monkeypatch, (80, 100), (80, 100), (80, 100), (40, 100))
    collector, local, _state_dir = _collector(tmp_path, gc_target_usage=0.5, sizes={A: 10, B: 30}, references={A: {B}})

    planned = await collector.run(PynixdGCAction.DRY_RUN)
    await collector.run(PynixdGCAction.EXECUTE)

    assert (planned.would_take, planned.would_free) == (2, 40)
    assert local.deleted == [A, B]


@pytest.mark.anyio
async def test_a_dry_run_without_a_target_foretells_the_whole_plan(tmp_path: Path) -> None:
    collector, _local, _state_dir = _collector(tmp_path)

    planned = await collector.run(PynixdGCAction.DRY_RUN)

    assert (planned.would_take, planned.would_free, planned.has_target) == (2, 300, False)


@pytest.mark.anyio
async def test_bounds_below_zero_are_refused(tmp_path: Path) -> None:
    collector, _local, _state_dir = _collector(tmp_path)

    with pytest.raises(ValueError, match="not a count"):
        await collector.run(PynixdGCAction.DRY_RUN, limit=-1)
    with pytest.raises(ValueError, match="not one"):
        await collector.run(PynixdGCAction.DRY_RUN, target_usage=0.0)
