"""A pass that cannot read something deletes less, never more: each read that fails, one at a time.

The fakes are `test_gc_run_options`': a store of two paths that a substituter holds, so a pass that reads
everything deletes both. That is the control of every test here.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest

from nix_daemon_protocol.query_path_infos import QueryPathInfosRequest, QueryPathInfosResponse
from pynixd import gc
from pynixd.daemon_extensions import PynixdGCAction
from pynixd.exceptions import CacheFault
from pynixd.store.abilities import DeadDeleted
from pynixd_store.database import DatabaseError
from pynixd_store.gc import GarbagePlanner
from tests.unit.test_gc_run_options import A, B, FakeLocal, _collector, _readings, _texts

if TYPE_CHECKING:
    from pathlib import Path

    from pynixd_store.store_layout import StoreLayout

EXECUTE = PynixdGCAction.EXECUTE


@pytest.fixture(autouse=True)
def _nar_bound(monkeypatch: pytest.MonkeyPatch) -> None:
    """The fake store has no files to count, so a bound falls back to NAR sizes."""
    monkeypatch.setattr(GarbagePlanner, "take_until_freed", lambda *_args: None)


async def _refuse(*_args: object, **_kwargs: object) -> Any:
    raise DatabaseError("server closed the connection unexpectedly")


async def _unknown(*_args: object, **_kwargs: object) -> None:
    return None


async def test_a_pass_that_reads_everything_deletes_both(tmp_path: Path) -> None:
    collector, local, _state_dir = _collector(tmp_path)
    await collector.run(EXECUTE)
    assert set(local.deleted) == {A, B}


@pytest.mark.parametrize("answer", [_refuse, _unknown])
@pytest.mark.parametrize("read", ["query_weights", "query_referrer_closure"])
async def test_a_database_that_does_not_answer_deletes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, read: str, answer: Any
) -> None:
    """`limit` cuts the plan, so the batch needs its referrers again; the whole plan does not ask."""
    collector, local, _state_dir = _collector(tmp_path)
    monkeypatch.setattr(FakeLocal, read, answer)

    resp = await collector.run(EXECUTE, limit=1)

    assert resp.store_paths == set()
    assert local.deleted == []


@pytest.mark.parametrize(
    "read", ["query_all_valid_paths", "query_paths_not_referenced_since", "query_referrer_closure"]
)
async def test_the_age_rule_without_an_answer_deletes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, read: str
) -> None:
    collector, local, _state_dir = _collector(tmp_path, gc_max_age=60)

    async def stale(_self: FakeLocal, _max_age: int) -> set[str]:
        return {A, B}

    monkeypatch.setattr(FakeLocal, "query_paths_not_referenced_since", stale, raising=False)
    plan = await collector.plan()
    assert {str(path) for path in plan} == {A, B}, "the control plans nothing, so the test shows nothing"

    monkeypatch.setattr(FakeLocal, read, _refuse)
    resp = await collector.run(EXECUTE)

    assert resp.store_paths == set()
    assert local.deleted == []


@pytest.mark.parametrize("incomplete", [False, True])
async def test_references_that_do_not_all_answer_order_no_delete(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, incomplete: bool
) -> None:
    """A referrer the order does not know would go after its reference, and the store would refuse the batch."""
    collector, local, _state_dir = _collector(tmp_path)
    execute = FakeLocal.execute

    async def answers(self: FakeLocal, request: Any, **kwargs: Any) -> Any:
        if not isinstance(request, QueryPathInfosRequest):
            return await execute(self, request, **kwargs)
        if not incomplete:
            raise DatabaseError("server closed the connection unexpectedly")
        return QueryPathInfosResponse(infos=(await execute(self, request, **kwargs)).infos[:1])

    monkeypatch.setattr(FakeLocal, "execute", answers)
    await collector.run(EXECUTE)

    assert local.deleted == []


async def test_a_plan_the_database_refuses_midway_deletes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    collector, local, _state_dir = _collector(tmp_path)
    monkeypatch.setattr(gc._MemoryPlan, "order_batch", _refuse)

    resp = await collector.run(EXECUTE)

    assert resp.store_paths == set()
    assert local.deleted == []


async def test_a_reading_lost_after_the_first_pass_ends_the_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The first pass deletes `B`. Without a settled reading nothing says whether `A` must go too."""
    _readings(monkeypatch, (80, 100))
    collector, local, _state_dir = _collector(tmp_path, gc_target_usage=0.5, sizes={A: 30, B: 30})
    monkeypatch.setattr(GarbagePlanner, "settled_usage", _unknown)

    resp = await collector.run(EXECUTE)

    assert local.deleted == [B]
    assert {str(path) for path in resp.store_paths} == {B}


async def test_a_collection_that_stops_reports_what_went(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async def half(_self: FakeLocal, paths: list[str], _on_delete: Any = None) -> DeadDeleted:
        return DeadDeleted(frozenset(paths[:1]), 0, True)

    collector, _local, _state_dir = _collector(tmp_path)
    monkeypatch.setattr(FakeLocal, "delete_dead", half)

    resp = await collector.run(EXECUTE)

    assert {str(path) for path in resp.store_paths} == {B}
    assert "the collection stopped at an error; the next pass takes what it left" in _texts(resp)
    assert "kept 1 paths that a root, a referrer or a client still needs" in _texts(resp)


class _Tier:
    """A cold tier whose record covers *held*; `missing` answers *gone*, or raises it."""

    def __init__(self, held: set[str], gone: set[str] | CacheFault) -> None:
        self.held = held
        self.gone = gone
        self.cold = SimpleNamespace(store_id="cold", gc_cold_verify=True, gc_defer=False)

    async def covered(self, paths: set[str]) -> set[str]:
        return self.held & set(paths)

    async def missing(self, _paths: list[str]) -> set[str]:
        if isinstance(self.gone, CacheFault):
            raise self.gone
        return self.gone


@pytest.mark.parametrize(
    ("gone", "said"),
    [
        (CacheFault("no answer"), "the cold tier could not answer for its paths: this pass deletes nothing"),
        ({A}, "the cold tier no longer holds 1 recorded paths: this pass deletes nothing"),
        (set(), None),
    ],
)
async def test_a_bucket_that_may_have_lost_the_last_copy_stops_the_pass(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, gone: Any, said: str | None
) -> None:
    collector, local, _state_dir = _collector(tmp_path)
    tier = _Tier({A, B}, gone)
    monkeypatch.setattr(gc, "cold_tier_of", lambda _ctx: tier)
    monkeypatch.setattr(type(collector.ctx), "stores", {"local": local, "cold": tier.cold})

    resp = await collector.run(EXECUTE)

    assert set(local.deleted) == ({A, B} if said is None else set())
    assert said is None or said in _texts(resp)


@pytest.mark.parametrize("answers", [True, False])
async def test_the_age_rule_keeps_what_the_tier_does_not_hold_with_its_closure(
    tmp_path: Path, *, answers: bool
) -> None:
    """`A` refers to `B`, and only `B` is held: `A` stays, so `B` does. A closure without its seeds plans nothing."""
    collector, local, _state_dir = _collector(tmp_path, references={A: {B}}, answers_closure=answers)
    planned = set(await local.query_all_valid_paths())

    kept = await collector._covered_part(cast("Any", local), planned, cast("Any", _Tier({B}, set())))

    assert kept == set()


async def test_the_age_rule_takes_a_held_referrer_of_an_unheld_path(tmp_path: Path) -> None:
    collector, local, _state_dir = _collector(tmp_path, references={A: {B}})
    planned = set(await local.query_all_valid_paths())

    one = await collector._covered_part(cast("Any", local), planned, cast("Any", _Tier({A}, set())))
    every = await collector._covered_part(cast("Any", local), planned, cast("Any", _Tier({A, B}, set())))

    assert ({str(path) for path in one}, {str(path) for path in every}) == ({A}, {A, B})


class _Database:
    """A database without pynixd's queries."""


@pytest.mark.parametrize("database", [_Database(), None])
async def test_a_store_without_pynixd_s_tables_answers_no_read(database: object) -> None:
    planner = GarbagePlanner(None, database)

    assert await planner.weigh({A}) is None
    assert await planner.weigh(set()) == {}
    assert await planner.stale_since(60) is None
    assert await planner.referrer_closure({A}) is None
    assert await planner.close_batch([A], {A}) == []
    assert await planner.live() is None
    assert planner.volatile_roots() == set()


async def test_a_store_directory_that_cannot_be_read_has_no_usage_and_no_device(tmp_path: Path) -> None:
    """An unmounted store directory. The commit before a settled reading fails too, and only the reading matters."""
    layout = cast("StoreLayout", SimpleNamespace(real_store_dir=tmp_path / "unmounted"))
    planner = GarbagePlanner(layout, None)

    assert await planner.usage() is None
    assert await planner.settled_usage() is None
    assert planner.device() is None


async def test_a_store_without_a_directory_has_no_usage_and_no_device() -> None:
    planner = GarbagePlanner(None, None)

    assert await planner.settled_usage() is None
    assert planner.device() is None
    assert await planner.take_to_free([A], 1) is None
    assert await planner.space_of([A]) is None


async def test_a_seed_with_a_live_referrer_leaves_the_batch_and_the_rest_stays() -> None:
    class Database:
        async def query_referrer_closure(self, seeds: set[str]) -> set[str]:
            return seeds | ({"/nix/store/live"} if A in seeds else set())

    assert await GarbagePlanner(None, Database()).close_batch([A, B], {A, B}) == [B]
