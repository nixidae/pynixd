"""What a small build waits for, played on a virtual clock. nixidae/nixidae#1813, nixidae/nixidae#2336.

A wait of 0 s is a start in the pass that the build's arrival runs.
"""

from __future__ import annotations

from dataclasses import replace
from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID
from pynixd.config import PressureSettings
from pynixd.pressure import BuildLimit
from pynixd.small_lane import lane_slots
from tests._conftest.simulation import DYNHETZ_RANKING, GIB, MIB, OTHER, Machine, Simulation, Work

if TYPE_CHECKING:
    from tests._conftest.simulation import Ran

COMPILES = Work("m-compile", seconds=120.0, peak_bytes=2 * GIB).times(40)
"""One client's compiles: 16 run, and the rest wait behind them."""
BUSY = Machine(cpu_some=lambda _now: 80.0, memory_bytes=256 * GIB)
"""Every core has work: CPU pressure keeps the build limit at 16, one build a core."""
LANE = 2
"""The slots for small builds beside the build limit, on 16 cores."""


def _waits(ran: dict[str, Ran], prefix: str) -> list[float]:
    return [one.waited for name, one in ran.items() if name.startswith(prefix)]


def _most_over_the_limit(ran: dict[str, Ran]) -> int:
    return max(one.beside + 1 - one.limit for one in ran.values() if one.started is not None)


@pytest.mark.parametrize("name", ["a-small", "z-small"])
async def test_a_lone_small_build_waits_for_no_compile(monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    """Whatever its name: the queue goes by name, so one after `m-compile` waited for each waiting compile too."""
    sim = Simulation(monkeypatch, BUSY)

    ran = await sim.run([*COMPILES, Work(name, 1.0, arrives=30.0, client=2)], until=400)

    assert ran[name].waited == 0.0, dict(ran[name].held_by)


async def test_min_schedule_score_keeps_small_builds_off_a_busy_machine_too(monkeypatch: pytest.MonkeyPatch) -> None:
    """The operator asked for no build there, and the lane is no way around it."""
    busy = replace(BUSY, cpu_some=lambda now: 80.0 if now > 5 else 0.0)
    sim = Simulation(monkeypatch, busy, ranking=DYNHETZ_RANKING.model_copy(update={"min_schedule_score": -100.0}))

    ran = await sim.run([*COMPILES, Work("a-small", 1.0, arrives=30.0, client=2)], until=100)

    assert set(ran["a-small"].held_by) == {"no store is a candidate now"}


async def test_the_lane_goes_by_the_cores_of_the_host(monkeypatch: pytest.MonkeyPatch) -> None:
    """`build_cores` limits one build, and says nothing of how many fit."""
    sim = Simulation(monkeypatch, BUSY)
    sim.store.cores = 4

    assert lane_slots(sim.store) == 1  # no sample yet
    await sim.run([], until=0)

    assert lane_slots(sim.store) == LANE


async def test_the_clients_own_max_jobs_still_holds_its_small_build(monkeypatch: pytest.MonkeyPatch) -> None:
    sim = Simulation(monkeypatch, BUSY, max_jobs={1: 8})

    ran = await sim.run([*COMPILES, Work("a-small", 1.0, arrives=30.0, client=1)], until=400)

    assert ran["a-small"].waited == pytest.approx(90.0)
    assert set(ran["a-small"].held_by) == {"the local slot is full, and no other candidate has room"}


@pytest.mark.parametrize(("ceiling", "beside"), [(16, 0), (17, 1)])
async def test_the_lane_starts_no_build_above_the_stores_maximum(
    monkeypatch: pytest.MonkeyPatch, ceiling: int, beside: int
) -> None:
    """A remote store has one connection for each build it declares: one more would only wait there for one."""
    sim = Simulation(monkeypatch, replace(BUSY, ceiling=ceiling))
    small = Work("a-small", 20.0, arrives=30.0, client=2, expected_seconds=1.0).times(LANE)

    ran = await sim.run([*COMPILES, *small], until=100)

    assert _waits(ran, "a-small").count(0.0) == beside
    assert max(one.beside + 1 for one in ran.values() if one.started is not None) == ceiling


async def test_a_flood_of_small_builds_waits_for_itself_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    sim = Simulation(monkeypatch, BUSY)
    flood = Work("a-flood", 1.0, arrives=10.0, client=2).times(100)

    ran = await sim.run([*COMPILES, *flood, Work("z-lone", 1.0, arrives=20.0, client=3)], until=400)

    assert max(_waits(ran, "a-flood")) <= len(flood) / LANE
    # First come, first served: the lone build came after the flood.
    assert ran["z-lone"].waited <= len(flood) / LANE
    assert _most_over_the_limit(ran) <= LANE


async def test_small_builds_cost_the_large_ones_no_slot(monkeypatch: pytest.MonkeyPatch) -> None:
    """A small build beside the limit must not count against it, or a stream of them keeps each freed slot shut."""
    alone = await Simulation(monkeypatch, BUSY).run(COMPILES, until=400)
    sim = Simulation(monkeypatch, BUSY)
    # Named after the compiles, so none takes a normal slot from one that waits. One runs whenever a compile ends.
    stream = Work("z-stream", 1.0, arrives=10.5, client=2).times(200, every=1.0)

    ran = await sim.run([*COMPILES, *stream], until=400)

    assert _waits(ran, "m-compile") == _waits(alone, "m-compile")
    assert {limit for _, limit in sim.limits} == {16}


async def test_a_wrong_prediction_gives_the_way_back(monkeypatch: pytest.MonkeyPatch) -> None:
    """Two builds expected at 2 s take 100 s. The next small build waits until they count as large ones."""
    sim = Simulation(monkeypatch, BUSY)
    wrong = Work("a-wrong", 100.0, arrives=10.0, client=2, expected_seconds=2.0).times(LANE)
    later = Work("z-small", 1.0, arrives=20.0, client=3)

    ran = await sim.run([*COMPILES, *wrong, later], until=400)

    assert _waits(ran, "a-wrong") == [0.0, 0.0]
    assert ran["z-small"].waited <= 20.0
    # They ended at 110 s; at 120 s the first compiles did, and 16 more took their slots.
    assert _most_over_the_limit(ran) <= 2 * LANE


async def test_no_large_build_starts_while_wrong_predictions_fill_the_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    sim = Simulation(monkeypatch, BUSY)
    wrong = Work("a-wrong", 300.0, arrives=10.0, client=2, expected_seconds=2.0).times(LANE)

    ran = await sim.run([*COMPILES, *wrong], until=230)

    assert sum(one.started is not None for name, one in ran.items() if name.startswith("m-")) == 16 + 16 - LANE


@pytest.mark.parametrize(
    "small",
    [
        Work("a-new", 1.0, arrives=30.0, client=2, known=False),
        Work("a-long", 6.0, arrives=30.0, client=2),
        Work("a-hungry", 1.0, arrives=30.0, client=2, peak_bytes=2 * GIB),
    ],
    ids=lambda work: work.name,
)
async def test_what_is_not_small_waits_for_a_slot(monkeypatch: pytest.MonkeyPatch, small: Work) -> None:
    """No history, too long, too much memory."""
    sim = Simulation(monkeypatch, BUSY)

    ran = await sim.run([*COMPILES, small], until=400)

    assert ran[small.name].waited == pytest.approx(90.0)


async def test_small_builds_never_take_memory_that_is_not_free(monkeypatch: pytest.MonkeyPatch) -> None:
    """The compiles leave 2.5 GiB: one build of 900 MiB fits beside the headroom of 1 GiB, and two do not.

    They arrive between two samples, so for the second one the measured figure is old.
    """
    sim = Simulation(monkeypatch, Machine(cpu_some=lambda _now: 80.0, memory_bytes=50 * GIB + 512 * MIB))
    flood = Work("a-flood", 4.0, arrives=30.5, client=2, peak_bytes=900 * MIB).times(20, every=0.01)

    ran = await sim.run([*COMPILES, *flood], until=100)

    assert ran["a-flood-0000"].waited == 0.0
    assert sim.lowest_free_bytes >= DYNHETZ_RANKING.memory_headroom_bytes


STAY = Work("m-compile", seconds=120.0, peak_bytes=2 * GIB, prefer_local=True).times(40)
"""Compiles that no other store takes, so they fill the local store beside an idle builder."""


async def test_a_small_build_that_prefers_local_takes_the_lane_beside_an_idle_builder(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The local store is full and the other one is not. 2,451 such builds waited 594 min on dynhetz. #2337."""
    sim = Simulation(monkeypatch, BUSY, other_seconds=8.0)

    ran = await sim.run([*STAY, Work("z-small", 1.0, arrives=30.0, client=2, prefer_local=True)], until=60)

    assert (ran["z-small"].waited, ran["z-small"].store) == (0.0, LOCAL_STORE_ID)


@pytest.mark.parametrize(
    "large",
    [
        Work("a-long", 6.0, arrives=30.0, client=2, prefer_local=True),
        Work("a-new", 1.0, arrives=30.0, client=2, prefer_local=True, known=False),
    ],
    ids=lambda work: work.name,
)
async def test_what_prefers_local_and_is_not_small_waits_for_a_slot(
    monkeypatch: pytest.MonkeyPatch, large: Work
) -> None:
    sim = Simulation(monkeypatch, BUSY, other_seconds=8.0)

    ran = await sim.run([*STAY, large], until=400)

    assert ran[large.name].waited == pytest.approx(90.0)


async def test_a_build_that_waits_for_the_local_store_is_no_demand_for_a_machine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sim = Simulation(monkeypatch, BUSY, other_seconds=8.0)

    await sim.run([*STAY], until=30)

    assert len(sim.placer.wants_lane) == len(STAY) - 16
    assert sim.placer.held_by_pressure == set()


async def test_a_small_build_takes_the_lane_of_the_better_store(monkeypatch: pytest.MonkeyPatch) -> None:
    """The filter for room dropped the full store before its estimate counted. nixidae/nixidae#2337."""
    sim = Simulation(monkeypatch, BUSY, other_seconds=8.0)
    small = Work("a-small", 1.0, arrives=30.0, client=2).times(LANE + 3)

    ran = await sim.run([*STAY, *small], until=60)

    assert _waits(ran, "a-small") == [0.0] * len(small)
    assert [ran[one.name].store for one in small] == [LOCAL_STORE_ID] * LANE + [OTHER] * 3
    assert _most_over_the_limit({n: one for n, one in ran.items() if one.store == LOCAL_STORE_ID}) == LANE


@pytest.mark.parametrize("name", ["a-large", "a-new"])
async def test_a_build_that_is_not_small_goes_to_the_store_with_room(
    monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    sim = Simulation(monkeypatch, BUSY, other_seconds=8.0)

    ran = await sim.run([*STAY, Work(name, 6.0, arrives=30.0, client=2, known=name != "a-new")], until=60)

    assert (ran[name].waited, ran[name].store) == (0.0, OTHER)


async def test_a_small_build_goes_to_the_other_store_where_that_is_the_better_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sim = Simulation(monkeypatch, BUSY, other_seconds=0.0)
    sim.store.score_penalty = 1000.0

    ran = await sim.run([*STAY, Work("a-small", 1.0, arrives=30.0, client=2)], until=60)

    assert ran["a-small"].store == OTHER


async def test_the_clients_own_max_jobs_keeps_its_small_build_from_the_better_lane(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sim = Simulation(monkeypatch, BUSY, max_jobs={2: 8}, other_seconds=8.0)
    own = Work("b-own", seconds=120.0, client=2, prefer_local=True).times(8)

    ran = await sim.run([*STAY, *own, Work("z-small", 1.0, arrives=30.0, client=2)], until=60)

    assert ran["z-small"].store == OTHER


async def test_a_small_build_that_can_go_elsewhere_keeps_off_a_store_whose_disk_is_short(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The score hardly shows a stalled disk, and the fewer builds run there, the better the store looks."""
    sim = Simulation(monkeypatch, replace(BUSY, io_full=100.0), other_seconds=8.0)

    ran = await sim.run(
        [*STAY, Work("a-any", 1.0, arrives=30.0, client=2), Work("b-local", 1.0, arrives=30.0, prefer_local=True)],
        until=60,
    )

    assert (ran["a-any"].store, ran["b-local"].store) == (OTHER, LOCAL_STORE_ID)


@pytest.mark.parametrize(("ceiling", "there"), [(17, 0), (18, 1), (19, LANE)])
async def test_a_small_build_that_can_go_elsewhere_leaves_one_slot_below_the_maximum(
    monkeypatch: pytest.MonkeyPatch, ceiling: int, there: int
) -> None:
    """One that takes far longer than expected would keep the last slot from the builds with nowhere else to go."""
    sim = Simulation(monkeypatch, replace(BUSY, ceiling=ceiling), other_seconds=8.0)
    small = Work("a-small", 1.0, arrives=30.0, client=2).times(4)

    ran = await sim.run([*STAY, *small], until=60)

    assert [ran[one.name].store for one in small].count(LOCAL_STORE_ID) == there


@pytest.mark.parametrize(("most", "there"), [(17, 0), (18, 1)])
async def test_a_small_build_that_can_go_elsewhere_leaves_one_slot_below_the_label_of_the_node(
    monkeypatch: pytest.MonkeyPatch, most: int, there: int
) -> None:
    sim = Simulation(monkeypatch, BUSY, other_seconds=8.0)
    sim.store.node_name, sim.store.most_builds = "node", most
    small = Work("a-small", 1.0, arrives=30.0, client=2).times(4)

    ran = await sim.run([*STAY, *small], until=60)

    assert [ran[one.name].store for one in small].count(LOCAL_STORE_ID) == there


async def test_the_trace_of_a_build_in_the_better_lane_has_no_wait(monkeypatch: pytest.MonkeyPatch) -> None:
    sim = Simulation(monkeypatch, BUSY, other_seconds=8.0)

    await sim.run([*STAY, Work("a-small", 1.0, arrives=30.0, client=2)], until=60)

    (decision,) = [one for one in sim.trace.decisions if one.name == "a-small"]
    (chosen,) = [one for one in decision.candidates if one.chosen]
    assert (chosen.store_id, chosen.roomy, chosen.slot_wait_seconds) == ("local", True, 0.0)


async def test_a_small_build_does_not_go_back_to_the_store_that_failed_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """Both stores failed it, so the order between them is the score's again."""
    sim = Simulation(monkeypatch, BUSY, other_seconds=8.0)
    small = Work("a-small", 1.0, arrives=30.0, client=2, failed_on=(LOCAL_STORE_ID, OTHER))

    ran = await sim.run([*STAY, small], until=60)

    assert ran["a-small"].store == OTHER


@pytest.mark.parametrize("penalty", [0.0, 10_000.0], ids=["local-ranks-first", "local-ranks-last"])
async def test_a_build_that_prefers_local_takes_the_lane_before_it_is_sent_away(
    monkeypatch: pytest.MonkeyPatch, penalty: float
) -> None:
    """A client of another machine: the wait for a slot is over 10 delegations, so the build would go to the other store."""
    sim = Simulation(monkeypatch, BUSY, other_seconds=8.0)
    sim.expected.measured = True
    sim.store.score_penalty = penalty
    small = Work("a-small", 1.0, arrives=30.0, client=2, prefer_local=True).times(LANE + 1)

    ran = await sim.run([*STAY, *small], until=60)

    assert [ran[one.name].store for one in small] == [LOCAL_STORE_ID] * LANE + [OTHER]
    assert _waits(ran, "a-small") == [0.0] * len(small)


async def test_the_end_of_a_build_in_the_lane_is_no_slot_to_wait_for(monkeypatch: pytest.MonkeyPatch) -> None:
    """The lane gives this one nothing, and each small build there looked like a slot that is free in a second."""
    sim = Simulation(monkeypatch, BUSY, other_seconds=8.0)
    sim.expected.measured = True
    lane = Work("a-lane", 4.0, arrives=30.0, client=2, prefer_local=True).times(LANE)
    large = Work("z-large", 6.0, arrives=31.0, client=2, prefer_local=True)

    ran = await sim.run([*STAY, *lane, large], until=60)

    assert (ran["z-large"].waited, ran["z-large"].store) == (0.0, OTHER)


async def test_a_build_that_outstayed_the_lane_is_a_slot_to_wait_for(monkeypatch: pytest.MonkeyPatch) -> None:
    """After 25 s it counts against the limit, and it is past its estimate, so it may end at any time."""
    sim = Simulation(monkeypatch, BUSY, other_seconds=8.0)
    sim.expected.measured = True
    wrong = Work("a-wrong", 28.0, arrives=2.0, client=2, prefer_local=True, expected_seconds=2.0)
    large = Work("z-large", 6.0, arrives=29.0, client=2, prefer_local=True)

    ran = await sim.run([*STAY, wrong, large], until=29.5)

    assert ran["z-large"].started is None


async def test_a_small_build_that_its_client_holds_back_keeps_no_other_from_the_lane(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sim = Simulation(monkeypatch, BUSY, max_jobs={2: 8}, other_seconds=8.0)
    own = Work("b-own", seconds=120.0, client=2, prefer_local=True).times(8)
    held = Work("z-held", 1.0, arrives=20.0, client=2, prefer_local=True)

    ran = await sim.run([*STAY, *own, held, Work("a-small", 1.0, arrives=30.0, client=3)], until=60)

    assert ran["z-held"].started is None
    # It is not offered the lane that it cannot take: 3,000 of these would be placed twice in each pass.
    assert "z-held" not in {sim.queue.by_id[one].request.derivation.env["name"] for one in sim.placer.wants_lane}
    assert ran["a-small"].store == LOCAL_STORE_ID


async def test_a_build_held_by_its_client_and_by_full_stores_keeps_no_other_from_the_lane(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every store was full in the last pass. The other one has room again when a build of another client arrives."""
    sim = Simulation(monkeypatch, BUSY, max_jobs={2: 8}, other_seconds=8.0)
    sim.other.build_limit = BuildLimit("other", 1, PressureSettings())
    own = Work("b-own", seconds=120.0, client=2, prefer_local=True).times(8)
    remote = Work("c-remote", seconds=22.0, arrives=0.5, client=3)
    held = Work("z-held", 1.0, arrives=1.0, client=2)

    # `c-remote` ends on the other store at 30.5 s, when `a-small` arrives.
    ran = await sim.run([*STAY, *own, remote, held, Work("a-small", 1.0, arrives=30.5, client=3)], until=60)

    assert (ran["c-remote"].store, ran["z-held"].started) == (OTHER, 30.5)
    assert ran["a-small"].store == LOCAL_STORE_ID


async def test_a_client_with_no_local_slot_left_gets_the_lane_of_another_store(monkeypatch: pytest.MonkeyPatch) -> None:
    """Its `max-jobs` counts local builds alone, and the other store is full."""
    sim = Simulation(monkeypatch, max_jobs={1: 1}, other_seconds=8.0)
    sim.other.build_limit.limit = 0

    ran = await sim.run([Work("a-own", 60.0), Work("z-small", 1.0, arrives=30.0)], until=60)

    assert (ran["z-small"].waited, ran["z-small"].store) == (0.0, OTHER)


async def test_a_small_build_with_nowhere_else_to_go_comes_first(monkeypatch: pytest.MonkeyPatch) -> None:
    """A stream of builds that the other store could take must not keep the lane from those that wait for it."""
    sim = Simulation(monkeypatch, BUSY, other_seconds=8.0)
    stream = Work("a-stream", 1.0, arrives=10.0, client=2).times(400, every=0.1)
    waits = Work("z-local", 1.0, arrives=12.05, client=3, prefer_local=True).times(4)

    ran = await sim.run([*STAY, *stream, *waits], until=60)

    # The first two follow what is in the lane, and the last two follow them.
    assert max(_waits(ran, "z-local")) <= 2.0
    assert {one.store for name, one in ran.items() if name.startswith("a-stream")} == {LOCAL_STORE_ID, OTHER}
