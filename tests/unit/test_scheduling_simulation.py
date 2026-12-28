"""What a small build waits for, played on a virtual clock. nixidae/nixidae#1813, nixidae/nixidae#2336.

A wait of 0 s is a start in the pass that the build's arrival runs.
"""

from __future__ import annotations

from dataclasses import replace
from typing import TYPE_CHECKING

import pytest

from pynixd.small_lane import lane_slots
from tests._conftest.simulation import DYNHETZ_RANKING, GIB, MIB, Machine, Simulation, Work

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
