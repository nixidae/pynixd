"""What a running build reserves of its store's memory. nixidae/nixidae#2516, ``docs/design/reserved-memory.md``."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd.allocator import FREE_CORES_BYTES, CoreChoice, choose_cores, reserved_memory
from pynixd.psi import SystemHealth
from pynixd_store.memory_model import MemoryModel
from tests._conftest.placement import FakeMonitor, FakeStore
from tests._conftest.simulation import GIB, MIB, OTHER, Simulation, Work

if TYPE_CHECKING:
    from pynixd.allocator import Monitored

HERE = StoreId("here")
THERE = StoreId("there")


@dataclass
class Build:
    sample_name: str = "a.drv"
    expected_peak_bytes: int | None = 20 * GIB
    assigned_store_id: StoreId | None = HERE
    is_building: bool = True
    only_sends: bool = False


def _stores(**held: int) -> dict[StoreId, Monitored]:
    """A store whose sample names *held*, and one that names nothing."""
    sample = SystemHealth(held={f"{name}.drv": size for name, size in held.items()})
    return {
        HERE: FakeStore(HERE, monitor=FakeMonitor(sample)),
        THERE: FakeStore(THERE, monitor=FakeMonitor(SystemHealth())),
    }


@pytest.mark.parametrize(
    ("held", "reserved"),
    [
        pytest.param({}, 20 * GIB, id="the-sample-does-not-name-it"),
        pytest.param({"b": 9 * GIB}, 20 * GIB, id="names-another"),
        pytest.param({"a": 7 * GIB}, 13 * GIB, id="holds-a-part"),
        pytest.param({"a": 20 * GIB}, 0, id="at-its-peak"),
        pytest.param({"a": 25 * GIB}, 0, id="over-it"),
    ],
)
def test_a_build_reserves_what_it_may_still_grow_by(held: dict[str, int], reserved: int) -> None:
    assert reserved_memory([Build()], _stores(**held)) == {HERE: reserved}


def test_one_over_its_peak_hides_nothing_of_another() -> None:
    builds = [Build(), Build("b.drv", 10 * GIB)]

    assert reserved_memory(builds, _stores(a=28 * GIB, b=1 * GIB)) == {HERE: 9 * GIB}


def test_the_same_build_on_another_store_holds_nothing_here() -> None:
    """Its last attempt may still be in the sample of the store that it left."""
    assert reserved_memory([Build(assigned_store_id=THERE)], _stores(a=7 * GIB)) == {THERE: 20 * GIB}


@pytest.mark.parametrize(
    "build",
    [
        pytest.param(Build(only_sends=True), id="only-sends"),
        pytest.param(Build(is_building=False), id="waits"),
        pytest.param(Build(expected_peak_bytes=None), id="no-history"),
    ],
)
def test_these_reserve_nothing(build: Build) -> None:
    assert reserved_memory([build], _stores()) == {}


def test_a_store_that_is_gone_or_has_no_monitor_reserves_the_peak() -> None:
    assert reserved_memory([Build()], {}) == {HERE: 20 * GIB}
    assert reserved_memory([Build()], {HERE: FakeStore(HERE)}) == {HERE: 20 * GIB}


@pytest.mark.parametrize("room", [-40 * GIB, 0, 1 * GIB])
def test_cores_that_cost_next_to_nothing_are_never_taken(room: int) -> None:
    """`domicile-binaries` ran for 2,928 s on 1 core in place of 474 s. It peaks at 7.49 GiB there, and at 7.50 on 16."""
    flat = MemoryModel(7.49 * GIB, 0.001 * GIB)
    small = MemoryModel(0.0, 16.0 * MIB)

    assert choose_cores(flat, room, 16, None, None).cores is None, "as many as the store has"
    assert choose_cores(small, room, 16, None, None).cores is None


def test_cores_that_cost_memory_still_need_room() -> None:
    steep = MemoryModel(0.0, 1.0 * GIB)
    half = MemoryModel(0.0, float(FREE_CORES_BYTES // 4))

    assert choose_cores(steep, 0, 16, None, None) == CoreChoice(1, 1 * GIB)
    assert choose_cores(half, 0, 16, None, None).cores == 5, "the first, and four for the memory that is free of charge"


def test_cores_for_next_to_nothing_stay_in_the_limit_of_the_build() -> None:
    model = MemoryModel(1.0 * GIB, 32.0 * MIB)

    assert choose_cores(model, 0, 16, None, None, 1 * GIB + 96 * MIB).cores == 3


async def test_a_build_stays_here_beside_one_that_has_its_memory(monkeypatch: pytest.MonkeyPatch) -> None:
    """48 GiB for builds: 20 are in use, and 24 fit beside them. Counted twice, the 20 sent the second one away."""
    sim = Simulation(monkeypatch, other_seconds=50.0)
    first = Work("a-first", 300.0, peak_bytes=20 * GIB)

    ran = await sim.run([first, Work("b-second", 300.0, arrives=10.0, peak_bytes=24 * GIB)], until=200)

    assert ran["b-second"].store == LOCAL_STORE_ID
    assert sim.lowest_free_bytes == 4 * GIB


async def test_a_build_goes_away_from_one_that_still_grows(monkeypatch: pytest.MonkeyPatch) -> None:
    sim = Simulation(monkeypatch, other_seconds=50.0)
    first = Work("a-first", 300.0, peak_bytes=20 * GIB, grows_after=60.0)

    ran = await sim.run([first, Work("b-second", 300.0, arrives=10.0, peak_bytes=30 * GIB)], until=200)

    assert ran["b-second"].store == OTHER
    assert sim.lowest_free_bytes == 28 * GIB
