"""`Misses`: a name stays absent for its TTL, then goes; the oldest name goes first past the capacity."""

from __future__ import annotations

from pynixd_fuse.negative import Misses


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def test_a_miss_lasts_its_ttl() -> None:
    clock = Clock()
    misses = Misses(ttl=10, clock=clock)
    misses.add("a")
    clock.now = 9.9
    assert "a" in misses
    clock.now = 10
    assert "a" not in misses
    assert len(misses) == 0


def test_adding_again_renews_a_miss() -> None:
    clock = Clock()
    misses = Misses(ttl=10, clock=clock)
    misses.add("a")
    clock.now = 8
    misses.add("a")
    clock.now = 15
    assert "a" in misses


def test_the_oldest_miss_goes_past_the_capacity() -> None:
    misses = Misses(ttl=10, capacity=2, clock=Clock())
    for name in "abc":
        misses.add(name)
    assert ["a" in misses, "b" in misses, "c" in misses] == [False, True, True]


def test_a_ttl_of_zero_remembers_nothing() -> None:
    misses = Misses(ttl=0, clock=Clock())
    misses.add("a")
    assert "a" not in misses
    assert len(misses) == 0
