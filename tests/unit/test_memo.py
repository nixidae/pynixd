"""`Memo`: a byte-bounded, idle-expiring memo that joins concurrent misses. nixidae/nixidae#1761."""

from __future__ import annotations

import gc

import anyio
import pytest

from pynixd_store.memo import Memo


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def _memo(clock: Clock | None = None, *, max_bytes: int = 100, idle_seconds: float = 60.0) -> Memo[str]:
    return Memo(max_bytes=max_bytes, idle_seconds=idle_seconds, sizeof=len, clock=clock or Clock())


def test_it_holds_what_fits_and_evicts_the_least_recently_used() -> None:
    memo = _memo(max_bytes=30)
    memo.put("a", "x" * 10)
    memo.put("b", "x" * 10)
    assert memo.get("a") is not None, "a hit makes a the most recent"
    memo.put("c", "x" * 10)
    memo.put("d", "x" * 10)

    assert memo.get("b") is None
    assert [memo.get(key) is not None for key in ("a", "c", "d")] == [True, True, True]
    assert memo.stats.bytes == 30
    assert memo.stats.evictions == 1


def test_the_memory_collector_visits_no_entry() -> None:
    """A full collection visits each tracked object, and pynixd answers nobody meanwhile. nixidae/nixidae#2169."""
    memo = _memo(max_bytes=100_000)
    gc.collect()
    before = len(gc.get_objects())
    for number in range(1000):
        memo.put(str(number), "x")
    gc.collect()
    assert memo.stats.entries == 1000
    assert len(gc.get_objects()) - before < 100


def test_a_value_larger_than_the_bound_is_not_kept() -> None:
    memo = _memo(max_bytes=5)
    memo.put("a", "x" * 6)

    assert memo.get("a") is None
    assert memo.stats.bytes == 0


def test_an_entry_unused_past_its_lifetime_is_gone_and_a_hit_resets_the_clock() -> None:
    clock = Clock()
    memo = _memo(clock, idle_seconds=60)
    memo.put("used", "u")
    memo.put("idle", "i")
    clock.now += 50
    assert memo.get("used") == "u"
    clock.now += 50

    assert memo.get("used") == "u", "the hit at 50 s reset its clock"
    assert memo.get("idle") is None
    assert memo.stats.bytes == 1


def test_a_sweep_frees_idle_entries_with_no_access() -> None:
    clock = Clock()
    memo = _memo(clock, idle_seconds=60)
    memo.put("a", "aaa")
    clock.now += 61

    assert memo.sweep() == 1
    assert memo.stats.bytes == 0
    assert memo.stats.entries == 0


def test_configure_shrinks_to_the_new_bound() -> None:
    memo = _memo(max_bytes=100)
    for key in "abcde":
        memo.put(key, "x" * 10)
    memo.configure(max_bytes=20, idle_seconds=60)

    assert memo.stats.bytes == 20
    assert [memo.get(key) is not None for key in "abcde"] == [False, False, False, True, True]


def test_an_eviction_of_a_young_entry_is_counted_as_thrash() -> None:
    clock = Clock()
    memo = _memo(clock, max_bytes=10)
    memo.put("a", "x" * 10)
    memo.put("b", "x" * 10)

    assert memo.stats.young_evictions == 1


@pytest.mark.anyio
async def test_concurrent_misses_compute_once() -> None:
    memo = _memo()
    computed: list[str] = []
    release = anyio.Event()

    async def compute() -> str:
        computed.append("k")
        await release.wait()
        return "v"

    answers: list[str | None] = []

    async def ask() -> None:
        answers.append(await memo.get_or_compute("k", compute))

    async with anyio.create_task_group() as tg:
        for _ in range(5):
            tg.start_soon(ask)
        await anyio.wait_all_tasks_blocked()
        release.set()

    assert computed == ["k"]
    assert answers == ["v"] * 5
    assert memo.stats.joined == 4


@pytest.mark.anyio
async def test_a_cancelled_owner_leaves_its_waiter_an_answer() -> None:
    memo = _memo()
    calls = 0
    release = anyio.Event()

    async def compute() -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            await anyio.sleep_forever()
        await release.wait()
        return "v"

    answer: list[str | None] = []

    async def wait_for_it() -> None:
        answer.append(await memo.get_or_compute("k", compute))

    owner_scope = anyio.CancelScope()

    async def own() -> None:
        with owner_scope:
            await memo.get_or_compute("k", compute)

    async with anyio.create_task_group() as tg:
        tg.start_soon(own)
        await anyio.wait_all_tasks_blocked()
        tg.start_soon(wait_for_it)
        await anyio.wait_all_tasks_blocked()
        owner_scope.cancel()
        await anyio.wait_all_tasks_blocked()
        release.set()

    assert answer == ["v"]
    assert calls == 2, "the waiter computed it after the owner was cancelled"


@pytest.mark.anyio
async def test_an_error_is_not_kept_and_a_waiter_computes_again() -> None:
    memo = _memo()
    calls = 0
    release = anyio.Event()

    async def compute() -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            await release.wait()
            raise OSError("read failed")
        return "v"

    results: list[object] = []

    async def first() -> None:
        try:
            await memo.get_or_compute("k", compute)
        except OSError as e:
            results.append(e)

    async def second() -> None:
        results.append(await memo.get_or_compute("k", compute))

    async with anyio.create_task_group() as tg:
        tg.start_soon(first)
        await anyio.wait_all_tasks_blocked()
        tg.start_soon(second)
        await anyio.wait_all_tasks_blocked()
        release.set()

    assert isinstance(results[0], OSError)
    assert results[1] == "v"
    assert memo.get("k") == "v"


@pytest.mark.anyio
async def test_a_none_answer_is_shared_but_not_kept() -> None:
    memo = _memo()
    calls = 0

    async def compute() -> str | None:
        nonlocal calls
        calls += 1
        return None

    assert await memo.get_or_compute("k", compute) is None
    assert await memo.get_or_compute("k", compute) is None
    assert calls == 2
