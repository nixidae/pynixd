"""The late async-generator probe (`tests/_conftest/asyncgen_probe.py`) and its invariant."""

from __future__ import annotations

import gc
import sys
from types import SimpleNamespace
from typing import TYPE_CHECKING, cast

import anyio
import pytest

from tests._conftest import asyncgen_probe
from tests._conftest.invariants import CHECKS, FIRST_PARTY, Invariant, judge

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

pytestmark = pytest.mark.anyio

[LATE] = [check for check in CHECKS if check.invariant is Invariant.LATE_ASYNCGEN]


async def _two(closed: anyio.Event) -> AsyncGenerator[int]:
    try:
        yield 1
        yield 2
    finally:
        closed.set()


async def test_the_loop_s_finalizer_is_wrapped_and_still_closes_the_generator() -> None:
    finalizer = sys.get_asyncgen_hooks().finalizer
    assert getattr(finalizer, "_asyncgen_probe", False), "the probe is installed at pytest_configure"
    asyncgen_probe.drain()
    closed = anyio.Event()
    agen = _two(closed)
    await anext(agen)
    del agen
    gc.collect()
    [event] = asyncgen_probe.drain()
    assert event["qualname"] == "_two"
    # The loop's own finalizer schedules a task that runs `aclose()`.
    with anyio.fail_after(5):
        await closed.wait()


async def test_a_generator_run_to_its_end_is_not_recorded() -> None:
    asyncgen_probe.drain()
    assert [n async for n in _two(anyio.Event())] == [1, 2]
    gc.collect()
    assert asyncgen_probe.drain() == []


def test_only_a_pynixd_generator_breaks_the_invariant() -> None:
    item = cast("pytest.Item", SimpleNamespace(nodeid="t", iter_markers=lambda _name: []))
    ours = {"event": asyncgen_probe.LATE_ASYNCGEN, "file": FIRST_PARTY[0] + "store/x.py", "qualname": "f"}
    theirs = {"event": asyncgen_probe.LATE_ASYNCGEN, "file": "/nix/store/anyio/x.py", "qualname": "g"}
    [row] = judge(item, [ours, theirs], (LATE,))
    assert row.count == 1
    assert "store/x.py" in row.sample
