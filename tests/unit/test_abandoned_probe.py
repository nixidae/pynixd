"""The abandoned-work probe (`tests/_conftest/abandoned_probe.py`) and its invariant."""

from __future__ import annotations

import asyncio
import gc
import warnings
from types import SimpleNamespace
from typing import cast

import anyio
import pytest

from tests._conftest import abandoned_probe
from tests._conftest.invariants import CHECKS, Invariant, judge

pytestmark = pytest.mark.anyio

[ABANDONED] = [check for check in CHECKS if check.invariant is Invariant.ABANDONED]


async def test_a_pending_task_destroyed_at_collection_is_recorded() -> None:
    abandoned_probe.drain()
    loop = asyncio.get_running_loop()

    async def waits() -> None:
        await loop.create_future()

    task = loop.create_task(waits())  # noqa: RUF006  # dropped on purpose
    await anyio.lowlevel.checkpoint()
    # The task and the future it waits on hold only each other: the loop's set of tasks is weak.
    del task
    gc.collect()
    [event] = abandoned_probe.drain()
    assert event["kind"] == "Task was destroyed but it is pending!"


def _warning(category: type[Warning], text: str) -> warnings.WarningMessage:
    return warnings.WarningMessage(category(text), category, "x.py", 1)


def test_an_unawaited_coroutine_and_an_ignored_exception_are_recorded_and_others_are_not() -> None:
    abandoned_probe.drain()
    for category, text in (
        (RuntimeWarning, "coroutine 'f' was never awaited"),
        (pytest.PytestUnraisableExceptionWarning, "Exception ignored in: <function C.__del__>"),
        (RuntimeWarning, "something else"),
        (DeprecationWarning, "coroutine 'f' was never awaited"),
    ):
        abandoned_probe.PLUGIN.pytest_warning_recorded(_warning(category, text), "t::case")
    assert [event["kind"] for event in abandoned_probe.drain()] == [
        "RuntimeWarning",
        "PytestUnraisableExceptionWarning",
    ]


def test_the_invariant_counts_each_event() -> None:
    item = cast("pytest.Item", SimpleNamespace(nodeid="t", iter_markers=lambda _name: []))
    event = {"event": abandoned_probe.ABANDONED, "kind": "Task exception was never retrieved", "detail": "d"}
    [row] = judge(item, [event, event], (ABANDONED,))
    assert row.count == 2
    assert "never retrieved" in row.sample
