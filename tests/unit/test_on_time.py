"""``ends_by`` tells a late body from a process that stood still (``tests/_conftest/on_time.py``)."""

from __future__ import annotations

import time

import anyio
import pytest

from tests._conftest.on_time import ends_by


async def test_a_body_that_waits_for_longer_is_late() -> None:
    with pytest.raises(AssertionError, match="after a sleep of"):
        async with ends_by(0.05, slack=0.1):
            await anyio.sleep(0.5)


async def test_a_process_that_stood_still_is_not_late() -> None:
    async with ends_by(0.05, slack=0.1):
        await anyio.sleep(0.01)
        time.sleep(0.5)  # noqa: ASYNC251 -- the stall itself
        await anyio.sleep(0.05)


async def test_a_body_that_ends_early_passes() -> None:
    with anyio.fail_after(5):
        async with ends_by(60):
            pass
