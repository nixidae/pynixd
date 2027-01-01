"""A limit measured against this process, and not against the clock on the wall."""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

import anyio

if TYPE_CHECKING:
    from collections.abc import AsyncIterator


@asynccontextmanager
async def ends_by(limit: float, *, slack: float = 1.0) -> AsyncIterator[None]:
    """Fail when the body ends more than *slack* seconds after a plain sleep of *limit* that started with it.

    On a busy host the whole process stands still for seconds. The sleep then wakes as late as the body, so only a body
    that waits for something else is late.
    """
    woke: float | None = None

    async def sleeper() -> None:
        nonlocal woke
        await anyio.sleep(limit)
        woke = anyio.current_time()

    async with anyio.create_task_group() as tg:
        tg.start_soon(sleeper)
        yield
        ended = anyio.current_time()
        # A sleep that is due wakes in this pass of the loop, or the next.
        await anyio.wait_all_tasks_blocked()
        tg.cancel_scope.cancel()
    if woke is not None and ended - woke > slack:
        raise AssertionError(f"ended {ended - woke:.1f} s after a sleep of {limit} s did")
