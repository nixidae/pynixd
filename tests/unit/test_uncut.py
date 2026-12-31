"""A wait for a thread that ends when the thread does, and not when its caller is cancelled (nixidae/nixidae#2364)."""

from __future__ import annotations

import asyncio
import threading
import time
from typing import TYPE_CHECKING

import anyio
import pytest

from pynixd_store.uncut import cut_after, until_done

if TYPE_CHECKING:
    from collections.abc import Callable


def _in_thread(call: Callable[[], None]) -> asyncio.Future[None]:
    """The future that a thread sets when *call* is over, as `aiosqlite` does it."""
    loop = asyncio.get_running_loop()
    future: asyncio.Future[None] = loop.create_future()

    def run() -> None:
        call()
        loop.call_soon_threadsafe(future.set_result, None)

    threading.Thread(target=run).start()
    return future


class Work:
    """A call that lasts until it is told to end, and whether its caller went on before."""

    def __init__(self) -> None:
        self.go = threading.Event()
        self.over = False
        self.seen: list[bool] = []
        self.cancelled: BaseException | None = None

    def call(self) -> None:
        self.go.wait(30)
        self.over = True

    async def wait(self) -> None:
        self.cancelled = await until_done(_in_thread(self.call))
        self.seen.append(self.over)


@pytest.mark.parametrize("cancels", [0, 1, 3])
async def test_a_task_that_is_cancelled_waits_to_the_end(cancels: int) -> None:
    work = Work()
    # The subject is `Task.cancel()`, which no task group of `anyio` calls.
    task = asyncio.create_task(work.wait())  # noqa: TID251 -- see above
    for _ in range(cancels):
        await anyio.wait_all_tasks_blocked()
        task.cancel()
    await anyio.wait_all_tasks_blocked()
    assert not task.done()
    work.go.set()
    with anyio.fail_after(30):
        await asyncio.wait({task})

    assert work.seen == [True]
    # The caller has it in hand, to raise it after its clean-up.
    assert isinstance(work.cancelled, asyncio.CancelledError) is bool(cancels)  # noqa: TID251 -- what `asyncio` raises


async def test_a_cancellation_while_a_cut_block_cleans_up_wins() -> None:
    """The scope of `anyio` that cut the block takes it for its own, and the caller would go on working."""
    work, cut, heard = Work(), anyio.Event(), list[str]()

    async def caller() -> None:
        try:
            with cut_after(0.01, lambda: ArithmeticError("too long")):
                try:
                    await anyio.sleep_forever()
                finally:
                    cut.set()
                    if (cancelled := await until_done(_in_thread(work.call))) is not None:
                        raise cancelled
        except ArithmeticError:
            heard.append("too long")

    for cancels in (False, True):
        work, cut = Work(), anyio.Event()
        task = asyncio.create_task(caller())  # noqa: TID251 -- `Task.cancel()` is the subject
        with anyio.fail_after(30):
            await cut.wait()
            await anyio.wait_all_tasks_blocked()
            if cancels:
                task.cancel()
                await anyio.wait_all_tasks_blocked()
            work.go.set()
            await asyncio.wait({task})
        assert task.cancelled() is cancels
    assert heard == ["too long"]


async def test_a_cancelled_scope_waits_to_the_end_and_uses_no_processor() -> None:
    """Without the shield the wait of 1.5 s used 1.4 s of the processor: `anyio` cancels again at each turn of the loop."""
    work = Work()
    async with anyio.create_task_group() as tg:
        tg.start_soon(work.wait)
        await anyio.wait_all_tasks_blocked()
        tg.cancel_scope.cancel()
        with anyio.CancelScope(shield=True):
            began = time.thread_time()
            await anyio.sleep(0.5)
            used = time.thread_time() - began
        assert work.seen == []
        work.go.set()

    assert work.seen == [True]
    assert work.cancelled is None
    assert used < 0.2


def test_the_end_of_the_event_loop_does_not_cut_it() -> None:
    """`asyncio.run` cancels every task that is left, so a wait through a task of its own ends before the thread."""
    work = Work()
    kept: list[asyncio.Task[None]] = []

    async def main() -> None:
        kept.append(asyncio.create_task(work.wait()))  # noqa: TID251 -- a task that no group waits for
        await anyio.wait_all_tasks_blocked()
        threading.Timer(0.1, work.go.set).start()

    anyio.run(main)
    assert work.seen == [True]


async def test_a_call_that_is_over_needs_no_wait() -> None:
    future = asyncio.get_running_loop().create_future()
    future.set_result(None)
    assert await until_done(future) is None
