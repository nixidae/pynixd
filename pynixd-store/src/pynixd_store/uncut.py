"""A wait that nothing cuts short (nixidae/nixidae#2364).

A call in a thread goes on when its caller is cancelled. A caller that leaves then acts on what is not over: it frees a
lock that the thread still needs, or removes the files of a row that is committed a moment later.
"""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

import anyio

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

__all__ = ["cut_after", "until_done"]


@contextmanager
def cut_after(seconds: float, error: Callable[[], Exception]) -> Iterator[None]:
    """Cancel the block after *seconds*, and raise *error*, but a :meth:`asyncio.Task.cancel` wins over it.

    One that comes while the cut block cleans up is lost in the scope of :mod:`anyio`: it finds its own cancellation as the
    context of the other, and takes both. :mod:`asyncio` cancels only once, so the caller would go on working.
    """
    task = asyncio.current_task()
    before = 0 if task is None else task.cancelling()
    with anyio.move_on_after(max(seconds, 0.0)) as scope:
        yield
    if scope.cancelled_caught:
        if task is not None and task.cancelling() > before:
            raise anyio.get_cancelled_exc_class()
        raise error()


async def until_done(future: asyncio.Future[Any]) -> BaseException | None:  # Any: its answer is not read here.
    """Wait until *future* is done, however often the caller is cancelled.

    Returns the cancellation of :meth:`asyncio.Task.cancel` that came in the meantime. The caller cleans up and then raises
    it, before any error of the call: :mod:`asyncio` cancels once, so a caller that forgets it goes on working. A cancelled
    scope of :mod:`anyio` speaks again at the caller's next wait, and gives ``None`` here.

    *future* is one that the thread sets, never a task: when the event loop ends, :mod:`asyncio` cancels each task that is
    left.
    """
    cancelled: BaseException | None = None
    # Both are needed. The shield does not stop `Task.cancel()`. The loop alone uses a whole processor, because `anyio`
    # cancels a task again at each turn of the event loop.
    with anyio.CancelScope(shield=True):
        while not future.done():
            try:
                await asyncio.wait({future})
            except anyio.get_cancelled_exc_class() as error:
                cancelled = error
    return cancelled
