"""A server's life as a process: up until a signal or a drain, then a clean close.

Every program that runs a :class:`~pynixd.instance.Server` as its main work enters :func:`serving`: ``pynixd daemon``
and nixkube's central pod. Without it SIGTERM takes Python's default action, and the process ends with no close:
running builds cut off, the next start recovers from an unclean stop.
"""

from __future__ import annotations

import contextlib
import signal
from typing import TYPE_CHECKING

import anyio
import structlog

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from anyio.abc import TaskStatus

    from .instance import Server

log = structlog.get_logger(__name__)

__all__ = ["serving"]


@contextlib.asynccontextmanager
async def serving(server: Server) -> AsyncIterator[anyio.Event]:
    """Start *server*, and yield the event that says it should stop: SIGINT, SIGTERM, or the end of a drain.

    The caller waits on the event, then leaves the block, which closes the server. A second signal exits 1 at once.
    """
    stop = anyio.Event()

    async def signals(*, task_status: TaskStatus[None] = anyio.TASK_STATUS_IGNORED) -> None:
        with anyio.open_signal_receiver(signal.SIGINT, signal.SIGTERM) as received:
            task_status.started()
            async for _signal in received:
                if stop.is_set():
                    log.info("forced_shutdown")
                    raise SystemExit(1)
                log.info("shutdown_signal_received")
                stop.set()

    async def drained() -> None:
        await server.drained.wait()
        stop.set()

    async with anyio.create_task_group() as group:
        # `start`, not `start_soon`: until the receiver is open a signal takes Python's default action and ends the
        # process with no close. The test's child process hit that window.
        await group.start(signals)
        group.start_soon(drained)
        async with server:
            yield stop
        group.cancel_scope.cancel()
