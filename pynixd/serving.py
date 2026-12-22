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

from pynixd_store.database import LeaseLost

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from anyio.abc import TaskStatus

    from .instance import Server

log = structlog.get_logger(__name__)

__all__ = ["LEASE_LOST_EXIT", "serving"]

LEASE_LOST_EXIT = 75
"""The exit status of an instance that lost the lease of its store database (``EX_TEMPFAIL``)."""


@contextlib.asynccontextmanager
async def serving(server: Server) -> AsyncIterator[anyio.Event]:
    """Start *server*, and yield the event that says it should stop: SIGINT, SIGTERM, or the end of a drain.

    The caller waits on the event, then leaves the block, which closes the server. A second signal exits 1 at once.

    The process's other ends, as exits: a stop while a standby waits for the lease exits 0 before the block runs, and
    a lost lease exits 75 (docs/design/upgrade-handover.md, "The lease"): a standby again after the restart.
    """
    stop = anyio.Event()
    entered = False

    async def signals(*, task_status: TaskStatus[None] = anyio.TASK_STATUS_IGNORED) -> None:
        with anyio.open_signal_receiver(signal.SIGINT, signal.SIGTERM) as received:
            task_status.started()
            async for _signal in received:
                if stop.is_set():
                    log.info("forced_shutdown")
                    raise SystemExit(1)
                log.info("shutdown_signal_received")
                stop.set()
                if not entered:
                    # A standby waits for the lease inside the start: the stop ends the wait.
                    group.cancel_scope.cancel()

    async def drained() -> None:
        await server.drained.wait()
        stop.set()

    try:
        async with anyio.create_task_group() as group:
            # `start`, not `start_soon`: until the receiver is open a signal takes Python's default action and ends
            # the process with no close. The test's child process hit that window.
            await group.start(signals)
            group.start_soon(drained)
            async with server:
                entered = True
                yield stop
            group.cancel_scope.cancel()
    except* LeaseLost as lost:
        log.error("lease_lost_exiting", error=str(lost.exceptions[0]))
        raise SystemExit(LEASE_LOST_EXIT) from None
    if not entered:
        log.info("standby_stopped")
        raise SystemExit(0)
