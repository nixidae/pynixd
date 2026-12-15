"""A pyfuse3 mount inside an anyio task group, and the handler boundary that keeps it alive.

pyfuse3 runs a request inside the worker task that read it (`_session_loop`, `internal.pxi`). An exception other
than `FUSEError` leaves the request unanswered, so the caller's syscall hangs, and in a task group it ends the
mount. `Operations` turns every such exception into `EIO` and logs it.
"""

from __future__ import annotations

import errno
import functools
import inspect
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, Final

import anyio
import pyfuse3
import structlog

from . import trio_shim

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
    from pathlib import Path

_log = structlog.get_logger()

CLOSE_TIMEOUT: Final = 10.0
"""Seconds `mounted` waits for the unmount when it leaves. `fusermount3 -u` returns in milliseconds."""

TERMINATE_GRACE: Final = 5.0
"""Seconds `mounted` lets requests in flight finish when it leaves, before it cancels their handlers."""

MAX_WORKERS: Final = 99
"""pyfuse3's default. A request holds its worker until it is answered, so this bounds the requests in flight."""


def _guarded[**P, R](name: str, handler: Callable[P, Awaitable[R]]) -> Callable[P, Awaitable[R]]:
    @functools.wraps(handler)
    async def guarded(*args: P.args, **kwargs: P.kwargs) -> R:
        try:
            return await handler(*args, **kwargs)
        except pyfuse3.FUSEError:
            raise
        except Exception:
            _log.exception("fuse_handler_failed", handler=name)
            raise pyfuse3.FUSEError(errno.EIO) from None

    return guarded


class Operations(pyfuse3.Operations):
    """`pyfuse3.Operations` whose handlers answer `EIO` for an unexpected exception.

    A subclass overrides handlers as usual; each override of a pyfuse3 handler is wrapped when the class is made,
    so no handler can be left out.
    """

    def __init_subclass__(cls, **kwargs: Any) -> None:  # noqa: ANN401 -- object.__init_subclass__'s own signature
        super().__init_subclass__(**kwargs)
        for name, value in list(vars(cls).items()):
            if inspect.iscoroutinefunction(value) and inspect.iscoroutinefunction(
                getattr(pyfuse3.Operations, name, None)
            ):
                setattr(cls, name, _guarded(f"{cls.__qualname__}.{name}", value))


@asynccontextmanager
async def mounted(
    ops: pyfuse3.Operations, mountpoint: Path, options: Iterable[str] = (), *, max_workers: int = MAX_WORKERS
) -> AsyncIterator[None]:
    """Serve *ops* at *mountpoint* until the block ends; unmount on every way out, cancellation included.

    An exception from the block leaves wrapped in an `ExceptionGroup`: the block runs inside the mount's task group.
    """
    trio_shim.install()
    # `init` runs fusermount3, a fork and an exec.
    await anyio.to_thread.run_sync(pyfuse3.init, ops, str(mountpoint), {*pyfuse3.default_options, *options})
    try:
        async with anyio.create_task_group() as tg:
            tg.start_soon(pyfuse3.main, 1, max_workers)
            try:
                yield
            finally:
                pyfuse3.terminate()
                # `terminate` wakes only the idle workers. A handler that waits, on a stalled download say, keeps
                # `main` running and the unmount never starts. Its caller's syscall then fails when `close` ends
                # the session.
                tg.cancel_scope.deadline = anyio.current_time() + TERMINATE_GRACE
    finally:
        with anyio.CancelScope(shield=True), anyio.move_on_after(CLOSE_TIMEOUT):
            await anyio.to_thread.run_sync(pyfuse3.close, True)  # noqa: FBT003 -- run_sync passes positionals only
