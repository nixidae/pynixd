"""grpclib ends a handler with `task.cancel()`, and the REAPI server keeps that cancel out of its shields.

grpclib cancels the task of a handler when the client resets its stream or its deadline passes (grpclib
`server.py:536`, `utils.py:75`). A native cancel passes every anyio shield in the task. On the Chromium build of
nixidae/nixidae#1599, `Blobs.add` then deleted the staged files of an upload that still waited for the registration.
The next registration failed on the first of them, and with it every upload that shared it. A handler that held the
lock left its registration half done, and the uploads in it lost their files while their clients got an answer.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any, cast

import anyio
import pytest
from grpclib.const import Cardinality, Handler, Status
from grpclib.exceptions import GRPCError

from pynixd.reapi.server import _Bridged

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine

    from grpclib._typing import IServable

NAME = "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs"


class _Servicer:
    """One handler that does shielded work, as `Blobs.add` does."""

    def __init__(self, error: Exception | None = None) -> None:
        self.started = anyio.Event()
        self.release = anyio.Event()
        self.finished = anyio.Event()
        self.error = error

    async def handle(self, stream: object) -> None:
        del stream
        self.started.set()
        with anyio.CancelScope(shield=True):
            await self.release.wait()
        self.finished.set()
        if self.error is not None:
            raise self.error

    def __mapping__(self) -> dict[str, Handler]:
        return {NAME: Handler(self.handle, Cardinality.UNARY_UNARY, None, None)}


def _as_grpclib(handler: Callable[[object], Coroutine[Any, Any, None]]) -> asyncio.Task[None]:
    # grpclib's own call: a bare task per request (`server.py:529`), which `Handler.cancel` cancels.
    return asyncio.get_running_loop().create_task(handler(object()))  # noqa: TID251 -- the shape under test


async def test_a_native_cancel_passes_an_anyio_shield() -> None:
    """Why the bridge exists: without it, the shielded work stops at the cancel."""
    servicer = _Servicer()
    task = _as_grpclib(servicer.handle)
    await servicer.started.wait()

    task.cancel()
    await anyio.wait_all_tasks_blocked()
    servicer.release.set()
    await anyio.wait_all_tasks_blocked()

    assert task.cancelled()
    assert not servicer.finished.is_set()


async def test_grpclibs_cancel_leaves_the_shielded_work_of_a_handler_to_finish() -> None:
    servicer = _Servicer()
    async with anyio.create_task_group() as tg:
        bridged = _Bridged(cast("IServable", servicer), tg).__mapping__()[NAME]
        task = _as_grpclib(bridged.func)
        await servicer.started.wait()

        task.cancel()
        await anyio.wait_all_tasks_blocked()
        assert task.cancelled()
        servicer.release.set()

        with anyio.fail_after(5):
            await servicer.finished.wait()


async def test_the_error_of_a_handler_reaches_grpclib() -> None:
    """grpclib turns it into the status of the stream, in its own task."""
    servicer = _Servicer(GRPCError(Status.NOT_FOUND, "no result"))
    servicer.release.set()
    async with anyio.create_task_group() as tg:
        bridged = _Bridged(cast("IServable", servicer), tg).__mapping__()[NAME]
        with pytest.raises(GRPCError) as raised:
            await bridged.func(object())
    assert raised.value.status is Status.NOT_FOUND
