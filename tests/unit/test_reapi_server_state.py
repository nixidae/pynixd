"""What the REAPI server keeps of an action once it has run.

An hour of a Chromium build kept 16,844 finished operations, each with its result, and 36,590 locks, one for each
directory ever added. A full garbage collection walked them all and stopped the event loop for 3 s.
"""

from __future__ import annotations

from collections import defaultdict
from typing import cast

import anyio
import pytest
from reapi_proto import remote_execution_pb2 as re_pb2

from pynixd.reapi import server
from pynixd.reapi.action import InputDirectory
from pynixd.reapi.blobs import Digest
from pynixd.reapi.executor import Executor
from pynixd.reapi.server import Execution, _Operation

ACTION = Digest("a" * 64, 10)


class _Executor:
    """The one call of `Executor` that `Execution._run` makes."""

    async def run(self, action_digest: Digest, *, again: bool = False) -> re_pb2.ActionResult:
        del action_digest, again
        return re_pb2.ActionResult(exit_code=0)


async def test_a_finished_operation_is_forgotten_after_a_while(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(server, "DONE_KEPT_SECONDS", 0.01)
    execution = Execution(executor=cast("Executor", _Executor()), spawn=lambda *_: None)
    operation = _Operation(ACTION)
    execution._by_name[operation.name] = operation
    execution._by_action[ACTION] = operation

    await execution._run(operation)

    assert operation.answer.done()
    assert execution._by_name == {}
    assert execution._by_action == {}


async def test_a_finished_operation_still_answers_by_name_at_first(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(server, "DONE_KEPT_SECONDS", 60.0)
    execution = Execution(executor=cast("Executor", _Executor()), spawn=lambda *_: None)
    operation = _Operation(ACTION)
    execution._by_name[operation.name] = operation
    execution._by_action[ACTION] = operation

    async with anyio.create_task_group() as tg:
        tg.start_soon(execution._run, operation)
        await operation.answer.wait()
        assert execution._by_name == {operation.name: operation}
        tg.cancel_scope.cancel()


async def test_a_directory_lock_goes_once_nobody_holds_or_waits_for_it(monkeypatch: pytest.MonkeyPatch) -> None:
    executor = object.__new__(Executor)
    executor._adding = defaultdict(anyio.Lock)
    directory = cast("InputDirectory", type("Directory", (), {"key": b"dir"})())
    release = anyio.Event()

    async def add_once(lock: anyio.Lock, directory: InputDirectory, gone: str | None) -> None:
        del directory, gone
        async with lock:
            await release.wait()

    monkeypatch.setattr(executor, "_add_once", add_once)
    async with anyio.create_task_group() as tg:
        tg.start_soon(executor._add, directory, None)
        tg.start_soon(executor._add, directory, None)
        await anyio.wait_all_tasks_blocked()
        assert list(executor._adding) == [b"dir"]
        release.set()
    assert executor._adding == {}
