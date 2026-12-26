"""A build whose client leaves after its builder still lets the next build of its output run.

nixidae/nixidae#1903: on dynhetz, a fixed output with a wrong hash lost its client while `collect_outputs` ran. Its
ask whether the made path was valid never returned, the worker thread kept the path's lock, and every later build of
the derivation waited for ever. Each case here puts the client's leaving at one point of `collect_outputs`, and
Nix's answer to the same operations is the reference.
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING

import anyio
import anyio.from_thread
import pytest

from pynixd_store.add import _nar_hash
from pynixd_store.engine import StoreEngine
from tests.client.ops import Abandon, Body, Build, Make, Op, fixed_path
from tests.client.test_store_operations import _compare

if TYPE_CHECKING:
    from pathlib import Path

NAME = "client-stuck"
TEXT = "hello"
# What the builder of a `FIXED_WRONG` writes, and so the path its output gets.
GOT = fixed_path(NAME, f"{TEXT}-".encode())
# Only a build that never gets to the tested point waits this long. `OP_DEADLINE` bounds it and the build after it.
LATEST = 20.0
# The client leaves while the thread still works.
HASHING = 4.0


def _ops(reached: anyio.Event) -> list[Op]:
    """The client leaves when the first build sets `reached`. The control never sets it: its build just ends."""
    return [
        Make(name=NAME, body=Body.FIXED_WRONG, text=TEXT),
        Abandon(1, after=LATEST, reached=reached),
        Build(1),
    ]


def test_the_client_leaves_while_the_ask_hangs(monkeypatch: pytest.MonkeyPatch) -> None:
    real = StoreEngine.is_valid_path_uncached
    asked: list[str] = []

    async def case() -> None:
        reached = anyio.Event()

        async def stuck_once(self: StoreEngine, path: str) -> bool:
            if path == GOT and not asked:
                asked.append(path)
                reached.set()
                await anyio.sleep_forever()
            return await real(self, path)

        monkeypatch.setattr(StoreEngine, "is_valid_path_uncached", stuck_once)
        await _compare(_ops(reached), None)

    anyio.run(case)
    # Without the ask, nothing hung and the case proved nothing.
    assert asked == [GOT]


def test_the_client_leaves_before_the_ask(monkeypatch: pytest.MonkeyPatch) -> None:
    """The ask starts after the cancel, from the thread the cancel could not stop."""
    hashed: list[str] = []

    async def case() -> None:
        reached = anyio.Event()

        def slow_once(path: Path) -> tuple[bytes, int]:
            if not hashed:
                hashed.append(str(path))
                anyio.from_thread.run_sync(reached.set)
                time.sleep(HASHING)
            return _nar_hash(path)

        # The step of `collect_outputs`' thread just before the ask.
        monkeypatch.setattr("pynixd_store.builder.outputs._nar_hash", slow_once)
        await _compare(_ops(reached), None)

    anyio.run(case)
    assert len(hashed) == 1
