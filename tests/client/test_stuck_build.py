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
OPS: list[Op] = [Make(name=NAME, body=Body.FIXED_WRONG, text=TEXT), Abandon(1, after=2.0), Build(1)]
# Longer than `Abandon.after`: the client leaves while the thread still works.
HASHING = 4.0


def test_the_client_leaves_while_the_ask_hangs(monkeypatch: pytest.MonkeyPatch) -> None:
    real = StoreEngine.is_valid_path_uncached
    asked: list[str] = []

    async def stuck_once(self: StoreEngine, path: str) -> bool:
        if path == GOT and not asked:
            asked.append(path)
            await anyio.sleep_forever()
        return await real(self, path)

    monkeypatch.setattr(StoreEngine, "is_valid_path_uncached", stuck_once)
    anyio.run(_compare, OPS, None)
    # Without the ask, nothing hung and the case proved nothing.
    assert asked == [GOT]


def test_the_client_leaves_before_the_ask(monkeypatch: pytest.MonkeyPatch) -> None:
    """The ask starts after the cancel, from the thread the cancel could not stop."""
    hashed: list[str] = []

    def slow_once(path: Path) -> tuple[bytes, int]:
        if not hashed:
            hashed.append(str(path))
            time.sleep(HASHING)
        return _nar_hash(path)

    # The step of `collect_outputs`' thread just before the ask.
    monkeypatch.setattr("pynixd_store.builder.outputs._nar_hash", slow_once)
    anyio.run(_compare, OPS, None)
    assert len(hashed) == 1
