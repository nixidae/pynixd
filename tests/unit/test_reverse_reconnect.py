"""How a reverse builder dials again after its controller closed the connection (nixidae/nixidae#1544).

A controller that finds a fault in a builder's probe closes the connection in order. Without a wait the builder dials
again at once: 1843 connections in 35 s, measured, each a key exchange and a probe on the controller.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import anyio

from pynixd.config import PynixdSettings, ReverseInitiatorSettings
from pynixd.context import PynixdContext
from pynixd.reverse_client import ReverseInitiator, _reconnect_delay

if TYPE_CHECKING:
    import pytest


def _waits(connections: list[float]) -> list[float]:
    settings = ReverseInitiatorSettings(reconnect_min_delay=1.0, reconnect_max_delay=8.0)
    waits = [0.0]
    for connected in connections:
        waits.append(_reconnect_delay(waits[-1], connected, settings))
    return waits[1:]


def test_a_refused_builder_backs_off() -> None:
    assert _waits([0.02] * 5) == [1.0, 2.0, 4.0, 8.0, 8.0]


def test_a_connection_that_lasted_starts_the_wait_again() -> None:
    assert _waits([0.02, 0.02, 3600, 0.02]) == [1.0, 2.0, 1.0, 2.0]


def _initiator() -> ReverseInitiator:
    settings = ReverseInitiatorSettings(
        systems=["x86_64-linux"], max_jobs=1, reconnect_min_delay=60.0, reconnect_max_delay=60.0
    )
    return ReverseInitiator(PynixdContext(settings=PynixdSettings(), _stores={}), settings)


async def test_a_builder_that_leaves_dials_no_more(monkeypatch: pytest.MonkeyPatch) -> None:
    initiator = _initiator()
    dialled = anyio.Event()

    async def serve() -> None:
        dialled.set()

    monkeypatch.setattr(initiator, "_connect_and_serve", serve)
    async with anyio.create_task_group() as tg:
        tg.start_soon(initiator.run)
        await dialled.wait()
        assert not initiator.ended.is_set()
        initiator._ctx.leaving.set()
        with anyio.fail_after(1):
            await initiator.ended.wait()


async def test_a_connection_closed_in_order_waits_too(monkeypatch: pytest.MonkeyPatch) -> None:
    initiator = _initiator()
    dials = 0

    async def serve() -> None:
        nonlocal dials
        dials += 1

    monkeypatch.setattr(initiator, "_connect_and_serve", serve)
    with anyio.move_on_after(0.2):
        await initiator.run()
    assert dials == 1
