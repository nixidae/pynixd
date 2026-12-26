"""A controller that accepts a builder's dial and never speaks holds it for the builder's silence, not longer.

A frozen lease holder does that: its kernel accepts, the process answers nothing. Without a bound the dial waited
for asyncssh's login timeout, 120 s, while a new holder served (nixidae/nixidae#2216).
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING

import anyio
import pytest
from anyio.abc import SocketAttribute

from pynixd.config import PynixdSettings, ReverseInitiatorSettings
from pynixd.context import PynixdContext
from pynixd.reverse_client import ReverseInitiator

if TYPE_CHECKING:
    from anyio.abc import SocketStream


def test_the_silence_is_the_keepalive_bound() -> None:
    assert ReverseInitiatorSettings().silence == 60.0
    assert ReverseInitiatorSettings(keepalive_interval=5.0, keepalive_count_max=3).silence == 15.0


async def test_a_dial_to_a_silent_controller_ends_at_the_silence() -> None:
    held: list[SocketStream] = []

    async def hold(stream: SocketStream) -> None:
        held.append(stream)
        await anyio.sleep_forever()

    listener = await anyio.create_tcp_listener(local_host="127.0.0.1")
    port = listener.extra(SocketAttribute.local_port)
    settings = ReverseInitiatorSettings(
        acceptor_host="127.0.0.1",
        acceptor_port=port,
        systems=["x86_64-linux"],
        max_jobs=1,
        controller_keys=[],
        keepalive_interval=0.5,
        keepalive_count_max=2,
    )
    initiator = ReverseInitiator(PynixdContext(settings=PynixdSettings(), _stores={}), settings)

    async def serve() -> None:
        await listener.serve(hold)

    async with anyio.create_task_group() as tg:
        tg.start_soon(serve)
        began = time.monotonic()
        with anyio.fail_after(30), pytest.raises(TimeoutError):
            await initiator._connect_and_serve()
        took = time.monotonic() - began
        tg.cancel_scope.cancel()
    assert held, "the dial never reached the listener"
    # The RSA key the dial makes for itself comes first, and takes a second or more.
    assert took < settings.silence + 10, f"the dial took {took:.1f} s"
