"""The beat a daemon sends while it works on a build for another pynixd (``docs/design/liveness.md``, part A)."""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING, Final

import anyio

from nix_daemon_protocol.constants import FEATURE_PYNIXD_BUILD_BEAT
from nix_daemon_protocol.logs import BUILD_BEAT

from . import wire
from .serde.context import WriteContext

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from .connection import ClientConn

BEAT_INTERVAL: Final = 60.0
"""Seconds between two beats."""
BEAT_SILENCE: Final = 3 * BEAT_INTERVAL
"""After a first beat, this much silence says that the daemon stopped its work on the build."""


async def beating[R](client: ClientConn | None, work: Callable[[], Awaitable[R]], interval: float | None = None) -> R:
    """Answer *work*, and send *client* a beat at once and each *interval* seconds until *work* ends.

    *interval* is :data:`BEAT_INTERVAL` unless a test says otherwise.

    A client that did not name the feature gets none. Nothing may follow what ends the log stream, so *work* writes
    neither an answer nor an error of the session.
    """
    if client is None or FEATURE_PYNIXD_BUILD_BEAT not in client.standard_features:
        return await work()
    buf = wire.BytesWriter("beat")
    await BUILD_BEAT.to_writer(
        WriteContext(writer=buf, version=wire.PROTOCOL_VERSION, features=client.standard_features)
    )
    beat = buf.get_bytes()
    pause = BEAT_INTERVAL if interval is None else interval

    async def beats() -> None:
        while True:
            # `post` waits for no client. On a closed transport it raises, and the session hears of that by itself.
            with contextlib.suppress(Exception):
                client.post(beat)
            await anyio.sleep(pause)

    try:
        async with anyio.create_task_group() as tg:
            tg.start_soon(beats)
            answer = await work()
            tg.cancel_scope.cancel()
    except BaseExceptionGroup as group:
        # `beats` never raises: the one error is the work's, and a caller matches it by its class.
        if len(group.exceptions) == 1:
            error = group.exceptions[0]
            raise error from error.__cause__
        raise
    return answer
