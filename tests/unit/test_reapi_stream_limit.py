"""How many calls the REAPI server takes at once on one connection.

Siso sends every call on one HTTP/2 connection, and an `Execute` holds its stream until its action is built. h2's
default of 100 streams let 100 queued actions take every stream, so Siso's reads waited for one, got "no ops in
30s" and failed: 30 of them in a Chromium build with 10 build slots.
"""

from __future__ import annotations

import socket
from typing import TYPE_CHECKING

import anyio
import h2.connection
import h2.events
from h2.settings import SettingCodes

from pynixd.reapi.server import STREAMS, _Server

if TYPE_CHECKING:
    from pathlib import Path


class _Hold:
    def connected(self) -> None:
        pass

    def disconnected(self) -> None:
        pass


async def _server_settings(path: Path) -> dict[int, int]:
    client = h2.connection.H2Connection()
    client.initiate_connection()
    async with await anyio.connect_unix(path) as stream:
        await stream.send(client.data_to_send())
        settings: dict[int, int] = {}
        with anyio.fail_after(5):
            while SettingCodes.MAX_CONCURRENT_STREAMS not in settings:
                for event in client.receive_data(await stream.receive()):
                    if isinstance(event, h2.events.RemoteSettingsChanged):
                        settings.update({code: change.new_value for code, change in event.changed_settings.items()})
                await stream.send(client.data_to_send())
        return settings


async def test_one_connection_takes_more_calls_than_h2_s_default(tmp_path: Path) -> None:
    path = tmp_path / "reapi.sock"
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    listener.bind(str(path))
    listener.listen()
    listener.setblocking(False)
    server = _Server([], _Hold())  # type: ignore[arg-type]  # the two calls `_Protocol` makes of a hold
    await server.start(sock=listener)
    try:
        settings = await _server_settings(path)
    finally:
        server.close()
        await server.wait_closed()
    assert settings[SettingCodes.MAX_CONCURRENT_STREAMS] == STREAMS
    assert STREAMS > 100
