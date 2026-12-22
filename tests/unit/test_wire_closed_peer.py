"""A write to a peer that closed its end is a :exc:`BrokenPipeError`, on uvloop as on asyncio.

uvloop drops the bytes of a write while the transport closes, with no error, and raises ``RuntimeError: unable to
perform operation on <UnixTransport closed=True ...>`` once it has closed. Neither says the link dropped: a delta pull
whose link drops between its two ops would pass the second on as a bug and not fall back to the NAR
(``tests/functional/test_delta_faults.py``, nixidae/nixidae#1976). Without the check, this test's writes vanish.
"""

from __future__ import annotations

import socket

import pytest

from pynixd.unix_socket import link_socket
from pynixd.wire import UnixNixReader, UnixNixWriter


async def test_a_write_after_the_peer_closed_is_a_broken_pipe() -> None:
    ours, theirs = socket.socketpair(socket.AF_UNIX)
    link = await link_socket(ours)
    try:
        reader = UnixNixReader(link, identifier="test")
        writer = UnixNixWriter(link, identifier="test")
        theirs.close()
        with pytest.raises(EOFError):
            await reader.readexactly(1)
        # The first write after EOF meets EPIPE in the transport, which closes; the write after it meets the closed
        # transport.
        with pytest.raises(BrokenPipeError):
            for _ in range(3):
                writer.write(b"positions")
                await writer.drain()
    finally:
        await link.stream.aclose()
