"""A write to an SSH peer that dropped raises :exc:`BrokenPipeError`, as the reader raises :exc:`EOFError`.

asyncssh's drain re-raises the error the connection stored when it was lost (``asyncssh/stream.py``,
``SSHStreamSession.drain``): :exc:`asyncssh.misc.ConnectionLost` for a peer that closed the TCP connection with
no SSH disconnect, and it is no :exc:`OSError`. A delta that met it escaped its fallback
(:func:`pynixd.delta.failing_as_delta`), so the copy failed where it should have sent the NAR.

A peer that resets the connection reaches the writer as :exc:`ConnectionResetError` instead, which the fallback
already catches; so the writer below stands in for asyncssh's, and raises what asyncssh's drain raises.
"""

from __future__ import annotations

from typing import Any, cast

import asyncssh
import pytest

from pynixd.delta import DeltaError, failing_as_delta
from pynixd.wire import SSHNixWriter


class _Channel:
    def get_write_buffer_size(self) -> int:
        return 0

    def is_closing(self) -> bool:
        return False


class _Lost:
    """An ``SSHWriter`` whose connection was lost: writes buffer, the drain raises the stored error."""

    channel = _Channel()

    def write(self, data: bytes) -> None:
        pass

    async def drain(self) -> None:
        raise asyncssh.misc.ConnectionLost("Connection lost")


async def test_a_lost_connection_breaks_the_pipe() -> None:
    writer = SSHNixWriter(cast("Any", _Lost()), identifier="t")
    with pytest.raises(DeltaError) as raised, failing_as_delta("a push"):
        writer.write(b"x")
        await writer.drain()
    assert isinstance(raised.value.__cause__, BrokenPipeError)
