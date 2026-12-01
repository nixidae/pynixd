"""AddMultipleToStore with a path info Nix refuses: the error, the stream drained, the session going on.

Nix reads each path info inside the frames, after `startWork` (`worker-protocol.cc:421` through `daemon.cc:506`),
so a refused value is an error the client reads, and the `FramedSource` destructor (`daemon.cc:507`) reads the rest
of the frames: the next operation starts where the stream ends. nixidae/nixidae#1709.
"""

from __future__ import annotations

import struct
from types import SimpleNamespace
from typing import Any

import pytest

from nix_daemon_protocol.constants import PROTOCOL_VERSION
from pynixd.handlers import add_multiple_to_store
from pynixd.handlers.add_multiple_to_store import AddMultipleToStoreHandler
from pynixd.serde.auth import Role
from pynixd.serde.context import ReadContext
from pynixd.wire import BytesReader

PATH = f"/nix/store/{'a' * 32}-x"
NEXT_OP = 11


def _frame(token: bytes | int) -> bytes:
    if isinstance(token, int):
        return struct.pack("<Q", token)
    return struct.pack("<Q", len(token)) + token + b"\0" * (-len(token) % 8)


def _stream(nar_hash: str) -> bytes:
    info: list[bytes | int] = [PATH.encode(), b"", nar_hash.encode(), 0, 0, 0, 0, 0, b""]
    payload = b"".join(map(_frame, [1, *info])) + b"the NAR, unread" * 100
    frames = b"".join(_frame(len(chunk)) + chunk for chunk in (payload[:64], payload[64:]))
    return b"".join(map(_frame, [0, 0])) + frames + _frame(0) + _frame(NEXT_OP)


class _Router:
    async def add_multiple_to_store(self, _write: Any, _count: int, paths: Any, **_: Any) -> None:
        async for _ in paths:
            pass


async def test_a_refused_nar_hash_is_an_error_after_which_the_next_operation_reads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(add_multiple_to_store, "write_router", lambda _store: _Router())
    reader = BytesReader(_stream("nope"), "test")
    proxy = SimpleNamespace(
        r=reader,
        read_context=ReadContext(reader=reader, version=PROTOCOL_VERSION),
        grant=None,
        version=PROTOCOL_VERSION,
        standard_features=frozenset(),
        repairs_adds=False,
        metrics_enabled=False,
        client=None,
        local_store=None,
        op_trace=SimpleNamespace(annotate=lambda *_: None),
    )
    ctx = SimpleNamespace(proxy=proxy, role=Role.ADMIN)
    with pytest.raises(ValueError, match="has wrong length for hash algorithm"):
        await AddMultipleToStoreHandler().handle(ctx)  # type: ignore[arg-type]  # a fake session, for the handler's reads
    assert await reader.read_uint64() == NEXT_OP
