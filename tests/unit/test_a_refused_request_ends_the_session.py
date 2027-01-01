"""A request with a value Nix refuses ends the session, for an operation with a handler too (nixidae/nixidae#1709).

Nix reads AddToStoreNar's path info and AddSignatures' signatures before `startWork` (`daemon.cc:924`, `:986`), and
parses each value as it reads it, so a value it refuses closes the connection (`daemon.cc:1218`). The rest of the
request, AddToStoreNar's NAR, stays unread. pynixd's handlers read through `read_request`, which closes the same way;
otherwise pynixd reads the NAR as the next operation.
"""

from __future__ import annotations

import struct
from types import SimpleNamespace
from typing import Any

import pytest

from nix_daemon_protocol.constants import PROTOCOL_VERSION
from pynixd.exceptions import ClosingError
from pynixd.handlers.add_signatures import AddSignaturesHandler
from pynixd.handlers.add_to_store_nar import AddToStoreNarHandler
from pynixd.serde.context import ReadContext
from pynixd.wire import BytesReader

PATH = f"/nix/store/{'a' * 32}-x"
SIG = "k:" + "A" * 86 + "=="


def _frame(token: bytes | int) -> bytes:
    if isinstance(token, int):
        return struct.pack("<Q", token)
    return struct.pack("<Q", len(token)) + token + b"\0" * (-len(token) % 8)


def _add_to_store_nar(nar_hash: str) -> bytes:
    info: list[bytes | int] = [PATH.encode(), b"", nar_hash.encode(), 0, 0, 0, 0, 0, b""]
    return b"".join(map(_frame, [*info, 0, 0])) + _frame(b"the NAR's frames")


def _add_signatures(sig: str) -> bytes:
    return b"".join(map(_frame, [PATH.encode(), 1, sig.encode()]))


async def _handle(handler: Any, body: bytes) -> None:
    reader = BytesReader(body, "test")
    proxy = SimpleNamespace(read_context=ReadContext(reader=reader, version=PROTOCOL_VERSION), grant=None)
    await handler().handle(SimpleNamespace(proxy=proxy))


@pytest.mark.parametrize(
    ("handler", "body", "words"),
    [
        (AddToStoreNarHandler, _add_to_store_nar("nope"), "has wrong length for hash algorithm"),
        (AddToStoreNarHandler, _add_to_store_nar("0" * 64).replace(b"/nix/store/a", b"/nix/store/e", 1), "base-32"),
        (AddSignaturesHandler, _add_signatures("k"), "is missing a key name"),
    ],
    ids=["nar hash", "store path", "signature"],
)
async def test_a_value_nix_refuses_closes_the_session(handler: Any, body: bytes, words: str) -> None:
    with pytest.raises(ClosingError, match=words):
        await _handle(handler, body)


async def test_the_check_is_the_codec_s() -> None:
    """The control: a good signature passes the read and the paths it names are held, which this fake proxy cannot."""
    with pytest.raises(AttributeError, match="hold"):
        await _handle(AddSignaturesHandler, _add_signatures(SIG))
