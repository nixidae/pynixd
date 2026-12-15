"""Wire primitives against `src/libutil-tests/serialise.cc` (nixidae/nixidae#1693).

`readNum`, `readString` and `readPadding` are the readers of `pynixd.wire` and of `nix_daemon_protocol.io`. pynixd
reads every number as a `uint64` and refuses a value out of a field's range where it converts it, not as it reads
it (nixidae/nixidae#1706).
"""

from __future__ import annotations

import socket
import struct

import anyio
import pytest

from nix_daemon_protocol.exceptions import SerialisationError
from nix_daemon_protocol.io import BytesReader as ProtocolReader
from pynixd.unix_socket import link_socket
from pynixd.wire import BytesReader, BytesWriter, UnixNixReader
from tests._conftest.nix_golden import unaccounted

SOURCE = "libutil-tests/serialise.cc"

PORTED = {
    "readNum.negativeValuesSerialiseWellDefined",
    "readString.roundTrip",
    "readString.bogusLengthDoesNotPreallocate",
    "readPadding.works",
    "readString.veryLargeString",
}

PASSED_ON = (
    "pynixd reads an error's level as a number and passes it on unchanged; the client that renders the error "
    "clamps it or refuses it"
)

NOT_PORTED: dict[str, str] = {
    "readError.bogusLevelIsClamped": PASSED_ON,
    "readError.uint64LevelError": PASSED_ON,
    "sourceToSink.forcedUnwindUcaughtExceptions": "a regression of Boost.Context coroutines, which pynixd has none of",
    "sourceToSink.empty": (
        "`sourceToSink` runs its function as a Boost.Context coroutine, and a sink finished with no data still runs it "
        "once; pynixd has no coroutines"
    ),
}

DATA: dict[str, str | None] = {}

READERS = [BytesReader, ProtocolReader]


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


@pytest.mark.parametrize("reader", READERS)
async def test_a_negative_number_reads_as_its_uint64(reader: type[BytesReader]) -> None:
    assert await reader(struct.pack("<q", -1)).read_uint64() == 2**64 - 1
    assert await reader(struct.pack("<q", -2)).read_uint64() == 2**64 - 2


@pytest.mark.parametrize("reader", READERS)
@pytest.mark.parametrize(
    "text", [b"", b"x", b"1234567", b"12345678", b"123456789", b"a" * 300_000], ids=lambda text: str(len(text))
)
async def test_a_string_round_trips(reader: type[BytesReader], text: bytes) -> None:
    writer = BytesWriter()
    writer.write_bytes(text)
    assert await reader(writer.get_bytes()).read_bytes() == text


@pytest.mark.parametrize("reader", READERS)
async def test_a_bogus_length_fails_on_the_read(reader: type[BytesReader]) -> None:
    with pytest.raises(EOFError):
        await reader(struct.pack("<Q", 1 << 40)).read_bytes()


def string(length: int, padding: bytes) -> bytes:
    return struct.pack("<Q", length) + b"x" * length + padding


@pytest.mark.parametrize("reader", READERS)
async def test_zero_padding_reads(reader: type[BytesReader]) -> None:
    for length in range(8):
        assert await reader(string(length, b"\0" * (-length % 8))).read_bytes() == b"x" * length


@pytest.mark.parametrize("reader", READERS)
async def test_non_zero_padding_is_refused(reader: type[BytesReader]) -> None:
    for length in range(1, 8):
        size = -length % 8
        cases = [b"\xff" * size, *(bytes(1 if i == byte else 0 for i in range(size)) for byte in range(size))]
        for padding in cases:
            with pytest.raises(SerialisationError, match="non-zero padding"):
                await reader(string(length, padding)).read_bytes()


LARGE = 64 * 1024 * 1024
"""Nix's case reads 1 GiB. Through `UnixNixReader` that peaks at 2.1 GiB resident (measured 2026-12-15: the parts,
then their join), and the unit suite runs a worker per core in a 3 GiB guest. 64 MiB is 512 times the reader's
read-ahead and many socket buffers, which is what the case is about: a string that arrives in pieces reads whole."""


async def test_a_very_large_string_that_arrives_in_pieces_reads_whole() -> None:
    """`readString.veryLargeString` (`serialise.cc:41`): the length, then the bytes in 64 KiB pieces, from a stream."""
    write_end, read_end = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    writer, reader = await link_socket(write_end), await link_socket(read_end)
    got: dict[str, bytes] = {}
    try:

        async def send() -> None:
            await writer.stream.send(struct.pack("<Q", LARGE))
            piece = b"a" * (64 * 1024)
            for _ in range(LARGE // len(piece)):
                await writer.stream.send(piece)

        async def receive() -> None:
            got["text"] = await UnixNixReader(reader).read_bytes()

        async with anyio.create_task_group() as tg:
            tg.start_soon(send)
            tg.start_soon(receive)
    finally:
        await writer.stream.aclose()
        await reader.stream.aclose()
    assert len(got["text"]) == LARGE
    assert got["text"] == b"a" * LARGE
