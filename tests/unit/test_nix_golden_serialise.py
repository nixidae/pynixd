"""Wire primitives against `src/libutil-tests/serialise.cc` (nixidae/nixidae#1693).

`readNum`, `readString` and `readPadding` are the readers of `pynixd.wire` and of `nix_daemon_protocol.io`. pynixd
reads every number as a `uint64` and refuses a value out of a field's range where it converts it, not as it reads
it (nixidae/nixidae#1706).
"""

from __future__ import annotations

import struct

import pytest

from nix_daemon_protocol.exceptions import SerialisationError
from nix_daemon_protocol.io import BytesReader as ProtocolReader
from pynixd.wire import BytesReader, BytesWriter
from tests._conftest.nix_golden import unaccounted

SOURCE = "libutil-tests/serialise.cc"

PORTED = {
    "readNum.negativeValuesSerialiseWellDefined",
    "readString.roundTrip",
    "readString.bogusLengthDoesNotPreallocate",
    "readPadding.works",
}

PASSED_ON = (
    "pynixd reads an error's level as a number and passes it on unchanged; the client that renders the error "
    "clamps it or refuses it"
)

NOT_PORTED: dict[str, str] = {
    "readError.bogusLevelIsClamped": PASSED_ON,
    "readError.uint64LevelError": PASSED_ON,
    "sourceToSink.forcedUnwindUcaughtExceptions": "a regression of Boost.Context coroutines, which pynixd has none of",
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
