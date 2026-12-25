"""The strings of one request take a bounded amount of memory (nixidae/security#76)."""

from __future__ import annotations

import pytest

from pynixd.exceptions import ClosingError
from pynixd.wire import STRING_COST, BytesReader, BytesWriter, FramedReader

WORD = "x" * 100


def _reader(strings: list[str], budget: int | None) -> BytesReader:
    writer = BytesWriter()
    writer.write_string_list(strings)
    reader = BytesReader(writer.get_bytes())
    reader.budget = budget
    return reader


@pytest.mark.parametrize("words", [[WORD] * 10, [""] * 10], ids=["long", "empty"])
async def test_a_list_past_the_budget_is_refused(words: list[str]) -> None:
    cost = sum(len(word) + STRING_COST for word in words)
    assert await _reader(words, cost).read_string_list() == words
    with pytest.raises(ClosingError, match="larger than this server takes"):
        await _reader(words, cost - 1).read_string_list()


async def test_a_string_is_refused_by_its_length_before_its_bytes_arrive() -> None:
    reader = BytesReader((1 << 40).to_bytes(8, "little"))
    reader.budget = 1 << 20
    with pytest.raises(ClosingError):
        await reader.read_bytes()


async def test_no_budget_is_no_limit() -> None:
    assert await _reader([WORD] * 10, None).read_string_list() == [WORD] * 10


async def test_a_nar_does_not_count_and_a_framed_string_does() -> None:
    writer = BytesWriter()
    nar = b"n" * 4096
    text = BytesWriter()
    text.write_string(WORD)
    for frame in (nar, text.get_bytes()):
        writer.write_uint64(len(frame))
        writer.write(frame)
    writer.write_uint64(0)
    source = BytesReader(writer.get_bytes())
    source.budget = STRING_COST
    frames = FramedReader(source)
    assert await frames.readexactly(len(nar)) == nar
    with pytest.raises(ClosingError):
        await frames.read_bytes()
