"""pynixd's codec against Nix's golden files of `src/libstore-tests/common-protocol.cc` (nixidae/nixidae#1693).

The common protocol has no version, so each case runs at every version pynixd speaks: a codec of
these types that changes with the version fails here.
"""

from __future__ import annotations

import itertools
from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.exceptions import SerialisationError
from nix_daemon_protocol.io import BytesWriter
from nix_daemon_protocol.store_path import HASH_LEN, MAX_NAME_LEN, StorePath
from pynixd.wire import MINIMUM_PROTOCOL, PROTOCOL_VERSION
from tests._conftest.nix_golden import Case, cases, golden
from tests._conftest.nix_golden_shapes import COMMON_SHAPES, expected, read, write

if TYPE_CHECKING:
    from collections.abc import Callable

SOURCE = "libstore-tests/common-protocol.cc"

VERSIONS = range(MINIMUM_PROTOCOL, PROTOCOL_VERSION + 1)

PORTED = [
    pytest.param(case, version, id=f"{case.name}-1.{version & 0xFF}")
    for case, version in itertools.product(cases(SOURCE), VERSIONS)
    if case.stem is not None
]

HAND_PORTED: set[str] = set()
"""The `TEST_F` cases a test below ports by hand: they build their bytes in C++ and have no golden pair."""


def ports[F](name: str) -> Callable[[F], F]:
    def mark(test: F) -> F:
        HAND_PORTED.add(name)
        return test

    return mark


def test_every_case_is_ported() -> None:
    found = cases(SOURCE)
    assert found, "the parser found no case"
    plain = {c.name for c in found if c.stem is None}
    assert sorted(c.name for c in found if c.stem is not None and c.stem not in COMMON_SHAPES) == []
    assert sorted(plain - HAND_PORTED) == []
    assert sorted(HAND_PORTED - plain) == [], "a hand port names no `TEST_F` of the pinned Nix"


@pytest.mark.parametrize(("case", "version"), PORTED)
async def test_pynixd_reads_what_nix_wrote(case: Case, version: int) -> None:
    assert case.stem is not None
    shape = COMMON_SHAPES[case.stem]
    values = expected(SOURCE, case.stem, shape)
    got, left = await read(golden(SOURCE, case.stem, ".bin").read_bytes(), shape, len(values), version, frozenset())
    assert [shape.comparable(v) for v in got] == [shape.comparable(v) for v in values]
    assert left == b""


@pytest.mark.parametrize(("case", "version"), PORTED)
async def test_pynixd_writes_what_nix_wrote(case: Case, version: int) -> None:
    assert case.stem is not None
    shape = COMMON_SHAPES[case.stem]
    ours = await write(expected(SOURCE, case.stem, shape), shape, version, frozenset())
    assert ours == golden(SOURCE, case.stem, ".bin").read_bytes()


# `CommonProtoStorePathTest` (`common-protocol.cc:155`): one store path, written with `writeString` and read with
# `Serialise<StorePath>::read` of a store in `/nix/store`, the unit suite's store directory.

DUMMY_HASH = "f" * HASH_LEN
"""The hash part of `StorePath::dummy` (`path.cc:100`)."""

STORE_PATH = COMMON_SHAPES["store-path"]
OPTIONAL_STORE_PATH = COMMON_SHAPES["optional-store-path"]


def basename(name_length: int) -> str:
    """`makeBasename` of the fixture."""
    return f"{DUMMY_HASH}-{'x' * name_length}"


def wire_string(text: str) -> bytes:
    writer = BytesWriter()
    writer.write_string(text)
    return writer.bytes()


async def read_store_path(text: str) -> StorePath:
    """*text* through pynixd's readers of `StorePath` and of `std::optional<StorePath>`, which must agree."""
    [got], left = await read(wire_string(text), STORE_PATH, 1, PROTOCOL_VERSION, frozenset())
    [optional], optional_left = await read(wire_string(text), OPTIONAL_STORE_PATH, 1, PROTOCOL_VERSION, frozenset())
    assert left == optional_left == b""
    assert got == optional
    assert isinstance(got, StorePath)
    return got


async def refused(text: str) -> None:
    for shape in (STORE_PATH, OPTIONAL_STORE_PATH):
        with pytest.raises(ValueError, match="store"):
            await read(wire_string(text), shape, 1, PROTOCOL_VERSION, frozenset())


@ports("maximum_length")
async def test_a_path_with_the_longest_name_is_read() -> None:
    assert await read_store_path(f"/nix/store/{basename(MAX_NAME_LEN)}") == StorePath(basename(MAX_NAME_LEN))


@ports("too_long")
async def test_a_path_with_a_longer_name_is_refused_unread() -> None:
    """The string is longer than `maxCanonicalStorePathLen`, so it is refused before its bytes are read: the length
    alone, with no bytes after it, gives the same refusal (`SerialisationError`)."""
    text = f"/nix/store/{basename(MAX_NAME_LEN + 1)}"
    assert len(text) == StorePath.max_wire_length() + 1
    for shape in (STORE_PATH, OPTIONAL_STORE_PATH):
        for data in (wire_string(text), wire_string(text)[:8]):
            with pytest.raises(SerialisationError, match=r"^string is too long$"):
                await read(data, shape, 1, PROTOCOL_VERSION, frozenset())


@ports("wrong_store_dir")
async def test_a_path_of_another_store_is_refused() -> None:
    await refused(f"/gnu/store/{basename(MAX_NAME_LEN)}")


@ports("no_dot_dots")
async def test_a_dot_dot_after_the_store_directory_is_refused() -> None:
    """The text after `/nix/store/` is the base name, so `..` is no path component there."""
    await refused(f"/nix/store/../{basename(8)}")


async def test_a_spelling_that_canon_path_cleans_is_refused() -> None:
    """`parseStorePathCanonical` (`store-dir-config.cc:34`) takes only what `printStorePath` writes. Nix 2.35's
    reader, `parseStorePath`, cleaned each of these to the one store path, and pynixd did too. `no_dot_dots` above
    still passed then: its `..` leaves the store."""
    base = basename(8)
    for text in (f"/nix/store//{base}", f"/nix/store/{base}/", f"/nix/store/x/../{base}", f"/nix/./store/{base}"):
        assert StorePath.in_store(text, "/nix/store") == StorePath(base)
        await refused(text)
