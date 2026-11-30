"""pynixd's codec against Nix's golden files of `src/libstore-tests/common-protocol.cc` (nixidae/nixidae#1693).

The common protocol has no version, so each case runs at every version pynixd speaks: a codec of
these types that changes with the version fails here.
"""

from __future__ import annotations

import itertools

import pytest

from pynixd.wire import MINIMUM_PROTOCOL, PROTOCOL_VERSION
from tests._conftest.nix_golden import Case, cases, golden
from tests._conftest.nix_golden_shapes import COMMON_SHAPES, expected, read, write

SOURCE = "libstore-tests/common-protocol.cc"

VERSIONS = range(MINIMUM_PROTOCOL, PROTOCOL_VERSION + 1)

PORTED = [
    pytest.param(case, version, id=f"{case.name}-1.{version & 0xFF}")
    for case, version in itertools.product(cases(SOURCE), VERSIONS)
]


def test_every_case_is_ported() -> None:
    found = cases(SOURCE)
    assert found, "the parser found no case"
    assert sorted(c.name for c in found if c.stem not in COMMON_SHAPES) == []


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
