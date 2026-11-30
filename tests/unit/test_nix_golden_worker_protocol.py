"""pynixd's worker-protocol codec against Nix's golden files, `src/libstore-tests/worker-protocol.cc`.

Each case of that file names a golden `.bin` and, beside it, the same values as Nix's JSON. The
expected values come from the JSON, so a read and a write that share a mistake still fail: a byte
round trip alone would pass them. nixidae/nixidae#1693.
"""

from __future__ import annotations

import base64
import json
import types
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, get_args, get_origin

import pytest

from nix_daemon_protocol.build_result import BuildMode
from nix_daemon_protocol.content_address import ContentAddress as WireContentAddress
from nix_daemon_protocol.context import ReadContext, WriteContext
from nix_daemon_protocol.io import BytesReader, BytesWriter
from nix_daemon_protocol.protocol import OptTrusted
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.wire_message import _find_reader, _find_writer
from pynixd_store.content_address import ContentAddress, Method
from tests._conftest.nix_golden import Case, cases, golden

if TYPE_CHECKING:
    from collections.abc import Callable

SOURCE = "libstore-tests/worker-protocol.cc"

METHODS = {"text": Method.TEXT, "flat": Method.FLAT, "nar": Method.NAR, "git": Method.GIT}


def content_address(value: dict[str, str]) -> WireContentAddress:
    """`ContentAddress` from Nix's JSON (`content-address.cc`): a method and an SRI hash."""
    algo, _, digest = value["hash"].partition("-")
    rendered = ContentAddress(METHODS[value["method"]], algo, base64.b64decode(digest)).render()
    return WireContentAddress(rendered)


def parsed_address(value: WireContentAddress | None) -> ContentAddress | None:
    return None if value is None else ContentAddress.parse(value)


def trusted(value: bool | None) -> OptTrusted:  # noqa: FBT001 -- one JSON value
    return {None: OptTrusted.UNKNOWN, True: OptTrusted.TRUSTED, False: OptTrusted.NOT_TRUSTED}[value]


@dataclass(frozen=True, slots=True)
class Shape:
    """How pynixd reads one golden file: the annotation of each value, and Nix's JSON as the values in wire order.

    The last annotation stands for every value after it.
    """

    annotations: tuple[Any, ...]  # wire annotations: a class or a generic alias such as `set[StorePath]`
    expected: Callable[[Any], list[Any]]
    comparable: Callable[[Any], object] = lambda value: value

    def annotation(self, index: int) -> Any:  # a wire annotation, as above
        return self.annotations[min(index, len(self.annotations) - 1)]


SHAPES: dict[str, Shape] = {
    "string": Shape((str,), list),
    "store-path": Shape((StorePath,), lambda values: [StorePath(v) for v in values]),
    "content-address": Shape(
        (WireContentAddress,), lambda values: [content_address(v) for v in values], parsed_address
    ),
    # The fourth value nests a list in a list; the wire carries the length, then each element.
    "vector": Shape((list[str], list[str], list[str], list[list[str]]), list),
    # `std::set<StringSet>` has no counterpart: no operation carries a set of sets, and a Python
    # set cannot hold one. A list of the sorted lists has the same bytes.
    "set": Shape(
        (set[str], set[str], set[str], list[list[str]]),
        lambda values: [*(set(v) for v in values[:3]), values[3]],
    ),
    "optional-store-path": Shape(
        (StorePath | None,), lambda values: [None if v is None else StorePath(v) for v in values]
    ),
    "optional-content-address": Shape(
        (WireContentAddress | None,),
        lambda values: [None if v is None else content_address(v) for v in values],
        parsed_address,
    ),
    "build-mode": Shape((BuildMode,), lambda values: [BuildMode(v) for v in values]),
    "optional-trusted-flag": Shape((OptTrusted,), lambda values: [trusted(v) for v in values]),
}


PENDING = "not ported yet: nixidae/nixidae#1693"

NOT_PORTED: dict[str, str] = {
    "ordering": PENDING,
    "partialOrderingSameFeatures": PENDING,
    "partialOrderingSubsetFeatures": PENDING,
    "partialOrderingUnordered": PENDING,
    "partialOrderingHigherNumberFewerFeatures": PENDING,
    "partialOrderingEmptyFeatures": PENDING,
    "derivedPath_1_29": PENDING,
    "derivedPath_1_30": PENDING,
    "drvOutput": PENDING,
    "unkeyedRealisation_realisation_with_path": PENDING,
    "realisation_realisation_with_path": PENDING,
    "buildResult_1_27": PENDING,
    "buildResult_1_28": PENDING,
    "buildResult_1_29": PENDING,
    "buildResult_1_37": PENDING,
    "buildResult_realisation_with_path": PENDING,
    "keyedBuildResult_1_29": PENDING,
    "unkeyedValidPathInfo_1_15": PENDING,
    "validPathInfo_1_15": PENDING,
    "validPathInfo_1_16": PENDING,
    "clientHandshakeInfo_1_30": PENDING,
    "clientHandshakeInfo_1_33": PENDING,
    "clientHandshakeInfo_1_35": PENDING,
    "handshake_log": PENDING,
    "handshake_features": PENDING,
    "handshake_client_replay": PENDING,
    "handshake_client_truncated_replay_throws": PENDING,
    "handshake_client_corrupted_throws": PENDING,
    "buildResult_1_29_compat": PENDING,
}
"""Each case of the file with no port here, and why."""


def test_every_case_is_ported_or_has_a_reason() -> None:
    names = {c.name for c in cases(SOURCE)}
    ported_names = {c.name for c in cases(SOURCE) if c.stem in SHAPES}
    assert sorted(names - ported_names - NOT_PORTED.keys()) == []
    assert sorted(NOT_PORTED.keys() - names) == [], "an entry names no case of the pinned Nix"
    assert sorted(NOT_PORTED.keys() & ported_names) == [], "an entry names a ported case"


def ported(*, writes: bool) -> list[Case]:
    return [c for c in cases(SOURCE) if c.stem in SHAPES and (c.writes if writes else c.reads)]


def expected(case: Case) -> list[Any]:
    assert case.stem is not None
    shape = SHAPES[case.stem]
    return shape.expected(json.loads(golden(SOURCE, case.stem, ".json").read_text(encoding="utf-8")))


def nix_bytes(case: Case) -> bytes:
    assert case.stem is not None
    return golden(SOURCE, case.stem, ".bin").read_bytes()


async def read(case: Case, data: bytes) -> list[object]:
    """The values of *data*, each made comparable; fails on a byte left over."""
    assert case.stem is not None
    shape = SHAPES[case.stem]
    reader = BytesReader(data)
    context = ReadContext(reader=reader, version=case.version, features=case.features)
    got = [
        await _find_reader(shape.annotation(index), case.version, case.features)(context)
        for index in range(len(expected(case)))
    ]
    assert reader.remaining() == b""
    return [shape.comparable(v) for v in got]


def in_nix_order(annotation: Any, value: Any) -> tuple[Any, Any]:  # a wire annotation and its value
    """A set as Nix writes it: sorted, which pynixd does not do (NIX-DEVIATION at `wire_message._find_writer`)."""
    if get_origin(annotation) is set:
        return types.GenericAlias(list, get_args(annotation)), sorted(value)
    return annotation, value


async def write(case: Case, *, nix_order: bool) -> bytes:
    assert case.stem is not None
    shape = SHAPES[case.stem]
    writer = BytesWriter()
    context = WriteContext(writer=writer, version=case.version, features=case.features)
    for index, value in enumerate(expected(case)):
        annotation = shape.annotation(index)
        if nix_order:
            annotation, value = in_nix_order(annotation, value)
        await _find_writer(annotation, case.version, case.features)(value, context)
    return writer.bytes()


@pytest.mark.parametrize("case", ported(writes=False), ids=lambda c: c.name)
async def test_pynixd_reads_what_nix_wrote(case: Case) -> None:
    assert case.stem is not None
    shape = SHAPES[case.stem]
    assert await read(case, nix_bytes(case)) == [shape.comparable(v) for v in expected(case)]


@pytest.mark.parametrize("case", ported(writes=True), ids=lambda c: c.name)
async def test_pynixd_writes_what_nix_wrote(case: Case) -> None:
    assert await write(case, nix_order=True) == nix_bytes(case)


@pytest.mark.parametrize("case", ported(writes=True), ids=lambda c: c.name)
async def test_pynixd_reads_back_its_own_order(case: Case) -> None:
    """A set in pynixd's own order still reads back as Nix's values."""
    assert case.stem is not None
    shape = SHAPES[case.stem]
    assert await read(case, await write(case, nix_order=False)) == [shape.comparable(v) for v in expected(case)]
