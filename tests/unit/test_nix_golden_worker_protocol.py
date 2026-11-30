"""pynixd's worker-protocol codec against Nix's golden files, `src/libstore-tests/worker-protocol.cc`.

Each case of that file names a golden `.bin` and, beside it, the same values as Nix's JSON. The
expected values come from the JSON, so a read and a write that share a mistake still fail: a byte
round trip alone would pass them. nixidae/nixidae#1693.
"""

from __future__ import annotations

import base64
import json
from collections.abc import Iterator
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import pytest

from nix_daemon_protocol.build_result import BuildMode
from nix_daemon_protocol.content_address import ContentAddress as WireContentAddress
from nix_daemon_protocol.context import ReadContext, WriteContext
from nix_daemon_protocol.io import BytesReader, BytesWriter
from nix_daemon_protocol.nar_hash import NARHash
from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
from nix_daemon_protocol.protocol import OptTrusted
from nix_daemon_protocol.signature import Signature
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from nix_daemon_protocol.wire_message import _find_reader, _find_writer
from nix_daemon_protocol.wire_time import Time
from pynixd_store.content_address import ContentAddress, Method
from tests._conftest.nix_golden import Case, cases, golden

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

SOURCE = "libstore-tests/worker-protocol.cc"

METHODS = {"text": Method.TEXT, "flat": Method.FLAT, "nar": Method.NAR, "git": Method.GIT}


class NixOrderSet[T](set[T]):
    """A set that iterates sorted, as a `std::set` does.

    pynixd writes a set in its own order (NIX-DEVIATION at `wire_message._find_writer`). An expected
    value holds its sets in this class, so the writer meets Nix's order and the bytes can match.
    Models take it through `model_construct`, because validation would copy it into a plain set.
    """

    def __iter__(self) -> Iterator[T]:
        return iter(sorted(super().__iter__()))  # type: ignore[arg-type]  # every element type here is ordered


def nix_set[T](values: Iterable[T]) -> NixOrderSet[T]:
    return NixOrderSet(values)


def content_address(value: dict[str, str] | None) -> WireContentAddress | None:
    """`ContentAddress` from Nix's JSON (`content-address.cc`): a method and an SRI hash."""
    if value is None:
        return None
    algo, _, digest = value["hash"].partition("-")
    rendered = ContentAddress(METHODS[value["method"]], algo, base64.b64decode(digest)).render()
    return WireContentAddress(rendered)


def parsed_address(value: WireContentAddress | None) -> ContentAddress | None:
    return None if value is None else ContentAddress.parse(value)


def trusted(value: bool | None) -> OptTrusted:  # noqa: FBT001 -- one JSON value
    return {None: OptTrusted.UNKNOWN, True: OptTrusted.TRUSTED, False: OptTrusted.NOT_TRUSTED}[value]


def store_path(value: str | None) -> StorePath | None:
    return None if value is None else StorePath(value)


def unkeyed_path_info(value: dict[str, Any]) -> UnkeyedValidPathInfo:  # one path info of Nix's JSON
    """`UnkeyedValidPathInfo` from Nix's JSON (`path-info.cc`)."""
    algo, _, digest = value["narHash"].partition("-")
    assert algo == "sha256"
    return UnkeyedValidPathInfo.model_construct(
        deriver=store_path(value["deriver"]),
        nar_hash=NARHash(base64.b64decode(digest).hex()),
        references=nix_set(StorePath(p) for p in value["references"]),
        registration_time=Time(value["registrationTime"]),
        nar_size=value["narSize"],
        ultimate=value["ultimate"],
        sigs=nix_set(Signature(f"{s['keyName']}:{s['sig']}") for s in value["signatures"]),
        ca=content_address(value["ca"]) or WireContentAddress(""),
        provenance="",
    )


def path_info(value: dict[str, Any]) -> ValidPathInfo:  # one path info of Nix's JSON
    return ValidPathInfo.model_construct(path=StorePath(value["path"]), info=unkeyed_path_info(value))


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
    "content-address": Shape((WireContentAddress,), lambda values: [*map(content_address, values)], parsed_address),
    # The fourth value nests a list in a list; the wire carries the length, then each element.
    "vector": Shape((list[str], list[str], list[str], list[list[str]]), list),
    # `std::set<StringSet>` has no counterpart: no operation carries a set of sets, and a Python
    # set cannot hold one. A list of the sorted lists has the same bytes.
    "set": Shape(
        (set[str], set[str], set[str], list[list[str]]),
        lambda values: [*(nix_set(v) for v in values[:3]), values[3]],
    ),
    "optional-store-path": Shape((StorePath | None,), lambda values: [*map(store_path, values)]),
    "optional-content-address": Shape(
        (WireContentAddress | None,), lambda values: [*map(content_address, values)], parsed_address
    ),
    "build-mode": Shape((BuildMode,), lambda values: [BuildMode(v) for v in values]),
    "optional-trusted-flag": Shape((OptTrusted,), lambda values: [trusted(v) for v in values]),
    "valid-path-info-1.16": Shape((ValidPathInfo,), lambda values: [*map(path_info, values)]),
}


PENDING = "not ported yet: nixidae/nixidae#1693"
BELOW_FLOOR = (
    "below pynixd's floor, 1.35 (`MINIMUM_PROTOCOL`), where the serialiser has no branch: the 1.16 case "
    "holds the bytes every supported peer sends"
)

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
    "unkeyedValidPathInfo_1_15": BELOW_FLOOR,
    "validPathInfo_1_15": BELOW_FLOOR,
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
    assert sorted(SHAPES.keys() - {c.stem for c in cases(SOURCE) if c.stem}) == [], "a shape names no golden file"


def ported(*, writes: bool) -> list[Case]:
    return [c for c in cases(SOURCE) if c.stem in SHAPES and (c.writes if writes else c.reads)]


def shape_of(case: Case) -> Shape:
    assert case.stem is not None
    return SHAPES[case.stem]


def expected(case: Case) -> list[Any]:
    assert case.stem is not None
    return shape_of(case).expected(json.loads(golden(SOURCE, case.stem, ".json").read_text(encoding="utf-8")))


@pytest.mark.parametrize("case", ported(writes=False), ids=lambda c: c.name)
async def test_pynixd_reads_what_nix_wrote(case: Case) -> None:
    assert case.stem is not None
    shape = shape_of(case)
    values = expected(case)
    reader = BytesReader(golden(SOURCE, case.stem, ".bin").read_bytes())
    context = ReadContext(reader=reader, version=case.version, features=case.features)
    got = [
        await _find_reader(shape.annotation(index), case.version, case.features)(context)
        for index in range(len(values))
    ]
    assert [shape.comparable(v) for v in got] == [shape.comparable(v) for v in values]
    assert reader.remaining() == b""


@pytest.mark.parametrize("case", ported(writes=True), ids=lambda c: c.name)
async def test_pynixd_writes_what_nix_wrote(case: Case) -> None:
    assert case.stem is not None
    shape = shape_of(case)
    writer = BytesWriter()
    context = WriteContext(writer=writer, version=case.version, features=case.features)
    for index, value in enumerate(expected(case)):
        await _find_writer(shape.annotation(index), case.version, case.features)(value, context)
    assert writer.bytes() == golden(SOURCE, case.stem, ".bin").read_bytes()
