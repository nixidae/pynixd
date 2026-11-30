"""pynixd's worker-protocol codec against Nix's golden files, `src/libstore-tests/worker-protocol.cc`.

Each case of that file names a golden `.bin` and, beside it, the same values as Nix's JSON. The
expected values come from the JSON, so a read and a write that share a mistake still fail: a byte
round trip alone would pass them. nixidae/nixidae#1693.
"""

from __future__ import annotations

import base64
import json
import re
import socket
from collections.abc import Iterator
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import anyio
import pytest

from nix_daemon_protocol.build_resources import BuildResources
from nix_daemon_protocol.build_result import DUMMY_DRV_HASH, BuildMode, BuildResult, BuildResultStatus
from nix_daemon_protocol.content_address import ContentAddress as WireContentAddress
from nix_daemon_protocol.context import ReadContext, WriteContext
from nix_daemon_protocol.derived_path import DerivedPath as WireDerivedPath
from nix_daemon_protocol.drv_output import DrvOutput
from nix_daemon_protocol.io import BytesReader, BytesWriter
from nix_daemon_protocol.keyed_build_result import KeyedBuildResult
from nix_daemon_protocol.keyed_drv_output import KeyedDrvOutput
from nix_daemon_protocol.nar_hash import NARHash
from nix_daemon_protocol.opt_microseconds import OptMicroseconds
from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
from nix_daemon_protocol.protocol import OptTrusted
from nix_daemon_protocol.realisation import Realisation
from nix_daemon_protocol.signature import Signature
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.unkeyed_realisation import UnkeyedRealisation
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from nix_daemon_protocol.wire_message import _find_reader, _find_writer
from nix_daemon_protocol.wire_time import Time
from pynixd import handshake, wire
from pynixd.derived_path import DerivedPath, OutputsAll, OutputsNames, parse_derived_path_legacy
from pynixd.unix_socket import link_socket
from pynixd.wire import UnixNixReader, UnixNixWriter, proto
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


def derived_path(value: str | dict[str, Any]) -> WireDerivedPath:  # Nix's JSON: a path, or a derivation and outputs
    """`DerivedPath` from Nix's JSON (`derived-path.cc`), rendered by `pynixd.derived_path`."""
    if isinstance(value, str):
        model = DerivedPath._from_components(StorePath(value), (), None)
    else:
        outputs = value["outputs"]
        spec = OutputsAll() if outputs == ["*"] else OutputsNames(frozenset(outputs))
        model = DerivedPath._from_components(StorePath(value["drvPath"]), (), spec)
    return WireDerivedPath(str(model))


def keyed_drv_output(value: dict[str, str]) -> KeyedDrvOutput:
    return KeyedDrvOutput(drv_path=StorePath(value["drvPath"]), output_name=value["outputName"])


def signature(value: dict[str, str]) -> Signature:
    return Signature(f"{value['keyName']}:{value['sig']}")


def unkeyed_realisation(value: dict[str, Any]) -> UnkeyedRealisation:  # one realisation of Nix's JSON
    return UnkeyedRealisation.model_construct(
        out_path=StorePath(value["outPath"]), signatures=nix_set(map(signature, value["signatures"]))
    )


def microseconds(value: int | None) -> OptMicroseconds:
    return OptMicroseconds() if value is None else OptMicroseconds(tag=1, value=value)


def realisation(name: str, value: dict[str, Any]) -> Realisation:  # one realisation of Nix's JSON
    """A `Realisation` of the old shape. A JSON without an `id` is the compat shape, which names `Hash::dummy`."""
    return Realisation.model_construct(
        id=DrvOutput(value.get("id", f"{DUMMY_DRV_HASH}!{name}")),
        out_path=StorePath(value["outPath"]),
        signatures=value["signatures"],
        dependent_realisations=value.get("dependentRealisations", {}),
    )


def build_result(value: dict[str, Any], *, by_name: bool) -> BuildResult:  # one build result of Nix's JSON
    """`BuildResult` from Nix's JSON (`build-result.cc`). *by_name*: `realisation-with-path-not-hash`."""
    status = BuildResultStatus[re.sub(r"(?<!^)(?=[A-Z])", "_", value["status"]).upper()]
    outputs = dict(sorted(value.get("builtOutputs", {}).items()))
    old_shape = {str(r.id): r for r in (realisation(name, v) for name, v in outputs.items())}
    return BuildResult.model_construct(
        status=status,
        error_msg=value.get("errorMsg", ""),
        times_built=value["timesBuilt"],
        is_non_deterministic=int(value.get("isNonDeterministic", False)),
        start_time=value["startTime"],
        stop_time=value["stopTime"],
        cpu_user=microseconds(value.get("cpuUser")),
        cpu_system=microseconds(value.get("cpuSystem")),
        built_outputs=None if by_name else dict(sorted(old_shape.items())),
        built_outputs_by_name=({name: unkeyed_realisation(v) for name, v in outputs.items()} if by_name else None),
        resources=BuildResources(),
    )


@dataclass(frozen=True, slots=True)
class Shape:
    """How pynixd reads one golden file: the annotation of each value, and Nix's JSON as the values in wire order.

    The last annotation stands for every value after it.
    """

    annotations: tuple[Any, ...]  # wire annotations: a class or a generic alias such as `set[StorePath]`
    expected: Callable[[Any], list[Any]]
    comparable: Callable[[Any], object] = lambda value: value
    other_bytes: str = ""
    """The marker that lets pynixd write other bytes than Nix: the write is then read back instead."""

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
    **{
        stem: Shape((BuildResult,), lambda values: [build_result(v, by_name=False) for v in values])
        for stem in ("build-result-1.29", "build-result-1.37")
    },
    "build-result-1.29-compat": Shape(
        (BuildResult,),
        lambda values: [build_result(v, by_name=False) for v in values],
        other_bytes="NIX-DEVIATION at `Realisation.to_writer`: the realisation JSON",
    ),
    "derived-path-1.30": Shape(
        (WireDerivedPath,), lambda values: [*map(derived_path, values)], parse_derived_path_legacy
    ),
    "keyed-build-result-1.29": Shape(
        (KeyedBuildResult,),
        lambda values: [
            KeyedBuildResult.model_construct(path=derived_path(v["path"]), result=build_result(v, by_name=False))
            for v in values
        ],
    ),
    "drv-output-realisation-with-path-not-hash": Shape(
        (KeyedDrvOutput,), lambda values: [*map(keyed_drv_output, values)]
    ),
    "unkeyed-realisation-realisation-with-path-not-hash": Shape(
        (UnkeyedRealisation,), lambda value: [unkeyed_realisation(value)]
    ),
    # `RegisterDrvOutputRequest` carries Nix's one `Realisation` as two fields, in the wire's order.
    "realisation-realisation-with-path-not-hash": Shape(
        (KeyedDrvOutput, UnkeyedRealisation),
        lambda value: [keyed_drv_output(value["key"]), unkeyed_realisation(value["value"])],
    ),
    "build-result-realisation-with-path-not-hash": Shape(
        (BuildResult,), lambda values: [build_result(v, by_name=True) for v in values]
    ),
}


BELOW_FLOOR = "below pynixd's floor, 1.35 (`MINIMUM_PROTOCOL`): no supported peer sends this shape"
NO_PARTIAL_ORDER = (
    "pynixd has no ordered pair of a version and features: `pynixd/handshake.py` takes the `min` of the numbers "
    "and the features apart, and `handshake_features` tests the result"
)

NOT_PORTED: dict[str, str] = {
    "partialOrderingSameFeatures": NO_PARTIAL_ORDER,
    "partialOrderingSubsetFeatures": NO_PARTIAL_ORDER,
    "partialOrderingUnordered": NO_PARTIAL_ORDER,
    "partialOrderingHigherNumberFewerFeatures": NO_PARTIAL_ORDER,
    "partialOrderingEmptyFeatures": NO_PARTIAL_ORDER,
    # `StorePathWithOutputs` (`worker-protocol.cc:223`): a bare `.drv` means every output.
    "derivedPath_1_29": BELOW_FLOOR,
    "buildResult_1_27": BELOW_FLOOR,
    "buildResult_1_28": BELOW_FLOOR,
    "unkeyedValidPathInfo_1_15": BELOW_FLOOR,
    "validPathInfo_1_15": BELOW_FLOOR,
    "clientHandshakeInfo_1_30": BELOW_FLOOR,
    "clientHandshakeInfo_1_33": BELOW_FLOOR,
    "clientHandshakeInfo_1_35": (
        "pynixd has no `ClientHandshakeInfo`: `DaemonProxy.handshake` writes a string and an `OptTrusted`, and "
        "the cases `string` and `optionalTrustedFlag` test both codecs"
    ),
}
"""Each case of the file with no port here, and why."""

HAND_PORTED: set[str] = set()
"""The cases a test below ports by hand: a `TEST_F` has no golden pair for `SHAPES`."""


def ports[F](name: str) -> Callable[[F], F]:
    def mark(test: F) -> F:
        HAND_PORTED.add(name)
        return test

    return mark


def test_every_case_is_ported_or_has_a_reason() -> None:
    names = {c.name for c in cases(SOURCE)}
    ported_names = {c.name for c in cases(SOURCE) if c.stem in SHAPES} | HAND_PORTED
    assert sorted(names - ported_names - NOT_PORTED.keys()) == []
    assert sorted(NOT_PORTED.keys() - names) == [], "an entry names no case of the pinned Nix"
    assert sorted(HAND_PORTED - names) == [], "a hand port names no case of the pinned Nix"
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
    values = expected(case)
    for index, value in enumerate(values):
        await _find_writer(shape.annotation(index), case.version, case.features)(value, context)
    nix_bytes = golden(SOURCE, case.stem, ".bin").read_bytes()
    if not shape.other_bytes:
        assert writer.bytes() == nix_bytes
        return
    assert writer.bytes() != nix_bytes, f"the deviation is gone: drop `other_bytes` ({shape.other_bytes})"
    reader = BytesReader(writer.bytes())
    read_context = ReadContext(reader=reader, version=case.version, features=case.features)
    got = [
        await _find_reader(shape.annotation(index), case.version, case.features)(read_context)
        for index in range(len(values))
    ]
    assert [shape.comparable(v) for v in got] == [shape.comparable(v) for v in values]
    assert reader.remaining() == b""


DEFAULT_VERSION = proto(1, 10)
"""`defaultVersion` of `WorkerProtoTest` (`worker-protocol.cc:99`), at which Nix wrote the handshake log."""

SERIALISATION_ERROR = "too large for type 'unsigned int'"


def to_client_log() -> bytes:
    return golden(SOURCE, "handshake-to-client", ".bin").read_bytes()


@ports("ordering")
def test_version_numbers_order_as_nix_orders_them() -> None:
    assert proto(1, 10) < proto(1, 20)
    assert proto(1, 30) > proto(1, 20)
    assert proto(1, 10) == proto(1, 10)
    assert proto(0, 255) < proto(1, 0)


@ports("handshake_log")
async def test_pynixd_greets_a_client_as_nix_does() -> None:
    hello = wire.BytesWriter()
    hello.write_uint64(wire.WORKER_MAGIC_1)
    hello.write_uint64(DEFAULT_VERSION)
    writer = wire.BytesWriter()
    negotiated = await handshake.server_handshake(
        wire.BytesReader(hello.get_bytes()), writer, DEFAULT_VERSION, frozenset()
    )
    assert negotiated == (DEFAULT_VERSION, frozenset())
    assert writer.get_bytes() == to_client_log()


@ports("handshake_features")
async def test_both_halves_agree_on_the_version_and_the_features() -> None:
    client_features = frozenset({"bar", "aap", "mies", "xyzzy"})
    daemon_features = frozenset({"foo", "bar", "xyzzy"})
    results: dict[str, tuple[int, frozenset[str]]] = {}
    client_end, daemon_end = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    client, daemon = await link_socket(client_end), await link_socket(daemon_end)
    try:

        async def run_client() -> None:
            results["client"] = await handshake.client_handshake(
                UnixNixReader(client), UnixNixWriter(client), proto(1, 123), client_features
            )

        async def run_daemon() -> None:
            results["daemon"] = await handshake.server_handshake(
                UnixNixReader(daemon), UnixNixWriter(daemon), proto(1, 200), daemon_features
            )

        async with anyio.create_task_group() as tg:
            tg.start_soon(run_client)
            tg.start_soon(run_daemon)
    finally:
        await client.stream.aclose()
        await daemon.stream.aclose()

    client_version, daemon_named = results["client"]
    daemon_version, client_named = results["daemon"]
    agreed = (proto(1, 123), frozenset({"bar", "xyzzy"}))
    assert (client_version, wire.negotiate_features(daemon_named, client_features)) == agreed
    assert (daemon_version, wire.negotiate_features(client_named, daemon_features)) == agreed


@ports("handshake_client_replay")
async def test_pynixd_reads_the_greeting_of_nix() -> None:
    negotiated = await handshake.client_handshake(
        wire.BytesReader(to_client_log()), wire.BytesWriter(), DEFAULT_VERSION, frozenset()
    )
    assert negotiated == (DEFAULT_VERSION, frozenset())


@ports("handshake_client_truncated_replay_throws")
@pytest.mark.parametrize("length", range(len(to_client_log())))
async def test_a_truncated_greeting_ends_the_stream(length: int) -> None:
    """Nix throws `EndOfFile` below 8 bytes and some `Error` above; pynixd says `EOFError` at every length."""
    with pytest.raises(EOFError):
        await handshake.client_handshake(
            wire.BytesReader(to_client_log()[:length]), wire.BytesWriter(), DEFAULT_VERSION, frozenset()
        )


@ports("handshake_client_corrupted_throws")
@pytest.mark.parametrize("index", range(len(to_client_log())))
async def test_a_corrupted_greeting_fails_as_in_nix(index: int) -> None:
    """Nix reads each word as an `unsigned int` and keeps 16 bits of the version (`worker-protocol.hh:90`)."""
    corrupt = bytearray(to_client_log())
    corrupt[index] = (corrupt[index] * 4 + 1) & 0xFF

    async def greet() -> tuple[int, frozenset[str]]:
        return await handshake.client_handshake(
            wire.BytesReader(bytes(corrupt)), wire.BytesWriter(), DEFAULT_VERSION, frozenset()
        )

    if index < 4 or index == 9:  # the magic, or major version 5
        with pytest.raises(ValueError, match=r"protocol mismatch|version not supported"):
            await greet()
    elif index < 8 or index >= 12:  # `SerialisationError` in Nix
        with pytest.raises(ValueError, match=SERIALISATION_ERROR):
            await greet()
    else:
        assert await greet() == (DEFAULT_VERSION, frozenset())
