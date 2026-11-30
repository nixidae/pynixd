"""pynixd's worker-protocol codec against Nix's golden files, `src/libstore-tests/worker-protocol.cc`.

Each case of that file names a golden `.bin` and, beside it, the same values as Nix's JSON. The
expected values come from the JSON, so a read and a write that share a mistake still fail: a byte
round trip alone would pass them. nixidae/nixidae#1693.
"""

from __future__ import annotations

import socket
from typing import TYPE_CHECKING

import anyio
import pytest

from nix_daemon_protocol.build_result import BuildMode, BuildResult
from nix_daemon_protocol.derived_path import DerivedPath as WireDerivedPath
from nix_daemon_protocol.keyed_build_result import KeyedBuildResult
from nix_daemon_protocol.keyed_drv_output import KeyedDrvOutput
from nix_daemon_protocol.protocol import OptTrusted
from nix_daemon_protocol.unkeyed_realisation import UnkeyedRealisation
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from pynixd import handshake, wire
from pynixd.derived_path import parse_derived_path_legacy
from pynixd.unix_socket import link_socket
from pynixd.wire import UnixNixReader, UnixNixWriter, proto
from tests._conftest.nix_golden import Case, cases, golden
from tests._conftest.nix_golden_shapes import (
    COMMON_SHAPES,
    Shape,
    build_result,
    derived_path,
    expected,
    keyed_drv_output,
    path_info,
    read,
    trusted,
    unkeyed_realisation,
    write,
)

if TYPE_CHECKING:
    from collections.abc import Callable

SOURCE = "libstore-tests/worker-protocol.cc"

SHAPES: dict[str, Shape] = {
    **COMMON_SHAPES,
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


@pytest.mark.parametrize("case", ported(writes=False), ids=lambda c: c.name)
async def test_pynixd_reads_what_nix_wrote(case: Case) -> None:
    assert case.stem is not None
    shape = SHAPES[case.stem]
    values = expected(SOURCE, case.stem, shape)
    data = golden(SOURCE, case.stem, ".bin").read_bytes()
    got, left = await read(data, shape, len(values), case.version, case.features)
    assert [shape.comparable(v) for v in got] == [shape.comparable(v) for v in values]
    assert left == b""


@pytest.mark.parametrize("case", ported(writes=True), ids=lambda c: c.name)
async def test_pynixd_writes_what_nix_wrote(case: Case) -> None:
    assert case.stem is not None
    shape = SHAPES[case.stem]
    values = expected(SOURCE, case.stem, shape)
    ours = await write(values, shape, case.version, case.features)
    nix_bytes = golden(SOURCE, case.stem, ".bin").read_bytes()
    if not shape.other_bytes:
        assert ours == nix_bytes
        return
    assert ours != nix_bytes, f"the deviation is gone: drop `other_bytes` ({shape.other_bytes})"
    got, left = await read(ours, shape, len(values), case.version, case.features)
    assert [shape.comparable(v) for v in got] == [shape.comparable(v) for v in values]
    assert left == b""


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
