"""Nix's golden JSON as pynixd values, and pynixd's reading and writing of the golden `.bin` (nixidae/nixidae#1693).

Each protocol test file of `tests/unit` maps the stems of one Nix file to a `Shape`.
"""

from __future__ import annotations

import base64
import json
import re
from collections.abc import Iterator
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from nix_daemon_protocol.build_resources import BuildResources
from nix_daemon_protocol.build_result import DUMMY_DRV_HASH, BuildResult, BuildResultStatus
from nix_daemon_protocol.content_address import ContentAddress as WireContentAddress
from nix_daemon_protocol.context import ReadContext, WriteContext
from nix_daemon_protocol.derived_path import DerivedPath as WireDerivedPath
from nix_daemon_protocol.drv_output import DrvOutput
from nix_daemon_protocol.io import BytesReader, BytesWriter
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
from pynixd.derived_path import DerivedPath, OutputsAll, OutputsNames
from pynixd_store.content_address import ContentAddress, Method
from tests._conftest.nix_golden import golden

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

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


def expected(source: str, stem: str, shape: Shape) -> list[Any]:  # values of any wire type
    return shape.expected(json.loads(golden(source, stem, ".json").read_text(encoding="utf-8")))


async def read(
    data: bytes, shape: Shape, count: int, version: int, features: frozenset[str]
) -> tuple[list[Any], bytes]:
    """*count* values read from *data* in *shape*, and the bytes left over."""
    reader = BytesReader(data)
    context = ReadContext(reader=reader, version=version, features=features)
    got = [await _find_reader(shape.annotation(index), version, features)(context) for index in range(count)]
    return got, reader.remaining()


async def write(values: list[Any], shape: Shape, version: int, features: frozenset[str]) -> bytes:
    writer = BytesWriter()
    context = WriteContext(writer=writer, version=version, features=features)
    for index, value in enumerate(values):
        await _find_writer(shape.annotation(index), version, features)(value, context)
    return writer.bytes()


COMMON_SHAPES: dict[str, Shape] = {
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
}
"""The stems of `common-protocol.cc`. `worker-protocol.cc` has the same files, byte for byte."""
