"""Contracts for typed string values used by daemon protocol models."""

from __future__ import annotations

import inspect
from typing import TYPE_CHECKING

from nix_daemon_protocol import (
    ContentAddress,
    DerivedPath,
    DrvOutput,
    NARHash,
    Signature,
    StorePath,
    Time,
    TimeSpan,
    WireModel,
)
from nix_daemon_protocol.context import ReadContext, WriteContext
from nix_daemon_protocol.io import BytesReader, BytesWriter

if TYPE_CHECKING:
    from collections.abc import Iterator

DERIVED = "/nix/store/00000000000000000000000000000000-example.drv!out"


class ScalarEnvelope(WireModel):
    """A message proving scalar Pydantic and generic-wire integration."""

    path: StorePath
    nar_hash: NARHash
    content_address: ContentAddress
    derived_path: DerivedPath
    signature: Signature
    drv_output: DrvOutput
    time: Time
    span: TimeSpan


async def test_wire_scalars_are_native_strings_on_the_generic_wire() -> None:
    # `model_validate`, and not the constructor: every value here is the wire
    # string, and the string arm of `wire_scalar_schema` is what turns it into
    # the scalar. A constructor call would declare the scalars and test the
    # instance arm instead.
    value = ScalarEnvelope.model_validate(
        {
            "path": "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-output",
            "nar_hash": f"sha256:{'0' * 64}",
            "content_address": f"fixed:sha256:{'0' * 52}",
            "derived_path": DERIVED,
            "signature": "cache:c2lnbmVk",
            "drv_output": "sha256:drv!out",
            "time": 1_700_000_000,
            "span": 30,
        },
    )
    # **`StorePath` is deliberately not a `str`.** Nix's holds the base name
    # and the store directory belongs to the store (#4), so the test asks for
    # the wire string by name rather than by inheritance. A `DerivedPath` is
    # parsed where it is read, so it is no `str` either. Every other scalar
    # here is still a `WireScalar`, and so still a `str`.
    assert not isinstance(value.path, str)
    assert not isinstance(value.derived_path, str)
    assert value.derived_path.to_wire() == DERIVED
    assert value.derived_path.output_names == {"out"}
    assert value.path.to_wire() == "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-output"
    assert value.path.path == str(value.path)
    assert isinstance(value.nar_hash, str)
    assert value.signature.name == "cache"
    assert value.signature.signature == "c2lnbmVk"
    assert value.drv_output.drv_hash == "sha256:drv"
    assert value.drv_output.output_name == "out"
    assert value.time.ts == 1_700_000_000
    assert value.span.seconds == 30

    writer = BytesWriter()
    await value.to_writer(WriteContext(writer=writer, version=0))
    decoded = await ScalarEnvelope.from_reader(ReadContext(reader=BytesReader(writer.bytes()), version=0))
    assert decoded == value
    assert decoded.model_dump() == {
        # A `StorePath` dumps as the base name, which is what
        # `adl_serializer<nix::StorePath>::to_json` of Nix writes.
        "path": value.path.to_json_value(),
        "nar_hash": str(value.nar_hash),
        "content_address": str(value.content_address),
        "derived_path": str(value.derived_path),
        "signature": str(value.signature),
        "drv_output": str(value.drv_output),
        "time": 1_700_000_000,
        "span": 30,
    }


def test_wire_scalar_keyword_constructors_remain_compatible() -> None:
    assert StorePath(path="/nix/store/example").path == "/nix/store/example"
    assert NARHash(hash="sha256:example").hash == "example", "the wire carries the digest alone"
    assert ContentAddress(value="text:sha256:example").value == "text:sha256:example"
    assert Signature(name="cache", signature="signed") == "cache:signed"
    assert DrvOutput(drv_hash="sha256:drv", output_name="out") == "sha256:drv!out"
    assert Time(ts=1).datetime.timestamp() == 1
    assert TimeSpan(seconds=30).timedelta.total_seconds() == 30


# Every scalar, with a value that each helper of that scalar can read. The
# store path ends in `.drv` so that `is_derivation` takes its True branch.
_SAMPLES: dict[type, str | int] = {
    StorePath: "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-output.drv",
    NARHash: f"sha256:{'0' * 64}",
    ContentAddress: f"fixed:sha256:{'0' * 52}",
    DerivedPath: DERIVED,
    Signature: "cache:c2lnbmVk",
    DrvOutput: "sha256:drv!out",
    Time: 1_700_000_000,
    TimeSpan: 30,
}


def _helpers_that_take_no_argument(cls: type) -> Iterator[tuple[str, bool]]:
    """Each property and each plain method of `cls` that a bare value can read.

    The second item of the pair says whether the caller must call the result.
    """
    for name, attribute in vars(cls).items():
        if name.startswith("_"):
            continue
        if isinstance(attribute, property):
            yield name, False
        elif isinstance(attribute, classmethod | staticmethod):
            continue
        elif callable(attribute) and list(inspect.signature(attribute).parameters) == ["self"]:
            yield name, True


def test_no_helper_of_a_wire_scalar_calls_itself() -> None:
    """A helper that delegates through a `str`-typed accessor must reach `str`.

    `StorePath.path` returned `self`, which is legal because a `WireScalar`
    **is** a `str`. `StorePath.endswith` then read `self.path.endswith(...)`
    and dispatched back to itself, so every call recursed 962 times and raised
    RecursionError.

    Three tests of the daemon over HTTP found it, and no test of the protocol
    did: the accessor alone is harmless, and the defect needs a helper that
    shadows a method of `str`. This gate calls each helper of each scalar, so
    the next shadowing helper reports here.
    """
    failures: list[str] = []
    for cls, sample in _SAMPLES.items():
        value = cls(sample)
        for name, must_call in _helpers_that_take_no_argument(cls):
            try:
                helper = getattr(value, name)
                if must_call:
                    helper()
            except RecursionError:
                failures.append(f"{cls.__name__}.{name}")
    assert not failures, (
        f"these helpers call themselves: {failures}. "
        "The accessor they delegate through returns `self` and not `str(self)`, "
        "so the call dispatches back to this class. See StorePath.path."
    )


def test_a_nar_hash_carries_the_digest_and_not_the_name_of_the_algorithm() -> None:
    """`worker-protocol.cc:356` of Nix writes `Base16` with no prefix.

    `LocalStore` of Nix writes `sha256:<digest>` into the `narHash` column of
    its database, at `local-store.cc:677`, so a fast path that reads that
    column and answers a client would send a string that `nix-daemon` never
    sends. `Hash::parseAny` of the client reads both forms, so nothing failed
    and the two answers still differed. `tests/parity` of pynixd saw it.
    """
    digest = "c6f868b00a75e555f44b2554f3fb57c69836460fc0f02e515455723b1f46e105"

    assert NARHash(f"sha256:{digest}") == digest
    assert NARHash(digest) == digest, "a bare digest is already the wire form"
    assert NARHash(f"sha512:{digest}") == digest
    assert NARHash("") == ""


def test_a_nar_hash_keeps_a_colon_that_names_no_algorithm() -> None:
    """The rule takes off a prefix that it knows, and nothing else."""
    assert NARHash("nothing:here") == "nothing:here"
