"""A build-trace entry, read as Nix reads it: a binary cache's file, and Nix 2.34's realisation on the daemon protocol.

``BinaryCacheStore::queryRealisationUncached`` (``binary-cache-store.cc:687`` of 2.35) reads the file with
``nlohmann::json::parse`` and converts the value to an ``UnkeyedRealisation`` (``realisation.cc``): an object with an
``outPath`` base name and optional ``signatures``. The cache is not trusted, so every field is checked where Nix
checks it, and refused in Nix's words.
"""

from __future__ import annotations

import base64
import json
from dataclasses import dataclass
from typing import Any

from nix_daemon_protocol.signature import check_key_name
from nix_daemon_protocol.store_path import check_base

from .content_address import parse_any_prefixed
from .hintfmt import magenta
from .signing import parse_signature
from .store_path import StorePath
from .utils import decode_base64


class JSONError(ValueError):
    """What ``nlohmann::json`` throws, not a ``nix::Error``: text that is no JSON, or a value of the wrong JSON type
    where nlohmann converts it."""


@dataclass(frozen=True, slots=True)
class BuildTraceValue:
    """``UnkeyedRealisation``: the output path a build gave, and who signed that claim."""

    out_path: StorePath
    signatures: frozenset[str]
    """Each as ``Signature::to_string`` prints it: ``<key name>:<base64>``."""


@dataclass(frozen=True, slots=True)
class DrvOutputKey:
    """2.34's ``DrvOutput``: a derivation's hash modulo and one of its outputs. 2.35 names the derivation by its
    store path instead."""

    algo: str
    digest: bytes
    output_name: str

    def to_string(self) -> str:
        """``DrvOutput::to_string``: the hash in base16 with its algorithm, as the store's database keys it."""
        return f"{self.algo}:{self.digest.hex()}!{self.output_name}"


@dataclass(frozen=True, slots=True)
class BuildTraceEntry:
    """2.34's ``Realisation``: a key and what that output turned out to be."""

    key: DrvOutputKey
    value: BuildTraceValue


def _type_name(value: object) -> str:
    """``nlohmann::json::type_name``."""
    match value:
        case None:
            return "null"
        case bool():
            return "boolean"
        case int() | float():
            return "number"
        case str():
            return "string"
        case list():
            return "array"
        case _:
            return "object"


def _dump(value: object) -> str:
    """``nlohmann::json::dump()``: compact, keys in ``std::map`` order, UTF-8 as it is."""
    return json.dumps(value, separators=(",", ":"), sort_keys=True, ensure_ascii=False)


def _wrong_type(value: object, expected: str) -> ValueError:
    """The refusal of ``ensureType`` (``json-utils.cc:35``)."""
    return ValueError(
        f"Expected JSON value to be of type '{magenta(expected)}' but it is of type "
        f"'{magenta(_type_name(value))}': {magenta(_dump(value))}"
    )


def _get_object(value: object) -> dict[str, Any]:  # JSON: any value under any key
    if not isinstance(value, dict):
        raise _wrong_type(value, "object")
    return value


def _get_string(value: object) -> str:
    if not isinstance(value, str):
        raise _wrong_type(value, "string")
    return value


def _value_at(obj: dict[str, Any], key: str) -> object:
    """``valueAt`` (``json-utils.cc:8``)."""
    if key not in obj:
        raise ValueError(f"Expected JSON object to contain key '{magenta(key)}' but it doesn't: {magenta(_dump(obj))}")
    return obj[key]


def _signature(value: object) -> str:
    """``adl_serializer<NamedSignatures>::from_json`` of Nix master (``named-key.cc:283``): ``Signature::parse`` of a
    string, or an object of ``keyName`` and a Base64 ``sig``. The NIX-DEFECT of :func:`check_key_name` is here too."""
    if isinstance(value, str):
        return parse_signature(value)
    obj = _get_object(value)
    name = _get_string(_value_at(obj, "keyName"))
    check_key_name(name)
    raw = decode_base64(_get_string(_value_at(obj, "sig")))
    return f"{name}:{base64.b64encode(raw).decode()}"


def _signature_string(value: object) -> str:
    """2.34's signature: ``Signature::parse`` of a string, and nothing else."""
    return parse_signature(_get_string(value))


def _refuse_constant(token: str) -> object:
    raise JSONError(f"[json.exception.parse_error.101] parse error: syntax error - invalid literal '{token}'")


def _strings(value: object) -> list[str]:
    match value:
        case str():
            return [value]
        case list():
            return [s for item in value for s in _strings(item)]
        case dict():
            return [s for key, item in value.items() for s in (key, *_strings(item))]
        case _:
            return []


def _integer(token: str) -> int | float:
    """nlohmann keeps an integer in 64 bits, signed or unsigned, and reads a larger one as a double."""
    value = int(token)
    return value if -(2**63) <= value < 2**64 else float(token)


def _parse(text: str) -> object:
    """``nlohmann::json::parse``, as far as Python's parser differs from it: no ``NaN`` or ``Infinity``, an integer past 64
    bits is a double, and no string is no UTF-8 (a lone surrogate escape, or a byte the caller kept as a surrogate).

    NIX-DEFECT (#23): nlohmann's lexer ends the input at a NUL byte (``detail/input/lexer.hpp:1595``), so Nix ignores
    whatever follows a NUL outside a string. It could refuse the NUL. pynixd copies it, so a text one reader accepts
    the other accepts too. A NUL inside a string leaves the string open, and both refuse. Lillecarl/nix#443.
    """
    text = text.partition("\0")[0]
    try:
        value = json.loads(text, parse_constant=_refuse_constant, parse_int=_integer)
    except json.JSONDecodeError as error:
        raise JSONError(f"[json.exception.parse_error.101] parse error: {error}") from error
    for string in _strings(value):
        try:
            string.encode()
        except UnicodeEncodeError as error:
            raise JSONError(f"[json.exception.parse_error.101] parse error: invalid string: {error}") from error
    return value


def parse_build_trace_value(text: str) -> BuildTraceValue:
    """``UnkeyedRealisation`` from the JSON of *text*. :exc:`JSONError` for what nlohmann refuses, :exc:`ValueError` in Nix's
    words for a field Nix refuses."""
    return _value(_get_object(_parse(text)), signature_objects=True)


def parse_drv_output(text: str) -> DrvOutputKey:
    """``DrvOutput::parse`` (``realisation.cc:11`` of 2.34): the hash before the first ``!``, and the rest as the output
    name, unchecked."""
    hash_text, bang, output_name = text.partition("!")
    if not bang:
        raise ValueError(f"Invalid derivation output id {magenta(text)}")
    algo, digest = parse_any_prefixed(hash_text)
    return DrvOutputKey(algo=algo, digest=digest, output_name=output_name)


def parse_build_trace_entry(text: str) -> BuildTraceEntry:
    """2.34's ``Realisation`` from the JSON of *text*, as ``CommonProto::Serialise<Realisation>::read``
    (``common-protocol.cc:56`` of 2.34) reads the one string of the daemon protocol. The value first, then the key
    (``realisation.cc:111``). Raises as :func:`parse_build_trace_value` does."""
    obj = _get_object(_parse(text))
    value = _value(obj, signature_objects=False)
    return BuildTraceEntry(key=parse_drv_output(_get_string(_value_at(obj, "id"))), value=value)


def _value(obj: dict[str, Any], *, signature_objects: bool) -> BuildTraceValue:
    """``adl_serializer<UnkeyedRealisation>::from_json`` of an object.

    *signature_objects*: 2.35 reads a signature as a string or an object (:func:`_signature`); 2.34's ``Realisation`` reads a
    string alone (``realisation.cc:111`` of 2.34), so an object refuses before the key is read (#1771).
    """
    base = _get_string(_value_at(obj, "outPath"))
    check_base(base)
    signatures: frozenset[str] = frozenset()
    if "signatures" in obj:
        listed = obj["signatures"]
        if not isinstance(listed, list):
            raise JSONError(f"[json.exception.type_error.302] type must be array, but is {_type_name(listed)}")
        read = _signature if signature_objects else _signature_string
        signatures = frozenset(read(item) for item in listed)
    return BuildTraceValue(out_path=StorePath(base), signatures=signatures)
