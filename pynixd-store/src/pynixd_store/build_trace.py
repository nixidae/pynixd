"""A binary cache's build-trace file, read as Nix reads it.

`BinaryCacheStore::queryRealisationUncached` (`binary-cache-store.cc:687` of 2.35) reads the file with
`nlohmann::json::parse` and converts the value to an `UnkeyedRealisation` (`realisation.cc`): an object with an
`outPath` base name and optional `signatures`. The cache is not trusted, so every field is checked where Nix
checks it, and refused in Nix's words.
"""

from __future__ import annotations

import base64
import json
from dataclasses import dataclass
from typing import Any

from nix_daemon_protocol.store_path import check_base

from .hintfmt import magenta
from .signing import parse_signature
from .store_path import StorePath
from .utils import decode_base64


class JSONError(ValueError):
    """What `nlohmann::json` throws, not a `nix::Error`: text that is no JSON, or a value of the wrong JSON type
    where nlohmann converts it."""


@dataclass(frozen=True, slots=True)
class BuildTraceValue:
    """`UnkeyedRealisation`: the output path a build gave, and who signed that claim."""

    out_path: StorePath
    signatures: frozenset[str]
    """Each as `Signature::to_string` prints it: `<key name>:<base64>`."""


def _type_name(value: object) -> str:
    """`nlohmann::json::type_name`."""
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
    """`nlohmann::json::dump()`: compact, keys in `std::map` order, UTF-8 as it is."""
    return json.dumps(value, separators=(",", ":"), sort_keys=True, ensure_ascii=False)


def _wrong_type(value: object, expected: str) -> ValueError:
    """The refusal of `ensureType` (`json-utils.cc:35`)."""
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
    """`valueAt` (`json-utils.cc:8`)."""
    if key not in obj:
        raise ValueError(f"Expected JSON object to contain key '{magenta(key)}' but it doesn't: {magenta(_dump(obj))}")
    return obj[key]


def _signature(value: object) -> str:
    """`adl_serializer<Signature>::from_json` (`local-keys.cc:187` of 2.35): `Signature::parse` of a string, or an
    object of `keyName` and a Base64 `sig`."""
    if isinstance(value, str):
        return parse_signature(value)
    obj = _get_object(value)
    name = _get_string(_value_at(obj, "keyName"))
    raw = decode_base64(_get_string(_value_at(obj, "sig")))
    return f"{name}:{base64.b64encode(raw).decode()}"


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
    """`nlohmann::json::parse`, as far as Python's parser differs from it: no `NaN` or `Infinity`, an integer past 64
    bits is a double, and no string is no UTF-8 (a lone surrogate escape, or a byte the caller kept as a surrogate)."""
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
    """`UnkeyedRealisation` from the JSON of *text*. `JSONError` for what nlohmann refuses, `ValueError` in Nix's
    words for a field Nix refuses."""
    obj = _get_object(_parse(text))
    base = _get_string(_value_at(obj, "outPath"))
    check_base(base)
    signatures: frozenset[str] = frozenset()
    if "signatures" in obj:
        listed = obj["signatures"]
        if not isinstance(listed, list):
            raise JSONError(f"[json.exception.type_error.302] type must be array, but is {_type_name(listed)}")
        signatures = frozenset(_signature(item) for item in listed)
    return BuildTraceValue(out_path=StorePath(base), signatures=signatures)
