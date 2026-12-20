"""BasicDerivation — wire mirror of a Nix derivation."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any, Self

import msgspec

from .derivation_output import DerivationOutput, check_output
from .hintfmt import magenta
from .store_path import StorePath
from .wire_message import WireField, WireModel

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from .context import ReadContext

STRUCTURED_ATTRS = "__json"
REQUIRED_SYSTEM_FEATURES = "requiredSystemFeatures"


def structured_attrs(env: Mapping[str, str]) -> dict[str, Any] | None:
    """The attributes of a ``__structuredAttrs`` derivation, or ``None`` for any other.

    Such a derivation keeps every attribute in ``__json``, ``preferLocalBuild``
    and ``requiredSystemFeatures`` included, and its environment names nothing
    else. ``getBoolAttr`` and ``getStringSetAttr`` at ``derivation-options.cc:36``
    then read the JSON alone. nixidae/nixidae#1003.
    """
    raw = env.get(STRUCTURED_ATTRS)
    if raw is None:
        return None
    try:
        parsed = json.loads(raw)
    except ValueError:
        return None
    return parsed if isinstance(parsed, dict) else None


def _flag(env: Mapping[str, str], attrs: dict[str, Any] | None, name: str) -> bool:
    if attrs is None:
        return env.get(name) == "1"
    return attrs.get(name) is True


def bool_attr(env: Mapping[str, str], name: str, *, default: bool) -> bool:
    """A Boolean attribute, as ``getBoolAttr`` at ``derivation-options.cc:36`` reads it."""
    attrs = structured_attrs(env)
    if attrs is None:
        value = env.get(name)
        return default if value is None else value == "1"
    value = attrs.get(name)
    return default if value is None else value is True


def required_features_of(env: Mapping[str, str]) -> set[str]:
    """``requiredSystemFeatures``: words in the environment, a list of strings in ``__json``."""
    attrs = structured_attrs(env)
    if attrs is None:
        return set(env.get(REQUIRED_SYSTEM_FEATURES, "").split())
    # Nix refuses a value that is not a list of strings. The build then fails
    # on the builder, with Nix's message, and not in the scheduler.
    raw = attrs.get(REQUIRED_SYSTEM_FEATURES)
    if not isinstance(raw, list):
        return set()
    return {word for word in raw if isinstance(word, str)}


_JSON_TYPES = {b"{": "object", b"[": "array", b'"': "string", b"t": "boolean", b"f": "boolean", b"n": "null"}
"""``nlohmann::json::type_name`` by a value's first byte. Any other first byte starts a number."""


def _structured_attrs_error(reason: str) -> ValueError:
    """``StructuredAttrs::parse``'s ``Error``: both arguments are coloured, the parser's reason too."""
    return ValueError(f"cannot process {magenta(STRUCTURED_ATTRS)} attribute: {magenta(reason)}")


def check_structured_attrs(env: dict[str, str]) -> None:
    """``StructuredAttrs::parse`` (``parsed-derivations.cc:12``): ``__json``, when present, is a JSON object.

    ``StructuredAttrs::structuredAttrs`` is an ``object_t`` on every lane, so nlohmann refuses any other value.
    Validated into :class:`msgspec.Raw`, which builds no object: :func:`json.loads` of a 23.8 MB ``__json`` held the GIL long
    enough to stall the event loop 0.31 s, against 0.015 s for the rest of the parse. msgspec, like nlohmann,
    refuses ``NaN`` and a lone surrogate escape; it takes invalid UTF-8, which the strict encode refuses. The reason
    for a value that is no JSON is msgspec's, not nlohmann's.
    """
    encoded = env.get(STRUCTURED_ATTRS)
    if encoded is None:
        return
    try:
        raw = msgspec.json.decode(encoded.encode(), type=msgspec.Raw)
    except UnicodeEncodeError:
        raise _structured_attrs_error("invalid UTF-8") from None
    except msgspec.DecodeError as error:
        raise _structured_attrs_error(str(error)) from None
    kind = _JSON_TYPES.get(bytes(raw).lstrip(b" \t\n\r")[:1], "number")
    if kind != "object":
        raise _structured_attrs_error(f"[json.exception.type_error.302] type must be object, but is {kind}")


class BasicDerivation(WireModel):
    """Wire mirror of BasicDerivation."""

    outputs: dict[str, DerivationOutput] = WireField(default_factory=dict)
    input_srcs: set[StorePath] = WireField(default_factory=set)
    platform: str
    builder: str
    args: list[str] = WireField(default_factory=list)
    env: dict[str, str] = WireField(default_factory=dict)
    is_dynamic: bool = WireField(default=False, serialize=False, deserialize=False)

    @classmethod
    async def read(cls, ctx: ReadContext, name: str) -> Self:
        """``readDerivation`` (``derivations.cc:1009``; ``derivation::read``, ``aterm.cc:895`` of 2.36): a derivation named
        *name*, as a daemon reads it from a ``BuildDerivation`` request.

        Each output is checked as it is read, with the daemon's experimental features, so the first bad value
        refuses the request and nothing after it is read. :meth:`BuildDerivationRequest.from_reader` checks nothing: it has no name.
        Of two outputs with one name Nix keeps the first (``emplace``), of two variables the last.
        """
        reader = ctx.reader
        outputs: dict[str, DerivationOutput] = {}
        for _ in range(await reader.read_uint64()):
            output_name = await reader.read_string()
            path = await reader.read_string()
            method = await reader.read_string()
            digest = await reader.read_string()
            check_output(name, output_name, path, method, digest, ctx.experimental_features)
            outputs.setdefault(output_name, DerivationOutput(path=path, method=method, hash_digest=digest))
        input_srcs = {await StorePath.read_wire(ctx) for _ in range(await reader.read_uint64())}
        platform = await reader.read_string()
        builder = await reader.read_string()
        args = [await reader.read_string() for _ in range(await reader.read_uint64())]
        env: dict[str, str] = {}
        for _ in range(await reader.read_uint64()):
            key = await reader.read_string()
            env[key] = await reader.read_string()
        check_structured_attrs(env)
        return cls(outputs=outputs, input_srcs=input_srcs, platform=platform, builder=builder, args=args, env=env)

    @property
    def build_local(self) -> bool:
        attrs = structured_attrs(self.env)
        return _flag(self.env, attrs, "pynixd_fast") or _flag(self.env, attrs, "preferLocalBuild")

    @property
    def required_system_features(self) -> set[str]:
        return required_features_of(self.env)

    def set_required_system_features(self, features: Iterable[str]) -> None:
        """Write ``requiredSystemFeatures`` where the builder reads it: ``__json`` or the environment."""
        attrs = structured_attrs(self.env)
        if attrs is None:
            self.env[REQUIRED_SYSTEM_FEATURES] = " ".join(sorted(features))
            return
        attrs[REQUIRED_SYSTEM_FEATURES] = sorted(features)
        # nlohmann's `dump()`, which wrote `__json`: sorted keys, no spaces.
        self.env[STRUCTURED_ATTRS] = json.dumps(attrs, sort_keys=True, separators=(",", ":"), ensure_ascii=False)

    @property
    def has_dynamic_outputs(self) -> bool:
        return any(output.is_dynamic_output for output in self.outputs.values())

    @property
    def has_ca_floating(self) -> bool:
        return any(output.is_floating_ca and not output.is_text_hashed for output in self.outputs.values())

    @property
    def has_deferred(self) -> bool:
        return any(output.is_deferred for output in self.outputs.values())

    @property
    def has_impure(self) -> bool:
        return any(output.is_impure for output in self.outputs.values())

    @property
    def has_text_hashed(self) -> bool:
        return any(output.is_text_hashed for output in self.outputs.values())

    def output_paths(self) -> dict[str, StorePath]:
        """Each output name, and the store path it names.

        :attr:`DerivationOutput.path` is the wire string. An output with no path
        yet -- deferred, or floating content-addressed -- gives the empty
        :class:`StorePath`, which is falsy, so a caller can drop it.
        """
        return {name: StorePath(output.path) for name, output in self.outputs.items()}
