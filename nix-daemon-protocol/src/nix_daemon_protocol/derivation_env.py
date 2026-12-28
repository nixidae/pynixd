"""A derivation's environment, and what was read of it once.

A derivation can hold tens of megabytes in one variable: ``pkgs.writeText`` of a rendered manifest puts 28 MB in
``__json``. Reading all of it takes 0.1 s with the GIL held, and one build asks some 40 times (nixidae/nixidae#2319).
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, cast

import anyio.to_thread
import msgspec

from .hintfmt import magenta

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping

STRUCTURED_ATTRS: Final = "__json"
REQUIRED_SYSTEM_FEATURES: Final = "requiredSystemFeatures"

INLINE_CHARS: Final = 64 * 1024
"""Below this, work on a derivation stays on the event loop.

Measured on dynhetz: a thread hop costs 0.05 to 0.14 ms, and the parse of a ``.drv`` 0.05 ms at 1 KB, 0.4 ms at 15 KB,
1.9 ms at 58 KB and 6.8 ms at 234 KB.
"""

PIECE: Final = 128 * 1024
"""The most characters or bytes of a large text one C call handles on a worker thread: under 1 ms of held GIL."""
TURN_SECONDS: Final = 0.001
PAUSE_SECONDS: Final = 0.0002


class Turns:
    """Long work of a worker thread in small pieces, which lets the event loop have the GIL.

    Python takes the GIL from a running thread only after 5 ms, and the loop asks for it again after each system call,
    so a turn of it can wait many times in a row. While 4,704 ``.drv`` files were parsed, a turn with 16 system calls
    took 5.2 ms at p99 without the pause and 1.3 ms with it (nixidae/nixidae#2364). With pieces of 1 MiB, 6 ms each, and
    no sleep, one parse of a 37 MB ``.drv`` kept a request waiting 0.23 s (nixidae/nixidae#2319).

    **Put a large text together with** ``text += piece`` **on a local variable, not** ``"".join(pieces)``. A join is one
    call: 50 ms for 37 MB that takes 4 bytes a character, and twice that when the thread also waits for a processor.
    CPython extends a :class:`str` in place when nothing else refers to it, so each piece is a call of its own. It does so
    only on a line that ran a few times already, so let one line in the loop add every piece. The first character
    past ASCII, past Latin-1 and past U+FFFF each copies the text so far once, in one call.
    """

    __slots__ = ("_until",)

    def __init__(self) -> None:
        self._until = time.monotonic() + TURN_SECONDS

    def pause(self) -> None:
        """Between two pieces: sleep after :data:`TURN_SECONDS` of work."""
        if time.monotonic() >= self._until:
            time.sleep(PAUSE_SECONDS)
            self._until = time.monotonic() + TURN_SECONDS


def whole_characters(data: bytes, cut: int) -> int:
    """*cut*, or the start of the UTF-8 character it splits: each side then decodes to what the whole does."""
    for start in range(cut, max(cut - 4, -1), -1):
        if data[start] >= 0xC0:
            return start
        if data[start] < 0x80:  # can be the end of an escape, so the cut stays behind it
            break
    return cut


KEPT_ATTRS: Final = frozenset(
    {
        "__darwinAllowLocalNetworking",
        "__impureHostDeps",
        "__noChroot",
        "__sandboxProfile",
        "allowSubstitutes",
        "name",
        "pname",
        "preferLocalBuild",
        "pynixd_fast",
        REQUIRED_SYSTEM_FEATURES,
    }
)
"""The structured attributes pynixd reads outside the builder. Every other one is dropped after the read."""


class DerivationEnv(dict[str, str]):
    """The variables of a derivation, with values computed from it kept beside their source.

    A value answers only while its source is equal, so a change to the variables needs no call here. The comparison
    is by identity for an unchanged string, whatever its size.
    """

    __slots__ = ("_kept",)

    def __init__(self, variables: Mapping[str, str] | None = None) -> None:
        super().__init__(variables or {})
        # A copy of the table, not the table: the two environments go their own ways.
        self._kept: dict[str, tuple[object, object]] = (
            dict(variables._kept) if isinstance(variables, DerivationEnv) else {}
        )

    def once[T](self, what: str, source: object, compute: Callable[[], T]) -> T:
        """*compute*'s value for *source*, computed again only when *source* differs from the last one.

        *source* holds everything *compute* reads. *what* names the value, and always names the same type.
        """
        kept = self._kept.get(what)
        if kept is not None and kept[0] == source:
            return cast("T", kept[1])
        value = compute()
        self._kept[what] = (source, value)
        return value

    def forget(self) -> None:
        """Drop every kept value and its source. Only for memory: a source keeps the text it was read from."""
        self._kept.clear()


def environment(variables: Mapping[str, str], *, like: Mapping[str, str] | None = None) -> DerivationEnv:
    """*variables* as an environment that starts with what *like* read of ``__json``, when both have the same one.

    No other value goes along: its source would keep the text of *like* alive.
    """
    made = DerivationEnv(variables)
    text = variables.get(STRUCTURED_ATTRS)
    if text is not None and isinstance(like, DerivationEnv):
        made._kept.update({what: kept for what, kept in like._kept.items() if kept[0] is text})
    return made


def text_size(env: Mapping[str, str]) -> int:
    """The characters of *env*'s values: what a read or a print of the derivation costs."""
    return sum(map(len, env.values()))


async def off_loop[T](size: int, work: Callable[[], T]) -> T:
    """*work*, on a worker thread when it reads or writes at least :data:`INLINE_CHARS` characters.

    A thread shortens the loop's wait and does not end it: one C call holds the GIL for its whole length.
    """
    return work() if size < INLINE_CHARS else await anyio.to_thread.run_sync(work)


@dataclass(frozen=True, slots=True)
class StructuredAttrs:
    """What pynixd keeps of ``__json``: the name of each attribute, and the values of :data:`KEPT_ATTRS`."""

    names: tuple[str, ...]
    """Sorted."""
    values: Mapping[str, Any]  # Any: a JSON value of the derivation's own, checked by its reader

    def get(self, name: str) -> Any:  # Any: as `values`
        if name not in KEPT_ATTRS:
            raise KeyError(f"{name} is not one of KEPT_ATTRS, so no answer about it is kept")
        return self.values.get(name)


_JSON_TYPES = {b"{": "object", b"[": "array", b'"': "string", b"t": "boolean", b"f": "boolean", b"n": "null"}
"""``nlohmann::json::type_name`` by a value's first byte. Any other first byte starts a number."""


def _structured_attrs_error(reason: str) -> ValueError:
    """``StructuredAttrs::parse``'s ``Error``: both arguments are coloured, the parser's reason too."""
    return ValueError(f"cannot process {magenta(STRUCTURED_ATTRS)} attribute: {magenta(reason)}")


def read_structured_attrs(text: str) -> StructuredAttrs:
    """``StructuredAttrs::parse`` (``parsed-derivations.cc:12``): ``__json`` is a JSON object, or :exc:`ValueError`.

    ``StructuredAttrs::structuredAttrs`` is an ``object_t`` on every lane, so nlohmann refuses any other value.

    Each value is read as :class:`msgspec.Raw`, which builds no object. For a 27 MB text on a worker thread the event
    loop waits 29 ms, against 85 ms for :func:`json.loads` and 49 ms for ``pydantic_core.from_json``: all three
    hold the GIL throughout. msgspec, like nlohmann, refuses ``NaN`` and a lone surrogate escape and takes any
    nesting; ``pydantic_core`` refuses 500 levels, and :func:`json.loads` takes the first two. msgspec takes invalid
    UTF-8, which the strict encode refuses. The reason for a value that is no JSON is msgspec's, not nlohmann's.

    NIX-DEFECT (#23): nlohmann's lexer ends the input at a NUL byte (``detail/input/lexer.hpp:1595``), so Nix takes
    ``{"a":1}`` with a NUL and any bytes after it, and the builder's ``.attrs.json`` holds nothing of them. pynixd
    refuses the NUL: the derivation's hash covers bytes that no reader sees. Lillecarl/nix#443.
    """
    try:
        encoded = text.encode()
    except UnicodeEncodeError:
        raise _structured_attrs_error("invalid UTF-8") from None
    try:
        attrs = msgspec.json.decode(encoded, type=dict[str, msgspec.Raw])
    except msgspec.ValidationError:
        kind = _JSON_TYPES.get(encoded.lstrip(b" \t\n\r")[:1], "number")
        raise _structured_attrs_error(f"[json.exception.type_error.302] type must be object, but is {kind}") from None
    except msgspec.DecodeError as error:
        raise _structured_attrs_error("a NUL byte is no JSON" if b"\0" in encoded else str(error)) from None
    # `json.loads` copies: a `Raw` is a view that keeps the whole encoded text.
    kept = {name: json.loads(bytes(attrs[name])) for name in KEPT_ATTRS if name in attrs}
    return StructuredAttrs(names=tuple(sorted(attrs)), values=kept)


def with_required_features(text: str, features: Iterable[str]) -> str:
    """``__json`` with *features* as its ``requiredSystemFeatures``, and every other value as it was written.

    Keys are sorted, with no spaces, as nlohmann's ``dump()`` wrote them.
    """
    attrs: dict[str, msgspec.Raw] = msgspec.json.decode(text.encode(), type=dict[str, msgspec.Raw])
    attrs[REQUIRED_SYSTEM_FEATURES] = msgspec.Raw(msgspec.json.encode(sorted(features)))
    return msgspec.json.encode(attrs, order="deterministic").decode()


def check_structured_attrs(env: Mapping[str, str]) -> None:
    """:func:`read_structured_attrs` of ``__json`` when *env* has one; a :class:`DerivationEnv` keeps the answer."""
    text = env.get(STRUCTURED_ATTRS)
    if text is None:
        return
    if isinstance(env, DerivationEnv):
        env.once(STRUCTURED_ATTRS, text, lambda: read_structured_attrs(text))
    else:
        read_structured_attrs(text)


def structured_attrs(env: Mapping[str, str]) -> StructuredAttrs | None:
    """The attributes of a ``__structuredAttrs`` derivation, or ``None`` for any other.

    Such a derivation keeps every attribute in ``__json``, ``preferLocalBuild``
    and ``requiredSystemFeatures`` included, and its environment names nothing
    else. ``getBoolAttr`` and ``getStringSetAttr`` at ``derivation-options.cc:36``
    then read the JSON alone. nixidae/nixidae#1003.
    """
    text = env.get(STRUCTURED_ATTRS)
    if text is None:
        return None
    try:
        if isinstance(env, DerivationEnv):
            return env.once(STRUCTURED_ATTRS, text, lambda: read_structured_attrs(text))
        return read_structured_attrs(text)
    except ValueError:
        return None
