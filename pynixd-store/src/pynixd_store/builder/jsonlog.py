"""The builder's ``@nix`` lines: ``handleJSONLogMessage`` with ``trusted = false`` (``logging.cc:450``).

A line the handler consumes is no log line and stays out of the tail. A line
it cannot read is a log line, after one line of Nix's complaint.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Final

from nix_daemon_protocol.protocol import ActivityType, ResultType, Verbosity

from ..hintfmt import ANSI_NORMAL, WARNING_PREFIX, magenta

if TYPE_CHECKING:
    from collections.abc import Mapping

SOURCE = "the derivation builder"
PREFIX = "@nix "

Field = int | str


@dataclass(frozen=True)
class Start:
    """A file transfer the builder starts; the only activity an untrusted builder may start."""

    id: int
    level: int
    type: int
    text: str
    fields: tuple[Field, ...]


@dataclass(frozen=True)
class Stop:
    id: int


@dataclass(frozen=True)
class Result:
    id: int
    type: int
    fields: tuple[Field, ...]


@dataclass(frozen=True)
class SetPhase:
    phase: str


@dataclass(frozen=True)
class Message:
    """A line for ``logger->log``: the builder's own ``msg``, or Nix's complaint about a line."""

    level: int
    text: str


Event = Start | Stop | Result | SetPhase | Message


class _Unreadable(Exception):
    pass


def handle(line: str) -> tuple[list[Event], bool]:
    """The events *line* makes, and whether the handler consumed it."""
    if not line.startswith(PREFIX):
        return [], False
    try:
        message = json.loads(line[len(PREFIX) :], parse_int=_integer)
    except ValueError as e:
        # NIX-DEVIATION (#27): `parseJSONMessage` (`logging.cc:438`) prints nlohmann's
        # parse error; pynixd prints Python's, which names the same place in other words.
        # Matching it means porting nlohmann's lexer for one line of a broken builder.
        return [Message(Verbosity.ERROR, f"bad JSON log message from {ANSI_NORMAL}{SOURCE}: {e}")], False
    try:
        return _events(message), True
    except _Unreadable as e:
        reason = f"unable to handle a JSON message from {ANSI_NORMAL}{SOURCE}: {e}"
        return [Message(Verbosity.WARN, f"{WARNING_PREFIX}{reason}")], False


def _events(raw: Any) -> list[Event]:
    """Each value is read in Nix's order, so the first bad one gives the message."""
    message = _typed(raw, dict)
    action = _typed(_value(message, "action"), str)
    if action == "start":
        kind = _unsigned(_value(message, "type"))
        if kind != ActivityType.UNKNOWN and not ActivityType.COPY_PATH <= kind <= ActivityType.FETCH_TO_STORE:
            raise _Unreadable(f"unknown activity type {magenta(kind)}")
        if kind != ActivityType.FILE_TRANSFER:
            return []
        level = _level(message)
        act = _unsigned(_value(message, "id"))
        fields = _fields(message)
        return [Start(act, level, kind, _typed(_value(message, "text"), str), fields)]
    if action == "stop":
        return [Stop(_unsigned(_value(message, "id")))]
    if action == "result":
        act = _unsigned(_value(message, "id"))
        kind = _unsigned(_value(message, "type"))
        if not ResultType.FILE_LINKED <= kind <= ResultType.FETCH_TO_STORE:
            raise _Unreadable(f"unknown result type {magenta(kind)}")
        return [Result(act, kind, _fields(message))]
    if action == "setPhase":
        return [SetPhase(_typed(_value(message, "phase"), str))]
    if action == "msg":
        level = _level(message)
        return [Message(level, _typed(_value(message, "msg"), str))]
    return []


def _integer(text: str) -> int | float:
    """An integer literal as nlohmann reads it: one that fits no 64-bit integer is a float."""
    value = int(text)
    return value if -(2**63) <= value < 2**64 else float(text)


def _value(message: dict[str, Any], key: str) -> Any:  # Any: a JSON value of any type
    """``valueAt`` (``json-utils.cc:10``)."""
    if key not in message:
        raise _Unreadable(f"Expected JSON object to contain key '{magenta(key)}' but it doesn't: {_dump(message)}")
    return message[key]


def _typed[T: (dict[str, Any], list[Any], str)](value: Any, wanted: type[T]) -> T:  # Any: a JSON value of any type
    """``ensureType`` (``json-utils.cc:35``)."""
    if not isinstance(value, wanted):
        raise _Unreadable(
            f"Expected JSON value to be of type '{magenta(_TYPE_NAME[wanted])}' but it is of type "
            f"'{magenta(_kind(value))}': {_dump(value)}"
        )
    return value


def _unsigned(value: Any) -> int:  # Any: a JSON value of any type
    """``getUnsigned`` (``json-utils.cc:63``)."""
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    kind = _kind(value)
    if kind == "number":
        kind = "floating point number" if isinstance(value, float) else "signed integral number"
    raise _Unreadable(
        f"Expected JSON value to be an unsigned integral number but it is of type '{magenta(kind)}': {_dump(value)}"
    )


def _level(message: dict[str, Any]) -> int:
    """``verbosityFromIntClamped``."""
    return min(_unsigned(_value(message, "level")), Verbosity.VOMIT)


def _fields(message: dict[str, Any]) -> tuple[Field, ...]:
    """``getFields`` (``logging.cc:417``): an unsigned number or a string each. No ``fields`` is no field."""
    if "fields" not in message:
        return ()
    fields: list[Field] = []
    for value in _typed(message["fields"], list):
        if isinstance(value, str) or (isinstance(value, int) and not isinstance(value, bool) and value >= 0):
            fields.append(value)
        else:
            raise _Unreadable(f"unsupported JSON type {magenta(_json_type(value))}")
    return tuple(fields)


def _dump(value: Any) -> str:  # Any: a JSON value of any type
    """nlohmann's ``dump``, coloured as an argument of a message."""
    return magenta(json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True))


_TYPE_NAME: Final[Mapping[type, str]] = MappingProxyType({dict: "object", list: "array", str: "string"})


def _kind(value: Any) -> str:  # Any: a JSON value of any type
    """nlohmann's ``type_name``."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    return "number" if isinstance(value, int | float) else _TYPE_NAME[type(value)]


def _json_type(value: Any) -> int:  # Any: a JSON value of any type
    """nlohmann's ``value_t``, which ``getFields`` prints."""
    if value is None:
        return 0
    if isinstance(value, dict):
        return 1
    if isinstance(value, list):
        return 2
    if isinstance(value, bool):
        return 4
    return 5 if isinstance(value, int) else 7
