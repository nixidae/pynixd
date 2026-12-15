"""A store path's file tree, from the NAR listing a binary cache publishes beside the NAR (`<hash>.ls`).

Nix writes the listing with `listNar` (`nar-accessor.cc`): `{"version": 1, "root": <node>}`, and a node is
`{"type": "directory", "entries": {...}}`, `{"type": "regular", "size", "executable", "narOffset"}` or
`{"type": "symlink", "target"}`. Nothing signs it, so the reader checks each name and number as the NAR parser does,
and the content it describes is trusted only once the NAR's hash checks.
"""

from __future__ import annotations

import enum
import json
import types
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final

from pynixd_store.nar_parse import MAX_DEPTH, MAX_NAME, MAX_TARGET

if TYPE_CHECKING:
    from collections.abc import Mapping

ROOT: Final = 0
"""The index of a tree's root node."""

_MAX_SIZE: Final = 2**63 - 1


class ListingError(ValueError):
    """A listing this reader does not accept."""


class Kind(enum.Enum):
    DIRECTORY = "directory"
    REGULAR = "regular"
    SYMLINK = "symlink"


@dataclass(frozen=True, slots=True)
class Node:
    kind: Kind
    size: int = 0
    executable: bool = False
    nar_offset: int | None = None
    """Where the file's contents start in the uncompressed NAR."""
    target: bytes = b""
    children: Mapping[bytes, int] = field(default_factory=lambda: NO_CHILDREN)
    """Entry name to node index, in name order. Every file and symlink shares one empty mapping: a node keeps 283
    bytes, and an empty dict of its own would add 64."""


NO_CHILDREN: Final[Mapping[bytes, int]] = types.MappingProxyType({})


def _name(text: object) -> bytes:
    if not isinstance(text, str):
        raise ListingError(f"entry name {text!r} is not a string")
    name = text.encode(errors="surrogateescape")
    if not name or len(name) > MAX_NAME or name in {b".", b".."} or b"/" in name or b"\0" in name:
        raise ListingError(f"invalid entry name {text!r}")
    return name


def _count(value: object, what: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value <= _MAX_SIZE:
        raise ListingError(f"{what} {value!r} is not a size")
    return value


def parse_listing(data: bytes) -> tuple[Node, ...]:
    """The nodes of *data*, a listing; the root is `ROOT`, and each directory names its children by index."""
    try:
        document = json.loads(data)
    except ValueError as e:
        raise ListingError(f"listing is not JSON: {e}") from None
    if not isinstance(document, dict) or document.get("version") != 1 or "root" not in document:
        raise ListingError("listing is not a version 1 NAR listing")
    nodes: list[Node] = []
    _add(document["root"], nodes, 0)
    return tuple(nodes)


def _add(raw: object, nodes: list[Node], depth: int) -> int:
    if depth > MAX_DEPTH:
        raise ListingError(f"listing is deeper than {MAX_DEPTH}")
    if not isinstance(raw, dict):
        raise ListingError("listing node is not an object")
    index = len(nodes)
    match raw.get("type"):
        case "regular":
            offset = raw.get("narOffset")
            nodes.append(
                Node(
                    Kind.REGULAR,
                    size=_count(raw.get("size", 0), "size"),
                    executable=raw.get("executable", False) is True,
                    nar_offset=None if offset is None else _count(offset, "narOffset"),
                )
            )
        case "symlink":
            target = raw.get("target")
            if not isinstance(target, str):
                raise ListingError("symlink has no target")
            encoded = target.encode(errors="surrogateescape")
            if not encoded or len(encoded) > MAX_TARGET or b"\0" in encoded:
                raise ListingError(f"invalid symlink target {target!r}")
            nodes.append(Node(Kind.SYMLINK, size=len(encoded), target=encoded))
        case "directory":
            entries = raw.get("entries", {})
            if not isinstance(entries, dict):
                raise ListingError("directory entries are not an object")
            children: dict[bytes, int] = {}
            nodes.append(Node(Kind.DIRECTORY, children=children))
            for text, child in sorted(entries.items(), key=lambda item: _name(item[0])):
                children[_name(text)] = _add(child, nodes, depth + 1)
        case other:
            raise ListingError(f"unknown node type {other!r}")
    return index
