"""The manifest of a store path: its NAR's tree, with each regular file given by its ``.links`` digest.

A peer that holds a digest in its ``.links`` needs no byte of that file, so a transfer sends the manifest and then
only the files the peer lacks (``docs/design/delta-transfer.md``, nixidae/nixidae#1976). The manifest holds
everything the NAR holds except file contents: :func:`nar_from` makes the same NAR from a manifest and the contents
of its digests.

A digest is the SHA-256 of the file's own NAR, as :func:`optimise.link_name <pynixd_store.optimise.link_name>`
computes it: it covers the executable mark, so two files with one digest are the same node.

:func:`scan` walks the tree once. :func:`manifest` then names each file from the ``.links`` index, and hashes only a
file the index cannot name.
"""

from __future__ import annotations

import enum
import os
import stat
import struct
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Final

from .nar_fs import nar_names, nar_sha256
from .nar_parse import MAX_DEPTH, MAX_NAME, MAX_TARGET, NAR_MAGIC
from .utils import nix32_decode

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator, Mapping

MAGIC: Final = b"pynixd-manifest-1"
DIGEST_SIZE: Final = 32
MAX_PATH: Final = MAX_DEPTH * (MAX_NAME + 1)
_CHUNK: Final = 64 * 1024


class ManifestError(ValueError):
    """A manifest that no NAR could have: a bad name, an order the NAR grammar refuses, or a truncated stream."""


class Kind(enum.Enum):
    """A node's type, with the tag the wire form gives it."""

    DIRECTORY = b"d"
    REGULAR = b"f"
    SYMLINK = b"l"


@dataclass(frozen=True, slots=True)
class Item:
    """One node of the tree, at *path*: its NAR names below the root joined with ``/``; ``b""`` is the root."""

    path: bytes
    kind: Kind
    executable: bool = False
    size: int = 0
    digest: bytes = b""
    target: bytes = b""


@dataclass(frozen=True, slots=True)
class Manifest:
    """The nodes of one NAR, in the NAR's order: depth first, each directory's entries sorted by their bytes."""

    items: tuple[Item, ...]

    def __post_init__(self) -> None:
        _check(self.items)

    def digests(self) -> dict[bytes, int]:
        """Each distinct digest and its file's size, in the order the NAR first holds it."""
        return {item.digest: item.size for item in self.items if item.kind is Kind.REGULAR}


@dataclass(frozen=True, slots=True)
class Scanned:
    """A node :func:`scan` found: its item without a digest, and where and what it is on disk."""

    item: Item
    disk: bytes
    inode: int


@dataclass(slots=True)
class _Open:
    """The directories that enclose the next item, as paths, with the last entry name each one gave."""

    paths: list[bytes] = field(default_factory=list)
    last: list[bytes] = field(default_factory=list)


def _check(items: tuple[Item, ...]) -> None:
    """Refuse *items* where the NAR grammar would refuse the NAR they describe (``archive.cc:177``)."""
    if not items or items[0].path != b"":
        raise ManifestError("a manifest starts with its root")
    open_ = _Open()
    for item in items:
        if item.path:
            parent, _, name = item.path.rpartition(b"/")
            _check_name(name)
            while open_.paths and open_.paths[-1] != parent:
                open_.paths.pop()
                open_.last.pop()
            if not open_.paths:
                raise ManifestError(f"'{_text(item.path)}' is not inside an open directory")
            if name <= open_.last[-1]:
                raise ManifestError(f"'{_text(item.path)}' is out of order")
            open_.last[-1] = name
        elif open_.paths:
            raise ManifestError("a manifest has one root")
        if len(open_.paths) >= MAX_DEPTH:
            raise ManifestError(f"'{_text(item.path)}' exceeds the NAR depth of {MAX_DEPTH}")
        match item.kind:
            case Kind.DIRECTORY:
                open_.paths.append(item.path)
                open_.last.append(b"")
            case Kind.REGULAR:
                if len(item.digest) != DIGEST_SIZE or item.size < 0:
                    raise ManifestError(f"'{_text(item.path)}' has no valid digest or size")
            case Kind.SYMLINK:
                if not 0 < len(item.target) <= MAX_TARGET:
                    raise ManifestError(f"'{_text(item.path)}' has no valid target")


def _check_name(name: bytes) -> None:
    """``parseDump``'s name rules (``archive.cc:226-236``)."""
    if not name or name in {b".", b".."} or b"/" in name or b"\0" in name or len(name) > MAX_NAME:
        raise ManifestError(f"invalid file name '{_text(name)}'")


def _text(data: bytes) -> str:
    return data.decode(errors="backslashreplace")


def scan(root: Path) -> list[Scanned]:
    """The nodes under *root* in NAR order, as :func:`dump_path <pynixd_store.nar_fs.dump_path>` visits them.

    Names are the NAR's (:func:`nar_names <pynixd_store.nar_fs.nar_names>` removes a case hack). Reads no file.
    """
    found: list[Scanned] = []

    def node(disk: bytes, path: bytes) -> None:
        st = os.lstat(disk)
        if stat.S_ISREG(st.st_mode):
            item = Item(path, Kind.REGULAR, executable=bool(st.st_mode & stat.S_IXUSR), size=st.st_size)
            found.append(Scanned(item, disk, st.st_ino))
        elif stat.S_ISDIR(st.st_mode):
            found.append(Scanned(Item(path, Kind.DIRECTORY), disk, st.st_ino))
            for name, on_disk in sorted(nar_names(disk).items()):
                node(os.path.join(disk, on_disk), path + b"/" + name if path else name)
        elif stat.S_ISLNK(st.st_mode):
            found.append(Scanned(Item(path, Kind.SYMLINK, target=os.readlink(disk)), disk, st.st_ino))
        else:
            raise ValueError(f"file '{os.fsdecode(disk)}' has an unsupported type")

    node(os.fsencode(root), b"")
    return found


def file_inodes(scanned: Iterable[Scanned]) -> set[int]:
    """The inodes of the regular files, for :meth:`LinkTables.named <pynixd_store.links_tables.LinkTables.named>`."""
    return {entry.inode for entry in scanned if entry.item.kind is Kind.REGULAR}


def manifest(scanned: Iterable[Scanned], *, links_dir: Path | None, named: Mapping[int, str]) -> Manifest:
    """The manifest of what :func:`scan` found, each file named by the index or else hashed.

    *named* maps an inode to its ``.links`` name (the index's answer). The index is best effort: a name counts only
    when ``.links/<name>`` is that same inode, so the file is the entry, and the entry's name is its digest. Any
    other file is read and hashed.
    """
    items: list[Item] = []
    for entry in scanned:
        item = entry.item
        if item.kind is Kind.REGULAR:
            digest = _indexed(entry.inode, links_dir, named) or nar_sha256(Path(os.fsdecode(entry.disk))).digest()
            item = Item(item.path, item.kind, executable=item.executable, size=item.size, digest=digest)
        items.append(item)
    return Manifest(tuple(items))


def _indexed(inode: int, links_dir: Path | None, named: Mapping[int, str]) -> bytes | None:
    name = named.get(inode)
    if name is None or links_dir is None:
        return None
    try:
        st = os.stat(links_dir / name, follow_symlinks=False)
    except FileNotFoundError:
        return None
    if st.st_ino != inode:
        return None
    try:
        digest = nix32_decode(name)
    except ValueError:
        return None
    return digest if len(digest) == DIGEST_SIZE else None


def nar_from(found: Manifest, content: Callable[[bytes], Iterable[bytes]]) -> Iterator[bytes]:
    """The NAR *found* describes, each file's bytes from *content* given its digest.

    Byte for byte what :func:`dump_path <pynixd_store.nar_fs.dump_path>` gives for the tree. A content that is not
    the item's size raises :exc:`ManifestError`.
    """
    out = bytearray(_string(NAR_MAGIC))
    open_: list[bytes] = []

    def close_to(parent: bytes) -> None:
        while open_[-1] != parent:
            closed = open_.pop()
            out.extend(_string(b")") + (_string(b")") if closed else b""))

    for item in found.items:
        if item.path:
            parent, _, name = item.path.rpartition(b"/")
            close_to(parent)
            out.extend(_string(b"entry") + _string(b"(") + _string(b"name") + _string(name) + _string(b"node"))
        out.extend(_string(b"(") + _string(b"type"))
        match item.kind:
            case Kind.DIRECTORY:
                out.extend(_string(b"directory"))
                open_.append(item.path)
                continue
            case Kind.SYMLINK:
                out.extend(_string(b"symlink") + _string(b"target") + _string(item.target))
            case Kind.REGULAR:
                out.extend(_string(b"regular"))
                if item.executable:
                    out.extend(_string(b"executable") + _string(b""))
                out.extend(_string(b"contents") + struct.pack("<Q", item.size))
                yield bytes(out)
                out.clear()
                left = item.size
                for piece in content(item.digest):
                    left -= len(piece)
                    if left < 0:
                        break
                    yield piece
                if left:
                    raise ManifestError(f"the content of '{_text(item.path)}' is not {item.size} bytes")
                out.extend(b"\0" * (-item.size % 8))
        out.extend(_string(b")"))
        if item.path:
            out.extend(_string(b")"))
        if len(out) >= _CHUNK:
            yield bytes(out)
            out.clear()
    while open_:
        closed = open_.pop()
        out.extend(_string(b")") + (_string(b")") if closed else b""))
    yield bytes(out)


def encode(found: Manifest) -> Iterator[bytes]:
    """*found* on the wire: :data:`MAGIC`, the item count, then each item's fields as NAR strings and numbers."""
    out = bytearray(_string(MAGIC) + struct.pack("<Q", len(found.items)))
    for item in found.items:
        out.extend(_string(item.kind.value) + _string(item.path))
        match item.kind:
            case Kind.REGULAR:
                out.extend(struct.pack("<QQ", int(item.executable), item.size) + _string(item.digest))
            case Kind.SYMLINK:
                out.extend(_string(item.target))
            case Kind.DIRECTORY:
                pass
        if len(out) >= _CHUNK:
            yield bytes(out)
            out.clear()
    yield bytes(out)


def decode(read: Callable[[int], bytes], *, max_items: int) -> Manifest:
    """The manifest :func:`encode` wrote, from *read*; refuses more than *max_items* items before it reads them."""
    if _read_string(read, len(MAGIC)) != MAGIC:
        raise ManifestError("not a pynixd manifest")
    count = _read_number(read)
    if count > max_items:
        raise ManifestError(f"a manifest of {count} items is over the limit of {max_items}")
    items: list[Item] = []
    for _ in range(count):
        try:
            kind = Kind(_read_string(read, 1))
        except ValueError as error:
            raise ManifestError("an item of unknown kind") from error
        path = _read_string(read, MAX_PATH)
        match kind:
            case Kind.REGULAR:
                executable = _read_number(read)
                if executable not in {0, 1}:
                    raise ManifestError(f"'{_text(path)}' has an executable mark of {executable}")
                size = _read_number(read)
                digest = _read_string(read, DIGEST_SIZE)
                items.append(Item(path, kind, executable=bool(executable), size=size, digest=digest))
            case Kind.SYMLINK:
                items.append(Item(path, kind, target=_read_string(read, MAX_TARGET)))
            case Kind.DIRECTORY:
                items.append(Item(path, kind))
    return Manifest(tuple(items))


def _string(data: bytes) -> bytes:
    return struct.pack("<Q", len(data)) + data + b"\0" * (-len(data) % 8)


def _exact(read: Callable[[int], bytes], size: int) -> bytes:
    data = b""
    while len(data) < size:
        piece = read(size - len(data))
        if not piece:
            raise ManifestError("the manifest ends early")
        data += piece
    return data


def _read_number(read: Callable[[int], bytes]) -> int:
    (value,) = struct.unpack("<Q", _exact(read, 8))
    return int(value)


def _read_string(read: Callable[[int], bytes], limit: int) -> bytes:
    size = _read_number(read)
    if size > limit:
        raise ManifestError(f"a string of {size} bytes is over the limit of {limit}")
    data = _exact(read, size + (-size % 8))
    if any(data[size:]):
        raise ManifestError("a string's padding is not zero")
    return data[:size]
