"""The NAR grammar of Nix's `parseDump` (`archive.cc:177-283`), with no I/O: bytes in, entries out.

`NarParser` takes the bytes a caller reads and answers the entries they complete. `wanted` says how many bytes
it takes next, so a caller never reads past the NAR's end, as Nix's parser never does. File contents pass
through in pieces of at most 64 KiB; no whole file is held. `parse_nar` drives it with a blocking read.

`nar_fs.restore_path` writes the entries to the file system. A check of an added path reads them with no files
(nixidae/nixidae#1843), and a FUSE view can serve them (nixidae/nixidae#1846).
"""

from __future__ import annotations

import struct
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterator

NAR_MAGIC: Final = b"nix-archive-1"
MAX_DEPTH: Final = 64
"""`narMaxDepth`, `archive.cc:40`: a deeper tree is an error on both sides."""
MAX_TAG: Final = 32
MAX_NAME: Final = 255
MAX_TARGET: Final = 4095
CHUNK: Final = 64 * 1024
"""The most one `Contents` holds."""


class ArchiveError(ValueError):
    """`SerialisationError`: a stream Nix does not read as a NAR, in Nix's words.

    A word from the stream keeps its bytes: `text` decodes it with `surrogateescape`, and the wire encodes it back.
    """


class BadArchive(ArchiveError):
    """`badArchive`, `archive.cc:144`: the stream is not a NAR Nix would accept."""

    def __init__(self, reason: str) -> None:
        super().__init__(f"bad archive: {reason}")


class ArchiveEnded(ArchiveError):
    """`EndOfFile`: the stream ended inside the NAR. Nix's words are those of the source it reads, so these are
    pynixd's."""


def text(data: bytes) -> str:
    return data.decode(errors="surrogateescape")


@dataclass(frozen=True, slots=True)
class Directory:
    """A directory starts: `Entry` and its node, once per entry, then `End`."""


@dataclass(frozen=True, slots=True)
class Entry:
    """The name of the next node in the directory, as the NAR spells it."""

    name: bytes


@dataclass(frozen=True, slots=True)
class Regular:
    """A file starts: `Contents` pieces of *size* bytes in all, then `End`."""

    executable: bool
    size: int


@dataclass(frozen=True, slots=True)
class Contents:
    data: bytes


@dataclass(frozen=True, slots=True)
class Symlink:
    """A symbolic link; `End` follows."""

    target: bytes


@dataclass(frozen=True, slots=True)
class End:
    """The node that started last and is still open ends."""


type NarEvent = Directory | Entry | Regular | Contents | Symlink | End

type _Step = Generator[int | NarEvent, bytes]
"""Yields a request for at most n bytes, or an entry; is sent the bytes for each request, `b""` at the end."""


class NarParser:
    """`parseDump`, fed by the caller: `feed` the bytes `wanted` asks for, take the entries it answers."""

    def __init__(self) -> None:
        self._steps = _nar()
        # The magic string comes first: no entry precedes the first request.
        first = next(self._steps)
        if not isinstance(first, int):
            raise TypeError(f"the NAR grammar gave {first!r} before it read a byte")
        self.wanted = first
        """How many bytes `feed` takes next, at most; 0 once the NAR is complete."""

    def feed(self, data: bytes) -> list[NarEvent]:
        """The entries *data* completes. `b""` is the end of the stream, and inside the NAR it raises `ArchiveEnded`."""
        if not self.wanted or len(data) > self.wanted:
            raise ValueError(f"the parser takes {self.wanted} bytes, not {len(data)}")
        events: list[NarEvent] = []
        try:
            item = self._steps.send(data)
            while not isinstance(item, int):
                events.append(item)
                item = next(self._steps)
        except StopIteration:
            self.wanted = 0
            return events
        except BaseException:
            self.wanted = 0
            raise
        self.wanted = item
        return events


def parse_nar(read: Callable[[int], bytes]) -> Iterator[NarEvent]:
    """The entries of the NAR that *read* gives; it reads no byte past the NAR's end."""
    parser = NarParser()
    while parser.wanted:
        yield from parser.feed(read(parser.wanted))


def _exactly(n: int) -> Generator[int | NarEvent, bytes, bytes]:
    parts = []
    while n:
        chunk = yield n
        if not chunk:
            raise ArchiveEnded("unexpected end of the archive")
        parts.append(chunk)
        n -= len(chunk)
    return b"".join(parts)


def _number() -> Generator[int | NarEvent, bytes, int]:
    value: int = struct.unpack("<Q", (yield from _exactly(8)))[0]
    return value


def _padding(size: int) -> _Step:
    pad = -size % 8
    if pad and (yield from _exactly(pad)) != b"\0" * pad:
        # `readPadding` (`serialise.cc`), not `badArchive`: no "bad archive:".
        raise ArchiveError("non-zero padding")


def _string(limit: int) -> Generator[int | NarEvent, bytes, bytes]:
    size = yield from _number()
    if size > limit:
        raise ArchiveError("string is too long")
    # The bytes and their padding in one request: a NAR is mostly short strings, and each request costs a resume.
    pad = -size % 8
    padded = yield from _exactly(size + pad)
    if pad and padded[size:] != b"\0" * pad:
        # `readPadding` (`serialise.cc`), not `badArchive`: no "bad archive:".
        raise ArchiveError("non-zero padding")
    return padded[:size]


def _tag(expected: bytes) -> _Step:
    got = yield from _string(MAX_TAG)
    if got != expected:
        raise BadArchive(f"expected tag '{expected.decode()}', got '{text(got)}'")


def _nar() -> _Step:
    # `parseDump` catches a `SerialisationError` of the magic string alone: the end of the stream goes through.
    try:
        magic = yield from _string(len(NAR_MAGIC))
    except ArchiveEnded:
        raise
    except ArchiveError:
        magic = b""
    if magic != NAR_MAGIC:
        raise BadArchive("input doesn't look like a Nix archive")
    yield from _node(0)


def _node(depth: int) -> _Step:
    if depth >= MAX_DEPTH:
        raise BadArchive(f"NAR directory nesting exceeds maximum depth of {MAX_DEPTH}")
    yield from _tag(b"(")
    yield from _tag(b"type")
    kind = yield from _string(MAX_TAG)
    if kind == b"regular":
        yield from _regular()
    elif kind == b"directory":
        yield Directory()
        previous = b""
        while True:
            tag = yield from _string(MAX_TAG)
            if tag == b")":
                yield End()
                return
            if tag != b"entry":
                raise BadArchive(f"expected tag 'entry' or ')', got '{text(tag)}'")
            yield from _tag(b"(")
            yield from _tag(b"name")
            name = yield from _string(MAX_NAME)
            if name in (b"", b".", b"..") or b"/" in name or b"\0" in name:
                raise BadArchive(f"NAR contains invalid file name '{text(name)}'")
            if name <= previous:
                raise BadArchive("NAR directory is not sorted")
            previous = name
            yield Entry(name)
            yield from _tag(b"node")
            yield from _node(depth + 1)
            yield from _tag(b")")
    elif kind == b"symlink":
        yield from _tag(b"target")
        target = yield from _string(MAX_TARGET)
        if not target or b"\0" in target:
            raise BadArchive("NAR contains invalid symlink target")
        yield Symlink(target)
        yield from _tag(b")")
        yield End()
    else:
        raise BadArchive(f"unknown file type '{text(kind)}'")


def _regular() -> _Step:
    executable = False
    tag = yield from _string(MAX_TAG)
    if tag == b"executable":
        if (yield from _string(0)) != b"":
            raise BadArchive("executable marker has non-empty value")
        executable = True
        tag = yield from _string(MAX_TAG)
    if tag != b"contents":
        raise BadArchive(f"expected tag 'contents', got '{text(tag)}'")
    size = yield from _number()
    yield Regular(executable=executable, size=size)
    left = size
    while left:
        chunk = yield min(CHUNK, left)
        if not chunk:
            raise ArchiveEnded("unexpected end of the archive")
        yield Contents(chunk)
        left -= len(chunk)
    yield from _padding(size)
    yield from _tag(b")")
    yield End()
