"""The NAR grammar of Nix's ``parseDump`` (``archive.cc:177-283``), with no I/O: bytes in, entries out.

:class:`NarParser` takes the bytes a caller reads and answers the entries they complete. :attr:`wanted` says how many bytes
it takes next, so a caller never reads past the NAR's end, as Nix's parser never does. File contents pass
through in pieces of at most 64 KiB; no whole file is held. :func:`parse_nar` drives it with a blocking read.

:attr:`wanted` is the fewest bytes any valid NAR still holds from here: the word being read, and the shortest form
of each word the open nodes still owe (every closing ``)``, a directory's next tag). So one feed carries many
words and still takes no byte past the end. One feed per word cost 2.1 s of a 6 s restore of a NAR of 56k
files (nixidae/nixidae#1942).

:func:`nar_fs.restore_path` writes the entries to the file system. A check of an added path reads them with no files
(nixidae/nixidae#1843), and a FUSE view can serve them (nixidae/nixidae#1846).
"""

from __future__ import annotations

import enum
import struct
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

NAR_MAGIC: Final = b"nix-archive-1"
MAX_DEPTH: Final = 64
"""``narMaxDepth``, ``archive.cc:40``: a deeper tree is an error on both sides."""
MAX_TAG: Final = 32
MAX_NAME: Final = 255
MAX_TARGET: Final = 4095
CHUNK: Final = 64 * 1024
"""The most one :class:`Contents` holds."""
MAX_WANTED: Final = CHUNK
"""The most one feed takes, so a ``read(wanted)`` holds no large file whole. Only a file's contents reach it."""


class ArchiveError(ValueError):
    """``SerialisationError``: a stream Nix does not read as a NAR, in Nix's words.

    A word from the stream keeps its bytes: :func:`text` decodes it with ``surrogateescape``, and the wire encodes it back.
    *events* are the entries the failing feed completed before the error: a caller takes them first, so an error
    of its own about an earlier entry comes first, as in Nix, which reads one word at a time.
    """

    events: tuple[NarEvent, ...] = ()


class BadArchive(ArchiveError):
    """``badArchive``, ``archive.cc:144``: the stream is not a NAR Nix would accept."""

    def __init__(self, reason: str) -> None:
        super().__init__(f"bad archive: {reason}")


class ArchiveEnded(ArchiveError):
    """``EndOfFile``: the stream ended inside the NAR. Nix's words are those of the source it reads, so these are
    pynixd's."""


def text(data: bytes) -> str:
    return data.decode(errors="surrogateescape")


def _name_fault(name: bytes) -> str:
    """Why *name*, a refused entry name, is no file name: Nix master's ``BadFilename::whyInvalid`` (``filename.hh:57``)
    in the words of its ``describe`` (``filename.cc:9``). Nix 2.35 gives no reason."""
    if not name:
        return "cannot be empty"
    if name in (b".", b".."):
        return f"cannot be '{text(name)}'"
    return "cannot contain '/'" if b"/" in name else "cannot contain a NUL byte"


@dataclass(frozen=True, slots=True)
class Directory:
    """A directory starts: :class:`Entry` and its node, once per entry, then :class:`End`."""


@dataclass(frozen=True, slots=True)
class Entry:
    """The name of the next node in the directory, as the NAR spells it."""

    name: bytes


@dataclass(frozen=True, slots=True)
class Regular:
    """A file starts: :class:`Contents` pieces of *size* bytes in all, then :class:`End`.

    *offset* is where its contents start in the NAR. A feed carries many words, so the bytes fed so far do not
    say it. It takes no part in equality: two files with the same contents are the same entry.
    """

    executable: bool
    size: int
    offset: int = field(default=0, compare=False)


@dataclass(frozen=True, slots=True)
class Contents:
    data: bytes


@dataclass(frozen=True, slots=True)
class Symlink:
    """A symbolic link; :class:`End` follows."""

    target: bytes


@dataclass(frozen=True, slots=True)
class End:
    """The node that started last and is still open ends."""


type NarEvent = Directory | Entry | Regular | Contents | Symlink | End

_U64: Final = struct.Struct("<Q")
_END: Final = End()
_DIRECTORY: Final = Directory()
_WORD: Final = 16
"""The shortest word: its length and one padded block. Every word a valid NAR holds from here on is not empty."""
_SIZE: Final = 8


def _token(word: bytes) -> bytes:
    return _U64.pack(len(word)) + word + b"\0" * (-len(word) % 8)


class _Step(enum.Enum):
    """What the parser reads next: one word, a size, a run of contents or padding, or nothing (:attr:`END`)."""

    MAGIC = enum.auto()
    TAG = enum.auto()
    END = enum.auto()
    OPEN = enum.auto()
    TYPE = enum.auto()
    KIND = enum.auto()
    DIRECTORY = enum.auto()
    NAME = enum.auto()
    REGULAR = enum.auto()
    EXECUTABLE = enum.auto()
    CONTENTS_TAG = enum.auto()
    SIZE = enum.auto()
    CONTENTS = enum.auto()
    PADDING = enum.auto()
    TARGET = enum.auto()


@dataclass(slots=True)
class _Listing:
    """The directory being read: an entry's name must sort after the one before (``archive.cc:220``)."""

    previous: bytes = b""


@dataclass(frozen=True, slots=True)
class _Frame:
    """One step still to read; frozen, so one frame serves every node that takes the same step.

    *least* is the fewest bytes a valid NAR gives this step and every word it owes that no frame below
    counts, such as the ``)`` a file ends with. *shortest* is the part of it that is the step's own word, and 0
    for a step that reads no word. *tag* is the word a fixed step expects; *depth* the node's; *listing* and
    *name* the directory's. A file's bytes still to come are the parser's :attr:`NarParser._left`: one file is open at a time.
    """

    step: _Step
    least: int
    limit: int = 0
    shortest: int = 0
    tag: bytes = b""
    depth: int = 0
    executable: bool = False
    listing: _Listing | None = None
    name: _Frame | None = None


def _fixed(step: _Step, word: bytes, *, depth: int = 0, limit: int = MAX_TAG) -> _Frame:
    token = len(_token(word))
    return _Frame(step, token, limit, token, tag=word, depth=depth)


_CLOSE: Final = len(_token(b")"))
_TAG: Final = {word: _fixed(_Step.TAG, word) for word in (b"(", b")", b"name", b"node", b"target")}
_END_FRAME: Final = _Frame(_Step.END, 0)
_PADDING: Final = tuple(_Frame(_Step.PADDING, pad) for pad in range(8))
_NODE: Final = tuple(
    (
        _Frame(_Step.KIND, _WORD + _CLOSE, MAX_TAG, _WORD, depth=depth),
        _fixed(_Step.TYPE, b"type", depth=depth),
        _fixed(_Step.OPEN, b"(", depth=depth),
    )
    for depth in range(MAX_DEPTH + 1)
)
"""A node's steps at each depth, last first: ``(`` ``type`` and its kind, which owes at least the node's ``)``."""
# `contents` or `executable`, a size, and the file's `)`.
_REGULAR: Final = _Frame(_Step.REGULAR, _WORD + _SIZE + _CLOSE, MAX_TAG, _WORD)
_EXECUTABLE: Final = _Frame(_Step.EXECUTABLE, _SIZE, 0, _SIZE)
_CONTENTS_TAG: Final = _Frame(_Step.CONTENTS_TAG, _WORD + _SIZE + _CLOSE, MAX_TAG, _WORD)
_SIZE_FRAME: Final = {
    executable: _Frame(_Step.SIZE, _SIZE + _CLOSE, executable=executable) for executable in (False, True)
}
_TARGET: Final = _Frame(_Step.TARGET, _WORD + _CLOSE, MAX_TARGET, _WORD)
_MAGIC: Final = _fixed(_Step.MAGIC, NAR_MAGIC, limit=len(NAR_MAGIC))


_CONTENTS: Final = _Frame(_Step.CONTENTS, 0)


def _directory(depth: int) -> _Frame:
    listing = _Listing()
    name = _Frame(_Step.NAME, _WORD, MAX_NAME, _WORD, listing=listing)
    return _Frame(_Step.DIRECTORY, _WORD, MAX_TAG, _WORD, depth=depth, listing=listing, name=name)


class NarParser:
    """``parseDump``, fed by the caller: :meth:`feed` the bytes :attr:`wanted` asks for, take the entries it answers."""

    def __init__(self) -> None:
        self._buffer = b""
        self._at = 0
        self._base = 0
        """Where :attr:`_buffer` starts in the NAR."""
        self._left = 0
        """The bytes still to come of the file being read."""
        self._stack: list[_Frame] = [*_NODE[0], _MAGIC]
        self.wanted = 0
        """How many bytes :meth:`feed` takes next, at most; 0 once the NAR is complete."""
        self.wanted = self._want()

    def feed(self, data: bytes) -> list[NarEvent]:
        """The entries *data* completes. ``b""`` is the end of the stream, and inside the NAR it raises :exc:`ArchiveEnded`."""
        if not self.wanted or len(data) > self.wanted:
            raise ValueError(f"the parser takes {self.wanted} bytes, not {len(data)}")
        if not data:
            self.wanted = 0
            raise ArchiveEnded("unexpected end of the archive")
        self._base += self._at
        if self._at < len(self._buffer):
            self._buffer = self._buffer[self._at :] + data
        else:
            self._buffer = data
        self._at = 0
        events: list[NarEvent] = []
        try:
            self._run(events)
        except ArchiveError as error:
            self.wanted = 0
            error.events = tuple(events)
            raise
        except BaseException:
            self.wanted = 0
            raise
        self.wanted = self._want()
        return events

    def _want(self) -> int:
        """The fewest bytes the rest of a valid NAR holds, less what is held: never past the end, at most
        :data:`MAX_WANTED`."""
        stack = self._stack
        if not stack:
            return 0
        held = len(self._buffer) - self._at
        top = stack[-1]
        total = self._left if top is _CONTENTS else top.least
        if total - held >= MAX_WANTED:
            # Inside a large file: the walk below would only confirm the cap.
            return MAX_WANTED
        if top.shortest and held >= _SIZE:
            # The word's length is in: the word itself, and what the step owes past its shortest word.
            (size,) = _U64.unpack_from(self._buffer, self._at)
            total = _SIZE + size + (-size % 8) + top.least - top.shortest
        for frame in reversed(stack[:-1]):
            if total - held >= MAX_WANTED:
                break
            total += frame.least
        wanted = min(total - held, MAX_WANTED)
        if wanted < 1:
            # `_run` stops only on a step the buffer cannot finish, so the top step always wants more.
            raise RuntimeError(f"the parser holds {held} bytes and wants none, at {top.step}")
        return wanted

    def _run(self, events: list[NarEvent]) -> None:
        self._at = self._steps(events, self._at)

    def _steps(self, events: list[NarEvent], at: int) -> int:  # noqa: C901, PLR0912, PLR0915 -- one branch per step
        stack = self._stack
        buffer = self._buffer
        length = len(buffer)
        unpack = _U64.unpack_from
        while stack:
            frame = stack[-1]
            step = frame.step
            if frame.shortest:
                # A word: its length, the bytes, and zero padding to 8 (`readString`, `serialise.cc`).
                if step is _Step.OPEN and frame.depth >= MAX_DEPTH:
                    raise BadArchive(f"NAR directory nesting exceeds maximum depth of {MAX_DEPTH}")
                if length - at < _SIZE:
                    return at
                (size,) = unpack(buffer, at)
                start = at + _SIZE
                end = start + size + (-size % 8)
                if size > frame.limit:
                    # A length past the limit raises before the bytes are read, as `readString` does.
                    if step is not _Step.MAGIC:
                        raise ArchiveError("string is too long")
                    # `parseDump` catches a `SerialisationError` of the magic word alone (`archive.cc:282`).
                    raise BadArchive("input doesn't look like a Nix archive")
                if length < end:
                    return at
                if end - start != size and buffer[start + size : end].strip(b"\0"):
                    if step is _Step.MAGIC:
                        raise BadArchive("input doesn't look like a Nix archive")
                    # `readPadding` (`serialise.cc`), not `badArchive`: no "bad archive:".
                    raise ArchiveError("non-zero padding")
                at = end
                word = buffer[start : start + size]
                stack.pop()
                if step is _Step.TAG or step is _Step.OPEN or step is _Step.TYPE:
                    if word != frame.tag:
                        raise BadArchive(f"expected tag '{frame.tag.decode()}', got '{text(word)}'")
                else:
                    self._word(frame, word, events)
                continue
            if step is _Step.CONTENTS:
                held = length - at
                if not held:
                    return at
                take = min(self._left, held)
                for start in range(at, at + take, CHUNK):
                    events.append(Contents(buffer[start : min(start + CHUNK, at + take)]))
                at += take
                self._left -= take
                if self._left:
                    return at
                stack.pop()
                continue
            if step is _Step.END:
                stack.pop()
                events.append(_END)
                continue
            if step is _Step.SIZE:
                if length - at < _SIZE:
                    return at
                (size,) = unpack(buffer, at)
                at += _SIZE
                stack.pop()
                events.append(Regular(executable=frame.executable, size=size, offset=self._base + at))
                stack.append(_END_FRAME)
                stack.append(_TAG[b")"])
                stack.append(_PADDING[-size % 8])
                if size:
                    self._left = size
                    stack.append(_CONTENTS)
                continue
            if step is _Step.PADDING:
                pad = frame.least
                if length - at < pad:
                    return at
                if buffer[at : at + pad].strip(b"\0"):
                    # `readPadding` (`serialise.cc`), not `badArchive`: no "bad archive:".
                    raise ArchiveError("non-zero padding")
                at += pad
                stack.pop()
                continue
            raise TypeError(f"the parser has no step {step}")
        return at

    def _word(self, frame: _Frame, word: bytes, events: list[NarEvent]) -> None:  # noqa: C901, PLR0912 -- one branch per step
        """What a word other than a fixed tag means where *frame* reads it."""
        stack = self._stack
        step = frame.step
        if step is _Step.DIRECTORY:
            if word == b")":
                events.append(_END)
                return
            if word != b"entry":
                raise BadArchive(f"expected tag 'entry' or ')', got '{text(word)}'")
            if frame.name is None:
                raise TypeError("a directory with no name step")
            # The directory reads its next word after the entry's `)`.
            stack.append(frame)
            stack.append(_TAG[b")"])
            stack.extend(_NODE[frame.depth + 1])
            stack.append(_TAG[b"node"])
            stack.append(frame.name)
            stack.append(_TAG[b"name"])
            stack.append(_TAG[b"("])
        elif step is _Step.NAME:
            if word in (b"", b".", b"..") or b"/" in word or b"\0" in word:
                raise BadArchive(f"NAR contains invalid file name '{text(word)}': {_name_fault(word)}")
            listing = frame.listing
            if listing is None:
                raise TypeError("a name outside a directory")
            if word <= listing.previous:
                raise BadArchive("NAR directory is not sorted")
            listing.previous = word
            events.append(Entry(word))
        elif step is _Step.KIND:
            if word == b"regular":
                stack.append(_REGULAR)
            elif word == b"directory":
                events.append(_DIRECTORY)
                stack.append(_directory(frame.depth))
            elif word == b"symlink":
                stack.append(_TARGET)
                stack.append(_TAG[b"target"])
            else:
                raise BadArchive(f"unknown file type '{text(word)}'")
        elif step is _Step.REGULAR:
            if word == b"executable":
                stack.append(_CONTENTS_TAG)
                stack.append(_EXECUTABLE)
            elif word == b"contents":
                stack.append(_SIZE_FRAME[False])
            else:
                raise BadArchive(f"expected tag 'contents', got '{text(word)}'")
        elif step is _Step.EXECUTABLE:
            if word:
                raise BadArchive("executable marker has non-empty value")
        elif step is _Step.CONTENTS_TAG:
            if word != b"contents":
                raise BadArchive(f"expected tag 'contents', got '{text(word)}'")
            stack.append(_SIZE_FRAME[True])
        elif step is _Step.TARGET:
            if not word or b"\0" in word:
                raise BadArchive("NAR contains invalid symlink target")
            events.append(Symlink(word))
            stack.append(_END_FRAME)
            stack.append(_TAG[b")"])
        elif step is _Step.MAGIC:
            if word != NAR_MAGIC:
                raise BadArchive("input doesn't look like a Nix archive")
        else:
            raise TypeError(f"the parser has no step {step}")


def parse_nar(read: Callable[[int], bytes]) -> Iterator[NarEvent]:
    """The entries of the NAR that *read* gives; it reads no byte past the NAR's end."""
    parser = NarParser()
    while parser.wanted:
        try:
            events = parser.feed(read(parser.wanted))
        except ArchiveError as error:
            yield from error.events
            raise
        yield from events
