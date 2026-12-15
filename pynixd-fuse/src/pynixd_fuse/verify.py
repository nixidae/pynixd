"""A store path's NAR, checked before any byte of it is served: decompressed, hashed, parsed and written to a file.

`Verifier` is synchronous and holds no loop, so a caller runs each `feed` on a worker thread. The checks are
`NarCheck`'s, the ones `addToStore` makes: the NAR grammar, the signed NAR hash and size, and the content address.
The tree the NAR holds is the one served; the unsigned listing only has to agree with it.
"""

from __future__ import annotations

import bz2
import dataclasses
import lzma
from typing import TYPE_CHECKING, Final, Protocol

import zstandard

from pynixd_store.nar_check import AddError, NarCheck
from pynixd_store.nar_parse import Contents, Directory, End, Entry, NarEvent, Regular, Symlink

from .tree import Kind, Node

if TYPE_CHECKING:
    from collections.abc import Iterator
    from typing import BinaryIO

    from pynixd_store.nar_info import NarInfo

ZSTD_SLICE: Final = 1024
"""Compressed bytes per zstd call. zstandard's `decompressobj` takes no output bound, and an RLE block turns 3 bytes
into 128 KiB, so one call makes at most about 44 MiB, and `Verifier.feed` checks it before the next call."""

PIECE: Final = 256 * 1024
"""The most output one `lzma` or `bz2` call makes."""

_DAMAGED: Final = (lzma.LZMAError, zstandard.ZstdError, OSError, EOFError)
"""What a decoder raises for bytes that do not decode: bz2 raises `OSError`."""


class NarRefused(Exception):
    """The NAR is not the one the signed narinfo names, or the listing does not describe it. Permanent."""


class _Decoder(Protocol):
    def decode(self, data: bytes) -> Iterator[bytes]:
        """The output *data* gives, one bounded piece at a time; a piece may be empty."""
        ...

    def finish(self) -> None:
        """Refuse a stream that stops before its end."""
        ...


class _Plain:
    def decode(self, data: bytes) -> Iterator[bytes]:
        yield data

    def finish(self) -> None:
        pass


class _Bounded:
    """An `lzma` or `bz2` decompressor. One stream; data after it is refused, where Nix's libarchive would read a
    second stream."""

    def __init__(self, decompressor: lzma.LZMADecompressor | bz2.BZ2Decompressor) -> None:
        self._d = decompressor

    def decode(self, data: bytes) -> Iterator[bytes]:
        if self._d.eof:
            if data:
                raise NarRefused("data follows the compressed stream")
            return
        yield self._d.decompress(data, PIECE)
        while not self._d.eof and not self._d.needs_input:
            yield self._d.decompress(b"", PIECE)
        if self._d.eof and self._d.unused_data:
            raise NarRefused("data follows the compressed stream")

    def finish(self) -> None:
        if not self._d.eof:
            raise NarRefused("the compressed stream ends early")


class _Zstd:
    def __init__(self) -> None:
        # Nix writes independent frames (`ZstdMultiFrameCompressionSink`): without `read_across_frames` the NAR
        # ends at the first.
        self._d = zstandard.ZstdDecompressor().decompressobj(read_across_frames=True)

    def decode(self, data: bytes) -> Iterator[bytes]:
        for at in range(0, len(data), ZSTD_SLICE):
            yield self._d.decompress(data[at : at + ZSTD_SLICE])

    def finish(self) -> None:
        # A frame cut short leaves no error here; the NAR grammar refuses the missing bytes.
        pass


def decoder(compression: str) -> _Decoder:
    match compression:
        case "none":
            return _Plain()
        case "xz":
            return _Bounded(lzma.LZMADecompressor(lzma.FORMAT_XZ))
        case "bzip2":
            return _Bounded(bz2.BZ2Decompressor())
        case "zstd":
            return _Zstd()
        case _:
            raise NarRefused(f"cannot decompress a NAR compressed with '{compression}'")


class _Tree:
    """The nodes a NAR's entries describe, in the order `parse_listing` gives them."""

    def __init__(self) -> None:
        self.nodes: list[Node] = []
        self._open: list[dict[bytes, int] | None] = []
        self._name: bytes | None = None

    def take(self, event: NarEvent, offset: int) -> None:
        match event:
            case Directory():
                children: dict[bytes, int] = {}
                self._add(Node(Kind.DIRECTORY, children=children), children)
            case Regular(executable=executable, size=size):
                self._add(Node(Kind.REGULAR, size=size, executable=executable, nar_offset=offset), None)
            case Symlink(target=target):
                self._add(Node(Kind.SYMLINK, size=len(target), target=target), None)
            case Entry(name=name):
                self._name = name
            case End():
                self._open.pop()
            case Contents():
                pass

    def _add(self, node: Node, children: dict[bytes, int] | None) -> None:
        if self._open:
            parent = self._open[-1]
            if parent is None or self._name is None:
                raise TypeError("a NAR node outside a directory entry")
            parent[self._name] = len(self.nodes)
            self._name = None
        self.nodes.append(node)
        self._open.append(children)


def agrees(listed: tuple[Node, ...], nar: tuple[Node, ...]) -> bool:
    """Whether *listed* describes *nar*. A listing may leave out a file's offset."""
    if len(listed) != len(nar):
        return False
    return all(
        claim == (node if claim.nar_offset is not None else dataclasses.replace(node, nar_offset=None))
        for claim, node in zip(listed, nar, strict=True)
    )


class Verifier:
    """*info*'s NAR from its file bytes: `feed` each piece the source gives, then `finish`.

    Each NAR byte goes to *out* once it is parsed and hashed; nothing in *out* is trustworthy before `finish`
    returns.
    """

    def __init__(self, info: NarInfo, out: BinaryIO) -> None:
        self._decoder = decoder(info.compression)
        self._tree = _Tree()
        self._check = NarCheck(info.path_info(), positions=True, observe=self._tree.take)
        self._left = info.nar_size
        self._nar_size = info.nar_size
        self._out = out

    def feed(self, data: bytes) -> None:
        pieces = self._decoder.decode(data)
        while True:
            # Only the decoder's errors mean a bad NAR: a failed write to *out* is no verdict on the cache.
            try:
                piece = next(pieces, None)
            except _DAMAGED as e:
                raise NarRefused(f"the NAR does not decompress: {e}") from e
            if piece is None:
                return
            # `NarCheck.feed(b"")` is the end of the stream; a decoder that needs more input answers `b""`.
            if not piece:
                continue
            if len(piece) > self._left:
                raise NarRefused(f"the NAR goes on past its size {self._nar_size}")
            self._left -= len(piece)
            try:
                taken = self._check.feed(piece)
            except AddError as e:
                raise NarRefused(str(e)) from e
            if taken < len(piece):
                raise NarRefused("data follows the NAR")
            self._out.write(piece)

    def finish(self, listed: tuple[Node, ...]) -> tuple[Node, ...]:
        """The NAR's tree, once every check passes and *listed* agrees with it."""
        self._decoder.finish()
        try:
            self._check.finish()
        except AddError as e:
            raise NarRefused(str(e)) from e
        self._out.flush()
        nodes = tuple(self._tree.nodes)
        if not agrees(listed, nodes):
            raise NarRefused("the listing does not describe the NAR")
        return nodes
