"""The checks ``addToStore`` makes of an added path (``local-store.cc:1080-1110``), from its NAR's bytes alone.

A store with no files on disk still checks every add (nixidae/nixidae#1843). :class:`NarCheck` takes the bytes as they
arrive and answers what the on-disk add answers: the NAR grammar, the NAR hash and size, and the content
address, in Nix's words and order. It also keeps a ``.drv`` file's bytes, which registration parses.

The on-disk add (:func:`add.stage_into_place`) raises the same refusals through :func:`refuse_nar` and :func:`refuse_ca`.
"""

from __future__ import annotations

import base64
import hashlib
from dataclasses import dataclass, field
from enum import IntEnum
from typing import TYPE_CHECKING, Final

import anyio.to_thread

from .content_address import ContentAddress, Method, is_content_addressed, new_hash, parse_any_sha256
from .errors import PynixdError
from .hintfmt import magenta
from .nar_parse import ArchiveError, Contents, Directory, End, Entry, NarEvent, NarParser, Regular, Symlink
from .utils import nix32_encode

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from nix_daemon_protocol.valid_path_info import ValidPathInfo

    from .content_address import Hasher
    from .source import Source

CHECK_READ: Final = 64 * 1024
"""What :func:`check_source` reads at once: each read is one hop to a worker thread."""


class AddError(PynixdError):
    """Nix refuses this import, and the message is Nix's."""


class HashModulo:
    """``HashModuloSink`` (``references.cc:104``): a hash with each self-reference zeroed, then ``|<offset>`` per match.

    ``RewritingSink`` keeps the last ``len - 1`` bytes back, so a match across two
    pieces is found; matches never overlap, since zeros are not Nix32.

    NIX-DEFECT (#23): Nix 2.34's ``RewritingSink::operator()`` calls ``rewriteStrings(s, rewrites)`` without its
    ``matches`` (``references.cc:77`` of 2.34), so ``HashModuloSink::finish`` hashes no offset. A tree with its
    self-references zeroed and one where they are already zeros then share a hash, which the offsets exist to
    prevent. Nix 2.35 records them. Without *positions* pynixd copies 2.34, so a 2.34 store's outputs land
    where its own Nix puts them and its imports pass its own check. Fixed upstream since 2.35.
    """

    def __init__(self, algo: str, modulus: bytes, *, positions: bool = True) -> None:
        self._positions = positions
        self._hash = new_hash(algo)
        self._modulus = modulus
        self._zero = b"\0" * len(modulus)
        self._prev = b""
        self._pos = 0
        self._matches: list[int] = []

    def update(self, data: bytes) -> None:
        s = bytearray(self._prev + data)
        j = s.find(self._modulus)
        while j >= 0:
            self._matches.append(self._pos + j)
            s[j : j + len(self._modulus)] = self._zero
            j = s.find(self._modulus, j)
        keep = len(self._modulus) - 1
        self._prev = bytes(s[len(s) - keep :]) if len(s) > keep else bytes(s)
        consumed = len(s) - len(self._prev)
        self._pos += consumed
        self._hash.update(s[:consumed])

    def finish(self) -> bytes:
        self._pos += len(self._prev)
        self._hash.update(self._prev)
        self._prev = b""
        for pos in sorted(set(self._matches)) if self._positions else ():
            self._hash.update(f"|{pos}".encode())
        return self._hash.digest()


class GitMode(IntEnum):
    """``git::Mode`` (``git.hh``): the raw mode of a tree entry."""

    DIRECTORY = 0o40000
    REGULAR = 0o100644
    EXECUTABLE = 0o100755
    SYMLINK = 0o120000


def git_blob_prefix(size: int) -> bytes:
    """``git::dumpBlobPrefix``: the header of a blob of *size* bytes."""
    return b"blob %d\0" % size


def git_tree(entries: Iterable[tuple[bytes, int, bytes]]) -> bytes:
    """``git::dumpTree``: the tree object of (name, mode, digest) entries.

    Entries sort by name as bytes, a directory's name with a trailing ``/``.
    """
    keyed = sorted(
        (name + b"/" if mode == GitMode.DIRECTORY else name, name, mode, digest) for name, mode, digest in entries
    )
    body = b"".join(b"%o %s\0" % (mode, name) + digest for _, name, mode, digest in keyed)
    return b"tree %d\0" % len(body) + body


def sri(digest: bytes) -> str:
    return "sha256-" + base64.b64encode(digest).decode()


def refuse_nar(path: str, expected: bytes, got: bytes, size: int, nar_size: int) -> None:
    """The hash, then the size, as ``addToStore`` compares them (``local-store.cc:1087-1095``)."""
    if got != expected:
        raise AddError(
            f"hash mismatch importing path '{magenta(path)}';\n"
            f"  specified: {magenta(sri(expected))}\n  got:       {magenta(sri(got))}"
        )
    if size != nar_size:
        raise AddError(
            f"size mismatch importing path '{magenta(path)}';\n"
            f"  specified: {magenta(nar_size)}\n  got:       {magenta(size)}"
        )


def refuse_ca(path: str, specified: ContentAddress, actual: bytes) -> None:
    """``addToStore``'s content address check (``local-store.cc:1099-1108``)."""
    if actual != specified.digest:
        raise AddError(
            f"ca hash mismatch importing path '{magenta(path)}';\n"
            f"  specified: {magenta(f'{specified.algo}:{nix32_encode(specified.digest)}')}\n"
            f"  got:       {magenta(f'{specified.algo}:{nix32_encode(actual)}')}"
        )


def addressed_by_nar_hash(info: ValidPathInfo, nar_hash: bytes) -> bool:
    """Whether the content address of *info* is its plain NAR hash, *nar_hash*: then nothing in it is zeroed.

    ``addToStore`` always hashes with the path's own hash part zeroed (``local-store.cc:1059``), which takes
    :class:`HashModulo` and the GIL. The two hashes differ only for files that have that hash part. They cannot have it
    when the address is their plain hash and gives the path: the path would be in its own hash. So the native hash of
    the files answers. A source of 719 MB four times at once: 10.0 s with :class:`HashModulo`, 0.7 s with it
    (nixidae/nixidae#2513).
    """
    if not info.info.ca:
        return False
    address = ContentAddress.parse(str(info.info.ca))
    if address.method is not Method.NAR or address.algo != "sha256" or address.digest != nar_hash:
        return False
    path = str(info.path)
    references = [str(reference) for reference in info.info.references]
    return is_content_addressed(path, str(info.info.ca), references, path.rsplit("/", 1)[0])


@dataclass(frozen=True, slots=True)
class NarChecked:
    """A NAR that passed every check."""

    drv: bytes | None
    """The file's bytes, when the path is a ``.drv`` whose NAR holds one file."""


@dataclass(slots=True)
class _GitNode:
    mode: GitMode
    hasher: Hasher | None = None
    entries: list[tuple[bytes, int, bytes]] = field(default_factory=list)
    name: bytes = b""
    """The name the next child takes in this directory."""


class _GitHash:
    """``git::dumpHash`` (``libutil/git.cc:314``) of the tree the entries describe."""

    def __init__(self, algo: str) -> None:
        self._algo = algo
        self._open: list[_GitNode] = []
        self.digest: bytes | None = None

    def take(self, event: NarEvent) -> None:
        match event:
            case Directory():
                self._open.append(_GitNode(GitMode.DIRECTORY))
            case Entry(name=name):
                self._open[-1].name = name
            case Regular(executable=executable, size=size):
                hasher = new_hash(self._algo)
                hasher.update(git_blob_prefix(size))
                self._open.append(_GitNode(GitMode.EXECUTABLE if executable else GitMode.REGULAR, hasher))
            case Contents(data=data):
                file = self._open[-1].hasher
                if file is None:
                    raise TypeError("contents outside a file")
                file.update(data)
            case Symlink(target=target):
                hasher = new_hash(self._algo)
                hasher.update(git_blob_prefix(len(target)) + target)
                self._open.append(_GitNode(GitMode.SYMLINK, hasher))
            case End():
                node = self._open.pop()
                if node.hasher is None:
                    hasher = new_hash(self._algo)
                    hasher.update(git_tree(node.entries))
                    digest = hasher.digest()
                else:
                    digest = node.hasher.digest()
                if self._open:
                    parent = self._open[-1]
                    parent.entries.append((parent.name, node.mode, digest))
                else:
                    self.digest = digest


class NarCheck:
    """``addToStore``'s checks of *info*'s NAR, fed its bytes: :meth:`feed` each piece, then :meth:`finish`.

    *positions* is the store's :attr:`hashes_self_reference_positions`. *observe* sees each entry with an offset in the
    NAR: for a :class:`Regular`, where its contents start; for any other entry, the bytes taken so far.
    """

    def __init__(
        self, info: ValidPathInfo, *, positions: bool, observe: Callable[[NarEvent, int], None] | None = None
    ) -> None:
        self._info = info
        self._observe = observe
        self._path = str(info.path)
        self._parser = NarParser()
        self._sha256 = hashlib.sha256()
        self.size = 0
        """The bytes of the NAR taken so far."""
        self._ca = ContentAddress.parse(str(info.info.ca)) if info.info.ca else None
        self._modulo: HashModulo | None = None
        self._git: _GitHash | None = None
        if self._ca is not None:
            if self._ca.method is Method.GIT:
                self._git = _GitHash(self._ca.algo)
            elif self._ca.method in (Method.NAR, Method.FLAT, Method.TEXT):
                hash_part = self._path.rsplit("/", 1)[-1][:32]
                self._modulo = HashModulo(self._ca.algo, hash_part.encode(), positions=positions)
        self._root: NarEvent | None = None
        self._drv: bytearray | None = bytearray() if self._path.endswith(".drv") else None

    @property
    def complete(self) -> bool:
        """Whether the NAR's last byte is taken."""
        return self._parser.wanted == 0

    @property
    def path(self) -> str:
        return self._path

    @property
    def wanted(self) -> int:
        """The most bytes that belong to the NAR at this point: a read of this many stays inside it."""
        return self._parser.wanted

    def feed(self, data: bytes) -> int:
        """Take *data* up to the NAR's end; how many bytes it took. ``b""`` is the end of the stream."""
        if self.complete:
            return 0
        if not data:
            self._parse(b"")
            return 0
        taken = 0
        while taken < len(data) and not self.complete:
            piece = data[taken : taken + self._parser.wanted]
            self._sha256.update(piece)
            self.size += len(piece)
            if self._modulo is not None and self._ca is not None and self._ca.method is Method.NAR:
                self._modulo.update(piece)
            self._parse(piece)
            taken += len(piece)
        return taken

    def _parse(self, piece: bytes) -> None:
        try:
            events = self._parser.feed(piece)
        except ArchiveError as error:
            # The entries before the error first: the git hash or a FUSE listing may refuse one of them.
            self._take(error.events)
            raise AddError(str(error)) from error
        self._take(events)

    def _take(self, events: Iterable[NarEvent]) -> None:
        for event in events:
            if self._observe is not None:
                # One feed carries many words: only the parser knows where a file's contents start.
                self._observe(event, event.offset if isinstance(event, Regular) else self.size)
            if self._root is None:
                self._root = event
            if self._git is not None:
                self._git.take(event)
            if isinstance(event, Contents) and isinstance(self._root, Regular):
                if self._modulo is not None and self._ca is not None and self._ca.method is not Method.NAR:
                    self._modulo.update(event.data)
                if self._drv is not None:
                    self._drv += event.data

    def finish(self) -> NarChecked:
        """The verdict: :exc:`AddError` in Nix's words, or what registration needs of the NAR."""
        if not self.complete:
            raise AddError("unexpected end of the archive")
        expected = parse_any_sha256(str(self._info.info.nar_hash))
        refuse_nar(self._path, expected, self._sha256.digest(), self.size, self._info.info.nar_size)
        if self._ca is not None:
            refuse_ca(self._path, self._ca, self._ca_digest(self._ca))
        regular = isinstance(self._root, Regular)
        return NarChecked(drv=bytes(self._drv) if self._drv is not None and regular else None)

    def _ca_digest(self, ca: ContentAddress) -> bytes:
        if self._git is not None:
            if self._git.digest is None:
                raise TypeError("a complete NAR left its Git tree open")
            return self._git.digest
        if self._modulo is None:
            raise AddError(f"pynixd does not hash the content address method '{ca.method}'")
        if ca.method is not Method.NAR and not isinstance(self._root, Regular):
            raise AddError(f"file '{magenta(self._path)}' is not a regular file")
        return self._modulo.finish()


class CheckedSource:
    """*source* fed through *check*: the read that would give the NAR's last byte raises first, when it refuses.

    A bucket keys the NAR object by the claimed NAR hash and commits it (one PUT, ``CompleteMultipartUpload``) once
    its source ends. A refusal after that commit would leave a bad stream in place of a good object that other
    paths share. So the refusal comes before the last byte. Past the claimed size the source gives ``b""``.
    """

    def __init__(self, source: Source, check: NarCheck, nar_size: int) -> None:
        self._source = source
        self._check = check
        self._left = nar_size
        self._nar_size = nar_size
        self.checked: NarChecked | None = None
        """The verdict, once the whole NAR passed."""

    async def read(self, n: int) -> bytes:
        if not self._left:
            if self.checked is None:
                raise AddError(
                    f"the NAR of '{magenta(self._check.path)}' goes on past its size {magenta(self._nar_size)}"
                )
            return b""
        data = await self._source.read(min(n, self._left))
        # The hash and the parse of a read run on a worker thread: a NAR of gigabytes would hold the loop.
        taken = await anyio.to_thread.run_sync(self._check.feed, data)
        self._left -= len(data)
        if not self._left and not self._check.complete:
            raise AddError(f"the NAR of '{magenta(self._check.path)}' goes on past its size {magenta(self._nar_size)}")
        if self._check.complete:
            self.checked = self._check.finish()
            if taken < len(data):
                raise TypeError(f"a NAR of {taken} bytes passed the claimed size {self._nar_size}")
        return data

    async def skip(self, n: int) -> None:
        while n:
            data = await self.read(n)
            if not data:
                raise EOFError(f"the source ended, {n} more bytes to skip")
            n -= len(data)


async def check_source(info: ValidPathInfo, source: Source, *, positions: bool) -> NarChecked:
    """*info*'s NAR read from *source* and checked, with nothing written; no byte past the NAR's end is read.

    A store that holds the NAR object already still reads the stream a client sends, and refuses it as the
    add to a store directory would (nixidae/nixidae#1843).
    """
    reader = CheckedSource(source, NarCheck(info, positions=positions), info.info.nar_size)
    while reader.checked is None:
        await reader.read(CHECK_READ)
    return reader.checked
