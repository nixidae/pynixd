"""NAR to and from the file system, streamed, as Nix's ``archive.cc`` does.

:func:`dump_path` is ``SourceAccessor::dumpPath`` (``archive.cc:44``): entries sorted
by their bytes, ``executable`` when the owner may execute a regular file, and
nothing else of the metadata. :func:`restore_path` is ``parseDump`` into a
``RestoreSink`` (``archive.cc:177``, ``fs-sink.cc:146-328``): it checks the grammar
as Nix does, creates every file with ``O_EXCL``, and gives an executable file
all three execute bits. Neither holds a whole NAR or a whole file in memory.

Both are synchronous: the work is file system calls. An async caller runs
them on a worker thread. ``nar.py`` holds the in-memory tree, for test NARs.

``use-case-hack`` (``archive.cc:23``) is one setting of the process, as in Nix,
because the Nix in this process applies it through its own global: the two
must agree on each name. On a case-insensitive file system, a restore gives
a name that equals an earlier one under ``strcasecmp`` the suffix
``~nix~case~hack~N``, and a dump removes it again.
"""

from __future__ import annotations

import errno
import fcntl
import hashlib
import os
import stat
import struct
import sys
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, BinaryIO, Final

from .nar_parse import (
    MAX_DEPTH as MAX_DEPTH,
    NAR_MAGIC as NAR_MAGIC,
    ArchiveEnded as ArchiveEnded,
    ArchiveError as ArchiveError,
    BadArchive as BadArchive,
    Contents,
    Directory,
    End,
    Entry,
    Regular,
    Symlink,
    parse_nar,
    text as _text,
)
from .utils import nix32_encode

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterable
    from pathlib import Path

_CHUNK = 64 * 1024
"""Bytes per read of a file and per piece of the stream."""


CASE_HACK_SUFFIX = b"~nix~case~hack~"
"""``caseHackSuffix``, ``archive.hh:83``."""


@dataclass(slots=True)
class ArchiveSettings:
    """:class:`ArchiveSettings` (``archive.cc:17``). The engine sets it from the store's Nix settings."""

    use_case_hack: bool = sys.platform == "darwin"


archive_settings = ArchiveSettings()


def _string(data: bytes) -> bytes:
    """One NAR string: its length, the bytes, and zero padding to 8."""
    return struct.pack("<Q", len(data)) + data + b"\0" * (-len(data) % 8)


def dump_path(path: Path) -> Generator[bytes]:
    """The NAR of *path*, in pieces of about 64 KiB."""
    out = bytearray(_string(NAR_MAGIC))

    def flush() -> Generator[bytes]:
        if out:
            yield bytes(out)
            out.clear()

    def node(at: bytes, depth: int) -> Generator[bytes]:
        if depth >= MAX_DEPTH:
            raise ValueError(f"path '{os.fsdecode(at)}' exceeds maximum NAR directory depth of {MAX_DEPTH}")
        st = os.lstat(at)
        out.extend(_string(b"(") + _string(b"type"))
        if stat.S_ISREG(st.st_mode):
            out.extend(_string(b"regular"))
            if st.st_mode & stat.S_IXUSR:
                out.extend(_string(b"executable") + _string(b""))
            yield from contents(at)
        elif stat.S_ISDIR(st.st_mode):
            out.extend(_string(b"directory"))
            for name, on_disk in sorted(nar_names(at).items()):
                out.extend(_string(b"entry") + _string(b"(") + _string(b"name") + _string(name) + _string(b"node"))
                yield from node(os.path.join(at, on_disk), depth + 1)
                out.extend(_string(b")"))
        elif stat.S_ISLNK(st.st_mode):
            out.extend(_string(b"symlink") + _string(b"target") + _string(os.readlink(at)))
        else:
            raise ValueError(f"file '{os.fsdecode(at)}' has an unsupported type")
        out.extend(_string(b")"))
        if len(out) >= _CHUNK:
            yield from flush()

    def contents(at: bytes) -> Generator[bytes]:
        with open(at, "rb") as file:
            size = os.fstat(file.fileno()).st_size
            out.extend(_string(b"contents") + struct.pack("<Q", size))
            yield from flush()
            left = size
            while left:
                chunk = file.read(min(_CHUNK, left))
                if not chunk:
                    raise ValueError(f"file '{os.fsdecode(at)}' shrank while it was read")
                left -= len(chunk)
                yield chunk
        out.extend(b"\0" * (-size % 8))

    yield from node(os.fsencode(path), 0)
    yield from flush()


_UNHACKED_INVALID: Final = {b"": "cannot be empty", b".": "cannot be '.'", b"..": "cannot be '..'"}
"""What removing the suffix alone can leave, with ``BadFilename::describe``'s words (``filename.cc``)."""


def nar_names(at: bytes) -> dict[bytes, bytes]:
    """Each entry of the directory *at* by its NAR name, to its name on disk (``archive.cc:86-101``)."""
    names = os.listdir(at)
    if not archive_settings.use_case_hack:
        return {name: name for name in names}
    unhacked: dict[bytes, bytes] = {}
    for on_disk in names:
        name = on_disk.split(CASE_HACK_SUFFIX, 1)[0]
        if (why := _UNHACKED_INVALID.get(name)) is not None:
            raise ValueError(f"invalid file name '{_text(name)}': {why}")
        if name in unhacked:
            raise ValueError(
                f"file name collision between '{os.fsdecode(os.path.join(at, unhacked[name]))}' "
                f"and '{os.fsdecode(os.path.join(at, on_disk))}'"
            )
        unhacked[name] = on_disk
    return unhacked


def nar_sha256(path: Path) -> hashlib._Hash:
    """The SHA-256 of *path*'s NAR, as ``hashPath(..., NixArchive, SHA256)`` of Nix computes it.

    ``optimiseStore`` reads it in Nix32 (``.links`` entry names) and ``verifyStore``
    in Base16 (the ``narHash`` column), so the caller takes the digest in the
    form it needs.
    """
    digest = hashlib.sha256()
    for piece in dump_path(path):
        digest.update(piece)
    return digest


INLINE_LINK_LIMIT: Final = 64 * 1024
"""The largest file a restore holds in memory to look up in ``.links`` before it writes a byte.

On dynhetz 98% of the duplicate copies under ``.links`` are this size or smaller (nixidae/nixidae#1937)."""


@dataclass(slots=True)
class InlineLinks:
    """What a restore into a store with ``auto-optimise-store`` did about ``.links``.

    A file of at most :data:`INLINE_LINK_LIMIT` bytes and a symlink are looked up in *links_dir* before they are
    created: a hit becomes a hard link to the entry, and its bytes are never written. Every other file is
    hashed as it is written, and :attr:`missed` keeps its link name, so the placement links it without reading it
    again. A restore only reads ``.links``: it runs before the NAR hash is checked, and an entry a failed
    import made would have no store file for a collection to find it by.
    """

    links_dir: bytes
    missed: dict[bytes, str] = field(default_factory=dict)
    """Each created file or symlink, by its path below the restored root (``b""`` for the root), to its link name."""
    hits: int = 0
    hit_bytes: int = 0


def restore_path(dest: Path, read: Callable[[int], bytes], links: InlineLinks | None = None) -> None:
    """Unpack the NAR that *read* gives into *dest*, which must not exist.

    ``RestoreSink`` (``fs-sink.cc:146-328``) over :mod:`nar_parse`'s entries. It reads no byte past the NAR's end.
    With *links* it shares content with ``.links`` as :class:`InlineLinks` says.
    """
    at = os.fsencode(dest)
    root_length = len(at)
    # Each node still open: a directory, a file being written, a file held for a `.links` lookup, or a
    # symbolic link (`None`).
    open_nodes: list[_OpenDirectory | BinaryIO | _HashedFile | _HeldFile | None] = []
    # The small files and symlinks of this NAR by link name: a later copy is a hard link to the first.
    held_names: dict[str, bytes] = {}
    try:
        for event in parse_nar(read):
            match event:
                case Directory():
                    os.mkdir(at, 0o777)
                    open_nodes.append(_OpenDirectory(at))
                case Entry(name=name):
                    directory = open_nodes[-1]
                    if not isinstance(directory, _OpenDirectory):
                        raise TypeError(f"an entry outside a directory: {event!r}")
                    if archive_settings.use_case_hack:
                        name = _case_hacked(name, directory.seen)
                    at = os.path.join(directory.path, name)
                case Regular(executable=executable, size=size):
                    if links is None:
                        open_nodes.append(create_file(at, executable=executable))
                    elif size <= INLINE_LINK_LIMIT:
                        open_nodes.append(_HeldFile(at, executable, size))
                    else:
                        created = create_file(at, executable=executable)
                        open_nodes.append(_HashedFile(at, created, file_hasher(executable, size), size))
                case Contents(data=data):
                    file = open_nodes[-1]
                    if file is None or isinstance(file, _OpenDirectory):
                        raise TypeError(f"contents outside a file: {event!r}")
                    file.write(data)
                case Symlink(target=target):
                    if links is None:
                        os.symlink(target, at)
                    else:
                        _place_held(at, symlink_name(target), len(target), links, held_names, root_length, target)
                    open_nodes.append(None)
                case End():
                    node = open_nodes.pop()
                    if isinstance(node, _HeldFile):
                        if links is None:
                            raise TypeError("a held file without `.links`")
                        link = _file_name(node.executable, node.size, node.pieces)
                        _place_held(node.at, link, node.size, links, held_names, root_length, node)
                    elif isinstance(node, _HashedFile):
                        node.file.close()
                        if links is None:
                            raise TypeError("a hashed file without `.links`")
                        node.hasher.update(file_trailer(node.size))
                        links.missed[node.at[root_length:]] = nix32_encode(node.hasher.digest())
                    elif node is not None and not isinstance(node, _OpenDirectory):
                        node.close()
    finally:
        for node in open_nodes:
            if isinstance(node, _HashedFile):
                node.file.close()
            elif node is not None and not isinstance(node, (_OpenDirectory, _HeldFile)):
                node.close()


@dataclass(slots=True)
class _HeldFile:
    at: bytes
    executable: bool
    size: int
    pieces: list[bytes] = field(default_factory=list)

    def write(self, data: bytes) -> None:
        self.pieces.append(data)


@dataclass(slots=True)
class _HashedFile:
    at: bytes
    file: BinaryIO
    hasher: hashlib._Hash
    size: int

    def write(self, data: bytes) -> None:
        self.file.write(data)
        self.hasher.update(data)


_REGULAR_HEAD: Final = b"".join(map(_string, (NAR_MAGIC, b"(", b"type", b"regular")))
_EXECUTABLE: Final = _string(b"executable") + _string(b"")
_CONTENTS: Final = _string(b"contents")
_CLOSE: Final = _string(b")")
_SYMLINK_HEAD: Final = b"".join(map(_string, (NAR_MAGIC, b"(", b"type", b"symlink", b"target")))


def file_hasher(executable: bool, size: int) -> hashlib._Hash:
    """SHA-256 over the single-file NAR of a file, up to its first byte: what :func:`optimise.link_name` hashes."""
    return hashlib.sha256(_REGULAR_HEAD + (_EXECUTABLE if executable else b"") + _CONTENTS + struct.pack("<Q", size))


def file_trailer(size: int) -> bytes:
    """What :func:`file_hasher` takes after the file's *size* bytes, to end the single-file NAR."""
    return b"\0" * (-size % 8) + _CLOSE


def _file_name(executable: bool, size: int, pieces: Iterable[bytes]) -> str:
    hasher = file_hasher(executable, size)
    for piece in pieces:
        hasher.update(piece)
    hasher.update(file_trailer(size))
    return nix32_encode(hasher.digest())


def symlink_name(target: bytes) -> str:
    """The ``.links`` name of a symlink to *target*."""
    return nix32_encode(hashlib.sha256(_SYMLINK_HEAD + _string(target) + _CLOSE).digest())


_HIT_REFUSED: Final = frozenset({errno.ENOENT, errno.EMLINK, errno.ENOSPC})
"""Why a hard link to a ``.links`` entry fails and the restore writes the bytes instead: a collector removed the
entry, the entry holds the most links the file system allows (empty files reach it), or the directory is full."""


def _place_held(  # noqa: PLR0913 -- one node's coordinates and the restore's state
    at: bytes,
    name: str,
    size: int,
    links: InlineLinks,
    held_names: dict[str, bytes],
    root_length: int,
    content: _HeldFile | bytes,
) -> None:
    """A small file or symlink: a hard link to its ``.links`` entry or to its first copy in this NAR, else created."""
    is_symlink = isinstance(content, bytes)
    entry = os.path.join(links.links_dir, name.encode())
    try:
        st = os.lstat(entry)
    except FileNotFoundError:
        st = None
    # A wrong size or type is a corrupt entry; the placement replaces it (`optimise_path`).
    if st is not None and st.st_size == size and stat.S_ISLNK(st.st_mode) == is_symlink and link_entry(entry, at):
        links.hits += 1
        links.hit_bytes += size
        return
    first = held_names.get(name)
    if first is not None and link_entry(first, at):
        return
    if isinstance(content, bytes):
        os.symlink(content, at)
    else:
        with create_file(at, executable=content.executable) as file:
            for piece in content.pieces:
                file.write(piece)
    held_names[name] = at
    links.missed[at[root_length:]] = name


def link_entry(existing: bytes, at: bytes) -> bool:
    """Hard-link *existing* at *at*; ``False`` when the file system refuses the link for a reason
    :data:`_HIT_REFUSED` names, so the caller writes the bytes instead."""
    try:
        os.link(existing, at, follow_symlinks=False)
    except OSError as error:
        if error.errno in _HIT_REFUSED:
            return False
        raise
    return True


@dataclass(slots=True)
class _OpenDirectory:
    path: bytes
    seen: dict[bytes, tuple[bytes, int]] = field(default_factory=dict)
    """``CaseInsensitiveCompare`` (``archive.cc:170``): ``strcasecmp``, which folds ASCII alone, as :meth:`bytes.lower`.
    The key is the folded name, the value the first spelling and its collision count."""


def create_file(at: bytes, *, executable: bool) -> BinaryIO:
    """A new file at *at*, open to write, as ``RestoreSink`` creates it; *executable* gives it every execute bit."""
    # O_EXCL with O_CREAT follows no symlink in the last component (`fs-sink.cc:268`).
    fd = os.open(at, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_CLOEXEC | os.O_NOFOLLOW, 0o666)
    if executable:
        try:
            os.fchmod(fd, os.fstat(fd).st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
        except BaseException:
            os.close(fd)
            raise
    return open(fd, "wb", closefd=True)  # noqa: SIM115 -- `End` closes it


FICLONE: Final = 0x40049409
"""``_IOW(0x94, 9, int)`` from ``linux/fs.h``: the target shares every extent of the source."""

_COPY_REFUSED: Final = frozenset(
    {
        errno.ENOSYS,
        errno.ENOTTY,
        errno.ENOTSUP,
        errno.EOPNOTSUPP,
        errno.EINVAL,
        errno.EBADF,
        errno.EXDEV,
        errno.ETXTBSY,
        errno.EPERM,
        errno.EACCES,
        errno.ENOENT,
    }
)
"""What :func:`os.copy_file_range` answers when it cannot copy these two files at all, before the first byte.

coreutils 9.12 ``is_CLONENOTSUP`` (``copy-file-data.c:92``), plus :data:`errno.ENOENT`, seen over CIFS (``:171``).
:data:`errno.EPERM` is a seccomp filter that refuses the call; a read and a write still work."""

_COPY_CHUNK: Final = 1 << 30
"""coreutils' ``copy_max``, a multiple of every block size."""


def copy_path(src: Path, dest: Path) -> None:
    """What ``restore_path(dest, dump_path(src))`` makes, with each file's bytes copied by the kernel.

    The same file types, modes and symlinks as the restore, so the copy's NAR is the source's.
    A file's bytes go the way coreutils' ``cp --reflink=auto`` takes them: a clone that shares
    the extents, then :func:`os.copy_file_range`, then a read and a write. Measured by
    ``internal.tests.copy-offload`` (310 MB, cold cache, against the NAR stream): btrfs 21% and XFS 37%
    faster with 1% of the space, ext4 12% faster. Blocking: call it from a worker thread.

    With the case hack, the entries go through a NAR, which renames them as a restore does.
    """
    if archive_settings.use_case_hack:
        restore_path(dest, _PieceReader(dump_path(src)))
        return
    _copy(os.fsencode(src), os.fsencode(dest), 0)


class _PieceReader:
    """The ``read`` that :func:`restore_path` takes, over :func:`dump_path`'s pieces."""

    def __init__(self, pieces: Iterable[bytes]) -> None:
        self._pieces = iter(pieces)
        self._piece = memoryview(b"")

    def __call__(self, n: int) -> bytes:
        while not self._piece:
            piece = next(self._pieces, None)
            if piece is None:
                return b""
            self._piece = memoryview(piece)
        data = bytes(self._piece[:n])
        self._piece = self._piece[n:]
        return data


def _copy(src: bytes, dest: bytes, depth: int) -> None:
    if depth >= MAX_DEPTH:
        raise ValueError(f"path '{os.fsdecode(src)}' exceeds maximum NAR directory depth of {MAX_DEPTH}")
    mode = os.lstat(src).st_mode
    if stat.S_ISREG(mode):
        _copy_file(src, dest, executable=bool(mode & stat.S_IXUSR))
    elif stat.S_ISDIR(mode):
        os.mkdir(dest, 0o777)
        for name in os.listdir(src):
            _copy(os.path.join(src, name), os.path.join(dest, name), depth + 1)
    elif stat.S_ISLNK(mode):
        target = os.readlink(src)
        os.symlink(target, dest)
    else:
        raise ValueError(f"file '{os.fsdecode(src)}' has an unsupported type")


def _copy_file(src: bytes, dest: bytes, *, executable: bool) -> None:
    with open(src, "rb") as source:
        # As `_restore_file`: O_EXCL follows no symlink, and the mode is 0666 plus the execute bits.
        fd = os.open(dest, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_CLOEXEC | os.O_NOFOLLOW, 0o666)
        try:
            if executable:
                mode = os.fstat(fd).st_mode
                os.fchmod(fd, mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
            copy_file_data(source.fileno(), fd)
        finally:
            os.close(fd)


def copy_file_data(src_fd: int, dest_fd: int) -> None:
    """Every byte of *src_fd* into the empty *dest_fd*: a clone, else :func:`os.copy_file_range`, else read and write."""
    try:
        fcntl.ioctl(dest_fd, FICLONE, src_fd)
    except OSError as exc:
        # A clone that fails with EIO may leave the target half made (Linux, bugs.gnu.org/60489); every
        # other refusal leaves it empty, and a copy may still work: XFS clones within an allocation group.
        if exc.errno == errno.EIO:
            raise
    else:
        return
    copied = 0
    while True:
        try:
            n = os.copy_file_range(src_fd, dest_fd, _COPY_CHUNK)
        except OSError as exc:
            # EFBIG: a source at its end beside a huge target offset (Linux 6.17, `copy-file-data.c:152`);
            # the read below finds what is left, which is nothing.
            if exc.errno == errno.EFBIG or (copied == 0 and exc.errno in _COPY_REFUSED):
                break
            raise
        if n == 0:
            # 0 at the first call is procfs reporting no data, not an empty file: read it instead.
            if copied == 0:
                break
            return
        copied += n
    while chunk := os.read(src_fd, _CHUNK):
        view = memoryview(chunk)
        while view:
            view = view[os.write(dest_fd, view) :]


def _case_hacked(name: bytes, seen: dict[bytes, tuple[bytes, int]]) -> bytes:
    """*name* as ``parse`` writes it with ``use-case-hack`` (``archive.cc:256-270``)."""
    key = name.lower()
    if key not in seen:
        seen[key] = (name, 0)
        return name
    first, count = seen[key]
    seen[key] = (first, count + 1)
    hacked = name + CASE_HACK_SUFFIX + str(count + 1).encode()
    clash = seen.get(hacked.lower())
    if clash is not None:
        raise BadArchive(
            f"NAR contains file name '{_text(name)}' that collides with case-hacked file name '{_text(clash[0])}'"
        )
    return hacked
