"""``LocalStore::optimiseStore`` (``optimise-store.cc``): deduplicate store files by hard link.

Each regular file (and, on Linux, each symlink) is hashed over its NAR
serialisation. The first file of a hash becomes a link under ``.links``; a later
file of the same hash is replaced by a hard link to it, so identical content
sits on disk once. :func:`optimise_path` is the per-path recursion, so a caller that
adds one path can optimise it alone (Nix's ``optimisePath``, the
``auto-optimise-store`` path).

The algorithm is byte-for-byte Nix's across 2.34 and 2.35; the later version
adds the garbage-collection race guards (a link that a concurrent collector
removes between the hash and the link), which are kept here.
"""

from __future__ import annotations

import contextlib
import errno
import itertools
import os
import random
import stat
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Final

import structlog

from . import native
from .nar_fs import nar_sha256
from .utils import MTIME_STORE, nix32_encode

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence

log = structlog.get_logger(__name__)


@dataclass
class OptimiseStats:
    """What ``optimiseStore`` reports: how many files it linked, and the bytes freed."""

    files_linked: int = 0
    bytes_freed: int = 0
    created: list[tuple[int, str]] = field(default_factory=list)
    """``(inode, name)`` of each ``.links`` entry this run created: a row each of :class:`LinkTables`."""


# `SizeUnit` suffixes (`util.hh:130`): `Base` and `Kilo` both render as `K`.
_SIZE_SUFFIXES = "KKMGTPEZY"


def render_size(value: int) -> str:
    """``renderSize`` (``util.cc:193``): a byte count as Nix's ``printInfo`` prints it, e.g. ``0`` -> ``0.0 KiB``.

    Nix shows at least kibibytes (``renderSizeWithoutUnit`` clamps the power to 1),
    so every value reads as ``%.1f`` of a unit from KiB up. ``optimiseStore`` prints
    it in its summary line (``optimise-store.cc:328``).
    """
    magnitude = abs(value)
    unit = 0
    # `getSizeUnit`: climb units while the integer value is over 1024.
    while magnitude > 1024 and unit < len(_SIZE_SUFFIXES) - 1:
        unit += 1
        magnitude //= 1024
    result = value / (1024 ** max(1, unit))
    return f"{result:.1f} {_SIZE_SUFFIXES[unit]}iB"


class SharedFiles:
    """The ``.links`` files that a pass over paths registered earlier may link to, each on the disk first.

    A recent path can have made the entry, with contents that are not on the disk yet. Such a path is checked after a
    stop of the machine. The older one that now shares its file is not: nothing says that it changed.

    A sync takes 9 ms for a file that was written or linked in the last seconds, and 4 us else, so each is synced once.
    """

    def __init__(self, synced: Iterable[int] = ()) -> None:
        self._synced = set(synced)

    def made(self, inode: int) -> None:
        """The pass made an entry of a file that it found in a path."""
        self._synced.add(inode)

    def sync(self, link_path: Path) -> int | None:
        """The inode of *link_path*, once its contents are on the disk; ``None`` for an entry that is gone."""
        st = _maybe_lstat(link_path)
        if st is None or stat.S_ISLNK(st.st_mode) or st.st_ino in self._synced:
            # A symlink has no contents beside its inode, and no descriptor to sync.
            return None if st is None else st.st_ino
        try:
            fd = os.open(link_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
        except FileNotFoundError:
            return None
        try:
            inode = os.fstat(fd).st_ino
            os.fsync(fd)
        finally:
            os.close(fd)
        self._synced.add(inode)
        return inode


def load_inode_hash(links_dir: Path) -> set[int]:
    """The inodes already linked under ``.links`` (``loadInodeHash``).

    A file whose inode is here is already deduplicated, so the walk skips it.
    """
    seen: set[int] = set()
    with os.scandir(links_dir) as entries:
        for entry in entries:
            seen.add(entry.inode())
    return seen


def _read_directory_ignoring_inodes(path: Path, inode_hash: set[int]) -> list[str]:
    """``readDirectoryIgnoringInodes``: the names under *path*, minus the already-linked ones."""
    names: list[str] = []
    with os.scandir(path) as entries:
        for entry in entries:
            if entry.inode() in inode_hash:
                continue
            names.append(entry.name)
    return names


def link_name(path: Path) -> str:
    """The NAR hash of one file, in Nix32 without a prefix: the name of its ``.links`` entry."""
    return nix32_encode(nar_sha256(path).digest())


def _make_writable(path: Path) -> None:
    os.chmod(path, os.lstat(path).st_mode | stat.S_IWUSR)


def _make_read_only(path: Path) -> None:
    """``canonicaliseTimestampAndPermissions`` for the one directory the link toggled writable."""
    st = os.lstat(path)
    if not stat.S_ISLNK(st.st_mode):
        mode = stat.S_IMODE(st.st_mode)
        is_dir = stat.S_ISDIR(st.st_mode)
        if (mode != 0o444 or is_dir) and mode != 0o555:
            os.chmod(path, 0o444 | (0o111 if (st.st_mode & stat.S_IXUSR or is_dir) else 0))
    if int(st.st_mtime) != MTIME_STORE:
        os.utime(path, ns=(st.st_atime_ns, MTIME_STORE * 1_000_000_000), follow_symlinks=False)


def _temp_link(real_store_dir: Path) -> Path:
    """``makeTempPath(realStoreDir, ".tmp-link")``: a unique name on the store's file system."""
    return real_store_dir / f".tmp-link-{os.getpid()}-{random.getrandbits(32):08x}"


def optimise_path(
    path: Path,
    inode_hash: set[int],
    *,
    real_store_dir: Path,
    links_dir: Path,
    stats: OptimiseStats,
    repair: bool = False,
    shared: SharedFiles | None = None,
) -> None:
    """``LocalStore::optimisePath_``: deduplicate *path* and, when it is a directory, every file under it.

    With *repair* a link whose content hash differs is corrupt too (``optimise-store.cc:169``). *shared* is for a path
    that is registered already.
    """
    st = os.lstat(path)

    if stat.S_ISDIR(st.st_mode):
        for name in _read_directory_ignoring_inodes(path, inode_hash):
            optimise_path(
                path / name,
                inode_hash,
                real_store_dir=real_store_dir,
                links_dir=links_dir,
                stats=stats,
                repair=repair,
                shared=shared,
            )
        return

    if not _linkable(path, st) or _seen(st, inode_hash):
        return

    _share(
        path,
        st,
        link_name(path),
        inode_hash,
        real_store_dir=real_store_dir,
        links_dir=links_dir,
        stats=stats,
        repair=repair,
        shared=shared,
    )


def _linkable(path: Path, st: os.stat_result) -> bool:
    """Whether *path* is a file the pass links: a regular file or a symlink, and not writable."""
    if not stat.S_ISREG(st.st_mode) and not stat.S_ISLNK(st.st_mode):
        return False
    # A writable regular file may be mutated in place (`$fontconfig/var/cache`), so skip it.
    if stat.S_ISREG(st.st_mode) and st.st_mode & stat.S_IWUSR:
        log.warning("optimise_skip_writable", path=str(path))
        return False
    return True


def _seen(st: os.stat_result, inode_hash: set[int]) -> bool:
    return st.st_nlink > 1 and st.st_ino in inode_hash


_BATCH: Final = 4096


def link_names(paths: Sequence[Path], threads: int) -> list[str]:
    """:func:`link_name` of each path, on up to *threads* threads with the GIL released when the extension is built."""
    if (built := native.module) is None:
        return [link_name(path) for path in paths]
    return built.link_names(paths, threads)  # type: ignore[no-any-return]  # the stub types it; the module is Any


def optimise_tree(  # noqa: PLR0913 -- `optimise_path`'s state, and the caller's cancellation
    path: Path,
    *,
    real_store_dir: Path,
    links_dir: Path,
    stats: OptimiseStats,
    threads: int,
    checkpoint: Callable[[], None] | None = None,
    shared: SharedFiles | None = None,
) -> None:
    """:func:`optimise_path` for a fresh output, with a fresh inode set, its files hashed in batches by :func:`link_names`.

    *checkpoint* runs before each batch, and may raise to stop the pass there: between two files, never inside one.
    *shared* as in :func:`optimise_path`.

    The linking stays serial, in the order :func:`optimise_path` takes, so the result is the serial pass's. On the
    1.08M-file Chromium tree (aarch64, XFS) the serial pass took 84 s, 41 s of it hashing (nixidae/nixidae#2153).
    Threads made the whole pass slower (139 to 153 s): the per-file Python work holds the GIL, and each link into
    ``.links`` takes that directory's lock.
    """
    inode_hash: set[int] = set()
    for batch in itertools.batched(_candidates(path, inode_hash), _BATCH, strict=False):
        if checkpoint is not None:
            checkpoint()
        names = link_names([file for file, _st in batch], threads)
        for (file, st), name in zip(batch, names, strict=True):
            # Checked here, not in the walk: the walk runs a batch ahead of the links this loop makes.
            if not _seen(st, inode_hash):
                _share(
                    file,
                    st,
                    name,
                    inode_hash,
                    real_store_dir=real_store_dir,
                    links_dir=links_dir,
                    stats=stats,
                    shared=shared,
                )


def restore_directories(path: Path) -> int:
    """Each directory under *path* that a link cut short left writable, read-only again at the store's mtime.

    :func:`_share` toggles a file's directory writable for the rename. A crash in between leaves it so, and under a
    deferred pass the path is valid by then. Returns how many directories it changed.
    """
    changed = 0
    for directory, _dirs, _files in os.walk(path):
        st = os.lstat(directory)
        if st.st_mode & stat.S_IWUSR or int(st.st_mtime) != MTIME_STORE:
            _make_read_only(Path(directory))
            changed += 1
    return changed


def _candidates(path: Path, inode_hash: set[int]) -> Iterator[tuple[Path, os.stat_result]]:
    st = os.lstat(path)
    if stat.S_ISDIR(st.st_mode):
        for name in _read_directory_ignoring_inodes(path, inode_hash):
            yield from _candidates(path / name, inode_hash)
    elif _linkable(path, st):
        yield path, st


def link_named(
    root: Path, names: Mapping[bytes, str], *, real_store_dir: Path, links_dir: Path, stats: OptimiseStats
) -> None:
    """:func:`optimise_path` for the files under *root* whose link names a restore computed (:class:`nar_fs.InlineLinks`).

    Reads no file: each name is the hash of the bytes the restore wrote.
    """
    inode_hash: set[int] = set()
    base = os.fsencode(root)
    for below, name in names.items():
        path = Path(os.fsdecode(base + below))
        st = os.lstat(path)
        if st.st_ino in inode_hash:
            continue
        _share(path, st, name, inode_hash, real_store_dir=real_store_dir, links_dir=links_dir, stats=stats)


def _share(  # noqa: PLR0913 -- `optimisePath_`'s state, past the hash
    path: Path,
    st: os.stat_result,
    name: str,
    inode_hash: set[int],
    *,
    real_store_dir: Path,
    links_dir: Path,
    stats: OptimiseStats,
    repair: bool = False,
    shared: SharedFiles | None = None,
) -> None:
    """*path*, a file whose link name is *name*: the ``.links`` entry, or a hard link to it."""
    link_path = links_dir / name

    st_link = _maybe_lstat(link_path)
    # A link of the wrong size is corrupt; drop it and re-create. `optimiseStore` repairs nothing (`NoRepair`).
    if st_link is not None and (st.st_size != st_link.st_size or (repair and link_name(link_path) != name)):
        log.warning("optimise_removing_corrupted_link", link=str(link_path))
        _unlink_if_exists(link_path)
        st_link = None

    if st_link is None:
        try:
            os.link(path, link_path, follow_symlinks=False)
            inode_hash.add(st.st_ino)
            stats.created.append((st.st_ino, name))
            if shared is not None:
                shared.made(st.st_ino)
        except FileExistsError:
            # Another process created the link first; use it.
            pass
        except OSError as error:
            # A full directory index on ext4 only disables dedup of this file.
            if error.errno == errno.ENOSPC:
                log.info("optimise_no_space_for_link", link=str(link_path), path=str(path))
                return
            raise

    # A concurrent collector may have removed the link since the size check.
    st_link = _maybe_lstat(link_path)
    if st_link is None:
        return
    if st.st_ino == st_link.st_ino:
        return
    synced = None if shared is None else shared.sync(link_path)
    if shared is not None and synced is None:
        return

    # Toggle the containing directory writable, except the store root itself.
    parent = path.parent
    must_toggle = parent != real_store_dir
    if must_toggle:
        _make_writable(parent)
    try:
        temp = _temp_link(real_store_dir)
        try:
            os.link(link_path, temp, follow_symlinks=False)
            inode_hash.add(st.st_ino)
            if synced is not None and os.lstat(temp).st_ino != synced:
                # Another process replaced the entry after the sync. A later pass dedups this file.
                os.unlink(temp)
                return
        except OSError as error:
            if error.errno == errno.EMLINK:
                # The link holds the maximum number of links (empty files hit this).
                if st.st_size:
                    log.info("optimise_link_at_maximum", link=str(link_path))
                return
            if error.errno == errno.ENOENT:
                # A concurrent collector removed the link; a later pass dedups this file.
                return
            raise
        try:
            os.rename(temp, path)
        except OSError as error:
            with contextlib.suppress(OSError):
                os.unlink(temp)
            if error.errno == errno.EMLINK:
                # Some file systems raise the link count on the rename, not the link.
                return
            raise
        stats.files_linked += 1
        stats.bytes_freed += st.st_size
    finally:
        if must_toggle:
            with contextlib.suppress(OSError):
                _make_read_only(parent)


def _maybe_lstat(path: Path) -> os.stat_result | None:
    try:
        return os.lstat(path)
    except FileNotFoundError:
        return None


def _unlink_if_exists(path: Path) -> None:
    with contextlib.suppress(FileNotFoundError):
        os.unlink(path)
