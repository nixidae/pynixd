"""Background liveness tracking: what Nix calls alive, without asking Nix per pass.

The collector plans from this: a roots table plus one closure query. It asks
Nix only when the mirror cannot answer (:meth:`GarbagePlanner.live <pynixd_store.gc.GarbagePlanner.live>`).

Why this shape: both of Nix's query actions run the same mark phase
(``gc.cc`` answers ``gcReturnDead`` and ``gcReturnLive`` from one ``alive`` set),
so asking differently saves nothing, and per-root closures recompute the
shared subgraphs thousands of times. One multi-source closure over the
whole graph visits each node once: measured 1.1 s on 187k paths against
6+ minutes for the trace. The query reads Nix's own tables next to
pynixd's roots table, so the only Python logic is enumerating root links -- the
closure itself stays in SQL, where there is nothing to diverge.

Two kinds of root, two refresh policies. Stable roots (``gcroots``, ``profiles``)
change with deployments: diffed against the table, recompute only on
change. Volatile roots (``/proc``, ``temproots``) change constantly and never
land in the table at all; they join each closure query as a parameter.
Typical pass cost is the walks plus three cheap queries (roots diff,
fingerprint, skip check); the closure runs only when something moved.

The live set stays in memory. To write its 190k rows held SQLite's write lock for
up to 20 s on dynhetz, and each pass computes the set again before it uses it.

What the mirror deliberately does not do: unlink stale ``gcroots/auto``
links (it only skips them; :func:`unlink_stale_auto_roots` does that for a
FindRoots request, as Nix does), and censor (a tracker has no untrusted
reader). :func:`walk_roots` is the same walk with Nix's link for each root.
"""

from __future__ import annotations

import errno
import fcntl
import mmap
import os
import re
import stat
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

import structlog

from .collect import GCSettings
from .database import DatabaseError
from .nar_parse import MAX_DEPTH
from .temp_roots import pynixd_roots_file

if TYPE_CHECKING:
    from collections.abc import Callable, Collection

    from .database import Database

log = structlog.get_logger(__name__)


@dataclass
class Tally:
    """A count that only grows. The store reports it, and the daemon exports it as a metric."""

    value: int = 0


TEMP_ROOTS_REAPED = Tally()
"""Stale temporary roots files that a walk unlinked, over the life of the process."""

_STORE_BASENAME = re.compile(r"^[0-9a-z]{32}-")
_MAPS_PATH = re.compile(r"^\s*\S+\s+\S+\s+\S+\s+\S+\s+\S+\s+(/\S+)\s*$")

STABLE_TREES = {"gcroots": "gcroot", "profiles": "profile"}
"""The stable root trees under the state dir, and the kind each names.

Both, because Nix scans both itself: ``findRootsNoTemp`` reads ``gcroots``
and ``profiles`` (``gc.cc:309``), and no profile path reaches the collector
through ``gcroots/auto`` -- ``addIndirectRoot`` serves ``--add-root
--indirect``, not profiles. A watcher that misses either tree goes blind
on exactly the deployments that move liveness, so the walk and the watch
below read this one constant and cannot disagree about it."""


def _suppressed(error: OSError) -> bool:
    """The failures Nix walks past while finding roots (``gc.cc``)."""
    return error.errno in (errno.ENOENT, errno.EACCES, errno.ENOTDIR, errno.ESRCH)


_MAX_LINKS = 40
"""``MAXSYMLINKS`` of Linux: the kernel follows no more links in one lookup."""


class LinkLoopError(OSError):
    """A path that passes more links than the kernel follows."""


def _skipped(error: OSError) -> bool:
    """:func:`_suppressed`, and a name the kernel refuses to look up: too long, or a loop of links.

    NIX-DEFECT (#23): ``findRoots`` (``gc.cc``) throws on these two. No program can open a path by such a name, so
    the link keeps nothing. The walk reports it as one it could not read, and does not call it stale.
    """
    return _suppressed(error) or error.errno == errno.ENAMETOOLONG or isinstance(error, LinkLoopError)


def _links_loop(path: Path) -> bool:
    """Whether the links on the way to *path* are what makes a lookup of it fail with ``ELOOP``.

    An automount that fails answers ``ELOOP`` too, with no link in the way. What lies behind it is not gone.
    """
    at = "/"
    left = list(reversed(path.parts[1:]))
    links = 0
    while left:
        part = left.pop()
        if part == "..":
            at = os.path.dirname(at)
            continue
        step = os.path.join(at, part)
        try:
            if not stat.S_ISLNK(os.lstat(step).st_mode):
                at = step
                continue
            target = os.readlink(step)
        except OSError:
            return False
        links += 1
        if links > _MAX_LINKS:
            return True
        if target.startswith("/"):
            at = "/"
        left.extend(name for name in reversed(target.split("/")) if name not in ("", "."))
    return False


def _readlink(path: Path) -> Path | None:
    """The link target, or ``None`` when it went away underneath the walk."""
    try:
        return Path(os.readlink(path))
    except OSError as exc:
        if _suppressed(exc):
            return None
        raise


def _mode(path: Path) -> int | None:
    """``pathExists`` (``unix/file-system.cc:94``): the mode of *path* itself, or ``None`` when nothing is there.

    Any other failure is raised. ``os.path.lexists`` and ``Path.is_symlink`` answer False for each: a home on a dead
    NFS mount then read as gone, and its roots and their closures went.
    """
    try:
        return os.lstat(path).st_mode
    except OSError as exc:
        if exc.errno in (errno.ENOENT, errno.ENOTDIR):
            return None
        if exc.errno == errno.ELOOP and _links_loop(path):
            raise LinkLoopError(exc.errno, exc.strerror, str(path)) from exc
        raise


def _store_path_of(target: str, store_dir: str) -> str | None:
    """The store path a root target lies in, as ``toStorePath(target).first``.

    Nix roots ``/nix/store/h-bash`` for a link or a running program at
    ``/nix/store/h-bash/bin/bash`` (``gc.cc:220``, ``local-gc.cc:155``). The
    closure query matches whole store paths, so a target with its subpath
    rooted nothing. nixidae/nixidae#1003.
    """
    prefix = store_dir + "/"
    if not target.startswith(prefix):
        return None
    name = target[len(prefix) :].split("/", 1)[0]
    if not _STORE_BASENAME.match(name):
        return None
    return prefix + name


class HostRootError(RuntimeError):
    """``roots_host_root`` names no host: every outside root would read as missing, and its closure as dead."""


def on_host(path: Path, host_root: Path | None) -> Path:
    """Where the walk reads *path*, an absolute path in the host's namespace."""
    return path if host_root is None else host_root / path.relative_to("/")


def check_host_root(host_root: Path | None, store_dir: str) -> None:
    """Refuse a host root under which ``/run/current-system`` names no store path that exists.

    A wrong root does not fail any read: :func:`_suppressed` takes the misses for
    dangling links, so the host's whole system closure reads as dead and a
    stale-link pass unlinks the host's automatic roots. Every walk that reads
    under a host root asks this first.
    """
    if host_root is None:
        return
    target = _readlink(on_host(Path("/run/current-system"), host_root))
    store_path = None if target is None else _store_path_of(str(target), store_dir)
    if store_path is None or not os.path.isdir(store_path):
        raise HostRootError(f"{host_root}/run/current-system names no store path under {store_dir}: {target}")


def _walk_link(
    link: Path, target: Path, found: dict[str, tuple[str, str]], kind: str, store_dir: str, host_root: Path | None
) -> None:
    """One symlink: a root when it names the store, else one indirection.

    Nix resolves every target outside the store the same way (``gc.cc:262``),
    absolute or relative: made absolute against the link, and when that names
    a link into the store the store path is the root, attributed to the
    intermediate. The booted and current system links live through this arm --
    ``/run/booted-system`` is absolute and outside the store, and the store path
    behind it roots tens of thousands of paths. The chain is followed
    lexically and nothing in it is statted: the intermediate itself may
    dangle -- a chroot store keeps its files under its root, so the absolute
    store path behind an outside link never exists on the host, and Nix roots
    it anyway (measured: ``--print-live`` names it). Stale links simply name
    nothing: Nix unlinks a stale link under ``gcroots/auto`` here, and the
    mirror never mutates the roots it reads.
    *found* maps the link -- or the intermediate, for an indirect root --
    to ``(target, kind)``.

    NIX-DEVIATION (#27): with *host_root*, the intermediate is read under it,
    and its label stays the host path. Nix reads it in its own mount
    namespace, which is the host's only when Nix runs there; a pod that
    collects the host's store sees its own ``/run`` and ``/home``
    (nixidae/nixidae#1684). An absolute link in a directory above the
    intermediate (``/home -> /data/home``) still resolves in the pod. A
    relative target is made absolute against the link's own path, which
    is the host's only while the state directory is bound where the host
    has it (:class:`LocalSocketStoreSpec` refuses any other store). To reverse:
    collect a host store only from the host.
    """
    if target.is_absolute() and str(target).startswith(store_dir + "/"):
        if (store_path := _store_path_of(str(target), store_dir)) is not None:
            found[str(link)] = (store_path, kind)
        return
    resolved = Path(os.path.normpath(target if target.is_absolute() else link.parent / target))
    read_at = on_host(resolved, host_root)
    mode = _mode(read_at)
    if mode is None or not stat.S_ISLNK(mode):
        return
    second = _readlink(read_at)
    if second is not None and second.is_absolute() and (store_path := _store_path_of(str(second), store_dir)):
        found[str(resolved)] = (store_path, kind)


def _walk_tree(
    tree: Path,
    found: dict[str, tuple[str, str]],
    kind: str,
    store_dir: str,
    host_root: Path | None,
    unreadable: list[str] | None = None,
) -> None:
    """``findRoots`` over one directory: links, indirect links, plain files.

    *unreadable* gets each entry a permanent failure skipped, for Nix's
    ``cannot read potential root`` line (``gc.cc:291``).
    """
    # A stack, not recursion: each user owns a directory under `gcroots/per-user`, and one nested past Python's
    # recursion limit would fail every collection.
    todo = [str(tree)]
    while todo:
        directory = todo.pop()
        try:
            entries = list(os.scandir(directory))
        except OSError as exc:
            if not _skipped(exc):
                raise
            if unreadable is not None:
                unreadable.append(directory)
            continue
        for entry in entries:
            try:
                if entry.is_symlink():
                    target = _readlink(Path(entry.path))
                    if target is not None:
                        _walk_link(Path(entry.path), target, found, kind, store_dir, host_root)
                elif entry.is_dir(follow_symlinks=False):
                    todo.append(entry.path)
                elif entry.is_file(follow_symlinks=False):
                    if _STORE_BASENAME.match(entry.name):
                        found[entry.path] = (f"{store_dir}/{entry.name}", kind)
            except OSError as exc:
                if not _skipped(exc):
                    raise
                if unreadable is not None:
                    unreadable.append(entry.path)


type Labeled = dict[str, set[str]]
"""Each target a runtime root names, with the files that name it (``local-gc.cc:21``)."""


def _walk_proc_link(path: Path, roots: Labeled) -> None:
    try:
        target = _readlink(path)
    except OSError as exc:
        if exc.errno != errno.ENAMETOOLONG:
            raise
        target = _long_target(path)
    if target is not None and target.is_absolute():
        roots.setdefault(str(target), set()).add(str(path))


def _long_target(link: Path) -> Path | None:
    """What a ``/proc`` link names when its path is longer than ``PATH_MAX``: the path, or that of a near parent.

    ``None`` when it lies in no valid store path, or went away.

    NIX-DEFECT (#23): ``readProcLink`` (``local-gc.cc:29``) throws on ``ENAMETOOLONG``. pynixd finds out where the
    link lies. It does not skip the link: a store path can hold a path that long, and one in use must stay.
    """
    try:
        fd = os.open(link, os.O_PATH | os.O_CLOEXEC)
    except OSError as exc:
        if _suppressed(exc):
            return None
        raise
    try:
        mode = os.fstat(fd).st_mode
        if stat.S_ISDIR(mode):
            return _near_parent(fd)
        # Only a regular file is mapped. What is left is the descriptor of a symlink or of a device node itself, from
        # which nothing runs.
        return _mapped_path(fd) if stat.S_ISREG(mode) else None
    except OSError as exc:
        if _suppressed(exc):
            return None
        raise
    finally:
        os.close(fd)


def _near_parent(directory: int) -> Path | None:
    """The nearest parent of *directory* whose path the kernel can name.

    It holds the store path when there is one: a parent this near is thousands of characters long. A valid store path
    is at most ``MAX_DEPTH`` levels deep, so a directory that needs more steps lies in none.
    """
    for levels in range(1, MAX_DEPTH + 1):
        parent = os.open("../" * levels, os.O_PATH | os.O_DIRECTORY | os.O_CLOEXEC, dir_fd=directory)
        try:
            return Path(os.readlink(f"/proc/self/fd/{parent}"))
        except OSError as exc:
            if exc.errno != errno.ENAMETOOLONG:
                raise
        finally:
            os.close(parent)
    return None


def _mapped_path(file: int) -> Path | None:
    """The path of a regular file as ``/proc/self/maps`` prints it, which has no length limit."""
    try:
        # `O_NONBLOCK`: the owner of a file can hold a lease on it, and a plain open then waits for them.
        readable = os.open(f"/proc/self/fd/{file}", os.O_RDONLY | os.O_NONBLOCK | os.O_CLOEXEC)
    except BlockingIOError:
        # Only its owner can lease a file, and a store path belongs to the store's owner.
        return None
    try:
        status = os.fstat(readable)
        if status.st_size == 0:
            # Nothing runs from an empty file, and it cannot be mapped.
            return None
        with mmap.mmap(readable, 1, access=mmap.ACCESS_READ):
            maps = Path("/proc/self/maps").read_text(errors="surrogateescape")
    finally:
        os.close(readable)
    # The same file can be mapped by a shorter name too, as a library of this process.
    rows = [line.split(None, 5) for line in maps.split("\n")]
    names = [row[5] for row in rows if len(row) == 6 and row[4] == str(status.st_ino) and row[5].startswith("/")]
    return Path(max(names, key=len)) if names else None


def _walk_proc(pid: Path, roots: Labeled, store_dir: str) -> None:
    """One ``/proc/<pid>``: exe, cwd, fds, mapped files, environment matches."""
    _walk_proc_link(pid / "exe", roots)
    _walk_proc_link(pid / "cwd", roots)
    try:
        fds = list(os.scandir(pid / "fd"))
    except OSError as exc:
        if _suppressed(exc):
            return
        raise
    for fd in fds:
        if fd.name.startswith("."):
            continue
        _walk_proc_link(Path(fd.path), roots)
    maps_file = pid / "maps"
    try:
        maps = maps_file.read_text(errors="replace").splitlines()
    except OSError as exc:
        if _suppressed(exc):
            return
        raise
    for line in maps:
        match = _MAPS_PATH.match(line)
        if match is not None:
            roots.setdefault(match.group(1), set()).add(str(maps_file))
    environ_file = pid / "environ"
    try:
        environ = environ_file.read_bytes()
    except OSError as exc:
        if _suppressed(exc):
            return
        raise
    pattern = re.compile(re.escape(store_dir).encode() + rb"/[0-9a-z]+[0-9a-zA-Z+\-._?=]*")
    for found in pattern.findall(environ):
        roots.setdefault(found.decode(), set()).add(str(environ_file))


def _walk_runtime_roots(proc_dir: Path, roots: Labeled, store_dir: str) -> None:
    """``findRuntimeRootsUnchecked``, without the censoring."""
    for pid in _pids(proc_dir):
        _walk_live_proc(pid, roots, store_dir)
    _walk_kernel_files(proc_dir, roots)


def _pids(proc_dir: Path) -> list[Path]:
    """The directory of each process under *proc_dir*."""
    try:
        return [Path(entry.path) for entry in os.scandir(proc_dir) if entry.name.isdigit()]
    except OSError as exc:
        if _suppressed(exc):
            return []
        raise


def _walk_live_proc(pid: Path, roots: Labeled, store_dir: str) -> None:
    """:func:`_walk_proc` of a process that may end meanwhile."""
    try:
        _walk_proc(pid, roots, store_dir)
    except OSError as exc:
        if not _suppressed(exc):
            raise


def _walk_kernel_files(proc_dir: Path, roots: Labeled) -> None:
    for name in ("modprobe", "fbsplash", "poweroff_cmd"):
        kernel_file = proc_dir / "sys" / "kernel" / name
        try:
            content = kernel_file.read_text().strip()
        except OSError as exc:
            if _suppressed(exc):
                continue
            raise
        if content:
            roots.setdefault(content, set()).add(str(kernel_file))


def walk_temp_roots_grouped(
    state_dir: Path, *, every_name: bool = False, reap: bool = True
) -> tuple[dict[str, set[str]], list[str]]:
    """Temporary roots by owning file, plus the files reaped.

    The same walk as :func:`_walk_temp_roots`, kept per file: one file is one
    process's roots, which is the unit the storage report attributes.
    Files that seed nothing hold no live paths and are left out.

    *every_name* reads every name but a dotfile, as ``findTempRoots`` does.
    A foreign name still is not reaped: its unlocked file seeds nothing.
    Without *reap*, no dead owner's file is reaped, and none seeds.
    """
    try:
        entries = list(os.scandir(state_dir / "temproots"))
    except OSError as exc:
        if _suppressed(exc):
            return {}, []
        raise
    grouped: dict[str, set[str]] = {}
    reaped: list[str] = []
    for entry in entries:
        # A process's file is named by its pid, and pynixd's own by
        # `<pid>-pynixd-<n>` (`pynixd_roots_file`), which holds its clients' roots.
        # `findTempRoots` reads every name but a dotfile (`gc.cc:166`); a foreign
        # name is not this reaper's to unlink, so it stays out.
        if entry.name.startswith(".") or not entry.is_file(follow_symlinks=False):
            continue
        ours = entry.name.isdigit() or pynixd_roots_file(entry.name)
        if not (ours or every_name):
            continue
        try:
            fd = os.open(entry.path, os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW)
        except OSError as exc:
            if exc.errno == errno.ELOOP or _suppressed(exc):
                # Swapped for a link, or gone, between the listing and the
                # open: nothing here to attribute or reap.
                continue
            raise
        try:
            seeds: set[str] = set()
            if _seed_or_reap_temp_file(fd, entry.path, seeds, reap=ours and reap):
                reaped.append(entry.path)
            elif seeds:
                grouped[entry.name] = seeds
        finally:
            os.close(fd)
    TEMP_ROOTS_REAPED.value += len(reaped)
    return grouped, reaped


def _walk_temp_roots(state_dir: Path, roots: set[str], *, but: Collection[str] = ()) -> int:
    """Every path named by the temporary roots files except those of *but*, reaping the stale ones.

    One file per process, its held paths NUL-separated (``gc.cc:163``), the
    owner holding a write lock from creation (``gc.cc:62-65``). A file whose
    lock acquires is a dead owner's: Nix unlinks it and writes ``"d"`` into
    the unlinked file (``gc.cc:193``) -- the byte is the retry signal, a
    racing owner that opened before the unlink sees a nonzero size and
    recreates its file (``gc.cc:69-74``). The mirror does exactly that, so a
    stale file stops seeding within one wake instead of lingering until
    Nix's next trace. Returns the files unlinked.

    One guard Nix lacks: after the lock acquires, the directory entry must
    still name the locked file (same device and inode). A racing owner
    recreates the name between our open and unlink; without the check we
    would unlink its live file. A mismatch skips both seeding and unlinking
    -- the next pass reads the new file fresh.

    Files outside the protocol -- dotfiles, which Nix skips (``gc.cc:166``),
    and names no process file carries -- are left alone. Nix itself throws
    on those; the mirror neither seeds nor reaps what it cannot attribute.
    """
    grouped, reaped = walk_temp_roots_grouped(state_dir)
    for name, seeds in grouped.items():
        if name not in but:
            roots.update(seeds)
    return len(reaped)


def _seed_or_reap_temp_file(fd: int, path: str, roots: set[str], *, reap: bool = True) -> bool:
    """Seed live temp roots, or unlink a dead owner's file. Returns unlinked.

    A separate function so the race guard has a deterministic test: the
    caller opens *path*, and between that open and this call the name may
    have been recreated. Only ``True`` unlinks, and only the locked file's
    own name. Without *reap*, a dead owner's file seeds nothing and stays.
    """
    st = os.fstat(fd)
    if not stat.S_ISREG(st.st_mode):
        return False
    try:
        # `flock`, as Nix holds it (`lockFile` at `unix/pathlocks.cc:51`). A
        # POSIX `lockf` never sees a `flock`, so it took every live worker's
        # file for a dead one, unlinked it, and the collector lost those roots.
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        if exc.errno not in (errno.EACCES, errno.EAGAIN):
            raise
        chunks = []
        while True:
            chunk = os.read(fd, 65536)
            if not chunk:
                break
            chunks.append(chunk)
        content = b"".join(chunks)
        # The last part has no NUL yet: a write in progress, which Nix skips (`gc.cc:169`).
        terminated = content.split(b"\x00")[:-1]
        roots.update(part.decode(errors="replace") for part in terminated if part.strip())
        return False
    if not reap:
        return False
    try:
        current = os.stat(path)
    except OSError as exc:
        if _suppressed(exc):
            # The name went away; the locked content is a dead owner's
            # either way, so it seeds nothing.
            return False
        raise
    if (current.st_dev, current.st_ino) != (st.st_dev, st.st_ino):
        return False
    try:
        os.unlink(path)
    except OSError as exc:
        if exc.errno == errno.ENOENT:
            # Nix's own pass reaped it first; still dead, still unseeded.
            return False
        log.warning("temproot-unlink-failed", path=path, error=str(exc))
        return False
    os.write(fd, b"d")
    return True


def walk_stable(
    state_dir: Path, store_dir: str, unreadable: list[str] | None = None, *, host_root: Path | None
) -> dict[str, tuple[str, str]]:
    """The deployment roots: ``{link: (target, kind)}`` under ``gcroots`` and ``profiles``.

    Compared against the roots table on every pass; only a difference
    recomputes anything. A regular file names its store basename, the way
    ``findRoots`` parses it against the store directory rather than the link.
    *host_root* is where outside targets are read (:func:`_walk_link`).
    """
    check_host_root(host_root, store_dir)
    found: dict[str, tuple[str, str]] = {}
    for name, kind in STABLE_TREES.items():
        _walk_tree(state_dir / name, found, kind, store_dir, host_root, unreadable)
    return found


def walk_volatile(
    state_dir: Path, store_dir: str, proc_dir: Path | None = None, *, but: Collection[str] = ()
) -> set[str]:
    """The living roots: processes and temporary roots, fresh every pass. *but* names temporary-roots files to skip.

    Never stored: they change constantly, and writing them would churn the
    table for no reader. They join each closure query as a parameter.
    """
    labeled: Labeled = {}
    _walk_runtime_roots(proc_dir if proc_dir is not None else Path("/proc"), labeled, store_dir)
    targets = set(labeled)
    _walk_temp_roots(state_dir, targets, but=but)
    return {path for target in targets if (path := _store_path_of(target, store_dir)) is not None}


def walk_runtime_paths(store_dir: str, proc_dir: Path | None = None) -> dict[int | None, set[str]]:
    """The store paths each running process names, by pid, and under ``None`` those of the kernel's own files."""
    proc = proc_dir if proc_dir is not None else Path("/proc")
    named: dict[int | None, set[str]] = {}

    def keep(owner: int | None, targets: Labeled) -> None:
        if paths := {path for target in targets if (path := _store_path_of(target, store_dir)) is not None}:
            named[owner] = paths

    for pid in _pids(proc):
        targets: Labeled = {}
        _walk_live_proc(pid, targets, store_dir)
        keep(int(pid.name), targets)
    kernel: Labeled = {}
    _walk_kernel_files(proc, kernel)
    keep(None, kernel)
    return named


def unlink_stale_auto_roots(
    state_dir: Path, store_dir: str, tree: Path | None = None, *, host_root: Path | None
) -> list[tuple[str, str]]:
    """Unlink each link under ``gcroots/auto`` whose target is gone, as ``findRoots`` does (``gc.cc:268``).

    A link into the store stays whatever it names. Any other target is made
    absolute against the link, and the link goes when nothing is there:
    ``pathExists`` is an ``lstat``, so a dangling intermediate still counts. A target that may not be read keeps its
    link, and any other failure to read one is raised.
    Returns each ``(link, target)`` it removed, for Nix's ``removing stale link`` line.
    With *host_root*, the target is looked for under it, as :func:`_walk_link` reads it.
    """
    check_host_root(host_root, store_dir)
    removed: list[tuple[str, str]] = []
    todo = [str(tree if tree is not None else state_dir / "gcroots" / "auto")]
    while todo:
        try:
            entries = list(os.scandir(todo.pop()))
        except OSError as exc:
            if _skipped(exc):
                continue
            raise
        for entry in entries:
            if entry.is_dir(follow_symlinks=False):
                todo.append(entry.path)
                continue
            if not entry.is_symlink():
                continue
            link = Path(entry.path)
            target = _readlink(link)
            if target is None or str(target).startswith(store_dir + "/"):
                continue
            resolved = os.path.normpath(link.parent / target)
            try:
                stale = _mode(on_host(Path(resolved), host_root)) is None
            except OSError as exc:
                if not _skipped(exc):
                    raise
                stale = False
            if not stale:
                continue
            log.info("removing_stale_gc_root", link=str(link), target=resolved)
            try:
                link.unlink()
            except OSError as exc:
                if not _suppressed(exc):
                    raise
            removed.append((str(link), resolved))
    return removed


@dataclass
class RootWalk:
    """What ``findRoots`` reads (``gc.cc:310``), kept apart for the collector's lines."""

    #: Each link under ``gcroots`` and ``profiles``, or the intermediate of an indirect root, and its store path.
    stable: dict[str, str]
    #: Each store path a running process names, with the files that name it.
    runtime: Labeled
    #: Each temporary root, labelled ``{temp:<file name>}``.
    temporary: Labeled
    #: The temporary-roots files of dead processes, unlinked.
    reaped: list[str]
    #: What the walk of ``gcroots`` and ``profiles`` could not read.
    unreadable: list[str]


def walk_root_sources(
    state_dir: Path,
    store_dir: str,
    proc_dir: Path | None = None,
    *,
    reap: bool = True,
    host_root: Path | None,
    but: Collection[str] = (),
) -> RootWalk:
    """``findRootsNoTemp`` and ``findTempRoots`` (``gc.cc:310``, ``:162``), with no validity check: the caller has the database.

    *but* names temporary-roots files to skip.
    """
    unreadable: list[str] = []
    stable = {
        link: path for link, (path, _kind) in walk_stable(state_dir, store_dir, unreadable, host_root=host_root).items()
    }
    labels: Labeled = {}
    _walk_runtime_roots(proc_dir if proc_dir is not None else Path("/proc"), labels, store_dir)
    runtime: Labeled = {}
    for target, links in labels.items():
        if (runtime_path := _store_path_of(target, store_dir)) is not None:
            runtime.setdefault(runtime_path, set()).update(links)
    temporary: Labeled = {}
    grouped, reaped = walk_temp_roots_grouped(state_dir, every_name=True, reap=reap)
    for name, seeds in grouped.items():
        for seed in () if name in but else seeds:
            if _store_path_of(seed, store_dir) == seed:
                temporary.setdefault(seed, set()).add(f"{{temp:{name}}}")
    return RootWalk(stable, runtime, temporary, reaped, unreadable)


def walk_roots(
    state_dir: Path,
    store_dir: str,
    proc_dir: Path | None = None,
    *,
    reap: bool = True,
    host_root: Path | None,
    but: Collection[str] = (),
) -> tuple[Labeled, Labeled]:
    """``(checked, temporary)``: each store path a root names, with its links, as ``findRoots(false)`` does.

    Nix keeps a root in ``gcroots``, in ``profiles`` and in ``/proc`` only when its
    store path is valid (``gc.cc:235``, ``:362``); that check is the caller's,
    against the store database. A temporary root needs none (``gc.cc:225``)
    and is labelled ``{temp:<file name>}``. *reap* unlinks a dead process's
    file, as Nix does; the answer is the same without it. *but* names
    temporary-roots files to skip.
    """
    walk = walk_root_sources(state_dir, store_dir, proc_dir, reap=reap, host_root=host_root, but=but)
    checked: Labeled = {}
    for link, path in walk.stable.items():
        checked.setdefault(path, set()).add(link)
    for path, links in walk.runtime.items():
        checked.setdefault(path, set()).update(links)
    return checked, walk.temporary


def query_live_set(db: Database, volatile: set[str], settings: GCSettings | None = None) -> set[str]:
    """The live set: one closure over the table roots plus *volatile*, over the edges *settings* keep.

    Read-only, and the only graph query in the design: stable roots come
    from the table, living roots join as a parameter. Seconds on hundreds
    of thousands of paths, where per-root closures take minutes. Without
    *settings*, Nix's defaults: derivers kept, outputs not.

    The set is pynixd's GC's, so it also keeps each ``.drv`` a live
    derivation produced (:attr:`LivenessSql.produced_edge`). It differs from
    Nix's ``gcReturnLive`` by exactly those paths.
    """
    settings = settings or GCSettings()
    with db.sync_session() as session:
        sql = session.sql.liveness
        trace = bool((row := session.fetchone(sql.has_build_trace)) and row[0])
        edges = sql.edges(
            keep_derivations=settings.keep_derivations,
            keep_outputs=settings.keep_outputs,
            keep_produced=True,
            build_trace=trace,
        )
        statement = sql.live_set.format(edges=edges)
        return {row[0] for row in session.fetchall(statement, (session.sql.codec.path_set(sorted(volatile)),))}


def db_fingerprint(db: Database) -> tuple[int, int]:
    """``(row count, max id)``: any add moves the max, any delete the count.

    Ids never reuse, so the pair answers whether the adjacency changed
    without reading it. Cheap enough to ask on every poll.
    """
    with db.sync_session() as session:
        row = session.fetchone(session.sql.liveness.fingerprint)
    if row is None:
        raise DatabaseError("the fingerprint query returned no row")
    return (int(row[0]), int(row[1]))


def refresh_roots(db: Database, stable: dict[str, tuple[str, str]]) -> bool:
    """Reconcile the roots table with the walked links. Returns dirtiness.

    Links the walk no longer sees leave; new and retargeted links land.
    Unchanged links are untouched, so an unchanged deployment writes
    nothing. ``True`` means the roots moved and the live set must recompute.
    """
    with db.sync_session() as session:
        current = {row[0]: (row[1], row[2]) for row in session.fetchall(session.sql.liveness.roots)}
    if current == stable:
        return False
    with db.sync_session(write=True) as session, session.transaction():
        sql = session.sql.liveness
        for link in current:
            if link not in stable:
                session.execute(sql.delete_root, (link,))
        session.executemany(
            sql.upsert_root,
            [
                (link, target, kind)
                for link, (target, kind) in sorted(stable.items())
                if current.get(link) != (target, kind)
            ],
        )
    return True


class RootsTracker:
    """The mirror: roots table current, closure in one query, answer in memory.

    :meth:`refresh` walks the stable links and diffs the table, walks the living
    roots fresh, and recomputes only when something moved: changed links, a
    changed volatile set, or a changed store. Otherwise the previous live
    set stands, and the pass costs two walks plus three cheap queries. No
    daemon round trip anywhere in it.
    """

    def __init__(
        self,
        state_dir: Path,
        store_dir: str,
        db: Database,
        proc_dir: Path | None = None,
        settings: GCSettings | None = None,
        *,
        host_root: Path | None,
        but: Callable[[], Collection[str]] = tuple,
    ) -> None:
        self.state_dir = state_dir
        #: The temporary-roots files that keep nothing live (:func:`walk_volatile`), asked for at each walk.
        self.but = but
        self.host_root = host_root
        self.store_dir = store_dir
        self.db = db
        self.proc_dir = proc_dir
        self.settings = settings
        self.fingerprint: tuple[int, int] | None = None
        self.last_volatile: set[str] = set()
        self.live: set[str] = set()
        self._unreadable: set[str] = set()

    def _name_unreadable(self, unreadable: list[str]) -> None:
        """Warn of each root the walk may not read, once: it holds no path, so what it names can go, as with Nix."""
        # What went away under the walk, and a state directory with no `profiles`, are in the list too.
        there = {path for path in unreadable if os.path.lexists(path)}
        if new := sorted(there - self._unreadable):
            log.warning("gc_root_unreadable", roots=new)
        self._unreadable = there

    def refresh(self) -> set[str]:
        """A liveness pass: sync roots, recompute on change."""
        unreadable: list[str] = []
        stable = walk_stable(self.state_dir, self.store_dir, unreadable, host_root=self.host_root)
        self._name_unreadable(unreadable)
        dirty = refresh_roots(self.db, stable)
        volatile = walk_volatile(self.state_dir, self.store_dir, self.proc_dir, but=self.but())
        fingerprint = db_fingerprint(self.db)
        if not dirty and volatile == self.last_volatile and fingerprint == self.fingerprint and self.live:
            return self.live
        self.live = query_live_set(self.db, volatile, self.settings)
        # A pass plans from this set. An instance that lost its lease must stop here, not at its first delete.
        self.db.confirm_writer()
        self.last_volatile = volatile
        self.fingerprint = fingerprint
        return self.live

    def read_only(self) -> set[str]:
        """The live set of the roots as they are now, with nothing written: for a pass that the write lock keeps out.

        The walked links join the closure beside the table, which can be behind them. A link that is gone but
        still in the table keeps its paths until the next :meth:`refresh`.
        """
        stable = walk_stable(self.state_dir, self.store_dir, host_root=self.host_root)
        volatile = walk_volatile(self.state_dir, self.store_dir, self.proc_dir, but=self.but())
        return query_live_set(self.db, volatile | {target for target, _kind in stable.values()}, self.settings)
