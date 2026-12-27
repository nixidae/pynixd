"""The building blocks of ``LocalStore::collectGarbage`` (``gc.cc:356``): the lock, the roots socket, deletion, the links sweep.

Every function here but :class:`RootsServer` blocks on the file system. The engine
calls them on a worker thread. Not ``gc.py``: that module plans the passes of
op 101, a collector of pynixd's own.
"""

from __future__ import annotations

import fcntl
import os
import stat
import sys
from dataclasses import dataclass, field
from enum import Enum
from typing import TYPE_CHECKING, Final

import anyio
from anyio.streams.buffered import BufferedByteReceiveStream

from nix_daemon_protocol.protocol import GCAction, Verbosity

from .errors import PynixdError
from .hintfmt import magenta
from .temp_roots import COLLECTOR_ACK
from .utils import NIX32_CHARS

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Collection, Hashable, Iterator, Mapping
    from pathlib import Path
    from typing import Any

    from anyio.abc import SocketStream, TaskStatus

    Report = Callable[[Verbosity, str], Awaitable[None]]
    OnDelete = Callable[[str, int], Awaitable[None]]

HASH_LEN = 32
"""``StorePath::HashLen``."""

_MAX_NAME_LEN = 211
_NAME_CHARS = frozenset("0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ+-._?=")


class CycleError(PynixdError):
    """``topoSortPaths`` found a cycle in the references, and the message is Nix's (``misc.cc:350``)."""


class LinksCleanup(Enum):
    """How a collection frees the ``.links`` entries its deletes leave unshared."""

    #: Nix's: list every ``.links`` entry after the collection (``gc.cc:846``).
    SWEEP = "sweep"
    #: The deletes note each inode they leave with one link; the index names its entry (:func:`unlink_named`), and one
    #: listing finds the entries it does not name (:func:`unlink_unshared_links`).
    DYING = "dying"


class Spare(Enum):
    """What a collection keeps of the paths clients named (:mod:`asked`)."""

    NOTHING = "nothing"
    """Nix's rule."""
    SESSIONS = "sessions"
    """What an open session other than :attr:`GCOptions.asker` holds: a user's collection, and ``min-free``."""
    ASKED = "asked"
    """What any session holds, and every answer of a short time ago: pynixd's own passes."""


@dataclass(frozen=True)
class GCOptions:
    """:class:`GCOptions` (``gc-store.hh``): what to collect. :attr:`paths` is ``None`` for the whole store."""

    action: GCAction
    paths: frozenset[str] | None = None
    delete_referrers: bool = False
    max_freed: int = 2**64 - 1
    #: No permanent root keeps a path (``gc.cc:521``). The handler refuses it outside a test.
    ignore_liveness: bool = False
    #: An untrusted client: a refusal names no runtime or temporary root (``daemon.cc:807`` of Determinate v3.24.0).
    censor: bool = False
    links: LinksCleanup = LinksCleanup.SWEEP
    spare: Spare = Spare.NOTHING
    #: The session that asked for the collection: what only it holds may go.
    asker: Hashable | None = None
    #: Gets each deleted path and the bytes counted for it, in place of a ``deleting`` line per path.
    on_delete: OnDelete | None = None


CENSORED = "{censored}"
"""What ``findRuntimeRoots`` and ``findTempRoots`` name a root with for an untrusted client (``gc.cc:220``)."""


def in_nix_test() -> bool:
    """``_NIX_IN_TEST`` is set: Determinate Nix lets a client ignore liveness, temporary roots included.

    Determinate v3.24.0 reads it in the daemon (``daemon.cc:823``) and the collector (``gc.cc:770``). Upstream 2.35
    refuses it from every client (``daemon.cc:773``), and its suite sends it to no daemon (``multiple-outputs.sh:78``).
    """
    return "_NIX_IN_TEST" in os.environ


SYNC_AFTER_LOCK = "_NIX_TEST_GC_SYNC_1"
"""Read with the big lock held, before the roots socket starts (``gc.cc:399``)."""
SYNC_AFTER_ROOTS = "_NIX_TEST_GC_SYNC_2"
"""Read after the roots are found, before any deletion (``gc.cc:537``)."""


def sync_point(name: str) -> None:
    """Read the file the variable *name* names, as Nix's collector does for ``gc-non-blocking.sh``.

    The suite names a FIFO, so the read waits until the script writes it.
    """
    if path := os.environ.get(name):
        with open(path, "rb") as fifo:  # noqa: PTH123 -- a FIFO; `Path` is only imported for type checking here
            fifo.read()


_TRUE = frozenset({"true", "yes", "1"})
_FALSE = frozenset({"false", "no", "0"})


def _parse_bool(name: str, value: str) -> bool:
    """``BaseSetting<bool>::parse`` (``config.cc``)."""
    if value in _TRUE:
        return True
    if value in _FALSE:
        return False
    raise PynixdError(f"Boolean setting '{name}' has invalid value '{value}'")


@dataclass(frozen=True)
class GCSettings:
    """What ``collectGarbage`` reads of the settings (``local-settings.hh:53``), a trusted client's overrides applied."""

    keep_outputs: bool = False
    keep_derivations: bool = True

    @classmethod
    def from_nix_config(cls, config: Mapping[str, Any], overrides: Mapping[str, str]) -> GCSettings:
        def value(names: tuple[str, ...], default: bool) -> bool:
            for name in names:
                if name in overrides:
                    return _parse_bool(name, overrides[name])
            entry = config.get(names[0])
            return bool(entry["value"]) if entry is not None else default

        return cls(
            keep_outputs=value(("keep-outputs", "gc-keep-outputs"), False),
            keep_derivations=value(("keep-derivations", "gc-keep-derivations"), True),
        )


@dataclass
class GCResults:
    """:class:`GCResults`: the paths deleted (or found live or dead), and the bytes freed."""

    paths: set[str] = field(default_factory=set)
    bytes_freed: int = 0


def try_gc_lock_exclusive(fd: int) -> bool:
    """Try the big garbage-collector lock for writing without waiting (``FdLock``, ``pathlocks.cc:146``).

    False means the caller reports the wait, then calls :func:`wait_gc_lock_exclusive`.
    """
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return False
    return True


def wait_gc_lock_exclusive(fd: int) -> None:
    fcntl.flock(fd, fcntl.LOCK_EX)


def store_base_name(path: str, store_dir: str) -> str | None:
    """``maybeParseStorePath`` (``path.cc:49``): the base name of a store path, or ``None`` for anything else."""
    if not path.startswith(f"{store_dir}/"):
        return None
    base = path[len(store_dir) + 1 :]
    if "/" in base or len(base) < HASH_LEN + 1 or base[HASH_LEN] != "-":
        return None
    if any(char not in NIX32_CHARS for char in base[:HASH_LEN]):
        return None
    name = base[HASH_LEN + 1 :]
    if not name or len(name) > _MAX_NAME_LEN or any(char not in _NAME_CHARS for char in name):
        return None
    if name in {".", ".."} or name.startswith((".-", "..-")):
        return None
    return base


def store_dir_entries(real_store_dir: Path, links_name: str) -> list[str]:
    """The names in the store directory, in ``readdir`` order, without ``.``, ``..`` and the links directory (``gc.cc:829``)."""
    with os.scandir(real_store_dir) as entries:
        return [entry.name for entry in entries if entry.name != links_name]


def lock_tmp_dir(path: Path) -> int | None:
    """The write lock of a ``tmp-`` directory, or ``None`` when another process holds it (``gc.cc:549``).

    The caller keeps the descriptor open while it deletes, and closes it after.
    A directory that cannot be opened is skipped too.
    """
    try:
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    except OSError:
        return None
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        os.close(fd)
        return None
    return fd


CAP_DAC_OVERRIDE = 1
"""The capability that lets a process read, search and write a directory whatever its mode (``capability.h``)."""


def overrides_directory_modes() -> bool:
    """Whether the calling thread may empty a directory whatever its mode: ``forceDontChmod`` (``unix/file-system.cc:116``).

    On Linux, :data:`CAP_DAC_OVERRIDE` in the thread's effective set; uid 0 alone does not grant it. On Darwin, uid 0. A
    thread whose capabilities cannot be read changes the modes, as Nix does when ``capget`` fails.
    """
    if sys.platform == "darwin":
        return os.geteuid() == 0
    try:
        with open("/proc/thread-self/status", encoding="ascii") as status:
            for line in status:
                if line.startswith("CapEff:"):
                    return bool(int(line.split()[1], 16) >> CAP_DAC_OVERRIDE & 1)
    except OSError:
        return False
    return False


def delete_path(path: Path, shared: dict[int, int] | None = None) -> int:
    """``deletePath`` with its count of bytes freed (``unix/file-system.cc:155``).

    A file counts its size when it has one or two links: two is an optimised
    file whose ``.links`` entry the sweep removes next. A directory gets
    ``u+rwx`` before the descent, unless the process may empty it as it is (:func:`overrides_directory_modes`): without
    ``CAP_FOWNER`` the ``chmod`` of another user's directory fails where the delete succeeds. A name that is already gone
    counts nothing.
    The first failure to unlink is raised after the walk finishes; any other
    failure at once. Each raises Nix's ``SysError`` text.

    *shared* maps the inode of each file with more than one link to the links its unlink leaves, the last
    unlink's count winning: an inode left with one link is a ``.links`` entry that may be dying.
    """
    try:
        parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    except FileNotFoundError:
        return 0
    except OSError as exc:
        raise sys_error("opening directory", path.parent, exc) from exc
    failures: list[DeleteError] = []
    try:
        return _Delete(failures, shared, chmod=not overrides_directory_modes()).run(parent, path)
    finally:
        os.close(parent)
        if failures:
            raise failures[0]


@dataclass(frozen=True, slots=True)
class _OpenDir:
    """A directory the delete is in: it goes once *left* is empty."""

    parent: int
    fd: int
    path: Path
    left: list[str]


@dataclass
class _Delete:
    """The walk of :func:`delete_path`. A stack, not recursion: a path may nest directories past Python's recursion
    limit, and one that no collection can delete ends every collection that meets it."""

    failures: list[DeleteError]
    shared: dict[int, int] | None
    chmod: bool
    freed: int = 0
    open: list[_OpenDir] = field(default_factory=list)

    def run(self, parent: int, path: Path) -> int:
        try:
            self._enter(parent, path)
            while self.open:
                top = self.open[-1]
                if top.left:
                    self._enter(top.fd, top.path / top.left.pop())
                    continue
                self.open.pop()
                os.close(top.fd)
                self._remove(os.rmdir, top.parent, top.path)
        finally:
            for one in self.open:
                os.close(one.fd)
        return self.freed

    def _enter(self, parent: int, path: Path) -> None:
        """Unlink a file, or open a directory for :meth:`run` to empty."""
        name = path.name
        try:
            st = os.stat(name, dir_fd=parent, follow_symlinks=False)
        except FileNotFoundError:
            return
        if not stat.S_ISDIR(st.st_mode):
            if st.st_nlink in {1, 2}:
                self.freed += st.st_size
            if st.st_nlink > 1 and self.shared is not None:
                self.shared[st.st_ino] = st.st_nlink - 1
            self._remove(os.unlink, parent, path)
            return
        mask = stat.S_IRUSR | stat.S_IWUSR | stat.S_IXUSR
        if self.chmod and st.st_mode & mask != mask:
            try:
                os.chmod(name, st.st_mode | mask, dir_fd=parent, follow_symlinks=False)
            except OSError as exc:
                error = sys_error("fchmodat2", path, exc)
                raise error.with_trace(f"while making directory {path_fmt(path)} accessible for deletion") from exc
        try:
            fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=parent)
        except OSError as exc:
            raise sys_error("opening directory", path, exc) from exc
        try:
            left = os.listdir(fd)
        except BaseException:
            os.close(fd)
            raise
        # `run` takes from the end: the order of `readdir`.
        left.reverse()
        self.open.append(_OpenDir(parent, fd, path, left))

    def _remove(self, unlink: Callable[..., None], parent: int, path: Path) -> None:
        try:
            unlink(path.name, dir_fd=parent)
        except FileNotFoundError:
            pass
        except OSError as exc:
            self.failures.append(sys_error("cannot unlink", path, exc))


class DeleteError(PynixdError):
    """A ``SysError`` of ``deletePath`` (``unix/file-system.cc:155``), with Nix's text."""


def path_fmt(path: Path | str) -> str:
    """``PathFmt`` inside ``HintFmt``: the path in double quotes, in magenta."""
    return magenta(f'"{path}"')


def sys_error(what: str, path: Path, exc: OSError) -> DeleteError:
    """``SysError("<what> %1%", PathFmt(path))`` (``error.hh:321``): the hint, then the system's reason as an argument."""
    return DeleteError(f"{what} {path_fmt(path)}: {magenta(exc.strerror)}")


def topo_sort_paths(paths: set[str], references: Mapping[str, set[str]]) -> list[str]:
    """``Store::topoSortPaths`` (``misc.cc:337``, ``topo-sort.hh:23``): a referrer before each path it references.

    Nix's depth-first walk in its order: the set and each path's references
    sorted by base name. A path with no references here is an invalid one.
    """
    ordered: list[str] = []
    visited: set[str] = set()
    parents: set[str] = set()
    # A stack, not recursion: a chain of 1000 references passes Python's recursion limit.
    walk: list[tuple[str, Iterator[str]]] = []

    def enter(path: str) -> None:
        visited.add(path)
        parents.add(path)
        children = sorted(references.get(path, set()), key=_base_name)
        walk.append((path, iter([child for child in children if child != path and child in paths])))

    for start in sorted(paths, key=_base_name):
        if start not in visited:
            enter(start)
        while walk:
            path, children = walk[-1]
            for child in children:
                if child in parents:
                    raise CycleError(f"cycle detected in the references of '{path}' from '{child}'")
                if child not in visited:
                    enter(child)
                    break
            else:
                walk.pop()
                ordered.append(path)
                parents.discard(path)
    ordered.reverse()
    return ordered


def _base_name(path: str) -> str:
    return path.rsplit("/", 1)[-1]


@dataclass
class NamedLinks:
    """What :func:`unlink_named` did with each entry the index named."""

    unlinked: list[tuple[int, str]] = field(default_factory=list)
    #: Rows whose entry is gone, or holds another inode: the inode's entry, if any, has a name the index lacks.
    stale: list[tuple[int, str]] = field(default_factory=list)


def unlink_named(links_dir: Path, names: Mapping[int, str]) -> NamedLinks:
    """Unlink each ``.links`` entry of *names* (inode to name, from :meth:`LinkTables.named`) that has one link left.

    A deduplicated file has two links: its store name and its ``.links`` entry.
    Deleting the store name leaves the entry with one link, and the data stays
    on disk. Nix finds those entries with a stat of every entry after every
    collection (``gc.cc:846``): 4.6 s for 439k entries on dynhetz, 21-25 s for
    4.4M. The index names them, so only those entries get a stat. Each is
    checked on disk: the index is not the truth.
    """
    found = NamedLinks()
    if not names:
        return found
    # Names under the directory's descriptor, with no `Path` each: 0.3 s of 1.8 s for 32k entries.
    try:
        directory = os.open(links_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    except FileNotFoundError:
        found.stale.extend(names.items())
        return found
    try:
        for inode, name in names.items():
            try:
                st = os.stat(name, dir_fd=directory, follow_symlinks=False)
            except FileNotFoundError:
                found.stale.append((inode, name))
                continue
            if st.st_ino != inode:
                found.stale.append((inode, name))
                continue
            if st.st_nlink != 1:
                continue
            try:
                os.unlink(name, dir_fd=directory)
            except FileNotFoundError:
                found.stale.append((inode, name))
                continue
            found.unlinked.append((inode, name))
    finally:
        os.close(directory)
    return found


@dataclass
class ListedLinks:
    """What :func:`unlink_unshared_links` did, and what the listing saw."""

    unlinked: list[Path] = field(default_factory=list)
    #: ``(inode, name)`` of each entry of the inodes asked for that stays: rows the index lacks.
    kept: list[tuple[int, str]] = field(default_factory=list)
    entries: int = 0


def unlink_unshared_links(links_dir: Path, inodes: Collection[int]) -> ListedLinks:
    """:func:`unlink_named` for *inodes*, whose names the index lacks: one listing of ``.links``.

    The listing gives each entry's inode (``d_ino``) with no stat: 0.2 s for 439k
    entries on dynhetz, and for 3.5M 6.0 s cold and 0.86 s warm.
    """
    listed = ListedLinks()
    try:
        listing = os.scandir(links_dir)
    except FileNotFoundError:
        return listed
    with listing as entries:
        for entry in entries:
            listed.entries += 1
            if entry.inode() not in inodes:
                continue
            try:
                if entry.stat(follow_symlinks=False).st_nlink != 1:
                    listed.kept.append((entry.inode(), entry.name))
                    continue
                os.unlink(entry.path)
            except FileNotFoundError:
                continue
            listed.unlinked.append(links_dir / entry.name)
    return listed


def link_entries(links_dir: Path) -> Iterator[tuple[int, str]]:
    """``(inode, name)`` of every ``.links`` entry, from one listing."""
    with os.scandir(links_dir) as entries:
        for entry in entries:
            yield entry.inode(), entry.name


@dataclass
class LinksSweep:
    """What the ``.links`` sweep of ``collectGarbage`` (``gc.cc:896``) removed and measured."""

    unlinked: list[Path] = field(default_factory=list)
    #: ``(inode, name)`` of each unlinked entry, for :meth:`LinkTables.forget`.
    gone: list[tuple[int, str]] = field(default_factory=list)
    actual_size: int = 0
    unshared_size: int = 0
    overhead: int = 0

    @property
    def saving(self) -> int:
        """What hard linking saves, as ``note: hard linking is currently saving`` prints it."""
        return self.unshared_size - self.actual_size - self.overhead


_ENTRIES_PER_CHECK: Final = 256


def sweep_unused_links(links_dir: Path, check: Callable[[], None] = lambda: None) -> LinksSweep:
    """Unlink each ``.links`` entry no store file shares any more: a link count of 1 (``gc.cc:896``).

    Nix throws when the directory is missing; so does this.

    *check* raises to end the sweep. A sweep takes minutes on millions of entries. The index rows of what an
    ended sweep unlinked stay: a reader of the index drops a row whose entry is gone.
    """
    sweep = LinksSweep()
    for count, name in enumerate(os.listdir(links_dir)):
        if count % _ENTRIES_PER_CHECK == 0:
            check()
        path = links_dir / name
        st = os.lstat(path)
        if st.st_nlink != 1:
            sweep.actual_size += st.st_size
            sweep.unshared_size += (st.st_nlink - 1) * st.st_size
            continue
        os.unlink(path)
        sweep.unlinked.append(path)
        sweep.gone.append((st.st_ino, name))
    sweep.overhead = os.stat(links_dir).st_blocks * 512
    return sweep


@dataclass
class RootsServer:
    """The collector's end of ``<state>/gc-socket/socket`` (``gc.cc:400``).

    A process that adds a temporary root while the collector holds the big
    lock cannot write it where the collector already read, so it sends the
    path here, one line each, and waits for one byte. The answer waits while
    the collector deletes that very path (``pending``), so the client never
    re-creates a path mid-deletion. The collector and every connection run
    on one event loop, so :attr:`temp_roots` and ``pending`` need no lock between a
    check and a change; the condition only wakes a waiting connection.
    """

    store_dir: str
    report: Report
    #: The hash parts of the temporary roots, as Nix keeps them to ignore suffixes such as ``.lock``.
    temp_roots: set[str] = field(default_factory=set)
    _pending: str | None = None
    _changed: anyio.Condition = field(default_factory=anyio.Condition)

    async def serve(self, socket_path: Path, *, task_status: TaskStatus[None] = anyio.TASK_STATUS_IGNORED) -> None:
        """Accept clients until cancelled. The socket exists when :meth:`start` returns."""
        await anyio.Path(socket_path.parent).mkdir(parents=True, exist_ok=True)
        listener = await anyio.create_unix_listener(socket_path, mode=0o666)
        async with listener:
            task_status.started()
            await listener.serve(self._client)

    async def _client(self, stream: SocketStream) -> None:
        async with stream:
            lines = BufferedByteReceiveStream(stream)
            while True:
                try:
                    line = await lines.receive_until(b"\n", 65536)
                except (
                    anyio.EndOfStream,
                    anyio.IncompleteRead,
                    anyio.DelimiterNotFound,
                    # A client that ends with its answer unread resets the connection. Raised, it would end the collection.
                    anyio.BrokenResourceError,
                    anyio.ClosedResourceError,
                    OSError,
                ):
                    return
                base = store_base_name(line.decode(errors="replace"), self.store_dir)
                if base is None:
                    await self.report(Verbosity.ERROR, "received garbage instead of a root from client")
                else:
                    await self.report(Verbosity.DEBUG, f"got new GC root '{line.decode()}'")
                    hash_part = base[:HASH_LEN]
                    self.temp_roots.add(hash_part)
                    async with self._changed:
                        while self._pending == hash_part:
                            await self._changed.wait()
                try:
                    await stream.send(COLLECTOR_ACK)
                except (anyio.BrokenResourceError, anyio.ClosedResourceError, OSError):
                    return

    def hold(self, hash_part: str) -> bool:
        """Mark *hash_part* as being deleted, unless it is a temporary root. True when the caller may go on."""
        if hash_part in self.temp_roots:
            return False
        self._pending = hash_part
        return True

    async def release(self) -> None:
        """No path is being deleted: wake each client waiting for one."""
        self._pending = None
        async with self._changed:
            self._changed.notify_all()
