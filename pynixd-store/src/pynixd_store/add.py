"""A path into the store as `LocalStore::addToStore` (`local-store.cc:1046` of Nix 2.35) and
`addToStoreFromDump` (`local-store.cc:1151`) put one there.

The file system half is here and synchronous: the path lock, the temporary
directory, the hash of the restored tree, and `canonicalisePathMetaData`. An
async caller runs it on a worker thread. `register.py` writes the rows.

**Every lock is one Nix honours**, because a daemon still writes the same
store: `<path>.lock` with `flock`, and a `tmp-*` directory locked while it
holds a path, which the GC skips (`gc.cc:551`).
"""

from __future__ import annotations

import base64
import contextlib
import errno
import fcntl
import hashlib
import itertools
import os
import random
import stat
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from enum import IntEnum
from typing import TYPE_CHECKING, Any

import anyio
import anyio.to_thread
import structlog

from nix_daemon_protocol.content_address import ContentAddress as WireContentAddress
from nix_daemon_protocol.nar_hash import NARHash
from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from nix_daemon_protocol.wire_time import Time

from . import optimise
from .builder.refscan import scan_for_references
from .content_address import ContentAddress, Method, content_addressed_path, new_hash, parse_any_sha256
from .errors import PynixdError
from .hintfmt import magenta
from .nar_fs import ArchiveError, copy_path, dump_path, restore_path
from .register import Registration
from .signing import check_signatures, key_settings, public_keys
from .source import BlockingReader, Prefixed, read_up_to
from .utils import MTIME_STORE, nix32_encode

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Iterator, Mapping
    from pathlib import Path

    from nix_daemon_protocol.protocol import Verbosity

    from .engine import StoreEngine
    from .local_store_db import SyncReader
    from .source import Source

    Report = Callable[[Verbosity, str], Awaitable[None]]
    # Makes a path's files at the path it is given, and answers the SHA-256 and size of their NAR. Blocking.
    Stage = Callable[[Path], tuple[bytes, int]]

log = structlog.get_logger(__name__)

IGNORED_ACLS = frozenset({"security.selinux", "system.nfs4_acl", "security.csm"})
"""The default of `ignored-acls` (`local-settings.hh`)."""
SUPPORTS_ACL = hasattr(os, "listxattr")
"""Python has `listxattr` on Linux alone, where Nix sets `NIX_SUPPORT_ACL`."""

_COUNTER = itertools.count(random.getrandbits(32))


class AddError(PynixdError):
    """Nix refuses this import, and the message is Nix's."""


@dataclass(frozen=True)
class ImportSettings:
    """What `addToStore` reads of the daemon's settings, from `nix config show --json`.

    `require-sigs` is the daemon's alone: `runDaemon` builds the store config
    before a client connects (`daemon.cc:489`). The keys are read at the first
    import, after `SetOptions`, so a trusted client's overrides apply to them.
    """

    require_sigs: bool = True
    trusted_public_keys: tuple[str, ...] = ()
    secret_key_files: tuple[str, ...] = ()
    auto_optimise_store: bool = False
    fsync_store_paths: bool = False
    fsync_metadata: bool = True
    """A store that keeps its rows durable keeps the files under them durable too (`_placement`)."""
    sync_before_registering: bool = False
    nar_buffer_size: int = 32 * 1024 * 1024
    ignored_acls: frozenset[str] = IGNORED_ACLS
    #: The daemon's own `experimental-features`; a client's are ignored (`daemon.cc:278`).
    experimental_features: frozenset[str] = frozenset()

    @classmethod
    def from_nix_config(cls, config: Mapping[str, Any]) -> ImportSettings:
        def value(name: str) -> Any:
            return config[name]["value"]

        return cls(
            require_sigs=bool(value("require-sigs")),
            trusted_public_keys=tuple(value("trusted-public-keys")),
            secret_key_files=tuple(value("secret-key-files")),
            auto_optimise_store=bool(value("auto-optimise-store")),
            fsync_store_paths=bool(value("fsync-store-paths")),
            fsync_metadata=bool(config.get("fsync-metadata", {}).get("value", True)),
            # Not on Windows (`local-settings.hh:252`).
            sync_before_registering=bool(config.get("sync-before-registering", {}).get("value", False)),
            nar_buffer_size=int(config.get("nar-buffer-size", {}).get("value", 32 * 1024 * 1024)),
            # Only with `NIX_SUPPORT_ACL`, Linux's (`local-settings.hh:607`).
            ignored_acls=frozenset(config.get("ignored-acls", {}).get("value", IGNORED_ACLS)),
            experimental_features=frozenset(_words(value("experimental-features"))),
        )


def _words(raw: Any) -> list[str]:
    return raw.split() if isinstance(raw, str) else list(raw or ())


@dataclass(slots=True)
class _Gate:
    """This process's tasks that want one path lock, queued on the event loop."""

    lock: anyio.Lock = field(default_factory=anyio.Lock)
    users: int = 0


_GATES: dict[str, _Gate] = {}


@dataclass
class PathLock:
    """`PathLocks` of one path (`pathlocks.cc:71`): `flock` on `<path>.lock`, retried while stale."""

    path: Path
    _fd: int = field(default=-1, init=False)
    _gate: _Gate | None = field(default=None, init=False)

    @property
    def lock_path(self) -> str:
        return f"{self.path}.lock"

    def acquire(self) -> None:
        """Blocks until the lock is held. Call it from a worker thread."""
        self._lock(wait=True)

    async def acquire_async(self) -> None:
        """`acquire` in a worker thread, after this process's other holders and waiters for the path.

        Two `flock`s of one file from one process conflict like two processes'. A waiter blocks a worker
        thread, and the holder needs worker threads to finish: 40 imports of one path filled anyio's 40
        threads and deadlocked sg1's central. So only one task per path waits in `flock`, and the others
        wait on the event loop. Release with `release_locks`, from the same task.
        """
        key = self.lock_path
        gate = _GATES.setdefault(key, _Gate())
        gate.users += 1
        try:
            await gate.lock.acquire()
            try:
                # Not cancellable: an abandoned `flock` would hold the lock with no owner to release it.
                await anyio.to_thread.run_sync(self.acquire)
            except BaseException:
                gate.lock.release()
                raise
        except BaseException:
            _leave(key, gate)
            raise
        self._gate = gate

    def open_gate(self) -> None:
        """Let this process's next waiter for the path try `flock`; nothing for a lock taken without a gate."""
        gate, self._gate = self._gate, None
        if gate is not None:
            gate.lock.release()
            _leave(self.lock_path, gate)

    def try_acquire(self) -> bool:
        """`lockPaths(..., wait = false)`: `False` when another process holds the lock."""
        return self._lock(wait=False)

    def _lock(self, *, wait: bool) -> bool:
        while True:
            fd = os.open(self.lock_path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX if wait else fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                os.close(fd)
                return False
            # A holder that finished wrote "d" and unlinked the file: this lock guards nothing.
            if os.fstat(fd).st_size == 0:
                self._fd = fd
                return True
            os.close(fd)

    def release(self, *, delete: bool) -> None:
        """`PathLocks::unlock`; *delete* is `setDeletion(true)`, which writes the stale token first."""
        if self._fd < 0:
            return
        if delete:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(self.lock_path)
            os.write(self._fd, b"d")
        os.close(self._fd)
        self._fd = -1


async def acquire_all(locks: Iterable[PathLock]) -> None:
    """`acquire_async` each of *locks* in order. A failure or a cancel releases those already held, so the
    caller's own `release_locks` need only cover a call that returned."""
    held = list(locks)
    try:
        for lock in held:
            await lock.acquire_async()
    except BaseException:
        await release_locks(held, delete=False)
        raise


def _leave(key: str, gate: _Gate) -> None:
    gate.users -= 1
    if gate.users == 0:
        _GATES.pop(key, None)


RELEASE_SECONDS = 30.0
"""How long a caller waits for its path locks to go; past it the worker thread goes on and releases them."""


async def release_locks(locks: Iterable[PathLock], *, delete: bool) -> None:
    """`PathLock.release` of each of *locks*, in a worker thread, shielded from the caller's cancellation.

    An unlink, a write and a close stall on a slow disk, and on the event loop they stall every
    client: the functional suite hung 8 tests in `PathLock.release` under host I/O load (nixidae/nixidae#1545).
    """
    held = list(locks)
    if not held:
        return

    def release() -> None:
        for lock in held:
            lock.release(delete=delete)

    try:
        with anyio.CancelScope(shield=True), anyio.move_on_after(RELEASE_SECONDS):
            await anyio.to_thread.run_sync(release, abandon_on_cancel=True)
    finally:
        for lock in held:
            lock.open_gate()


@dataclass
class TempDir:
    """`LocalStore::createTempDirInStore` (`local-store.cc:1335`): `tmp-<pid>-<n>`, 0700, locked."""

    path: Path
    fd: int

    @classmethod
    def create(cls, real_store_dir: Path) -> TempDir:
        while True:
            path = real_store_dir / f"tmp-{os.getpid()}-{next(_COUNTER) & 0xFFFFFFFF}"
            try:
                os.mkdir(path, 0o700)
            except FileExistsError:
                continue
            try:
                fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
            except FileNotFoundError:
                # The GC took it between the mkdir and the open.
                continue
            fcntl.flock(fd, fcntl.LOCK_EX)
            if path.exists():
                return cls(path, fd)
            os.close(fd)

    def remove(self) -> None:
        delete_path(self.path)
        os.close(self.fd)


def delete_path(path: Path) -> None:
    """`deletePath`: the whole tree, made writable first, and no error when it is absent."""
    if not os.path.lexists(path):
        return
    if os.path.islink(path) or not os.path.isdir(path):
        os.unlink(path)
        return
    _delete_tree(path)


def _open_to_delete(name: str | Path, dir_fd: int | None) -> int:
    """A directory, made writable, opened without following a link."""
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
    try:
        fd = os.open(name, flags, dir_fd=dir_fd)
    except PermissionError:
        os.chmod(name, 0o700, dir_fd=dir_fd)
        fd = os.open(name, flags, dir_fd=dir_fd)
    os.fchmod(fd, 0o700)
    return fd


def _delete_tree(path: Path) -> None:
    """Delete the directory *path* in one pass, through descriptors, so a link swapped in is never followed.

    `shutil.rmtree` after an `os.walk` that makes each directory writable reads every directory twice and stats each
    entry: for a chroot of 2000 inputs, 1.4 s of CPU over 50 builds (nixidae/nixidae#1594).
    """
    # (descriptor, the parent's descriptor, name, names of subdirectories left)
    open_dirs: list[tuple[int, int | None, str | Path, list[str]]] = []

    def enter(name: str | Path, parent: int | None) -> None:
        fd = _open_to_delete(name, parent)
        subdirectories: list[str] = []
        open_dirs.append((fd, parent, name, subdirectories))
        with os.scandir(fd) as entries:
            files: list[str] = []
            for entry in entries:
                (subdirectories if entry.is_dir(follow_symlinks=False) else files).append(entry.name)
        for file in files:
            os.unlink(file, dir_fd=fd)

    try:
        enter(path, None)
        while open_dirs:
            fd, parent, name, subdirectories = open_dirs[-1]
            if subdirectories:
                enter(subdirectories.pop(), fd)
                continue
            open_dirs.pop()
            os.close(fd)
            os.rmdir(name, dir_fd=parent)
    finally:
        for fd, _parent, _name, _subdirectories in open_dirs:
            os.close(fd)


class HashingReader:
    """The `TeeSource` into a `HashSink` of `addToStore`: what the restore reads, hashed and counted."""

    def __init__(self, read: Callable[[int], bytes], algo: str = "sha256") -> None:
        self._read = read
        self.hasher = new_hash(algo)
        self.size = 0

    def __call__(self, n: int) -> bytes:
        data = self._read(n)
        self.hasher.update(data)
        self.size += len(data)
        return data


class HashModulo:
    """`HashModuloSink` (`references.cc:104`): a hash with each self-reference zeroed, then `|<offset>` per match.

    `RewritingSink` keeps the last `len - 1` bytes back, so a match across two
    pieces is found; matches never overlap, since zeros are not Nix32.

    NIX-DEFECT (#23): Nix 2.34's `RewritingSink::operator()` calls `rewriteStrings(s, rewrites)` without its
    `matches` (`references.cc:77` of 2.34), so `HashModuloSink::finish` hashes no offset. A tree with its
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


def content_hash(
    ca: ContentAddress, path: Path, hash_part: str, dump: Callable[[Path], Iterable[bytes]], *, positions: bool = True
) -> bytes:
    """The hash `addToStore` takes of the restored tree to check its address (`local-store.cc:1099`).

    *dump* is `nar_fs.dump_path`; a flat or text address hashes the file's bytes, and a Git
    address takes `git::dumpHash`, with no modulo.
    """
    if ca.method is Method.GIT:
        return git_hash(path, ca.algo)[1]
    sink = HashModulo(ca.algo, hash_part.encode(), positions=positions)
    if ca.method is Method.NAR:
        for piece in dump(path):
            sink.update(piece)
    elif ca.method in (Method.FLAT, Method.TEXT):
        if not stat.S_ISREG(os.lstat(path).st_mode):
            raise AddError(f"file '{magenta(path)}' is not a regular file")
        with open(path, "rb") as file:
            while piece := file.read(64 * 1024):
                sink.update(piece)
    else:
        raise AddError(f"pynixd does not hash the content address method '{ca.method}'")
    return sink.finish()


class GitMode(IntEnum):
    """`git::Mode` (`git.hh`): the raw mode of a tree entry."""

    DIRECTORY = 0o40000
    REGULAR = 0o100644
    EXECUTABLE = 0o100755
    SYMLINK = 0o120000


def git_blob_prefix(size: int) -> bytes:
    """`git::dumpBlobPrefix`: the header of a blob of *size* bytes."""
    return b"blob %d\0" % size


def git_tree(entries: Iterable[tuple[bytes, int, bytes]]) -> bytes:
    """`git::dumpTree`: the tree object of (name, mode, digest) entries.

    Entries sort by name as bytes, a directory's name with a trailing `/`.
    """
    keyed = sorted(
        (name + b"/" if mode == GitMode.DIRECTORY else name, name, mode, digest) for name, mode, digest in entries
    )
    body = b"".join(b"%o %s\0" % (mode, name) + digest for _, name, mode, digest in keyed)
    return b"tree %d\0" % len(body) + body


def git_hash(path: Path, algo: str) -> tuple[GitMode, bytes]:
    """`git::dumpHash` (`libutil/git.cc:314`): the Git mode and object hash of *path*."""
    st = os.lstat(path)
    h = new_hash(algo)
    if stat.S_ISREG(st.st_mode):
        h.update(git_blob_prefix(st.st_size))
        with open(path, "rb") as file:
            while piece := file.read(64 * 1024):
                h.update(piece)
        return (GitMode.EXECUTABLE if st.st_mode & stat.S_IXUSR else GitMode.REGULAR), h.digest()
    if stat.S_ISLNK(st.st_mode):
        target = os.readlink(os.fsencode(path))
        h.update(git_blob_prefix(len(target)) + target)
        return GitMode.SYMLINK, h.digest()
    if stat.S_ISDIR(st.st_mode):
        entries = []
        for name in os.listdir(os.fsencode(path)):
            mode, digest = git_hash(path / os.fsdecode(name), algo)
            entries.append((name, mode, digest))
        h.update(git_tree(entries))
        return GitMode.DIRECTORY, h.digest()
    raise AddError(f"file '{magenta(str(path))}' has an unsupported type")


def _walk(path: str) -> Iterator[str]:
    yield path
    if stat.S_ISDIR(os.lstat(path).st_mode):
        for name in os.listdir(path):
            yield from _walk(os.path.join(path, name))


class InvalidOwnership(Exception):
    """A file of a build's output that its build user does not own: `ln /etc/shadow $out/foo`."""

    def __init__(self, path: str) -> None:
        super().__init__(path)
        self.path = path


def canonicalise(
    path: Path,
    ignored_acls: frozenset[str] = IGNORED_ACLS,
    *,
    uid_range: tuple[int, int] | None = None,
    seen: set[tuple[int, int]] | None = None,
) -> None:
    """`canonicalisePathMetaData` (`posix-fs-canonicalise.cc:42`).

    With *uid_range*, a build's: a file owned outside it raises `InvalidOwnership`, unless it is a hard link to
    an inode in *seen*, which this call or an earlier one over the same build chowned already (`:91`).
    """
    euid, egid = os.geteuid(), os.getegid()
    if seen is None:
        seen = set()
    for at in _walk(os.fspath(path)):
        st = os.lstat(at)
        if not (stat.S_ISREG(st.st_mode) or stat.S_ISDIR(st.st_mode) or stat.S_ISLNK(st.st_mode)):
            raise AddError(f"file '{magenta(at)}' has an unsupported type")
        if uid_range is not None and not uid_range[0] <= st.st_uid <= uid_range[1]:
            if stat.S_ISDIR(st.st_mode) or (st.st_dev, st.st_ino) not in seen:
                raise InvalidOwnership(at)
            continue
        seen.add((st.st_dev, st.st_ino))
        try:
            # `NIX_SUPPORT_ACL` (`posix-fs-canonicalise.cc:61`): Linux's; Nix on darwin keeps every attribute.
            names = os.listxattr(at, follow_symlinks=False) if SUPPORTS_ACL else []
        except OSError as error:
            if error.errno not in (errno.ENOTSUP, errno.ENODATA):
                raise
            names = []
        for name in names:
            if name not in ignored_acls:
                os.removexattr(at, name, follow_symlinks=False)
        if not stat.S_ISLNK(st.st_mode):
            mode = stat.S_IMODE(st.st_mode)
            is_dir = stat.S_ISDIR(st.st_mode)
            if (mode != 0o444 or is_dir) and mode != 0o555:
                os.chmod(at, 0o444 | (0o111 if st.st_mode & stat.S_IXUSR or is_dir else 0))
        # Nix compares whole seconds (`st_mtime`).
        if int(st.st_mtime) != MTIME_STORE:
            os.utime(at, ns=(st.st_atime_ns, MTIME_STORE * 1_000_000_000), follow_symlinks=False)
        if st.st_uid != euid:
            os.lchown(at, euid, egid)


def check_import_signatures(
    engine: StoreEngine,
    info: ValidPathInfo,
    settings: ImportSettings,
    overrides: Mapping[str, str],
    warnings: list[str],
) -> None:
    """`pathInfoIsUntrusted` and its refusal (`local-store.cc:1048`); *warnings* gets what Nix prints on the way.

    *overrides* are a client's `SetOptions`, which reach the keys (not `require-sigs`).
    """
    trusted, secret_files = key_settings(settings.trusted_public_keys, settings.secret_key_files, overrides)
    try:
        good = check_signatures(info, public_keys(trusted, secret_files), str(engine.layout.store_dir), warnings.append)
    except ValueError as error:
        raise AddError(str(error)) from error
    if not good:
        raise AddError(f"cannot add path '{magenta(info.path)}' because it lacks a signature by a trusted key")


def _sri(digest: bytes) -> str:
    return "sha256-" + base64.b64encode(digest).decode()


def nar_stage(source: Source) -> Stage:
    """The NAR from *source*, restored and hashed as it is read: `addToStore`'s `TeeSource` (`local-store.cc:1080`)."""

    def stage(staged: Path) -> tuple[bytes, int]:
        reader = HashingReader(BlockingReader(source))
        restore_path(staged, reader)
        return reader.hasher.digest(), reader.size

    return stage


def tree_stage(tree: Path) -> Stage:
    """*tree*'s files copied by the kernel (`nar_fs.copy_path`), then the copy hashed.

    The copy is hashed, not *tree*: a source that changed between a hash and the copy would
    register the copy under a hash that is not its own.
    """

    def stage(staged: Path) -> tuple[bytes, int]:
        copy_path(tree, staged)
        return _nar_hash(staged)

    return stage


async def add_nar(
    engine: StoreEngine,
    info: ValidPathInfo,
    source: Source,
    *,
    repair: bool,
    ignored_acls: frozenset[str] = IGNORED_ACLS,
    auto_optimise: bool | None = None,
    fsync: bool | None = None,
    report: Report | None = None,
) -> None:
    """`LocalStore::addToStore` after the signature check, for a path the client has temp-rooted.

    It reads the NAR from *source*, or nothing when the path is valid. What
    is left is the caller's: the rest of the frames (`FramedSource`,
    `daemon.cc:946`), or the rest of a `Bounded` path (`EnsureRead::finish`,
    `daemon.cc:564`).
    """
    await add_staged(
        engine,
        info,
        nar_stage(source),
        repair=repair,
        ignored_acls=ignored_acls,
        auto_optimise=auto_optimise,
        fsync=fsync,
        report=report,
    )


async def add_staged(
    engine: StoreEngine,
    info: ValidPathInfo,
    stage: Stage,
    *,
    repair: bool,
    ignored_acls: frozenset[str] = IGNORED_ACLS,
    auto_optimise: bool | None = None,
    fsync: bool | None = None,
    report: Report | None = None,
) -> None:
    """`add_nar` with the files made by *stage*: the NAR hash, size and address checks are the same."""
    path = str(info.path)
    try:
        real = engine.layout.real_path(info.path)
    except ValueError as error:
        raise AddError(str(error)) from error
    if not repair and await engine.is_valid_path_uncached(path):
        return
    lock = PathLock(real)
    await lock.acquire_async()
    delete_lock = False
    try:
        if not repair and await engine.is_valid_path_uncached(path):
            delete_lock = True
            return
        async with one_unit(engine, {path: real}):
            await _stage_into_place(
                engine, info, real, stage, await _placement(engine, ignored_acls, repair, auto_optimise, fsync)
            )
            with anyio.CancelScope(shield=True):
                await engine.register_valid_paths([info], report)
        delete_lock = True
    finally:
        await release_locks([lock], delete=delete_lock)


async def import_nar(
    engine: StoreEngine,
    info: ValidPathInfo,
    source: Source,
    *,
    dont_check_sigs: bool,
    repair: bool = False,
    tree: Path | None = None,
) -> None:
    """AddToStoreNar for pynixd's own callers: the substitution queue and the HTTP cache's upload.

    *tree* is the path's files in a store on this machine: they are copied by the kernel
    (`tree_stage`), and *source* is not read.

    No client session holds the path, so the import holds its own temporary
    root, as the daemon worker of a transfer connection did.
    """
    stage = tree_stage(tree) if tree is not None else nar_stage(source)
    settings = await engine.settings()
    if not dont_check_sigs and settings.require_sigs:
        warnings: list[str] = []
        try:
            check_import_signatures(engine, info, settings, {}, warnings)
        finally:
            for warning in warnings:
                log.warning("import_signature_warning", path=str(info.path), warning=warning)
    roots = engine.temp_roots()
    try:
        if not await roots.add(info.path):
            raise AddError(f"pynixd cannot write a temporary root for '{magenta(info.path)}'")
        await add_staged(engine, info, stage, repair=repair, ignored_acls=settings.ignored_acls)
    finally:
        with anyio.CancelScope(shield=True):
            await roots.close()


async def _stage_into_place(
    engine: StoreEngine,
    info: ValidPathInfo,
    real: Path,
    stage: Stage,
    placement: Placement,
) -> None:
    path = str(info.path)
    temp = await anyio.to_thread.run_sync(TempDir.create, engine.layout.real_store_dir)
    try:
        staged = temp.path / "x"
        try:
            got, size = await anyio.to_thread.run_sync(stage, staged)
        except ArchiveError as error:
            raise AddError(str(error)) from error
        expected = parse_any_sha256(str(info.info.nar_hash))
        if got != expected:
            specified = _sri(expected)
            raise AddError(
                f"hash mismatch importing path '{magenta(path)}';\n"
                f"  specified: {magenta(specified)}\n  got:       {magenta(_sri(got))}"
            )
        if size != info.info.nar_size:
            raise AddError(
                f"size mismatch importing path '{magenta(path)}';\n"
                f"  specified: {magenta(info.info.nar_size)}\n  got:       {magenta(size)}"
            )
        if info.info.ca:
            specified_ca = ContentAddress.parse(str(info.info.ca))
            hash_part = path.rsplit("/", 1)[-1][:32]
            positions = engine.hashes_self_reference_positions
            actual = await anyio.to_thread.run_sync(
                lambda: content_hash(specified_ca, staged, hash_part, dump_path, positions=positions)
            )
            if actual != specified_ca.digest:
                raise AddError(
                    f"ca hash mismatch importing path '{magenta(path)}';\n"
                    f"  specified: {magenta(f'{specified_ca.algo}:{nix32_encode(specified_ca.digest)}')}\n"
                    f"  got:       {magenta(f'{specified_ca.algo}:{nix32_encode(actual)}')}"
                )
        await anyio.to_thread.run_sync(_move_into_place, staged, real, placement)
    finally:
        with anyio.CancelScope(shield=True):
            await anyio.to_thread.run_sync(temp.remove)


def _restore_flat(dest: Path, read: Callable[[int], bytes]) -> None:
    """`restorePath` with `FileSerialisationMethod::Flat`: the bytes to one file, mode 0666, to the end."""
    fd = os.open(dest, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC, 0o666)
    with os.fdopen(fd, "wb") as file:
        while piece := read(64 * 1024):
            file.write(piece)


def _nar_hash(path: Path) -> tuple[bytes, int]:
    sha256 = hashlib.sha256()
    size = 0
    for piece in dump_path(path):
        sha256.update(piece)
        size += len(piece)
    return sha256.digest(), size


async def add_dump(
    engine: StoreEngine,
    name: str,
    method: Method,
    algo: str,
    references: frozenset[str],
    source: Source,
    *,
    root: Callable[[str], Awaitable[None]],
    repair: bool = False,
    provenance: str = "",
    ignored_acls: frozenset[str] = IGNORED_ACLS,
    scan: bool = False,
    auto_optimise: bool | None = None,
    fsync: bool | None = None,
    report: Report | None = None,
) -> str:
    """`LocalStore::addToStoreFromDump` (`local-store.cc:1151`) for a flat, text, NAR or Git dump.

    With *repair* it restores over a valid path (`local-store.cc:1249`). With *scan* the references are
    those of *references* the dump names (`filterReferences`), for `AddToStoreScanning`.

    The path is known only once the dump is read. A dump of at most
    `nar-buffer-size` whose hash needs no files is hashed in memory, and a path
    already valid then writes nothing, as in Nix: a read-only store answers it
    (`read-only-store.sh:21`). Any other dump goes to a temporary directory
    first. *root* temp-roots the path before the validity check.
    """
    prefix, whole = b"", False
    if not scan and method is not Method.GIT:
        prefix, whole = await read_up_to(source, (await engine.settings()).nar_buffer_size)
    if whole:
        hasher = new_hash(algo)
        hasher.update(prefix)
        path = _dump_path(ContentAddress(method, algo, hasher.digest()), name, references, engine)
        await root(path)
        if not repair and await engine.is_valid_path_uncached(path):
            return path
    temp = await anyio.to_thread.run_sync(TempDir.create, engine.layout.real_store_dir)
    try:
        staged = temp.path / "x"
        reader = HashingReader(BlockingReader(Prefixed(prefix, source)), algo)
        # A Git dump comes as a NAR (`daemon.cc:430`).
        restore = _restore_flat if method in (Method.FLAT, Method.TEXT) else restore_path
        try:
            await anyio.to_thread.run_sync(restore, staged, reader)
        except ArchiveError as error:
            raise AddError(str(error)) from error
        if method is Method.GIT:
            digest = (await anyio.to_thread.run_sync(git_hash, staged, algo))[1]
        else:
            digest = reader.hasher.digest()
        if scan:
            candidates = [StorePath(ref) for ref in references]
            found = await anyio.to_thread.run_sync(scan_for_references, staged, candidates)
            references = frozenset(str(ref) for ref in found)
        ca = ContentAddress(method, algo, digest)
        if not whole:
            path = _dump_path(ca, name, references, engine)
            await root(path)
            if not repair and await engine.is_valid_path_uncached(path):
                return path
        real = engine.layout.real_path(path)
        lock = PathLock(real)
        await lock.acquire_async()
        delete_lock = False
        try:
            if repair or not await engine.is_valid_path_uncached(path):
                placement = await _placement(engine, ignored_acls, repair, auto_optimise, fsync)
                async with one_unit(engine, {path: real}):
                    await anyio.to_thread.run_sync(_move_into_place, staged, real, placement)
                    # A NAR dump hashed with SHA-256 is the NAR hash already (`local-store.cc:1304`).
                    if method is Method.NAR and algo == "sha256":
                        nar_hash, nar_size = ca.digest, reader.size
                    else:
                        nar_hash, nar_size = await anyio.to_thread.run_sync(_nar_hash, real)
                    info = ValidPathInfo(
                        path=StorePath(path=path),
                        info=UnkeyedValidPathInfo(
                            nar_hash=NARHash(hash=nar_hash.hex()),
                            references={StorePath(path=ref) for ref in references},
                            registration_time=Time(ts=0),
                            nar_size=nar_size,
                            ultimate=False,
                            sigs=set(),
                            ca=WireContentAddress(value=ca.render()),
                            provenance=provenance,
                        ),
                    )
                    with anyio.CancelScope(shield=True):
                        await engine.register_valid_paths([info], report)
            delete_lock = True
        finally:
            await release_locks([lock], delete=delete_lock)
        return path
    finally:
        with anyio.CancelScope(shield=True):
            await anyio.to_thread.run_sync(temp.remove)


@dataclass(frozen=True, slots=True)
class FlatFile:
    """A file staged in a `TempDir` of the store, with the hashes of its bytes."""

    digest: bytes
    """SHA-256 of the bytes: the content address."""
    nar_hash: bytes
    nar_size: int
    staged: Path


class FlatHasher:
    """The SHA-256 of a file's bytes, and of the NAR that holds them, for a file of *size* bytes."""

    def __init__(self, size: int) -> None:
        self._size = size
        self._flat = hashlib.sha256()
        self._nar = hashlib.sha256(
            b"".join(map(_nar_text, (b"nix-archive-1", b"(", b"type", b"regular", b"contents")))
            + size.to_bytes(8, "little")
        )

    def update(self, data: bytes) -> None:
        self._flat.update(data)
        self._nar.update(data)

    def finish(self, staged: Path) -> FlatFile:
        self._nar.update(b"\0" * (-self._size % 8) + _nar_text(b")"))
        return FlatFile(self._flat.digest(), self._nar.digest(), _FLAT_NAR_FRAME + self._size + -self._size % 8, staged)


def _nar_text(value: bytes) -> bytes:
    return len(value).to_bytes(8, "little") + value + b"\0" * (-len(value) % 8)


_FLAT_NAR_FRAME = (
    sum(len(_nar_text(text)) for text in (b"nix-archive-1", b"(", b"type", b"regular", b"contents", b")")) + 8
)


def flat_path(name: str, digest: bytes, store_dir: str) -> str:
    """The store path of the file whose bytes have the SHA-256 *digest*."""
    return content_addressed_path(ContentAddress(Method.FLAT, "sha256", digest), name, (), store_dir)


@dataclass(frozen=True, slots=True)
class PlacedFile:
    """A staged file, and the row that makes it valid."""

    registration: Registration
    staged: Path


def flat(name: str, file: FlatFile, store_dir: str) -> PlacedFile:
    """*file* as the path its bytes name."""
    registration = Registration(
        path=flat_path(name, file.digest, store_dir),
        nar_hash=file.nar_hash,
        registration_time=int(time.time()),
        deriver=None,
        nar_size=file.nar_size,
        ultimate=False,
        sigs=(),
        ca=ContentAddress(Method.FLAT, "sha256", file.digest).render(),
        references=frozenset(),
        derivation_outputs={},
    )
    return PlacedFile(registration, file.staged)


async def add_placed(
    engine: StoreEngine,
    files: Iterable[PlacedFile],
    register: Callable[[list[Registration]], Awaitable[None]],
) -> None:
    """Many files whose paths are known before: one thread call and one transaction. A valid path stays as it is."""
    by_path = {file.registration.path: file for file in files}
    valid = {str(path) for path in await engine.query_valid_paths(by_path)}
    # Every caller takes the locks in one order.
    wanted = sorted(path for path in by_path if path not in valid)
    if not wanted:
        return
    real = {path: engine.layout.real_store_dir / path.rsplit("/", 1)[-1] for path in wanted}
    locks: list[PathLock] = []

    def lock_all() -> None:
        for path in wanted:
            lock = PathLock(real[path])
            lock.acquire()
            locks.append(lock)

    delete_locks = False
    try:
        # Not cancellable, as in `add_dump`.
        await anyio.to_thread.run_sync(lock_all)
        taken = {str(path) for path in await engine.query_valid_paths(wanted)}
        placement = await _placement(engine, IGNORED_ACLS, False, None, None)

        placing = [path for path in wanted if path not in taken]

        def place() -> None:
            for path in placing:
                _move_into_place(by_path[path].staged, real[path], placement)

        async with one_unit(engine, {path: real[path] for path in placing}):
            await anyio.to_thread.run_sync(place)
            if placing:
                with anyio.CancelScope(shield=True):
                    await register([by_path[path].registration for path in placing])
        delete_locks = True
    finally:
        await release_locks(locks, delete=delete_locks)


async def valid_dump(
    engine: StoreEngine,
    name: str,
    method: Method,
    algo: str,
    references: frozenset[str],
    source: Source,
    *,
    root: Callable[[str], Awaitable[None]],
    reader: SyncReader | None = None,
) -> tuple[str | None, Source]:
    """The path of a dump that is valid already, and the source to read the dump from otherwise.

    The check `add_dump` makes before it writes anything (`local-store.cc:1151`), for a dump that goes to the
    daemon: at most `nar-buffer-size` of it is read and hashed, and *root* holds the path before the check. A
    dump that is larger, a Git dump, or one Nix cannot make a path of gives `None`, and the source given back
    holds the bytes read, then the rest.
    """
    if method is Method.GIT:
        return None, source
    prefix, whole = await read_up_to(source, (await engine.settings()).nar_buffer_size)
    rest = Prefixed(prefix, source)
    if not whole:
        return None, rest
    hasher = new_hash(algo)
    hasher.update(prefix)
    try:
        path = content_addressed_path(
            ContentAddress(method, algo, hasher.digest()), name, references, str(engine.layout.store_dir)
        )
    except ValueError:
        return None, rest
    await root(path)
    return (path if await engine.is_valid_path(path, reader=reader) else None), rest


def _dump_path(ca: ContentAddress, name: str, references: frozenset[str], engine: StoreEngine) -> str:
    try:
        return content_addressed_path(ca, name, references, str(engine.layout.store_dir))
    except ValueError as error:
        raise AddError(str(error)) from error


@asynccontextmanager
async def one_unit(engine: StoreEngine, real: Mapping[str, Path]) -> AsyncIterator[None]:
    """Files moved into place and their rows: on any failure, a path with no row loses its files.

    The caller holds each path's lock and shields the commit, so a row either committed or did not. A path whose
    row committed keeps its files whatever failed after: deleting them would make the damage of nixidae/nixidae#1699.
    """
    try:
        yield
    except BaseException:
        with anyio.CancelScope(shield=True):
            valid = {str(path) for path in await engine.query_valid_paths(real)}
            orphans = [files for path, files in real.items() if path not in valid]
            if orphans:
                await anyio.to_thread.run_sync(_remove_orphans, orphans)
        raise


def _remove_orphans(orphans: list[Path]) -> None:
    for files in orphans:
        try:
            delete_path(files)
        except OSError as error:
            # The next add of the path deletes what is left (`_move_into_place`).
            log.warning("orphan_not_removed", path=str(files), error=str(error))


async def _placement(
    engine: StoreEngine, ignored_acls: frozenset[str], repair: bool, auto_optimise: bool | None, fsync: bool | None
) -> Placement:
    """`auto-optimise-store` and `fsync-store-paths`: each the session's override, else the store's setting.

    A store with `fsync-metadata` on syncs every path, whatever a session asks: a durable row over files a crash
    can lose is a valid path with wrong contents (nixidae/nixidae#1699).
    """
    settings = await engine.settings()
    optimising = settings.auto_optimise_store if auto_optimise is None else auto_optimise
    return Placement(
        ignored_acls,
        engine.layout.links_dir if optimising else None,
        repair,
        settings.fsync_metadata or (settings.fsync_store_paths if fsync is None else fsync),
    )


def recursive_sync(path: Path) -> None:
    """`recursiveSync` (`file-system.cc:336`): each regular file under *path*, then each directory, the last visited
    first. A symlink is not synced."""
    mode = os.lstat(path).st_mode
    if stat.S_ISREG(mode):
        _fsync(path, os.O_RDONLY)
        return
    if not stat.S_ISDIR(mode):
        return
    pending = [path]
    directories: list[Path] = []
    while pending:
        current = pending.pop()
        with os.scandir(current) as entries:
            for entry in entries:
                if entry.is_dir(follow_symlinks=False):
                    pending.append(current / entry.name)
                elif entry.is_file(follow_symlinks=False):
                    _fsync(current / entry.name, os.O_RDONLY)
        directories.append(current)
    for directory in reversed(directories):
        _fsync(directory, os.O_RDONLY | os.O_DIRECTORY)


def sync_store_path(path: Path) -> None:
    """`recursiveSync` and `syncParent` (`file-system.cc:326`), as `fsync-store-paths` asks before registration.

    Nix also starts the writeback of each file as it restores (`startFsync`, `fs-sink.cc:233`). That is a hint
    with no effect on what reaches the disk, and Python has no `sync_file_range`.
    """
    recursive_sync(path)
    _fsync(path.parent, os.O_RDONLY | os.O_DIRECTORY, follow=True)


def _fsync(path: Path, flags: int, *, follow: bool = False) -> None:
    fd = os.open(path, flags | os.O_CLOEXEC | (0 if follow else os.O_NOFOLLOW))
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _move_into_place(staged: Path, real: Path, settings: Placement) -> None:
    """Into place, then `canonicalisePathMetaData`, `optimisePath`, and with `fsync-store-paths` the sync
    (`local-store.cc:1131`, `:1293`)."""
    # A path left by an import that crashed before it registered: Nix deletes it even without repair.
    delete_path(real)
    os.rename(staged, real)
    canonicalise(real, settings.ignored_acls)
    if settings.links_dir is not None:
        settings.links_dir.mkdir(parents=True, exist_ok=True)
        optimise.optimise_path(
            real,
            set(),
            real_store_dir=real.parent,
            links_dir=settings.links_dir,
            stats=optimise.OptimiseStats(),
            repair=settings.repair,
        )
    if settings.fsync:
        sync_store_path(real)


@dataclass(frozen=True)
class Placement:
    """What `_move_into_place` does after the rename. *links_dir* is set with `auto-optimise-store`, and *fsync*
    with `fsync-store-paths`."""

    ignored_acls: frozenset[str]
    links_dir: Path | None = None
    repair: bool = False
    fsync: bool = False
