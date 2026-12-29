"""
SFTP server that only exposes PSI/cgroup monitoring files.

Allows remote pynixd instances to read resource pressure metrics
over SFTP while restricting access to everything else.
"""

from __future__ import annotations

import contextlib
import inspect
import os
from pathlib import Path
from typing import TYPE_CHECKING, cast

import anyio.to_thread
import asyncssh
from anyio import Path as AsyncPath
from asyncssh.constants import (
    FX_NO_SUCH_FILE,
    FX_PERMISSION_DENIED,
    FXF_CREAT,
    FXF_TRUNC,
    FXF_WRITE,
)

from nix_daemon_protocol.store_dir import store_dir

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator

_StatResult = os.stat_result | asyncssh.SFTPAttrs
_VfsResult = os.statvfs_result | asyncssh.SFTPVFSAttrs

_ALLOWED_PATHS: frozenset[str] = frozenset(
    {
        "/sys/fs/cgroup/cpu.pressure",
        "/sys/fs/cgroup/memory.pressure",
        "/sys/fs/cgroup/io.pressure",
        "/sys/fs/cgroup/cpu.max",
        "/sys/fs/cgroup/cpu.stat",
        "/sys/fs/cgroup/memory.current",
        "/sys/fs/cgroup/memory.max",
        "/proc/pressure/cpu",
        "/proc/pressure/memory",
        "/proc/pressure/io",
        "/proc/stat",
        "/proc/meminfo",
    }
)

_ALLOWED_DIRS: frozenset[str] = frozenset(
    {str(Path(p).parent) for p in _ALLOWED_PATHS}
    | {
        "/sys/fs/cgroup",
        "/sys/fs",
        "/sys",
        "/proc/pressure",
        "/proc",
    }
)


class PSIMonitorSFTPServer(asyncssh.SFTPServer):
    """SFTP server that only serves PSI/cgroup monitoring files.

    All read operations (open, read, stat, scandir) are restricted to
    the specific paths in _ALLOWED_PATHS and their parent directories.
    Write operations always fail with permission denied.
    """

    # asyncssh awaits what a handler returns, so each one is a coroutine: the client names the path, and resolving
    # or opening a path on a hung mount stalls whatever thread asks.
    async def _resolve(self, path: bytes) -> str:
        return str(await AsyncPath(path.decode()).resolve())

    def _is_allowed_path(self, path: str) -> bool:
        return path in _ALLOWED_PATHS or path in _ALLOWED_DIRS

    async def _allowed(self, path: bytes) -> bytes:
        """The path that *path* resolves to, when it is allowed.

        A handler acts on this answer and never on *path*: a link in *path* can change after the check, and no
        user can place a link under ``/proc`` or ``/sys``. nixidae/security#92.
        """
        resolved = await self._resolve(path)
        if not self._is_allowed_path(resolved):
            raise asyncssh.SFTPError(FX_NO_SUCH_FILE, "Access denied")
        return resolved.encode()

    async def open(self, path: bytes, pflags: int, attrs: asyncssh.SFTPAttrs) -> object:  # type: ignore[override]  # asyncssh awaits it
        """Open a file for read-only access, checking against allowed paths."""
        allowed = await self._allowed(path)
        if pflags & (FXF_WRITE | FXF_CREAT | FXF_TRUNC):
            raise asyncssh.SFTPError(FX_PERMISSION_DENIED, "Read only")
        return await anyio.to_thread.run_sync(super().open, allowed, pflags, attrs)

    async def stat(self, path: bytes) -> _StatResult:  # type: ignore[override]  # asyncssh awaits it
        """Stat a file, restricted to allowed paths."""
        allowed = await self._allowed(path)
        found = await anyio.to_thread.run_sync(super().stat, allowed)
        return await found if inspect.isawaitable(found) else found

    async def lstat(self, path: bytes) -> _StatResult:  # type: ignore[override]  # asyncssh awaits it
        """Lstat a file, restricted to allowed paths; a link outside them answers for what it names."""
        allowed = await self._allowed(path)
        found = await anyio.to_thread.run_sync(super().lstat, allowed)
        return await found if inspect.isawaitable(found) else found

    async def scandir(self, path: bytes) -> AsyncIterator[asyncssh.SFTPName]:
        """List directory entries, filtering out disallowed paths."""
        allowed = await self._allowed(path)
        parent = Path(allowed.decode())
        # asyncssh types its generator as an `AsyncIterator`.
        entries_gen = cast("AsyncGenerator[asyncssh.SFTPName]", super().scandir(allowed))
        async with contextlib.aclosing(entries_gen) as entries:
            async for entry in entries:
                entry_name = entry.filename.decode() if isinstance(entry.filename, bytes) else entry.filename
                entry_path = str(await (AsyncPath(parent) / entry_name).resolve())
                if self._is_allowed_path(entry_path):
                    yield entry

    def setstat(self, path: bytes, attrs: asyncssh.SFTPAttrs) -> None:
        """Deny attribute changes — server is read-only."""
        raise asyncssh.SFTPError(FX_PERMISSION_DENIED, "Read only")

    def fsetstat(self, file_obj: object, attrs: asyncssh.SFTPAttrs) -> None:
        """Deny attribute changes on open file handles."""
        raise asyncssh.SFTPError(FX_PERMISSION_DENIED, "Read only")

    def remove(self, path: bytes) -> None:
        """Deny file removal — server is read-only."""
        raise asyncssh.SFTPError(FX_PERMISSION_DENIED, "Read only")

    def mkdir(self, path: bytes, attrs: asyncssh.SFTPAttrs) -> None:
        """Deny directory creation — server is read-only."""
        raise asyncssh.SFTPError(FX_PERMISSION_DENIED, "Read only")

    def rmdir(self, path: bytes) -> None:
        """Deny directory removal — server is read-only."""
        raise asyncssh.SFTPError(FX_PERMISSION_DENIED, "Read only")

    def rename(self, oldpath: bytes, newpath: bytes) -> None:
        """Deny renames — server is read-only."""
        raise asyncssh.SFTPError(FX_PERMISSION_DENIED, "Read only")

    def symlink(self, oldpath: bytes, newpath: bytes) -> None:
        """Deny symlink creation — server is read-only."""
        raise asyncssh.SFTPError(FX_PERMISSION_DENIED, "Read only")

    def write(self, file_obj: object, offset: int, data: bytes) -> int:
        """Deny writes — server is read-only."""
        raise asyncssh.SFTPError(FX_PERMISSION_DENIED, "Read only")

    def link(self, oldpath: bytes, newpath: bytes) -> None:
        """Deny hardlink creation — server is read-only."""
        raise asyncssh.SFTPError(FX_PERMISSION_DENIED, "Read only")

    def lock(self, file_obj: object, offset: int, length: int, flags: int) -> None:
        """Deny file locking — server is read-only."""
        raise asyncssh.SFTPError(FX_PERMISSION_DENIED, "Read only")

    def unlock(self, file_obj: object, offset: int, length: int) -> None:
        """Deny file unlocking — server is read-only."""
        raise asyncssh.SFTPError(FX_PERMISSION_DENIED, "Read only")

    # asyncssh answers every method below for any path, as the daemon's user, unless it is
    # overridden: `posix_rename` is `os.replace` and `lsetstat` is chmod, chown and utime, both
    # offered at SFTP version 3 (nixidae/security#55). A method asyncssh adds later fails
    # `tests/unit/test_sftp_reaches_monitoring_files_only.py` until this class answers it.

    def posix_rename(self, oldpath: bytes, newpath: bytes) -> None:
        """Deny renames — server is read-only."""
        raise asyncssh.SFTPError(FX_PERMISSION_DENIED, "Read only")

    def lsetstat(self, path: bytes, attrs: asyncssh.SFTPAttrs) -> None:
        """Deny attribute changes — server is read-only."""
        raise asyncssh.SFTPError(FX_PERMISSION_DENIED, "Read only")

    def open56(self, path: bytes, desired_access: int, flags: int, attrs: asyncssh.SFTPAttrs) -> object:
        """Deny the SFTP 5 and 6 open; the server speaks version 3, whose :meth:`open` checks the path."""
        raise asyncssh.SFTPError(FX_PERMISSION_DENIED, "Read only")

    async def readlink(self, path: bytes) -> bytes:  # type: ignore[override]  # asyncssh awaits it
        """Read a link, restricted to allowed paths."""
        allowed = await self._allowed(path)
        found = await anyio.to_thread.run_sync(super().readlink, allowed)
        return await found if inspect.isawaitable(found) else found

    async def realpath(self, path: bytes) -> bytes:  # type: ignore[override]  # asyncssh awaits it
        """Resolve a path, restricted to allowed paths: a resolution names what a link points at."""
        allowed = await self._allowed(path)
        found = await anyio.to_thread.run_sync(super().realpath, allowed)
        return await found if inspect.isawaitable(found) else found

    async def exists(self, path: bytes) -> bool:
        """Whether an allowed path exists; nothing is said of any other."""
        resolved = await self._resolve(path)
        return self._is_allowed_path(resolved) and await AsyncPath(resolved).exists()

    async def statvfs(self, path: bytes) -> _VfsResult:  # type: ignore[override]  # asyncssh awaits it
        """The file system of an allowed path or of the store, which :meth:`SSHStore._sftp_disk` asks about."""
        resolved = await self._resolve(path)
        if not self._is_allowed_path(resolved) and resolved != str(await AsyncPath(store_dir()).resolve()):
            raise asyncssh.SFTPError(FX_NO_SUCH_FILE, "Access denied")
        found = await anyio.to_thread.run_sync(super().statvfs, resolved.encode())
        return await found if inspect.isawaitable(found) else found
