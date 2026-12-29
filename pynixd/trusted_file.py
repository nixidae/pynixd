"""Read a file that pynixd runs, only when nobody but its owners can change it: docs/design/rules.md, "The permission check".

A rule runs in pynixd's process, as root. So whoever can write the file, or put another one in its place, is root.
Whom pynixd trusts, and what is no finding: docs/trust.md. The text that a trusted client sends in ``pynixd-rule`` is no
file, and the client's role is its check (:data:`pynixd.command_options.TRUSTED_ONLY`).
"""

from __future__ import annotations

import contextlib
import errno
import os
import stat
import sys
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from collections.abc import Set

MAX_LINKS: Final = 40
"""As Linux's own ``ELOOP``."""
MAX_BYTES: Final = 128 << 10
"""Linux takes no longer argument (``MAX_ARG_STRLEN``), so no client sends a longer rule either."""
NOBODY: Final = 65534
"""Who a user namespace shows as the owner of a file whose own owner it does not map."""

_ROOT = Path("/")
"""Where a path starts. A test puts a tree of its own there: `/tmp` is open to everybody."""

# Only a search permission is needed on a directory, and O_PATH asks for no other.
_DIRECTORY: Final = os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC | (os.O_PATH if sys.platform == "linux" else 0)
# Without O_NONBLOCK, the open of a FIFO waits for a writer.
_FILE: Final = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC


class UntrustedFileError(ValueError):
    """A file that somebody else can change, or that is no such file; the text names the part of the path."""


@dataclass(frozen=True, slots=True)
class Owners:
    """Who may be able to change a file that pynixd runs."""

    users: Set[int]
    store_dir: Path
    """The one directory that a group may write: it is sticky, and only the daemon makes entries there. As the kernel
    resolves it."""
    only_store: bool = False
    """Accept no file outside :attr:`store_dir`."""
    in_store: Set[int] = frozenset()
    """Who counts in the store besides :attr:`users`: whoever owns pynixd's own code there. A container or a guest that
    has the store of its host shows root's files as :data:`NOBODY`'s, and pynixd runs from these files already."""

    @classmethod
    def of_this_process(cls, store_dir: Path) -> Owners:
        # An ACL of macOS that lets somebody write shows in no mode bit.
        store = Path(os.path.realpath(store_dir))
        code = Path(os.path.realpath(__file__))
        in_store = frozenset({code.stat().st_uid}) if code.is_relative_to(store) else frozenset()
        users = frozenset({0, os.geteuid()})
        return cls(users, store, only_store=sys.platform == "darwin", in_store=in_store)


def read_trusted(path: Path, owners: Owners | None, max_bytes: int = MAX_BYTES) -> bytes:
    """The bytes of the regular file *path*. Raises :exc:`UntrustedFileError`, and :exc:`OSError` for a missing file.

    ``None`` for *owners* asks who can change it of nobody.
    """
    descriptor, here = _open(path, owners)
    if not stat.S_ISREG(os.fstat(descriptor).st_mode):
        os.close(descriptor)
        raise UntrustedFileError(f"'{here}' is not a regular file")
    with open(descriptor, "rb") as file:  # noqa: PTH123 -- a descriptor, not a path
        text = file.read(max_bytes + 1)
    if len(text) > max_bytes:
        raise UntrustedFileError(f"'{here}' is larger than {max_bytes >> 10} KiB")
    return text


def check_trusted(path: Path, owners: Owners) -> None:
    """Refuse the file or directory *path* as :func:`read_trusted` does. What is in a directory is not looked at."""
    os.close(_open(path, owners)[0])


def open_trusted_directory(path: Path, owners: Owners, *, make: bool = False) -> int:
    """A descriptor of the directory *path*, checked as :func:`read_trusted` checks a file.

    *make*: what is missing of the path is made. The directory itself gets mode 0700, and those above it 0755.
    """
    descriptor, here = _open(path, owners, make=make)
    if not stat.S_ISDIR(os.fstat(descriptor).st_mode):
        os.close(descriptor)
        raise UntrustedFileError(f"'{here}' is not a directory")
    return descriptor


def _open(path: Path, owners: Owners | None, *, make: bool = False) -> tuple[int, Path]:
    """A checked descriptor of *path*, and where it is with every link followed.

    One descriptor for each directory, and no link followed by the kernel: nobody can change a part of the path between
    its check and its use, since the directory that holds it passed the check already.
    """
    if not path.is_absolute():
        raise UntrustedFileError(f"'{path}' is not an absolute path")
    todo = deque(path.parts[1:])
    links = 0
    held = [os.open(_ROOT, _DIRECTORY)]
    names: list[str] = []
    try:
        _check(Path("/"), os.fstat(held[0]), owners)
        while todo:
            name = todo.popleft()
            if name == "..":
                if names:
                    names.pop()
                    os.close(held.pop())
                continue
            here = Path("/", *names, name)
            if make:
                # Another build may make it at the same moment.
                with contextlib.suppress(FileExistsError):
                    os.mkdir(name, 0o755 if todo else 0o700, dir_fd=held[-1])
            found = os.stat(name, dir_fd=held[-1], follow_symlinks=False)
            if stat.S_ISLNK(found.st_mode):
                _check(here, found, owners)
                links += 1
                if links > MAX_LINKS:
                    raise UntrustedFileError(f"'{path}' leads through more than {MAX_LINKS} links")
                target = Path(os.readlink(name, dir_fd=held[-1]))
                if target.is_absolute():
                    names.clear()
                    while len(held) > 1:
                        os.close(held.pop())
                todo.extendleft(reversed(target.parts[1:] if target.is_absolute() else target.parts))
                continue
            if stat.S_ISDIR(found.st_mode):
                held.append(os.open(name, _DIRECTORY, dir_fd=held[-1]))
                names.append(name)
                _check(here, os.fstat(held[-1]), owners)
                continue
            if todo:
                raise NotADirectoryError(errno.ENOTDIR, os.strerror(errno.ENOTDIR), str(here))
            held.append(os.open(name, _FILE, dir_fd=held[-1]))
            names.append(name)
            _check(here, os.fstat(held[-1]), owners)
        here = Path("/", *names)
        if owners is not None and owners.only_store and not here.is_relative_to(owners.store_dir):
            raise UntrustedFileError(f"'{here}' is not in {owners.store_dir}, and on macOS only a file there is safe")
        return held.pop(), here
    finally:
        for descriptor in held:
            os.close(descriptor)


def _check(here: Path, found: os.stat_result, owners: Owners | None) -> None:
    """Refuse what belongs to somebody else, or what a group or others can write."""
    if owners is None:
        return
    mode = stat.S_IMODE(found.st_mode)
    users = owners.users | owners.in_store if here.is_relative_to(owners.store_dir) else owners.users
    if found.st_uid not in users:
        why = " (root's files look so in a user namespace that does not map root)" if found.st_uid == NOBODY else ""
        allowed = " or ".join(str(user) for user in sorted(users))
        raise UntrustedFileError(f"'{here}' belongs to user {found.st_uid}{why}, and not to user {allowed}")
    # A link has no mode of its own.
    if stat.S_ISLNK(found.st_mode) or not mode & (stat.S_IWGRP | stat.S_IWOTH):
        return
    if here == owners.store_dir and mode & stat.S_ISVTX and not mode & stat.S_IWOTH:
        return
    who = "everybody" if mode & stat.S_IWOTH else f"group {found.st_gid}"
    raise UntrustedFileError(f"{who} can write '{here}' (mode {mode:04o})")
