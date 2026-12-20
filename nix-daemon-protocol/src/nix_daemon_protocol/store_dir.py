"""The two store directories of the store that this process serves.

Nix keeps two, and so does this module. ``LocalFSStore`` of Nix names them
``storeDir`` and ``realStoreDir``, and they are not always the same directory:

- **The store directory is the one in a store path.** It is what
  ``builtins.storeDir`` answers, and it is the text in front of the hash of
  every path on the wire. ``NIX_STORE_DIR`` sets it, and the default is
  ``/nix/store``.
- **The real store directory is where the files are.** ``--store <root>`` of Nix
  puts them at ``<root>/nix/store``, and it changes no store path. So a chroot
  store answers ``/nix/store/abc-foo`` and keeps that path at
  ``<root>/nix/store/abc-foo``.

The two are equal in the usual case, and :func:`real_store_dir` answers
:func:`store_dir` until something sets it.

Read the wire with :func:`store_dir`, and read the file system with
:func:`real_store_dir`. A confusion of the two made pynixd send a derivation to
the daemon with an incomplete ``inputSrcs``, because it could not find the input
``.drv`` files on disk. The daemon then found no reference in the output it
built, and registered a path that names none of the paths it needs.

One value of each for the whole process, as ``settings.nixStore`` is in Nix. The
client and the daemon exchange a whole path and the handshake does not
negotiate the part in front of the hash, so a client of a store at another
directory gets an error and not a translation.

**So one process cannot proxy two stores whose store directories differ, and
this is on purpose.** Nix keeps the live value on ``StoreDirConfig``, one per
store, and moving it there would fix this. Carl, 2026-09-16: not worth doing
for the proxy. A different store directory means ``NIX_STORE_DIR``, which
bootstraps everything from source, and nobody does it for a store they serve.
The case people do use is a chroot store, which keeps ``/nix/store`` in the path
and moves only the files -- that is :func:`real_store_dir` above, and it already
works.

**A reader of a recording is not the proxy, and it does need this.** Nix's own
functional suite gives every test its own ``NIX_STORE_DIR``, so the paths in a
recording of that suite belong to a store that this process does not serve and
never will. Asking this module instead of the recording refuses every path and
reports every test as a difference -- issue #37, and it is what stopped the
differential run of #39 from saying anything. :func:`reading_store_dir` below is for
that reader: it is scoped, so nothing it does reaches the values a served
store set. Carl, 2026-09-16, reversing the line above for this case: "the
recorder is the truth".

``pynixd/config.py`` takes a per-store :attr:`store_dir` and ``pynixd/instance.py``
writes it into the global here. With two stores the last writer wins and
nothing says so.

This module holds the values, and not :mod:`pynixd`, because :mod:`nix_daemon_protocol`
decodes a store path and must not import :mod:`pynixd`.
"""

from __future__ import annotations

import contextlib
import os
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator

DEFAULT_STORE_DIR = "/nix/store"

_store_dir: str | None = None
_real_store_dir: str | None = None
_store_prefix_cache: str | None = None
"""The store directory with its separator, resolved once.

:func:`store_prefix` runs per store path built and per path stringified, thousands
of times a build, and the value follows :data:`_store_dir` alone. Every writer of
:data:`_store_dir` clears this through :func:`_invalidate_prefix`; :func:`set_real_store_dir`
does not touch it, because the real directory holds the files and the prefix
names the paths.
"""


def _invalidate_prefix() -> None:
    """Forget the resolved prefix, so the next read resolves it again."""
    global _store_prefix_cache
    _store_prefix_cache = None


def _absolute(path: str | os.PathLike[str], what: str) -> str:
    value = str(path).rstrip("/")
    if not value.startswith("/"):
        raise ValueError(f"the {what} must be an absolute path: {path!r}")
    return value


def store_dir() -> str:
    """The directory in a store path, with no separator at the end."""
    global _store_dir
    if _store_dir is None:
        _store_dir = os.environ.get("NIX_STORE_DIR", "").rstrip("/") or DEFAULT_STORE_DIR
    return _store_dir


def store_prefix() -> str:
    """The store directory with a separator at the end."""
    global _store_prefix_cache
    if _store_prefix_cache is None:
        _store_prefix_cache = store_dir() + "/"
    return _store_prefix_cache


def real_store_dir() -> str:
    """The directory on the file system that holds the store paths."""
    if _real_store_dir is None:
        return store_dir()
    return _real_store_dir


def set_store_dir(path: str | os.PathLike[str]) -> None:
    """Give the process the directory that a store path names.

    ``NIX_STORE_DIR`` answers this already, so few callers need it.
    """
    global _store_dir
    _store_dir = _absolute(path, "store directory")
    _invalidate_prefix()


def set_real_store_dir(path: str | os.PathLike[str]) -> None:
    """Give the process the directory that holds the files of the store.

    The daemon calls this once, before it accepts a connection, with
    ``<root>/nix/store`` of the store that it serves.
    """
    global _real_store_dir
    _real_store_dir = _absolute(path, "real store directory")


def reset_store_dir() -> None:
    """Forget both values, so that the next reader finds them again.

    A test uses this. Production code calls the two setters instead.
    """
    global _store_dir, _real_store_dir
    _store_dir = None
    _real_store_dir = None
    _invalidate_prefix()


@contextlib.contextmanager
def reading_store_dir(path: str | os.PathLike[str] | None) -> Iterator[None]:
    """Read paths of the store at *path* for the length of this block.

    For a reader of something another store wrote -- a recording, a database,
    a dump. ``None`` changes nothing, which is what a recording with no store
    directory in it asks for.

    Both values move together: a recording names the directory that is in its
    paths, and says nothing about where those files were on the machine that
    made it, so leaving :func:`real_store_dir` behind would point it at a store that
    has nothing to do with the recording.
    """
    global _store_dir, _real_store_dir
    if path is None:
        yield
        return
    previous = (_store_dir, _real_store_dir)
    _store_dir = _absolute(path, "store directory")
    _real_store_dir = None
    _invalidate_prefix()
    try:
        yield
    finally:
        _store_dir, _real_store_dir = previous
        _invalidate_prefix()


def in_store_dir(path: str) -> bool:
    """True when *path* is a path inside the store directory."""
    return path.startswith(store_prefix())


def on_disk(path: str) -> str:
    """Where *path*, which is a whole store path, is on the file system.

    A chroot store answers ``/nix/store/abc-foo`` and keeps the file at
    ``<root>/nix/store/abc-foo``. This turns the first into the second, and
    leaves a path of a store that is not a chroot store alone.
    """
    prefix = store_prefix()
    if not path.startswith(prefix):
        raise ValueError(f"{path!r} is not a path of the store at {store_dir()!r}")
    return f"{real_store_dir()}/{path[len(prefix) :]}"
