"""The certificates that pynixd's own HTTPS requests trust: OpenSSL's default file, read again when it changes.

aiohttp makes one TLS context when it is imported, and uses it for the life of the process. A CA file that another
program writes after that, as on the first boot of a node, would never be read. So each request names :func:`context`::

    session.get(url, ssl=await ca_trust.context())

A connection that is open keeps the context it was made with. aiohttp pools connections by context, so a request after a
change opens a new one.
"""

from __future__ import annotations

import os
import ssl
import time
from typing import TYPE_CHECKING, Final

import anyio
import anyio.to_thread
import structlog

if TYPE_CHECKING:
    from collections.abc import Callable

log = structlog.get_logger(__name__)

NIX_CERT_FILE_ENV: Final = "NIX_SSL_CERT_FILE"
"""What nixpkgs' OpenSSL reads before ``SSL_CERT_FILE``. Python's :func:`ssl.get_default_verify_paths` does not name it."""

LOOK_EVERY: Final = 1.0
"""Seconds. A cache that failed to open waits longer than this before its next try."""

Stamp = tuple[tuple[str, tuple[int, int, int, int] | None], ...]
"""Each file that may hold the certificates, with its device, inode, change time and size; ``None`` if it is not there."""


class CaTrust:
    """One TLS context, made again when one of :func:`files` is new, gone or another.

    A worker thread looks at the files, as a disk that hangs must not stop the event loop, and at most once in *every*
    seconds: a thread for each request would cost more than the request's own work here.
    """

    def __init__(self, every: float = LOOK_EVERY, now: Callable[[], float] = time.monotonic) -> None:
        self._every = every
        self._now = now
        self._made: tuple[Stamp, ssl.SSLContext] | None = None
        self._looked = 0.0
        self._lock = anyio.Lock()

    async def context(self) -> ssl.SSLContext:
        if (made := self._made) is not None and self._now() - self._looked < self._every:
            return made[1]
        async with self._lock:
            made = self._made
            if made is not None and self._now() - self._looked < self._every:
                return made[1]
            found = await anyio.to_thread.run_sync(_look, made)
            self._looked = self._now()
            if made is not None and found is not made:
                log.info("ca_certificates_changed", files=[name for name, _ in found[0]])
            self._made = found
            return found[1]


def files() -> list[str]:
    """The files OpenSSL would take the certificates from now, whether they exist or not.

    Asked each time: with no file in ``/etc``, nixpkgs' OpenSSL names one of the default Nix profile as its default, and
    the one in ``/etc`` as soon as it is there. A directory of certificates (``SSL_CERT_DIR``) is not here: OpenSSL looks
    into it at each handshake.
    """
    paths = ssl.get_default_verify_paths()
    named = (os.environ.get(NIX_CERT_FILE_ENV), os.environ.get(paths.openssl_cafile_env), paths.openssl_cafile)
    return [name for name in named if name]


def _look(made: tuple[Stamp, ssl.SSLContext] | None) -> tuple[Stamp, ssl.SSLContext]:
    """*made* while the files are as they were then, else a new context."""
    # Before the read: a change during it gives another stamp, and the next look reads again.
    stamp = tuple((name, _file_stamp(name)) for name in files())
    return made if made is not None and made[0] == stamp else (stamp, _new_context())


def _file_stamp(name: str) -> tuple[int, int, int, int] | None:
    try:
        found = os.stat(name)
    except OSError:
        return None
    return found.st_dev, found.st_ino, found.st_ctime_ns, found.st_size


def _new_context() -> ssl.SSLContext:
    """As ``_make_ssl_context`` of aiohttp makes its own."""
    made = ssl.create_default_context()
    made.set_alpn_protocols(("http/1.1",))
    return made


_process: Final = CaTrust()


async def context() -> ssl.SSLContext:
    """The TLS context for a request that starts now."""
    return await _process.context()
