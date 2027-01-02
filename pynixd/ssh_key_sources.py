"""SSH keys that a plugin names, and the connections that logged in with one of them.

``docs/design/ssh-key-sources.md`` says why it works like this. It loads no :mod:`asyncssh`: a pynixd without an SSH
listener has the empty :class:`KeySources` too.
"""

from __future__ import annotations

import itertools
import time
from typing import TYPE_CHECKING, Final

import anyio
import anyio.to_thread
import structlog

from . import _optional, metrics

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    import asyncssh

log = structlog.get_logger(__name__)

MAX_KEYS: Final = 10_000
NAMED_IN_LOG: Final = 3
"""How many labels, or keys that were left out, one line of the log names."""


class KeySources:
    """The keys of every source, for all listening sockets of a server."""

    def __init__(self) -> None:
        self._sets: list[KeySet] = []
        self._logins: dict[asyncssh.SSHServerConnection, bytes] = {}
        """The connections whose newest key a source admitted, with its public part."""

    def __bool__(self) -> bool:
        return bool(self._sets)

    def new_set(self, name: str) -> KeySet:
        """An empty set of the source *name*."""
        made = KeySet(name, self)
        self._sets.append(made)
        return made

    def drop(self, gone: KeySet) -> None:
        """Forget *gone*, and end the sessions of its keys."""
        self._sets.remove(gone)
        self.end_removed()

    def labels_of(self, public_data: bytes) -> tuple[str, ...] | None:
        """What the sources call the key with *public_data*; ``None`` when none of them names it."""
        found = [labels for one in self._sets if (labels := one.keys.get(public_data)) is not None]
        return tuple(dict.fromkeys(itertools.chain.from_iterable(found))) if found else None

    def note(self, conn: asyncssh.SSHServerConnection, public_data: bytes) -> None:
        """A source admitted *conn*. The caller waits for nothing between :meth:`labels_of` and this call."""
        self._logins[conn] = public_data

    def forget(self, conn: asyncssh.SSHServerConnection) -> None:
        self._logins.pop(conn, None)

    def end_removed(self) -> None:
        """Abort each connection whose key no source names now."""
        gone = [conn for conn, public_data in self._logins.items() if self.labels_of(public_data) is None]
        for conn in gone:
            self.forget(conn)
            # `abort` and not `close`: a peer that reads nothing would hold a closing socket.
            conn.abort()
        if gone:
            log.info("ssh_sessions_ended", reason="no source names their key any more", connections=len(gone))


class KeySet:
    """The keys of one plugin. Each of them is :attr:`~pynixd.serde.auth.Role.USER`, and a key file goes before it."""

    def __init__(self, name: str, sources: KeySources) -> None:
        self.name = name
        self.keys: Mapping[bytes, tuple[str, ...]] = {}
        """The labels of each key, by its public part."""
        self._sources = sources
        self._replacing = anyio.Lock()
        self._left_out: tuple[str, ...] = ()
        metrics.SSH_SOURCE_KEYS.labels(plugin=name).set(0)

    async def replace(self, keys: Iterable[tuple[str, str]]) -> None:
        """Admit *keys* and no others: every key that counts now, as ``"type base64"`` and a label for the log.

        It ends each session of a key that no source names any more. pynixd leaves out an entry that is no good key, with
        a warning. :exc:`ValueError` for more than :data:`MAX_KEYS` entries, and the keys before stay.

        Call it only with an answer that is complete: an empty one ends every session of this source.
        """
        entries = list(itertools.islice(keys, MAX_KEYS + 1))
        if len(entries) > MAX_KEYS:
            raise ValueError(f"more than {MAX_KEYS} SSH keys")
        # In the order of the calls: a slow older list must not come after a newer one, and bring a removed key back.
        async with self._replacing:
            read = await anyio.to_thread.run_sync(lambda: _optional.ssh_auth.read_source_keys(entries))
            self.keys = read.keys
            self._sources.end_removed()
            metrics.SSH_SOURCE_KEYS.labels(plugin=self.name).set(len(read.keys))
            metrics.SSH_SOURCE_REPLACED.labels(plugin=self.name).set(time.time())
            if read.left_out and read.left_out != self._left_out:
                log.warning(
                    "ssh_source_keys_left_out",
                    plugin=self.name,
                    keys=list(read.left_out)[:NAMED_IN_LOG],
                    count=len(read.left_out),
                )
            self._left_out = read.left_out
