"""The start of a store that somebody waits for: how long it may take, and one start for all who wait.

``docs/design/waits.md``, change 6. nixidae/nixidae#2386.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import anyio
import structlog

from .constants import HANDSHAKE_TIMEOUT, SSH_NG_BUILDER_CONNECT_TIMEOUT, STORE_START_LIMIT
from .exceptions import PynixdError
from .store.daemon import DaemonStore
from .store.engine_store import EngineStore

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Hashable

    from .store.base import Store

log = structlog.get_logger(__name__)


def dials(store: Store) -> bool:
    """Whether *store*'s start reaches another machine, so :data:`STORE_START_LIMIT` bounds it."""
    return not isinstance(store, EngineStore)


async def start_limit(store: Store) -> float | None:
    """:data:`STORE_START_LIMIT`, longer by what *store*'s login and handshake may take beyond the defaults it holds.

    ``None`` for a store that does not dial.
    """
    if not dials(store):
        return None
    if not isinstance(store, DaemonStore):
        return STORE_START_LIMIT
    beyond = await store.dial_limit() + store.handshake_limit - SSH_NG_BUILDER_CONNECT_TIMEOUT - HANDSHAKE_TIMEOUT
    return STORE_START_LIMIT + max(0.0, beyond)


@dataclass(eq=False, slots=True)
class _Start[V]:
    done: anyio.Event = field(default_factory=anyio.Event)
    outcome: list[V] = field(default_factory=list)
    """Its one value, or nothing when it raised or its owner stopped it."""
    error: Exception | None = None


class SharedStarts[K: Hashable, V]:
    """One start for each key at a time, in a task of its owner, whatever number of clients wait for it.

    A client that leaves ends its own wait alone: the start goes on for the others, and its failure still counts when
    nobody is left. Not a lock for each key: each waiter would then repeat the start that the one before it lost. In
    :class:`~pynixd_store.memo.Memo` the first caller runs the work itself, and its end is the end of that run.
    """

    def __init__(self, spawn: Callable[..., object]) -> None:
        """*spawn* starts a task that outlives the caller, as :meth:`Background.spawn` does."""
        self._spawn = spawn
        self._running: dict[K, _Start[V]] = {}

    async def run(self, key: K, start: Callable[[], Awaitable[V]]) -> V:
        """What the start of *key* gives: the running one, or else *start*, which raises to each caller that waits."""
        running = self._running.get(key)
        if running is None:
            running = _Start[V]()
            self._spawn(self._run, key, running, start)
            self._running[key] = running
        await running.done.wait()
        if running.error is not None:
            raise running.error
        if not running.outcome:
            raise PynixdError("pynixd stops, and the start of a store did not end")
        return running.outcome[0]

    async def _run(self, key: K, running: _Start[V], start: Callable[[], Awaitable[V]]) -> None:
        try:
            running.outcome.append(await start())
        except Exception as e:
            # Each waiter raises it, and nobody may wait. Raised here, it would end the owner.
            log.exception("store_start_raised")
            running.error = e
        finally:
            if self._running.get(key) is running:
                del self._running[key]
            running.done.set()
