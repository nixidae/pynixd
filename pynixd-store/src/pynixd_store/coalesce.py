"""One read at a time that answers everyone who asked before it began.

A build with a large graph starts a goal per node, and each asks the database about one path. As a query each, 1464 of
them queued for eight connections, and a client's own read behind them took 6.5 s (nixidae/nixidae#2281).
"""

from __future__ import annotations

import copy
import time
from typing import TYPE_CHECKING, Final

import anyio

from .background import task_name
from .database import DatabaseBusy
from .parts import Kind, Part, tell
from .uncut import cut_after

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping

__all__ = ["CoalescedReads"]

_PATIENCE_S: Final = 130.0
"""How long a caller waits for the reads of others, and after how long a read is cut. Longer than the wait for a connection
(``_READ_PATIENCE_S`` of :mod:`sqlite_db`), whose error names who has the connections.

A read in SQLite that hangs in its thread, as on a frozen disk, ends no earlier than the thread does."""


class _Batch[K, V]:
    """The keys of one read, and what came of it. With neither *answer* nor *error*, no read answers it: its callers ask again."""

    __slots__ = ("answer", "done", "error", "keys")

    def __init__(self, key: K) -> None:
        self.keys: dict[K, None] = {key: None}
        self.done = anyio.Event()
        self.answer: Mapping[K, V] | None = None
        self.error: Exception | None = None


class CoalescedReads[K, V]:
    """Lookups of one key each, over *read*, which answers many keys at once and leaves out what it does not find.

    A lookup never joins a read that has begun, so its answer is never older than its question: a caller that roots a
    path and then asks whether it is valid depends on that order.

    No task of its own. The first caller opens a batch and leads it: it waits for the read before, closes the batch, reads,
    and tells the others. There is no turn that one caller hands to the next, because a caller that has left would keep it,
    and every later lookup would wait for ever (nixidae/nixidae#2364).
    """

    def __init__(self, read: Callable[[list[K]], Awaitable[Mapping[K, V]]]) -> None:
        self._read = read
        self._name = task_name(read)
        self._open: _Batch[K, V] | None = None
        """Who asks now joins it. Its read has not begun."""
        self._one = anyio.Lock(fast_acquire=True)
        """The leader that reads has it. One more leader at most waits for it, with the open batch."""

    async def get(self, key: K) -> V | None:
        """What *read* answers for *key*, or ``None``.

        An error of the read reaches everyone it was for. :exc:`DatabaseBusy` after :data:`_PATIENCE_S` of waiting for
        others, or of a read. A cancelled scope of :mod:`anyio` ends a caller that
        leads when its read is over, and any other one at once.
        """
        until = time.monotonic() + _PATIENCE_S
        while (batch := self._open) is not None:
            batch.keys[key] = None
            await self._wait(batch.done.wait, until)
            if batch.error is not None:
                raise _own(batch.error)
            if batch.answer is not None:
                return batch.answer.get(key)
        return await self._lead(key, until)

    async def _lead(self, key: K, until: float) -> V | None:
        batch = self._open = _Batch[K, V](key)
        try:
            # Without the shield, leaders that leave one after the other in mid-read keep the callers that stay waiting.
            # `Task.cancel()` goes through it.
            with anyio.CancelScope(shield=True):
                if self._one.locked():
                    # Its own patience: when it is over, the batch has no answer, and the others ask again with theirs.
                    await self._wait(self._one.acquire, until)
                else:
                    await self._one.acquire()
                try:
                    self._open = None
                    # The shield keeps out the caller's own limit, so a read that never ends needs one here.
                    with cut_after(_PATIENCE_S, self._too_long):
                        found = await self._read(list(batch.keys))
                    batch.answer = found
                except Exception as error:
                    batch.error = error
                    raise
                finally:
                    self._one.release()
        finally:
            if self._open is batch:
                self._open = None
            batch.done.set()
        return found.get(key)

    async def _wait(self, wait: Callable[[], Awaitable[object]], until: float) -> None:
        """*wait* for another caller's read, and tell of it."""
        asked = time.monotonic()
        failed: str | None = None
        try:
            with cut_after(until - asked, self._too_long):
                await wait()
        except BaseException as error:
            failed = type(error).__name__
            raise
        finally:
            waited = time.monotonic() - asked
            tell(Part(self._name, waited, {Kind.SHARED_READ: waited}, error=failed))

    def _too_long(self) -> DatabaseBusy:
        return DatabaseBusy(f"{self._name}: a shared read did not end in {_PATIENCE_S:.0f} s")


def _own(error: Exception) -> Exception:
    """A copy of *error* for one caller, with *error* as its cause: tasks that raise one object write into one traceback."""
    try:
        own = copy.copy(error)
    except Exception:  # noqa: BLE001 -- a class whose arguments do not make it again
        return error
    own.__cause__ = error
    return own
