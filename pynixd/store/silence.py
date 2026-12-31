"""The end of a connection whose store fell silent (``docs/design/liveness.md``, part K)."""

from __future__ import annotations

import dataclasses
from typing import TYPE_CHECKING, Final, Protocol

import anyio
import structlog

from ..constants import NEW_SESSION_LIMIT
from ..exceptions import error_text

if TYPE_CHECKING:
    from collections.abc import Iterator

    from ..connection import Connection
    from .pool import ConnectionPool

log = structlog.get_logger(__name__)

LOOKS: Final = 10
"""Looks without progress that make a limit, so a cut comes at most a tenth of the limit late."""


class Watched(Protocol):
    """The store whose connections :class:`SilenceWatch` looks at."""

    read_timeout: float

    @property
    def store_id(self) -> str: ...
    @property
    def pools(self) -> tuple[ConnectionPool, ...]: ...

    async def answer_handshake(self) -> None: ...
    def record_silence(self, window: float) -> None: ...


@dataclasses.dataclass(slots=True)
class _Quiet:
    progress: tuple[int, int, int]
    looks: int = 0
    asked: int = 0


class SilenceWatch:
    """Cuts each pooled connection of *store* that waited :attr:`Watched.read_timeout` for the store with no progress.

    A download is cut at once. Any other exchange may wait for a lock of the store and be right, so it is cut only
    when the store takes no new session.
    """

    def __init__(self, store: Watched) -> None:
        self._store = store
        self._quiet: dict[Connection, _Quiet] = {}

    async def run(self) -> None:
        """Look until the pools hold no connection."""
        while any(pool.all_conns for pool in self._store.pools):
            # Silence is the absence of an event. Looks are counted, not seconds: a loop that stood still adds one.
            await anyio.sleep(self._store.read_timeout / LOOKS)
            self._look()
            silent = [conn for conn, quiet in self._quiet.items() if quiet.looks >= LOOKS]
            for conn in [conn for conn in silent if conn.downloading]:
                self._cut(conn, "sent nothing")
                self._store.record_silence(self._store.read_timeout)
            if ask := [conn for conn in silent if not conn.downloading]:
                await self._ask(ask)

    def _waiting(self) -> Iterator[Connection]:
        for pool in self._store.pools:
            for conn in pool.all_conns:
                if conn.waits_for_peer and not conn.caller_watches:
                    yield conn

    def _look(self) -> None:
        now: dict[Connection, _Quiet] = {}
        for conn in self._waiting():
            before = self._quiet.get(conn)
            if before is not None and before.progress == conn.progress:
                before.looks += 1
                now[conn] = before
            else:
                now[conn] = _Quiet(conn.progress)
        self._quiet = now

    async def _ask(self, silent: list[Connection]) -> None:
        """Cut *silent* unless the store takes a new session. One question answers for all of them."""
        try:
            with anyio.fail_after(NEW_SESSION_LIMIT):
                await self._store.answer_handshake()
        except Exception as error:  # noqa: BLE001 -- any reason: the store takes no new session
            for conn in silent:
                if conn.waits_for_peer and self._quiet[conn].progress == conn.progress:
                    self._cut(conn, f"sent nothing and took no new session ({error_text(error)})")
            return
        for conn in silent:
            quiet = self._quiet[conn]
            quiet.looks = 0
            quiet.asked += 1
            # At one, two, four times the limit, and so on: nothing else names an exchange that waits for ever.
            if quiet.asked.bit_count() == 1:
                log.warning(
                    "silent_store_answers", store_id=self._store.store_id, asked=quiet.asked, **self._what(conn)
                )

    def _what(self, conn: Connection) -> dict[str, object]:
        return {
            "conn_id": conn.id,
            "op": conn.op_log[-1] if conn.op_log else "",
            "limit_s": self._store.read_timeout,
        }

    def _cut(self, conn: Connection, why: str) -> None:
        del self._quiet[conn]
        log.warning("silent_connection_cut", store_id=self._store.store_id, reason=why, **self._what(conn))
        conn.cut(f"pynixd: store {self._store.store_id} {why} for {self._store.read_timeout:g} s")
