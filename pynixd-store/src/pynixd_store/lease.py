"""The lease of the active instance on a PostgreSQL store database. nixidae/nixidae#1407.

``docs/design/upgrade-handover.md``, "The lease", is the design. One row in the store's own database names the
instance that may write, and its epoch. The server's clock judges expiry. The holder keeps a local deadline that
comes before the server's expiry, and a write transaction reads the epoch under ``FOR KEY SHARE``
(:mod:`postgres_db`), so an instance whose lease another one took fails its next write.

The lease code creates its table, not a migration: a standby waits on the table before it may migrate.
"""

from __future__ import annotations

import contextlib
import secrets
import time
from dataclasses import dataclass
from typing import Final

import anyio
import psycopg
import structlog

from .database import DatabaseError
from .postgres_db import LeaseLost, translated
from .postgres_schema import LEASE_TABLE, WRITER_NAME

log = structlog.get_logger(__name__)

__all__ = ["Lease", "LeaseTiming", "holder_name"]

_CHANNEL: Final = "pynixd_lease"
"""A release notifies this channel, so a standby takes the lease at once and does not wait out ``grace``."""
_CREATE_LOCK_KEY: Final = 0x70796E69786C
"""Two pods that create the table at once collide on the catalog; the second waits on this lock instead."""

_CREATE = (
    f"CREATE TABLE IF NOT EXISTS {LEASE_TABLE} ("
    "name TEXT PRIMARY KEY, holder TEXT, epoch BIGINT NOT NULL UNIQUE, expires TIMESTAMPTZ NOT NULL)"
)
"""``epoch`` carries the unique index on purpose: a take changes it and so takes ``FOR UPDATE``, which waits for the
writers' ``FOR KEY SHARE``. A renew changes ``expires`` only, takes ``FOR NO KEY UPDATE``, and waits for no writer."""
_SEED = f"INSERT INTO {LEASE_TABLE} (name, holder, epoch, expires) VALUES ('store', NULL, 0, '-infinity') ON CONFLICT DO NOTHING"
_TAKE = f"""
UPDATE {LEASE_TABLE}
SET holder = %(holder)s, epoch = epoch + 1, expires = clock_timestamp() + make_interval(secs => %(ttl)s)
WHERE name = 'store' AND (holder IS NULL OR expires + make_interval(secs => %(grace)s) < clock_timestamp())
RETURNING epoch
"""
_TAKEN_BY = f"""
SELECT holder, CASE WHEN isfinite(expires) THEN
    GREATEST(0, EXTRACT(EPOCH FROM expires + make_interval(secs => %(grace)s) - clock_timestamp())) ELSE 0 END, epoch
FROM {LEASE_TABLE} WHERE name = 'store'
"""
"""``isfinite``: a release and the seed set ``-infinity``, and PostgreSQL before 17 refuses to subtract it."""
_END_WRITERS = (
    "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity"
    " WHERE application_name = %s AND datname = current_database() AND pid <> pg_backend_pid()"
)
"""The backends of an expired epoch's write transactions. A role may end its own backends without superuser.
``pg_stat_activity`` lists every database of the server, and another store's database has epochs of its own."""
_RENEW = f"""
UPDATE {LEASE_TABLE} SET expires = clock_timestamp() + make_interval(secs => %(ttl)s)
WHERE name = 'store' AND epoch = %(epoch)s
RETURNING epoch
"""
_RELEASE = f"UPDATE {LEASE_TABLE} SET holder = NULL, expires = '-infinity' WHERE name = 'store' AND epoch = %s"


@dataclass(frozen=True, slots=True)
class LeaseTiming:
    """The lease's periods, in seconds. The design's "Defaults" says why each is what it is."""

    ttl: float = 15.0
    renew: float = 5.0
    grace: float = 10.0


def holder_name(pod: str) -> str:
    """*pod* and a random part: a restarted process takes the lease again under a new epoch."""
    return f"{pod}/{secrets.token_hex(4)}"


class Lease:
    """This instance's hold on the lease of one store database.

    :meth:`take` waits until the lease is this instance's; :meth:`keep` renews it until it is lost;
    :meth:`release` gives it up after the last write. :attr:`epoch` is what each write transaction checks
    (:class:`~pynixd_store.postgres_db.Fence`).

    *local_deadline* ``False`` is a test's control, never a deployment's: the instance then writes and renews
    past its local deadline, and a refused renew does not stop it, so only the database fence stands. *checks* ``False`` is the other control: a write
    transaction reads no lease, so only the local deadline stands.
    """

    def __init__(
        self,
        conninfo: str,
        holder: str,
        timing: LeaseTiming | None = None,
        *,
        local_deadline: bool = True,
        checks: bool = True,
        bucket_seconds: float = 5.0,
    ) -> None:
        self.conninfo = conninfo
        self.holder = holder
        self.timing = timing or LeaseTiming()
        self.local_deadline = local_deadline
        self.checks = checks
        self.bucket_seconds = bucket_seconds
        """The bound of a bucket delete or narinfo put (:class:`~pynixd_store.bucket_content.BucketLease`)."""
        self._taken: int | None = None
        self._deadline = -float("inf")
        self._refused: str | None = None
        self._renewed: anyio.Event | None = None

    def remaining(self) -> float:
        """The seconds until the local deadline: negative when this instance holds no lease."""
        if self._refused is not None:
            return -float("inf")
        if self._taken is not None and not self.local_deadline:
            return float("inf")
        return self._deadline - time.monotonic()

    @property
    def taken(self) -> int | None:
        """The epoch this instance took, also past its local deadline: the key of each NAR object it puts."""
        return self._taken

    @property
    def epoch(self) -> int | None:
        """The epoch this instance holds, or ``None`` past its local deadline: a write then fails before it starts."""
        return self._taken if self.remaining() > 0 else None

    async def _connect(self) -> psycopg.AsyncConnection:
        """A connection of its own, outside the pool: a renew never waits for a pooled connection."""
        with translated():
            return await psycopg.AsyncConnection.connect(self.conninfo, autocommit=True)

    async def ensure_table(self, conn: psycopg.AsyncConnection) -> None:
        with translated():
            async with conn.transaction():
                await conn.execute("SELECT pg_advisory_xact_lock(%s)", (_CREATE_LOCK_KEY,))
                await conn.execute(_CREATE)
                await conn.execute(_SEED)

    async def take(self) -> int:
        """Wait until this instance holds the lease, and answer its epoch.

        A standby waits for a release (``NOTIFY``) or for the holder's ``expires`` plus ``grace``, whichever
        comes first. Neither has a wake-up of its own in the other case, so the wait for an expiry is a sleep
        until the time the server names, and it starts over after. A database that does not answer is waited
        for too, every ``renew`` seconds: a standby that started before its server stays a standby.

        Past ``expires`` plus ``grace`` the take ends the write transactions of the expired epoch: a holder that
        froze inside one keeps its row lock for as long as its connection lives.
        """
        while True:
            try:
                return await self._take_on_one_connection()
            except DatabaseError:
                log.warning("lease_take_failed", holder=self.holder, exc_info=True)
            await anyio.sleep(self.timing.renew)

    async def _take_on_one_connection(self) -> int:
        conn = await self._connect()
        returned = False
        try:
            await self.ensure_table(conn)
            with translated():
                await conn.execute(f"LISTEN {_CHANNEL}")
                # A writer this take did not end holds it back no longer than this; `take` tries again.
                await conn.execute(f"SET lock_timeout = {int(self.timing.renew * 1000)}")
            params = {"holder": self.holder, "ttl": self.timing.ttl, "grace": self.timing.grace}
            while True:
                with translated():
                    taken = await (await conn.execute(_TAKEN_BY, params)).fetchone()
                holder, wait, held = (None, 0.0, 0) if taken is None else (taken[0], float(taken[1]), taken[2])
                if holder is not None and wait <= 0:
                    with translated():
                        ended = await (await conn.execute(_END_WRITERS, (f"{WRITER_NAME}{held}",))).fetchone()
                    if ended is not None and ended[0]:
                        log.warning("lease_writers_ended", held_by=holder, epoch=held, backends=ended[0])
                sent = time.monotonic()
                with translated():
                    row = await (await conn.execute(_TAKE, params)).fetchone()
                if row is not None:
                    epoch = self._taken = int(row[0])
                    self._deadline = sent + self.timing.ttl
                    log.info("lease_taken", holder=self.holder, epoch=epoch)
                    returned = True
                    return epoch
                log.info("lease_waiting", holder=self.holder, held_by=holder, seconds=round(wait, 1))
                with translated():
                    notifies = conn.notifies(timeout=max(wait, 0.1), stop_after=1)
                    async with contextlib.aclosing(notifies) as waiting:
                        async for _notify in waiting:
                            pass
        finally:
            with anyio.CancelScope(shield=True):
                # A backend that waits on a row lock does not see its client go, and its `_TAKE` applies once the
                # lock frees: a stopped standby then holds the lease (seen once, epoch 3 of a cancelled take in
                # `test_a_lock_under_another_name_holds_the_take_back`). psycopg cancels only a query it marks
                # active; a cancel with no query running does nothing, so this one has no condition.
                if not returned:
                    with anyio.move_on_after(self.timing.renew), contextlib.suppress(psycopg.Error):
                        await conn.cancel_safe(timeout=self.timing.renew)
                await conn.close()

    async def keep(self) -> None:
        """Renew the lease every ``renew`` seconds; raise :exc:`LeaseLost` when it is lost.

        A failed renew is tried again on a new connection until the local deadline. Past it the lease is lost,
        whatever the server holds: the server's ``expires`` may come first.
        """
        epoch = self._taken
        if epoch is None:
            raise LeaseLost("this instance holds no lease to keep")
        params = {"ttl": self.timing.ttl, "epoch": epoch}
        conn: psycopg.AsyncConnection | None = None
        try:
            while True:
                await anyio.sleep(self.timing.renew)
                if self._refused is not None:
                    self._lose()
                    raise LeaseLost(f"the database refused a write of epoch {epoch}: {self._refused}")
                renewed = False
                with anyio.move_on_after(self.remaining()):
                    while not renewed:
                        try:
                            if conn is None or conn.closed:
                                conn = await self._connect()
                            sent = time.monotonic()
                            with translated():
                                row = await (await conn.execute(_RENEW, params)).fetchone()
                            if (took := time.monotonic() - sent) > self.timing.renew:
                                # Before a loss: the deadline then had less than `ttl - renew` left.
                                log.warning("lease_renew_slow", holder=self.holder, epoch=epoch, seconds=round(took, 1))
                        except DatabaseError:
                            log.warning(
                                "lease_renew_failed", epoch=epoch, remaining=round(self.remaining(), 1), exc_info=True
                            )
                            if conn is not None:
                                await conn.close()
                            conn = None
                            await anyio.sleep(min(1.0, self.timing.renew))
                            continue
                        if row is None:
                            if not self.local_deadline:
                                # The control: nothing here stops the instance, so only the database fence does.
                                log.warning("lease_renew_refused_ignored", epoch=epoch)
                                renewed = True
                                continue
                            self._lose()
                            raise LeaseLost(f"another instance took the lease of epoch {epoch}")
                        self._deadline = sent + self.timing.ttl
                        renewed = True
                if renewed and self._renewed is not None:
                    self._renewed.set()
                    self._renewed = None
                if not renewed:
                    self._lose()
                    raise LeaseLost(f"no renew of epoch {epoch} succeeded before the local deadline")
        finally:
            if conn is not None:
                with anyio.CancelScope(shield=True):
                    await conn.close()

    async def renewed(self) -> None:
        """Wait for the next renew that succeeds. A lost lease never wakes it: the daemon ends instead."""
        if self._renewed is None:
            self._renewed = anyio.Event()
        await self._renewed.wait()

    def lost(self, reason: str) -> None:
        """The database refused a write: :meth:`keep` raises at its next wake. Safe from a worker thread."""
        if self._refused is None:
            log.error("lease_write_refused", holder=self.holder, epoch=self._taken, reason=reason)
            self._refused = reason

    def _lose(self) -> None:
        log.error("lease_lost", holder=self.holder, epoch=self._taken)
        self._taken = None
        self._deadline = -float("inf")

    async def release(self) -> None:
        """Give the lease up, after the last write: a standby takes it at once."""
        epoch = self._taken
        if epoch is None:
            return
        self._taken = None
        self._deadline = -float("inf")
        conn = await self._connect()
        try:
            with translated():
                await conn.execute(_RELEASE, (epoch,))
                await conn.execute(f"NOTIFY {_CHANNEL}")
            log.info("lease_released", holder=self.holder, epoch=epoch)
        finally:
            with anyio.CancelScope(shield=True):
                await conn.close()
