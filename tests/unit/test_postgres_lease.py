"""The lease and its fence on PostgreSQL (`pynixd_store/lease.py`, `postgres_db.py`, `postgres_schema.FENCE_FUNCTION`).

docs/design/upgrade-handover.md, "The lease": the ordering claims, each on two connections to one database and no
pynixd. Each test that shows a refusal also shows the same write pass where the fence allows it.
"""

from __future__ import annotations

import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import TYPE_CHECKING, cast

import anyio
import psycopg
import pytest
from psycopg import sql
from pydantic import SecretStr

from pynixd.config import LeaseSpec, LocalSocketStoreSpec, PostgresSpec, PynixdSettings
from pynixd.instance import Server, StandbyStopped
from pynixd_store.database import DatabaseError
from pynixd_store.db_migrations import SCHEMA_TABLE
from pynixd_store.lease import Lease, LeaseTiming
from pynixd_store.postgres_db import LeaseLost, PostgresBackend
from pynixd_store.postgres_schema import LEASE_TABLE, WRITER_NAME
from pynixd_store.sql import POSTGRES
from tests._conftest.on_time import ends_by

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from pynixd.store.engine_store import EngineStore
    from tests._conftest.postgres import PostgresCluster

FAST = LeaseTiming(ttl=3.0, renew=0.5, grace=0.5)
"""Long enough that a holder keeps its lease through a migration; each wait below derives from it."""
PATIENT = LeaseTiming(ttl=30.0, renew=0.5, grace=0.5)
"""A busy host stops this process for longer than ``FAST.ttl``: for a holder that must keep its lease."""
TAKEOVER = FAST.ttl + FAST.grace + 5
"""The bound of a take that waits out the other holder's lease."""
TOUCH = f"UPDATE {SCHEMA_TABLE} SET updatedAt = updatedAt WHERE id = 1"
"""A write to a fenced table that changes nothing."""


@dataclass
class Pinned:
    """A :class:`~pynixd_store.postgres_db.Fence` that answers one epoch, whatever the lease says."""

    epoch: int | None
    checks: bool = True
    refused: list[str] = field(default_factory=list)

    def lost(self, reason: str) -> None:
        self.refused.append(reason)


@asynccontextmanager
async def _backend(conninfo: str, fence: Lease | Pinned | None) -> AsyncIterator[PostgresBackend]:
    backend = PostgresBackend(conninfo, POSTGRES, fence=fence)
    await backend.open()
    try:
        yield backend
    finally:
        await backend.close()


HELD = 2
"""The epoch of ``a``: a setup instance migrated under epoch 1 and released it."""


async def _holder(conninfo: str, *, local_deadline: bool = True, timing: LeaseTiming = FAST) -> Lease:
    """Instance ``a`` holds the lease of a migrated schema, with its whole ``ttl`` left.

    A setup instance migrates and releases first: a migration under load outlasted ``FAST.ttl``.
    """
    setup = Lease(conninfo, "setup", FAST, local_deadline=False)
    assert await setup.take() == 1
    async with _backend(conninfo, setup) as backend:
        assert (await backend.migrate()).usable
    await setup.release()
    lease = Lease(conninfo, "a", timing, local_deadline=local_deadline)
    assert await lease.take() == HELD
    return lease


async def _touch(backend: PostgresBackend) -> None:
    async with backend.connection() as session, session.transaction():
        await session.execute(TOUCH)


async def test_the_holder_writes_and_a_standby_waits(postgres_conninfo: str) -> None:
    a = await _holder(postgres_conninfo)
    async with _backend(postgres_conninfo, a) as backend:
        await _touch(backend)
    b = Lease(postgres_conninfo, "b", FAST)
    with anyio.move_on_after(0.5) as waited:
        await b.take()
    assert waited.cancelled_caught
    assert b.epoch is None


async def test_a_write_after_a_take_fails(postgres_conninfo: str) -> None:
    """``a`` keeps writing past its local deadline (the control knob), so only the database refuses it."""
    a = await _holder(postgres_conninfo, local_deadline=False)
    b = Lease(postgres_conninfo, "b", FAST)
    with anyio.fail_after(TAKEOVER):
        assert await b.take() == HELD + 1
    async with _backend(postgres_conninfo, a) as stale:
        with pytest.raises(LeaseLost):
            await _touch(stale)
    # The refusal reaches the lease, whatever the caller did with the error: `keep` stops the instance.
    assert a.epoch is None
    with anyio.fail_after(FAST.renew + 1), pytest.raises(LeaseLost, match="refused a write"):
        await a.keep()
    pinned = Pinned(HELD + 1)
    async with _backend(postgres_conninfo, pinned) as current:
        await _touch(current)
    assert pinned.refused == []


async def test_without_the_lease_read_a_stale_write_lands(postgres_conninfo: str) -> None:
    """The control of the test above: with neither fence (``checks`` and ``local_deadline`` off) it lands."""
    a = await _holder(postgres_conninfo, local_deadline=False)
    with anyio.fail_after(TAKEOVER):
        assert await Lease(postgres_conninfo, "b", FAST).take() == HELD + 1
    a.checks = False
    async with _backend(postgres_conninfo, a) as stale:
        await _touch(stale)


async def test_a_write_outside_a_transaction_fails(postgres_conninfo: str) -> None:
    a = await _holder(postgres_conninfo)
    async with _backend(postgres_conninfo, a) as backend:
        # The control: the same statement in a transaction that read the lease.
        await _touch(backend)
        async with backend.connection() as session:
            with pytest.raises(LeaseLost):
                await session.execute(TOUCH)
    # The refusal reached the lease: this instance writes no more.
    assert a.epoch is None


async def test_an_instance_with_no_lease_cannot_write_where_one_is_held(postgres_conninfo: str) -> None:
    await _holder(postgres_conninfo)
    async with _backend(postgres_conninfo, None) as unfenced:
        with pytest.raises(LeaseLost):
            await _touch(unfenced)


async def test_a_database_with_no_lease_table_takes_every_write(postgres_conninfo: str) -> None:
    """One instance alone, as before the lease: the trigger is on each table and allows each write."""
    async with _backend(postgres_conninfo, None) as backend:
        assert (await backend.migrate()).usable
        async with backend.connection() as session:
            await session.execute(TOUCH)
        await _touch(backend)


async def test_the_local_deadline_refuses_a_write_before_the_server_does(postgres_conninfo: str) -> None:
    a = await _holder(postgres_conninfo)
    await anyio.sleep(FAST.ttl + 0.1)
    assert a.epoch is None
    async with _backend(postgres_conninfo, a) as backend:
        with pytest.raises(LeaseLost, match="holds no lease"):
            await _touch(backend)
    async with _backend(postgres_conninfo, Pinned(HELD)) as nobody_took_it:
        await _touch(nobody_took_it)


async def test_a_take_ends_a_write_transaction_that_outlives_the_lease(postgres_conninfo: str) -> None:
    """A holder froze inside a write transaction. Its ``FOR KEY SHARE`` holds until PostgreSQL sees the connection
    die, and a frozen process or a cut link keeps the connection open. The take ends that backend; the write fails."""
    a = await _holder(postgres_conninfo, local_deadline=False)
    b = Lease(postgres_conninfo, "b", FAST)
    async with _backend(postgres_conninfo, a) as backend, backend.connection() as session:
        with pytest.raises(DatabaseError) as failed:
            async with session.transaction():
                with anyio.fail_after(TAKEOVER):
                    assert await b.take() == HELD + 1
                await session.execute(TOUCH)
        assert not isinstance(failed.value, LeaseLost), "the backend ended before the trigger saw the write"


async def test_a_take_ends_no_writer_of_another_database(
    postgres_conninfo: str, postgres_cluster: PostgresCluster
) -> None:
    """Each store database counts its own epochs: the same writer name in another database is another store's."""
    other = f"other_{uuid.uuid4().hex}"
    with psycopg.connect(postgres_cluster.conninfo(), autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(other)))
    try:
        await _holder(postgres_conninfo, local_deadline=False)
        with (
            psycopg.connect(postgres_cluster.conninfo(other), autocommit=True) as bystander,
            bystander.transaction(),
        ):
            bystander.execute("SELECT set_config('application_name', %s, true)", (f"{WRITER_NAME}{HELD}",))
            with anyio.fail_after(TAKEOVER):
                assert await Lease(postgres_conninfo, "b", FAST).take() == HELD + 1
            assert bystander.execute("SELECT 1").fetchone() == (1,)
    finally:
        with psycopg.connect(postgres_cluster.conninfo(), autocommit=True) as admin:
            admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(other)))


async def test_a_lock_under_another_name_holds_the_take_back(postgres_conninfo: str) -> None:
    """The control of the test above: the same lock, under a name no epoch owns, and the take waits it out."""
    await _holder(postgres_conninfo, local_deadline=False)
    b = Lease(postgres_conninfo, "b", FAST)
    with psycopg.connect(postgres_conninfo, autocommit=True) as blocker, blocker.transaction():
        blocker.execute(f"SELECT 1 FROM {LEASE_TABLE} WHERE name = 'store' FOR KEY SHARE")
        with anyio.move_on_after(FAST.ttl + FAST.grace + 4 * FAST.renew) as waited:
            await b.take()
        assert waited.cancelled_caught
        assert b.epoch is None
    with anyio.fail_after(TAKEOVER):
        assert await b.take() == HELD + 1


async def test_a_renew_does_not_wait_for_a_writer(postgres_conninfo: str) -> None:
    """The holder renews again and again while a write transaction stays open."""
    a = await _holder(postgres_conninfo, timing=PATIENT)
    async with _backend(postgres_conninfo, a) as backend, anyio.create_task_group() as tg:
        tg.start_soon(a.keep)
        async with backend.connection() as session, session.transaction():
            await session.execute(TOUCH)
            with anyio.fail_after(PATIENT.ttl):
                for _ in range(3):
                    await a.renewed()
            await session.execute(TOUCH)
        assert a.epoch == HELD
        tg.cancel_scope.cancel()


async def test_a_holder_that_cannot_renew_loses_the_lease(postgres_conninfo: str) -> None:
    """The control of the test above: ``keep`` does raise when a renew waits past the local deadline."""
    a = await _holder(postgres_conninfo)
    with psycopg.connect(postgres_conninfo, autocommit=True) as blocker, blocker.transaction():
        blocker.execute(f"SELECT 1 FROM {LEASE_TABLE} FOR UPDATE")
        async with ends_by(FAST.ttl):
            with anyio.fail_after(60), pytest.raises(LeaseLost):
                await a.keep()
    assert a.epoch is None


async def test_a_renew_wakes_a_waiter_and_a_failed_one_does_not(postgres_conninfo: str) -> None:
    """``renewed`` is what the holder's EndpointSlice writer waits on (``pynixd/holder_route.py``)."""
    a = await _holder(postgres_conninfo)
    async with anyio.create_task_group() as tg:
        tg.start_soon(a.keep)
        with anyio.fail_after(FAST.renew * 4):
            await a.renewed()
        tg.cancel_scope.cancel()
    with psycopg.connect(postgres_conninfo, autocommit=True) as blocker, blocker.transaction():
        blocker.execute(f"SELECT 1 FROM {LEASE_TABLE} FOR UPDATE")
        async with anyio.create_task_group() as tg:
            tg.start_soon(a.keep)
            with anyio.move_on_after(FAST.renew * 4) as waited:
                await a.renewed()
            tg.cancel_scope.cancel()
    assert waited.cancelled_caught


async def test_a_release_hands_over_at_once(postgres_conninfo: str) -> None:
    slow = LeaseTiming(ttl=30.0, renew=10.0, grace=10.0)
    a = Lease(postgres_conninfo, "a", slow)
    await a.take()
    b = Lease(postgres_conninfo, "b", slow)
    async with anyio.create_task_group() as tg:
        tg.start_soon(b.take)
        await anyio.sleep(0.3)
        started = time.monotonic()
        await a.release()
    assert time.monotonic() - started < 3
    assert b.epoch == 2


async def test_every_table_carries_the_fence(postgres_conninfo: str) -> None:
    await _holder(postgres_conninfo)
    with psycopg.connect(postgres_conninfo, autocommit=True) as conn:
        rows = conn.execute(
            "SELECT c.relname, EXISTS (SELECT 1 FROM pg_trigger t WHERE t.tgrelid = c.oid AND t.tgname = 'pynixd_fence')"
            " FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace"
            " WHERE c.relkind IN ('r', 'p') AND n.nspname = current_schema()"
        ).fetchall()
    fenced = {name: has for name, has in rows}
    assert fenced.pop(LEASE_TABLE.lower()) is False
    assert len(fenced) > 10, fenced
    assert [name for name, has in fenced.items() if not has] == []


def _standby(conninfo: str) -> tuple[Server, EngineStore]:
    """A server that started nothing, and a store whose database names a lease another instance holds."""
    spec = PostgresSpec(
        conninfo=SecretStr(conninfo),
        lease=LeaseSpec(holder="b", ttl=FAST.ttl, renew=FAST.renew, grace=FAST.grace, bucket_seconds=FAST.grace / 2),
    )
    store = cast("EngineStore", SimpleNamespace(postgres=spec))
    settings = PynixdSettings(unix_path=None, ssh_port=None, stores={"local": LocalSocketStoreSpec(managed=False)})
    return Server(settings=settings), store


@pytest.mark.parametrize("when", ["before", "during"])
async def test_a_stop_ends_a_standby_s_wait(postgres_conninfo: str, when: str) -> None:
    """A SIGTERM ends the wait for the lease, whether it comes before the wait starts or in it (``cli/daemon.py``).

    The control is ``test_without_a_stop_a_standby_waits``.
    """
    held = await _holder(postgres_conninfo)
    server, store = _standby(postgres_conninfo)
    if when == "before":
        server.stop_waiting()
    with anyio.fail_after(TAKEOVER):
        async with anyio.create_task_group() as tg:
            if when == "during":

                async def stop() -> None:
                    await anyio.wait_all_tasks_blocked()
                    assert server._start_wait is not None, "the stop came before the wait"  # noqa: SLF001
                    server.stop_waiting()

                tg.start_soon(stop)
            with pytest.raises(StandbyStopped):
                await server._take_lease(store)  # noqa: SLF001 -- the start's first step, alone
    assert server.lease is None
    await held.release()


async def test_without_a_stop_a_standby_waits(postgres_conninfo: str) -> None:
    held = await _holder(postgres_conninfo, local_deadline=False)
    server, store = _standby(postgres_conninfo)
    with anyio.move_on_after(FAST.renew * 2) as waited:
        await server._take_lease(store)  # noqa: SLF001 -- the start's first step, alone
    assert waited.cancelled_caught, "the standby took a lease another instance holds"
    await held.release()
