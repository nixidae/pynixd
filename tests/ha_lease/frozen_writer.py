"""A holder frozen inside a write transaction: the take ends that transaction's backend, and the standby takes over.

A table lock on ``db`` holds the holder's add inside its transaction, after the fence read named it. SIGSTOP then
freezes the holder; its connection stays open, so PostgreSQL keeps its ``FOR KEY SHARE`` on the lease row. Without
the take's ``pg_terminate_backend`` no takeover happens until TCP gives up (``test_postgres_lease.py`` holds that
control on two connections).
"""

from __future__ import annotations

import shlex

import anyio
from cloud_helpers import until
from daemon_helpers import PYNIXD
from ha_helpers import exited_with, holder, lease_settings, reset, takeover_bound
from vivarium_runner import Machine, Machines

NAME = "frozen-writer"
HOLD_UNIT = "hold-validpaths.service"
WAITING_WRITER = (
    "SELECT application_name FROM pg_stat_activity"
    " WHERE application_name LIKE 'pynixd epoch %' AND wait_event_type = 'Lock'"
)
TABLE_LOCKED = (
    "SELECT count(*) FROM pg_locks l JOIN pg_class c ON c.oid = l.relation"
    " WHERE c.relname = 'validpaths' AND l.mode = 'ShareLock' AND l.granted"
)


def _psql(sql: str) -> str:
    # The full path: a `systemd-run` unit's PATH lacks the system profile.
    return f"runuser -u postgres -- /run/current-system/sw/bin/psql -d store -Atc {shlex.quote(sql)}"


async def _waiting_writer(db: Machine) -> str | None:
    """The ``application_name`` of a pynixd write transaction that waits on a lock, if one does."""
    return (await db.execute(_psql(WAITING_WRITER))).stdout.strip() or None


async def _table_locked(db: Machine) -> bool:
    return (await db.execute(_psql(TABLE_LOCKED))).stdout.strip() == "1"


async def _writer_waits(db: Machine) -> bool:
    return await _waiting_writer(db) is not None


async def test(vms: Machines) -> None:
    db = vms["db"]
    lease = lease_settings(vms)
    hold = lease["ttl"] + lease["grace"] + 10
    active, standby = await holder(vms, takeover_bound(vms))
    statement = f"BEGIN; LOCK TABLE validpaths IN SHARE MODE; SELECT pg_sleep({hold}); COMMIT"
    await db.succeed(f"systemd-run --unit={HOLD_UNIT} --collect {_psql(statement)}")
    await until(lambda: _table_locked(db), 30)
    result: list[int] = []

    async def add() -> None:
        done = await active.execute(
            f"echo {NAME} > /tmp/{NAME} && nix store add-file --store daemon /tmp/{NAME}", timeout=300
        )
        result.append(done.returncode)

    async with anyio.create_task_group() as tg:
        tg.start_soon(add)
        await until(lambda: _writer_waits(db), 30)
        writer = await _waiting_writer(db)
        pid = await active.units.main_pid(PYNIXD)
        await active.succeed(f"kill -STOP {pid}")
        print(f"[test] {active.name} froze with its write transaction ({writer}) open")
        new, _old = await holder(vms, takeover_bound(vms) + hold)
        assert new is standby
        ended = await standby.execute("journalctl -u pynixd.service --no-pager -o cat | grep -c lease_writers_ended")
        assert int(ended.stdout.strip() or 0) > 0, "the takeover came, and no take ended the frozen writer"
        assert await _waiting_writer(db) is None, "the frozen holder's transaction is still open"
        await active.succeed(f"kill -CONT {pid}")
    assert result and result[0] != 0, "the frozen holder's add succeeded after another instance took the lease"
    await until(lambda: exited_with(active, 75), 60)
    print(f"[test] {standby.name} ended the frozen transaction and took over; {active.name} exited 75")
    # --collect: the unit is gone once its psql ended, and a stop of no unit is refused.
    if await db.units.state(HOLD_UNIT) != "inactive":
        await db.units.stop(HOLD_UNIT)
    await reset(vms)
