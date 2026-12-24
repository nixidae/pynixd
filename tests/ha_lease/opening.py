"""A new holder whose store open waits: its HTTP port still answers ``/healthz`` 200 and ``/readyz`` 503.

A psql session on ``db`` holds the migration's advisory lock, so the instance that takes the lease waits in
``migrate`` as it would through a long migration. A liveness probe that finds the port closed then would restart
the pod mid-open; a ``startupProbe`` does not cover it, as it ended when the standby first answered.
"""

from __future__ import annotations

import shlex

from cloud_helpers import until
from daemon_helpers import stop_and_wait
from ha_helpers import holder, port, probe, reset, takeover_bound
from vivarium_runner import Machine, Machines

MIGRATE_LOCK = 0x70796E697864
"""``postgres_schema._LOCK_KEY``."""
HOLD = 600
"""Longer than the phase: the phase ends the session itself."""
OPENING = "lease: held, opening the store"


HOLDER = "hold-migrate"
"""The ``application_name`` of the session that holds the lock."""


def _psql(sql: str) -> str:
    # The full path: a `systemd-run` unit's PATH lacks the system profile.
    return f"runuser -u postgres -- /run/current-system/sw/bin/env PGAPPNAME={HOLDER} /run/current-system/sw/bin/psql -d store -Atc {shlex.quote(sql)}"


async def _lock_held(db: Machine) -> bool:
    sql = (
        f"SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = {MIGRATE_LOCK & 0xFFFFFFFF} AND granted"
    )
    return (await db.execute(_psql(sql))).stdout.strip() == "1"


async def _migrate_waits(db: Machine) -> bool:
    """Whether a session waits on an advisory lock: the new holder's ``migrate``, behind the phase's session."""
    sql = "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND wait_event = 'advisory'"
    return (await db.execute(_psql(sql))).stdout.strip() == "1"


async def test(vms: Machines) -> None:
    db = vms["db"]
    active, standby = await holder(vms, takeover_bound(vms))
    await db.succeed(
        f"systemd-run --unit=hold-migrate --collect {_psql(f'SELECT pg_advisory_lock({MIGRATE_LOCK}), pg_sleep({HOLD})')}"
    )
    await until(lambda: _lock_held(db), 30)
    await stop_and_wait(active)
    await until(lambda: _migrate_waits(db), takeover_bound(vms))
    print(f"[test] {standby.name} holds the lease and waits in its store open")
    for _ in range(10):
        assert await probe(standby, vms, "/healthz") == 200, "the port stopped answering /healthz mid-open"
        assert await probe(standby, vms, "/readyz") == 503, "the instance is ready before its store opened"
    body = await standby.succeed(f"curl -s --max-time 2 http://127.0.0.1:{port(vms)}/healthz")
    assert OPENING in body.stdout, body.stdout
    # Not `systemctl stop`: the backend sleeps on with the lock and notices its lost client only when it sends.
    ended = f"SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE application_name = '{HOLDER}' AND pid <> pg_backend_pid()"
    await db.succeed(_psql(ended))
    new, _old = await holder(vms, takeover_bound(vms))
    assert new is standby
    print(f"[test] {standby.name} answered its probes through the open, then became ready")
    await reset(vms)
