"""pynixd's collector on the store HA runs: a bucket store whose database is on PostgreSQL, under a lease.

nixidae/nixidae#1659. The unit tests run the collector's SQL on PostgreSQL statement by statement; these run a whole
pass there: the plan reads the live set from the server, the engine deletes in a fenced write transaction, and the
bucket loses the narinfo and the NAR object. Every other functional collector test runs on SQLite, and the lane
(``PYNIXD_STORE_DATABASE``) runs only by hand.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import psycopg
import pytest
from pydantic import SecretStr
from structlog.testing import capture_logs

from pynixd.config import LeaseSpec, PostgresSpec
from pynixd.daemon_extensions import PynixdGCAction
from pynixd.exceptions import PynixdError
from pynixd.gc import Collector
from pynixd_store.db_migrations import BUCKET_NAR_TABLE
from pynixd_store.postgres_schema import LEASE_TABLE
from tests.functional.test_bucket_store_serves import Bucket, _bucket, _engine, _text
from tests.functional.test_gc_max_age import MAX_AGE, STALE_AGE, _freeze_tracker, backdate_in

if TYPE_CHECKING:
    from pathlib import Path

LEASE = LeaseSpec(holder="collector", ttl=600.0, renew=200.0, grace=10.0, bucket_seconds=5.0)
"""A renew comes only after the test: the take below must reach the collector's write, not the renew. On a loaded
host a test takes over 20 s."""


def _postgres(conninfo: str) -> PostgresSpec:
    return PostgresSpec(conninfo=SecretStr(conninfo), lease=LEASE)


async def _held(bucket: Bucket, conninfo: str, path: str) -> tuple[bool, bool, bool, bool]:
    """Whether *path* is valid, has its row of ``PynixdBucketNar``, its narinfo, and its NAR object.

    Read as the next holder reads them, on a connection of its own: an instance that lost its lease writes nothing.
    """
    async with await psycopg.AsyncConnection.connect(conninfo, autocommit=True) as server:
        valid = await (await server.execute("SELECT 1 FROM ValidPaths WHERE path = %s", (path,))).fetchone()
        row = await (await server.execute(f"SELECT url FROM {BUCKET_NAR_TABLE} WHERE path = %s", (path,))).fetchone()
    return (
        valid is not None,
        row is not None,
        bucket.narinfo(path).exists(),
        row is not None and (bucket.cache / str(row[0])).exists(),
    )


async def test_a_pass_deletes_garbage_from_the_server_and_the_bucket(tmp_path: Path, postgres_conninfo: str) -> None:
    async with _bucket(tmp_path, gc_max_age=MAX_AGE, postgres=_postgres(postgres_conninfo)) as bucket:
        _freeze_tracker(bucket.server)
        garbage = await _text(tmp_path, bucket.uri, "garbage")
        fresh = await _text(tmp_path, bucket.uri, "fresh")
        garbage_object = bucket.cache / (await _row_url(bucket, garbage))
        db = bucket.server.ctx.db
        assert db is not None
        await backdate_in(db, {garbage}, STALE_AGE)
        await backdate_in(db, {fresh}, 0)
        done = await Collector(bucket.server.ctx).run(PynixdGCAction.EXECUTE)
        after = (await _held(bucket, postgres_conninfo, garbage), await _held(bucket, postgres_conninfo, fresh))
    assert {str(path) for path in done.store_paths} == {garbage}
    assert after == ((False, False, False, False), (True, True, True, True))
    assert not garbage_object.exists()


async def _row_url(bucket: Bucket, path: str) -> str:
    nar = await _engine(bucket).db.bucket_nar.find(path)
    assert nar is not None
    return nar.url


async def _take(conninfo: str) -> None:
    """What a standby's take writes once the holder's lease expired, without waiting it out."""
    async with await psycopg.AsyncConnection.connect(conninfo, autocommit=True) as other:
        await other.execute(f"UPDATE {LEASE_TABLE} SET holder = 'other', epoch = epoch + 1")


async def test_a_take_between_the_plan_and_the_delete_deletes_nothing(
    tmp_path: Path, postgres_conninfo: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The plan read the live set under the lease; the take comes before the engine's delete, which the fence refuses
    before the bucket loses a file."""
    real = Collector._delete

    async def taken_first(self: Collector, *args: Any, **kwargs: Any) -> Any:
        await _take(postgres_conninfo)
        return await real(self, *args, **kwargs)

    monkeypatch.setattr(Collector, "_delete", taken_first)
    async with _bucket(tmp_path, gc_max_age=MAX_AGE, postgres=_postgres(postgres_conninfo)) as bucket:
        _freeze_tracker(bucket.server)
        garbage = await _text(tmp_path, bucket.uri, "garbage")
        db = bucket.server.ctx.db
        assert db is not None
        await backdate_in(db, {garbage}, STALE_AGE)
        with capture_logs() as logs:
            done = await Collector(bucket.server.ctx).run(PynixdGCAction.EXECUTE)
        after = await _held(bucket, postgres_conninfo, garbage)
    assert done.store_paths == set()
    assert after == (True, True, True, True)
    assert any(entry["event"] == "lease_write_refused" for entry in logs), logs


async def test_a_holder_whose_lease_another_took_deletes_nothing(tmp_path: Path, postgres_conninfo: str) -> None:
    """The take raises the epoch; the pass meets the fence before it touches the bucket.

    The mirror's refresh confirms the lease, and a store with no daemon has no other live set. Past it the
    database invalidates a path before the bucket loses its files (``BucketContent.remove_locked`` runs on a path
    that is no longer valid), so a refused invalidation leaves the narinfo and the object for the new holder.
    """
    async with _bucket(tmp_path, gc_max_age=MAX_AGE, postgres=_postgres(postgres_conninfo)) as bucket:
        _freeze_tracker(bucket.server)
        garbage = await _text(tmp_path, bucket.uri, "garbage")
        db = bucket.server.ctx.db
        assert db is not None
        await backdate_in(db, {garbage}, STALE_AGE)
        await _take(postgres_conninfo)
        with capture_logs() as logs, pytest.raises(PynixdError, match="liveness mirror did not answer"):
            await Collector(bucket.server.ctx).run(PynixdGCAction.EXECUTE)
        after = await _held(bucket, postgres_conninfo, garbage)
    assert after == (True, True, True, True)
    # The fence refused the mirror's refresh: the lease hears of it, and `keep` ends the instance.
    assert any(entry["event"] == "lease_write_refused" for entry in logs), logs
