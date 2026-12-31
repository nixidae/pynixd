"""The statements over pynixd's build history (`pynixd_store/sql/observations.py`) on both engines."""

from __future__ import annotations

import dataclasses
from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.build_resources import ResourceSample
from pynixd_store.build_stats import (
    BuildEstimate,
    BuildEstimateSource,
    BuildObservation,
    DerivationIdentity,
    ExpectedBytes,
    StoreLink,
)
from pynixd_store.db_migrations import BUILD_OBSERVATION_SAMPLE_TABLE, BUILD_OBSERVATION_TABLE
from pynixd_store.instance_state import DISPATCH_ROWS, OBSERVATIONS_KEPT, BuildHistory, InstanceState
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.sql import SQLITE
from pynixd_store.store_layout import StoreLayout
from tests._conftest.engines import sqlite_store

if TYPE_CHECKING:
    from pathlib import Path

HELLO = DerivationIdentity(name="hello", system="x86_64-linux", shape="s1", keys=("out",), features=())
RESHAPED = DerivationIdentity(name="hello", system="x86_64-linux", shape="s2", keys=("out",), features=())
BUILT = 0
FAILED = 1
MB = 1_000_000


def _built(store: str, build_ms: int) -> BuildObservation:
    return BuildObservation(store_id=store, status=BUILT, build_ms=build_ms)


async def _peak(db: LocalStoreDB, identity: DerivationIdentity) -> int:
    model = await InstanceState(db).memory_model(identity)
    assert model is not None
    return model.peak(1)


async def _count(db: LocalStoreDB, table: str) -> int:
    row = await db.fetchone(f"SELECT count(*) FROM {table}")
    assert row is not None
    return int(row[0])


async def test_an_observation_and_its_samples_are_kept(store_db: LocalStoreDB) -> None:
    samples = (ResourceSample(at_ms=0, cpu_us=1), ResourceSample(at_ms=100, cpu_us=2, memory_bytes=1 << 33))
    first = await InstanceState(store_db).record_build_observation(
        HELLO, BuildObservation(store_id="local", status=BUILT, samples=samples)
    )
    second = await InstanceState(store_db).record_build_observation(HELLO, _built("local", 10))
    assert first is not None
    assert second is not None
    assert second > first
    assert await _count(store_db, BUILD_OBSERVATION_SAMPLE_TABLE) == 2


async def test_the_history_of_many_builds_is_the_one_of_each(store_db: LocalStoreDB, tmp_path: Path) -> None:
    records = InstanceState(store_db)
    for build_ms in (100, 200, 300):
        seen = BuildObservation(store_id="remote", status=BUILT, build_ms=build_ms, peak_memory_bytes=1 << 33, cores=4)
        await records.record_build_observation(HELLO, seen)
    other = DerivationIdentity(name="other", system="x86_64-linux", shape="s1", keys=(), features=())
    asked = [other, HELLO, RESHAPED, HELLO]
    histories = await records.histories(asked)
    assert [each.build_ms for each in histories] == [None, 200, 200, 200]
    assert histories == [
        BuildHistory(await records.expected_build_ms(one), await records.memory_model(one)) for one in asked
    ]
    assert await records.histories([]) == []
    closed = LocalStoreDB.inactive(StoreLayout.chroot(tmp_path))
    assert await InstanceState(closed).histories([HELLO]) == [BuildHistory()]


async def test_the_estimates_read_the_newest_built_rows(store_db: LocalStoreDB) -> None:
    for build_ms in (100, 200, 300):
        await InstanceState(store_db).record_build_observation(
            HELLO, BuildObservation(store_id="remote", status=BUILT, build_ms=build_ms, peak_memory_bytes=1 << 33)
        )
    await InstanceState(store_db).record_build_observation(
        HELLO, BuildObservation(store_id="remote", status=FAILED, build_ms=9)
    )
    await InstanceState(store_db).record_build_observation(
        RESHAPED, BuildObservation(store_id="local", status=BUILT, build_ms=1000, host_peak_memory_bytes=1 << 34)
    )

    assert await InstanceState(store_db).expected_build_ms(HELLO) == 200
    assert await _peak(store_db, HELLO) == 1 << 33
    unseen = DerivationIdentity(name="hello", system="x86_64-linux", shape="s3", keys=(), features=())
    assert await InstanceState(store_db).expected_build_ms(unseen) == 250
    assert await _peak(store_db, RESHAPED) == 1 << 34
    own = await InstanceState(store_db).expected_build_ms_on(HELLO, "remote")
    assert (own.build_ms, own.source) == (200, BuildEstimateSource.SHAPE_ON_STORE)
    assert own.measured_at is not None
    assert await InstanceState(store_db).expected_build_ms_on(HELLO, "local") == BuildEstimate(
        200, BuildEstimateSource.SHAPE
    )
    assert await InstanceState(store_db).expected_build_ms_on(unseen, "local") == BuildEstimate(
        250, BuildEstimateSource.NAME
    )


async def _end_all_at(db: LocalStoreDB, seconds: int) -> None:
    async with db.transaction() as session:
        await session.execute(f"UPDATE {BUILD_OBSERVATION_TABLE} SET finishedAt = {seconds}", ())


async def test_an_estimate_is_new_only_when_its_median_is(store_db: LocalStoreDB) -> None:
    """A store that became faster: 20 old rows at 1.1 s, then builds at 0.45 s. nixidae/nixidae#2337.

    With the age of the newest row, the first new build made the estimate look new, and it stayed 1.1 s.
    """
    records = InstanceState(store_db)
    for _ in range(OBSERVATIONS_KEPT):
        await records.record_build_observation(HELLO, _built("remote", 1100))
    await _end_all_at(store_db, 1000)

    fresh = 0
    while (estimate := await records.expected_build_ms_on(HELLO, "remote")).measured_at == 1000:
        assert estimate.build_ms is not None
        assert estimate.build_ms > 450
        await records.record_build_observation(HELLO, _built("remote", 450))
        fresh += 1

    assert fresh == OBSERVATIONS_KEPT // 2 + 1
    assert estimate.build_ms == 450


async def test_a_failed_build_does_not_make_an_estimate_new(store_db: LocalStoreDB) -> None:
    records = InstanceState(store_db)
    await records.record_build_observation(HELLO, _built("remote", 10))
    await _end_all_at(store_db, 1000)
    await records.record_build_observation(HELLO, BuildObservation(store_id="remote", status=FAILED, build_ms=9))

    assert (await records.expected_build_ms_on(HELLO, "remote")).measured_at == 1000


async def test_an_observation_keeps_its_cores(store_db: LocalStoreDB) -> None:
    row_id = await InstanceState(store_db).record_build_observation(
        HELLO, BuildObservation(store_id="local", status=BUILT, cores=12)
    )
    assert await store_db.fetchone(f"SELECT cores FROM {BUILD_OBSERVATION_TABLE} WHERE id = {row_id}") == (12,)


async def test_the_link_and_the_bytes_read_the_store_s_rows(store_db: LocalStoreDB) -> None:
    remote = BuildObservation(
        store_id="remote",
        status=BUILT,
        build_ms=50,
        inputs_bytes=1000 * MB,
        inputs_ms=1000,
        pull_bytes=4000 * MB,
        pull_ms=2000,
    )
    await InstanceState(store_db).record_build_observation(HELLO, remote)
    local = BuildObservation(store_id="local", status=BUILT, build_ms=7, pull_bytes=0, pull_ms=1)
    await InstanceState(store_db).record_build_observation(HELLO, local)

    link = await InstanceState(store_db).store_link("remote")
    assert (link.send_bytes_per_s, link.receive_bytes_per_s) == (1000.0 * MB, 2000.0 * MB)
    expected = await InstanceState(store_db).expected_bytes(HELLO, "remote", local_id="local")
    assert (expected.inputs, expected.pull) == (1000 * MB, 4000 * MB)


OLD_INSERT = f"""
INSERT INTO {BUILD_OBSERVATION_TABLE} (name, system, shape, storeId, status, inputsMs, inputsBytes, finishedAt)
VALUES ('hello', 'x86_64-linux', 's1', '{{store}}', 0, {{ms}}, {{size}}, 1)
"""
"""What a pynixd that does not know the parts writes, also beside a newer one during a hand-over."""


async def _old_row(db: LocalStoreDB, store: str, size: int, ms: int) -> None:
    async with db.transaction() as session:
        await session.execute(OLD_INSERT.format(store=store, size=size, ms=ms), ())


def _sent(store: str, size: int, send_ms: int | None, inputs_ms: int = 60_000) -> BuildObservation:
    return BuildObservation(
        store_id=store, status=BUILT, inputs_bytes=size, inputs_ms=inputs_ms, send_ms=send_ms, wait_ms=0
    )


async def test_the_link_reads_the_time_of_the_sending_alone(store_db: LocalStoreDB) -> None:
    """The builder downloaded for a minute, and was sent 27 MB in a second. nixidae/nixidae#2492."""
    records = InstanceState(store_db)
    await _old_row(store_db, "remote", 27 * MB, 60_000)
    assert (await records.store_link("remote")).send_bytes_per_s == pytest.approx(27 * MB / 60)
    await records.record_build_observation(HELLO, _sent("remote", 27 * MB, 1000))
    await _old_row(store_db, "remote", 27 * MB, 60_000)

    assert (await records.store_link("remote")).send_bytes_per_s == pytest.approx(27 * MB)


async def test_a_pull_is_not_slowed_by_the_import_before_it(store_db: LocalStoreDB) -> None:
    records = InstanceState(store_db)
    pulled = BuildObservation(
        store_id="remote", status=BUILT, pull_bytes=295 * MB, pull_ms=60_000, receive_ms=5000, wait_ms=0
    )
    await records.record_build_observation(HELLO, pulled)

    assert (await records.store_link("remote")).receive_bytes_per_s == pytest.approx(59 * MB)


async def test_a_delta_says_nothing_about_the_link(store_db: LocalStoreDB) -> None:
    """Its row has the bytes of the whole path and no time of a sending. It is no old row either."""
    records = InstanceState(store_db)
    await records.record_build_observation(HELLO, _sent("remote", 6800 * MB, None, inputs_ms=7000))

    assert (await records.store_link("remote")).send_bytes_per_s is None


async def test_a_new_machine_has_the_link_of_its_pool(store_db: LocalStoreDB) -> None:
    records = InstanceState(store_db)
    for at_ms, (id_, pool) in enumerate((("a", "arm"), ("b", "arm"), ("c", "arm-s3"))):
        await records.provisioned.record_launch(id_, pool, "ec2", f"token-{id_}", at_ms)
        await records.provisioned.registered(id_, f"provisioned-{id_}", at_ms)
    await records.provisioned.ended("a", "idle", 9)
    await records.record_build_observation(HELLO, _sent("provisioned-a", 100 * MB, 5000))
    await records.record_build_observation(HELLO, _sent("provisioned-c", 100 * MB, 1000))

    assert (await records.store_link("provisioned-b", pool="arm")).send_bytes_per_s == pytest.approx(20 * MB)
    assert (await records.store_link("provisioned-c", pool="arm-s3")).send_bytes_per_s == pytest.approx(100 * MB)
    assert await records.store_link("provisioned-d", pool="none") == StoreLink()


async def test_a_large_transfer_counts_after_many_small_ones(store_db: LocalStoreDB) -> None:
    """60 builds that pulled 1 kB each in 2 s, after one that pulled 1 GB in 12 s. nixidae/nixidae#2337."""
    records = InstanceState(store_db)
    large = BuildObservation(
        store_id="remote", status=BUILT, build_ms=5, pull_bytes=1000 * MB, receive_ms=12_000, wait_ms=0
    )
    await records.record_build_observation(HELLO, large)
    for number in range(DISPATCH_ROWS + 10):
        identity = DerivationIdentity(name=f"small-{number}", system="x86_64-linux", shape="s", keys=(), features=())
        small = BuildObservation(
            store_id="remote", status=BUILT, build_ms=5, pull_bytes=1000, receive_ms=2000, wait_ms=0
        )
        await records.record_build_observation(identity, small)

    link = await records.store_link("remote")

    assert link.receive_seconds(1000) == pytest.approx(2.0, abs=0.01)
    assert link.receive_seconds(1000 * MB) == pytest.approx(12.0)


async def test_the_round_trip_forgets_what_the_speed_still_reads(store_db: LocalStoreDB) -> None:
    """Most builds that built nothing took 60 s, and the newest :data:`DISPATCH_ROWS` took 1 s."""
    records = InstanceState(store_db)
    slow = DISPATCH_ROWS + 10
    for number in range(slow + DISPATCH_ROWS):
        identity = DerivationIdentity(name=f"none-{number}", system="x86_64-linux", shape="s", keys=(), features=())
        built_nothing = BuildObservation(store_id="remote", status=2, build_ms=60_000 if number < slow else 1000)
        await records.record_build_observation(identity, built_nothing)

    assert (await records.store_link("remote")).dispatch_ms == 1000


async def test_the_history_keeps_its_newest_rows_and_its_newest_built_row(store_db: LocalStoreDB) -> None:
    await InstanceState(store_db).record_build_observation(HELLO, _built("remote", 1))
    for _ in range(OBSERVATIONS_KEPT + 3):
        await InstanceState(store_db).record_build_observation(
            HELLO, BuildObservation(store_id="remote", status=FAILED)
        )
    assert await _count(store_db, BUILD_OBSERVATION_TABLE) == OBSERVATIONS_KEPT + 1
    assert await InstanceState(store_db).expected_build_ms(HELLO) == 1


async def test_a_statement_over_one_identity_never_walks_the_history_of_a_store(tmp_path: Path) -> None:
    """The index on ``(storeId, id)`` has the order of ``ORDER BY id``, and the rows of every other build.

    With 115,000 local rows that walk took 47 ms for each build a pass priced, and 90 ms of the write lock for each
    build that ended. nixidae/nixidae#2337.
    """
    db = sqlite_store(tmp_path)
    plans: dict[str, list[str]] = {}
    try:
        assert (await db.backend.migrate()).usable
        for name, statement in dataclasses.asdict(SQLITE.observations).items():
            if "name = " not in statement:
                continue
            named = dict.fromkeys(("name", "system", "shape", "store", "kept"))
            params = named if ":name" in statement else (None,) * statement.count("?")
            rows = await db.fetchall(f"EXPLAIN QUERY PLAN {statement}", params)
            plans[name] = [str(row[3]) for row in rows]
    finally:
        await db.close_db_pool()

    assert {"build_ms_of_shape_on_store", "inputs_bytes", "prune_build_observations"} <= plans.keys()
    assert all(any("idx_pynixd_build_observation_identity" in step for step in plan) for plan in plans.values())
    assert not {
        name: plan for name, plan in plans.items() if any("idx_pynixd_build_observation_store" in step for step in plan)
    }


async def test_the_cores_a_build_kept_busy_are_its_cpu_time_over_its_build_time(store_db: LocalStoreDB) -> None:
    """sg1's hello in a build pod: 12 s user and 5.8 s system in a 15.3 s build, 1.2 cores."""
    for user_s, build_s in ((12.0, 15.3), (40.0, 10.0), (2.0, 10.0)):
        await InstanceState(store_db).record_build_observation(
            HELLO,
            BuildObservation(
                store_id="pods",
                status=BUILT,
                build_ms=int(build_s * 1000),
                cpu_user_us=int(user_s * 1e6),
                cpu_system_us=5_800_000,
            ),
        )
    await InstanceState(store_db).record_build_observation(
        HELLO, BuildObservation(store_id="pods", status=FAILED, build_ms=1, cpu_user_us=10**9, cpu_system_us=0)
    )
    await InstanceState(store_db).record_build_observation(
        HELLO, BuildObservation(store_id="pods", status=BUILT, build_ms=0)
    )

    used = await InstanceState(store_db).cores_used(HELLO)
    assert used is not None and round(used, 2) == 1.16
    unseen = DerivationIdentity(name="hello", system="x86_64-linux", shape="s3", keys=(), features=())
    assert await InstanceState(store_db).cores_used(unseen) == used
    other = DerivationIdentity(name="other", system="x86_64-linux", shape="s1", keys=(), features=())
    assert await InstanceState(store_db).cores_used(other) is None


async def test_records_over_a_database_that_is_not_open_answer_nothing(tmp_path: Path) -> None:
    records = InstanceState(LocalStoreDB.inactive(StoreLayout.chroot(tmp_path)))

    assert not records.usable
    assert not records.writable
    assert await records.record_build_observation(HELLO, _built("local", 10)) is None
    assert await records.expected_build_ms(HELLO) is None
    assert await records.expected_build_ms_on(HELLO, "local") == BuildEstimate()
    assert await records.store_link("local") == StoreLink()
    assert await records.expected_bytes(HELLO, "local", local_id="local") == ExpectedBytes()
