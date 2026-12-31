"""pynixd's records of this instance: what builds cost, where the scheduler placed them, the machines it started.

``docs/design/store-architecture.md``, "Data owners". The records belong to the
instance, not to the store a client is served from. A store pynixd manages
holds them in its store database. A relay's database is its daemon's, so the
records go in pynixd's own file (:class:`InstanceDB`, :attr:`PynixdSettings.instance_db`),
never in another store's.
"""

from __future__ import annotations

import statistics
from dataclasses import dataclass
from typing import TYPE_CHECKING

import structlog

from .build_stats import (
    BuildEstimate,
    BuildEstimateSource,
    ExpectedBytes,
    StoreLink,
    link_speed,
)
from .builder.usage import UsageSource
from .builder_platform_tables import BuilderPlatformTables
from .database import DatabaseError
from .memory_model import MemoryPoint, fit
from .placement_tables import PlacementTables
from .provisioning_tables import ProvisioningTables

if TYPE_CHECKING:
    from collections.abc import Sequence

    from .build_stats import BuildObservation, DerivationIdentity
    from .database import Row, Session
    from .memory_model import MemoryModel
    from .records_db import RecordsDB

log = structlog.get_logger(__name__)


OBSERVATIONS_KEPT = 20
"""Rows kept per identity and store. Enough for a median that one outlier
cannot move, and few enough that a store's history stays a few MB."""

LINK_ROWS = 1000
"""A store's newest rows that its transfer speed reads. Most builds move little: with 50 rows, no large transfer
was among them for hours. nixidae/nixidae#2337."""
LINK_MACHINES = 50
"""The newest machines of a pool whose rows give its speed."""
DISPATCH_ROWS = 50
"""The newest of them that the dispatch round trip reads."""


@dataclass(frozen=True, slots=True)
class BuildHistory:
    """What the builds before say about the next one; ``None`` with no history."""

    build_ms: int | None = None
    memory: MemoryModel | None = None


def _median_ms(rows: list[Row]) -> int | None:
    return int(statistics.median(int(ms) for (ms,) in rows)) if rows else None


def _fitted(rows: list[Row]) -> MemoryModel | None:
    return fit(
        MemoryPoint(cores=int(cores or 0), peak_bytes=int(peak), killed=bool(kills), whole=source != UsageSource.RUSAGE)
        for cores, peak, kills, source in rows
    )


class InstanceState:
    """The instance's records, over *db*'s connections."""

    def __init__(self, db: RecordsDB) -> None:
        self._db = db
        self.placements = PlacementTables(db)
        """The scheduler's placement trace tables."""
        self.provisioned = ProvisioningTables(db)
        """The builder machines the provisioner started."""
        self.builder_platforms = BuilderPlatformTables(db)
        """The systems and features each dialling builder registered."""

    @property
    def usable(self) -> bool:
        """The records can be read: the database is open and pynixd's tables are at this pynixd's version."""
        return self._db.active and self._db.schema.usable

    @property
    def writable(self) -> bool:
        return self.usable and not self._db.read_only

    @property
    def reads_at_once(self) -> int:
        """:attr:`Backend.reads_at_once <pynixd_store.database.Backend.reads_at_once>` of the database with the records."""
        return self._db.reads_at_once

    async def record_build_observation(self, identity: DerivationIdentity, observation: BuildObservation) -> int | None:
        """Store one build's cost, and keep the newest :data:`OBSERVATIONS_KEPT` of its identity and store, and its newest ``BUILT``.

        Answers the row id, or ``None`` when nothing was written.
        """
        if not self.writable:
            return None
        key = (identity.name, identity.system, identity.shape, observation.store_id)

        async def write(db: Session) -> int:
            await db.execute(
                db.sql.observations.insert_derivation_shape,
                (
                    identity.shape,
                    db.sql.codec.string_list(identity.keys),
                    db.sql.codec.string_list(identity.features),
                ),
            )
            row_id = await db.insert(
                db.sql.observations.insert_build_observation,
                (
                    *key,
                    observation.status,
                    observation.queued_ms,
                    observation.inputs_ms,
                    observation.inputs_bytes,
                    observation.build_ms,
                    observation.cpu_user_us,
                    observation.cpu_system_us,
                    observation.pull_ms,
                    observation.pull_bytes,
                    observation.resource_source,
                    observation.peak_memory_bytes,
                    observation.io_read_bytes,
                    observation.io_write_bytes,
                    observation.cpu_stall_us,
                    observation.memory_stall_us,
                    observation.io_stall_us,
                    observation.host_resource_source,
                    observation.host_cpu_user_us,
                    observation.host_cpu_system_us,
                    observation.host_peak_memory_bytes,
                    observation.cores,
                    observation.oom_kills,
                    observation.send_ms,
                    observation.receive_ms,
                    observation.fetch_ms,
                    observation.import_ms,
                    observation.wait_ms,
                ),
            )
            await db.executemany(
                db.sql.observations.insert_build_observation_sample,
                [
                    (row_id, s.at_ms, s.cpu_us, s.memory_bytes, s.io_read_bytes, s.io_write_bytes)
                    for s in observation.samples
                ],
            )
            # The samples first: the subquery finds the rows the next statement removes.
            pruned = dict(zip(("name", "system", "shape", "store"), key, strict=True), kept=OBSERVATIONS_KEPT)
            await db.execute(db.sql.observations.prune_build_observation_samples, pruned)
            await db.execute(db.sql.observations.prune_build_observations, pruned)
            return row_id

        try:
            return await self._db.run_write("InstanceState.record_build_observation", write)
        except DatabaseError:
            log.warning("record_build_observation_failed", name=identity.name, exc_info=True)
            return None

    async def _newest(self, of_shape: str, of_name: str, identities: Sequence[DerivationIdentity]) -> list[list[Row]]:
        """The newest rows of each of *identities* by its shape, else by its name and system under any shape: a derivation
        that gained an attribute is still mostly the same build. No rows when the history cannot be read."""
        if not self.usable or not identities:
            return [[] for _ in identities]
        try:
            async with self._db.connection() as session:
                rows = await session.fetchall_each(
                    of_shape, [(one.name, one.system, one.shape, OBSERVATIONS_KEPT) for one in identities]
                )
                unseen = [place for place, found in enumerate(rows) if not found]
                by_name = await session.fetchall_each(
                    of_name, [(identities[place].name, identities[place].system, OBSERVATIONS_KEPT) for place in unseen]
                )
        except DatabaseError:
            log.debug("build_history_failed", names=[one.name for one in identities[:3]], exc_info=True)
            return [[] for _ in identities]
        for place, found in zip(unseen, by_name, strict=True):
            rows[place] = found
        return rows

    async def histories(self, identities: Sequence[DerivationIdentity]) -> list[BuildHistory]:
        """:meth:`expected_build_ms` and :meth:`memory_model` of many builds, in their order."""
        sql = self._db.sql.observations
        times = await self._newest(sql.build_ms_of_shape, sql.build_ms_of_name, identities)
        peaks = await self._newest(sql.memory_points_of_shape, sql.memory_points_of_name, identities)
        return [BuildHistory(_median_ms(ms), _fitted(peak)) for ms, peak in zip(times, peaks, strict=True)]

    async def expected_build_ms(self, identity: DerivationIdentity) -> int | None:
        """The median time of the identity's recent ``BUILT`` builds, on any store."""
        sql = self._db.sql.observations
        [rows] = await self._newest(sql.build_ms_of_shape, sql.build_ms_of_name, [identity])
        return _median_ms(rows)

    async def memory_model(self, identity: DerivationIdentity) -> MemoryModel | None:
        """The peak memory of the identity's recent ``BUILT`` and killed attempts, on any store, as a function of cores.

        A VM build counts its host peak: the guest's RAM is what the host's available memory loses.
        """
        sql = self._db.sql.observations
        [rows] = await self._newest(sql.memory_points_of_shape, sql.memory_points_of_name, [identity])
        return _fitted(rows)

    async def cores_used(self, identity: DerivationIdentity) -> float | None:
        """The median cores the identity's recent ``BUILT`` builds kept busy: CPU time over build time, on any store."""
        sql = self._db.sql.observations
        [rows] = await self._newest(sql.cpu_of_shape, sql.cpu_of_name, [identity])
        if not rows:
            return None
        return statistics.median(
            (int(user) + int(system or 0)) / (int(build_ms) * 1000) for user, system, build_ms in rows
        )

    async def expected_build_ms_on(self, identity: DerivationIdentity, store_id: str) -> BuildEstimate:
        """The median time of the identity's recent ``BUILT`` builds on *store_id*, and which history answered.

        Falls back to the shape on any store, then to the name and system.
        """
        if not self.usable:
            return BuildEstimate()
        shape = (identity.name, identity.system, identity.shape)
        try:
            for source, query, params in (
                (
                    BuildEstimateSource.SHAPE_ON_STORE,
                    self._db.sql.observations.build_ms_of_shape_on_store,
                    (*shape, store_id),
                ),
                (BuildEstimateSource.SHAPE, self._db.sql.observations.build_ms_of_shape, shape),
                (
                    BuildEstimateSource.NAME,
                    self._db.sql.observations.build_ms_of_name,
                    (identity.name, identity.system),
                ),
            ):
                rows = await self._db.fetchall(query, (*params, OBSERVATIONS_KEPT))
                if rows:
                    own = source is BuildEstimateSource.SHAPE_ON_STORE
                    return BuildEstimate(
                        build_ms=int(statistics.median(int(row[0]) for row in rows)),
                        source=source,
                        measured_at=int(rows[len(rows) // 2][1]) if own else None,
                    )
        except DatabaseError:
            log.debug("expected_build_ms_on_failed", name=identity.name, exc_info=True)
        return BuildEstimate()

    async def store_link(self, store_id: str, *, pool: str | None = None) -> StoreLink:
        """The store's transfer speed each way and its dispatch round trip, from its newest rows.

        A machine of *pool* reads the rows of the pool: it has none of its own when the first builds choose.

        The round trip is the median build time of the successes that built nothing: their whole time is delegation.
        """
        if not self.usable:
            return StoreLink()
        try:
            sql = self._db.sql.observations
            rows = (
                await self._db.fetchall(sql.store_link, (store_id, LINK_ROWS))
                if pool is None
                else await self._db.fetchall(sql.store_link_of_pool, (pool, LINK_MACHINES, LINK_ROWS))
            )
        except DatabaseError:
            log.debug("store_link_failed", store_id=store_id, exc_info=True)
            return StoreLink()
        send_start_ms, send_bytes_per_s = link_speed(
            timed=((int(r[1]), int(r[6])) for r in rows if r[1] and r[6]),
            whole=((int(r[1]), int(r[2])) for r in rows if r[1] and r[2] and r[8] is None),
        )
        receive_start_ms, receive_bytes_per_s = link_speed(
            timed=((int(r[3]), int(r[7])) for r in rows if r[3] and r[7]),
            whole=((int(r[3]), int(r[4])) for r in rows if r[3] and r[4] and r[8] is None),
        )
        round_trips = [int(r[5]) for r in rows[:DISPATCH_ROWS] if r[0] != 0 and r[5] is not None]
        return StoreLink(
            send_bytes_per_s=send_bytes_per_s,
            receive_bytes_per_s=receive_bytes_per_s,
            dispatch_ms=int(statistics.median(round_trips)) if round_trips else None,
            send_start_ms=send_start_ms,
            receive_start_ms=receive_start_ms,
        )

    async def expected_bytes(self, identity: DerivationIdentity, store_id: str, *, local_id: str) -> ExpectedBytes:
        """The median bytes the identity sent to this store, and pulled from any store but *local_id*."""
        if not self.usable:
            return ExpectedBytes()
        shape = (identity.name, identity.system, identity.shape)
        try:
            inputs = [
                int(r[0])
                for r in await self._db.fetchall(
                    self._db.sql.observations.inputs_bytes, (*shape, store_id, OBSERVATIONS_KEPT)
                )
            ]
            pulls = [
                int(r[0])
                for r in await self._db.fetchall(
                    self._db.sql.observations.pull_bytes, (*shape, local_id, OBSERVATIONS_KEPT)
                )
            ]
        except DatabaseError:
            log.debug("expected_bytes_failed", name=identity.name, exc_info=True)
            return ExpectedBytes()
        return ExpectedBytes(
            inputs=int(statistics.median(inputs)) if inputs else None,
            pull=int(statistics.median(pulls)) if pulls else None,
        )
