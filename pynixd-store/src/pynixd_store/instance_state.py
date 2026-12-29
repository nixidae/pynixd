"""pynixd's records of this instance: what builds cost, where the scheduler placed them, the machines it started.

``docs/design/store-architecture.md``, "Data owners". The records belong to the
instance, not to the store a client is served from. A store pynixd manages
holds them in its store database. A relay's database is its daemon's, so the
records go in pynixd's own file (:class:`InstanceDB`, :attr:`PynixdSettings.instance_db`),
never in another store's.
"""

from __future__ import annotations

import statistics
from typing import TYPE_CHECKING

import structlog

from .build_stats import BuildEstimate, BuildEstimateSource, ExpectedBytes, StoreLink, measured_speed
from .builder.usage import UsageSource
from .builder_platform_tables import BuilderPlatformTables
from .database import DatabaseError
from .memory_model import MemoryPoint, fit
from .placement_tables import PlacementTables
from .provisioning_tables import ProvisioningTables

if TYPE_CHECKING:
    from .build_stats import BuildObservation, DerivationIdentity
    from .memory_model import MemoryModel
    from .records_db import RecordsDB

log = structlog.get_logger(__name__)


OBSERVATIONS_KEPT = 20
"""Rows kept per identity and store. Enough for a median that one outlier
cannot move, and few enough that a store's history stays a few MB."""

LINK_ROWS = 1000
"""A store's newest rows that its transfer speed reads. Most builds move little: with 50 rows, no large transfer
was among them for hours. nixidae/nixidae#2337."""
DISPATCH_ROWS = 50
"""The newest of them that the dispatch round trip reads."""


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

    async def record_build_observation(self, identity: DerivationIdentity, observation: BuildObservation) -> int | None:
        """Store one build's cost, and keep the newest :data:`OBSERVATIONS_KEPT` of its identity and store, and its newest ``BUILT``.

        Answers the row id, or ``None`` when nothing was written.
        """
        if not self.writable:
            return None
        key = (identity.name, identity.system, identity.shape, observation.store_id)
        try:
            async with self._db.transaction() as db:
                await db.execute(
                    self._db.sql.observations.insert_derivation_shape,
                    (
                        identity.shape,
                        self._db.sql.codec.string_list(identity.keys),
                        self._db.sql.codec.string_list(identity.features),
                    ),
                )
                row_id = await db.insert(
                    self._db.sql.observations.insert_build_observation,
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
                    ),
                )
                await db.executemany(
                    self._db.sql.observations.insert_build_observation_sample,
                    [
                        (row_id, s.at_ms, s.cpu_us, s.memory_bytes, s.io_read_bytes, s.io_write_bytes)
                        for s in observation.samples
                    ],
                )
                # The samples first: the subquery finds the rows the next statement removes.
                pruned = dict(zip(("name", "system", "shape", "store"), key, strict=True), kept=OBSERVATIONS_KEPT)
                await db.execute(self._db.sql.observations.prune_build_observation_samples, pruned)
                await db.execute(self._db.sql.observations.prune_build_observations, pruned)
        except DatabaseError:
            log.warning("record_build_observation_failed", name=identity.name, exc_info=True)
            return None
        return row_id

    async def expected_build_ms(self, identity: DerivationIdentity) -> int | None:
        """The median time of the identity's recent ``BUILT`` builds, on any store.

        Falls back to the name and system under any shape: a derivation that
        gained an attribute is still mostly the same build.
        """
        if not self.usable:
            return None
        try:
            for query, params in (
                (
                    self._db.sql.observations.build_ms_of_shape,
                    (identity.name, identity.system, identity.shape, OBSERVATIONS_KEPT),
                ),
                (self._db.sql.observations.build_ms_of_name, (identity.name, identity.system, OBSERVATIONS_KEPT)),
            ):
                rows = await self._db.fetchall(query, params)
                if rows:
                    return int(statistics.median(int(row[0]) for row in rows))
        except DatabaseError:
            log.debug("expected_build_ms_failed", name=identity.name, exc_info=True)
        return None

    async def memory_model(self, identity: DerivationIdentity) -> MemoryModel | None:
        """The peak memory of the identity's recent ``BUILT`` and killed attempts, on any store, as a function of cores.

        A VM build counts its host peak: the guest's RAM is what the host's available memory loses. Falls back to the
        name and system under any shape, as :meth:`expected_build_ms` does.
        """
        if not self.usable:
            return None
        try:
            for query, params in (
                (
                    self._db.sql.observations.memory_points_of_shape,
                    (identity.name, identity.system, identity.shape, OBSERVATIONS_KEPT),
                ),
                (self._db.sql.observations.memory_points_of_name, (identity.name, identity.system, OBSERVATIONS_KEPT)),
            ):
                rows = await self._db.fetchall(query, params)
                if rows:
                    return fit(
                        MemoryPoint(
                            cores=int(cores or 0),
                            peak_bytes=int(peak),
                            killed=bool(kills),
                            whole=source != UsageSource.RUSAGE,
                        )
                        for cores, peak, kills, source in rows
                    )
        except DatabaseError:
            log.debug("memory_model_failed", name=identity.name, exc_info=True)
        return None

    async def cores_used(self, identity: DerivationIdentity) -> float | None:
        """The median cores the identity's recent ``BUILT`` builds kept busy: CPU time over build time, on any store.

        Falls back to the name and system under any shape, as :meth:`expected_build_ms` does.
        """
        if not self.usable:
            return None
        try:
            for query, params in (
                (
                    self._db.sql.observations.cpu_of_shape,
                    (identity.name, identity.system, identity.shape, OBSERVATIONS_KEPT),
                ),
                (self._db.sql.observations.cpu_of_name, (identity.name, identity.system, OBSERVATIONS_KEPT)),
            ):
                rows = await self._db.fetchall(query, params)
                if rows:
                    return statistics.median(
                        (int(user) + int(system or 0)) / (int(build_ms) * 1000) for user, system, build_ms in rows
                    )
        except DatabaseError:
            log.debug("cores_used_failed", name=identity.name, exc_info=True)
        return None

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

    async def store_link(self, store_id: str) -> StoreLink:
        """The store's transfer speed each way and its dispatch round trip, from its newest rows.

        The round trip is the median build time of the successes that built nothing: their whole time is delegation.
        """
        if not self.usable:
            return StoreLink()
        try:
            rows = await self._db.fetchall(self._db.sql.observations.store_link, (store_id, LINK_ROWS))
        except DatabaseError:
            log.debug("store_link_failed", store_id=store_id, exc_info=True)
            return StoreLink()
        send_start_ms, send_bytes_per_s = measured_speed((int(r[1]), int(r[2])) for r in rows if r[1] and r[2])
        receive_start_ms, receive_bytes_per_s = measured_speed((int(r[3]), int(r[4])) for r in rows if r[3] and r[4])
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
