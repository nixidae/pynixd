"""Fakes of what placement reads, held to the Protocols of `pynixd/allocator.py` and `pynixd/placement.py`.

A test passes them with no cast, so the type checker fails a fake that lacks
a member placement reads. nixidae/nixidae#1244.
"""

from __future__ import annotations

import contextlib
import math
import random
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, cast

import anyio

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd.allocator import RankedStore, RankedStores
from pynixd.config import PlacementTraceSettings, PressureSettings, StoreRankingSettings
from pynixd.placement import Placer
from pynixd.placement_trace import PlacementTrace
from pynixd.pressure import BuildLimit
from pynixd.psi import CpuUtil, SystemHealth
from pynixd.serde import (
    AddTempRootRequest,
    AddTempRootsRequest,
    BasicDerivation,
    BuildDerivationRequest,
    SetOptionsRequest,
)
from pynixd.store.base import Store
from pynixd.store.wire_methods import WireWrites
from tests._conftest.client_options import set_options

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping, Sequence, Set

    from nix_daemon_protocol.context import LogSink
    from nix_daemon_protocol.drv_output import DrvOutput
    from nix_daemon_protocol.realisation import Realisation
    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd.build_queue import BuildQueue, QueuedBuild
    from pynixd.connection import ClientConn
    from pynixd.placement import Estimates, PlacedStore, Ranks, StartFailure
    from pynixd_store.build_stats import StoreEstimate
    from pynixd_store.store_path import StorePath


@dataclass
class FakeMonitor:
    health: SystemHealth = field(default_factory=SystemHealth)
    silent: bool = False
    most_room_bytes: int = 0


def cpu(utilization: float) -> CpuUtil:
    return CpuUtil(utilization=utilization, cores=1.0, throttled_pct=0.0)


class FakeConn:
    """A build connection: it records each request it carries, holds roots, and answers the rest with *answer*."""

    def __init__(self, features: frozenset[str] = frozenset(), events: list[str] | None = None) -> None:
        self.standard_features = features
        self.features = set(features)
        self.holds_roots = False
        self.dirty = False
        self.closed = False
        self.caller_watches = False
        self.beat_at: float | None = None
        self.last_read_at = -math.inf
        self.calls: list[WireRequest] = []
        self.events = events
        self.answer: Callable[[WireRequest], Awaitable[Any]] | None = None
        self.during: Callable[[LogSink], Awaitable[None]] | None = None
        """Runs with a `BuildDerivation` call's log sink before *answer*: a builder that prints as it builds."""

    async def call(
        self,
        request: WireRequest,
        *,
        sink: LogSink | None = None,
        traceparent: str = "",
        suppress_last: bool = False,
        raise_on_error: bool = False,
        options: SetOptionsRequest | None = None,
        keep_logs: bool | None = None,
    ) -> Any:
        del traceparent, suppress_last, options, keep_logs
        self.calls.append(request)
        self.last_read_at = time.monotonic()
        if isinstance(request, (AddTempRootRequest, AddTempRootsRequest)):
            assert raise_on_error, "a root that did not hold must fail the build"
            if self.events is not None:
                self.events.append("hold")
            return None
        if self.answer is None:
            raise AssertionError(f"the connection was not asked to answer {type(request).__name__}")
        if self.during is not None and sink is not None and isinstance(request, BuildDerivationRequest):
            await self.during(sink)
        return await self.answer(request)

    def beat(self) -> None:
        """The daemon says that it still works on the build."""
        self.beat_at = self.last_read_at = time.monotonic()

    async def close(self) -> None:
        self.closed = True
        if self.events is not None:
            self.events.append("closed")


class FakeStore:
    """A healthy, unmonitored store that builds every system unless *systems* names them."""

    def __init__(
        self,
        store_id: StoreId,
        *,
        systems: set[str] | None = None,
        session_only: bool = False,
        last_resort: bool = False,
        last_resort_systems: frozenset[str] = frozenset(),
        monitor: FakeMonitor | None = None,
        pool: str | None = None,
        own_pods: bool = False,
        mandatory_features: frozenset[str] = frozenset(),
        builds_here: bool | None = None,
        no_schedule: bool = False,
    ) -> None:
        self.store_id = store_id
        self.builds_here = store_id == LOCAL_STORE_ID if builds_here is None else builds_here
        """As :class:`pynixd.builders.Builder`'s; by default the local store's builder alone."""
        self.records_its_builds = False
        self.queues_builds = False
        self.places_builds = False
        self.pool = pool
        self.own_pods = own_pods
        self.node_wait: str | None = None
        self.reserved_for: str | None = None
        self.node_name: str | None = None
        self.most_builds: int | None = None
        self.mandatory_features = mandatory_features
        self.systems = systems
        self.cpu_util: CpuUtil | None = None
        self.monitor = monitor
        self.in_flight = 0
        self.score_penalty = 0.0
        self.system_score_penalty: dict[str, float] = {}
        self.priority = 1.0
        self.is_healthy = True
        self.link_lost = False
        self.draining = False
        self.no_schedule = no_schedule
        self.last_resort = last_resort
        self.last_resort_systems = last_resort_systems
        self.session_only = session_only
        self.disk_full_until = 0.0
        self.unreachable_wait = 600.0
        self.reach_failed_at = math.inf
        self.reached_for = 0
        """How many times placement asked this store to reconnect at once."""
        self.build_limit = BuildLimit(str(store_id), 1_000, PressureSettings())
        self.feature_matrix: dict[str, set[str]] = {}
        self.asked_systems: frozenset[str] = frozenset()
        self.daemon_client = self
        self.local_builder: FakeStore | None = self
        self.answer: Callable[[WireRequest], Awaitable[Any]] | None = None
        """What the store answers an operation with; a store asked with none fails the test."""
        self.runs_daemon = True
        self.cores: int | None = None
        self.build_cores: int | None = None
        self.fetch_fixed_inputs_from: int | None = None
        self.downloads_results = False
        self.events: list[str] | None = None
        """Each connection taken and given back, when a test watches the order."""
        self.conn = FakeConn()
        """The connection `build_conn` and `transfer_conn` hand out."""
        self.handshake: Callable[[], Awaitable[None]] | None = None
        """What a fresh session does; `None` answers at once."""
        self.handshakes = 0
        self.hold_conns: list[FakeConn] = []
        """The connections `open_hold` handed out."""

    def reach_soon(self) -> None:
        self.reached_for += 1

    def supports_derivation(self, system: str, features: set[str]) -> bool:
        return self.mandatory_features <= features and (self.systems is None or system in self.systems)

    async def execute(self, request: WireRequest, client: ClientConn | None = None) -> Any:
        del client
        if self.answer is None:
            raise AssertionError(f"{self.store_id} was not asked to answer {type(request).__name__}")
        return await self.answer(request)

    async def query_valid_paths(self, paths: Iterable[StorePath], *, substitute: bool = False) -> set[StorePath]:
        return await Store.query_valid_paths(cast("Store", self), paths, substitute=substitute)

    async def query_closure_with_info(self, paths: Iterable[StorePath]) -> list[ValidPathInfo]:
        return await Store.query_closure_with_info(cast("Store", self), paths)

    async def register_drv_output(
        self, realisation: Realisation, drv_path: StorePath, *, check_sigs: bool = True
    ) -> None:
        await WireWrites.register_drv_output(cast("Any", self), realisation, drv_path, check_sigs=check_sigs)

    async def find_realisation(self, key: DrvOutput, drv_path: StorePath, *, by_path: bool) -> Realisation | None:
        return await Store.find_realisation(cast("Store", self), key, drv_path, by_path=by_path)

    @contextlib.asynccontextmanager
    async def _held(self, name: str) -> AsyncIterator[FakeConn]:
        if self.events is not None:
            self.events.append(f"{name} taken")
        try:
            yield self.conn
        finally:
            if self.events is not None:
                self.events.append(f"{name} given back")

    def build_conn(self, options: SetOptionsRequest | None = None) -> contextlib.AbstractAsyncContextManager[FakeConn]:
        del options
        return self._held("slot")

    def transfer_conn(self) -> contextlib.AbstractAsyncContextManager[FakeConn]:
        return self._held("transfer")

    async def open_hold(self) -> FakeConn:
        """A connection of its own, for an output hold: its events say ``hold conn``, then ``hold``, ``closed``."""
        if self.events is not None:
            self.events.append("hold conn")
        self.handshakes += 1
        if self.handshake is not None:
            await self.handshake()
        conn = FakeConn(self.conn.standard_features, self.events)
        conn.answer = self.conn.answer
        self.hold_conns.append(conn)
        return conn


@dataclass
class FakeRequest:
    derivation: BasicDerivation = field(
        default_factory=lambda: BasicDerivation(platform="x86_64-linux", builder="/bin/sh")
    )


@dataclass
class FakeBuild:
    request: FakeRequest = field(default_factory=FakeRequest)
    builders: frozenset[StoreId] | None = None
    failed_on: frozenset[StoreId] = frozenset()
    external_systems: frozenset[str] = frozenset()
    pools: tuple[str, ...] = ()
    not_here: bool = False
    guest_on: frozenset[StoreId] = frozenset()
    no_guest_room_on: frozenset[StoreId] = frozenset()
    leaves_machine: bool = False
    last_resort_from: float | None = None

    @classmethod
    def on(cls, platform: str, *, builders: frozenset[StoreId] | None = None, pools: tuple[str, ...] = ()) -> FakeBuild:
        return cls(FakeRequest(BasicDerivation(platform=platform, builder="/bin/sh")), builders, pools=pools)

    def is_blacklisted(self, store_id: StoreId) -> bool:
        return store_id in self.failed_on


class FixedRanking:
    """A ranking that answers what *rank* answers for each build."""

    def __init__(self, rank: Callable[[QueuedBuild], list[RankedStore[FakeStore]]]) -> None:
        self.rank = rank

    @classmethod
    def of(cls, *stores: FakeStore) -> FixedRanking:
        """The same ranking for every build: *stores*, best first."""
        return cls(lambda _build: [RankedStore(store.store_id, 0.0, store) for store in stores])

    def rank_stores(
        self,
        build: QueuedBuild,
        assigned_this_pass: Mapping[StoreId, int],
        running_builds: Mapping[StoreId, int] | None = None,
        transfer_seconds: Mapping[StoreId, float] | None = None,
        estimates: Mapping[StoreId, StoreEstimate] | None = None,
        expected_build_seconds: float | None = None,
    ) -> RankedStores[FakeStore]:
        del assigned_this_pass, running_builds, transfer_seconds, estimates, expected_build_seconds
        return RankedStores(self.rank(build))


class NoEstimates:
    """No store has a measured cost."""

    async def price(self, builds: Iterable[QueuedBuild]) -> None:
        del builds

    async def transfer_seconds(self, build: QueuedBuild) -> dict[StoreId, float]:
        del build
        return {}


class FixedRng(random.Random):
    """Every draw returns *value*."""

    def __init__(self, value: float) -> None:
        super().__init__()
        self.value = value

    def random(self) -> float:
        return self.value


class Spawned:
    """The stores the placer started builds on, in order. It runs nothing."""

    def __init__(self) -> None:
        self.stores: list[StoreId] = []

    def __call__(self, build: QueuedBuild, store: FakeStore) -> None:
        build.worker = anyio.CancelScope()
        self.stores.append(store.store_id)


def _conforms(store: FakeStore, ranking: FixedRanking) -> tuple[PlacedStore, Ranks[FakeStore], Estimates]:
    """Never called. A fake that lacks a member fails `checks.types` here, and the error names the member."""
    return store, ranking, NoEstimates()


def fake_placer(
    queue: BuildQueue,
    ranking: Ranks[FakeStore],
    spawned: Spawned,
    *,
    local: FakeStore | None = None,
    stores: Mapping[StoreId, FakeStore] | None = None,
    settings: StoreRankingSettings | None = None,
    estimator: Estimates | None = None,
    rng: random.Random | None = None,
    start_failures: Mapping[StoreId, StartFailure[FakeStore]] | None = None,
    local_builder: bool = True,
    handoff: FakeStore | None = None,
    coming: Sequence[Mapping[str, Set[str]]] = (),
) -> Placer[FakeStore]:
    """A placer over fake stores: a trace with no database, and *coming*, the matrix of each builder that may still
    register.

    With *local_builder* false the local store builds nothing, as a store whose `local_builder` is `None`.
    """
    return Placer(
        start_failures=lambda: start_failures or {},
        queue=queue,
        local=(local or FakeStore(LOCAL_STORE_ID)) if local_builder else None,
        local_id=LOCAL_STORE_ID,
        stores=lambda: stores or {},
        ranking=ranking,
        settings=settings or StoreRankingSettings(),
        trace=PlacementTrace(PlacementTraceSettings()),
        estimator=estimator or NoEstimates(),
        rng=rng or FixedRng(0.5),
        dynamic=lambda _failed, _required: coming,
        spawn=spawned,
        handoff=lambda: handoff,
    )


def options(max_build_jobs: int) -> SetOptionsRequest:
    """A client's `SetOptions` with every field, because no field has a default."""
    return set_options(max_build_jobs=max_build_jobs, build_cores=0)
