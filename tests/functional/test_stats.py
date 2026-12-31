"""Test build statistics tracking and prioritization.

All tests in this file are statistics/metrics tests that don't trigger Store operations.
"""

from __future__ import annotations

import contextlib
import sqlite3
from contextlib import asynccontextmanager, closing
from typing import TYPE_CHECKING, Any, Self

import anyio
import pytest
import structlog

from nix_daemon_protocol.ids import BuildId, StoreId
from pynixd import Server
from pynixd.answer import Answer
from pynixd.build_queue import QueuedBuild
from pynixd.config import PynixdSettings, StoreRankingSettings
from pynixd.psi import CpuUtil
from pynixd.serde import (
    BasicDerivation,
    BuildDerivationRequest,
    BuildDerivationResponse,
    BuildMode,
    BuildResult,
    BuildResultStatus,
    DerivationOutput,
    QueryAllValidPathsRequest,
    QueryAllValidPathsResponse,
    QueryClosureWithInfoRequest,
    QueryClosureWithInfoResponse,
    SetOptionsRequest,
)
from pynixd.store import LocalStore, local_store_for
from pynixd_store.build_stats import BuildObservation, identity_of
from pynixd_store.instance_state import OBSERVATIONS_KEPT, InstanceState
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.store_layout import StoreLayout
from pynixd_store.store_path import StorePath
from tests._conftest.invariants import Invariant
from tests._conftest.reference_daemon import relayed_daemon
from tests.conftest import STORE_PREFIX, make_test_spec, rmtree_robust, serde_path

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    from nix_daemon_protocol.context import LogSink
    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd_store.build_stats import DerivationIdentity

log = structlog.get_logger(__name__)

_REMOTE_ONLY = "fasttrack-remote-only"
"""A system feature the remote alone names: the blocker build goes there, and nowhere else."""


@asynccontextmanager
async def _remote(
    store_path: Path, delays: dict[str, float] | None = None, **spec: Any
) -> AsyncIterator[StatsTestStore]:
    """A builder that fakes its builds on the connections of a plain Nix daemon."""
    async with relayed_daemon(make_test_spec(store_id="remote", store_path=store_path, no_probe=True, **spec)) as relay:
        store = StatsTestStore(relay)
        store.build_delays.update(delays or {})
        yield store


class StatsTestStore(LocalStore):
    """A builder that simulates builds with specific durations.

    A `LocalStore`, not an engine store: the scheduler builds on a store's
    daemon client, so a fake `build_conn` belongs on the client.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.build_delays: dict[str, float] = {}

    @asynccontextmanager
    async def build_conn(self, options: SetOptionsRequest | None = None) -> AsyncIterator[Any]:  # type: ignore[override]
        # **The `options` parameter is not decoration.** Issue nixidae/nixidae#231 gave a
        # build the option set of the client that asked for it, and
        # `Executor.run` has passed it ever since. A stand-in
        # without it made the build crash with a `TypeError` that the
        # scheduler reported as "Internal scheduler error", so this test read
        # an empty stats table and blamed the recording. Issue #29.
        async with self.build_pool.acquire("build", options):

            class MockConn:
                def __init__(self, store: StatsTestStore) -> None:
                    self.store = store
                    self.op_log: list[str] = []
                    self.standard_features: frozenset[str] = frozenset()
                    self.beat_at: float | None = None
                    self.last_read_at = float("-inf")

                async def __aenter__(self) -> Self:
                    return self

                async def __aexit__(self, *args: object) -> None:
                    pass

                async def call(
                    self,
                    request: object,
                    *,
                    sink: object = None,
                    traceparent: str = "",
                    suppress_last: bool = False,
                    raise_on_error: bool = False,
                    options: object = None,
                    keep_logs: object = None,
                ) -> BuildDerivationResponse:
                    if isinstance(request, BuildDerivationRequest):
                        pname = request.derivation.env.get("pname", "unknown")
                        delay = self.store.build_delays.get(pname, 0.1)
                        await anyio.sleep(delay)
                        return BuildDerivationResponse(
                            result=BuildResult(status=BuildResultStatus.BUILT),
                        )
                    raise NotImplementedError(
                        f"MockConn doesn't support {type(request)}",
                    )

            yield MockConn(self)

    async def execute(
        self,
        request: WireRequest,
        suppress_last: bool = False,
        skip_probe: bool = False,
        mark: bool = True,
    ) -> Any:
        if isinstance(request, QueryAllValidPathsRequest):
            return QueryAllValidPathsResponse(paths=set())

        if isinstance(request, QueryClosureWithInfoRequest):
            # **An empty closure, because this store has no NAR to give.**
            # It answered with one `ValidPathInfo` for each path asked and a
            # `nar_size` of 0. A size of zero means unknown, not empty, so
            # `stream_paths_store_to_store` wrote a frame holding no NAR and
            # the destination daemon answered `reached end of FramedSource`.
            #
            # It looked like a flake because the destination usually had the
            # path already, from the state an earlier run left under
            # `STORE_PREFIX`: a fresh store transferred, a reused one did
            # not. Issue #48.
            #
            # Nothing to pull is what this store means, and `_pull_outputs`
            # returns at once for it. The test measures the stats row.
            return QueryClosureWithInfoResponse(infos=[])
        return await super().execute(
            request,
            suppress_last,
            skip_probe=skip_probe,
        )

    async def call(
        self,
        request: WireRequest,
        suppress_last: bool = False,
        raise_on_error: bool = False,
        skip_probe: bool = False,
        keep_logs: bool = False,
        sink: LogSink | None = None,
    ) -> Any:
        return await super().call(
            request,
            suppress_last,
            raise_on_error,
            skip_probe=skip_probe,
            keep_logs=keep_logs,
            sink=sink,
        )


async def test_build_stats_recording(tmp_path: Path) -> None:
    """Verify that build stats are recorded to the DB.

    This was `xfail`, with the reason "DB stats query returns no row". That
    is the symptom. The cause was the order in `Executor.collect_outputs`: the pull
    of the outputs ran first, it raised `ConnectionRefusedError` against the
    fake stores of this module, and the statistics of a build that had
    already succeeded went with it.
    """
    pynixd_local_path = STORE_PREFIX / "stats-local"
    pynixd_remote_path = STORE_PREFIX / "stats-remote"
    rmtree_robust(pynixd_local_path)
    rmtree_robust(pynixd_remote_path)
    pynixd_local_path.mkdir(parents=True, exist_ok=True)
    pynixd_remote_path.mkdir(parents=True, exist_ok=True)

    pynixd_local = local_store_for(
        # The row under test is the remote's. With `remote_setup_seconds`
        # the local store ranks first for this build. Issue nixidae/nixidae#1125.
        make_test_spec(store_id="local", store_path=pynixd_local_path, no_probe=True, no_schedule=True),
    )

    async with (
        _remote(pynixd_remote_path, {"fast-pkg": 0.05}) as pynixd_remote,
        Server(
            stores={StoreId("local"): pynixd_local, StoreId("remote"): pynixd_remote},
            ssh_port=None,
            unix_path=pynixd_local_path / "socket",
        ) as server,
    ):
        # 1. Run a build to generate stats
        out_path = StorePath("/nix/store/00000000000000000000000000000004-fast-pkg")

        drv = BasicDerivation(
            platform="x86_64-linux",
            builder="/bin/sh",
            env={"pname": "fast-pkg", "version": "1.0"},
            outputs={
                "out": DerivationOutput(
                    path=str(out_path),
                    method="",
                    hash_digest="",
                ),
            },
        )
        req = BuildDerivationRequest(
            drv_path=serde_path(
                StorePath(
                    "/nix/store/00000000000000000000000000000001-fast-pkg.drv",
                ),
            ),
            derivation=drv,
            build_mode=BuildMode.NORMAL,
        )
        # We use the scheduler directly to avoid proxy overhead
        scheduler = server.scheduler
        assert scheduler is not None

        _build_id, future = await scheduler.build_derivation(
            req,
        )
        await future.wait()

        # 2. Check the DB.
        #
        # **The future resolves before the row exists, and that is deliberate.**
        # `Executor.run` calls `queue.complete` as soon as the
        # backend answers, and `Executor.collect_outputs` runs after that and holds
        # `_record_observation`. Issue #12 states the same order from the
        # other side: the client is told the build succeeded before the pull
        # runs. So the row lands a moment after `await future.wait()` returns, and a
        # read at that instant found nothing and read as "the recording is
        # broken". Issue #29.
        assert pynixd_local.db is not None
        row = None
        with anyio.fail_after(10):
            while row is None:
                row = await pynixd_local.db.fetchone(
                    "SELECT name, buildMs FROM PynixdBuildObservation WHERE name = 'fast-pkg'",
                )
                if row is None:
                    await anyio.sleep(0.05)

        assert row[0] == "fast-pkg"
        # The 50 ms delay this store was given, recorded. The floor is 45
        # and not 50: `scheduler.py` stores `int((monotonic() - start) *
        # 1000)`, which truncates, and a 50 ms sleep that returns a few
        # hundred microseconds early is written as 49. Measured on a CI
        # runner, where the same test records 49 and fails a floor of 50.
        # 45 still separates a recorded delay from one that never ran.
        assert 45 <= row[1] <= 1000


@pytest.mark.allows(Invariant.DIRTY_CONNECTION, reason="the server stops while the remote store still builds")
@pytest.mark.parametrize(("remote_busy", "placed"), [(False, "remote"), (True, "local")], ids=["free", "busy"])
async def test_a_faster_remote_takes_a_build_while_its_slot_is_free(
    tmp_path: Path, remote_busy: bool, placed: str
) -> None:
    """Ranked by expected time, a build goes to the remote that builds it in 0.1 s rather than the local store
    that takes 60 s, and to the local store while the remote's only slot is busy.

    The free case is the control: placement ranks the expected times only with `time_penalty_per_second`, and
    without it both cases went local (#1897).
    """
    pynixd_local_path = STORE_PREFIX / "fasttrack-local"
    pynixd_remote_path = STORE_PREFIX / "fasttrack-remote"
    rmtree_robust(pynixd_local_path)
    rmtree_robust(pynixd_remote_path)
    pynixd_local_path.mkdir(parents=True, exist_ok=True)
    pynixd_remote_path.mkdir(parents=True, exist_ok=True)

    pynixd_local = local_store_for(make_test_spec(store_id="local", store_path=pynixd_local_path, no_probe=True))
    settings = PynixdSettings(
        ssh_port=None,
        unix_path=pynixd_local_path / "socket",
        ranking=StoreRankingSettings(time_penalty_per_second=10.0),
    )

    async with (
        # One build slot: two connections, one of them for transfers.
        _remote(
            pynixd_remote_path,
            feature_matrix={"x86_64-linux": {_REMOTE_ONLY}},
            max_connections=2,
            transfer_connections=1,
        ) as pynixd_remote,
        Server(stores={StoreId("local"): pynixd_local, StoreId("remote"): pynixd_remote}, settings=settings) as server,
    ):
        # The server's own records: the scheduler reads its estimates there, and not through the local store.
        records = server.ctx.instance_state
        assert records is not None
        tiny = identity_of(BasicDerivation(platform="x86_64-linux", builder="", env={"pname": "tiny-pkg"}))
        await records.record_build_observation(tiny, BuildObservation(store_id="remote", status=0, build_ms=100))
        await records.record_build_observation(tiny, BuildObservation(store_id="local", status=0, build_ms=60_000))
        scheduler = server.scheduler
        assert scheduler is not None

        if remote_busy:
            # Occupy the only remote slot with a build only the remote takes.
            pynixd_remote.build_delays["blocker"] = 10.0
            blocker_drv = BasicDerivation(
                platform="x86_64-linux", builder="", env={"pname": "blocker", "requiredSystemFeatures": _REMOTE_ONLY}
            )
            blocker_req = BuildDerivationRequest(
                drv_path=serde_path(StorePath("/nix/store/00000000000000000000000000000000-blocker.drv")),
                derivation=blocker_drv,
                build_mode=BuildMode.NORMAL,
            )
            blocker_id, _ = await scheduler.build_derivation(blocker_req)
            blocker = scheduler.queue.by_id[blocker_id]
            with anyio.fail_after(30):
                while not blocker.is_building:
                    await anyio.sleep(0.1)
            assert blocker.assigned_store_id == StoreId("remote")

        tiny_req = BuildDerivationRequest(
            drv_path=serde_path(StorePath("/nix/store/00000000000000000000000000000003-tiny.drv")),
            derivation=BasicDerivation(platform="x86_64-linux", builder="", env={"pname": "tiny-pkg"}),
            build_mode=BuildMode.NORMAL,
        )
        id_tiny, tiny_answer = await scheduler.build_derivation(tiny_req)
        tiny_build = scheduler.queue.by_id[id_tiny]

        # pynixd's builder refuses a derivation with no outputs: the refusal is an answer, and only the placement
        # matters here.
        with anyio.fail_after(30), contextlib.suppress(Exception):
            await tiny_answer.wait()
        assert tiny_build.assigned_store_id == StoreId(placed)


async def _peak(db: LocalStoreDB, identity: DerivationIdentity) -> int:
    model = await InstanceState(db).memory_model(identity)
    assert model is not None
    return model.peak(1)


async def test_the_memory_model_of_rows_without_cores_is_their_median() -> None:
    """Rows that name no cores give the median of the identity's measured `BUILT` builds, at any cores.

    nixidae/nixidae#1187, nixidae/nixidae#1558.
    """
    path = STORE_PREFIX / "stats-peak-test"
    rmtree_robust(path)
    (path / "nix/var/nix/db").mkdir(parents=True)
    with closing(sqlite3.connect(path / "nix/var/nix/db/db.sqlite")) as conn, conn:
        conn.execute("CREATE TABLE ValidPaths (id INTEGER PRIMARY KEY, path TEXT UNIQUE)")
    async with await LocalStoreDB.open(StoreLayout.chroot(path)) as db:
        testpkg = identity_of(BasicDerivation(platform="x86_64-linux", builder="", env={"pname": "testpkg"}))
        for peak in (500, 300, 400, None):
            await InstanceState(db).record_build_observation(
                testpkg, BuildObservation(store_id="a", status=0, build_ms=1, peak_memory_bytes=peak)
            )
        await InstanceState(db).record_build_observation(
            testpkg, BuildObservation(store_id="a", status=BuildResultStatus.MISC_FAILURE, peak_memory_bytes=9000)
        )

        assert await _peak(db, testpkg) == 400
        # A VM build costs the host its guest's RAM: the host's peak is the one a store's free memory loses.
        vmpkg = identity_of(BasicDerivation(platform="x86_64-linux", builder="", env={"pname": "vmpkg"}))
        await InstanceState(db).record_build_observation(
            vmpkg,
            BuildObservation(store_id="a", status=0, build_ms=1, peak_memory_bytes=300, host_peak_memory_bytes=900),
        )
        assert await _peak(db, vmpkg) == 900
        other = identity_of(BasicDerivation(platform="x86_64-linux", builder="", env={"pname": "otherpkg"}))
        assert await InstanceState(db).memory_model(other) is None
        # `rusage` counts the largest single process; a cgroup counts the whole build.
        mixed = identity_of(BasicDerivation(platform="x86_64-linux", builder="", env={"pname": "mixedpkg"}))
        for source, peak in (("rusage", 100), ("cgroup", 700), ("rusage", 200)):
            await InstanceState(db).record_build_observation(
                mixed,
                BuildObservation(store_id="a", status=0, build_ms=1, resource_source=source, peak_memory_bytes=peak),
            )
        assert await _peak(db, mixed) == 700


async def test_pruning_keeps_the_last_successful_build_of_an_identity() -> None:
    """A run of failures never drops the one build an estimate reads. nixidae/nixidae#1211."""
    path = STORE_PREFIX / "stats-keep-last-test"
    rmtree_robust(path)
    (path / "nix/var/nix/db").mkdir(parents=True)
    with closing(sqlite3.connect(path / "nix/var/nix/db/db.sqlite")) as conn, conn:
        conn.execute("CREATE TABLE ValidPaths (id INTEGER PRIMARY KEY, path TEXT UNIQUE)")
    async with await LocalStoreDB.open(StoreLayout.chroot(path)) as db:
        testpkg = identity_of(BasicDerivation(platform="x86_64-linux", builder="", env={"pname": "testpkg"}))
        await InstanceState(db).record_build_observation(
            testpkg, BuildObservation(store_id="a", status=0, build_ms=500, peak_memory_bytes=700)
        )
        for _ in range(OBSERVATIONS_KEPT + 1):
            await InstanceState(db).record_build_observation(
                testpkg, BuildObservation(store_id="a", status=BuildResultStatus.MISC_FAILURE, build_ms=1)
            )

        assert await InstanceState(db).expected_build_ms(testpkg) == 500
        assert await _peak(db, testpkg) == 700


async def test_expected_build_ms_is_the_median_of_the_identity(tmp_path: Path) -> None:
    """The estimate is the median of the identity's `BUILT` builds, then of its name.

    nixidae/nixidae#1001.
    """
    pynixd_local_path = STORE_PREFIX / "stats-hint-test"
    rmtree_robust(pynixd_local_path)
    (pynixd_local_path / "nix/var/nix/db").mkdir(parents=True)

    db_file = pynixd_local_path / "nix/var/nix/db/db.sqlite"
    with closing(sqlite3.connect(db_file)) as conn, conn:
        conn.execute("CREATE TABLE ValidPaths (id INTEGER PRIMARY KEY, path TEXT UNIQUE)")

    pynixd_local = local_store_for(
        make_test_spec(store_id="local", store_path=pynixd_local_path, no_probe=True),
    )
    async with await LocalStoreDB.open(StoreLayout.chroot(pynixd_local_path)) as db:
        pynixd_local.engine.db = db

        assert db.active

        testpkg = identity_of(BasicDerivation(platform="x86_64-linux", builder="", env={"pname": "testpkg"}))
        for store_id, build_ms in (("a", 500), ("b", 300), ("a", 400)):
            await InstanceState(db).record_build_observation(
                testpkg, BuildObservation(store_id=store_id, status=0, build_ms=build_ms)
            )
        # A builder that already held the output built nothing: no estimate.
        await InstanceState(db).record_build_observation(
            testpkg, BuildObservation(store_id="a", status=BuildResultStatus.ALREADY_VALID, build_ms=5)
        )

        assert await InstanceState(db).expected_build_ms(testpkg) == 400

        # A new attribute is a new shape; the name still answers.
        reshaped = identity_of(
            BasicDerivation(platform="x86_64-linux", builder="", env={"pname": "testpkg", "doCheck": "1"})
        )
        assert reshaped.shape != testpkg.shape
        assert await InstanceState(db).expected_build_ms(reshaped) == 400

        other_system = identity_of(BasicDerivation(platform="aarch64-linux", builder="", env={"pname": "testpkg"}))
        assert await InstanceState(db).expected_build_ms(other_system) is None
        other_name = identity_of(BasicDerivation(platform="x86_64-linux", builder="", env={"pname": "otherpkg"}))
        assert await InstanceState(db).expected_build_ms(other_name) is None


class CpuUtilTestStore(StatsTestStore):
    """StatsTestStore with a settable cpu_util for scheduler testing."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._cpu_util: CpuUtil | None = None

    @property
    def cpu_util(self) -> CpuUtil | None:
        return self._cpu_util

    @cpu_util.setter
    def cpu_util(self, value: CpuUtil | None) -> None:
        self._cpu_util = value


@pytest.mark.xfail(reason="pre-existing: scheduler saturation logic needs review")
async def test_scheduler_skips_saturated_store(tmp_path: Path) -> None:
    """Verify scheduler skips stores at >99% CPU utilization."""
    pynixd_local_path = STORE_PREFIX / "cpu-util-local"
    pynixd_busy_path = STORE_PREFIX / "cpu-util-busy"
    pynixd_free_path = STORE_PREFIX / "cpu-util-free"
    rmtree_robust(pynixd_local_path)
    rmtree_robust(pynixd_busy_path)
    rmtree_robust(pynixd_free_path)

    pynixd_local = local_store_for(
        make_test_spec(store_id="local", store_path=pynixd_local_path, no_probe=True),
    )
    pynixd_busy = CpuUtilTestStore(
        make_test_spec(store_id="busy", store_path=pynixd_busy_path, no_probe=True),
    )
    # Utilization 101% ensures score < 0 even with no penalties
    pynixd_busy._cpu_util = CpuUtil(utilization=101.0, cores=2.0, throttled_pct=10.0)
    pynixd_busy.build_delays["test-pkg"] = 0.05

    pynixd_free = CpuUtilTestStore(
        make_test_spec(store_id="free", store_path=pynixd_free_path, no_probe=True),
    )
    pynixd_free._cpu_util = CpuUtil(utilization=50.0, cores=2.0, throttled_pct=0.0)
    pynixd_free.build_delays["test-pkg"] = 0.05

    async with Server(
        stores={StoreId("local"): pynixd_local, StoreId("busy"): pynixd_busy, StoreId("free"): pynixd_free},
        ssh_port=None,
        unix_path=pynixd_local_path / "socket",
    ) as server:
        scheduler = server.scheduler
        assert scheduler is not None

        drv = BasicDerivation(platform="x86_64-linux", builder="", env={"pname": "test-pkg"})
        req = BuildDerivationRequest(
            drv_path=serde_path(
                StorePath(
                    "/nix/store/00000000000000000000000000000000-test-pkg.drv",
                ),
            ),
            derivation=drv,
            build_mode=BuildMode.NORMAL,
        )
        build = QueuedBuild(
            build_id=BuildId(1),
            request=req,
            answer=Answer(),
        )

        ranked = scheduler.allocator.rank_stores(build, {})
        store_ids = [rs.store_id for rs in ranked]
        assert "busy" not in store_ids
        assert "free" in store_ids

        pynixd_busy._cpu_util = CpuUtil(utilization=98.0, cores=2.0, throttled_pct=5.0)
        ranked2 = scheduler.allocator.rank_stores(build, {})
        store_ids2 = [rs.store_id for rs in ranked2]
        assert "busy" in store_ids2
