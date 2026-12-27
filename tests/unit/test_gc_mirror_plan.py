"""The planner reads liveness from the mirror, tracing only as fallback.

A store whose layout pynixd can read never pays a Nix trace: the pass
refreshes the mirror just now -- filling it fully when it is behind, the
way Nix finds roots fresh on every call -- and plans from the snapshot.
A store without a mirror, or a refresh that fails, falls back to asking
Nix, which is the slow path that stays correct.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Iterable
from contextlib import closing
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from nix_daemon_protocol import (
    GCAction,
    QueryAllValidPathsRequest,
    QueryAllValidPathsResponse,
)
from nix_daemon_protocol.store_path import StorePath
from pynixd.gc import Collector
from pynixd.gc_activity import GCActivity
from pynixd.store.abilities import IndexedStore, PolicyGcStore
from pynixd_store import sqlite_db
from pynixd_store.db_migrations import LIVENESS_ROOT_TABLE, apply_migrations
from pynixd_store.gc import over_target
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.store_layout import StoreLayout
from tests._conftest.not_a_store import NotAStore
from tests._conftest.policy_gc import planner_over_layout
from tests._conftest.wire_answers import all_valid_over_execute, closure_over_execute
from tests.unit.temp_root_owner import live_temp_root

HASH_A = "00000000000000000000000000000000"
HASH_B = "11111111111111111111111111111111"


@dataclass
class FakeDB:
    """The two access queries, answering from a fixed stale set."""

    stale: set[str] = field(default_factory=set)
    referrers: dict[str, set[str]] = field(default_factory=dict)

    async def query_paths_not_referenced_since(self, _max_age: int) -> set[str]:
        return set(self.stale)

    async def query_referrer_closure(self, seeds: set[str]) -> set[str]:
        if not self.referrers:
            return set(seeds)
        closed = set(seeds)
        queue = list(seeds)
        while queue:
            for ref in self.referrers.get(queue.pop(), ()):
                if ref not in closed:
                    closed.add(ref)
                    queue.append(ref)
        return closed


class LabDB(LocalStoreDB):
    """The lab's `db.sqlite`, which the mirror reads, with the access queries of a `FakeDB`."""

    def __init__(self, db_path: Path, fake: FakeDB) -> None:
        super().__init__(db_path=db_path, store_path=None, read_only=False, reference_flush_interval=60)
        self.fake = fake

    async def query_paths_not_referenced_since(self, max_age_seconds: int) -> set[str]:  # type: ignore[override]  # the fake answers strings
        return await self.fake.query_paths_not_referenced_since(max_age_seconds)

    async def query_referrer_closure(self, paths: Iterable[str]) -> set[str]:
        return await self.fake.query_referrer_closure(set(paths))


@dataclass
@IndexedStore.register
@PolicyGcStore.register
class FakeLocal(NotAStore):
    """A local store over a lab database, with a layout and an open permit."""

    query_closure = closure_over_execute
    query_all_valid_paths = all_valid_over_execute
    garbage_planner = planner_over_layout

    layout: Any = None
    db: Any = None
    gc_max_age: int | None = 86400
    gc_min_life: int | None = None
    gc_allow_execute: bool = True
    calls: list[str] = field(default_factory=list)

    def forget_path_info(self, path: str) -> None:
        return None

    async def read_nix_config(self) -> dict[str, Any]:
        """Nix's defaults: the lab database has no `DerivationOutputs` for `keep-outputs` to read."""
        return {}

    async def execute(self, request: Any, **_kwargs: Any) -> Any:
        if isinstance(request, QueryAllValidPathsRequest):
            return QueryAllValidPathsResponse(
                paths={
                    StorePath(f"{self.layout.store_dir}/{HASH_A}-a"),
                    StorePath(f"{self.layout.store_dir}/{HASH_B}-b"),
                }
            )
        raise AssertionError(f"unexpected request {type(request).__name__}")

    async def call(self, request: Any, **_kwargs: Any) -> Any:
        self.calls.append(str(request.action))
        raise AssertionError("the mirror answers; Nix is never asked")


@dataclass
class FakeContext:
    local: FakeLocal
    gc_activity: GCActivity = field(default_factory=GCActivity)

    @property
    def local_store(self) -> Any:
        return self.local

    @property
    def stores(self) -> dict[str, Any]:
        return {"local": self.local}


def _lab(tmp_path: Path) -> tuple[Path, Path, str, str]:
    """A state dir, a store dir, and the two paths of the lab store.

    `a` is rooted by a gcroots link; `b` is dead: nothing names it. The
    store paths name `/nix/store` without existing there: the walk records
    absolute links whatever they point at, and `StorePath` only accepts
    the real prefix.
    """
    store = Path("/nix/store")
    state = tmp_path / "state"
    (state / "gcroots" / "auto").mkdir(parents=True)
    (state / "db").mkdir(parents=True)
    a = f"{store}/{HASH_A}-a"
    b = f"{store}/{HASH_B}-b"
    (state / "gcroots" / "auto" / "root").symlink_to(a)
    return state, store, a, b


async def _database(state: Path, a: str, b: str) -> Path:
    """Nix's two tables for two paths, plus pynixd's own, migrated."""
    db = state / "db" / "db.sqlite"
    with closing(sqlite3.connect(db)) as conn, conn:
        conn.execute("CREATE TABLE ValidPaths (id INTEGER PRIMARY KEY, path TEXT UNIQUE, deriver TEXT)")
        conn.execute("CREATE TABLE Refs (referrer INTEGER, reference INTEGER)")
        conn.execute("INSERT INTO ValidPaths VALUES (1, ?, NULL)", (a,))
        conn.execute("INSERT INTO ValidPaths VALUES (2, ?, NULL)", (b,))
    assert (await apply_migrations(db, read_only=False)).usable
    return db


def _collector(state: Path, store: Path, db: LabDB) -> tuple[Collector, FakeLocal]:
    layout = StoreLayout.relocated_store(store_dir=store, state_dir=state)
    local = FakeLocal(layout=layout, db=db)
    return Collector(FakeContext(local=local)), local  # type: ignore[arg-type]  # fakes


@pytest.mark.anyio
async def test_plan_reads_the_mirror_and_never_asks_nix(tmp_path: Path) -> None:
    """`a` is rooted, `b` is dead and stale: the plan names `b` alone.

    The fake's `call` raises on any action, so a plan that reaches Nix
    fails the test instead of answering slowly.
    """
    state, store, a, b = _lab(tmp_path)
    db = LabDB(await _database(state, a, b), FakeDB(stale={b}))
    collector, local = _collector(state, store, db)

    assert {str(path) for path in await collector.plan()} == {b}
    assert local.calls == []


@pytest.mark.anyio
async def test_pressure_plans_a_fresh_dead_path(tmp_path: Path) -> None:
    """`b` is dead but referenced within `gc_max_age`: kept on schedule, planned under pressure.

    A node that builds all day keeps its dead build inputs fresh, so the
    age rule alone frees nothing on a full disk. #1098.
    """
    state, store, a, b = _lab(tmp_path)
    db = LabDB(await _database(state, a, b), FakeDB(stale=set()))
    collector, _local = _collector(state, store, db)

    assert await collector.plan() == set()
    assert {str(path) for path in await collector.plan(pressed=True)} == {b}


def test_pressure_is_usage_over_the_target() -> None:
    """No target or no reading is no pressure."""
    assert over_target((80, 100), 0.5)
    assert not over_target((40, 100), 0.5)
    assert not over_target((80, 100), None)
    assert not over_target(None, 0.5)
    assert not over_target((0, 0), 0.5)


@pytest.mark.anyio
async def test_a_temp_root_keeps_its_deriver_under_keep_derivations(tmp_path: Path) -> None:
    """A session holds an output; with `keep-derivations` its `.drv` stays, as a whole-store collection keeps it.

    A Nix client reads that `.drv` from disk without asking the daemon
    (`readInvalidDerivation`, `queryPartialDerivationOutputMap`). The pass
    deletes named paths, which Nix 2.35 closes over references only, so the
    veto must close the living roots over the keep edges itself. Measured
    on dynhetz: an `ekn kubeapply` session held `dynatron-serve`, and a
    pass deleted the dynamic derivation's `.drv` that only its deriver
    chain reached (nixidae/nixidae#1837).
    """
    state, store, out, _dead = _lab(tmp_path)
    (state / "gcroots" / "auto" / "root").unlink()
    drv = f"{store}/{HASH_B}-b.drv"
    db_path = state / "db" / "db.sqlite"
    with closing(sqlite3.connect(db_path)) as conn, conn:
        conn.execute("CREATE TABLE ValidPaths (id INTEGER PRIMARY KEY, path TEXT UNIQUE, deriver TEXT)")
        conn.execute("CREATE TABLE Refs (referrer INTEGER, reference INTEGER)")
        conn.execute("INSERT INTO ValidPaths VALUES (1, ?, ?)", (out, drv))
        conn.execute("INSERT INTO ValidPaths VALUES (2, ?, NULL)", (drv,))
    assert (await apply_migrations(db_path, read_only=False)).usable
    (state / "temproots").mkdir()
    db = LabDB(db_path, FakeDB(stale={drv}))
    # As `LocalStoreDB.open` does: a schema never checked is not usable, and the veto then asks the daemon.
    db.schema = await db.backend.migrate()
    collector, _local = _collector(state, store, db)

    try:
        with live_temp_root(state, "99", f"{out}\x00".encode()):
            vetoed = await collector._veto_closure(collector.planner().volatile_roots())  # noqa: SLF001
    finally:
        await db.close()

    # The walk also reads `/proc`: this test's own process holds the dev shell's paths.
    assert {out, drv} <= vetoed


@pytest.mark.anyio
async def test_a_temp_root_keeps_the_derivation_its_planner_produced(tmp_path: Path) -> None:
    """A session holds an output whose `.drv` names a planner; the `.drv` the planner produced stays.

    dynhetz's chain of nixidae/nixidae#1837: `dynatron-serve` was built by
    `serve.drv`, which names the planner `dyn.drv.drv`. Only the build trace
    names the planner's output, `dyn.drv`, and its deriver is the resolved
    planner, which dynhetz never held. A Nix client that resolves `serve.drv`
    reads `dyn.drv` from disk (`outputs-query.cc:91`). At Nix's default
    settings -- `keep-outputs` off -- a pass deleted it while the session
    lived. A planner nothing names still loses its `.drv`.
    """
    state, store, _a, _b = _lab(tmp_path)
    (state / "gcroots" / "auto" / "root").unlink()
    out = f"{store}/{HASH_A}-dynatron-serve"
    serve = f"{store}/{HASH_B}-dynatron-serve.drv"
    planner = f"{store}/22222222222222222222222222222222-dynatron.drv.drv"
    produced = f"{store}/33333333333333333333333333333333-dynatron.drv"
    resolved = f"{store}/44444444444444444444444444444444-dynatron.drv.drv"
    idle = f"{store}/55555555555555555555555555555555-idle.drv.drv"
    idle_produced = f"{store}/66666666666666666666666666666666-idle.drv"
    db_path = state / "db" / "db.sqlite"
    with closing(sqlite3.connect(db_path)) as conn, conn:
        conn.execute("CREATE TABLE ValidPaths (id INTEGER PRIMARY KEY, path TEXT UNIQUE, deriver TEXT)")
        conn.execute("CREATE TABLE Refs (referrer INTEGER, reference INTEGER)")
        # Nix's own `BuildTraceV3` (`ca-specific-schema.sql`).
        conn.execute(
            "CREATE TABLE BuildTraceV3 (id INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL, drvPath TEXT NOT NULL,"
            " outputName TEXT NOT NULL, outputPath TEXT NOT NULL, signatures TEXT)"
        )
        rows = [(out, serve), (serve, None), (planner, None), (produced, resolved), (idle, None), (idle_produced, idle)]
        conn.executemany("INSERT INTO ValidPaths (path, deriver) VALUES (?, ?)", rows)
        conn.execute("INSERT INTO Refs VALUES (2, 3)")
        for drv, built in ((planner, produced), (idle, idle_produced)):
            conn.execute(
                "INSERT INTO BuildTraceV3 (drvPath, outputName, outputPath) VALUES (?, 'out', ?)",
                (drv.removeprefix(f"{store}/"), built),
            )
    assert (await apply_migrations(db_path, read_only=False)).usable
    (state / "temproots").mkdir()
    db = LabDB(db_path, FakeDB(stale={produced, idle, idle_produced}))
    db.schema = await db.backend.migrate()
    collector, _local = _collector(state, store, db)

    try:
        with live_temp_root(state, "99", f"{out}\x00".encode()):
            vetoed = await collector._veto_closure(collector.planner().volatile_roots())  # noqa: SLF001
    finally:
        await db.close()

    assert {out, serve, planner, produced} <= vetoed
    assert not {idle, idle_produced} & vetoed


@pytest.mark.anyio
async def test_a_stale_roots_table_is_repaired_before_planning(tmp_path: Path) -> None:
    """A table from before the link existed still plans from the link.

    The refresh rediffs the walked links against the table on every pass,
    so a mirror left behind fills fully before anything plans from it --
    the completeness Nix gets by finding roots fresh on every call.
    """
    state, store, a, b = _lab(tmp_path)
    db_path = await _database(state, a, b)
    with closing(sqlite3.connect(db_path)) as conn, conn:
        conn.execute(
            f"INSERT INTO {LIVENESS_ROOT_TABLE} (link, target, kind) VALUES (?, ?, ?)", ("gone", "nowhere", "gcroot")
        )
    collector, _local = _collector(state, store, LabDB(db_path, FakeDB(stale={b})))

    assert {str(path) for path in await collector.plan()} == {b}

    with closing(sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)) as conn:
        rows = conn.execute(f"SELECT link, target FROM {LIVENESS_ROOT_TABLE}").fetchall()
    assert rows == [(str(state / "gcroots" / "auto" / "root"), a)]


@pytest.mark.anyio
@pytest.mark.parametrize("recorded", [False, True], ids=["roots-not-recorded", "roots-recorded"])
async def test_a_locked_database_does_not_stop_the_plan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, recorded: bool
) -> None:
    """Another writer holds the lock for the whole plan: the pass plans from what it walked, and never asks Nix.

    Measured on dynhetz: the lock was held for more than 5 s, and the pass went to a daemon that the store does not
    have. Without *recorded*, only the walk knows that `a` has a root.
    """
    monkeypatch.setattr(sqlite_db, "_THREAD_BUSY_MS", 10)
    state, store, a, b = _lab(tmp_path)
    db_path = await _database(state, a, b)
    collector, local = _collector(state, store, LabDB(db_path, FakeDB(stale={a, b})))
    if recorded:
        await collector.plan()

    with closing(sqlite3.connect(db_path, isolation_level=None)) as writer:
        writer.execute("BEGIN IMMEDIATE")
        planned = await collector.plan()

    assert {str(path) for path in planned} == {b}
    assert local.calls == []


@pytest.mark.anyio
async def test_no_layout_falls_back_to_the_nix_trace(tmp_path: Path) -> None:
    """A store pynixd cannot lay out plans the old way: by asking Nix."""
    a = f"/nix/store/{HASH_A}-a"
    b = f"/nix/store/{HASH_B}-b"

    @dataclass
    class _Live:
        paths_deleted: set[Any]

    @dataclass
    class TracingLocal(FakeLocal):
        async def execute(self, request: Any, **_kwargs: Any) -> Any:
            if isinstance(request, QueryAllValidPathsRequest):
                return QueryAllValidPathsResponse(paths={StorePath(a), StorePath(b)})
            raise AssertionError(f"unexpected request {type(request).__name__}")

        async def call(self, request: Any, **_kwargs: Any) -> Any:
            self.calls.append(str(request.action))
            if request.action == GCAction.RETURN_LIVE:
                return _Live({StorePath(a)})
            raise AssertionError(f"unexpected call {request.action}")

    _state, _store, _a, _b = _lab(tmp_path)
    local = TracingLocal(layout=None, db=FakeDB(stale={b}))
    collector = Collector(FakeContext(local=local))  # type: ignore[arg-type]  # fakes

    assert {str(path) for path in await collector.plan()} == {b}
    assert str(GCAction.RETURN_LIVE) in local.calls


@pytest.mark.anyio
async def test_a_broken_mirror_falls_back_to_the_nix_trace(tmp_path: Path) -> None:
    """A database file that is not a database plans the old way, too."""
    state, store, _a, b = _lab(tmp_path)
    (state / "db" / "db.sqlite").write_bytes(b"not a database")  # noqa: ASYNC240 -- the fault under test

    @dataclass
    class _Live:
        paths_deleted: set[Any]

    @dataclass
    class TracingLocal(FakeLocal):
        async def call(self, request: Any, **_kwargs: Any) -> Any:
            self.calls.append(str(request.action))
            if request.action == GCAction.RETURN_LIVE:
                return _Live({StorePath(f"{store}/{HASH_A}-a")})
            raise AssertionError(f"unexpected call {request.action}")

    local = TracingLocal(
        layout=StoreLayout.relocated_store(store_dir=store, state_dir=state),
        db=FakeDB(stale={b}),
    )
    collector = Collector(FakeContext(local=local))  # type: ignore[arg-type]  # fakes

    assert {str(path) for path in await collector.plan()} == {b}
    assert str(GCAction.RETURN_LIVE) in local.calls


@pytest.mark.anyio
async def test_close_batch_completes_the_slice(tmp_path: Path) -> None:
    """A sliced batch pulls its planned referrers back in.

    The weight order puts the 8 GB image first and its small spec below the
    slice; gc.cc refuses the image without the spec in the same request, so
    the slice rejoins it. Issue #69.
    """
    image = f"/nix/store/{HASH_A}-image"
    spec = f"/nix/store/{HASH_B}-spec"
    state, store, _a, _b = _lab(tmp_path)
    local = FakeLocal(
        layout=StoreLayout.relocated_store(store_dir=store, state_dir=state),
        db=FakeDB(referrers={image: {spec}}),
    )
    collector = Collector(FakeContext(local=local))  # type: ignore[arg-type]  # fakes

    assert await collector.planner().close_batch([image], {image, spec}) == [image, spec]


@pytest.mark.anyio
async def test_close_batch_drops_a_live_anchored_seed(tmp_path: Path) -> None:
    """A seed whose referrer escaped the plan drops instead of poisoning."""
    image = f"/nix/store/{HASH_A}-image"
    spec = f"/nix/store/{HASH_B}-spec"
    state, store, _a, _b = _lab(tmp_path)
    local = FakeLocal(
        layout=StoreLayout.relocated_store(store_dir=store, state_dir=state),
        db=FakeDB(referrers={image: {spec}}),
    )
    collector = Collector(FakeContext(local=local))  # type: ignore[arg-type]  # fakes

    assert await collector.planner().close_batch([image], {image}) == []
