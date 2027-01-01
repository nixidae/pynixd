"""The engine collects garbage as Nix 2.35 does (`LocalStore::collectGarbage`, `gc.cc:356`).

Each test builds a store with Nix's own schema and its own dead paths: a
chroot store keeps the `/nix/store` prefix, so every path a host process maps
is a runtime root, and a copied package would never be dead.
"""

from __future__ import annotations

import dataclasses
import fcntl
import os
import sqlite3
import time
from contextlib import AsyncExitStack, asynccontextmanager, closing
from functools import partial
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import anyio
import anyio.from_thread
import anyio.lowlevel
import anyio.to_thread
import pytest

from nix_daemon_protocol.protocol import GCAction, Verbosity
from pynixd.store.engine_store import EngineStore
from pynixd_store import collect, collector, verify
from pynixd_store.asked import AskedPaths
from pynixd_store.collect import (
    SYNC_AFTER_LOCK,
    SYNC_AFTER_ROOTS,
    GCOptions,
    GCSettings,
    LinksCleanup,
    Spare,
    path_fmt,
    try_gc_lock_exclusive,
)
from pynixd_store.db_migrations import LINK_TABLE, SchemaState
from pynixd_store.engine import StoreEngine
from pynixd_store.errors import PynixdError
from pynixd_store.gc import GarbagePlanner
from pynixd_store.hintfmt import magenta
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.optimise import OptimiseStats, link_name, optimise_path
from pynixd_store.store_layout import StoreLayout
from pynixd_store.temp_roots import GC_SOCKET_PATH, RootWriter, TempRoots
from pynixd_store.utils import nix32_encode

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable
    from pathlib import Path

    RootsOf = Callable[[Path], Awaitable[TempRoots]]

_SCHEMA = """
create table ValidPaths (
    id integer primary key autoincrement not null,
    path text unique not null, hash text not null, registrationTime integer not null,
    deriver text, narSize integer, ultimate integer, sigs text, ca text);
create table Refs (
    referrer integer not null, reference integer not null, primary key (referrer, reference),
    foreign key (referrer) references ValidPaths(id) on delete cascade,
    foreign key (reference) references ValidPaths(id) on delete restrict);
create trigger DeleteSelfRefs before delete on ValidPaths
  begin delete from Refs where referrer = old.id and reference = old.id; end;
create table DerivationOutputs (
    drv integer not null, id text not null, path text not null, primary key (drv, id),
    foreign key (drv) references ValidPaths(id) on delete cascade);
"""

A = "/nix/store/00000000000000000000000000000001-a"
B = "/nix/store/00000000000000000000000000000002-b"
C = "/nix/store/00000000000000000000000000000003-c"
DRV = "/nix/store/00000000000000000000000000000004-c.drv"


class _Lines:
    def __init__(self) -> None:
        self.lines: list[tuple[Verbosity, str]] = []

    async def report(self, level: Verbosity, text: str) -> None:
        self.lines.append((level, text))

    def at(self, level: Verbosity) -> list[str]:
        return [text for got, text in self.lines if got == level]


async def _no_config() -> dict[str, Any]:
    raise AssertionError("collectGarbage gets its settings from the caller")


class _Store:
    def __init__(self, root: Path) -> None:
        self.layout = StoreLayout.chroot(root)
        self.layout.real_store_dir.mkdir(parents=True)
        self.layout.links_dir.mkdir()
        self.layout.db_path.parent.mkdir(parents=True)
        # `LocalStore` makes both at open (`local-store.cc:146`); a walk that cannot read one says so.
        (self.layout.state_dir / "gcroots").mkdir()
        (self.layout.state_dir / "profiles").mkdir()
        with closing(sqlite3.connect(self.layout.db_path)) as conn, conn:
            conn.executescript(_SCHEMA)
        self.ids: dict[str, int] = {}

    def real(self, path: str) -> Path:
        return self.layout.real_store_dir / path.rsplit("/", 1)[-1]

    def add(self, path: str, *, refs: tuple[str, ...] = (), deriver: str | None = None, size: int = 100) -> None:
        directory = self.real(path)
        directory.mkdir()
        (directory / "data").write_bytes(b"x" * size)
        (directory / "data").chmod(0o444)
        directory.chmod(0o555)
        with closing(sqlite3.connect(self.layout.db_path)) as conn, conn:
            cursor = conn.execute(
                "insert into ValidPaths (path, hash, registrationTime, deriver, narSize) values (?, ?, 1, ?, ?)",
                (path, f"sha256:{'0' * 64}", deriver, size),
            )
            self.ids[path] = int(cursor.lastrowid or 0)
            for ref in refs:
                conn.execute("insert into Refs (referrer, reference) values (?, ?)", (self.ids[path], self.ids[ref]))

    def output(self, drv: str, name: str, path: str) -> None:
        with closing(sqlite3.connect(self.layout.db_path)) as conn, conn:
            conn.execute("insert into DerivationOutputs (drv, id, path) values (?, ?, ?)", (self.ids[drv], name, path))

    def root(self, path: str, name: str = "root") -> None:
        (self.layout.state_dir / "gcroots" / name).symlink_to(path)

    def valid(self, path: str) -> bool:
        with closing(sqlite3.connect(self.layout.db_path)) as conn:
            return conn.execute("select 1 from ValidPaths where path = ?", (path,)).fetchone() is not None

    def gone(self, path: str) -> bool:
        return not self.valid(path) and not self.real(path).exists()


@asynccontextmanager
async def _engine(store: _Store) -> AsyncIterator[StoreEngine]:
    engine = StoreEngine(store.layout, writes=True, read_config=_no_config, on_change=lambda _: None, name="test")
    async with await LocalStoreDB.open(store.layout) as engine.db, engine.roots:
        yield engine


async def _collect(
    store: _Store, options: GCOptions, lines: _Lines, settings: GCSettings | None = None
) -> tuple[set[str], int]:
    async with _engine(store) as engine:
        results = await engine.collect_garbage(options, settings=settings or GCSettings(), report=lines.report)
    return results.paths, results.bytes_freed


@pytest.fixture
async def roots_of() -> AsyncIterator[RootsOf]:
    """A session's temporary roots on a store's state directory, its writer running until the test ends."""
    async with AsyncExitStack() as stack:

        async def session(state: Path) -> TempRoots:
            return (await stack.enter_async_context(RootWriter(state))).session()

        yield session


async def test_the_whole_store_loses_what_no_root_keeps(tmp_path: Path) -> None:
    store = _Store(tmp_path)
    store.add(B)
    store.add(A, refs=(B,))
    store.add(C)
    store.root(C)
    (store.layout.real_store_dir / "garbage").write_bytes(b"junk")

    lines = _Lines()
    paths, freed = await _collect(store, GCOptions(GCAction.DELETE_DEAD), lines)

    assert paths == {A, B, "/nix/store/garbage"}
    assert freed == 204
    assert store.gone(A)
    assert store.gone(B)
    assert store.valid(C)
    assert store.real(C).exists()
    info = lines.at(Verbosity.INFO)
    assert info[:2] == ["finding garbage collector roots...", "deleting garbage..."]
    assert info[-2] == "deleting unused links..."
    # The value is the links directory's own blocks, which differ between file systems.
    assert info[-1].startswith("note: hard linking is currently saving ")
    # A referrer goes before the path it references.
    assert info.index(f"deleting '{A}'") < info.index(f"deleting '{B}'")


async def test_a_collection_forgets_the_trace_of_a_produced_drv_it_deleted(tmp_path: Path) -> None:
    """The trace row naming a deleted `.drv` goes with it; a live `.drv`'s row and a gone output's row stay (#1837).

    Nix's resolution trusts the row and reads the `.drv` without substituting it ("store path ... does not exist").
    """
    store = _Store(tmp_path)
    store.add(DRV)
    store.add(C)
    store.root(C)
    live_drv = "/nix/store/00000000000000000000000000000005-live.drv"
    store.add(live_drv)
    store.root(live_drv, "live")
    gone_output = "/nix/store/00000000000000000000000000000006-gone"
    with closing(sqlite3.connect(store.layout.db_path)) as conn, conn:
        conn.executescript(
            "create table BuildTraceV3 (id integer primary key autoincrement not null, drvPath text not null,"
            " outputName text not null, outputPath text not null, signatures text);"
        )
        conn.executemany(
            "insert into BuildTraceV3 (drvPath, outputName, outputPath, signatures) values (?, 'out', ?, '')",
            [("a.drv.drv", DRV), ("b.drv.drv", live_drv), ("c.drv", gone_output)],
        )

    paths, _ = await _collect(store, GCOptions(GCAction.DELETE_DEAD), _Lines())

    assert DRV in paths
    with closing(sqlite3.connect(store.layout.db_path)) as conn:
        left = dict(conn.execute("select drvPath, outputPath from BuildTraceV3").fetchall())
    assert left == {"b.drv.drv": live_drv, "c.drv": gone_output}


async def test_dying_links_free_only_what_the_deletes_leave_unshared(tmp_path: Path) -> None:
    """`LinksCleanup.DYING` frees the entries of the deleted files, and lists no other entry."""
    store = _Store(tmp_path)
    store.add(A)
    store.add(B, size=200)
    store.add(C)
    store.root(C)
    stats = OptimiseStats()
    for path in (A, B, C):
        optimise_path(
            store.real(path),
            set(),
            real_store_dir=store.layout.real_store_dir,
            links_dir=store.layout.links_dir,
            stats=stats,
        )
    shared = store.layout.links_dir / link_name(store.real(C) / "data")
    dying = store.layout.links_dir / link_name(store.real(B) / "data")
    unused = store.layout.links_dir / "unused"
    unused.write_bytes(b"an entry no collection of these paths frees")

    lines = _Lines()
    paths, _ = await _collect(
        store, GCOptions(GCAction.DELETE_SPECIFIC, paths=frozenset({A, B}), links=LinksCleanup.DYING), lines
    )

    assert paths == {A, B}
    assert not dying.exists()
    assert shared.stat().st_nlink == 2
    assert unused.exists()
    # No placement recorded these entries, so the listing indexes them.
    assert lines.at(Verbosity.TALKATIVE) == [f'deleting unused link "{dying}"', "indexing 3 links..."]
    assert "deleting unused links..." not in lines.at(Verbosity.INFO)


async def test_a_cancel_in_the_sweep_ends_it_and_frees_the_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A client that leaves during the sweep: the roots server is gone, so a held lock stops every new build (#2272)."""
    store = _Store(tmp_path)
    store.add(A)
    entries = 1024
    for number in range(entries):
        (store.layout.links_dir / f"{number}").write_bytes(b"")
    read: list[str] = []
    began = anyio.Event()
    lstat, on_loop = os.lstat, anyio.lowlevel.current_token()

    def slow_lstat(path: Any, **kwargs: Any) -> os.stat_result:
        if os.path.dirname(path) == str(store.layout.links_dir):
            if not read:
                anyio.from_thread.run_sync(began.set, token=on_loop)
            read.append(str(path))
            time.sleep(0.001)
        return lstat(path, **kwargs)

    monkeypatch.setattr(os, "lstat", slow_lstat)
    async with anyio.create_task_group() as tg:
        tg.start_soon(_collect, store, GCOptions(GCAction.DELETE_SPECIFIC, paths=frozenset({A})), _Lines(), None)
        await began.wait()
        tg.cancel_scope.cancel()

    assert len(read) < entries
    lock = verify.open_gc_lock(store.layout.state_dir)
    try:
        assert try_gc_lock_exclusive(lock)
    finally:
        os.close(lock)


def _optimised(store: _Store, *paths: str) -> OptimiseStats:
    stats = OptimiseStats()
    for path in paths:
        optimise_path(
            store.real(path),
            set(),
            real_store_dir=store.layout.real_store_dir,
            links_dir=store.layout.links_dir,
            stats=stats,
        )
    return stats


def _index(store: _Store) -> dict[int, str]:
    with closing(sqlite3.connect(store.layout.db_path)) as conn:
        rows = conn.execute(f"select inode, digest from {LINK_TABLE}").fetchall()
    return {inode: nix32_encode(digest) for inode, digest in rows}


async def _record(store: _Store, links: list[tuple[int, str]]) -> None:
    async with _engine(store) as engine:
        await engine.db.links.record(links)


def _no_listing(links_dir: Path, inodes: object) -> collect.ListedLinks:
    raise AssertionError(f"listed {links_dir} for {inodes}")


async def test_an_indexed_entry_goes_with_no_listing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The entries an optimise recorded: the collection frees the dying one by its row, and drops the row."""
    store = _Store(tmp_path)
    store.add(A)
    store.add(C, size=200)
    store.root(C)
    await _record(store, _optimised(store, A, C).created)
    dying = store.layout.links_dir / link_name(store.real(A) / "data")
    kept = store.layout.links_dir / link_name(store.real(C) / "data")
    monkeypatch.setattr(collect, "unlink_unshared_links", _no_listing)

    lines = _Lines()
    await _collect(store, GCOptions(GCAction.DELETE_SPECIFIC, paths=frozenset({A}), links=LinksCleanup.DYING), lines)

    assert not dying.exists()
    assert lines.at(Verbosity.TALKATIVE) == [f'deleting unused link "{dying}"']
    assert _index(store) == {kept.stat().st_ino: kept.name}


async def test_the_loop_runs_while_a_collection_reports_its_links(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """nixidae/nixidae#2151: with no client a report never waits, and hundreds of thousands of them stalled the loop."""
    store = _Store(tmp_path)
    names = [chr(ord("a") + index) for index in range(6)]
    for index, name in enumerate(names):
        store.add(f"/nix/store/0000000000000000000000000000001{index}-{name}", size=100 + index)
    paths = [*store.ids]
    _optimised(store, *paths)
    monkeypatch.setattr(collector, "_LINES_PER_TURN", 1)
    turns = 0
    seen: list[int] = []

    async def count() -> None:
        nonlocal turns
        while True:
            await anyio.lowlevel.checkpoint()
            turns += 1

    async def report(level: Verbosity, text: str) -> None:
        if text.startswith("deleting unused link "):
            seen.append(turns)

    async with anyio.create_task_group() as tg:
        tg.start_soon(count)
        options = GCOptions(GCAction.DELETE_SPECIFIC, paths=frozenset(paths), links=LinksCleanup.DYING)
        async with _engine(store) as engine:
            await engine.collect_garbage(options, settings=GCSettings(False, False), report=report)
        tg.cancel_scope.cancel()
    assert len(seen) == len(paths)
    assert len(set(seen)) == len(paths), "no other task ran between two reports"


async def test_a_stale_row_goes_and_the_listing_frees_the_entry(tmp_path: Path) -> None:
    """A row naming an entry another inode holds now: the row goes, and the listing finds the dying entry."""
    store = _Store(tmp_path)
    store.add(A)
    ((inode, name),) = _optimised(store, A).created
    other = store.layout.links_dir / nix32_encode(bytes(range(32)))
    other.write_bytes(b"an entry Nix made under the old name's inode")
    await _record(store, [(inode, other.name)])

    await _collect(store, GCOptions(GCAction.DELETE_SPECIFIC, paths=frozenset({A}), links=LinksCleanup.DYING), _Lines())

    assert not (store.layout.links_dir / name).exists()
    assert other.exists()
    assert inode not in _index(store)


async def test_a_listing_indexes_every_entry_when_rows_are_missing(tmp_path: Path) -> None:
    """Entries Nix's optimiser made have no rows: the first listing writes one for each, so the next needs none."""
    store = _Store(tmp_path)
    store.add(A)
    store.add(B, size=200)
    store.add(C, size=300)
    store.root(C)
    _optimised(store, A, B, C)

    await _collect(store, GCOptions(GCAction.DELETE_SPECIFIC, paths=frozenset({A}), links=LinksCleanup.DYING), _Lines())

    left = {entry.stat().st_ino: entry.name for entry in store.layout.links_dir.iterdir()}
    assert len(left) == 2
    assert _index(store) == left


async def test_dying_links_need_no_index(tmp_path: Path) -> None:
    """A database without pynixd's tables: the listing frees the entry, and nothing is indexed."""
    store = _Store(tmp_path)
    store.add(A)
    ((_, name),) = _optimised(store, A).created
    async with _engine(store) as engine:
        engine.db.schema = SchemaState(version=0, usable=False, reason="the test")
        await engine.collect_garbage(
            GCOptions(GCAction.DELETE_SPECIFIC, paths=frozenset({A}), links=LinksCleanup.DYING),
            settings=GCSettings(),
            report=_Lines().report,
        )

    assert not (store.layout.links_dir / name).exists()
    assert _index(store) == {}


@pytest.mark.parametrize("stop", ["limit", "failure"])
async def test_a_collection_that_stops_early_frees_the_links_of_what_it_deleted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stop: str
) -> None:
    """`max-freed` reached, or a failed delete: the entries of the paths that went before go too."""
    store = _Store(tmp_path)
    store.add(A, size=100)
    store.add(B, size=200)
    stats = OptimiseStats()
    entries = {}
    for path in (A, B):
        entries[path] = store.layout.links_dir / link_name(store.real(path) / "data")
        optimise_path(
            store.real(path),
            set(),
            real_store_dir=store.layout.real_store_dir,
            links_dir=store.layout.links_dir,
            stats=stats,
        )
    real_delete = collect.delete_path
    calls = 0

    def delete_once(path: Path, shared: dict[int, int] | None = None) -> int:
        # The collection also deletes `db/reserved` through this function.
        nonlocal calls
        calls += path.parent == store.layout.real_store_dir
        if calls > 1:
            raise collect.DeleteError("refused by the test")
        return real_delete(path, shared)

    options = GCOptions(GCAction.DELETE_SPECIFIC, paths=frozenset({A, B}), links=LinksCleanup.DYING)
    if stop == "limit":
        options = dataclasses.replace(options, max_freed=1)
        paths, _ = await _collect(store, options, _Lines())
    else:
        monkeypatch.setattr(collect, "delete_path", delete_once)
        with pytest.raises(collect.DeleteError):
            await _collect(store, options, _Lines())
        paths = {path for path in (A, B) if not store.real(path).exists()}

    assert len(paths) == 1
    (gone,) = paths
    (kept,) = {A, B} - paths
    assert not entries[gone].exists()
    assert entries[kept].exists()


@pytest.mark.parametrize("rooted", [False, True])
async def test_a_named_path_with_an_unnamed_referrer_is_alive(tmp_path: Path, *, rooted: bool) -> None:
    """Determinate v3.24.0 `gc.cc:748`, `gc.sh:24`: the referrer is the reason, before any root of it; nothing goes."""
    store = _Store(tmp_path)
    store.add(B)
    store.add(A, refs=(B,))
    if rooted:
        store.root(A)

    with pytest.raises(PynixdError) as error:
        await _collect(store, GCOptions(GCAction.DELETE_SPECIFIC, frozenset({B})), _Lines())

    assert str(error.value) == f"Cannot delete path '{magenta(B)}' because it's referenced by path '{magenta(A)}'."
    assert store.valid(A)
    assert store.valid(B)


@pytest.mark.parametrize("censor", [False, True])
async def test_a_rooted_named_path_names_its_root(tmp_path: Path, *, censor: bool) -> None:
    """Determinate v3.24.0 `gc.cc:762`, `gc.sh:27`: the link under `gcroots`, censored for nobody."""
    store = _Store(tmp_path)
    store.add(A)
    store.root(A)
    link = store.layout.state_dir / "gcroots" / "root"

    with pytest.raises(PynixdError) as error:
        await _collect(store, GCOptions(GCAction.DELETE_SPECIFIC, frozenset({A}), censor=censor), _Lines())

    assert str(error.value) == (
        f"Cannot delete path '{magenta(A)}' because it's referenced by the GC root '{magenta(str(link))}'."
    )


@pytest.mark.parametrize("censor", [False, True])
async def test_a_temporary_root_names_its_process_unless_censored(
    tmp_path: Path, roots_of: RootsOf, *, censor: bool
) -> None:
    """Determinate v3.24.0 `gc.cc:777` and `:290`: `{censored}` for an untrusted client (`daemon.cc:807`)."""
    store = _Store(tmp_path)
    store.add(A)
    roots = await roots_of(store.layout.state_dir)
    assert await roots.add(A)
    try:
        with pytest.raises(PynixdError) as error:
            await _collect(store, GCOptions(GCAction.DELETE_SPECIFIC, frozenset({A}), censor=censor), _Lines())
    finally:
        await roots.close()

    message = str(error.value)
    assert message.startswith(f"Cannot delete path '{magenta(A)}' because it's in use by '")
    if censor:
        assert message.endswith(f"in use by '{magenta('{censored}')}'.")
    else:
        assert "{temp:" in message
        assert "{censored}" not in message
    assert store.valid(A)


async def test_named_paths_go_with_their_named_referrers(tmp_path: Path) -> None:
    store = _Store(tmp_path)
    store.add(B)
    store.add(A, refs=(B,))
    store.add(C)

    lines = _Lines()
    paths, _ = await _collect(store, GCOptions(GCAction.DELETE_SPECIFIC, frozenset({A, B})), lines)

    assert paths == {A, B}
    assert store.valid(C)
    assert lines.at(Verbosity.INFO)[1] == "deleting specified paths..."


async def test_the_referrers_go_when_the_request_says_so(tmp_path: Path) -> None:
    store = _Store(tmp_path)
    store.add(B)
    store.add(A, refs=(B,))

    paths, _ = await _collect(store, GCOptions(GCAction.DELETE_DEAD, frozenset({B}), delete_referrers=True), _Lines())

    assert paths == {A, B}


async def test_the_whole_store_cannot_be_deleted_by_name(tmp_path: Path) -> None:
    store = _Store(tmp_path)
    with pytest.raises(PynixdError, match="Cannot delete the entire store"):
        await _collect(store, GCOptions(GCAction.DELETE_SPECIFIC), _Lines())


async def test_live_and_dead_are_answered_and_nothing_goes(tmp_path: Path) -> None:
    store = _Store(tmp_path)
    store.add(B)
    store.add(A, refs=(B,))
    store.add(C)
    store.root(A)
    stray = store.layout.real_store_dir / "not-a-store-path"
    stray.touch()

    live, _ = await _collect(store, GCOptions(GCAction.RETURN_LIVE), _Lines())
    dead, _ = await _collect(store, GCOptions(GCAction.RETURN_DEAD), _Lines())

    assert stray.exists(), "`gc.sh:29` of Nix 2.36: a question deletes nothing, and no name that is no store path"
    assert {A, B} <= live
    assert C not in live
    assert dead == {C}
    assert store.valid(C)
    assert store.real(C).exists()


def _mixed(root: Path) -> _Store:
    """Derivers, outputs, a valid row with no directory on either side of a dead entry, an invalid entry."""
    store = _Store(root)
    lib, out, out_drv = (f"/nix/store/{index:032d}-{name}" for index, name in ((5, "lib"), (6, "out"), (7, "o.drv")))
    gone_dead, gone_live, invalid = (
        f"/nix/store/{index:032d}-{name}" for index, name in ((8, "gd"), (9, "gl"), (10, "i"))
    )
    store.add(B)
    store.add(A, refs=(B,))
    store.add(C)
    store.add(lib)
    store.add(out_drv, refs=(lib,))
    store.add(out, refs=(lib,), deriver=out_drv)
    store.output(out_drv, "out", out)
    store.add(DRV, refs=(C,))
    store.add(gone_dead, refs=(C,))
    store.add(gone_live)
    for path in (gone_dead, gone_live):
        store.real(path).chmod(0o755)
        (store.real(path) / "data").unlink()
        store.real(path).rmdir()
    store.real(invalid).mkdir()
    store.root(A)
    store.root(out_drv, "drv")
    return store


@pytest.mark.parametrize("keep_outputs", [False, True])
async def test_the_dead_answer_is_what_a_delete_takes(tmp_path: Path, *, keep_outputs: bool) -> None:
    """`RETURN_DEAD` answers from closure queries, `DELETE_DEAD` walks: the same paths (nixidae/nixidae#1655)."""
    settings = GCSettings(keep_outputs=keep_outputs)
    asked = _mixed(tmp_path / "asked")
    dead, _ = await _collect(asked, GCOptions(GCAction.RETURN_DEAD), _Lines(), settings)
    live, _ = await _collect(asked, GCOptions(GCAction.RETURN_LIVE), _Lines(), settings)
    deleted, _ = await _collect(_mixed(tmp_path / "deleted"), GCOptions(GCAction.DELETE_DEAD), _Lines(), settings)

    assert dead == deleted
    assert not dead & live
    assert f"/nix/store/{8:032d}-gd" in dead, "a referrer of a dead entry goes with it"
    assert f"/nix/store/{9:032d}-gl" not in dead, "no entry reaches it"
    assert (f"/nix/store/{6:032d}-out" in live) == keep_outputs
    assert asked.valid(C)


async def test_max_freed_stops_the_collection(tmp_path: Path) -> None:
    store = _Store(tmp_path)
    store.add(A)
    store.add(B)

    lines = _Lines()
    paths, _ = await _collect(store, GCOptions(GCAction.DELETE_DEAD, max_freed=1), lines)

    assert len(paths) == 1
    assert "deleted more than 1 bytes; stopping" in lines.at(Verbosity.INFO)
    # The links sweep still runs after the stop.
    assert lines.at(Verbosity.INFO)[-2] == "deleting unused links..."


async def test_a_temporary_root_file_keeps_its_path(tmp_path: Path, roots_of: RootsOf) -> None:
    store = _Store(tmp_path)
    store.add(A)
    roots = await roots_of(store.layout.state_dir)
    assert await roots.add(A)
    try:
        paths, _ = await _collect(store, GCOptions(GCAction.DELETE_DEAD), _Lines())
    finally:
        await roots.close()

    assert paths == set()
    assert store.valid(A)


async def test_ignore_liveness_deletes_a_path_a_root_keeps(tmp_path: Path) -> None:
    """`gc.cc:521`: `findRootsNoTemp` does not run, so no `gcroots` link or runtime root keeps a path."""
    store = _Store(tmp_path)
    store.add(A)
    store.root(A)
    with pytest.raises(PynixdError, match="referenced by the GC root"):
        await _collect(store, GCOptions(GCAction.DELETE_SPECIFIC, frozenset({A})), _Lines())

    paths, _ = await _collect(
        store, GCOptions(GCAction.DELETE_SPECIFIC, frozenset({A}), ignore_liveness=True), _Lines()
    )

    assert paths == {A}
    assert store.gone(A)


@pytest.mark.parametrize("in_test", [False, True])
async def test_only_a_nix_test_walks_past_a_temporary_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, roots_of: RootsOf, *, in_test: bool
) -> None:
    """Determinate v3.24.0 `gc.cc:770`: the walk skips the check; the deletion loop still keeps the path (`:757`).

    Outside a test the walk stops at the root set, which holds each temporary root as upstream's does (`gc.cc:531`).
    """
    if in_test:
        monkeypatch.setenv("_NIX_IN_TEST", str(tmp_path))
    else:
        monkeypatch.delenv("_NIX_IN_TEST", raising=False)
    store = _Store(tmp_path)
    store.add(A)
    roots = await roots_of(store.layout.state_dir)
    assert await roots.add(A)
    lines = _Lines()
    try:
        paths, _ = await _collect(store, GCOptions(GCAction.DELETE_DEAD, ignore_liveness=True), lines)
    finally:
        await roots.close()

    assert paths == set()
    assert store.valid(A)
    walked = f"not deleting '{A}' because it became a temporary root after initial scan"
    stopped = f"cannot delete '{A}' because it's a root"
    assert (walked if in_test else stopped) in lines.at(Verbosity.DEBUG)
    assert (stopped if in_test else walked) not in lines.at(Verbosity.DEBUG)


async def test_a_root_given_to_the_socket_during_the_collection_is_kept(tmp_path: Path, roots_of: RootsOf) -> None:
    """`gc.cc:463`: a client that roots a path while the lock is held reaches the collector over the socket."""
    store = _Store(tmp_path)
    store.add(A)
    store.add(B)
    roots = await roots_of(store.layout.state_dir)
    lines = _Lines()

    async def report(level: Verbosity, text: str) -> None:
        await lines.report(level, text)
        if text == "deleting garbage...":
            # The lock is held, so the root cannot go to the file the collector read.
            with anyio.fail_after(5):
                assert await roots.add(A)

    try:
        async with _engine(store) as engine:
            results = await engine.collect_garbage(
                GCOptions(GCAction.DELETE_DEAD), settings=GCSettings(), report=report
            )
    finally:
        await roots.close()

    assert results.paths == {B}
    assert store.valid(A)
    assert (Verbosity.DEBUG, f"got new GC root '{A}'") in lines.lines


async def test_the_collector_waits_at_nix_s_two_synchronisation_points(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, roots_of: RootsOf
) -> None:
    """`gc-non-blocking.sh:27`: a build roots a path while the collector waits after reading the roots.

    The first FIFO is read with the lock held and no roots socket yet (`gc.cc:399`), the second after
    the roots are found and before any deletion (`gc.cc:537`).
    """
    store = _Store(tmp_path)
    store.add(A)
    store.add(B)
    after_lock, after_roots = tmp_path / "sync-1", tmp_path / "sync-2"
    os.mkfifo(after_lock)
    os.mkfifo(after_roots)
    monkeypatch.setenv(SYNC_AFTER_LOCK, str(after_lock))
    monkeypatch.setenv(SYNC_AFTER_ROOTS, str(after_roots))
    socket = store.layout.state_dir / GC_SOCKET_PATH
    roots = await roots_of(store.layout.state_dir)
    lines = _Lines()
    collected: list[set[str]] = []

    async def collect(engine: StoreEngine) -> None:
        results = await engine.collect_garbage(
            GCOptions(GCAction.DELETE_DEAD), settings=GCSettings(), report=lines.report
        )
        collected.append(results.paths)

    async def reader_came(fifo: Path) -> int:
        # Returns once the collector opened *fifo* to read. A collector that never does leaves the thread
        # blocked, so a timeout abandons it and the `finally` below opens a reader to free it.
        return await anyio.to_thread.run_sync(partial(os.open, fifo, os.O_WRONLY), abandon_on_cancel=True)

    try:
        with anyio.fail_after(10):
            async with _engine(store) as engine, anyio.create_task_group() as tg:
                tg.start_soon(collect, engine)
                fd = await reader_came(after_lock)
                assert not socket.exists()
                assert "finding garbage collector roots..." not in lines.at(Verbosity.INFO)
                os.close(fd)
                fd = await reader_came(after_roots)
                assert "finding garbage collector roots..." in lines.at(Verbosity.INFO)
                assert "deleting garbage..." not in lines.at(Verbosity.INFO)
                assert await roots.add(A)
                os.close(fd)
    finally:
        await roots.close()
        for fifo in (after_lock, after_roots):
            os.close(os.open(fifo, os.O_RDONLY | os.O_NONBLOCK))

    assert collected == [{B}]
    assert store.valid(A)


async def test_a_root_that_comes_in_the_middle_of_a_closure_keeps_what_it_needs(
    tmp_path: Path, roots_of: RootsOf
) -> None:
    """`gc.cc:715`: the walk found A, B and C dead, and A is gone when a client roots B: B and its reference C stay."""
    store = _Store(tmp_path)
    store.add(C)
    store.add(B, refs=(C,))
    store.add(A, refs=(B,))
    roots = await roots_of(store.layout.state_dir)
    lines = _Lines()

    async def report(level: Verbosity, text: str) -> None:
        await lines.report(level, text)
        if text == f"deleting '{A}'":
            with anyio.fail_after(5):
                assert await roots.add(B)

    try:
        async with _engine(store) as engine:
            results = await engine.collect_garbage(
                GCOptions(GCAction.DELETE_DEAD), settings=GCSettings(), report=report
            )
    finally:
        await roots.close()

    assert results.paths == {A}
    for path in (B, C):
        assert store.valid(path)
        assert store.real(path).exists()


async def test_a_referrer_registered_as_its_reference_goes_keeps_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Another process registers B, which needs A, just before A's delete: A stays, and the pass goes on to C."""
    store = _Store(tmp_path)
    store.add(A)
    store.add(C)
    lines = _Lines()

    async with _engine(store) as engine:
        run_write = engine.db.run_write

        async def late_referrer(name: str, *args: Any) -> object:  # noqa: ANN401 -- passes the real call through
            if name.startswith("invalidate_path") and not store.valid(B):
                store.add(B, refs=(A,))
            return await run_write(name, *args)

        monkeypatch.setattr(engine.db, "run_write", late_referrer)
        options = GCOptions(GCAction.DELETE_DEAD, paths=frozenset({A, C}))
        results = await engine.collect_garbage(options, settings=GCSettings(), report=lines.report)

    assert results.paths == {C}
    assert store.gone(C)
    for path in (A, B):
        assert store.valid(path)
        assert store.real(path).exists()
    [line] = lines.at(Verbosity.ERROR)
    assert "is in use by" in line
    assert B in line


@pytest.mark.parametrize("spare", [Spare.ASKED, Spare.NOTHING])
async def test_a_path_asked_about_in_the_middle_of_a_closure_keeps_what_it_needs(
    tmp_path: Path, *, spare: Spare
) -> None:
    """The walk from A found all three dead, and C is gone when a client asks about B: a policy pass keeps B and its
    reference A.

    Nix's own rule deletes all three.
    """
    store = _Store(tmp_path)
    store.add(A)
    store.add(B, refs=(A,))
    store.add(C, refs=(B,))
    lines = _Lines()

    async with _engine(store) as engine:

        async def report(level: Verbosity, text: str) -> None:
            await lines.report(level, text)
            if text == f"deleting '{C}'":
                await engine.asked.note({B})

        options = GCOptions(GCAction.DELETE_DEAD, paths=frozenset({A, B, C}), spare=spare)
        results = await engine.collect_garbage(options, settings=GCSettings(), report=report)

    assert results.paths == ({C} if spare is Spare.ASKED else {A, B, C})
    assert store.valid(A) == store.valid(B) == (spare is Spare.ASKED)
    assert lines.at(Verbosity.ERROR) == []


async def test_a_path_asked_about_before_the_pass_keeps_only_what_it_needs(tmp_path: Path) -> None:
    store = _Store(tmp_path)
    store.add(C)
    store.add(B, refs=(C,))
    store.add(A, refs=(B,))
    async with _engine(store) as engine:
        await engine.asked.note({B})
        options = GCOptions(GCAction.DELETE_DEAD, paths=frozenset({A, B, C}), spare=Spare.ASKED)
        results = await engine.collect_garbage(options, settings=GCSettings(), report=_Lines().report)

    assert results.paths == {A}


async def test_an_answer_waits_for_the_delete_of_its_path() -> None:
    asked = AskedPaths()
    answered: list[str] = []

    async def ask(path: str) -> None:
        await asked.note({path})
        answered.append(path)

    async with anyio.create_task_group() as tg:
        with asked.deleting(A):
            tg.start_soon(ask, A)
            tg.start_soon(ask, B)
            await anyio.wait_all_tasks_blocked()
            assert answered == [B]
    assert answered == [B, A]


async def test_an_answer_holds_its_path_for_a_bounded_time(monkeypatch: pytest.MonkeyPatch) -> None:
    now = 1000.0
    monkeypatch.setattr("pynixd_store.asked.time.monotonic", lambda: now)
    asked = AskedPaths(hold_seconds=10)
    await asked.note({A})
    noted = await asked.note({C})
    asked.forget({C}, noted)
    assert not asked.holds(C)
    asked.forget({A}, dataclasses.replace(noted, at=noted.at - 1))
    now += 9
    assert asked.holds(A)
    now += 1
    assert not asked.holds(A)
    await asked.note({B})
    assert set(asked._at) == {B}


async def test_a_session_holds_its_paths_until_it_ends(monkeypatch: pytest.MonkeyPatch) -> None:
    """Hours after the answer, and through another session that ends first (nixidae/nixidae#2257)."""
    now = 1000.0
    monkeypatch.setattr("pynixd_store.asked.time.monotonic", lambda: now)
    asked = AskedPaths(hold_seconds=10)
    await asked.note({A, B}, "copy")
    await asked.note({A}, "other")
    now += 86_400
    assert asked.held() == {A, B}
    assert asked.in_session(A, but="copy")
    assert not asked.in_session(B, but="copy")
    asked.release("other")
    assert asked.holds(A)
    asked.release("copy")
    assert asked.held() == set()
    assert (asked._of, asked._holders) == ({}, {})


async def test_a_session_drops_only_what_the_refused_answer_added() -> None:
    asked = AskedPaths(hold_seconds=0)
    await asked.note({A}, "client")
    noted = await asked.note({A, B}, "client")
    asked.forget({A, B}, noted)
    assert asked.held_by("client") == {A}


@pytest.mark.parametrize(("asker", "deleted"), [("client", {A, B}), ("other", set())])
async def test_a_users_collection_keeps_what_another_session_holds(
    tmp_path: Path, asker: str, deleted: set[str]
) -> None:
    """`nix store gc` from the one client that named the path deletes it; from any other client it stays."""
    store = _Store(tmp_path)
    store.add(B)
    store.add(A, refs=(B,))
    async with _engine(store) as engine:
        await engine.asked.note({A}, "client")
        options = GCOptions(GCAction.DELETE_DEAD, spare=Spare.SESSIONS, asker=asker)
        results = await engine.collect_garbage(options, settings=GCSettings(), report=_Lines().report)

    assert results.paths == deleted


async def test_a_delete_of_a_path_another_session_holds_is_refused(tmp_path: Path) -> None:
    store = _Store(tmp_path)
    store.add(A)
    async with _engine(store) as engine:
        await engine.asked.note({A}, "client")
        options = GCOptions(GCAction.DELETE_SPECIFIC, paths=frozenset({A}), spare=Spare.SESSIONS, asker="other")
        with pytest.raises(PynixdError, match="in use by a connected client"):
            await engine.collect_garbage(options, settings=GCSettings(), report=_Lines().report)
    assert store.valid(A)


async def test_another_process_keeps_what_a_session_holds_until_it_ends(tmp_path: Path) -> None:
    """It reads `temproots` and nothing else of this process (nixidae/nixidae#2317)."""
    store = _Store(tmp_path)
    store.add(B)
    store.add(A, refs=(B,))
    store.add(C)
    options = GCOptions(GCAction.DELETE_DEAD, spare=Spare.ASKED)
    async with _engine(store) as told, _engine(store) as other:
        await told.asked.note({A}, "client")
        first = await other.collect_garbage(options, settings=GCSettings(), report=_Lines().report)
        assert first.paths == {C}
        with pytest.raises(PynixdError, match="in use by"):
            await other.collect_garbage(
                GCOptions(GCAction.DELETE_SPECIFIC, paths=frozenset({A})), settings=GCSettings(), report=_Lines().report
            )

        told.asked.release("client")
        # Behind the close in the same queue.
        await told.temp_roots().close()
        second = await other.collect_garbage(options, settings=GCSettings(), report=_Lines().report)
    assert second.paths == {A, B}


async def test_a_plan_leaves_the_roots_files_of_its_own_sessions_to_the_memory(tmp_path: Path) -> None:
    store = _Store(tmp_path)
    for path in (A, B, C):
        store.add(path)
    async with _engine(store) as engine, _engine(store) as other:
        engine.asked.hold_seconds = 0
        noted = await engine.asked.note({A, C}, "client")
        engine.asked.forget({C}, noted)
        await other.asked.note({B}, "client")
        planner = GarbagePlanner(store.layout, engine.db, asked=engine.asked)
        volatile = await anyio.to_thread.run_sync(planner.volatile_roots)
        assert volatile & {A, B, C} == {B}
        assert planner.asked_paths() == {A}
        live = await planner.live()
        assert live is not None
        assert live & {A, B, C} == {B}


async def test_a_question_about_a_path_makes_it_no_root_in_the_answer(tmp_path: Path) -> None:
    """`nix-store -q --roots PATH` names PATH itself, and Nix answers with no such root."""
    store = _Store(tmp_path)
    store.add(A)
    store.add(B)
    async with _engine(store) as engine, _engine(store) as other:
        await engine.asked.note({A}, "client")
        await other.asked.note({B}, "client")
        listed = {path for _link, path in await engine.find_roots(tidy=False)}
    assert listed & {A, B} == {B}


async def test_an_engine_that_deletes_nothing_writes_no_roots(tmp_path: Path) -> None:
    store = _Store(tmp_path)
    async with _engine(store) as engine:
        engine.writes = False
        await engine.asked.note({A}, "client")
        assert engine.asked.file_of("client") is None
        assert engine.asked.holds(A)


async def test_a_dead_named_path_with_an_unnamed_referrer_stays(tmp_path: Path) -> None:
    """What a policy pass sends: `DELETE_DEAD` of named paths. The referrer is dead too, and nobody named it."""
    store = _Store(tmp_path)
    store.add(B)
    store.add(A, refs=(B,))
    store.add(C)
    lines = _Lines()

    paths, _ = await _collect(store, GCOptions(GCAction.DELETE_DEAD, paths=frozenset({B, C})), lines)

    assert paths == {C}
    assert store.valid(A)
    assert store.valid(B)
    assert f"cannot delete '{B}' because '{A}' is not in the specified paths to delete" in lines.at(Verbosity.DEBUG)


async def test_keep_outputs_keeps_the_output_of_a_live_derivation(tmp_path: Path) -> None:
    """`gc.cc:598`: a rooted derivation keeps its output, and a dead pair goes together."""
    store = _Store(tmp_path)
    store.add(DRV)
    store.add(C, deriver=DRV)
    store.output(DRV, "out", C)
    store.root(DRV)

    keep = GCSettings(keep_outputs=True)
    assert (await _collect(store, GCOptions(GCAction.DELETE_DEAD), _Lines(), keep))[0] == set()
    assert store.valid(C)

    (store.layout.state_dir / "gcroots" / "root").unlink()
    assert (await _collect(store, GCOptions(GCAction.DELETE_DEAD), _Lines(), keep))[0] == {DRV, C}


async def test_keep_derivations_keeps_the_deriver_of_a_live_output(tmp_path: Path) -> None:
    """`keep-derivations` widens the walk of the whole store, and only that walk in 2.35 (`gc.cc:604`)."""
    store = _Store(tmp_path)
    store.add(DRV)
    store.add(C, deriver=DRV)
    store.output(DRV, "out", C)
    store.root(C)

    paths, _ = await _collect(store, GCOptions(GCAction.DELETE_DEAD), _Lines())
    assert paths == set()
    assert store.valid(DRV)

    paths, _ = await _collect(store, GCOptions(GCAction.DELETE_DEAD), _Lines(), GCSettings(keep_derivations=False))
    assert paths == {DRV}


async def test_a_trusted_override_reaches_the_settings() -> None:
    config = {"keep-outputs": {"value": False}, "keep-derivations": {"value": True}}
    settings = GCSettings.from_nix_config(config, {"gc-keep-outputs": "true", "keep-derivations": "false"})
    assert settings == GCSettings(keep_outputs=True, keep_derivations=False)
    with pytest.raises(PynixdError, match="Boolean setting 'keep-outputs' has invalid value 'maybe'"):
        GCSettings.from_nix_config(config, {"keep-outputs": "maybe"})


async def test_a_held_gc_lock_is_reported_then_waited_for(tmp_path: Path) -> None:
    store = _Store(tmp_path)
    holder = os.open(store.layout.state_dir / verify.GC_LOCK_FILE, os.O_RDWR | os.O_CREAT, 0o600)
    fcntl.flock(holder, fcntl.LOCK_SH)
    lines = _Lines()
    try:
        async with _engine(store) as engine, anyio.create_task_group() as tg:
            tg.start_soon(
                partial(
                    engine.collect_garbage, GCOptions(GCAction.DELETE_DEAD), settings=GCSettings(), report=lines.report
                )
            )
            while "waiting for the big garbage collector lock..." not in lines.at(Verbosity.INFO):
                await anyio.sleep(0.01)
            assert "finding garbage collector roots..." not in lines.at(Verbosity.INFO)
            fcntl.flock(holder, fcntl.LOCK_UN)
    finally:
        os.close(holder)

    assert "finding garbage collector roots..." in lines.at(Verbosity.INFO)


async def test_a_locked_tmp_dir_survives(tmp_path: Path) -> None:
    store = _Store(tmp_path)
    tmp = store.layout.real_store_dir / "tmp-1-1"
    tmp.mkdir()
    holder = os.open(tmp, os.O_RDONLY | os.O_DIRECTORY)
    fcntl.flock(holder, fcntl.LOCK_EX)
    try:
        paths, _ = await _collect(store, GCOptions(GCAction.DELETE_DEAD), _Lines())
    finally:
        os.close(holder)

    assert paths == set()
    assert tmp.exists()


async def test_a_dead_importers_tmp_dir_goes(tmp_path: Path) -> None:
    """A process killed mid-import leaves its `tmp-` directory, and the kernel drops its lock: a collection deletes
    it (`gc.cc:549`)."""
    store = _Store(tmp_path)
    tmp = store.layout.real_store_dir / "tmp-1-1"
    (tmp / "x").mkdir(parents=True)
    (tmp / "x" / "half-written").write_bytes(b"x" * 4096)
    (tmp / "x").chmod(0o555)

    await _collect(store, GCOptions(GCAction.DELETE_DEAD), _Lines())

    assert not tmp.exists()


async def test_the_walk_of_the_roots_says_what_it_skipped(tmp_path: Path) -> None:
    """`findRoots` (`gc.cc:223`) and `findTempRoots` (`gc.cc:190`) print what they skip and reap."""
    store = _Store(tmp_path)
    gone = "/nix/store/00000000000000000000000000000009-gone"
    store.root(gone, "dangling")
    temproots = store.layout.state_dir / "temproots"
    temproots.mkdir(parents=True)
    (temproots / "12345").write_bytes(f"{gone}\0".encode())

    lines = _Lines()
    await _collect(store, GCOptions(GCAction.DELETE_DEAD), lines)

    info = lines.at(Verbosity.INFO)
    link = store.layout.state_dir / "gcroots" / "dangling"
    assert f'skipping invalid root from "{link}" to "{gone}"' in info
    assert f'removing stale temporary roots file "{temproots / "12345"}"' in info
    assert info.index(f'skipping invalid root from "{link}" to "{gone}"') < info.index("deleting garbage...")
    assert not (temproots / "12345").exists()


@pytest.mark.skipif(os.geteuid() == 0, reason="root unlinks in a read-only directory")
async def test_an_unreadable_root_directory_is_named(tmp_path: Path) -> None:
    store = _Store(tmp_path)
    locked = store.layout.state_dir / "gcroots" / "locked"
    locked.mkdir()
    locked.chmod(0)
    lines = _Lines()
    try:
        await _collect(store, GCOptions(GCAction.RETURN_DEAD), lines)
    finally:
        locked.chmod(0o755)

    assert f'cannot read potential root "{locked}"' in lines.at(Verbosity.INFO)


@pytest.mark.skipif(os.geteuid() == 0, reason="root unlinks in a read-only directory")
async def test_a_failed_delete_carries_nix_s_trace(tmp_path: Path) -> None:
    """`deleteStorePath` adds `While deleting store path` to the `SysError` of `deletePath` (`local-store.cc:420`)."""
    store = _Store(tmp_path)
    store.add(A)
    store.layout.real_store_dir.chmod(0o555)
    try:
        with pytest.raises(PynixdError) as error:
            await _collect(store, GCOptions(GCAction.DELETE_DEAD), _Lines())
    finally:
        store.layout.real_store_dir.chmod(0o755)

    real = store.real(A)
    assert str(error.value) == f"cannot unlink {path_fmt(real)}: {magenta('Permission denied')}"
    assert error.value.traces == (f"While deleting store path {path_fmt(real)}",)


@pytest.mark.parametrize("operation", ["collect", "verify"])
async def test_a_cancelled_operation_releases_the_gc_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    """A delete that timed out left the lock held, and the next one waited for it forever (nixidae/nixidae#1593)."""
    store = _Store(tmp_path)
    store.add(A)
    holding = anyio.Event()

    async def hold(*_args: object, **_kwargs: object) -> None:
        holding.set()
        await anyio.sleep_forever()

    monkeypatch.setattr("pynixd_store.collector.Collection.run", hold)
    monkeypatch.setattr(StoreEngine, "query_all_valid_paths", hold)
    lines = _Lines()
    async with _engine(store) as engine:
        async with anyio.create_task_group() as tg:
            if operation == "collect":
                options = GCOptions(GCAction.DELETE_DEAD)
                tg.start_soon(partial(engine.collect_garbage, options, settings=GCSettings(), report=lines.report))
            else:
                tg.start_soon(partial(engine.verify_store, check_contents=False, report=lines.report))
            await holding.wait()
            tg.cancel_scope.cancel()
        fd = verify.open_gc_lock(store.layout.state_dir)
        try:
            assert try_gc_lock_exclusive(fd), "the cancelled operation still holds the lock"
        finally:
            os.close(fd)


class _Policy:
    """`EngineStore.delete_dead` over a lab engine, with no daemon and no session."""

    delete_dead = EngineStore.delete_dead
    _collect_named = EngineStore._collect_named
    _delete_leftovers = EngineStore._delete_leftovers

    def __init__(self, engine: StoreEngine) -> None:
        self.engine = engine
        self.router = self
        self._leftovers: dict[str, None] = {}

    def forget_path_info(self, _path: str) -> None:
        pass

    async def collect_garbage(
        self, request: Any, *, links: LinksCleanup, on_delete: Any, spare: Spare
    ) -> SimpleNamespace:
        paths = frozenset(str(path) for path in request.gc_paths.paths)
        options = GCOptions(GCAction.DELETE_DEAD, paths=paths, links=links, on_delete=on_delete, spare=spare)
        results = await self.engine.collect_garbage(options, settings=GCSettings(), report=_Lines().report)
        return SimpleNamespace(paths_deleted=results.paths, bytes_freed=results.bytes_freed)


async def test_what_a_failed_delete_leaves_goes_with_a_later_pass(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A path is invalid before its files go, so no later plan names it: its files stayed until a whole-store collection."""
    store = _Store(tmp_path)
    for path in (A, B, C):
        store.add(path)
    unlink = os.unlink
    stuck = {A, B}

    def refuse(name: str, *, dir_fd: int | None = None) -> None:
        held = {store.real(path).stat().st_ino for path in stuck if store.real(path).exists()}
        if dir_fd is not None and os.fstat(dir_fd).st_ino in held:
            raise OSError(5, "Input/output error")
        unlink(name, dir_fd=dir_fd)

    monkeypatch.setattr(os, "unlink", refuse)
    async with _engine(store) as engine:
        policy: Any = _Policy(engine)
        for path in (A, B):
            result = await policy.delete_dead([path])
            assert result.failed
            assert not store.valid(path)
            assert store.real(path).exists()

        # A stays refused: it holds back neither B nor the pass.
        stuck.remove(B)
        store.add("/nix/store/00000000000000000000000000000009-next")
        result = await policy.delete_dead(["/nix/store/00000000000000000000000000000009-next"])
        assert (len(result.deleted), result.failed) == (1, False)
        assert store.gone(B)
        assert store.real(A).exists()
        assert list(policy._leftovers) == [A]

        # A client puts A back before the next pass: it is a path as any other now.
        stuck.clear()
        real = store.real(A)
        real.chmod(0o755)
        real.rename(tmp_path / "aside")
        store.add(A)
        await policy.delete_dead([C])
        assert store.valid(A)
        assert real.exists()
        assert policy._leftovers == {}
