"""Each root's storage, full and exclusive, attributed exactly.

Two roots share a library: both full sizes count it, neither exclusive
does. A derivation pulls its build input into its own full size through
the deriver branch, and a path no root reaches lands nowhere. The
counting runs through one integer counter per valid path -- pairs would
store an order of magnitude more -- so the fixture below stays small
while the production table does not.
"""

from __future__ import annotations

import sqlite3
import time
from contextlib import closing
from dataclasses import dataclass
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import pytest

import pynixd.handlers.pynixd_roots_report as roots_handler
from pynixd.daemon_extensions.pynixd_roots_report import (
    PynixdRootsReportRequest,
    PynixdRootsReportResponse,
    RootsReportGroup,
    RootsReportRow,
)
from pynixd.handlers.pynixd_roots_report import PynixdRootsReportHandler
from pynixd.serde.auth import Role
from pynixd.serde.context import ReadContext, WriteContext
from pynixd.sessions import ClientSessions
from pynixd.wire import BytesReader, BytesWriter
from pynixd_store.local_store_db import LocalStoreDB, RootsReport, RootStorage
from pynixd_store.root_labels import LabeledRoot
from pynixd_store.store_layout import StoreLayout

if TYPE_CHECKING:
    from pathlib import Path

VERSION = 0x126

A = "/nix/store/00000000000000000000000000000001-a"
B = "/nix/store/00000000000000000000000000000002-b"
DEP = "/nix/store/00000000000000000000000000000003-dep"
DRV = "/nix/store/00000000000000000000000000000004-x.drv"
TOOL = "/nix/store/00000000000000000000000000000005-tool"
DEAD = "/nix/store/00000000000000000000000000000006-dead"


def _store_with_shared_dep(tmp_path: Path) -> Path:
    """Two roots share `dep`; `a` builds through `drv` which needs `tool`."""
    db_path = tmp_path / "nix" / "var" / "nix" / "db" / "db.sqlite"
    db_path.parent.mkdir(parents=True)
    with closing(sqlite3.connect(db_path)) as conn, conn:
        conn.execute(
            "CREATE TABLE ValidPaths ("
            "id INTEGER PRIMARY KEY, path TEXT UNIQUE NOT NULL, "
            "deriver TEXT, registrationTime INTEGER, narSize INTEGER)",
        )
        conn.execute("CREATE TABLE Refs (referrer INTEGER, reference INTEGER)")
        conn.execute("INSERT INTO ValidPaths (id, path, deriver, narSize) VALUES (1, ?, NULL, 100)", (A,))
        conn.execute("INSERT INTO ValidPaths (id, path, deriver, narSize) VALUES (2, ?, NULL, 200)", (B,))
        conn.execute("INSERT INTO ValidPaths (id, path, deriver, narSize) VALUES (3, ?, NULL, 300)", (DEP,))
        conn.execute("INSERT INTO ValidPaths (id, path, deriver, narSize) VALUES (4, ?, NULL, 400)", (DRV,))
        conn.execute("INSERT INTO ValidPaths (id, path, deriver, narSize) VALUES (5, ?, NULL, 500)", (TOOL,))
        conn.execute("INSERT INTO ValidPaths (id, path, deriver, narSize) VALUES (6, ?, NULL, 600)", (DEAD,))
        conn.execute("UPDATE ValidPaths SET deriver = ? WHERE path = ?", (DRV, A))
        conn.execute("INSERT INTO Refs (referrer, reference) VALUES (1, 3)")
        conn.execute("INSERT INTO Refs (referrer, reference) VALUES (2, 3)")
        conn.execute("INSERT INTO Refs (referrer, reference) VALUES (4, 5)")
    return db_path


def _root(label: str, *seeds: str, group: str = "", since: int | None = None) -> LabeledRoot:
    return LabeledRoot(label, group or label, frozenset(seeds), since)


@pytest.mark.anyio
async def test_shared_paths_count_full_but_never_exclusive(tmp_path: Path) -> None:
    """`dep` feeds both full sizes and neither exclusive one; `dead` feeds none."""
    _store_with_shared_dep(tmp_path)
    async with await LocalStoreDB.open(StoreLayout.chroot(tmp_path)) as db:
        report = await db.query_roots_report([_root("root-a", A), _root("root-b", B)])

        assert report is not None
        by_label = {row.root.label: row.storage for row in report.roots}
        assert by_label["root-a"] == RootStorage(4, 1300, 3, 1000)
        assert by_label["root-b"] == RootStorage(2, 500, 1, 200)


@pytest.mark.anyio
async def test_a_group_keeps_what_its_roots_share(tmp_path: Path) -> None:
    """`dep` is exclusive to no root and to the group of both: what goes when the group goes."""
    _store_with_shared_dep(tmp_path)
    async with await LocalStoreDB.open(StoreLayout.chroot(tmp_path)) as db:
        report = await db.query_roots_report(
            [
                _root("root-a", A, group="links", since=20),
                _root("root-b", B, group="links", since=10),
                _root("tool", TOOL, group="processes"),
            ]
        )

        assert report is not None
        links, processes = report.groups
        assert (links.name, links.roots, links.since) == ("links", 2, 10)
        # All but `tool`, which the process keeps too.
        assert links.storage == RootStorage(5, 1500, 4, 1000)
        assert (processes.name, processes.roots, processes.since) == ("processes", 1, None)
        assert processes.storage == RootStorage(1, 500, 0, 0)


@pytest.mark.anyio
async def test_the_selected_roots_free_what_only_they_reach(tmp_path: Path) -> None:
    """Selecting both frees `dep`; selecting one of two roots on the same paths frees nothing."""
    _store_with_shared_dep(tmp_path)
    a, b, twin = _root("root-a", A), _root("root-b", B), _root("twin", B)
    async with await LocalStoreDB.open(StoreLayout.chroot(tmp_path)) as db:
        both = await db.query_roots_report([a, b], selected=[a, b])
        one = await db.query_roots_report([a, b], selected=[b])
        shared = await db.query_roots_report([a, b, twin], selected=[b])
        twins = await db.query_roots_report([a, b, twin], selected=[b, twin])

    found = [
        report and (report.selected.exclusive_paths, report.selected.exclusive_bytes)
        for report in (both, one, shared, twins)
    ]
    assert found == [(5, 1500), (1, 200), (0, 0), (1, 200)]


@pytest.mark.anyio
async def test_labels_sharing_seeds_count_separately(tmp_path: Path) -> None:
    """Two names for one closure: `dep` is shared, so exclusive stays empty."""
    _store_with_shared_dep(tmp_path)
    steps: list[tuple[int, int]] = []

    async def progress(done: int, of: int) -> None:
        steps.append((done, of))

    async with await LocalStoreDB.open(StoreLayout.chroot(tmp_path)) as db:
        report = await db.query_roots_report([_root("one", B), _root("two", B)], progress=progress)

        assert report is not None
        assert [(row.root.label, row.storage.full_paths, row.storage.exclusive_paths) for row in report.roots] == [
            ("one", 2, 0),
            ("two", 2, 0),
        ]
    # One closure for the seeds they share, and one per group.
    assert steps == [(0, 3), (1, 3), (2, 3)]


@pytest.mark.anyio
async def test_no_roots_reports_nothing(tmp_path: Path) -> None:
    _store_with_shared_dep(tmp_path)
    async with await LocalStoreDB.open(StoreLayout.chroot(tmp_path)) as db:
        assert await db.query_roots_report([]) == RootsReport([], [], RootStorage())


class FakeStore:
    """A store with a database; the roots walk is patched per test."""

    def __init__(self, db: LocalStoreDB | None, layout: StoreLayout | None) -> None:
        self.db = db
        self.layout = layout


class FakeProxy:
    def __init__(self, body: bytes, local_store: FakeStore) -> None:
        self.r = BytesReader(body, identifier="test:roots")
        self.version = VERSION
        self.standard_features: frozenset[str] = frozenset()
        self.local_store = local_store
        self.ctx = SimpleNamespace(local_store=local_store, sessions=ClientSessions())
        self.client: Any = None
        self.errors: list[str] = []

    @property
    def read_context(self) -> ReadContext:
        return ReadContext(reader=self.r, version=self.version, features=self.standard_features)

    async def send_error(self, message: str) -> None:
        self.errors.append(message)


@dataclass
class FakeContext:
    proxy: FakeProxy
    role: Role
    version: int = VERSION
    username: str = "test"


async def _handle(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    db: LocalStoreDB | None,
    role: Role,
    labeled: list[LabeledRoot] | None,
    request: PynixdRootsReportRequest | None = None,
) -> tuple[FakeProxy, object | None]:
    """The handler with the filesystem walk replaced by `labeled`."""
    if labeled is None:
        store: FakeStore = FakeStore(db, None)
    else:
        monkeypatch.setattr(roots_handler, "label_roots", lambda *args, host_root, holders: labeled)
        store = FakeStore(db, StoreLayout.chroot(tmp_path))
    writer = BytesWriter("test")
    await (request or PynixdRootsReportRequest()).to_writer(WriteContext(writer=writer, version=VERSION))
    proxy = FakeProxy(writer.get_bytes()[8:], store)
    resp = await PynixdRootsReportHandler().handle(FakeContext(proxy=proxy, role=role))  # type: ignore[arg-type]  # fakes
    return proxy, resp


@pytest.mark.anyio
async def test_the_handler_attributes_each_labeled_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The walk's labels reach the wire rows with full and exclusive numbers."""
    _store_with_shared_dep(tmp_path)
    async with await LocalStoreDB.open(StoreLayout.chroot(tmp_path)) as db:
        proxy, resp = await _handle(monkeypatch, tmp_path, db, Role.ADMIN, [_root("root-a", A), _root("root-b", B)])

    assert proxy.errors == []
    assert isinstance(resp, PynixdRootsReportResponse)
    by_label = {row.label: row for row in resp.rows}
    assert (by_label["root-a"].full_bytes, by_label["root-a"].exclusive_bytes) == (1300, 1000)
    assert (by_label["root-b"].full_bytes, by_label["root-b"].exclusive_bytes) == (500, 200)


@pytest.mark.anyio
async def test_the_handler_answers_what_goes_without_old_roots(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """`root-a` is old and goes; `root-b` is new, and keeps `dep` with it."""
    _store_with_shared_dep(tmp_path)
    now = int(time.time())
    roots = [_root("root-a", A, since=now - 1000), _root("root-b", B, since=now)]
    async with await LocalStoreDB.open(StoreLayout.chroot(tmp_path)) as db:
        request = PynixdRootsReportRequest(has_older_than=True, older_than=500)
        _proxy, resp = await _handle(monkeypatch, tmp_path, db, Role.ADMIN, roots, request)

    assert isinstance(resp, PynixdRootsReportResponse)
    assert {row.label: (row.matched, row.since) for row in resp.rows} == {
        "root-a": (True, now - 1000),
        "root-b": (False, now),
    }
    assert (resp.freed_paths, resp.freed_bytes) == (3, 1000)


@pytest.mark.anyio
async def test_the_handler_says_that_the_database_failed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """An empty report would read as a store with no roots."""
    _store_with_shared_dep(tmp_path)
    db = await LocalStoreDB.open(StoreLayout.chroot(tmp_path))
    async with db:
        pass
    assert not db.active
    proxy, resp = await _handle(monkeypatch, tmp_path, db, Role.ADMIN, [_root("root-a", A)])

    assert resp is None
    assert len(proxy.errors) == 1


@pytest.mark.anyio
async def test_the_handler_refuses_the_untrusted(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _store_with_shared_dep(tmp_path)
    async with await LocalStoreDB.open(StoreLayout.chroot(tmp_path)) as db:
        proxy, resp = await _handle(monkeypatch, tmp_path, db, Role.USER, [_root("root-a", A)])

    assert resp is None
    assert len(proxy.errors) == 1


@pytest.mark.anyio
async def test_the_handler_reports_nothing_without_a_layout(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """No layout, no walk, no database read: an empty report, not an error."""
    _store_with_shared_dep(tmp_path)
    async with await LocalStoreDB.open(StoreLayout.chroot(tmp_path)) as db:
        proxy, resp = await _handle(monkeypatch, tmp_path, db, Role.ADMIN, None)

    assert proxy.errors == []
    assert isinstance(resp, PynixdRootsReportResponse)
    assert resp.rows == []


@pytest.mark.anyio
async def test_a_temporary_root_names_its_client() -> None:
    """One pynixd holds a file per client, so its pid alone says nothing (nixidae/nixidae#2018)."""
    sessions = ClientSessions()
    now = time.monotonic()
    fields: dict[str, Any] = {"transport": "unix", "username": "u", "connected_at": now - 60, "pid": 7}
    for client in (
        SimpleNamespace(temp_roots_names=["1-pynixd-3", "1-pynixd-5"], current_op=("BuildPaths", now), **fields),
        SimpleNamespace(temp_roots_names=["1-pynixd-4"], current_op=None, **{**fields, "pid": None}),
        SimpleNamespace(temp_roots_names=[], current_op=None, **fields),
    ):
        sessions.track(client)  # type: ignore[arg-type]  # a fake proxy

    holders = roots_handler.temp_root_holders(sessions)

    assert {name: holder.detail for name, holder in holders.items()} == {
        "1-pynixd-3": "unix client u pid 7, BuildPaths",
        "1-pynixd-5": "unix client u pid 7, BuildPaths",
        "1-pynixd-4": "unix client u, idle",
    }
    since = holders["1-pynixd-3"].since
    assert since is not None
    assert abs(time.time() - 60 - since) < 5


@pytest.mark.anyio
async def test_the_response_round_trips_on_the_wire() -> None:
    """Rows encode inline and decode back: label and all four numbers."""
    resp = PynixdRootsReportResponse(
        rows=[RootsReportRow(label="proc", full_paths=3, full_bytes=300, exclusive_paths=1, exclusive_bytes=100)],
        groups=[RootsReportGroup(name="processes", roots=1, since=5, full_bytes=300)],
        freed_bytes=7,
    )
    writer = BytesWriter("test")
    await resp.to_writer(WriteContext(writer=writer, version=VERSION))
    back = await PynixdRootsReportResponse.from_reader(
        ReadContext(
            reader=BytesReader(writer.get_bytes(), identifier="test:roots"),
            version=VERSION,
            features=frozenset(),
        )
    )

    assert (back.rows, back.groups, back.freed_bytes) == (resp.rows, resp.groups, 7)
