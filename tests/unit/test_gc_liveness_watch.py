"""The background watch refreshes Python liveness without daemon traces."""

from __future__ import annotations

import contextlib
import sqlite3
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

import anyio
import anyio.to_thread
import pytest
from structlog.testing import capture_logs

from pynixd import instance
from pynixd.instance import Server
from pynixd.liveness_watch import DirtyFlag
from pynixd_store.database import DatabaseBusy, DatabaseError
from pynixd_store.gc import LivenessWatch
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.sqlite_db import translated
from pynixd_store.store_layout import StoreLayout

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

A = "/nix/store/00000000000000000000000000000000-a"
B = "/nix/store/11111111111111111111111111111111-b"


@dataclass
class StubTracker:
    """The `RootsTracker` shape, with a preset live set and no filesystem."""

    live: set[str] = field(default_factory=set)
    refreshed: int = 0

    def refresh(self) -> set[str]:
        self.refreshed += 1
        return set(self.live)


async def test_refresh_never_asks_nix() -> None:
    """Refresh walks the mirror and asks Nix nothing: no lock, no trace."""
    tracker = StubTracker(live={A, B})
    watch = LivenessWatch(tracker)  # type: ignore[arg-type]  # stub tracker

    assert await watch.refresh() == {A, B}

    assert tracker.refreshed == 1


def test_a_watch_needs_a_layout_and_a_database(tmp_path: Path) -> None:
    active = LocalStoreDB(db_path=tmp_path / "db.sqlite", store_path=None, read_only=True, reference_flush_interval=60)
    inactive = LocalStoreDB(db_path=None, store_path=None, read_only=True, reference_flush_interval=60)
    layout = StoreLayout.chroot(tmp_path)
    assert LivenessWatch.of(None, active) is None
    assert LivenessWatch.of(layout, inactive) is None


def test_a_watch_mirrors_the_served_store(tmp_path: Path) -> None:
    """The tracker reads the layout's state and names its path prefix."""
    layout = StoreLayout(
        store_dir=Path("/nix/store"),
        real_store_dir=Path("/nix/store"),
        state_dir=tmp_path / "state",
        log_dir=tmp_path / "log",
        relocated=False,
    )

    db = LocalStoreDB(db_path=layout.db_path, store_path=None, read_only=True, reference_flush_interval=60)

    watch = LivenessWatch.of(layout, db)

    assert watch is not None
    assert watch.tracker.state_dir == layout.state_dir
    assert watch.tracker.store_dir == "/nix/store"
    assert watch.tracker.db is db


@dataclass
class PassesOnly:
    """The one piece of server state a tick reads: the marker a drain waits on, entered after *seconds*."""

    seconds: float = 0.0

    @contextlib.asynccontextmanager
    async def _singleton_pass(self) -> AsyncIterator[None]:
        await anyio.sleep(self.seconds)
        yield


@dataclass
class SignalingTracker(StubTracker):
    """A stub tracker that says when it has refreshed."""

    done: threading.Event = field(default_factory=threading.Event)

    def refresh(self) -> set[str]:
        live = super().refresh()
        self.done.set()
        return live


@pytest.mark.parametrize("seconds", [0.0, 0.2], ids=["quick", "loaded"])
@pytest.mark.parametrize("root_change", [False, True])
async def test_background_tick_uses_python_only(root_change: bool, seconds: float) -> None:
    """#1904: the tick ran under a 0.1 s deadline, so a loop slower than that before the refresh failed it."""
    tracker = SignalingTracker(live={A, B})
    watch = LivenessWatch(tracker)  # type: ignore[arg-type]  # stub tracker
    dirty = DirtyFlag()
    if root_change:
        dirty.set()
    async with anyio.create_task_group() as tg:
        tg.start_soon(Server._liveness_tick, PassesOnly(seconds), watch, 0.01, dirty)  # type: ignore[arg-type]  # no server state
        refreshed = await anyio.to_thread.run_sync(tracker.done.wait, 10)
        tg.cancel_scope.cancel()
    assert refreshed, "no refresh in 10 s"
    assert tracker.refreshed > 0


def test_a_locked_database_is_told_from_a_broken_one(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    with (
        contextlib.closing(sqlite3.connect(path, isolation_level=None)) as holder,
        contextlib.closing(sqlite3.connect(path, isolation_level=None, timeout=0)) as waiter,
    ):
        holder.execute("BEGIN IMMEDIATE")
        with pytest.raises(DatabaseBusy), translated():
            waiter.execute("BEGIN IMMEDIATE")
        with pytest.raises(DatabaseError) as broken, translated():
            waiter.execute("SELECT * FROM absent")
    assert type(broken.value) is DatabaseError


@dataclass
class LockedTracker(StubTracker):
    """A stub tracker whose database is locked for the first *locked* refreshes."""

    locked: int = 0
    done: threading.Event = field(default_factory=threading.Event)

    def refresh(self) -> set[str]:
        live = super().refresh()
        if self.refreshed <= self.locked:
            raise DatabaseBusy("database is locked")
        self.done.set()
        return live


async def test_a_locked_database_postpones_the_refresh(monkeypatch: pytest.MonkeyPatch) -> None:
    """nixidae/nixidae#1814: a lock that a start or an import holds is no fault, until it lasts."""
    monkeypatch.setattr(instance, "LIVENESS_RETRY", 0.01)
    monkeypatch.setattr(instance, "LIVENESS_BUSY_LIMIT", 3)
    tracker = LockedTracker(live={A}, locked=3)
    dirty = DirtyFlag()
    dirty.set()
    # An hour between refreshes: only the retry can reach the fourth one.
    with capture_logs() as logs:
        async with anyio.create_task_group() as tg:
            tg.start_soon(Server._liveness_tick, PassesOnly(), LivenessWatch(tracker), 3600.0, dirty)  # type: ignore[arg-type]  # no server state
            refreshed = await anyio.to_thread.run_sync(tracker.done.wait, 10)
            tg.cancel_scope.cancel()
    assert refreshed, "no refresh once the lock was free"
    said = [(entry["log_level"], entry["attempts"]) for entry in logs if entry["event"] == "gc_liveness_check_locked"]
    assert said == [("info", 1), ("info", 2), ("error", 3)]
    assert not [entry for entry in logs if entry["event"] == "gc_liveness_check_failed"]
