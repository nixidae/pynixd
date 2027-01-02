"""The watermark drive: one collector run, then more only after the cold tier covers. nixidae/nixidae#1600."""

from __future__ import annotations

import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest
import structlog.testing

from pynixd.cold_queue import UploadQueue
from pynixd.gc import ColdWindow, Collector, store_usage
from pynixd.gc_activity import GCActivity, GCRecent
from pynixd.instance import Server
from pynixd.store.abilities import PolicyGcStore
from pynixd_store.gc import GarbagePlanner, pressure_usage
from pynixd_store.local_store_db import DatabaseError
from tests._conftest.policy_gc import planner_over_layout

if TYPE_CHECKING:
    from collections.abc import AsyncIterator


class FakeDrive:
    """A drive reduced to pressure readings, run outcomes and cover waits."""

    def __init__(
        self, *, pressured: list[bool], freed: list[int], covers: list[bool] | None = None, cap: int = 20
    ) -> None:
        self.ctx = SimpleNamespace(settings=SimpleNamespace(gc_drive_max_runs=cap))
        self.cold_uploader = None if covers is None else object()
        self.draining = False
        self.drains_in_run = 0
        """The run in which a drain begins."""
        self._pressured = pressured
        self._freed = freed
        self._covers = covers or []
        self.runs = 0
        self.waits = 0

    async def _over_gc_target(self) -> bool:
        return self._pressured.pop(0)

    async def _gc_pass(self, reason: str) -> Any | None:
        assert reason == "watermark"
        self.runs += 1
        self.draining = self.draining or self.runs == self.drains_in_run
        count = self._freed.pop(0)
        if count < 0:
            return None
        return SimpleNamespace(store_paths={f"path-{self.runs}-{i}" for i in range(count)})

    async def _wait_for_cover(self, uploader: object) -> bool:
        assert uploader is self.cold_uploader
        self.waits += 1
        return self._covers.pop(0)


async def _drive(fake: FakeDrive) -> bool:
    return await Server._drive_to_target(cast(Server, fake))


async def test_a_disk_under_the_target_runs_nothing() -> None:
    fake = FakeDrive(pressured=[False], freed=[])
    assert await _drive(fake)
    assert fake.runs == 0


async def test_one_run_that_reaches_the_target_ends_the_drive() -> None:
    fake = FakeDrive(pressured=[True, False], freed=[10])
    assert await _drive(fake)
    assert fake.runs == 1


async def test_a_run_that_ends_over_the_target_ends_the_drive_without_a_tier() -> None:
    """The run already passed until it stalled: another run at once changes nothing."""
    fake = FakeDrive(pressured=[True, True], freed=[10])
    assert not await _drive(fake)
    assert fake.runs == 1


async def test_the_next_run_waits_for_the_tier_to_cover() -> None:
    fake = FakeDrive(pressured=[True, True, False], freed=[0, 10], covers=[True])
    assert await _drive(fake)
    assert (fake.runs, fake.waits) == (2, 1)


async def test_a_tier_with_nothing_to_cover_ends_the_drive() -> None:
    fake = FakeDrive(pressured=[True, True], freed=[10], covers=[False])
    assert not await _drive(fake)
    assert (fake.runs, fake.waits) == (1, 1)


async def test_drive_stops_at_the_cap() -> None:
    """Endless pressure and endless cover still end the drive."""
    fake = FakeDrive(pressured=[True] * 10, freed=[10] * 10, covers=[True] * 10, cap=3)
    assert not await _drive(fake)
    assert fake.runs == 3


async def test_a_drain_ends_the_drive_after_the_run_in_progress() -> None:
    """One drive went on for four runs beside the successor's, on the same paths, and held the drain for 131 s."""
    fake = FakeDrive(pressured=[True] * 10, freed=[10] * 10, covers=[True] * 10)
    fake.drains_in_run = 2
    assert not await _drive(fake)
    assert (fake.runs, fake.waits) == (2, 1)


async def test_a_drain_ends_the_wait_for_the_tier(monkeypatch: pytest.MonkeyPatch) -> None:
    async def cold_window(_self: Collector, _tier: object, _budget: int) -> ColdWindow:
        return ColdWindow(uncovered=["a", "b", "c", "d", "e", "f"], covered=3)

    monkeypatch.setattr(Collector, "cold_window", cold_window)
    monkeypatch.setattr(GarbagePlanner, "disk_usage", lambda _self: (90, 100))
    server = _over_its_target()
    uploads = 0

    class Uploader:
        tier = object()
        stopped = False

        def __init__(self) -> None:
            self.queue = UploadQueue()

        async def urge(self, paths: list[str]) -> set[str]:
            self.queue.add(paths)
            return self.queue.pending(paths)

        async def progress(self) -> None:
            nonlocal uploads
            uploads += 1
            work = self.queue.take()
            assert work is not None
            self.queue.covered(work.path)
            server.draining = True

    assert not await _wait(Uploader(), server)
    assert uploads == 1


@pytest.mark.parametrize(("covered", "expected"), [(4, True), (0, False)])
async def test_a_window_covered_since_the_last_pass_runs_the_next_at_once(
    monkeypatch: pytest.MonkeyPatch, covered: int, expected: bool
) -> None:
    """The uploader covered the whole window after the pass planned: nothing to wait for, but the next pass
    takes it. No later upload changes the store's state, so ending the drive here strands it. #1680."""

    async def cold_window(_self: Collector, _tier: object, _budget: int) -> ColdWindow:
        return ColdWindow(uncovered=[], covered=covered)

    monkeypatch.setattr(Collector, "cold_window", cold_window)
    monkeypatch.setattr(GarbagePlanner, "disk_usage", lambda _self: (90, 100))

    class Queue:
        def awaited(self, paths: set[str]) -> set[str]:
            return set(paths)

        def seen_covered(self, _paths: set[str]) -> int:
            return 0

    class Uploader:
        tier = object()
        stopped = False
        queue = Queue()

        async def urge(self, paths: list[str]) -> set[str]:
            assert paths == []
            return set()

    assert await _wait(Uploader()) is expected


@pytest.mark.parametrize("covers", [True, False])
async def test_a_drive_does_not_wait_for_a_path_the_bucket_keeps_refusing(
    monkeypatch: pytest.MonkeyPatch, *, covers: bool
) -> None:
    """One path that gets 429 each time held the drive, and with it every scheduled pass, while the disk filled."""

    async def cold_window(_self: Collector, _tier: object, _budget: int) -> ColdWindow:
        return ColdWindow(uncovered=["stuck", "fine"], covered=0)

    monkeypatch.setattr(Collector, "cold_window", cold_window)
    monkeypatch.setattr(GarbagePlanner, "disk_usage", lambda _self: (90, 100))

    class Uploader:
        tier = object()
        stopped = False

        def __init__(self) -> None:
            self.queue = UploadQueue()

        async def urge(self, paths: list[str]) -> set[str]:
            self.queue.add(paths)
            return self.queue.pending(paths)

        async def progress(self) -> None:
            work = self.queue.take()
            assert work is not None, "the drive waits for work that does not come"
            if work.path == "fine" and covers:
                self.queue.covered(work.path)
            else:
                self.queue.defer(work)

    assert await _wait(Uploader()) is covers


async def test_an_error_in_the_cold_window_ends_the_drive_and_not_the_daemon(monkeypatch: pytest.MonkeyPatch) -> None:
    """The window walks `/proc` and the temporary roots, outside of any pass."""

    async def cold_window(_self: Collector, _tier: object, _budget: int) -> ColdWindow:
        raise OSError(24, "Too many open files")

    monkeypatch.setattr(Collector, "cold_window", cold_window)
    monkeypatch.setattr(GarbagePlanner, "disk_usage", lambda _self: (90, 100))
    assert not await _wait(SimpleNamespace(tier=object()))


def _over_its_target() -> SimpleNamespace:
    """What the wait for the cold tier reads of a server whose store is over its target."""
    return SimpleNamespace(
        draining=False,
        ctx=SimpleNamespace(
            settings=SimpleNamespace(gc_high_watermark=0.9, gc_cold_ahead=None),
            local_store=_Planned(gc_target_usage=0.5),
        ),
    )


async def _wait(uploader: object, server: SimpleNamespace | None = None) -> bool:
    return await Server._wait_for_cover(cast(Server, server or _over_its_target()), cast("Any", uploader))


class _Polled(Exception):
    """Ends the watch loop after its last poll."""


@pytest.mark.parametrize("target", [0.65, 0.75])
async def test_a_stalled_drive_starts_no_other_until_the_store_changes(
    monkeypatch: pytest.MonkeyPatch, target: float
) -> None:
    """Each run deletes paths and frees nothing on disk: the watch holds the state the drive left.

    A target that is not under the watermark ends a drive before it starts, so the watch says so once.
    """
    states = iter([(1, 10, 0), (1, 9, 0), (1, 9, 0), (1, 9, 0), (1, 9, 0), (2, 10, 0), (2, 9, 0)])

    async def store_state(_self: Collector) -> tuple[int, ...]:
        return next(states)

    monkeypatch.setattr(Collector, "store_state", store_state)

    class Watch:
        def __init__(self) -> None:
            self.ctx = SimpleNamespace(
                settings=SimpleNamespace(
                    gc_interval=10**9, gc_poll_interval=0, gc_high_watermark=0.75, gc_drive_max_runs=20
                ),
                local_store=SimpleNamespace(gc_target_usage=target, gc_min_life=None, gc_waits_for=None),
                gc_activity=GCActivity(),
            )
            self.polls = 5
            self.drives = 0

        async def _checkpoint_wal(self) -> bool:
            return True

        async def _over_watermark(self) -> bool:
            if self.polls == 0:
                raise _Polled
            self.polls -= 1
            return True

        @asynccontextmanager
        async def _singleton_pass(self) -> AsyncIterator[None]:
            yield

        async def _drive_to_target(self) -> bool:
            self.drives += 1
            return False

        def _waits_for_age(self, until: float) -> bool:
            return Server._waits_for_age(cast(Server, self), until)

    watch = Watch()
    with pytest.raises(_Polled), structlog.testing.capture_logs() as logs:
        await Server._gc_tick(cast(Server, watch))
    assert sum(entry["event"] == "gc_target_over_watermark" for entry in logs) == int(target >= 0.75)
    # Polls 1 and 5 drive; 2-4 read the state drive 1 left. Poll 5 reads a new path.
    assert watch.drives == 2


async def test_a_full_store_that_does_not_change_is_collected_once_its_roots_are_known() -> None:
    """A drive refused meanwhile would leave the store's state as one that it tried, and no drive would follow."""
    local = SimpleNamespace(gc_target_usage=0.5, gc_min_life=None, gc_waits_for="the objects")

    class Watch:
        def __init__(self) -> None:
            self.ctx = SimpleNamespace(
                settings=SimpleNamespace(gc_interval=0, gc_poll_interval=0, gc_high_watermark=0.75),
                local_store=local,
                gc_activity=GCActivity(),
            )
            self.polls = 0
            self.passes: list[str] = []

        async def _checkpoint_wal(self) -> bool:
            self.polls += 1
            assert sum(one["event"] == "gc_waits" and one["waits_for"] == "the objects" for one in logs) == min(
                self.polls - 1, 3
            )
            if self.polls == 4:
                local.gc_waits_for = None
            return False

        async def _over_watermark(self) -> bool:
            assert local.gc_waits_for is None, "the watch looked at the store while its roots were not known"
            if self.polls == 5:
                raise _Polled
            return False

        @asynccontextmanager
        async def _singleton_pass(self) -> AsyncIterator[None]:
            yield

        async def _gc_pass(self, reason: str) -> None:
            self.passes.append(reason)

    watch = Watch()
    with pytest.raises(_Polled), structlog.testing.capture_logs() as logs:
        await Server._gc_tick(cast(Server, watch))
    assert watch.polls == 5
    assert watch.passes == ["scheduled"]


@pytest.mark.parametrize(
    ("recent", "used", "until", "waits"),
    [
        (GCRecent(paths=3, bytes=30), 80, 60, True),
        (GCRecent(paths=3, bytes=30), 80, -1, False),
        (GCRecent(paths=3, bytes=30), 96, 60, False),
        (None, 80, 60, False),
    ],
    ids=["young paths left", "they had time to age", "a full disk", "another reason"],
)
def test_a_drive_that_the_minimum_life_ended_waits_for_paths_to_age(
    recent: GCRecent | None, used: int, until: float, waits: bool
) -> None:
    """The store changes all the time, and each drive plans it whole: on dynhetz a plan with its count took 6 minutes."""
    activity = GCActivity()
    activity.recent = recent
    activity.measured((used, 100))
    server = SimpleNamespace(
        ctx=SimpleNamespace(gc_activity=activity, local_store=SimpleNamespace(gc_full_usage=0.95)),
    )
    assert Server._waits_for_age(cast(Server, server), time.monotonic() + until) is waits


def test_pressure_counts_only_bavail_as_free(monkeypatch: pytest.MonkeyPatch) -> None:
    """Root-reserved blocks are pressure: `bfree` says 0.6, `df` says 0.9. Issue #11."""
    monkeypatch.setattr(
        "os.statvfs",
        lambda _path: SimpleNamespace(f_blocks=100, f_bfree=40, f_bavail=10, f_frsize=1024),
    )
    used, total = pressure_usage("/store")
    assert (used, total) == (90 * 1024, 100 * 1024)


@dataclass
@PolicyGcStore.register
class _Planned:
    """A store PolicyGC plans over, with a layout and no database."""

    garbage_planner = planner_over_layout

    layout: Any = None
    db: None = None
    gc_target_usage: float | None = None


async def test_disk_usage_reads_the_store_filesystem(monkeypatch: pytest.MonkeyPatch) -> None:
    """`store_usage` gauges the store dir, `bavail`-based. Issue #11."""
    seen: list[str] = []

    def fake_statvfs(path: str) -> SimpleNamespace:
        seen.append(path)
        return SimpleNamespace(f_blocks=100, f_bfree=40, f_bavail=10, f_frsize=1)

    monkeypatch.setattr("os.statvfs", fake_statvfs)
    local = _Planned(layout=SimpleNamespace(real_store_dir="/store"))
    assert await store_usage(cast("Any", local)) == (90, 100)
    assert seen == ["/store"]


async def test_a_file_system_without_a_size_has_no_usage(monkeypatch: pytest.MonkeyPatch) -> None:
    """Some network and FUSE file systems answer zero blocks: a fraction of them divides by zero."""
    monkeypatch.setattr("os.statvfs", lambda _path: SimpleNamespace(f_blocks=0, f_bfree=0, f_bavail=0, f_frsize=4096))
    local = _Planned(layout=SimpleNamespace(real_store_dir="/store"))
    assert await store_usage(cast("Any", local)) is None


async def test_a_database_that_does_not_answer_the_watch_ends_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    """The watch asks for the store's state outside every pass: an error there left the loop and ended the daemon."""

    class Database:
        async def fetchone(self, _sql: str) -> None:
            raise DatabaseError("server closed the connection unexpectedly")

    monkeypatch.setattr(GarbagePlanner, "plan_database", lambda _self: Database())
    ctx = SimpleNamespace(local_store=_Planned())
    assert await Collector(cast("Any", ctx)).store_state() is None


async def test_drive_reads_the_target_not_the_watermark(monkeypatch: pytest.MonkeyPatch) -> None:
    readings = iter([(88, 100), (74, 100), (70, 100)])
    monkeypatch.setattr(GarbagePlanner, "disk_usage", lambda _self: next(readings))

    class Drive(FakeDrive):
        async def _over_gc_target(self) -> bool:
            return await Server._over_gc_target(cast(Server, self))

        async def _over_watermark(self) -> bool:
            raise AssertionError("an active drive must use the target")

    fake = Drive(pressured=[], freed=[10, 10], covers=[True])
    fake.ctx.local_store = _Planned(gc_target_usage=0.7)
    await _drive(fake)
    assert (fake.runs, fake.waits) == (2, 1)


async def test_drive_without_a_target_uses_the_watermark() -> None:
    async def over() -> bool:
        return True

    fake = SimpleNamespace(ctx=SimpleNamespace(local_store=SimpleNamespace(gc_target_usage=None)), _over_watermark=over)
    assert await Server._over_gc_target(cast(Server, fake))
