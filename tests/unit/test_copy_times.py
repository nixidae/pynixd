"""Where the time of a build's inputs goes: `docs/design/link-speed.md`. nixidae/nixidae#2492."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

import anyio
import pytest

from pynixd import builders
from pynixd.build_queue import BuildQueue
from pynixd.builders import InputTimes, RemoteBuild
from pynixd.exceptions import BackendError
from pynixd.store import transfer
from pynixd.store.transfer import CopyTimes, Flights, stream_paths_store_to_store
from pynixd_store.store_path import StorePath
from tests._conftest.execution import FakeConn, FakeLocal, fake_executor, queued
from tests._conftest.placement import FakeStore
from tests.unit import test_builder_holds_inputs as holds_inputs

if TYPE_CHECKING:
    from collections.abc import Iterable

    from nix_daemon_protocol.ids import StoreId
    from nix_daemon_protocol.valid_path_info import ValidPathInfo

MB = 1_000_000
INPUT = StorePath("/nix/store/00000000000000000000000000000001-input")
OTHER = StorePath("/nix/store/00000000000000000000000000000002-other")
FETCH, IMPORT, SEND = 60.0, 44.0, 1.0
"""Seconds of each part, on a clock that only the fakes move: a busy machine changes nothing here."""


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def monotonic(self) -> float:
        return self.now


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> Clock:
    clock = Clock()
    monkeypatch.setattr(transfer, "time", clock)
    monkeypatch.setattr(builders, "time", clock)
    return clock


def _info(path: StorePath, size: int = 27 * MB) -> ValidPathInfo:
    info = holds_inputs._info(str(path))
    info.info.nar_size = size
    return info


class End:
    """One end of a copy: it holds *infos*. With *downloads*, to substitute takes :data:`FETCH` seconds."""

    def __init__(self, store_id: str, infos: Iterable[ValidPathInfo] = (), *, downloads: Clock | None = None) -> None:
        self.store_id = store_id
        self.infos = list(infos)
        self.downloads = downloads

    async def query_closure_with_info(self, paths: Iterable[StorePath]) -> list[ValidPathInfo]:
        wanted = set(paths)
        return [info for info in self.infos if info.path in wanted]

    async def query_valid_paths(self, paths: Iterable[StorePath], *, substitute: bool = False) -> set[StorePath]:
        if substitute and self.downloads is not None:
            self.downloads.now += FETCH
        return set(paths) & {info.path for info in self.infos}

    def remember_copied(self, infos: list[ValidPathInfo]) -> None:
        self.infos += infos


@pytest.fixture
def sends(monkeypatch: pytest.MonkeyPatch, clock: Clock) -> dict[str, Any]:
    """No bytes: a run takes :data:`SEND` seconds, and the first ``refused`` runs raise ``error``."""
    how: dict[str, Any] = {"refused": 0, "error": BackendError("gone")}

    async def send(_src: object, _dst: object, _run: object, _cancel: object) -> None:
        await anyio.wait_all_tasks_blocked()
        clock.now += SEND
        if how["refused"]:
            how["refused"] -= 1
            raise how["error"]

    monkeypatch.setattr(transfer, "_send_nars", send)
    return how


async def _copy(src: End, dst: End, *paths: StorePath, flights: Flights | None = None) -> tuple[int, CopyTimes]:
    times = CopyTimes()
    moved = await stream_paths_store_to_store(
        cast("Any", src), cast("Any", dst), paths, substitute=True, flights=flights, times=times
    )
    return moved, times


async def test_what_the_builder_downloads_is_not_in_the_sending(sends: dict[str, Any], clock: Clock) -> None:
    del sends
    moved, times = await _copy(End("local", [_info(INPUT)]), End("far", downloads=clock), INPUT)

    assert moved == 27 * MB
    assert (times.fetch, times.send, times.wait) == (FETCH, SEND, 0.0)


async def test_a_copy_that_sends_nothing_has_no_send_time(sends: dict[str, Any]) -> None:
    del sends
    moved, times = await _copy(End("local", [_info(INPUT)]), End("far", [_info(INPUT)]), INPUT)

    assert (moved, times.send) == (0, None)


async def test_a_send_that_fails_has_no_time(sends: dict[str, Any]) -> None:
    sends["refused"] = 1
    times = CopyTimes()
    with pytest.raises(BackendError):
        await stream_paths_store_to_store(
            cast("Any", End("local", [_info(INPUT)])), cast("Any", End("far")), [INPUT], times=times
        )

    assert times.send is None


async def test_the_round_that_worked_gives_the_time(sends: dict[str, Any]) -> None:
    """The builder says that it holds a path, then refuses it: the copy sends again (nixidae/nixidae#887)."""
    sends.update(refused=1, error=BackendError(f"path '{OTHER}' is not valid"))
    source = End("local", [_info(INPUT), _info(OTHER)])
    moved, times = await _copy(source, End("far", [_info(OTHER)]), INPUT, OTHER)

    assert moved == 2 * 27 * MB
    assert times.send == SEND


async def test_a_path_another_copy_sends_is_a_wait(sends: dict[str, Any]) -> None:
    del sends
    source, far, flights = End("local", [_info(INPUT)]), End("far"), Flights()
    results: list[tuple[int, CopyTimes]] = []

    async def copy() -> None:
        results.append(await _copy(source, far, INPUT, flights=flights))

    async with anyio.create_task_group() as tg:
        tg.start_soon(copy)
        tg.start_soon(copy)

    (moved, first), (waited, second) = sorted(results, key=lambda one: -one[0])
    assert (moved, waited) == (27 * MB, 0)
    assert (first.send, first.wait) == (SEND, 0.0)
    assert (second.send, second.wait) == (None, SEND)


async def test_a_delta_has_no_send_time(sends: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    del sends

    class Route:
        def takes(self, info: ValidPathInfo) -> bool:
            return info.path == INPUT

    async def delta(*_: object) -> None:
        await anyio.lowlevel.checkpoint()

    monkeypatch.setattr(transfer, "delta_route", lambda *_, **__: Route())
    monkeypatch.setattr(transfer, "_send_delta", delta)
    moved, times = await _copy(End("local", [_info(INPUT), _info(OTHER)]), End("far"), INPUT, OTHER)

    assert (moved, times.send) == (2 * 27 * MB, None)


class SlowBuilder(FakeStore):
    """It substitutes for :data:`FETCH` seconds, and finds nothing."""

    def __init__(self, store_id: StoreId, clock: Clock) -> None:
        super().__init__(store_id)
        self.clock = clock

    async def query_valid_paths(self, paths: Iterable[StorePath], *, substitute: bool = False) -> set[StorePath]:
        del paths
        self.clock.now += FETCH if substitute else 0
        return set()


class SlowImport:
    """A staging whose import takes :data:`IMPORT` seconds."""

    def __init__(self, view: FakeLocal, clock: Clock) -> None:
        self.view = view
        self.clock = clock

    async def held_elsewhere(self, paths: Iterable[StorePath]) -> dict[StoreId, set[StorePath]]:
        del paths
        return {}

    async def into_local(self, paths: Iterable[StorePath], target: object = None) -> set[StorePath]:
        del paths, target
        self.clock.now += IMPORT
        return set()


async def test_a_build_s_inputs_have_each_part(clock: Clock) -> None:
    queue = BuildQueue()
    store = SlowBuilder(cast("StoreId", "far"), clock)
    local = FakeLocal([_info(INPUT)])
    remote = cast("RemoteBuild[Any, Any]", fake_executor(queue, {store.store_id: store}, local=local).remote)
    build = await queued(queue, input_srcs=[str(INPUT)])
    times = InputTimes()

    await remote.prepare_build(build, store, FakeConn(), cast("Any", SlowImport(local, clock)), times)

    assert (times.copy.fetch, times.imported, times.copy.send) == (FETCH, IMPORT, None)
