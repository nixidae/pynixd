"""A build that waits for its own actions lends them its slot (nixidae/nixidae#1599)."""

from __future__ import annotations

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd.build_queue import BuildQueue, QueuedBuild
from pynixd.config import PressureSettings
from pynixd.pressure import BuildLimit
from pynixd.serde import BasicDerivation, BuildDerivationRequest, BuildMode, StorePath
from tests._conftest.placement import FakeStore, FixedRanking, Spawned, fake_placer

OUTER = [StorePath(f"/nix/store/{'0' * 31}{n}-outer.drv") for n in range(2)]


async def _add(queue: BuildQueue, drv: StorePath, *, slot_of: StorePath | None = None) -> QueuedBuild:
    request = BuildDerivationRequest(
        drv_path=drv,
        derivation=BasicDerivation(platform="x86_64-linux", builder="/bin/sh"),
        build_mode=BuildMode.NORMAL,
    )
    build_id, _ = await queue.enqueue(request)
    build = queue.by_id[build_id]
    build.slot_of = slot_of
    return build


class _Full:
    """A local store of two slots, which two outer builds fill."""

    def __init__(self) -> None:
        self.queue = BuildQueue()
        self.local = FakeStore(LOCAL_STORE_ID)
        self.local.build_limit = BuildLimit("local", 2, PressureSettings())
        self.spawned = Spawned()
        self.placer = fake_placer(self.queue, FixedRanking.of(self.local), self.spawned, local=self.local)

    async def place(self, *builds: QueuedBuild) -> list[StoreId]:
        """The stores that took *builds*, in one pass."""
        self.spawned.stores.clear()
        running = sum(build.assigned_store_id == LOCAL_STORE_ID for build in self.queue.building)
        await self.placer.assign(list(builds), {LOCAL_STORE_ID: running})
        return list(self.spawned.stores)

    async def fill(self) -> None:
        outers = [await _add(self.queue, drv) for drv in OUTER]
        assert await self.place(*outers) == [LOCAL_STORE_ID] * 2


def _action(n: int) -> StorePath:
    return StorePath(f"/nix/store/{'1' * 31}{n}-action.drv")


async def test_a_build_of_nobody_waits_for_a_slot() -> None:
    full = _Full()
    await full.fill()
    assert await full.place(await _add(full.queue, _action(0))) == []


async def test_an_action_runs_in_the_slot_of_the_build_that_waits_for_it() -> None:
    full = _Full()
    await full.fill()
    assert await full.place(await _add(full.queue, _action(0), slot_of=OUTER[0])) == [LOCAL_STORE_ID]


async def test_a_slot_is_lent_once() -> None:
    full = _Full()
    await full.fill()
    actions = [await _add(full.queue, _action(n), slot_of=OUTER[0]) for n in range(2)]
    assert await full.place(*actions) == [LOCAL_STORE_ID]
    assert await full.place(actions[1]) == []


async def test_each_outer_build_gets_one() -> None:
    full = _Full()
    await full.fill()
    actions = [await _add(full.queue, _action(n), slot_of=outer) for n, outer in enumerate(OUTER)]
    assert await full.place(actions[0]) == [LOCAL_STORE_ID]
    assert await full.place(actions[1]) == [LOCAL_STORE_ID]


async def test_an_outer_build_that_ended_lends_nothing() -> None:
    full = _Full()
    await full.fill()
    assert await full.place(await _add(full.queue, _action(0), slot_of=_action(9))) == []
