"""Others on a machine that a client's rule rented: docs/design/build-routes.md, nixidae/nixidae#2410.

The real scheduler and the real provisioner, with a clock and a provider made for the test. The pool requires the
feature `big`, so an ordinary build may only be a guest there. No other store builds for the pool's system.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING, Any

import anyio
import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, RequestId, StoreId
from pynixd.allocator import NO_GUEST_ROOM, incapable_reason, steered_features
from pynixd.config import PynixdSettings
from pynixd.context import PynixdContext
from pynixd.pressure import BuildLimit
from pynixd.reach import ANYWHERE, Reach
from pynixd.scheduler import Scheduler
from pynixd.serde import BasicDerivation, BuildDerivationRequest, BuildMode, StorePath
from pynixd_store.create_store import open_local_store
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.store_layout import StoreLayout
from tests._conftest.placement import FakeBuild, FakeStore
from tests.functional.mock_store import MockStore
from tests.unit.test_local_build_slots import _options
from tests.unit.test_provisioner import _Provider, _World

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable
    from pathlib import Path

    from pynixd.build_queue import QueuedBuild
    from pynixd.builders import Builder

ARM = "aarch64-linux"
SHARED = Reach(frozenset(), ("arm",), not_here=True, share=True)
ALONE = Reach(frozenset(), ("arm",), not_here=True, share=False)
IDLE = 60
"""The pool's `idle_seconds`, in the settings of `_World`."""
PRESSURE_WAIT = 60


class World:
    def __init__(self, inner: _World, slots: int) -> None:
        self.inner = inner
        self.scheduler = inner.scheduler
        self.slots = slots
        self.names = 0
        self.scheduler.placer.spawn = self._spawn
        inner.provisioner.attach()

    def _spawn(self, build: QueuedBuild, store: Builder) -> None:
        del store
        build.worker = anyio.CancelScope()

    async def step(self, after: float = 0) -> None:
        self.inner.now += after
        await self.inner.provisioner.step()

    async def build(
        self,
        reach: Reach = ANYWHERE,
        features: str = "",
        mode: BuildMode = BuildMode.NORMAL,
        *,
        name: str = "b",
        local: bool = False,
    ) -> QueuedBuild:
        self.names += 1
        env = {"requiredSystemFeatures": features} if features else {}
        if local:
            env["preferLocalBuild"] = "1"
        request = BuildDerivationRequest(
            drv_path=StorePath(path=f"/nix/store/{self.names:032}-{name}.drv"),
            derivation=BasicDerivation(platform=ARM, builder="", env=env),
            build_mode=mode,
        )
        build_id, _ = await self.scheduler.queue.enqueue(
            request, from_goal_path=True, goal_request_id=RequestId(self.names), options=_options(4), reach=reach
        )
        await self.scheduler.schedule()
        return self.scheduler.queue.by_id[build_id]

    async def end(self, build: QueuedBuild) -> None:
        await self.scheduler.queue.fail(build.build_id, "the test ends it")
        build.worker = None
        await self.scheduler.schedule()

    async def machine(self) -> StoreId:
        """The machine that the last step launched joins, and a pass runs."""
        *_, launched = self.inner.provider.machines_.values()
        joined = await self.inner.provisioner.join(self.inner.ticket(launched.provider_id).token)
        assert joined is not None
        store = MockStore(joined.store_id, feature_matrix={ARM: {"big"}})
        store.pool, store.mandatory_features = joined.pool, joined.mandatory_features
        store.build_limit = BuildLimit(str(joined.store_id), self.slots, store.pressure_settings)
        self.scheduler.ctx.stores[store.store_id] = store  # type: ignore[index]  # the acceptor's add, by hand
        self.scheduler.on_store_added(store)
        await self.step()
        await self.scheduler.schedule()
        return store.store_id

    async def rented(self, reach: Reach = SHARED) -> tuple[StoreId, QueuedBuild]:
        """A machine that runs the build for which a rule rented it."""
        routed = await self.build(reach)
        await self.step()
        machine = await self.machine()
        assert routed.assigned_store_id == machine
        return machine, routed

    @property
    def launches(self) -> int:
        return self.inner.provider.launches


@pytest.fixture
async def opened(tmp_path: Path) -> AsyncIterator[Callable[..., World]]:
    layout = StoreLayout.chroot(tmp_path)
    os.close(open_local_store(layout, {}, "2.35.0"))
    db = await LocalStoreDB.open(layout)
    store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    ctx = PynixdContext(settings=PynixdSettings(), _stores={LOCAL_STORE_ID: store})
    ctx.scheduler = scheduler = Scheduler(ctx)

    def make(slots: int = 4, **pool: Any) -> World:  # Any: `_World`'s keywords
        return World(
            _World(db, scheduler, _Provider(), **{"mandatory_features": ["big"], "slots": slots, **pool}), slots
        )

    async with db:
        yield make


async def test_a_guest_runs_on_the_machine_while_it_is_up_and_starts_none(opened: Callable[..., World]) -> None:
    world = opened()
    machine, _ = await world.rented()
    guest = await world.build()
    assert (guest.assigned_store_id, guest.guest) == (machine, True)
    await world.step()
    assert world.launches == 1


async def test_without_a_rule_the_pool_keeps_its_machine_to_what_requires_its_feature(
    opened: Callable[..., World],
) -> None:
    world = opened()
    first = await world.build(features="big")
    await world.step()
    machine = await world.machine()
    assert first.assigned_store_id == machine
    assert (await world.build()).is_done, "no store takes it"


async def test_only_the_machine_that_a_rule_used_takes_guests(opened: Callable[..., World]) -> None:
    world = opened(1)
    await world.rented()
    other = await world.build(features="big")
    other.enqueued_at -= 61  # the pool's `pressure_wait`
    await world.step()
    second = await world.machine()
    assert other.assigned_store_id == second
    await world.end(other)
    assert (await world.build()).assigned_store_id is None


@pytest.mark.parametrize(
    ("features", "mode", "reach"),
    [
        ("kvm", BuildMode.NORMAL, ANYWHERE),
        ("", BuildMode.CHECK, ANYWHERE),
        ("", BuildMode.NORMAL, Reach(frozenset())),
        ("", BuildMode.NORMAL, Reach(frozenset({StoreId("mine")}))),
    ],
    ids=["another-feature", "check", "no-builders", "its-own-builders"],
)
async def test_who_is_no_guest(opened: Callable[..., World], features: str, mode: BuildMode, reach: Reach) -> None:
    world = opened()
    await world.rented()
    assert (await world.build(reach, features, mode)).assigned_store_id is None


@pytest.mark.parametrize(("features", "full"), [(set(), True), ({"kvm"}, False)], ids=["a-guest", "another-feature"])
async def test_a_full_machine_says_that_it_is_full(
    opened: Callable[..., World], features: set[str], *, full: bool
) -> None:
    """To a build that could be a guest there. To one that needs more than the machine has, it says that."""
    world = opened(slots=1)
    machine, _ = await world.rented()
    refused = await world.build(features=" ".join(features))
    store = world.scheduler.stores[machine]
    assert refused.assigned_store_id is None
    assert (incapable_reason(store, refused, features) == NO_GUEST_ROOM) is full


def test_a_guest_still_needs_a_pool_with_a_sandbox() -> None:
    machine = FakeStore(StoreId("m"), pool="arm", mandatory_features=frozenset({"big", "unsandboxed"}))
    guest = FakeBuild(guest_on=frozenset({machine.store_id}))
    assert steered_features(machine, guest, set()) == {"big"}


async def test_a_machine_for_one_build_takes_no_guest(opened: Callable[..., World]) -> None:
    world = opened(1, single_use=True)
    _, routed = await world.rented()
    await world.end(routed)
    assert (await world.build()).assigned_store_id is None


async def test_a_build_with_a_rule_goes_before_the_others(opened: Callable[..., World]) -> None:
    """The guest asked first, and the machine has one slot."""
    world = opened(slots=1)
    machine, first = await world.rented()
    other = await world.build(features="big")
    second = await world.build(SHARED)
    assert other.assigned_store_id is None
    assert second.assigned_store_id is None
    await world.end(first)
    assert second.assigned_store_id == machine
    assert other.assigned_store_id is None
    await world.end(second)
    assert other.assigned_store_id == machine


async def test_a_guest_does_not_keep_the_machine(opened: Callable[..., World]) -> None:
    world = opened()
    machine, routed = await world.rented()
    await world.end(routed)
    await world.step()
    await world.step(IDLE - 10)
    guest = await world.build()
    assert guest.assigned_store_id == machine

    wait = 0.0
    world.inner.now += 20
    wait = await world.inner.provisioner.step()
    assert world.inner.provider.terminated == [], "the machine ended under the guest"
    assert wait > 1, "the provisioner steps again and again while the guest runs"
    late = await world.build()
    assert late.assigned_store_id is None, "a guest started after the idle time"

    await world.end(guest)
    await world.step()
    assert len(world.inner.provider.terminated) == 1


async def test_a_build_that_requires_the_feature_keeps_it(opened: Callable[..., World]) -> None:
    """The control: it would have rented the machine itself."""
    world = opened()
    machine, routed = await world.rented()
    await world.end(routed)
    await world.step()
    await world.step(IDLE - 10)
    other = await world.build(features="big")
    assert (other.assigned_store_id, other.guest) == (machine, False)
    await world.step(20)
    await world.end(other)
    await world.step()
    assert world.inner.provider.terminated == []


async def test_a_build_that_wants_the_machine_alone_has_it_alone(opened: Callable[..., World]) -> None:
    world = opened()
    machine, routed = await world.rented(ALONE)
    others = [await world.build(), await world.build(features="big"), await world.build(SHARED)]
    assert [other.assigned_store_id for other in others] == [None, None, None]
    await world.step()
    assert world.launches == 2, "a build with a rule waits for the free slots of a machine that takes none"

    await world.end(routed)
    assert others[2].assigned_store_id == machine


async def test_it_waits_for_an_empty_machine_and_the_others_let_it_empty(opened: Callable[..., World]) -> None:
    world = opened()
    machine, routed = await world.rented()
    alone = await world.build(ALONE)
    assert alone.assigned_store_id is None
    later = await world.build(SHARED)
    assert later.assigned_store_id is None, "a stream of builds would keep it from the machine for ever"
    await world.step()
    assert world.launches == 2, "the machine that is up has free slots, and none for this one"
    await world.end(routed)
    assert alone.assigned_store_id == machine


async def test_the_name_of_a_build_does_not_keep_it_from_the_machine(opened: Callable[..., World]) -> None:
    """The queue is in the order of the names, and `zlib` is behind each of the others."""
    world = opened()
    machine, routed = await world.rented()
    alone = await world.build(ALONE, name="zlib")
    others = [await world.build(SHARED, name=f"a{n}") for n in range(3)]
    await world.end(routed)
    assert alone.assigned_store_id == machine
    assert [other.assigned_store_id for other in others] == [None, None, None]


@pytest.mark.parametrize(("reach", "slots"), [(SHARED, 1), (ALONE, 4)], ids=["shared", "alone"])
async def test_a_build_with_a_rule_waits_a_while_for_a_guest(
    opened: Callable[..., World], reach: Reach, slots: int
) -> None:
    """Else a client that builds one thing after the other rents a machine for each, as guests take the slot between."""
    world = opened(slots=slots)
    machine, first = await world.rented()
    await world.end(first)
    guest = await world.build()
    assert guest.guest
    second = await world.build(reach)
    await world.step()
    assert (second.assigned_store_id, world.launches) == (None, 1)
    await world.end(guest)
    assert second.assigned_store_id == machine


async def test_it_does_not_wait_for_a_long_guest(opened: Callable[..., World]) -> None:
    world = opened(slots=1)
    _, first = await world.rented()
    await world.end(first)
    await world.build()
    second = await world.build(SHARED)
    second.enqueued_at -= PRESSURE_WAIT + 1
    await world.step()
    assert world.launches == 2


async def test_one_guest_holds_back_one_build(opened: Callable[..., World]) -> None:
    world = opened(slots=1)
    _, first = await world.rented()
    await world.end(first)
    await world.build()
    await world.build(SHARED)
    await world.build(SHARED)
    await world.step()
    assert world.launches == 2


@pytest.mark.parametrize("rented_for", [SHARED, ALONE], ids=["a-rule-waits", "a-rule-has-it-alone"])
async def test_a_build_kept_off_the_machine_waits_as_for_a_full_one(
    opened: Callable[..., World], rented_for: Reach
) -> None:
    """It has the feature, so it may rent: after the pool's `pressure_wait`, and `preferLocalBuild` never."""
    world = opened()
    await world.rented(rented_for)
    if rented_for is SHARED:
        await world.build(ALONE)
    kept_off = await world.build(features="big")
    small = await world.build(features="big", local=True)
    assert (kept_off.assigned_store_id, small.assigned_store_id) == (None, None)
    placer = world.scheduler.placer
    assert {kept_off.build_id, small.build_id} <= placer.held_by_pressure
    assert not {kept_off.build_id, small.build_id} & placer.no_candidate


async def test_it_rents_after_the_wait(opened: Callable[..., World]) -> None:
    world = opened()
    await world.rented(ALONE)
    kept_off = await world.build(features="big")
    await world.step()
    assert world.launches == 1
    kept_off.enqueued_at -= PRESSURE_WAIT + 1
    await world.step()
    assert world.launches == 2


async def test_a_machine_that_drains_takes_no_guest_and_holds_none(opened: Callable[..., World]) -> None:
    world = opened()
    machine, _ = await world.rented()
    world.scheduler.stores[machine].draining = True
    assert (await world.build()).is_done, "it waits for the end of a machine that does not take it"


async def test_a_client_that_leaves_opens_the_machine_at_once(opened: Callable[..., World]) -> None:
    """The one that wanted it alone gives up its wait; the other one shares."""
    world = opened()
    machine, _ = await world.rented()
    build = await world.build(ALONE)
    await world.scheduler.queue.enqueue(
        build.request, from_goal_path=True, goal_request_id=RequestId(99), options=_options(4), reach=SHARED
    )
    passes: list[None] = []
    world.scheduler.queue.on_new_reach = lambda: passes.append(None)
    await world.scheduler.queue.release_build(build.build_id, RequestId(world.names))
    assert (build.share, len(passes)) == (True, 1)
    await world.scheduler.schedule()
    assert build.assigned_store_id == machine


async def test_the_clients_read_that_the_pool_is_full(opened: Callable[..., World]) -> None:
    """The machine has free slots, but the one that wants it alone keeps them."""
    world = opened(max_instances=1)
    await world.rented()
    waiting = [await world.build(ALONE), await world.build(SHARED)]
    await world.step()
    assert [build.told_wait is not None and "each one is at work" in build.told_wait for build in waiting] == [True] * 2


async def test_one_client_that_says_no_is_enough(opened: Callable[..., World]) -> None:
    world = opened()
    build = await world.build(SHARED)
    await world.scheduler.queue.enqueue(
        build.request, from_goal_path=True, goal_request_id=RequestId(99), options=_options(4), reach=ALONE
    )
    assert build.share is False


async def test_a_client_without_a_rule_that_joins_a_running_build_changes_nothing(opened: Callable[..., World]) -> None:
    world = opened()
    _, routed = await world.rented(ALONE)
    await world.scheduler.queue.enqueue(
        routed.request, from_goal_path=True, goal_request_id=RequestId(99), options=_options(4)
    )
    assert (await world.build(features="big")).assigned_store_id is None


async def test_the_state_shows_it(opened: Callable[..., World]) -> None:
    world = opened()
    await world.rented()
    await world.step()
    [row] = world.inner.provisioner.report()
    assert row.shares is True
