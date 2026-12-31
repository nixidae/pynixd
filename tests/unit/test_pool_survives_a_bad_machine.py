"""One machine that proves less than its pool predicts costs that machine, not the pool. nixidae/nixidae#2170."""

from __future__ import annotations

import contextlib
import itertools
import os
from typing import TYPE_CHECKING

import anyio
import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd.config import PynixdSettings
from pynixd.context import PynixdContext
from pynixd.provisioning.decide import Pool
from pynixd.provisioning.proof import PoolProof
from pynixd.provisioning.provider import MachineState
from pynixd.scheduler import Scheduler
from pynixd_store.create_store import open_local_store
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.store_layout import StoreLayout
from tests.functional.mock_store import MockStore
from tests.unit.test_provisioner import _Provider, _World

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    from nix_daemon_protocol.ids import BuildId
    from pynixd.build_queue import QueuedBuild

ARM = "aarch64-linux"
KVM = {"requiredSystemFeatures": "kvm"}
HEARTBEAT = 30.0
EXPIRY = 600.0


class _Pool:
    """A pool `arm` that names `kvm`, whose machines join with what each test says they proved."""

    def __init__(self, world: _World, placed: dict[BuildId, StoreId]) -> None:
        self.world = world
        self.placed = placed
        self._requests = itertools.count(100)

    def _request(self) -> int:
        """A request of its own: when one build of a request fails, the others it alone wanted are cancelled."""
        return next(self._requests)

    @property
    def launches(self) -> int:
        return self.world.provider.launches

    def booting(self) -> list[str]:
        joined = {str(store_id) for store_id in self.world.scheduler.ctx.stores}
        return [
            provider_id
            for provider_id, machine in self.world.provider.machines_.items()
            if machine.state is not MachineState.ENDED
            and f"provisioned-{machine.tags['pynixd-instance']}" not in joined
        ]

    async def join(self, features: set[str], provider_id: str | None = None, system: str = ARM) -> StoreId:
        """Register a booting machine, and give the scheduler its store as the acceptor does."""
        world = self.world
        joined = await world.provisioner.join(world.ticket(provider_id or self.booting()[0]).token)
        assert joined is not None
        store = MockStore(joined.store_id, feature_matrix={system: features})
        store.pool = joined.pool
        world.scheduler.ctx.stores[joined.store_id] = store  # type: ignore[index]  # the acceptor's add, by hand
        world.scheduler.on_store_added(store)
        await self.turn()
        return joined.store_id

    async def turn(self) -> None:
        """A scheduling pass, then the step it wakes."""
        await self.world.scheduler.schedule()
        await self.world.provisioner.step()
        await self.world.scheduler.schedule()

    async def later(self, seconds: float) -> None:
        self.world.now += seconds
        await self.turn()

    async def kvm(self, name: str) -> QueuedBuild:
        build = await self.world.want(name, 600, KVM, request_id=self._request())
        await self.turn()
        return build

    async def plain(self, name: str) -> QueuedBuild:
        return await self.world.want(name, 600, request_id=self._request())

    async def narrowed(self) -> QueuedBuild:
        """Two machines in a row prove no `kvm`; the build that waited for them."""
        build = await self.kvm("first")
        await self.join(set())
        await self.later(HEARTBEAT + 1)
        await self.join(set())
        return build


@pytest.fixture
async def pool(tmp_path: Path) -> AsyncIterator[_Pool]:
    async with _pool(tmp_path) as made:
        yield made


@contextlib.asynccontextmanager
async def _pool(
    tmp_path: Path, mandatory_features: list[str] | None = None, *, single_use: bool = False
) -> AsyncIterator[_Pool]:
    layout = StoreLayout.chroot(tmp_path)
    os.close(open_local_store(layout, {}, "2.35.0"))
    db = await LocalStoreDB.open(layout)
    ctx = PynixdContext(
        settings=PynixdSettings(),
        _stores={LOCAL_STORE_ID: MockStore("local", feature_matrix={"x86_64-linux": set()})},
    )
    ctx.scheduler = scheduler = Scheduler(ctx)
    placed: dict[BuildId, StoreId] = {}
    scheduler.placer.spawn = lambda build, store: placed.__setitem__(build.build_id, store.store_id)
    async with db:
        world = _World(
            db,
            scheduler,
            _Provider(),
            features=["kvm"],
            mandatory_features=mandatory_features,
            single_use=single_use,
        )

        async def remove(store_id: StoreId, _drain_timeout: float) -> None:
            world.removed.append(store_id)
            with contextlib.suppress(KeyError):  # the machine never joined
                del scheduler.ctx.stores[store_id]  # type: ignore[attr-defined]  # as the server's remove_store

        world.provisioner._remove_store = remove
        world.provisioner.attach()
        yield _Pool(world, placed)


async def test_one_bad_machine_is_replaced_and_the_build_runs_on_the_next(pool: _Pool) -> None:
    build = await pool.kvm("a")
    bad = await pool.join(set())
    assert not build.answer.done(), "one machine speaks for itself, not for its pool"
    assert pool.world.removed == [bad], "a machine the waiting build cannot use gives its place to another"
    assert pool.launches == 1, "the same kind of machine is not launched again at once"

    await pool.later(HEARTBEAT + 1)
    assert pool.launches == 2
    good = await pool.join({"kvm"})
    assert pool.placed == {build.build_id: good}


async def test_a_pool_whose_machines_lacked_a_feature_tries_again_later(pool: _Pool) -> None:
    """Nothing launches for a feature the pool does not predict, so no machine could prove it back."""
    first = await pool.narrowed()
    assert first.answer.done(), "two machines in a row: the build does not wait for a third"
    error = first.answer.result().result.error_msg
    assert "missing system features" in error, "Nix's own reason stays"
    assert "Pool 'arm' names {kvm}, but the last 2 machines" in error
    assert "again in 600 s" in error

    await pool.later(EXPIRY + 1)
    build = await pool.kvm("b")
    assert not build.answer.done()
    await pool.later(HEARTBEAT + 1)
    good = await pool.join({"kvm"})
    assert pool.placed == {build.build_id: good}


async def test_a_machine_kept_for_plain_builds_does_not_hold_the_next_try(pool: _Pool) -> None:
    """Its free slots are none for a `kvm` build: counted, they would keep that build waiting forever."""
    await pool.narrowed()
    [kept] = [s for s in pool.world.scheduler.ctx.stores if s != LOCAL_STORE_ID]
    plain = await pool.plain("p")
    assert pool.placed == {plain.build_id: kept}

    before = pool.launches
    await pool.later(EXPIRY + 1)
    await pool.kvm("b")
    await pool.later(HEARTBEAT + 1)
    assert pool.launches == before + 1


async def test_a_waiting_fetch_only_a_pool_takes_launches_its_machine(pool: _Pool) -> None:
    """nixpkgs' `fetchurl` sets `preferLocalBuild`, and no local store here takes the build. nixidae/nixidae#2149."""
    build = await pool.world.want("fetch", 600, {**KVM, "preferLocalBuild": "1"})
    assert not build.answer.done()
    await pool.turn()
    assert pool.launches == 1


async def test_a_bad_machine_no_waiting_build_minds_keeps_its_builds(pool: _Pool) -> None:
    """A pool that names one feature too many still builds: replacing its machines would gain nothing."""
    build = await pool.plain("p")
    await pool.turn()
    kept = await pool.join(set())
    assert pool.placed == {build.build_id: kept}
    assert pool.world.removed == []


async def test_a_bad_machine_ends_only_after_its_build(pool: _Pool) -> None:
    plain = await pool.plain("p")
    await pool.turn()
    bad = await pool.join(set())
    plain.assigned_store_id = bad
    plain.worker = anyio.CancelScope()
    await pool.kvm("k")
    assert pool.launches == 2, "its replacement starts while it still builds"
    assert pool.world.removed == []

    await pool.world.scheduler.queue.fail(plain.build_id, "the test ends it")
    plain.worker = None
    await pool.turn()
    assert pool.world.removed == [bad]


async def test_bad_machines_launched_together_count_once(pool: _Pool) -> None:
    """One loaded host spoils both: that is no second opinion on the pool, and it doubles no wait."""
    first, second = await pool.kvm("a"), await pool.kvm("b")
    assert pool.launches == 2
    one, two = pool.booting()
    await pool.join(set(), one)
    pool.world.now += 1
    await pool.join(set(), two)
    assert not first.answer.done()
    assert not second.answer.done()
    assert len(pool.world.removed) == 2

    await pool.later(HEARTBEAT + 1)
    assert pool.launches == 4, "one wait of 30 s, not two"


def test_a_live_machine_that_proves_the_feature_holds_the_prediction() -> None:
    proof = PoolProof(Pool("arm", frozenset({ARM}), features=frozenset({"kvm"})))
    good = StoreId("good")
    proof.joined(good, {ARM: {"kvm"}}, launched_at=0, now=10)
    for n in range(1, 4):
        proof.joined(StoreId(f"bad-{n}"), {ARM: set()}, launched_at=n * 100, now=n * 100 + 10)
        assert proof.pool(n * 100 + 10).features == {"kvm"}, "the good machine still runs"

    proof.left(good)
    proof.joined(StoreId("bad-4"), {ARM: set()}, launched_at=400, now=410)
    assert proof.pool(410).features == frozenset()
    assert proof.next_change(410) == 1010
    assert proof.pool(1010).features == {"kvm"}


async def test_a_single_use_pool_survives_a_machine_that_proves_nothing(tmp_path: Path) -> None:
    """The issue's own shape: one pod of a burst joins with neither its system nor its mandatory feature."""
    async with _pool(tmp_path, ["kvm"], single_use=True) as pool:
        builds = [await pool.kvm(name) for name in ("a", "b")]
        one, two = pool.booting()
        await pool.join(set(), one, system="x86_64-linux")
        good = await pool.join({"kvm"}, two)
        assert not any(build.answer.done() for build in builds)
        assert good in pool.placed.values()

        await pool.later(HEARTBEAT + 1)
        assert not any(build.answer.done() for build in builds)
        assert pool.world.provisioner.pools[0].systems == {ARM}
