"""A local store whose `local_builder` is `None` builds nothing, and builds go to other stores.

That is the node of nixidae/nixidae#1845: a store with no builder of its own,
and remote builders over ssh-ng. `docs/design/store-interface.md`, "Capabilities".
"""

from __future__ import annotations

import functools
from types import SimpleNamespace
from typing import cast

import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, RequestId, StoreId
from pynixd.allocator import BuildAllocator, TelemetryStoreRanker
from pynixd.build_queue import BuildQueue
from pynixd.config import StoreRankingSettings
from pynixd.scheduler import Scheduler
from pynixd.serde import BasicDerivation, BuildDerivationRequest, BuildMode, StorePath
from tests._conftest.placement import FakeBuild, FakeStore, FixedRanking, Spawned, fake_placer

REMOTE = StoreId("sg1-n1")


async def _assign(
    *, remote: bool = True, env: dict[str, str] | None = None, build_mode: BuildMode = BuildMode.NORMAL
) -> tuple[Spawned, str]:
    """Place one build on a placer whose local store has no builder; *remote* puts a capable remote beside it."""
    queue = BuildQueue()
    build_id, future = await queue.enqueue(
        BuildDerivationRequest(
            drv_path=StorePath(path="/nix/store/00000000000000000000000000000001-trivial.drv"),
            derivation=BasicDerivation(platform="x86_64-linux", builder="/bin/sh", env=env or {}),
            build_mode=build_mode,
        ),
        from_goal_path=True,
        goal_request_id=RequestId(1),
    )
    builder = FakeStore(REMOTE)
    spawned = Spawned()
    placer = fake_placer(
        queue,
        FixedRanking.of(builder) if remote else FixedRanking.of(),
        spawned,
        stores={REMOTE: builder} if remote else {},
        local_builder=False,
    )
    await placer.assign([queue.by_id[build_id]], {})
    error = str(future.result().result.error_msg) if future.done() else ""
    return spawned, error


@pytest.mark.anyio
async def test_a_build_goes_to_a_remote() -> None:
    spawned, error = await _assign()

    assert spawned.stores == [REMOTE]
    assert error == ""


@pytest.mark.anyio
async def test_a_prefer_local_build_goes_to_a_remote() -> None:
    """A builder ranks the local store back in for `preferLocalBuild`; with no builder there is none to rank."""
    spawned, _ = await _assign(env={"preferLocalBuild": "1"})

    assert spawned.stores == [REMOTE]


@pytest.mark.anyio
async def test_a_build_no_remote_takes_fails_and_does_not_wait() -> None:
    spawned, error = await _assign(remote=False)

    assert spawned.stores == []
    assert "platform mismatch" in error
    assert "Current system: '\x1b[35;1mnone" in error


@pytest.mark.anyio
async def test_a_check_fails_although_a_remote_could_build_it() -> None:
    """A check acts on this store alone (`derivation-building-goal.cc:599`), so a remote never takes it."""
    spawned, error = await _assign(build_mode=BuildMode.CHECK)

    assert spawned.stores == []
    assert "platform mismatch" in error
    assert "Current system: '\x1b[35;1mnone" in error


def test_the_allocator_ranks_the_remotes_alone() -> None:
    stores = {REMOTE: FakeStore(REMOTE)}
    allocator = BuildAllocator(stores, None, TelemetryStoreRanker(StoreRankingSettings()))

    ranked = allocator.rank_stores(FakeBuild(), {})

    assert [candidate.store_id for candidate in ranked] == [REMOTE]


def test_the_scheduler_places_nothing_on_a_store_with_no_builder() -> None:
    """A store can speak the worker protocol (`daemon_client`) and still build nothing (`local_builder`)."""
    local = FakeStore(LOCAL_STORE_ID)
    local.local_builder = None
    remote = FakeStore(REMOTE)
    scheduler = SimpleNamespace(
        ctx=SimpleNamespace(stores={LOCAL_STORE_ID: local, REMOTE: remote}, started=lambda store: True),
        _builders={},
        local_builder=None,
    )
    scheduler.builder_for = functools.partial(Scheduler.builder_for, cast("Scheduler", scheduler))

    builders = Scheduler.stores.__get__(cast("Scheduler", scheduler))
    assert builders.keys() == {REMOTE}
    assert builders[REMOTE].store is remote
