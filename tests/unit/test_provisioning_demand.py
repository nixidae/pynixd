"""The waiting builds a provisioner launches for. nixidae/nixidae#1198."""

from __future__ import annotations

import dataclasses
import functools

import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, RequestId, StoreId
from pynixd import state as state_collector
from pynixd.build_queue import QueuedBuild
from pynixd.command_options import PynixdOption
from pynixd.config import ProvisioningPoolSettings, ProvisioningSettings, PynixdSettings
from pynixd.connection import ClientConn
from pynixd.context import PynixdContext
from pynixd.provisioning.decide import Pool, Want
from pynixd.provisioning.demand import counts, counts_without_store, launchable, wants
from pynixd.scheduler import Scheduler
from pynixd.serde import BasicDerivation, BuildDerivationRequest, BuildMode, BuildResultStatus, StorePath
from pynixd.session_builders import SessionBuilderError, SessionBuilders
from pynixd.wire import BytesWriter
from tests._conftest.client_options import set_options
from tests.functional.mock_store import MockStore
from tests.unit.test_local_build_slots import _options


def _scheduler() -> tuple[Scheduler, MockStore]:
    store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    ctx = PynixdContext(settings=PynixdSettings(), _stores={LOCAL_STORE_ID: store})
    ctx.scheduler = scheduler = Scheduler(ctx)
    return scheduler, store


async def _enqueue(scheduler: Scheduler, name: str, platform: str, **env: str) -> QueuedBuild:
    request = BuildDerivationRequest(
        drv_path=StorePath(path=f"/nix/store/0000000000000000000000000000000{name}-{name}.drv"),
        derivation=BasicDerivation(platform=platform, builder="", env=env),
        build_mode=BuildMode.NORMAL,
    )
    build_id, _ = await scheduler.queue.enqueue(
        request, from_goal_path=True, goal_request_id=RequestId(7), options=_options(4)
    )
    return scheduler.queue.by_id[build_id]


def _waiting(scheduler: Scheduler) -> list[Want]:
    """As :meth:`Provisioner.step` asks."""
    busy = scheduler.held_by_pressure - scheduler.no_candidate
    held = scheduler.no_candidate | busy
    return wants((build for build in scheduler.queue.queue if build.build_id in held), busy)


async def test_a_build_for_a_platform_no_store_has_waits_for_a_store() -> None:
    scheduler, _ = _scheduler()
    scheduler.add_dynamic_feature("aarch64-linux", "big")
    await _enqueue(scheduler, "1", "aarch64-linux", requiredSystemFeatures="big")

    await scheduler.schedule()

    builds = state_collector.collect(scheduler.ctx, ["builds"]).builds
    assert builds is not None
    assert [(row.state, row.waits_for) for row in builds] == [("pending", "no_store")]
    assert _waiting(scheduler) == [Want("aarch64-linux", frozenset({"big"}))]


async def test_a_build_at_the_build_limit_counts_too() -> None:
    scheduler, store = _scheduler()
    store.build_limit.limit = 0
    await _enqueue(scheduler, "1", "x86_64-linux")

    await _enqueue(scheduler, "2", "x86_64-linux", preferLocalBuild="1")

    await scheduler.schedule()

    assert scheduler.no_candidate == set()
    [want] = _waiting(scheduler)
    assert (want.system, want.held_for is None) == ("x86_64-linux", False), "the second waits for the local slot"


async def test_a_build_a_new_machine_would_not_take_counts_nowhere() -> None:
    scheduler, _ = _scheduler()
    scheduler.add_dynamic_feature("aarch64-linux")
    await _enqueue(scheduler, "1", "aarch64-linux")
    named = await _enqueue(scheduler, "2", "aarch64-linux")
    named.builders = frozenset({StoreId("named")})

    await scheduler.schedule()

    assert _waiting(scheduler) == [Want("aarch64-linux")]


async def test_only_machines_of_a_pool_that_a_build_gave_up_on_end_its_launches() -> None:
    """Two that it gave up on, for any reason: a machine that hangs is `BuilderGone`, and stays connected and paid.
    A lost link is one failure: AWS takes machines back, and the build needs another. nixidae/nixidae#2411."""
    scheduler, _ = _scheduler()
    build = await _enqueue(scheduler, "1", "aarch64-linux")
    for name in ("ssh-1", "ssh-2", "provisioned-spot-1"):
        build.reset_for_retry(StoreId(name), "silent", elsewhere=True)
    for name in ("provisioned-spot-2", "provisioned-spot-3"):
        build.reset_for_retry(StoreId(name), "the link closed")
    assert counts(build)
    assert launchable([dataclasses.replace(SPOT, mandatory_features=frozenset())], build)

    build.give_up_on(StoreId("provisioned-spot-4"), "unreachable for 600 s")

    assert not counts(build)
    assert not counts_without_store(build)
    assert not launchable([dataclasses.replace(SPOT, mandatory_features=frozenset())], build)


SPOT = Pool("spot", frozenset({"aarch64-linux"}), features=frozenset({"aws"}), mandatory_features=frozenset({"aws"}))


async def test_a_build_that_names_a_pool_waits_for_it() -> None:
    """No store takes it yet, and it lacks the pool's mandatory feature: it waits, and counts as demand for
    the pool it named."""
    scheduler, _ = _scheduler()
    scheduler.launchable = functools.partial(launchable, (SPOT,))
    steered = await _enqueue(scheduler, "1", "aarch64-linux")
    steered.builders = frozenset()
    steered.pools = frozenset({"spot"})

    await scheduler.schedule()

    assert steered.build_id in scheduler.no_candidate
    assert not steered.answer.done()
    assert _waiting(scheduler) == [Want("aarch64-linux", pools=frozenset({"spot"}))]


def _steering_scheduler() -> Scheduler:
    """A scheduler that knows the pool `spot`, with no store for aarch64."""
    settings = PynixdSettings(
        provisioning=ProvisioningSettings(
            pools=[ProvisioningPoolSettings(name="spot", template="t", systems=["aarch64-linux"])]
        )
    )
    store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    ctx = PynixdContext(settings=settings, _stores={LOCAL_STORE_ID: store})
    ctx.scheduler = scheduler = Scheduler(ctx)
    ctx.session_builders = SessionBuilders(settings, "/bin/nix", _no_store, _no_removal, list, _no_pending)
    scheduler.launchable = functools.partial(launchable, (SPOT,))
    return scheduler


async def _no_store(_store: object) -> bool:
    return False


async def _no_removal(_store_id: StoreId) -> None:
    return None


async def _no_pending() -> list[frozenset[StoreId] | None]:
    return []


def _request(name: str) -> BuildDerivationRequest:
    return BuildDerivationRequest(
        drv_path=StorePath(path=f"/nix/store/0000000000000000000000000000000{name}-{name}.drv"),
        derivation=BasicDerivation(platform="aarch64-linux", builder="", env={}),
        build_mode=BuildMode.NORMAL,
    )


def _asker(**settings: str) -> ClientConn:
    asker = ClientConn(BytesWriter("client"))
    asker.pynixd_options = {PynixdOption(name): value for name, value in settings.items()}
    return asker


async def test_a_pool_named_on_the_ssh_command_steers_the_build() -> None:
    """An `ssh-ng://` client sends no `SetOptions`; `pynixd-pool` on its SSH command names the pool instead."""
    scheduler = _steering_scheduler()
    build_id, answer = await scheduler.build_derivation(
        _request("1"), options=_options(4), askers=[_asker(**{"pynixd-pool": "spot"})]
    )
    build = scheduler.queue.by_id[build_id]
    assert (build.builders, build.pools) == (frozenset(), frozenset({"spot"}))

    await scheduler.schedule()

    assert not answer.done()


async def test_the_same_build_unsteered_fails() -> None:
    """The control: with no pool named, the pool's mandatory feature refuses it."""
    scheduler = _steering_scheduler()
    _build_id, answer = await scheduler.build_derivation(_request("1"), options=_options(4), askers=[_asker()])

    await scheduler.schedule()

    assert answer.done()


async def test_an_unknown_pool_on_the_ssh_command_is_refused() -> None:
    scheduler = _steering_scheduler()
    with pytest.raises(SessionBuilderError, match="no provisioning pool 'spto'"):
        await scheduler.build_derivation(_request("1"), options=_options(4), askers=[_asker(**{"pynixd-pool": "spto"})])


def _arm_scheduler() -> Scheduler:
    """A scheduler with an x86 local store, and a pool `arm` that launches aarch64 builders with no mandatory feature."""
    scheduler = _steering_scheduler()
    scheduler.launchable = functools.partial(launchable, (Pool("arm", frozenset({"aarch64-linux"})),))
    return scheduler


async def test_an_empty_builders_keeps_the_build_local() -> None:
    """Nix's `builders = ""` is "no remote builders": no launch, and a build only another system takes fails."""
    scheduler = _arm_scheduler()
    build_id, answer = await scheduler.build_derivation(
        _request("1"), options=set_options(overrides={"builders": ""}), askers=[_asker()]
    )
    assert scheduler.queue.by_id[build_id].builders == frozenset()

    await scheduler.schedule()

    assert answer.done()
    result = answer.result().result
    assert result.status == BuildResultStatus.INPUT_REJECTED
    assert result.error_msg.startswith("Cannot build"), result.error_msg
    assert _waiting(scheduler) == []


async def test_without_builders_the_same_build_waits_for_a_launch() -> None:
    """The control: no `builders` override leaves the build to pynixd's stores and pools."""
    scheduler = _arm_scheduler()
    build_id, answer = await scheduler.build_derivation(_request("1"), options=set_options(), askers=[_asker()])
    assert scheduler.queue.by_id[build_id].builders is None

    await scheduler.schedule()

    assert not answer.done()
    assert _waiting(scheduler) == [Want("aarch64-linux")]


async def test_an_empty_builders_still_takes_a_named_pool() -> None:
    scheduler = _arm_scheduler()
    build_id, _ = await scheduler.build_derivation(
        _request("1"), options=set_options(overrides={"builders": ""}), askers=[_asker(**{"pynixd-pool": "spot"})]
    )
    build = scheduler.queue.by_id[build_id]
    assert (build.builders, build.pools) == (frozenset(), frozenset({"spot"}))


async def test_a_build_that_prefers_a_local_store_there_is_not_waits_for_a_launch() -> None:
    """`preferLocalBuild` with no local store for it: no other build may ever launch the machine it needs, and
    `fetchurl` sets it. nixidae/nixidae#2149."""
    scheduler, _ = _scheduler()
    scheduler.launchable = functools.partial(launchable, (SPOT,))
    build = await _enqueue(scheduler, "1", "aarch64-linux", preferLocalBuild="1", requiredSystemFeatures="aws")

    await scheduler.schedule()

    assert not build.answer.done()
    assert _waiting(scheduler) == [Want("aarch64-linux", frozenset({"aws"}))]


async def test_a_build_no_pool_takes_fails_as_nix_fails_it() -> None:
    """The control: unsteered, the pool's mandatory feature refuses the build, and no store takes it
    (`derivation-building-goal.cc:289`)."""
    scheduler, _ = _scheduler()
    scheduler.launchable = functools.partial(launchable, (SPOT,))
    build = await _enqueue(scheduler, "1", "aarch64-linux")

    await scheduler.schedule()

    assert build.answer.done()
    result = build.answer.result().result
    assert result.status == BuildResultStatus.INPUT_REJECTED
    assert result.error_msg.startswith("Cannot build"), result.error_msg
    assert _waiting(scheduler) == []
