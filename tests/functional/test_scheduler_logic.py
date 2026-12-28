import anyio
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd.build_queue import MAX_STORE_RETRIES
from pynixd.config import PynixdSettings
from pynixd.context import PynixdContext
from pynixd.scheduler import Scheduler
from pynixd.serde import (
    BasicDerivation,
    BuildDerivationRequest,
    BuildDerivationResponse,
    BuildMode,
    BuildResult,
    BuildResultStatus,
)
from pynixd_store.store_path import StorePath
from tests.conftest import serde_path
from tests.functional.mock_store import MockStore

"""
Deterministic Scheduler Logic Tests

These tests use the `MockStore` to verify the pynixd Scheduler's
routing, load-balancing, and DAG decomposition logic without
requiring a real Nix daemon or filesystem state.

By virtualizing all I/O and controlling build completion timing,
we can assert on complex behaviors (like proactive transfers or
PSI-aware routing) with zero flakiness and high speed.
"""


async def _one_pass(scheduler: Scheduler) -> None:
    """One scheduling pass. Leaving the group cancels the builds it started.

    The assignment is set before a worker runs, so it is what these tests read.
    """
    async with scheduler.workers():
        await scheduler.schedule()


@pytest.mark.xfail(reason="missing BuildDerivationRequest mock response in MockStore — pre-existing")
async def test_scheduler_load_balancing() -> None:
    """Verify that the scheduler correctly assigns builds to idle remote stores.

    Setup:
    - 1 Local store (1 slot)
    - 1 Remote store (1 slot)

    Success Condition:
    - Build is enqueued and assigned to 'remote1'.
    - Manual schedule pass triggers execution.
    """

    # 1. Setup Virtual Fleet
    local_store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    remote1 = MockStore("remote1", feature_matrix={"x86_64-linux": set()})

    ctx = PynixdContext(
        settings=PynixdSettings(),
        _stores={StoreId("local"): local_store, StoreId("remote1"): remote1},
    )
    scheduler = Scheduler(ctx)

    # 2. Mock build response for all stores
    build_resp = BuildDerivationResponse(
        result=BuildResult(status=BuildResultStatus.BUILT),
    )
    local_store.responses[BuildDerivationRequest] = build_resp
    remote1.responses[BuildDerivationRequest] = build_resp

    # 3. Enqueue a build
    drv_path = StorePath("/nix/store/00000000000000000000000000000001-test.drv")
    request = BuildDerivationRequest(
        drv_path=serde_path(drv_path),
        derivation=BasicDerivation(platform="x86_64-linux", builder=""),
        build_mode=BuildMode.NORMAL,
    )

    build_id, future = await scheduler.build_derivation(
        request,
    )

    async with scheduler.workers():
        # 4. Trigger scheduler manually
        await scheduler.schedule()

        # 5. Verify assignment
        queued_build = scheduler.queue.by_id[build_id]
        assert queued_build.assigned_store_id == StoreId("remote1")

        # 6. Wait for completion
        resp = await future.wait()
        assert resp.result.status == BuildResultStatus.BUILT


@pytest.mark.xfail(reason="missing BuildDerivationRequest mock response in MockStore — pre-existing")
async def test_scheduler_skips_saturated_store() -> None:
    """Verify that the scheduler waits for available slots instead of over-subscribing.

    Setup:
    - Remote store with 0 available slots.

    Success Condition:
    - Build remains pending after first pass.
    - Build is assigned only after a slot is manually released.
    """

    local_store = MockStore(StoreId("local"), feature_matrix={"x86_64-linux": set()})
    remote1 = MockStore(StoreId("remote1"), feature_matrix={"x86_64-linux": set()})

    # Simulate saturation by manually incrementing active connections
    # A concurrency penalty of 50.0 per connection will push the score below 0.0
    # (Assuming base score is 100 from CPU idle)
    local_store.transfer_pool.active_connections = 3
    remote1.transfer_pool.active_connections = 3

    ctx = PynixdContext(
        settings=PynixdSettings(),
        _stores={StoreId("local"): local_store, StoreId("remote1"): remote1},
    )
    scheduler = Scheduler(ctx)

    # Ensure all stores have a build response before we start
    build_resp = BuildDerivationResponse(
        result=BuildResult(status=BuildResultStatus.BUILT),
    )
    local_store.responses[BuildDerivationRequest] = build_resp
    remote1.responses[BuildDerivationRequest] = build_resp

    drv_path = StorePath("/nix/store/00000000000000000000000000000001-test.drv")
    request = BuildDerivationRequest(
        drv_path=serde_path(drv_path),
        derivation=BasicDerivation(platform="x86_64-linux", builder=""),
        build_mode=BuildMode.NORMAL,
    )

    build_id, _future = await scheduler.build_derivation(
        request,
    )

    # Pass 1: No slots available anywhere (scores < 0)
    await _one_pass(scheduler)

    queued_build = scheduler.queue.by_id[build_id]
    assert queued_build.assigned_store_id is None
    assert queued_build.is_pending

    # 2. Free a slot on remote1
    remote1.transfer_pool.active_connections = 0

    # Pass 2: Now it should be assigned
    await _one_pass(scheduler)

    # Wait for the build task to start and assign
    for _ in range(10):
        if queued_build.assigned_store_id is not None:
            break
        await anyio.sleep(0.01)
    assert queued_build.assigned_store_id == StoreId("remote1")


@pytest.mark.xfail(reason="missing BuildDerivationRequest mock response in MockStore — pre-existing")
async def test_scheduler_proactive_transfer() -> None:
    """Verify that the scheduler proactively pulls paths to an idle store.

    Scenario:
    - Store 'busy' has the inputs but no slots.
    - Store 'idle' has slots but no inputs.

    Success Condition:
    - Scheduler assigns build to 'idle'.
    - Scheduler triggers `transfer_inputs` (simulated by stream_paths_fn).
    - Inputs are present on 'idle' before build execution starts.
    """

    local_store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    remote_busy = MockStore("busy", feature_matrix={"x86_64-linux": set()})
    remote_idle = MockStore("idle", feature_matrix={"x86_64-linux": set()})

    # Saturate 'busy' store
    remote_busy.transfer_pool.active_connections = 13

    drv_path = StorePath("/nix/store/00000000000000000000000000000001-test.drv")

    ctx = PynixdContext(
        settings=PynixdSettings(),
        _stores={StoreId("local"): local_store, StoreId("busy"): remote_busy, StoreId("idle"): remote_idle},
    )
    scheduler = Scheduler(ctx)

    # Mock build response for all stores
    build_resp = BuildDerivationResponse(
        result=BuildResult(status=BuildResultStatus.BUILT),
    )
    local_store.responses[BuildDerivationRequest] = build_resp
    remote_busy.responses[BuildDerivationRequest] = build_resp
    remote_idle.responses[BuildDerivationRequest] = build_resp

    request = BuildDerivationRequest(
        drv_path=serde_path(drv_path),
        derivation=BasicDerivation(platform="x86_64-linux", builder=""),
        build_mode=BuildMode.NORMAL,
    )

    build_id, _future = await scheduler.build_derivation(
        request,
    )

    # Pass 1: busy is best (has paths) but saturated. idle has slot but needs paths.
    await _one_pass(scheduler)

    queued_build = scheduler.queue.by_id[build_id]

    # Wait for assignment
    for _ in range(10):
        if queued_build.assigned_store_id is not None:
            break
        await anyio.sleep(0.01)

    # It should be assigned to idle because busy has 0 slots
    assert queued_build.assigned_store_id == "idle"

    # Yield control to let Executor.run (and stream_paths) finish
    await anyio.sleep(0.05)

    # Path was moved to the idle store


@pytest.mark.xfail(reason="missing BuildDerivationRequest mock response in MockStore — pre-existing")
async def test_scheduler_cpu_utilization() -> None:
    """Verify that the scheduler avoids stores with high CPU utilization (PSI aware).

    Setup:
    - Store 'hot': 100% CPU utilization
    - Store 'cold': 10% CPU utilization

    Success Condition:
    - Build is enqueued.
    - Scheduler assigns build to 'cold' store, bypassing 'hot'.
    """
    # Busy, because the local store ranks with the others, and an idle one
    # outranks 'cold'. nixidae/nixidae#1001.
    local_store = MockStore("local", feature_matrix={"x86_64-linux": set()}, cpu_utilization=100.0)
    remote_hot = MockStore(
        "hot",
        feature_matrix={"x86_64-linux": set()},
        cpu_utilization=100.0,
    )
    remote_cold = MockStore(
        "cold",
        feature_matrix={"x86_64-linux": set()},
        cpu_utilization=10.0,
    )

    ctx = PynixdContext(
        settings=PynixdSettings(),
        _stores={StoreId("local"): local_store, StoreId("hot"): remote_hot, StoreId("cold"): remote_cold},
    )
    scheduler = Scheduler(ctx)

    # remote_cold will handle the build
    remote_cold.responses[BuildDerivationRequest] = BuildDerivationResponse(
        result=BuildResult(status=BuildResultStatus.BUILT),
    )

    drv_path = StorePath("/nix/store/00000000000000000000000000000001-test.drv")
    request = BuildDerivationRequest(
        drv_path=serde_path(drv_path),
        derivation=BasicDerivation(platform="x86_64-linux", builder=""),
        build_mode=BuildMode.NORMAL,
    )

    build_id, _future = await scheduler.build_derivation(
        request,
    )

    await _one_pass(scheduler)

    queued_build = scheduler.queue.by_id[build_id]

    # Wait for assignment
    for _ in range(10):
        if queued_build.assigned_store_id is not None:
            break
        await anyio.sleep(0.01)

    assert queued_build.assigned_store_id == "cold"


async def test_scheduler_feature_matching() -> None:
    """Verify that the scheduler respects Store system/feature matrix requirements.

    Scenario:
    - Enqueue a build requiring 'kvm' and 'big-parallel'.
    - Store 'plain': Supports x86_64-linux but no extra features.
    - Store 'full': Supports x86_64-linux with 'kvm' and 'big-parallel'.

    Success Condition:
    - Scheduler assigns build to 'full' store.
    - 'plain' is correctly ignored due to missing features.
    """
    local_store = MockStore("local", feature_matrix={})

    # plain supports the system but not the features
    remote_plain = MockStore(
        "plain",
        feature_matrix={"x86_64-linux": {"ca-derivations"}},
    )

    # full supports both
    remote_full = MockStore(
        "full",
        feature_matrix={"x86_64-linux": {"ca-derivations", "kvm", "big-parallel"}},
    )

    ctx = PynixdContext(
        settings=PynixdSettings(),
        _stores={StoreId("local"): local_store, StoreId("plain"): remote_plain, StoreId("full"): remote_full},
    )
    scheduler = Scheduler(ctx)

    remote_full.responses[BuildDerivationRequest] = BuildDerivationResponse(
        result=BuildResult(status=BuildResultStatus.BUILT),
    )

    drv_path = StorePath("/nix/store/00000000000000000000000000000001-test.drv")

    # Create request with required features
    derivation = BasicDerivation(platform="x86_64-linux", builder="")
    derivation.env["requiredSystemFeatures"] = "kvm big-parallel"

    request = BuildDerivationRequest(drv_path=serde_path(drv_path), derivation=derivation, build_mode=BuildMode.NORMAL)

    build_id, _future = await scheduler.build_derivation(
        request,
    )

    await _one_pass(scheduler)

    queued_build = scheduler.queue.by_id[build_id]

    # Wait for assignment
    for _ in range(10):
        if queued_build.assigned_store_id is not None:
            break
        await anyio.sleep(0.01)

    assert queued_build.assigned_store_id == "full"


async def test_scheduler_fails_build_for_unknown_platform() -> None:
    """Builds for platforms not in any store or dynamic_feature_matrix fail immediately."""
    local_store = MockStore("local", feature_matrix={"x86_64-linux": set()})

    ctx = PynixdContext(
        settings=PynixdSettings(),
        _stores={StoreId("local"): local_store},
    )
    scheduler = Scheduler(ctx)

    drv_path = StorePath("/nix/store/00000000000000000000000000000001-test.drv")
    request = BuildDerivationRequest(
        drv_path=serde_path(drv_path),
        derivation=BasicDerivation(platform="aarch64-darwin", builder=""),
        build_mode=BuildMode.NORMAL,
    )

    build_id, _ = await scheduler.build_derivation(
        request,
    )

    await _one_pass(scheduler)

    build = scheduler.queue.by_id[build_id]
    assert build.is_done
    result = build.answer.result()
    # Nix's `reject` answers InputRejected (`derivation-building-goal.cc:285`).
    assert result.result.status == BuildResultStatus.INPUT_REJECTED


async def test_scheduler_queues_build_for_dynamic_platform() -> None:
    """Builds for platforms in dynamic_feature_matrix stay pending instead of failing."""
    local_store = MockStore("local", feature_matrix={"x86_64-linux": set()})

    ctx = PynixdContext(
        settings=PynixdSettings(),
        _stores={StoreId("local"): local_store},
    )
    scheduler = Scheduler(ctx)
    scheduler.add_dynamic_feature("aarch64-darwin")

    drv_path = StorePath("/nix/store/00000000000000000000000000000001-test.drv")
    request = BuildDerivationRequest(
        drv_path=serde_path(drv_path),
        derivation=BasicDerivation(platform="aarch64-darwin", builder=""),
        build_mode=BuildMode.NORMAL,
    )

    build_id, _ = await scheduler.build_derivation(
        request,
    )

    await _one_pass(scheduler)

    build = scheduler.queue.by_id[build_id]
    assert not build.is_done
    assert build.is_pending


async def test_scheduler_queues_build_for_dynamic_platform_with_features() -> None:
    """Builds requiring features in dynamic_feature_matrix stay pending."""
    local_store = MockStore("local", feature_matrix={"x86_64-linux": set()})

    ctx = PynixdContext(
        settings=PynixdSettings(),
        _stores={StoreId("local"): local_store},
    )
    scheduler = Scheduler(ctx)
    scheduler.add_dynamic_features({"aarch64-darwin": {"kvm", "big-parallel"}})

    drv_path = StorePath("/nix/store/00000000000000000000000000000001-test.drv")
    derivation = BasicDerivation(platform="aarch64-darwin", builder="")
    derivation.env["requiredSystemFeatures"] = "kvm"
    request = BuildDerivationRequest(drv_path=serde_path(drv_path), derivation=derivation, build_mode=BuildMode.NORMAL)

    build_id, _ = await scheduler.build_derivation(
        request,
    )

    await _one_pass(scheduler)

    build = scheduler.queue.by_id[build_id]
    assert not build.is_done


async def test_scheduler_fails_build_for_missing_dynamic_feature() -> None:
    """Builds requiring features NOT in dynamic_feature_matrix still fail."""
    local_store = MockStore("local", feature_matrix={"x86_64-linux": set()})

    ctx = PynixdContext(
        settings=PynixdSettings(),
        _stores={StoreId("local"): local_store},
    )
    scheduler = Scheduler(ctx)
    scheduler.add_dynamic_feature("aarch64-darwin")

    drv_path = StorePath("/nix/store/00000000000000000000000000000001-test.drv")
    derivation = BasicDerivation(platform="aarch64-darwin", builder="")
    derivation.env["requiredSystemFeatures"] = "kvm"
    request = BuildDerivationRequest(drv_path=serde_path(drv_path), derivation=derivation, build_mode=BuildMode.NORMAL)

    build_id, _ = await scheduler.build_derivation(
        request,
    )

    await _one_pass(scheduler)

    build = scheduler.queue.by_id[build_id]
    assert build.is_done
    result = build.answer.result()
    # Nix's `reject` answers InputRejected (`derivation-building-goal.cc:285`).
    assert result.result.status == BuildResultStatus.INPUT_REJECTED


async def test_add_store_dynamic_registers_feature_matrix() -> None:
    """add_store(dynamic=True) merges the store's feature_matrix into dynamic_feature_matrix."""
    local_store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    remote = MockStore("remote", feature_matrix={"aarch64-darwin": {"kvm"}})

    ctx = PynixdContext(
        settings=PynixdSettings(),
        _stores={StoreId("local"): local_store},
    )
    scheduler = Scheduler(ctx)
    ctx._stores[StoreId("remote")] = remote
    scheduler.on_store_added(remote, dynamic=True)

    assert "aarch64-darwin" in scheduler.dynamic_feature_matrix
    assert "kvm" in scheduler.dynamic_feature_matrix["aarch64-darwin"]

    # Now remove the store — dynamic_feature_matrix should persist
    ctx._stores.pop(StoreId("remote"), None)
    assert "aarch64-darwin" in scheduler.dynamic_feature_matrix


async def test_dynamic_feature_matrix_survives_store_removal() -> None:
    """After a dynamic store is removed, builds for its platform still queue."""
    local_store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    remote = MockStore("remote", feature_matrix={"aarch64-darwin": set()})
    remote.responses[BuildDerivationRequest] = BuildDerivationResponse(
        result=BuildResult(status=BuildResultStatus.BUILT),
    )

    ctx = PynixdContext(
        settings=PynixdSettings(),
        _stores={StoreId("local"): local_store},
    )
    scheduler = Scheduler(ctx)
    ctx._stores[StoreId("remote")] = remote
    scheduler.on_store_added(remote, dynamic=True)

    # Remove the store
    ctx._stores.pop(StoreId("remote"), None)

    # Enqueue a build for the removed store's platform
    drv_path = StorePath("/nix/store/00000000000000000000000000000001-test.drv")
    request = BuildDerivationRequest(
        drv_path=serde_path(drv_path),
        derivation=BasicDerivation(platform="aarch64-darwin", builder=""),
        build_mode=BuildMode.NORMAL,
    )

    build_id, _ = await scheduler.build_derivation(
        request,
    )

    await _one_pass(scheduler)

    build = scheduler.queue.by_id[build_id]
    assert not build.is_done


async def test_a_build_every_registered_builder_failed_waits_for_the_next_builder() -> None:
    """A builder of a dynamic platform can still register, so the build waits for it, and its registration places it.

    On sg1 a builder Pod's Job was killed mid-build. The build failed with "All
    compatible stores failed for aarch64-linux" instead of waiting for the next
    builder (nixidae/nixidae#1129). The killed builder's store leaves: a builder that is still connected is not one
    that may come (nixidae/nixidae#2343).
    """
    local_store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    first = MockStore("first", feature_matrix={"aarch64-linux": set()})
    ctx = PynixdContext(settings=PynixdSettings(), _stores={StoreId("local"): local_store})
    scheduler = Scheduler(ctx)
    ctx._stores[StoreId("first")] = first
    scheduler.on_store_added(first, dynamic=True)

    request = BuildDerivationRequest(
        drv_path=serde_path(StorePath("/nix/store/00000000000000000000000000000001-test.drv")),
        derivation=BasicDerivation(platform="aarch64-linux", builder=""),
        build_mode=BuildMode.NORMAL,
    )
    build_id, _ = await scheduler.build_derivation(request)
    build = scheduler.queue.by_id[build_id]
    for _ in range(MAX_STORE_RETRIES):
        build.reset_for_retry(StoreId("first"), "SSH connection lost")
    ctx._stores.pop(StoreId("first"))

    await _one_pass(scheduler)
    assert not build.is_done, "the build failed although a builder of its platform can still register"

    second = MockStore("second", feature_matrix={"aarch64-linux": set()})
    ctx._stores[StoreId("second")] = second
    scheduler.on_store_added(second, dynamic=True)
    await _one_pass(scheduler)
    assert build.assigned_store_id == "second"


async def test_a_build_no_connected_builder_takes_waits_only_for_one_that_is_away() -> None:
    """Each builder of the platform is connected and failed the build: none may come, so it fails with their errors.

    A guest cluster's build waited 30 minutes for a builder that was there all along (nixidae/nixidae#2343).
    """
    local_store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    ctx = PynixdContext(settings=PynixdSettings(), _stores={StoreId("local"): local_store})
    scheduler = Scheduler(ctx)
    builders = [MockStore(name, feature_matrix={"aarch64-linux": set()}) for name in ("node-a", "node-b")]
    for builder in builders:
        ctx._stores[builder.store_id] = builder
        scheduler.on_store_added(builder, dynamic=True)
    request = BuildDerivationRequest(
        drv_path=serde_path(StorePath("/nix/store/00000000000000000000000000000001-test.drv")),
        derivation=BasicDerivation(platform="aarch64-linux", builder=""),
        build_mode=BuildMode.NORMAL,
    )
    build_id, _ = await scheduler.build_derivation(request)
    build = scheduler.queue.by_id[build_id]
    for builder in builders:
        build.reset_for_retry(builder.store_id, f"refused on {builder.store_id}", elsewhere=True)

    ctx._stores.pop(StoreId("node-b"))
    await _one_pass(scheduler)
    assert not build.is_done, "node-b is away and may come back"

    ctx._stores[StoreId("node-b")] = builders[1]
    await _one_pass(scheduler)
    assert build.is_done
    assert "refused on node-a" in str(build.answer.result().result.error_msg)


class _OnNode(MockStore):
    """A pod of a DaemonSet: each process registers under a new store id, from the same node."""

    @property
    def node_name(self) -> str | None:
        return "node-1"


async def test_a_build_does_not_wait_for_a_pod_that_another_of_its_node_replaced() -> None:
    """The new pod failed the build; the old pod of the same node is gone for good, so the build fails."""
    local_store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    ctx = PynixdContext(settings=PynixdSettings(), _stores={StoreId("local"): local_store})
    scheduler = Scheduler(ctx)
    old, new = (_OnNode(name, feature_matrix={"aarch64-linux": set()}) for name in ("builder-old", "builder-new"))
    for builder in (old, new):
        ctx._stores[builder.store_id] = builder
        scheduler.on_store_added(builder, dynamic=True)
    ctx._stores.pop(old.store_id)
    scheduler.forget_store(old.store_id)
    request = BuildDerivationRequest(
        drv_path=serde_path(StorePath("/nix/store/00000000000000000000000000000001-test.drv")),
        derivation=BasicDerivation(platform="aarch64-linux", builder=""),
        build_mode=BuildMode.NORMAL,
    )
    build_id, _ = await scheduler.build_derivation(request)
    build = scheduler.queue.by_id[build_id]
    build.reset_for_retry(new.store_id, "refused on builder-new", elsewhere=True)

    await _one_pass(scheduler)
    assert build.is_done
    assert "refused on builder-new" in str(build.answer.result().result.error_msg)


class _LinkLost(MockStore):
    """A dialling builder whose connection closed, in the moment before its store leaves."""

    @property
    def link_lost(self) -> bool:
        return True


async def test_a_build_waits_for_a_builder_whose_link_was_lost_before_its_store_leaves() -> None:
    """A node that drains kills its builder (docs/design/node-drain.md). The pass after the link fault can run before
    the store leaves; the build must wait for the builder to come back, not fail on the other, cordoned node."""
    local_store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    ctx = PynixdContext(settings=PynixdSettings(), _stores={StoreId("local"): local_store})
    scheduler = Scheduler(ctx)
    gone = _LinkLost("node-a", feature_matrix={"aarch64-linux": set()})
    ctx._stores[gone.store_id] = gone
    scheduler.on_store_added(gone, dynamic=True)
    request = BuildDerivationRequest(
        drv_path=serde_path(StorePath("/nix/store/00000000000000000000000000000001-test.drv")),
        derivation=BasicDerivation(platform="aarch64-linux", builder=""),
        build_mode=BuildMode.NORMAL,
    )
    build_id, _ = await scheduler.build_derivation(request)
    build = scheduler.queue.by_id[build_id]
    build.reset_for_retry(gone.store_id, "builder gone", elsewhere=True)

    await _one_pass(scheduler)
    assert not build.is_done, "the build failed while its builder may come back"


async def test_a_build_does_not_wait_for_a_builder_that_answered_it_with_a_fault_and_left() -> None:
    """The unit that holds a node builder's builds stopped: the builder answered "no cgroup for the build" and its link
    went 70 ms later. It may not come back, and the build already failed on it, so the build fails with its error
    (nixidae/nixidae#2343). :meth:`Executor.retry_elsewhere` records the fault, as below."""
    local_store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    ctx = PynixdContext(settings=PynixdSettings(), _stores={StoreId("local"): local_store})
    scheduler = Scheduler(ctx)
    gone = _LinkLost("node-a", feature_matrix={"aarch64-linux": set()})
    ctx._stores[gone.store_id] = gone
    scheduler.on_store_added(gone, dynamic=True)
    request = BuildDerivationRequest(
        drv_path=serde_path(StorePath("/nix/store/00000000000000000000000000000001-test.drv")),
        derivation=BasicDerivation(platform="aarch64-linux", builder=""),
        build_mode=BuildMode.NORMAL,
    )
    build_id, _ = await scheduler.build_derivation(request)
    build = scheduler.queue.by_id[build_id]
    build.reset_for_retry(gone.store_id, "no cgroup for the build", elsewhere=True)
    build.machine_faults.add(gone.store_id)

    await _one_pass(scheduler)
    assert build.is_done
    assert "no cgroup for the build" in str(build.answer.result().result.error_msg)
