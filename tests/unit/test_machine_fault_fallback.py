"""A build that fails for its builder's machine is tried on another builder.

nixidae/nixidae#1015: sg1-n3 failed croshome's `kubecove` with "No space
left on device", and the build failed although sg1-n2 had room. Nix marks a
full-disk failure `TransientFailure` (`derivation-builder.cc:242-250`).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, NoReturn

import pytest
import structlog

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd.allocator import BuildAllocator, TelemetryStoreRanker
from pynixd.build_queue import BuildQueue
from pynixd.config import PressureSettings, StoreRankingSettings
from pynixd.exceptions import StoreRefuses
from pynixd.execution import machine_fault
from pynixd.placement import StartFailure
from pynixd.pressure import BuildLimit
from pynixd.serde import BuildDerivationResponse, BuildResult, BuildResultStatus
from tests._conftest.execution import fake_executor, queued
from tests._conftest.placement import FakeStore, Spawned, fake_placer, options

if TYPE_CHECKING:
    from collections.abc import Mapping

    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd.build_queue import QueuedBuild

FULL = "cp: cannot create symbolic link '/nix/store/x': No space left on device"


@pytest.mark.parametrize(
    ("status", "message", "fault"),
    [
        (BuildResultStatus.TRANSIENT_FAILURE, "", "transient_failure"),
        (BuildResultStatus.MISC_FAILURE, "", "misc_failure"),
        (BuildResultStatus.PERMANENT_FAILURE, FULL, "No space left on device"),
        (BuildResultStatus.PERMANENT_FAILURE, "error: expected ';'", None),
        (BuildResultStatus.BUILT, "", None),
    ],
)
def test_a_machine_fault_is_told_from_a_build_error(status: BuildResultStatus, message: str, fault: str | None) -> None:
    assert machine_fault(BuildResult(status=int(status), error_msg=message)) == fault


SG1 = StoreId("sg1-n1")
STORES = {store_id: FakeStore(store_id) for store_id in (LOCAL_STORE_ID, SG1, StoreId("sg1-n2"))}


async def _retry(
    failed: dict[str, int],
    on: StoreId,
    message: str,
    *,
    forbids_local: bool = False,
    stores: dict[StoreId, FakeStore] = STORES,
    coming: bool = False,
    status: BuildResultStatus = BuildResultStatus.PERMANENT_FAILURE,
) -> str | None:
    """Whether a build that failed with *message* on *on* moves on, after failing on each store in *failed*.

    *coming* is whether a builder that has not registered yet may still take it.
    """
    queue = BuildQueue()
    build = await queued(queue, options=options(0) if forbids_local else None)
    build.store_failures = {StoreId(k): v for k, v in failed.items()}
    resp = BuildDerivationResponse(result=BuildResult(status=int(status), error_msg=message))
    executor = fake_executor(queue, stores, builder_may_come=lambda _build, _features: coming)
    return executor.retryable_elsewhere(build, stores[on], resp)


ALONE = {LOCAL_STORE_ID: STORES[LOCAL_STORE_ID]}
"""The local store, with no builder registered yet: sg1's pynixd-0 48 s after a restart."""


async def test_a_local_fault_waits_for_a_builder_still_to_come() -> None:
    """nixidae/nixidae#1542: the failure reached the client 48 s before the first builder pod registered."""
    assert await _retry({}, LOCAL_STORE_ID, FULL, stores=ALONE, coming=True) == "No space left on device"


async def test_a_local_fault_with_no_builder_to_come_fails() -> None:
    assert await _retry({}, LOCAL_STORE_ID, FULL, stores=ALONE) is None


async def test_a_build_waits_for_a_coming_builder_only_so_often() -> None:
    """Each builder pod is a new store, so a build failed on every machine would move from pod to pod forever."""
    failed = {"pod-a": 1, "pod-b": 1}
    assert await _retry(failed, LOCAL_STORE_ID, FULL, stores=ALONE, coming=True) is None


async def test_a_build_that_both_builders_failed_waits_for_no_third() -> None:
    """The platforms of node builders are dynamic, so one more may always come: a build that both builders of a
    cluster refused waited for ever. nixidae/nixidae#2343."""
    builders = {store_id: STORES[store_id] for store_id in (SG1, StoreId("sg1-n2"))}
    assert await _retry({}, SG1, FULL, stores=builders, coming=True) == "No space left on device"
    assert await _retry({"sg1-n2": 1}, SG1, FULL, stores=builders, coming=True) is None


async def test_a_build_the_memory_floor_ended_goes_to_a_store_that_is_here_or_fails() -> None:
    """With one builder of its feature, a build that eats memory waited for another for ever (nixidae/nixidae#1544)."""
    killed, transient = "Reason: builder failed due to signal 9 (Killed).", BuildResultStatus.TRANSIENT_FAILURE
    assert await _retry({}, SG1, killed, status=transient) == "transient_failure"
    assert await _retry({}, LOCAL_STORE_ID, killed, status=transient, stores=ALONE, coming=True) is None
    machine = "the build VM of 'x' stopped, with no word (pynixd-krun exited with 137, its VMM used 10.49 s of CPU)"
    assert await _retry({}, LOCAL_STORE_ID, machine, status=transient, stores=ALONE, coming=True) is None


async def test_a_full_disk_is_retried_while_another_remote_has_not_tried() -> None:
    assert await _retry({}, SG1, FULL) == "No space left on device"


async def test_the_local_store_is_tried_after_every_remote() -> None:
    """User: trying locally should also happen, not only the remotes."""
    assert await _retry({"sg1-n2": 1}, SG1, FULL) == "No space left on device"


async def test_a_local_fault_moves_to_a_remote() -> None:
    assert await _retry({}, LOCAL_STORE_ID, FULL) == "No space left on device"


async def test_it_stops_once_every_store_has_failed() -> None:
    assert await _retry({"sg1-n2": 1, "local": 1}, SG1, FULL) is None


async def test_a_store_that_takes_no_build_is_not_waited_for() -> None:
    """A build that both builders of a cluster refused waited for ever for central's own store, which is `no_schedule`.
    nixidae/nixidae#2343."""
    stores = STORES | {LOCAL_STORE_ID: FakeStore(LOCAL_STORE_ID, no_schedule=True)}
    assert await _retry({"sg1-n2": 1}, SG1, FULL) == "No space left on device"
    assert await _retry({"sg1-n2": 1}, SG1, FULL, stores=stores) is None


async def test_max_jobs_zero_keeps_the_local_store_out() -> None:
    assert await _retry({"sg1-n2": 1}, SG1, FULL, forbids_local=True) is None


async def test_a_compile_error_is_not_retried() -> None:
    assert await _retry({}, SG1, "error: expected ';'") is None


async def test_the_store_that_failed_is_not_tried_again() -> None:
    """`retry_elsewhere` means another store: sg1 took one build three times per node. nixidae/nixidae#1102."""
    queue = BuildQueue()
    build = await queued(queue)
    resp = BuildDerivationResponse(result=BuildResult(status=int(BuildResultStatus.TRANSIENT_FAILURE)))

    await fake_executor(queue, STORES).retry_elsewhere(build, STORES[SG1], resp, "transient_failure")

    assert build.is_blacklisted(SG1)
    assert not build.is_blacklisted(StoreId("sg1-n2"))
    assert build.machine_faults == {SG1}, "a builder that answered with a fault is no builder that may come"


N2, PODS = StoreId("sg1-n2"), StoreId("pods")
NO_NETWORK = "a build pod without a runner has no network for a fixed-output build"


async def _refused(build: QueuedBuild, queue: BuildQueue, pods: FakeStore) -> None:
    async def refuse(_: WireRequest) -> NoReturn:
        raise StoreRefuses(NO_NETWORK)

    pods.conn.answer = refuse
    await fake_executor(queue, {pods.store_id: pods}).run(build, pods)
    assert build.is_blacklisted(pods.store_id), build.store_errors


async def _waits(
    build: QueuedBuild,
    queue: BuildQueue,
    *stores: FakeStore,
    local: FakeStore | None = None,
    away: bool = True,
    starts: Mapping[StoreId, StartFailure[FakeStore]] | None = None,
) -> bool:
    """Whether a pass keeps *build* queued. *away*: a builder that is not here may still register for it."""
    local = local or FakeStore(LOCAL_STORE_ID, systems=set())
    here = {store.store_id: store for store in (*stores, local)}
    spawned = Spawned()
    ranker = BuildAllocator(here, local, TelemetryStoreRanker(StoreRankingSettings()))
    coming = [{"x86_64-linux": set[str]()}] if away else []
    placer = fake_placer(queue, ranker, spawned, stores=here, local=local, coming=coming, start_failures=starts)
    await placer.assign([build], {})
    assert spawned.stores == []
    return not build.is_done


async def test_a_build_that_a_builder_failed_and_the_pods_refused_waits_for_no_third() -> None:
    """A fixed-output build failed on sg1's builder, then its build pods refused it: it waited 885 s for a builder that
    did not come, until its client left (2026-12-25)."""
    queue = BuildQueue()
    build = await queued(queue)
    builder, pods = FakeStore(SG1), FakeStore(PODS)
    build.reset_for_retry(SG1, "curl: (22) 404", elsewhere=True)
    build.machine_faults.add(SG1)

    await _refused(build, queue, pods)

    assert not await _waits(build, queue, builder, pods)
    error = str(build.answer.result().result.error_msg)
    assert "curl: (22) 404" in error
    assert NO_NETWORK in error


async def test_the_same_once_both_have_left() -> None:
    queue = BuildQueue()
    build = await queued(queue)
    for store_id in (SG1, N2):
        build.reset_for_retry(store_id, f"404 on {store_id}", elsewhere=True)
        build.machine_faults.add(store_id)

    assert not await _waits(build, queue)
    assert "404 on sg1-n1" in str(build.answer.result().result.error_msg)


async def test_a_build_that_one_builder_failed_waits_for_one_that_is_away() -> None:
    queue = BuildQueue()
    build = await queued(queue)
    build.reset_for_retry(SG1, FULL, elsewhere=True)
    build.machine_faults.add(SG1)
    assert await _waits(build, queue, FakeStore(SG1))


async def test_a_build_whose_builders_lost_their_links_waits_for_them() -> None:
    """A node that drains did nothing wrong to the build (docs/design/node-drain.md)."""
    queue = BuildQueue()
    build = await queued(queue)
    for store_id in (SG1, N2, StoreId("sg1-n3")):
        build.reset_for_retry(store_id, "builder gone", elsewhere=True)
    assert await _waits(build, queue)


async def test_refusals_alone_do_not_end_the_wait() -> None:
    """Just after central starts, its build pods are the only stores: their refusal says nothing about a builder."""
    queue = BuildQueue()
    build = await queued(queue)
    stores = [FakeStore(PODS), FakeStore(StoreId("more-pods"))]
    for store in stores:
        await _refused(build, queue, store)
    assert await _waits(build, queue, *stores)


async def test_a_fault_of_the_local_store_is_no_answer_of_a_builder() -> None:
    """Just after central starts: its own disk is full, its pods refuse, and no builder has dialled in yet."""
    queue = BuildQueue()
    build = await queued(queue)
    build.reset_for_retry(LOCAL_STORE_ID, FULL, elsewhere=True)
    build.machine_faults.add(LOCAL_STORE_ID)
    pods = FakeStore(PODS)
    await _refused(build, queue, pods)
    assert await _waits(build, queue, pods, local=FakeStore(LOCAL_STORE_ID))


async def test_a_build_waits_for_a_store_that_still_starts() -> None:
    """It is untried, and its start has a limit of its own."""
    queue = BuildQueue()
    build = await queued(queue)
    build.reset_for_retry(SG1, FULL, elsewhere=True)
    build.machine_faults.add(SG1)
    starts = {N2: StartFailure(FakeStore(N2), "is starting since 3 s", unreachable=True, starting=True)}
    assert await _waits(build, queue, FakeStore(SG1), away=False, starts=starts)
    assert not await _waits(build, queue, FakeStore(SG1), away=False)


@pytest.mark.parametrize("forbids_local", [True, False])
async def test_the_local_store_that_the_client_forbids_is_not_waited_for(*, forbids_local: bool) -> None:
    """With ``--max-jobs 0``, the build waited for the local store, which it may not use."""
    queue = BuildQueue()
    build = await queued(queue, options=options(0) if forbids_local else None)
    build.reset_for_retry(SG1, "404 on sg1-n1", elsewhere=True)
    build.machine_faults.add(SG1)
    local = FakeStore(LOCAL_STORE_ID)
    local.build_limit = BuildLimit(str(LOCAL_STORE_ID), 0, PressureSettings())
    assert await _waits(build, queue, FakeStore(SG1), local=local, away=False) is not forbids_local
    if forbids_local:
        assert "404 on sg1-n1" in str(build.answer.result().result.error_msg)


SANDBOX = "error: setting up the sandbox: [Errno 1] Operation not permitted"


async def test_a_machine_fault_says_why_in_the_log_and_to_the_client() -> None:
    """sg1's pynixd-0 failed every local build in 0.33 s, and the log and the client said only "misc_failure"."""
    queue = BuildQueue()
    build = await queued(queue)
    resp = BuildDerivationResponse(result=BuildResult(status=int(BuildResultStatus.MISC_FAILURE), error_msg=SANDBOX))

    with structlog.testing.capture_logs() as logs:
        await fake_executor(queue, STORES).retry_elsewhere(build, STORES[LOCAL_STORE_ID], resp, "misc_failure")

    [line] = [entry for entry in logs if entry["event"] == "build_failed_on_the_machine"]
    assert line["error"] == SANDBOX
    assert SANDBOX.encode() in build.log_bytes()
