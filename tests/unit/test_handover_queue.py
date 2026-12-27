"""A draining process hands its waiting builds to its successor, and takes a build back when the successor cannot place
it (docs/design/handover-queue.md)."""

from __future__ import annotations

import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd.build_queue import BuildQueue
from pynixd.execution import found_no_place
from pynixd.placement import hands_off
from pynixd.serde import BuildDerivationResponse, BuildMode, BuildResult, BuildResultStatus
from tests._conftest.execution import fake_executor, queued
from tests._conftest.placement import FakeStore, FixedRanking, Spawned, fake_placer, options

SUCCESSOR = StoreId("handover-successor")
REMOTE = StoreId("sg1-n1")
CANNOT = "Cannot build '/nix/store/x.drv'.\nReason: platform mismatch"


def successor(*, systems: set[str] | None = None) -> FakeStore:
    """The successor as the draining process sees it: it builds into the served store and places builds itself."""
    store = FakeStore(SUCCESSOR, systems=systems, builds_here=True)
    store.places_builds = True
    store.queues_builds = True
    store.records_its_builds = True
    return store


@pytest.mark.parametrize(
    ("places", "status", "reason"),
    [
        (True, BuildResultStatus.INPUT_REJECTED, "no_place_there"),
        (False, BuildResultStatus.INPUT_REJECTED, None),
        (True, BuildResultStatus.PERMANENT_FAILURE, None),
        (True, BuildResultStatus.BUILT, None),
    ],
)
def test_only_a_store_that_places_builds_finds_no_place(
    places: bool, status: BuildResultStatus, reason: str | None
) -> None:
    assert found_no_place(places, BuildResult(status=int(status), error_msg=CANNOT)) == reason


async def _retry(failed_on: FakeStore, status: BuildResultStatus, *, forbids_local: bool = False) -> str | None:
    """Whether a build that failed with *status* on *failed_on* moves to the draining process's own local store."""
    queue = BuildQueue()
    build = await queued(queue, options=options(0) if forbids_local else None)
    stores = {LOCAL_STORE_ID: FakeStore(LOCAL_STORE_ID)}
    resp = BuildDerivationResponse(result=BuildResult(status=int(status), error_msg=CANNOT))
    return fake_executor(queue, stores).retryable_elsewhere(build, failed_on, resp)


async def test_a_successor_with_no_place_gives_the_build_back() -> None:
    """Its builders had not come up: the build ran in the old process before the hand-over, and still does."""
    assert await _retry(successor(), BuildResultStatus.INPUT_REJECTED) == "no_place_there"


async def test_a_successor_with_no_place_fails_the_build_when_no_store_here_takes_it() -> None:
    assert await _retry(successor(), BuildResultStatus.INPUT_REJECTED, forbids_local=True) is None


async def test_a_builder_that_rejects_the_input_fails_the_build() -> None:
    """A Nix daemon's `InputRejected` is about the derivation: another store says the same."""
    assert await _retry(FakeStore(REMOTE), BuildResultStatus.INPUT_REJECTED) is None


async def test_a_build_error_on_the_successor_is_the_clients() -> None:
    assert await _retry(successor(), BuildResultStatus.PERMANENT_FAILURE) is None


async def test_the_successor_takes_a_build_it_can_build() -> None:
    build = await queued(BuildQueue())
    assert hands_off(successor(), build, set())


async def test_the_successor_takes_no_build_of_a_system_it_lacks() -> None:
    build = await queued(BuildQueue(), platform="aarch64-linux")
    assert not hands_off(successor(systems={"x86_64-linux"}), build, set())


async def test_the_successor_takes_no_build_that_failed_there() -> None:
    build = await queued(BuildQueue())
    build.store_failures[SUCCESSOR] = 1
    assert not hands_off(successor(), build, set())


async def test_a_check_build_goes_only_to_a_target_that_builds_into_the_served_store() -> None:
    """A check build compares with the outputs in the served store; another store holds none of them."""
    build = await queued(BuildQueue())
    build.request = build.request.model_copy(update={"build_mode": BuildMode.CHECK})
    assert hands_off(successor(), build, set())
    assert not hands_off(FakeStore(REMOTE), build, set())


async def _place(*, failed_there: bool) -> list[StoreId]:
    queue = BuildQueue()
    build = await queued(queue)
    if failed_there:
        build.store_failures[SUCCESSOR] = 1
    remote = FakeStore(REMOTE)
    spawned = Spawned()
    placer = fake_placer(
        queue, FixedRanking.of(remote), spawned, stores={REMOTE: remote}, local_builder=False, handoff=successor()
    )
    await placer.assign([build], {})
    return spawned.stores


async def test_a_waiting_build_goes_to_the_successor_before_any_ranking() -> None:
    assert await _place(failed_there=False) == [SUCCESSOR]


async def test_a_build_the_successor_gave_back_is_ranked_on_the_stores_here() -> None:
    assert await _place(failed_there=True) == [REMOTE]
