"""A build that each builder which takes builds failed does not wait for a builder on a cordoned node.

nixidae/nixidae#2343: a guest cluster of two nodes, one cordoned, a node builder on each, ``enforce_sandbox`` on. The
builder on the open node refused a ``__noChroot`` derivation in 12 ms, and the build waited 30 minutes for the
builder on the cordoned node, until the client was ended.
"""

from __future__ import annotations

import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd.build_queue import MAX_STORE_RETRIES, BuildQueue
from pynixd.serde import BuildDerivationResponse, BuildResult, BuildResultStatus
from tests._conftest.execution import fake_executor, queued
from tests._conftest.placement import FakeStore, FixedRanking, Spawned, fake_placer

OPEN, CORDONED = StoreId("node-a"), StoreId("node-b")
REFUSED = "error: derivation '/nix/store/x.drv' wants __noChroot, and the sandbox may not be turned off"
CORDON = "its node node-b is cordoned"


def _stores() -> dict[StoreId, FakeStore]:
    """Central, which builds nothing itself, and a node builder on each of two nodes, one of them cordoned."""
    cordoned = FakeStore(CORDONED)
    cordoned.node_wait = CORDON
    return {
        LOCAL_STORE_ID: FakeStore(LOCAL_STORE_ID, no_schedule=True),
        OPEN: FakeStore(OPEN),
        CORDONED: cordoned,
    }


@pytest.mark.anyio
async def test_a_refusal_does_not_move_to_a_cordoned_builder() -> None:
    queue = BuildQueue()
    build = await queued(queue)
    stores = _stores()
    executor = fake_executor(queue, stores)
    resp = BuildDerivationResponse(result=BuildResult(status=int(BuildResultStatus.MISC_FAILURE), error_msg=REFUSED))
    assert executor.retryable_elsewhere(build, stores[OPEN], resp) is None


@pytest.mark.anyio
async def test_a_build_that_never_failed_still_waits_for_a_cordoned_builder() -> None:
    """docs/design/node-drain.md: the cordon ends, and the build starts then."""
    queue = BuildQueue()
    build = await queued(queue)
    stores = _stores()
    del stores[OPEN]
    spawned = Spawned()
    placer = fake_placer(queue, FixedRanking.of(), spawned, local=stores[LOCAL_STORE_ID], stores=stores)

    await placer.assign([build], {})

    assert spawned.stores == []
    assert build.build_id in placer.no_candidate


@pytest.mark.anyio
async def test_placement_fails_a_build_each_open_builder_failed() -> None:
    queue = BuildQueue()
    build = await queued(queue)
    build.store_failures = {OPEN: MAX_STORE_RETRIES}
    build.store_errors = {OPEN: REFUSED}
    stores = _stores()
    spawned = Spawned()
    placer = fake_placer(
        queue,
        FixedRanking.of(),
        spawned,
        local=stores[LOCAL_STORE_ID],
        stores=stores,
    )

    await placer.assign([build], {})

    assert spawned.stores == []
    assert build.build_id not in placer.no_candidate, "the build still waits"
    assert build.answer.done()


@pytest.mark.anyio
async def test_a_build_waits_for_a_remembered_builder_that_is_away() -> None:
    """A builder that registered before and is not connected now may come back: a pod that restarts."""
    queue = BuildQueue()
    build = await queued(queue)
    build.store_failures = {OPEN: MAX_STORE_RETRIES}
    stores = _stores()
    spawned = Spawned()
    placer = fake_placer(
        queue, FixedRanking.of(), spawned, local=stores[LOCAL_STORE_ID], stores=stores, coming=[{"x86_64-linux": set()}]
    )

    await placer.assign([build], {})

    assert build.build_id in placer.no_candidate
