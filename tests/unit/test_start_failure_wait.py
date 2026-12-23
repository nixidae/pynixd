"""A build waits for a configured store whose start failed for want of a connection, up to its ``unreachable_wait``.

A client pynixd that starts during a takeover of the HA pair it builds on finds no instance ready: its store's
start fails, and the restart loop starts it seconds later. A build placed in between failed at once
(tests.ha-builder-takeover, run hatk1). A start the store refused still fails a build at once
(nixidae/nixidae#1572). nixidae/nixidae#1901.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

import asyncssh
import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd.answer import Answer
from pynixd.build_queue import BuildQueue
from pynixd.config import PynixdSettings
from pynixd.context import PynixdContext
from pynixd.exceptions import StoreUnreachable
from pynixd.instance import failed_to_connect
from pynixd.placement import StartFailure
from pynixd.scheduler import Scheduler
from pynixd.serde import BasicDerivation, BuildDerivationRequest, BuildDerivationResponse, BuildMode, BuildResultStatus
from pynixd_store.store_path import StorePath
from tests._conftest.placement import FakeStore, FixedRanking, Spawned, fake_placer
from tests.functional.mock_store import MockStore

if TYPE_CHECKING:
    from pynixd.store import Store

ANSI = re.compile(r"\x1b\[[0-9;]*m")
DRV = StorePath("/nix/store/00000000000000000000000000000001-probe.drv")


async def _place(*, unreachable: bool, wait: float) -> tuple[Answer[BuildDerivationResponse], float | None]:
    """One pass over a build that only the failed store ``ha`` can take: its answer, and the next wake."""
    queue = BuildQueue()
    build_id, answer = await queue.enqueue(
        BuildDerivationRequest(
            drv_path=DRV,
            derivation=BasicDerivation(platform="x86_64-linux", builder="/bin/sh"),
            build_mode=BuildMode.NORMAL,
        )
    )
    local = FakeStore(StoreId("local"))
    local.systems = {"aarch64-linux"}
    local.feature_matrix = {"aarch64-linux": set()}
    ha = FakeStore(StoreId("ha"))
    ha.unreachable_wait = wait
    failures = {ha.store_id: StartFailure(ha, "ConnectionLost: Connection lost", unreachable=unreachable)}
    placer = fake_placer(queue, FixedRanking.of(), Spawned(), local=local, start_failures=failures)

    await placer.assign([queue.by_id[build_id]], {})

    return answer, placer.next_wake


@pytest.mark.anyio
async def test_a_build_waits_for_a_store_that_failed_to_connect() -> None:
    answer, wake = await _place(unreachable=True, wait=600)

    assert not answer.done(), "the build failed while its store's restart may still start it"
    assert wake is not None, "no pass is due when the wait ends"


@pytest.mark.anyio
async def test_the_wait_ends_in_the_start_error() -> None:
    answer, _wake = await _place(unreachable=True, wait=0)

    result = answer.result().result
    assert result.status == BuildResultStatus.INPUT_REJECTED
    assert ANSI.sub("", str(result.error_msg)).splitlines()[-1] == (
        "Store 'ha' can build it, but failed to start: ConnectionLost: Connection lost"
    )


@pytest.mark.anyio
async def test_a_refused_start_fails_the_build_at_once() -> None:
    answer, _wake = await _place(unreachable=False, wait=600)

    assert answer.done(), "a build waited for a store that refused its start"


@pytest.mark.parametrize("unreachable", [True, False])
def test_the_scheduler_hands_placement_the_kind_of_start_failure(unreachable: bool) -> None:
    """The scheduler wraps each failed store for placement; the wrap once dropped *unreachable* (run hatk3)."""
    remote = MockStore("ha", feature_matrix={"x86_64-linux": {"remote"}})
    local = MockStore(LOCAL_STORE_ID, feature_matrix={"x86_64-linux": set()})
    stores: dict[StoreId, Store] = {LOCAL_STORE_ID: local}
    ctx = PynixdContext(settings=PynixdSettings(), _stores=stores)
    ctx.failed_starts[StoreId("ha")] = StartFailure(remote, "ConnectionLost: Connection lost", unreachable=unreachable)

    handed = Scheduler(ctx).placer.start_failures()

    assert handed[StoreId("ha")].unreachable is unreachable


@pytest.mark.parametrize(
    ("error", "connect"),
    [
        (ConnectionRefusedError(), True),
        (TimeoutError(), True),
        (StoreUnreachable("x"), True),
        (asyncssh.ConnectionLost("Connection lost"), True),
        (ExceptionGroup("start", [ConnectionRefusedError()]), True),
        (asyncssh.PermissionDenied("denied"), False),
        (ExceptionGroup("start", [ConnectionRefusedError(), asyncssh.PermissionDenied("denied")]), False),
        (RuntimeError("managed nix daemon exited"), False),
    ],
)
def test_which_start_failures_are_a_want_of_connection(error: BaseException, connect: bool) -> None:
    assert failed_to_connect(error) is connect
