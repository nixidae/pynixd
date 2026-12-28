"""A build waits for a configured store whose start failed for want of a connection, up to its ``unreachable_wait``.

A client pynixd that starts during a takeover of the HA pair it builds on finds no instance ready: its store's
start fails, and the restart loop starts it seconds later. A build placed in between failed at once
(tests.ha-builder-takeover, run hatk1). A start the store refused still fails a build at once
(nixidae/nixidae#1572). nixidae/nixidae#1901.
"""

from __future__ import annotations

import errno
import math
import re
import socket
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING

import anyio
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


@dataclass(slots=True)
class _Pass:
    """What one placement pass did with a build only the failed store ``ha`` can take."""

    answer: Answer[BuildDerivationResponse]
    wake: float | None
    told: str | None
    """The last wait the build told its clients of."""
    asked: int
    """How many times placement asked the restart loop for a start now."""


async def _place(*, unreachable: bool, wait: float, attempted_at: float = -math.inf, starting: bool = False) -> _Pass:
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
    asked: list[None] = []
    failures = {
        ha.store_id: StartFailure(
            ha,
            "is starting since 18:00:00 UTC" if starting else "ConnectionLost: Connection lost",
            unreachable=unreachable,
            attempted_at=attempted_at,
            again=lambda: asked.append(None),
            starting=starting,
        )
    }
    placer = fake_placer(queue, FixedRanking.of(), Spawned(), local=local, start_failures=failures)
    build = queue.by_id[build_id]

    await placer.assign([build], {})

    return _Pass(answer=answer, wake=placer.next_wake, told=build.told_wait, asked=len(asked))


@pytest.mark.anyio
async def test_a_build_waits_for_a_store_that_failed_to_connect() -> None:
    seen = await _place(unreachable=True, wait=600)

    assert not seen.answer.done(), "the build failed while its store's restart may still start it"
    assert seen.wake is not None, "no pass is due when the wait ends"
    assert seen.told == "waits for store 'ha', whose start failed: ConnectionLost: Connection lost"
    assert seen.asked == 0


@pytest.mark.anyio
async def test_at_the_end_of_the_wait_the_restart_loop_tries_at_once() -> None:
    """The attempt that failed began before the wait ended: the build waits for one more, asked for now."""
    seen = await _place(unreachable=True, wait=0)

    assert not seen.answer.done()
    assert seen.asked > 0
    assert seen.wake is not None
    assert seen.wake <= time.monotonic() + 5


@pytest.mark.anyio
async def test_an_attempt_after_the_end_that_failed_fails_the_build() -> None:
    seen = await _place(unreachable=True, wait=0, attempted_at=time.monotonic() + 1)

    result = seen.answer.result().result
    assert result.status == BuildResultStatus.INPUT_REJECTED
    assert ANSI.sub("", str(result.error_msg)).splitlines()[-1] == (
        "Store 'ha' can build it, but failed to start: ConnectionLost: Connection lost"
    )


@pytest.mark.anyio
async def test_a_build_waits_for_a_store_whose_first_start_still_runs() -> None:
    """The client read "whose start failed" for a store that had not failed. nixidae/nixidae#2377."""
    seen = await _place(unreachable=True, wait=600, attempted_at=time.monotonic(), starting=True)

    assert not seen.answer.done()
    assert seen.told == "waits for store 'ha', which is starting since 18:00:00 UTC"


@pytest.mark.anyio
async def test_the_wait_for_a_store_that_still_starts_ends_at_its_deadline() -> None:
    """Nothing can ask a start that runs to start sooner, so the deadline is final: the build fails and names the
    store, and asks no restart. A failed start's build waits for one more attempt instead. nixidae/nixidae#2377."""
    seen = await _place(unreachable=True, wait=0, attempted_at=time.monotonic() - 60, starting=True)

    result = seen.answer.result().result
    assert result.status == BuildResultStatus.INPUT_REJECTED
    assert ANSI.sub("", str(result.error_msg)).splitlines()[-1] == (
        "Store 'ha' can build it, but it is starting since 18:00:00 UTC"
    )
    assert seen.asked == 0


@pytest.mark.anyio
async def test_a_refused_start_fails_the_build_at_once() -> None:
    seen = await _place(unreachable=False, wait=600)

    assert seen.answer.done(), "a build waited for a store that refused its start"


@pytest.mark.parametrize("unreachable", [True, False])
def test_the_scheduler_hands_placement_the_kind_of_start_failure(unreachable: bool) -> None:
    """The scheduler wraps each failed store for placement; every field reaches placement; the wrap once dropped *unreachable* (run hatk3)."""
    remote = MockStore("ha", feature_matrix={"x86_64-linux": {"remote"}})
    local = MockStore(LOCAL_STORE_ID, feature_matrix={"x86_64-linux": set()})
    stores: dict[StoreId, Store] = {LOCAL_STORE_ID: local}
    ctx = PynixdContext(settings=PynixdSettings(), _stores=stores)

    asked: list[None] = []
    ctx.failed_starts[StoreId("ha")] = StartFailure(
        remote,
        "ConnectionLost: Connection lost",
        unreachable=unreachable,
        attempted_at=12.5,
        again=lambda: asked.append(None),
    )

    handed = Scheduler(ctx).placer.start_failures()[StoreId("ha")]
    handed.again()

    assert (handed.unreachable, handed.attempted_at, asked) == (unreachable, 12.5, [None])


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
        (socket.gaierror(socket.EAI_AGAIN, "Temporary failure in name resolution"), True),
        (OSError(errno.EHOSTUNREACH, "No route to host"), True),
        (FileNotFoundError(errno.ENOENT, "no such key file"), False),
        (PermissionError(errno.EACCES, "key file not readable"), False),
    ],
)
def test_which_start_failures_are_a_want_of_connection(error: BaseException, connect: bool) -> None:
    assert failed_to_connect(error) is connect


async def test_a_wake_time_ends_with_the_builds_that_asked_for_it() -> None:
    """The client left before the wait ended. The time stayed, and once it was past, a pass ran every 10 ms for ever."""
    local = MockStore("local", feature_matrix={"x86_64-linux": set()})
    scheduler = Scheduler(PynixdContext(settings=PynixdSettings(), _stores={LOCAL_STORE_ID: local}))
    scheduler.placer.next_wake = time.monotonic()
    passes: list[float] = []
    scheduler.pass_listeners.append(lambda: passes.append(time.monotonic()))
    scheduler.running = True

    with anyio.move_on_after(0.3):
        await scheduler._loop()  # noqa: SLF001 -- the loop is the unit

    assert len(passes) == 1
