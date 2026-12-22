"""A build waits for a store it cannot connect to, and fails it only after the store's ``unreachable_wait``.

A builder that restarts refuses connections for a few seconds. Each refusal counted as an attempt of the build, so
a build used its three attempts in 2 s and failed to its client while the builder came back 14 s after it died
(tests.builder-takeover, `crash`). A refused connection reaches no request on the store, so it is the store's
failure, which the circuit breaker counts, and not the build's. nixidae/nixidae#1901.
"""

from __future__ import annotations

import socket
import time
from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd.build_queue import MAX_STORE_RETRIES, BuildQueue, QueuedBuild
from pynixd.config import SSHSubprocessStoreSpec
from pynixd.exceptions import StoreUnreachable
from pynixd.serde import BasicDerivation, BuildDerivationRequest, BuildMode
from pynixd.store.ssh import SSHSubprocessStore
from pynixd_store.store_path import StorePath
from tests._conftest.placement import FakeStore, FixedRanking, Spawned, fake_placer

if TYPE_CHECKING:
    from pynixd.placement import Placer

DRV = StorePath("/nix/store/00000000000000000000000000000001-remote.drv")
BUILDER = StoreId("builder")
REASON = "StoreUnreachable: ConnectionRefusedError: [Errno 111] Connection refused"


async def _queued() -> tuple[BuildQueue, QueuedBuild]:
    queue = BuildQueue()
    build_id, _ = await queue.enqueue(
        BuildDerivationRequest(
            drv_path=DRV,
            derivation=BasicDerivation(platform="x86_64-linux", builder="/bin/sh"),
            build_mode=BuildMode.NORMAL,
        )
    )
    return queue, queue.by_id[build_id]


async def _place(
    queue: BuildQueue, build: QueuedBuild, wait: float = 600.0, builder: FakeStore | None = None
) -> Placer[FakeStore]:
    """One placement pass where the builder is in cooldown and the local store lacks the system."""
    if builder is None:
        builder = FakeStore(BUILDER)
    builder.is_healthy = False
    builder.unreachable_wait = wait
    local = FakeStore(LOCAL_STORE_ID, systems={"aarch64-linux"})
    placer = fake_placer(
        queue, FixedRanking.of(), Spawned(), local=local, stores={LOCAL_STORE_ID: local, BUILDER: builder}
    )
    await placer.assign([build], {})
    return placer


@pytest.mark.anyio
async def test_refusals_inside_the_wait_count_no_attempt() -> None:
    queue, build = await _queued()

    for _ in range(MAX_STORE_RETRIES * 3):
        assert build.wait_for_unreachable(BUILDER, REASON, 600.0) is not None

    assert not build.is_blacklisted(BUILDER)
    placer = await _place(queue, build)
    assert not build.is_done, "the build failed while its only store was in cooldown"
    assert placer.next_wake is not None, "no pass is due when the wait ends"


@pytest.mark.anyio
async def test_a_store_in_cooldown_past_the_wait_fails_the_build_with_no_attempt() -> None:
    """A store whose reconnects keep failing stays in cooldown, so the build never reaches it. The wait still
    ends: `tests.builder-takeover`, `gone`, waited 540 s for a store that never came back."""
    queue, build = await _queued()

    await _place(queue, build, wait=0.0)

    assert build.is_done, "the build waits for a store in cooldown past its unreachable_wait"
    assert f"{BUILDER}: unreachable for 0 s" in str(build.answer.result().result.error_msg)


@pytest.mark.anyio
async def test_the_wait_ends_in_a_reconnect_not_in_the_cooldown() -> None:
    """After a long outage the store's reconnect waits minutes, while the store may be back. The wait's end asks
    for a reconnect now, and only one that starts after the end and fails fails the build."""
    queue, build = await _queued()
    builder = FakeStore(BUILDER)
    builder.reach_failed_at = 0.0

    placer = await _place(queue, build, wait=0.0, builder=builder)

    assert not build.is_done, "the build failed on a reconnect from before its wait ended"
    assert builder.reached_for == 1, "the end of the wait asked for no reconnect"
    assert placer.next_wake is not None, "no pass looks for the reconnect"

    builder.reach_failed_at = time.monotonic()
    await placer.assign([build], {})

    assert build.is_done, "a reconnect after the wait failed, and the build still waits"


@pytest.mark.anyio
async def test_a_store_unreachable_past_the_wait_fails_the_build_with_its_error() -> None:
    queue, build = await _queued()
    build.wait_for_unreachable(BUILDER, REASON, 0.0)

    assert build.is_blacklisted(BUILDER)
    await _place(queue, build)
    message = str(build.answer.result().result.error_msg)
    assert f"{BUILDER}: {REASON}" in message


@pytest.mark.anyio
async def test_a_store_reached_again_starts_the_wait_anew() -> None:
    _, build = await _queued()
    build.wait_for_unreachable(BUILDER, REASON, 600.0)
    first = build.unreachable_since[BUILDER]

    build.reset_for_retry(BUILDER, "EOFError: SSH connection lost")

    assert BUILDER not in build.unreachable_since
    build.wait_for_unreachable(BUILDER, REASON, 600.0)
    assert build.unreachable_since[BUILDER] >= first


def _refusing_store() -> SSHSubprocessStore:
    """An SSH store on a port nothing listens on."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    return SSHSubprocessStore(
        SSHSubprocessStoreSpec(
            store_id=BUILDER, host="127.0.0.1", port=port, monitor=False, probe=False, known_hosts="accept-any"
        )
    )


@pytest.mark.anyio
async def test_reach_soon_connects_past_the_backoff() -> None:
    """A reconnect asked for at the end of a build's wait slept the SSH backoff first: 60 s in `gone`."""
    store = _refusing_store()
    try:
        with pytest.raises(StoreUnreachable):
            async with store.build_conn():
                pass
        store.backoff = 60.0

        store.reach_soon()
        started = time.monotonic()
        with pytest.raises(OSError):
            await store.ensure_ssh()
    finally:
        await store.close()
    assert time.monotonic() - started < 10, "the connect slept the backoff"


@pytest.mark.anyio
async def test_a_refused_connection_is_store_unreachable() -> None:
    """The pool raises it, and it stays an :exc:`OSError` for every ``except OSError`` around a pool."""
    store = _refusing_store()
    try:
        with pytest.raises(StoreUnreachable) as raised:
            async with store.build_conn():
                pass
    finally:
        await store.close()
    assert isinstance(raised.value, OSError)
    assert "ConnectionRefusedError" in str(raised.value)
