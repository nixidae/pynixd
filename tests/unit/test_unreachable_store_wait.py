"""A build waits for a store it cannot connect to, and fails it only after the store's ``unreachable_wait``.

A builder that restarts refuses connections for a few seconds. Each refusal counted as an attempt of the build, so
a build used its three attempts in 2 s and failed to its client while the builder came back 14 s after it died
(tests.builder-takeover, `crash`). A refused connection reaches no request on the store, so it is the store's
failure, which the circuit breaker counts, and not the build's. nixidae/nixidae#1901.
"""

from __future__ import annotations

import socket

import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd.build_queue import MAX_STORE_RETRIES, BuildQueue, QueuedBuild
from pynixd.config import SSHSubprocessStoreSpec
from pynixd.exceptions import StoreUnreachable
from pynixd.serde import BasicDerivation, BuildDerivationRequest, BuildMode
from pynixd.store.ssh import SSHSubprocessStore
from pynixd_store.store_path import StorePath
from tests._conftest.placement import FakeStore, FixedRanking, Spawned, fake_placer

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


async def _place(queue: BuildQueue, build: QueuedBuild) -> Spawned:
    """One placement pass where the builder is in cooldown and the local store lacks the system."""
    builder = FakeStore(BUILDER)
    builder.is_healthy = False
    local = FakeStore(LOCAL_STORE_ID, systems={"aarch64-linux"})
    spawned = Spawned()
    placer = fake_placer(
        queue, FixedRanking.of(), spawned, local=local, stores={LOCAL_STORE_ID: local, BUILDER: builder}
    )
    await placer.assign([build], {})
    return spawned


@pytest.mark.anyio
async def test_refusals_inside_the_wait_count_no_attempt() -> None:
    queue, build = await _queued()

    for _ in range(MAX_STORE_RETRIES * 3):
        assert build.wait_for_unreachable(BUILDER, REASON, 600.0) is not None

    assert not build.is_blacklisted(BUILDER)
    await _place(queue, build)
    assert not build.is_done, "the build failed while its only store was in cooldown"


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


@pytest.mark.anyio
async def test_a_refused_connection_is_store_unreachable() -> None:
    """The pool raises it, and it stays an :exc:`OSError` for every ``except OSError`` around a pool."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    store = SSHSubprocessStore(
        SSHSubprocessStoreSpec(
            store_id=BUILDER, host="127.0.0.1", port=port, monitor=False, probe=False, known_hosts="accept-any"
        )
    )
    try:
        with pytest.raises(StoreUnreachable) as raised:
            async with store.build_conn():
                pass
    finally:
        await store.close()
    assert isinstance(raised.value, OSError)
    assert "ConnectionRefusedError" in str(raised.value)
