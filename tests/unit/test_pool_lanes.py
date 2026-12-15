"""Builds and everything else take connections from separate pools. Issue #97.

A build holds its connection for the whole build. On an SSH builder with 8
slots, 8 running builds held every read to that builder until `read_timeout`
cut it, with an error that blamed a daemon nobody had asked.

Each held connection lives in its own task: the pool reads a second acquire
from one task as re-entrant and gives it a connection past every limit.
"""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING

import anyio

from nix_daemon_protocol.ids import StoreId
from pynixd.config import PynixdSettings, StoreSpecBase
from pynixd.context import PynixdContext
from pynixd.state import collect
from tests.functional.mock_store import MockStore

if TYPE_CHECKING:
    from collections.abc import Callable
    from contextlib import AbstractAsyncContextManager

    from anyio.abc import TaskGroup

    from pynixd.connection import Connection


async def _hold(
    tg: TaskGroup, acquire: Callable[[], AbstractAsyncContextManager[Connection]], count: int, release: anyio.Event
) -> None:
    """Take *count* connections, each in a task of its own, and keep them until *release*."""
    taken = anyio.Semaphore(0)

    async def one() -> None:
        async with acquire():
            taken.release()
            await release.wait()

    for _ in range(count):
        tg.start_soon(one)
    # No deadline: this counts slots, and a loaded host takes them slowly (#1529). The suite's timeout bounds it.
    for _ in range(count):
        await taken.acquire()


async def _got_one_within(acquire: Callable[[], AbstractAsyncContextManager[Connection]], seconds: float) -> bool:
    with anyio.move_on_after(seconds):
        async with acquire():
            return True
    return False


async def test_full_build_slots_leave_reads_a_connection() -> None:
    store = MockStore("lanes", feature_matrix={"x86_64-linux": set()})
    release = anyio.Event()
    async with anyio.create_task_group() as tg:
        await _hold(tg, store.build_conn, store.build_pool.max_connections, release)

        got_a_read = await _got_one_within(store.transfer_conn, 30)
        got_a_build = await _got_one_within(store.build_conn, 0.2)
        release.set()

        assert got_a_read
        assert not got_a_build, "a build got a slot past the build pool's size"


async def test_a_build_connection_closes_when_returned_and_a_transfer_one_waits() -> None:
    """A daemon worker keeps a temporary root on each output it built or
    checked, for as long as it lives. An idle build connection kept those
    roots past the build, and `multiple-outputs.sh:80` of Nix's suite could
    not delete the output around pynixd."""
    store = MockStore("lanes-reuse", feature_matrix={"x86_64-linux": set()})

    async with store:
        async with store.build_conn():
            pass
        async with store.transfer_conn():
            pass

        assert store.build_pool.all_conns == []
        assert store.build_pool.idle_conns == []
        assert len(store.transfer_pool.idle_conns) == 1


async def test_state_shows_each_pool_and_who_waits() -> None:
    store = MockStore("lanes-state", feature_matrix={"x86_64-linux": set()})
    ctx = PynixdContext(settings=PynixdSettings(), _stores={StoreId("lanes-state"): store})
    release = anyio.Event()
    async with anyio.create_task_group() as tg:
        await _hold(tg, store.build_conn, store.build_pool.max_connections, release)

        async def one_more_build() -> None:
            async with store.build_conn():
                pass

        tg.start_soon(one_more_build)
        await anyio.sleep(0.1)

        stores = collect(ctx, ["stores"]).stores
        release.set()

        assert stores is not None
        pools = stores["lanes-state"].pools
        assert pools["build"].in_use == pools["build"].slots
        assert pools["build"].waiting == 1
        assert pools["transfer"].waiting == 0


async def test_a_closed_pool_sweeps_what_returns_after_it() -> None:
    """A reconnect closes the pools of a store that runs on. The old sweep
    unwinds after the close, and the next idle connection still gets one.
    nixidae/nixidae#1143."""
    store = MockStore("lanes-sweep", feature_matrix={"x86_64-linux": set()})
    pool = store.transfer_pool
    async with store:
        async with store.transfer_conn():
            pass
        old = pool._sweep  # noqa: SLF001 -- the sweep's life is the unit
        assert old is not None
        await pool.close()
        async with store.transfer_conn():
            pass
        new = pool._sweep  # noqa: SLF001
        assert new is not None
        assert new is not old
        await anyio.sleep(0)
        assert pool._sweep is new, "the old sweep's unwind cleared the new one"  # noqa: SLF001


async def test_a_closed_store_keeps_no_idle_connection() -> None:
    """No sweep runs there, so an idle connection would never expire."""
    store = MockStore("lanes-closed", feature_matrix={"x86_64-linux": set()})
    async with store.transfer_conn():
        pass
    assert store.transfer_pool.idle_conns == []
    assert store.transfer_pool.all_conns == []


def test_a_spec_sizes_the_pools() -> None:
    """A high ceiling is a configuration; the build limit decides below it. Issue #98."""
    store = MockStore("lanes-size", feature_matrix={"x86_64-linux": set()})
    assert store._pool_sizes(StoreSpecBase()) == (48, 16)  # noqa: SLF001 -- the sizing is the unit
    assert store._pool_sizes(StoreSpecBase(max_connections=400)) == (300, 100)  # noqa: SLF001
    assert store._pool_sizes(StoreSpecBase(max_connections=400, transfer_connections=20)) == (380, 20)  # noqa: SLF001


async def test_a_transfer_inside_a_build_connection_reuses_an_idle_connection() -> None:
    """A build pushes inputs and pulls outputs while it holds its build
    connection. A new connection for each one cost a handshake each: 1117 in
    one apply. nixidae/nixidae#1075."""
    store = MockStore("lanes-nested", feature_matrix={"x86_64-linux": set()})

    async with store:
        async with store.build_conn():
            async with store.transfer_conn() as first:
                pass
            async with store.transfer_conn() as second:
                pass

        assert first is second
        assert [conn for conn, _ in store.transfer_pool.idle_conns] == [first]


async def test_a_transfer_inside_a_build_connection_skips_a_full_pool() -> None:
    """A push holds a local connection and waits for the builder; a pull holds
    the builder and waits for local. Without the skip, full pools on both
    deadlock the two against each other."""
    store = MockStore("lanes-skip", feature_matrix={"x86_64-linux": set()})
    release = anyio.Event()
    got_one = False
    async with anyio.create_task_group() as tg:
        await _hold(tg, store.transfer_conn, store.transfer_pool.max_connections, release)
        async with store.build_conn():
            got_one = await _got_one_within(store.transfer_conn, 1)
        release.set()

    assert got_one


async def test_a_connection_taken_inside_a_build_one_keeps_the_skip_after_it() -> None:
    """The pull runs after the build connection went back, under the
    connection that roots the outputs. It must still skip a full pool, or a
    pull and a push deadlock. nixidae/nixidae#1075."""
    store = MockStore("lanes-held", feature_matrix={"x86_64-linux": set()})
    release = anyio.Event()
    got_one = False
    async with anyio.create_task_group() as tg:
        await _hold(tg, store.transfer_conn, store.transfer_pool.max_connections, release)
        async with contextlib.AsyncExitStack() as held:
            async with store.build_conn():
                await held.enter_async_context(store.transfer_conn())
            got_one = await _got_one_within(store.transfer_conn, 1)
        release.set()

    assert got_one
