"""`PathLocks`: one adder of a path at a time, in a store with no lock files. nixidae/nixidae#1843."""

from __future__ import annotations

import anyio
import anyio.lowlevel

from pynixd_store.path_locks import PathLocks

PATH = "/nix/store/00000000000000000000000000000001-locked"


async def test_a_second_holder_of_a_path_waits_for_the_first() -> None:
    locks = PathLocks()
    entered: list[str] = []
    release = anyio.Event()

    async def first() -> None:
        async with locks.hold(PATH):
            entered.append("first")
            await release.wait()

    async def second() -> None:
        async with locks.hold(PATH):
            entered.append("second")

    async with anyio.create_task_group() as tg:
        tg.start_soon(first)
        await anyio.wait_all_tasks_blocked()
        tg.start_soon(second)
        await anyio.wait_all_tasks_blocked()
        assert entered == ["first"]
        release.set()
    assert entered == ["first", "second"]
    assert len(locks) == 0


async def test_another_path_does_not_wait() -> None:
    locks = PathLocks()
    async with locks.hold(PATH), locks.hold(PATH + "-other"):
        assert len(locks) == 2
    assert len(locks) == 0


async def test_a_cancelled_waiter_leaves_no_lock_behind() -> None:
    locks = PathLocks()

    async def waiter() -> None:
        async with locks.hold(PATH):
            await anyio.lowlevel.checkpoint()

    async with locks.hold(PATH):
        async with anyio.create_task_group() as tg:
            tg.start_soon(waiter)
            await anyio.wait_all_tasks_blocked()
            tg.cancel_scope.cancel()
        assert len(locks) == 1
    assert len(locks) == 0
