"""The locks and limits of the outputs that stay on a builder (``pynixd/output_holds.py``).

``docs/design/liveness.md``, part E: a builder that stops answering costs its own builds a pull, and no request of
another store anything.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import anyio
import anyio.lowlevel
import pytest

from nix_daemon_protocol.ids import RequestId, StoreId
from nix_daemon_protocol.logging import reply_error
from nix_daemon_protocol.store_path import StorePath
from pynixd import output_holds
from pynixd.build_queue import BuildQueue
from pynixd.deferred import DeferredPath
from pynixd.exceptions import BackendError, InfrastructureError
from pynixd.output_holds import OutputHolds
from pynixd.serde import AddTempRootRequest, AddTempRootsRequest, QueryValidPathsRequest, QueryValidPathsResponse
from tests._conftest.execution import request
from tests._conftest.probe import info

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

A, B, C = (StorePath(f"/nix/store/{n:032d}-out") for n in (1, 2, 3))
WEDGED, FINE = StoreId("wedged"), StoreId("fine")
ONE, TWO = RequestId(1), RequestId(2)
SOON = 5.0
"""Far under the limit of a hold and over what a busy test host needs."""


class Conn:
    """A daemon worker's connection: it roots what it answered, until it closes."""

    def __init__(self, answers: Callable[[Conn], Awaitable[None]] | None, deleted: set[StorePath]) -> None:
        self.deleted = deleted
        self.standard_features: frozenset[str] = frozenset()
        self.holds_roots = False
        self.rooted: set[StorePath] = set()
        self.closed = False
        self.asked = 0
        self.answers = answers
        self.closes: Callable[[], Awaitable[None]] | None = None

    async def call(self, request: AddTempRootRequest | AddTempRootsRequest | QueryValidPathsRequest, **_: Any) -> Any:
        if self.closed:
            raise ConnectionError("closed")
        if isinstance(request, QueryValidPathsRequest):
            assert request.paths <= self.rooted, "a path that is asked before it is rooted may go in between"
            return QueryValidPathsResponse(paths=set(request.paths) - self.deleted)
        self.asked += 1
        if self.answers is not None:
            await self.answers(self)
        self.rooted |= {request.path} if isinstance(request, AddTempRootRequest) else set(request.paths)

    async def close(self) -> None:
        self.closed = True
        # As the drain of a real one: a cancel can land here.
        await anyio.lowlevel.checkpoint()
        if self.closes is not None:
            await self.closes()


class Builder:
    def __init__(self, store_id: StoreId) -> None:
        self.store_id = store_id
        self.conns: list[Conn] = []
        self.deleted: set[StorePath] = set()
        """What a collection took. A root on it succeeds all the same."""
        self.opens: Callable[[], Awaitable[None]] | None = None
        self.answers: Callable[[Conn], Awaitable[None]] | None = None

    async def open_hold(self) -> Any:
        if self.opens is not None:
            await self.opens()
        self.conns.append(Conn(self.answers, self.deleted))
        return self.conns[-1]

    @property
    def rooted(self) -> set[StorePath]:
        """What an open connection roots."""
        return {path for conn in self.conns if not conn.closed for path in conn.rooted}


class Gate:
    """Something that is asked and answers only when the test says so."""

    def __init__(self) -> None:
        self.asked = anyio.Event()
        self.answer = anyio.Event()

    async def __call__(self, _conn: Conn | None = None) -> None:
        self.asked.set()
        await self.answer.wait()


@pytest.mark.parametrize("where", ["opens", "answers"])
async def test_a_silent_builder_stops_no_other_store_and_no_end_of_a_request(where: str) -> None:
    holds, silent = OutputHolds(), Gate()
    wedged, fine = Builder(WEDGED), Builder(FINE)
    setattr(wedged, where, silent)

    async with anyio.create_task_group() as tg:
        tg.start_soon(holds.hold, wedged, [A], {ONE})
        await silent.asked.wait()
        with anyio.fail_after(SOON):
            await holds.hold(fine, [B], {TWO})
            assert holds.holding(FINE)
            await holds.release(TWO)
        assert not holds.holding(FINE)
        assert fine.conns[0].closed
        tg.cancel_scope.cancel()

    assert not holds.holding(WEDGED)
    assert all(conn.closed for conn in wedged.conns)


@pytest.mark.parametrize("where", ["opens", "answers"])
async def test_a_hold_that_is_cut_leaves_nothing(where: str) -> None:
    holds, wedged = OutputHolds(), Builder(WEDGED)
    setattr(wedged, where, Gate())

    with pytest.raises(TimeoutError), anyio.fail_after(0.05):
        await holds.hold(wedged, [A], {ONE})

    assert not holds.holding(WEDGED)
    assert all(conn.closed for conn in wedged.conns)


async def test_a_cut_request_keeps_the_roots_of_the_others_until_the_next_hold_moves_them() -> None:
    holds, store = OutputHolds(), Builder(WEDGED)
    await holds.hold(store, [A], {ONE})
    [first] = store.conns
    first.answers = Gate()

    with pytest.raises(TimeoutError), anyio.fail_after(0.05):
        await holds.hold(store, [B], {TWO})
    assert not first.closed, "it still roots the output of the first request"
    assert holds.holding(WEDGED)
    assert holds.outputs(WEDGED) == {A}

    asked = first.asked
    await holds.hold(store, [B], {TWO})
    assert first.asked == asked, "its next answer belongs to the request that was cut"
    assert first.closed
    assert store.rooted == {A, B}


async def test_a_broken_connection_is_replaced_with_the_paths_of_every_request() -> None:
    holds, store = OutputHolds(), Builder(FINE)
    await holds.hold(store, [A], {ONE})
    await holds.hold(store, [C], {ONE})
    assert len(store.conns) == 1
    await store.conns[0].close()

    await holds.hold(store, [B], {TWO})

    assert store.rooted == {A, B, C}
    await holds.release(TWO)
    assert store.rooted == {A, B, C}, "the first request still needs its output"
    await holds.release(ONE)
    assert store.rooted == set()


async def test_a_broken_connection_with_no_way_back_keeps_the_machine_for_the_others() -> None:
    holds, store = OutputHolds(), Builder(FINE)
    await holds.hold(store, [A], {ONE})
    await store.conns[0].close()

    async def refused() -> None:
        raise ConnectionError("refused")

    store.opens = refused
    with pytest.raises(ConnectionError):
        await holds.hold(store, [B], {TWO})

    assert holds.holding(FINE)
    assert holds.outputs(FINE) == {A}
    await holds.release(ONE)
    assert not holds.holding(FINE)


async def test_an_output_deleted_while_nothing_rooted_it_is_held_no_more() -> None:
    holds, store = OutputHolds(), Builder(FINE)
    await holds.hold(store, [A], {ONE})
    await store.conns[0].close()
    store.deleted.add(A)

    assert await holds.hold(store, [B], {TWO})

    assert holds.outputs(FINE) == {B}


async def test_the_first_hold_of_an_output_that_is_gone_fails() -> None:
    holds, store = OutputHolds(), Builder(FINE)
    store.deleted.add(A)

    with pytest.raises(InfrastructureError, match="no longer holds"):
        await holds.hold(store, [A], {ONE})

    assert not holds.holding(FINE)
    assert store.conns[0].closed


async def test_a_hold_whose_own_output_is_gone_fails() -> None:
    """A builder that restarted ended the build's connection too, so nothing rooted the output until now."""
    holds, store = OutputHolds(), Builder(FINE)
    await holds.hold(store, [A], {ONE})
    await store.conns[0].close()
    store.deleted.add(B)

    with pytest.raises(InfrastructureError, match="no longer holds"):
        await holds.hold(store, [B], {TWO})

    assert store.conns[1].closed
    assert holds.outputs(FINE) == {A}
    assert await holds.hold(store, [C], {TWO})
    assert store.rooted == {A, C}


async def test_a_refusal_keeps_the_connection() -> None:
    holds, store = OutputHolds(), Builder(FINE)
    await holds.hold(store, [A], {ONE})

    async def refuses(_conn: Conn) -> None:
        raise reply_error(BackendError("no such path"))

    [conn] = store.conns
    conn.answers = refuses
    with pytest.raises(BackendError):
        await holds.hold(store, [B], {TWO})
    assert not conn.closed
    assert holds.outputs(FINE) == {A}

    conn.answers = None
    await holds.hold(store, [B], {TWO})
    assert store.conns == [conn]
    assert conn.rooted == {A, B}


async def test_a_release_during_a_hold_leaves_its_connection_to_the_hold() -> None:
    holds, store, slow = OutputHolds(), Builder(FINE), Gate()
    await holds.hold(store, [A], {ONE})
    [conn] = store.conns
    conn.answers = slow

    async with anyio.create_task_group() as tg:
        tg.start_soon(holds.hold, store, [B], {TWO})
        await slow.asked.wait()
        await holds.release(ONE)
        assert not conn.closed
        slow.answer.set()

    assert holds.holding(FINE)
    assert store.rooted == {A, B}
    await holds.release(TWO)
    assert conn.closed


async def test_a_request_that_ends_before_its_hold_is_not_held() -> None:
    holds, store, slow = OutputHolds(), Builder(FINE), Gate()
    store.answers = slow
    holders = {ONE}

    answers: list[bool] = []

    async def hold() -> None:
        answers.append(await holds.hold(store, [A], holders))

    async with anyio.create_task_group() as tg:
        tg.start_soon(hold)
        await slow.asked.wait()
        assert not holds.holding(FINE), "nothing is held before the store said so"
        # As the queue does it: the build first, then the holds.
        holders.discard(ONE)
        await holds.release(ONE)
        slow.answer.set()

    assert not holds.holding(FINE), "no release comes any more, and the provisioner would never end the machine"
    assert answers == [False]
    assert store.conns[0].closed


async def test_closes_that_never_return_cost_one_release_one_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(output_holds, "CLOSE_LIMIT", 0.3)
    holds = OutputHolds()
    stores = [Builder(StoreId(f"wedged-{n}")) for n in range(8)]
    for store in stores:
        await holds.hold(store, [A], {ONE})
        store.conns[0].closes = Gate()

    began = anyio.current_time()
    await holds.release(ONE)

    assert anyio.current_time() - began < 1.2, "eight limits one after the other are 2.4 s"
    assert all(store.conns[0].closed for store in stores)


async def test_a_cancelled_release_closes_every_connection() -> None:
    holds = OutputHolds()
    stores = [Builder(StoreId(f"builder-{n}")) for n in range(3)]
    for store in stores:
        await holds.hold(store, [A], {ONE})

    with anyio.CancelScope() as scope:
        scope.cancel()
        await holds.release(ONE)

    assert [store.conns[0].closed for store in stores] == [True, True, True]


async def test_a_request_that_joins_a_held_build_keeps_its_outputs() -> None:
    queue, store = BuildQueue(), Builder(FINE)
    build_id, _ = await queue.enqueue(request("x", outputs={"out": str(A)}), from_goal_path=True, goal_request_id=ONE)
    build = queue.by_id[build_id]
    await queue.holds.hold(store, [A], build.holders)
    build.held_outputs = {A: DeferredPath(info(str(A)), (), held_by=FINE)}

    joined, _ = await queue.enqueue(request("x", outputs={"out": str(A)}), from_goal_path=True, goal_request_id=TWO)
    assert joined == build_id
    await queue.release_request(ONE)

    assert queue.holds.holding(FINE)
    assert store.rooted == {A}
    await queue.release_request(TWO)
    assert store.rooted == set()
