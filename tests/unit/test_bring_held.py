"""What only a machine holds comes here once its provider takes the machine back (``docs/design/end-notice.md``)."""

from __future__ import annotations

import contextlib
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import anyio
import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, RequestId, StoreId
from nix_daemon_protocol.store_path import StorePath
from pynixd.config import PynixdSettings
from pynixd.context import PynixdContext
from pynixd.deferred import DeferredPath
from pynixd.exceptions import BackendError
from pynixd.scheduler import Scheduler
from pynixd.serde import DerivationOutput, QueryValidPathsRequest, QueryValidPathsResponse
from tests._conftest.probe import info
from tests.functional.mock_store import MockStore
from tests.unit.test_local_build_slots import _options, _request

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Collection

    from pynixd.execution import HoldConn

MACHINE = StoreId("aws-arm-big-1")
GB = 1_000_000_000


class _Conn:
    """A connection that roots all it is asked to."""

    standard_features: frozenset[str] = frozenset()
    holds_roots = False

    async def call(self, request: Any, **_: Any) -> Any:
        return (
            QueryValidPathsResponse(paths=set(request.paths)) if isinstance(request, QueryValidPathsRequest) else None
        )

    async def close(self) -> None:
        pass


class _Holder:
    store_id = MACHINE

    async def open_hold(self) -> HoldConn:
        return _Conn()  # type: ignore[return-value]  # the hold roots and closes, no more


@dataclass
class _Case:
    scheduler: Scheduler
    pulled: list[set[str]] = field(default_factory=list)
    rooted: list[set[str]] = field(default_factory=list)
    open_roots: int = 0
    during: Callable[[], None] = lambda: None
    fails: set[str] = field(default_factory=set)

    async def held(self, name: str, *sizes: int, request_id: int = 7, refers_to: int | None = None) -> None:
        """A build that ended, and left one output of each of *sizes* on the machine. *refers_to*: and one more path of this
        size, which it did not make."""
        build_id, _ = await self.scheduler.queue.enqueue(
            _request(name), from_goal_path=True, goal_request_id=RequestId(request_id), options=_options(1)
        )
        build = self.scheduler.queue.by_id[build_id]
        paths = {StorePath(f"/nix/store/{name * 32}-{index}"): size for index, size in enumerate(sizes)}
        build.request.derivation.outputs = {str(path): DerivationOutput(path=str(path)) for path in paths}
        if refers_to is not None:
            paths[StorePath(f"/nix/store/{name * 32}-lib")] = refers_to
        build.held_outputs = {
            path: DeferredPath(info(str(path), nar_size=size), (), held_by=MACHINE) for path, size in paths.items()
        }
        await self.scheduler.queue.holds.hold(_Holder(), set(paths), {RequestId(request_id)})

    def leaves(self) -> None:
        """The machine is gone, and its store with it."""
        del self.scheduler.ctx._stores[MACHINE]
        self.scheduler.forget_store(MACHINE)


@pytest.fixture
def case(monkeypatch: pytest.MonkeyPatch) -> _Case:
    stores = {
        LOCAL_STORE_ID: MockStore(LOCAL_STORE_ID, feature_matrix={"x86_64-linux": set()}),
        MACHINE: MockStore(MACHINE, feature_matrix={"aarch64-linux": set()}),
    }
    case = _Case(Scheduler(PynixdContext(settings=PynixdSettings(), _stores=stores)))  # type: ignore[arg-type]

    @contextlib.asynccontextmanager
    async def roots() -> AsyncIterator[Any]:
        async def hold(paths: Collection[StorePath]) -> None:
            case.rooted.append({str(path) for path in paths})

        case.open_roots += 1
        try:
            yield hold
        finally:
            case.open_roots -= 1

    async def pull_held(store_id: StoreId, paths: Collection[StorePath]) -> set[StorePath]:
        assert store_id == MACHINE
        names = {str(path) for path in paths}
        assert names in case.rooted, "a path that comes here is rooted first"
        case.pulled.append(names)
        case.during()
        if names & case.fails:
            raise BackendError("the machine is gone")
        return set(paths)

    monkeypatch.setattr(case.scheduler, "_staging_roots", roots)
    monkeypatch.setattr(case.scheduler.executor, "pull_held", pull_held)
    return case


def _path(name: str, index: int = 0) -> str:
    return f"/nix/store/{name * 32}-{index}"


async def test_the_smallest_comes_first_and_a_later_one_too(case: _Case) -> None:
    await case.held("1", 5 * GB, 1)
    await case.held("2", 10)

    async with anyio.create_task_group() as tg:
        tg.start_soon(case.scheduler.bring_held, MACHINE, None)
        await anyio.wait_all_tasks_blocked()
        assert case.pulled == [{_path("2")}, {_path("1"), _path("1", 1)}]

        await case.held("3", 30)
        await anyio.wait_all_tasks_blocked()
        assert case.pulled[2:] == [{_path("3")}]
        tg.cancel_scope.cancel()


async def test_what_the_bucket_gets_stays_there(case: _Case) -> None:
    """The machine uploads it, and the next one takes it from the bucket. A build with one such path waits for it too."""
    await case.held("1", 10, 2 * GB)
    await case.held("2", GB)
    await case.held("3", GB - 1)

    async with anyio.create_task_group() as tg:
        tg.start_soon(case.scheduler.bring_held, MACHINE, GB)
        await anyio.wait_all_tasks_blocked()
        tg.cancel_scope.cancel()

    assert case.pulled == [{_path("3")}]


async def test_a_small_output_of_a_large_library_comes_here(case: _Case) -> None:
    """The machine puts only the results of builds with a large output into the bucket."""
    await case.held("1", 10, refers_to=2 * GB)
    async with anyio.create_task_group() as tg:
        tg.start_soon(case.scheduler.bring_held, MACHINE, GB)
        await anyio.wait_all_tasks_blocked()
        tg.cancel_scope.cancel()
    assert case.pulled == [{_path("1"), f"/nix/store/{'1' * 32}-lib"}]


async def test_a_pull_that_fails_leaves_the_others(case: _Case) -> None:
    case.fails = {_path("1")}
    await case.held("1", 1)
    await case.held("2", 2)

    async with anyio.create_task_group() as tg:
        tg.start_soon(case.scheduler.bring_held, MACHINE, None)
        await anyio.wait_all_tasks_blocked()
        tg.cancel_scope.cancel()

    assert case.pulled == [{_path("1")}, {_path("2")}], "each one once"


async def test_what_came_is_rooted_until_the_last_request_ends_also_after_the_machine(case: _Case) -> None:
    await case.held("1", 1, request_id=7)
    await case.held("2", 2, request_id=8)
    ended = anyio.Event()

    async def bring() -> None:
        await case.scheduler.bring_held(MACHINE, None)
        ended.set()

    async with anyio.create_task_group() as tg:
        tg.start_soon(bring)
        await anyio.wait_all_tasks_blocked()
        case.leaves()
        await case.scheduler.queue.release_request(RequestId(7))
        await anyio.wait_all_tasks_blocked()
        assert case.open_roots == 1
        assert not ended.is_set()

        await case.scheduler.queue.release_request(RequestId(8))
        with anyio.fail_after(5):
            await ended.wait()
    assert case.open_roots == 0


async def test_a_machine_that_holds_nothing_is_watched_until_it_is_gone(case: _Case) -> None:
    async with anyio.create_task_group() as tg:
        tg.start_soon(case.scheduler.bring_held, MACHINE, None)
        await anyio.wait_all_tasks_blocked()
        assert case.open_roots == 1
        with anyio.fail_after(5):
            case.leaves()
            await anyio.wait_all_tasks_blocked()
            assert case.open_roots == 0
