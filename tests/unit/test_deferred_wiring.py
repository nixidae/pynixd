"""The seams of deferred inputs: who sets them, who sizes them, and what a lost one does to the build.

``docs/design/deferred-inputs.md``, nixidae/nixidae#2022.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest

from nix_daemon_protocol.derived_path import DerivedPath
from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.store_path import StorePath
from pynixd.build_queue import BuildQueue
from pynixd.deferred import DeferredPath
from pynixd.goals.engine import GoalEngine
from pynixd.goals.ensure import EnsureDerivedPathGoal
from pynixd.placement import TransferEstimator
from pynixd.reach import ANYWHERE, Reach
from pynixd.serde import BuildMode, BuildResultStatus, QueryValidPathsRequest, QueryValidPathsResponse
from pynixd.serde.auth import Role
from pynixd.staging import InputsUnavailable, Staged
from pynixd.terms import Terms
from tests._conftest.execution import FakeConn, FakeLocal, Streamed, fake_executor, queued
from tests._conftest.placement import FakeStore
from tests._conftest.probe import info

if TYPE_CHECKING:
    from collections.abc import Iterable

    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd.context import PynixdContext

INPUT = "/nix/store/11111111111111111111111111111111-clang"
LIBC = "/nix/store/22222222222222222222222222222222-glibc"


@pytest.mark.anyio
@pytest.mark.parametrize("holder", [None, StoreId("aws-1")])
async def test_a_lost_deferred_input_fails_the_build_by_name_even_wrapped(holder: StoreId | None) -> None:
    """A task group on the way wraps the error; the build still fails as a failed substitute, not as a crash. The goals
    build again what a builder held, and not what a cache no longer serves (``docs/design/end-notice.md``)."""
    queue = BuildQueue()
    build = await queued(queue, input_srcs=[INPUT])
    build.absent_inputs = {StorePath(INPUT): DeferredPath(info(INPUT), (), held_by=holder)}
    builder = FakeStore(StoreId("aws"))
    executor = fake_executor(queue, {builder.store_id: builder})

    async def lost(*_args: Any, **_kwargs: Any) -> Any:
        raise ExceptionGroup("staging", [InputsUnavailable(str(build.request.drv_path), [StorePath(INPUT)])])

    executor._build_remote = lost  # type: ignore[method-assign]  # noqa: SLF001 -- the remote path is the input
    await executor.run(build, builder)

    result = build.answer.result().result
    assert result.status == BuildResultStatus.TRANSIENT_FAILURE
    assert "some substitutes for the inputs" in str(result.error_msg)
    assert INPUT in str(result.error_msg)
    assert build.lost_inputs == ({StorePath(INPUT)} if holder else set())


@pytest.mark.anyio
async def test_placement_sizes_a_deferred_input_from_its_narinfo() -> None:
    build = await queued(BuildQueue(), input_srcs=[INPUT])
    build.absent_inputs = {StorePath(INPUT): DeferredPath(info(INPUT, LIBC, nar_size=7000), ("r2",))}

    sizes = await TransferEstimator._input_closure(build, FakeLocal([info(LIBC, nar_size=300)]))  # type: ignore[arg-type]  # noqa: SLF001 -- the step under test

    assert sizes == {StorePath(INPUT): 7000, StorePath(LIBC): 300}


class _Recorded(Staged):
    def __init__(self, events: list[str]) -> None:
        super().__init__("x.drv", FakeLocal([]), {StorePath(INPUT): DeferredPath(info(INPUT), ("r2",))}, None)
        self.events = events
        self.asked: list[set[str]] = []

    async def into_local(self, paths: Iterable[StorePath], target: object = None) -> set[StorePath]:
        del target
        self.events.append("import")
        self.asked.append({str(p) for p in paths})
        return set()


@pytest.mark.anyio
async def test_a_deferred_input_the_builder_lacks_is_imported_before_the_push() -> None:
    """The push reads the local store, so the import goes between the builder's answer and the copy."""
    events: list[str] = []

    async def lacks_all(request: WireRequest) -> QueryValidPathsResponse:
        if isinstance(request, QueryValidPathsRequest):
            events.append("check")
        return QueryValidPathsResponse(paths=set())

    queue = BuildQueue()
    store = FakeStore(StoreId("aws"))
    store.answer = lacks_all
    build = await queued(queue, input_srcs=[INPUT])
    executor = fake_executor(queue, {store.store_id: store}, local=FakeLocal([]), stream=Streamed(events))
    staged = _Recorded(events)

    await executor.remote.prepare_build(build, store, FakeConn(events=events), staged)

    assert events == ["hold", "check", "import", "copy"]
    assert staged.asked == [{INPUT}]


class _Scheduler:
    def __init__(self, here: bool, *, defers_inputs: bool = True) -> None:
        self.here = here
        self.defers_inputs = defers_inputs
        self.asked: list[str] = []

    async def reach(self, _options: object, _clients: object) -> Reach:
        return ANYWHERE

    async def can_build_here(self, platform: str, features: set[str], _options: object) -> bool:
        self.asked.append(platform)
        self.features = features
        return self.here


def _parent(scheduler: _Scheduler | None, *, fallback: bool = False) -> EnsureDerivedPathGoal:
    ctx = SimpleNamespace(scheduler=scheduler, trust=SimpleNamespace(experimental_features=set()))
    goal = EnsureDerivedPathGoal(
        engine=GoalEngine(cast("PynixdContext", ctx), Role.ADMIN),
        derived_path=DerivedPath("/nix/store/00000000000000000000000000000000-engine.drv!out"),
        build_mode=BuildMode.NORMAL,
        substituter_ids=(),
    )
    goal._watchers.append(SimpleNamespace(pynixd_options={}, options=SimpleNamespace(try_fallback=int(fallback))))  # type: ignore[arg-type]  # noqa: SLF001 -- the client of the goal
    return goal


def _parsed(platform: str = "aarch64-linux") -> Any:
    return SimpleNamespace(
        is_impure=False,
        is_fixed_output=False,
        should_resolve=lambda *, ca_derivations: False,
        output_paths=lambda: {"out": StorePath("/nix/store/33333333333333333333333333333333-engine")},
        required_system_features=set(),
        platform=platform,
    )


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("here", "fallback", "expected"), [(False, False, True), (True, False, False), (False, True, False)]
)
async def test_inputs_wait_only_for_a_derivation_the_local_store_cannot_build(
    here: bool, fallback: bool, expected: bool
) -> None:
    goal = _parent(_Scheduler(here), fallback=fallback)

    assert await goal._lets_inputs_wait(_parsed()) is expected  # noqa: SLF001 -- the policy under test


@pytest.mark.anyio
async def test_a_scheduler_that_stages_nothing_is_never_asked() -> None:
    """Without an importer no input waits, and the goal pays no capability check for asking."""
    scheduler = _Scheduler(here=False, defers_inputs=False)

    assert await _parent(scheduler)._lets_inputs_wait(_parsed()) is False  # noqa: SLF001 -- the policy under test
    assert await _parent(None)._lets_inputs_wait(_parsed()) is False  # noqa: SLF001 -- the policy under test
    assert scheduler.asked == []


@pytest.mark.anyio
async def test_a_memory_limit_counts_for_whether_this_host_can_build() -> None:
    """A host that cannot hold the limit does not build it, so the inputs need not come here."""
    goal = _parent(scheduler := _Scheduler(here=False))
    goal._terms = Terms(memory=1 << 30)  # noqa: SLF001 -- what the rules said

    await goal._lets_inputs_wait(_parsed())  # noqa: SLF001 -- the policy under test

    assert scheduler.features == {"pynixd-memory-limit"}
