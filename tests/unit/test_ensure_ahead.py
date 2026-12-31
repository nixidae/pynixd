"""A goal that must build holds its build in the scheduler's backlog while its inputs build. nixidae/nixidae#1740."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

import pytest

from nix_daemon_protocol.derived_path import DerivedPath
from pynixd.goals.ensure import EnsureDerivedPathGoal
from pynixd.goals.results import GoalResult, goal_failure
from pynixd.serde import BuildMode, BuildResultStatus
from pynixd.terms import NO_TERMS, Terms
from tests.goal_fakes import FakeBuildGoal
from tests.goal_group import result_of
from tests.unit.test_ensure_impure_input import FIXED_DRV, FakeChildGoal, FakeEngine

if TYPE_CHECKING:
    from collections.abc import Callable

    from pynixd.goals.engine import GoalEngine
    from pynixd.serde import BasicDerivation, BuildDerivationRequest

EVENTS: list[tuple[str, str]] = []


class _Child(FakeChildGoal):
    async def result(self) -> GoalResult:
        EVENTS.append(("input", ""))
        return await super().result()


class _FailedChild(FakeChildGoal):
    async def result(self) -> GoalResult:
        EVENTS.append(("input", ""))
        return goal_failure("the input failed", BuildResultStatus.MISC_FAILURE)


class _Build(FakeBuildGoal):
    async def start(self) -> None:
        EVENTS.append(("queued", str(self.request.drv_path)))

    async def result(self) -> GoalResult:
        EVENTS.append(("built", str(self.request.drv_path)))
        return await super().result()


class _Engine(FakeEngine):
    async def expect(
        self,
        drv_path: str,
        derivation: BasicDerivation,
        build_mode: Any,
        clients: Any,
        route: Any = None,
        terms: Terms = NO_TERMS,
        *,
        tell: Any,
    ) -> Callable[[], None]:
        del build_mode, clients, route, tell
        self.early_features.append(set(terms.features))
        EVENTS.append(("expect", f"{drv_path} {derivation.platform}"))
        return lambda: EVENTS.append(("release", drv_path))

    async def get_build_derivation_goal(self, request: BuildDerivationRequest) -> FakeBuildGoal:
        goal = _Build(request)
        self.build_goals.append(goal)
        return goal


async def _run(child: type[FakeChildGoal]) -> list[tuple[str, str]]:
    EVENTS.clear()
    engine = _Engine()
    engine.child_goal = child
    goal = EnsureDerivedPathGoal(
        engine=cast("GoalEngine", engine),
        derived_path=DerivedPath(f"{FIXED_DRV}!out"),
        build_mode=BuildMode.NORMAL,
        substituter_ids=(),
    )
    await result_of(goal)
    return list(EVENTS)


@pytest.mark.anyio
async def test_a_build_is_held_from_before_its_inputs_until_it_reaches_the_queue() -> None:
    assert await _run(_Child) == [
        ("expect", f"{FIXED_DRV} x86_64-linux"),
        ("input", ""),
        ("queued", FIXED_DRV),
        ("release", FIXED_DRV),
        ("built", FIXED_DRV),
    ]


@pytest.mark.anyio
async def test_a_build_whose_input_failed_is_released() -> None:
    assert await _run(_FailedChild) == [
        ("expect", f"{FIXED_DRV} x86_64-linux"),
        ("input", ""),
        ("release", FIXED_DRV),
    ]
