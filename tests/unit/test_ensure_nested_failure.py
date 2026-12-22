"""What a client reads when the producer of a dynamic derivation fails.

`builtins.outputOf failingProducer.outPath "out"` gives a nested derived path.
The goal that makes the derivation fails, so no derivation arrives, and the
goal of the nested path has nothing to build.

`DerivationTrampolineGoal` at `derivation-trampoline-goal.cc:107` of Nix
answers "failed to obtain derivation of '<outer>'". pynixd answered
`pynixd: nested derived path did not produce out: <path>!out!out`, which names
an internal state and prints the separator that Nix does not print.

`dyn-drv/failing-outer.sh:48` reads the sentence of Nix. Refs nixidae/nixidae#214.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

import pytest

from nix_daemon_protocol.derived_path import DerivedPath
from pynixd.build_result import result_succeeded
from pynixd.goals.ensure import EnsureDerivedPathGoal
from pynixd.goals.results import GoalResult, goal_failure, goal_success
from pynixd.serde import BuildMode, BuildResultStatus, StorePath
from tests.goal_group import result_of

if TYPE_CHECKING:
    from pynixd.goals.engine import GoalEngine

PRODUCER = "/nix/store/00000000000000000000000000000001-failing-producer.drv"


class FakeOuterGoal:
    """The goal that makes the derivation, and it fails."""

    may_reach_a_root_goal = True
    """An ensure goal can reach a root goal of the request. Issue nixidae/nixidae#246."""

    def note_a_parent(self) -> None:
        """The goal of the nested path waits for this one."""

    async def subscribe_many(self, clients: list[Any]) -> None:
        del clients

    async def result(self) -> GoalResult:
        return goal_failure("Cannot build 'failing-producer.drv'.", BuildResultStatus.PERMANENT_FAILURE)


class FakeEngine:
    ctx = None

    async def hold_what_it_made(self, result: Any) -> None:
        del result

    async def get_ensure_derived_path_goal(
        self, dp: Any, build_mode: int, substituter_ids: Any, *, keys: object = (), deferrable: bool = False
    ) -> FakeOuterGoal:
        del dp, build_mode, substituter_ids
        return FakeOuterGoal()


def _goal() -> EnsureDerivedPathGoal:
    return EnsureDerivedPathGoal(
        engine=cast("GoalEngine", FakeEngine()),
        derived_path=DerivedPath(f"{PRODUCER}!out!out"),
        build_mode=BuildMode.NORMAL,
        substituter_ids=(),
    )


@pytest.mark.anyio
async def test_the_message_names_the_derivation_that_never_arrived() -> None:
    result = await result_of(_goal())

    assert not result_succeeded(result.result)
    assert str(result.result.error_msg) == f"failed to obtain derivation of '{PRODUCER}^out'"


INNER = "/nix/store/00000000000000000000000000000002-inner.drv"


class FakeProducerGoal(FakeOuterGoal):
    """The goal that makes the derivation, and it succeeds."""

    async def result(self) -> GoalResult:
        made = goal_success(BuildResultStatus.BUILT)
        made.resolved_outputs = {"out": StorePath(path=INNER)}
        return made


class FakeInnerGoal(FakeOuterGoal):
    """The goal of the derivation the producer made, and its check fails."""

    parents = 0

    def note_a_parent(self) -> None:
        self.parents += 1

    async def result(self) -> GoalResult:
        return goal_failure("may not be deterministic", BuildResultStatus.NOT_DETERMINISTIC)


class FakeTwoStepEngine(FakeEngine):
    def __init__(self) -> None:
        self.inner = FakeInnerGoal()

    async def get_ensure_derived_path_goal(
        self, dp: Any, build_mode: int, substituter_ids: Any, *, keys: object = (), deferrable: bool = False
    ) -> FakeOuterGoal:
        del build_mode, substituter_ids
        return self.inner if INNER in str(dp) else FakeProducerGoal()


@pytest.mark.anyio
async def test_the_failure_of_the_made_derivation_reaches_the_client_once() -> None:
    """`derivation-trampoline-goal.cc:161` marks the goals of the made derivation `preserveFailure`.

    `amDone` (`goal.cc:221`) then writes no `error:` block for them, and the request's error is the one the client
    reads. A parent mark would make pynixd's inner goal write the block a second time.
    """
    engine = FakeTwoStepEngine()
    goal = EnsureDerivedPathGoal(
        engine=cast("GoalEngine", engine),
        derived_path=DerivedPath(f"{PRODUCER}!out!out"),
        build_mode=BuildMode.CHECK,
        substituter_ids=(),
    )
    result = await result_of(goal)

    assert result.result.status == BuildResultStatus.NOT_DETERMINISTIC
    assert engine.inner.parents == 0


@pytest.mark.anyio
async def test_the_status_says_a_dependency_failed() -> None:
    """`derivation-trampoline-goal.cc:105` gives `DependencyFailed`."""
    result = await result_of(_goal())

    assert result.result.status == BuildResultStatus.DEPENDENCY_FAILED
