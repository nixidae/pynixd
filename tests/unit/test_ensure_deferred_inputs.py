"""An input goal answers a served output without importing it, when its parent cannot build here.

``docs/design/deferred-inputs.md``: the local store imports a deferred input only when a build needs it there.
The goal still names the output's path, so the parent can write its build, and it carries the narinfo of each
path the local store lacks, so the build knows its input closure. nixidae/nixidae#2022.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import pytest

from nix_daemon_protocol.derived_path import DerivedPath
from nix_daemon_protocol.ids import StoreId
from pynixd.deferred import DeferredPath
from pynixd.goals import substitute
from pynixd.goals.ensure import LOST_OUTPUT_TRIES, EnsureDerivedPathGoal
from pynixd.goals.results import goal_failure, goal_success
from pynixd.serde import BasicDerivation, BuildDerivationRequest, BuildMode, BuildResultStatus, StorePath
from pynixd.staging import InputsUnavailable
from pynixd.write_router import Signatures
from tests._conftest.probe import Local, Queue, Router, engine, info
from tests.goal_fakes import FakeBuildGoal, FakeChildGoal

if TYPE_CHECKING:
    from collections.abc import Collection, Mapping

    from pynixd.goals.results import GoalResult

DRV = "/nix/store/00000000000000000000000000000000-clang.drv"
OUT = "/nix/store/11111111111111111111111111111111-clang"
LIBC = "/nix/store/22222222222222222222222222222222-glibc"


@pytest.fixture(autouse=True)
def _router(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(substitute, "write_router", lambda _store: Router(Signatures.TRUSTED))


async def _defer(local: Local, queue: Queue) -> GoalResult | None:
    goals = engine(local, queue)
    async with goals.running():
        goal = await goals.get_ensure_derived_path_goal(
            DerivedPath(f"{DRV}!out"), BuildMode.NORMAL, ("cache",), deferrable=True
        )
        return await goal._defer_known_outputs({"out": StorePath(path=OUT)})  # noqa: SLF001 -- the step under test


@pytest.mark.anyio
async def test_a_served_output_is_named_and_not_imported() -> None:
    result = await _defer(Local([LIBC]), Queue({OUT: info(OUT, LIBC)}))

    assert result is not None
    assert result.resolved_outputs == {"out": StorePath(path=OUT)}
    assert result.produced_paths == set()
    assert set(result.absent) == {StorePath(path=OUT)}


@pytest.mark.anyio
async def test_an_output_no_one_serves_takes_the_usual_path() -> None:
    assert await _defer(Local([]), Queue({})) is None


@pytest.mark.anyio
async def test_a_valid_output_takes_the_usual_path() -> None:
    assert await _defer(Local([OUT]), Queue({})) is None


@pytest.mark.anyio
async def test_a_deferring_goal_and_an_importing_goal_are_two_goals() -> None:
    goals = engine(Local([]), Queue({}))
    path = DerivedPath(f"{DRV}!out")

    deferring = await goals.get_ensure_derived_path_goal(path, BuildMode.NORMAL, (), deferrable=True)
    importing = await goals.get_ensure_derived_path_goal(path, BuildMode.NORMAL, ())

    assert deferring is not importing
    assert isinstance(importing, EnsureDerivedPathGoal)
    assert not importing.deferrable


def test_a_copy_keeps_what_the_store_lacks() -> None:
    result = goal_success()
    result.absent[StorePath(path=OUT)] = DeferredPath(info(OUT), ("cache",))

    assert set(result.copy().absent) == {StorePath(path=OUT)}


class _Bringer:
    """A scheduler that pulls held outputs here, or finds them gone."""

    def __init__(self, *, losses: int = 0) -> None:
        self.substitution_queue = Queue({})
        self.brought: list[tuple[str, set[StorePath]]] = []
        self.losses = losses

    async def bring_here(
        self, drv_path: str, absent: Mapping[StorePath, DeferredPath], paths: Collection[StorePath]
    ) -> None:
        if self.losses:
            self.losses -= 1
            raise InputsUnavailable(drv_path, absent)
        self.brought.append((drv_path, set(paths)))


async def _bring(scheduler: _Bringer) -> GoalResult:
    goals = engine(Local([]), Queue({}))
    goals.ctx.scheduler = scheduler  # type: ignore[assignment]  # bring_here is all the step reads
    held = goal_success()
    held.produced_paths = {StorePath(path=OUT)}
    held.absent = {StorePath(path=OUT): DeferredPath(info(OUT), (), held_by=StoreId("aws-arm-big-1"))}
    async with goals.running():
        goal = await goals.get_ensure_derived_path_goal(DerivedPath(f"{DRV}!out"), BuildMode.NORMAL, ())
        return await goal._bring_here(held, DRV)  # noqa: SLF001 -- the step under test


@pytest.mark.anyio
async def test_a_goal_that_needs_held_outputs_here_pulls_them() -> None:
    """``docs/design/deferred-outputs.md``: a root goal's answer means valid here."""
    scheduler = _Bringer()

    result = await _bring(scheduler)

    assert scheduler.brought == [(DRV, {StorePath(path=OUT)})]
    assert result.absent == {}
    assert result.produced_paths == {StorePath(path=OUT)}


@pytest.mark.anyio
async def test_a_held_output_whose_builder_is_gone_fails_as_a_lost_input() -> None:
    result = await _bring(_Bringer(losses=1))

    assert result.result.status == BuildResultStatus.TRANSIENT_FAILURE
    assert OUT in str(result.result.error_msg)


def _held() -> GoalResult:
    """A build whose output stayed on its builder."""
    result = goal_success(BuildResultStatus.BUILT)
    result.produced_paths = {StorePath(path=OUT)}
    result.absent = {StorePath(path=OUT): DeferredPath(info(OUT), (), held_by=StoreId("aws-arm-big-1"))}
    return result


async def _build_with(
    monkeypatch: pytest.MonkeyPatch, answers: list[GoalResult], losses: int, *, deferrable: bool = False
) -> tuple[GoalResult, int, _Bringer]:
    """What the build step answers when its builds end as *answers* and the first *losses* pulls bring nothing; and the
    number of its builds."""
    scheduler = _Bringer(losses=losses)
    goals = engine(Local([]), Queue({}))
    goals.ctx.scheduler = scheduler  # type: ignore[assignment]  # bring_here is all the step reads
    built = 0

    class Build(FakeBuildGoal):
        def __init__(self) -> None:
            """No request: the answer is given."""

        async def result(self) -> GoalResult:
            return answers[min(built, len(answers)) - 1]

    async def run_the_build(_self: EnsureDerivedPathGoal, _request: object, _absent: object) -> Build:
        nonlocal built
        built += 1
        return Build()

    forgotten = 0

    async def forget(_goal: object) -> None:
        nonlocal forgotten
        forgotten += 1

    monkeypatch.setattr(EnsureDerivedPathGoal, "_run_the_build", run_the_build)
    monkeypatch.setattr(goals, "forget", forget)
    async with goals.running():
        goal = await goals.get_ensure_derived_path_goal(
            DerivedPath(f"{DRV}!out"), BuildMode.NORMAL, (), deferrable=deferrable
        )
        request = SimpleNamespace(drv_path=DRV)
        result = await goal._build(request, SimpleNamespace(input_drvs={}), [])  # type: ignore[arg-type]  # noqa: SLF001 -- the step under test
    assert forgotten == built - 1
    return result, built, scheduler


@pytest.mark.anyio
@pytest.mark.parametrize("losses", [0, 1, 3])
async def test_outputs_that_went_with_their_builder_are_built_again(
    monkeypatch: pytest.MonkeyPatch, losses: int
) -> None:
    """``docs/design/end-notice.md``: the request repairs what pynixd left on a machine that is gone."""
    result, built, scheduler = await _build_with(monkeypatch, [_held()], losses)

    assert result.result.status == BuildResultStatus.BUILT
    assert result.absent == {}
    assert (built, len(scheduler.brought)) == (losses + 1, 1)


@pytest.mark.anyio
async def test_the_fourth_loss_fails_the_goal(monkeypatch: pytest.MonkeyPatch) -> None:
    result, built, _ = await _build_with(monkeypatch, [_held()], losses=9)

    assert result.result.status == BuildResultStatus.TRANSIENT_FAILURE
    assert OUT in str(result.result.error_msg)
    assert built == LOST_OUTPUT_TRIES + 1


@pytest.mark.anyio
async def test_a_goal_that_needs_nothing_here_leaves_the_outputs_there(monkeypatch: pytest.MonkeyPatch) -> None:
    result, built, _ = await _build_with(monkeypatch, [_held()], losses=9, deferrable=True)

    assert set(result.absent) == {StorePath(path=OUT)}
    assert built == 1


@pytest.mark.anyio
async def test_a_build_that_lost_the_inputs_of_another_request_runs_again(monkeypatch: pytest.MonkeyPatch) -> None:
    """This request joined it, and has the input here: only the build itself has to run again."""
    lost = goal_failure("gone", BuildResultStatus.TRANSIENT_FAILURE)
    lost.lost_inputs = frozenset({StorePath(path=LIBC)})

    result, built, _ = await _build_with(monkeypatch, [lost, goal_success(BuildResultStatus.BUILT)], losses=0)

    assert result.result.status == BuildResultStatus.BUILT
    assert built == 2


@pytest.mark.anyio
async def test_a_build_that_fails_by_itself_runs_once(monkeypatch: pytest.MonkeyPatch) -> None:
    failed = goal_failure("no", BuildResultStatus.TRANSIENT_FAILURE)

    result, built, _ = await _build_with(monkeypatch, [failed], losses=0)

    assert result is failed
    assert built == 1


CLANG = "/nix/store/33333333333333333333333333333333-app.drv"
GLIBC = "/nix/store/44444444444444444444444444444444-glibc.drv"
DEV = "/nix/store/55555555555555555555555555555555-clang-dev"


def _input(path: str, name: str = "out", *, held: bool = False) -> GoalResult:
    result = goal_success(BuildResultStatus.BUILT)
    result.resolved_outputs = {name: StorePath(path=path)}
    if held:
        result.absent = {StorePath(path=path): DeferredPath(info(path), (), held_by=StoreId("aws-arm-big-1"))}
    return result


class _Watcher:
    """A client that keeps what it reads."""

    options = None

    def __init__(self) -> None:
        self.lines: list[str] = []

    async def send(self, line: Any) -> None:
        self.lines.append(line.text)


@dataclass
class _Repair:
    """A build of ``app`` that loses its held input once, with the answers of the goals that bring the input again."""

    again: dict[str, GoalResult]
    asked: list[tuple[str, str]] = field(default_factory=list)
    absent: list[set[StorePath]] = field(default_factory=list)
    watcher: _Watcher = field(default_factory=_Watcher)

    async def run(
        self, monkeypatch: pytest.MonkeyPatch, inputs: list[tuple[tuple[str, tuple[str, ...]], GoalResult]]
    ) -> GoalResult:
        repair = self
        lost = goal_failure("gone", BuildResultStatus.TRANSIENT_FAILURE)
        lost.lost_inputs = frozenset({StorePath(path=OUT)})

        class Build(FakeBuildGoal):
            def __init__(self) -> None:
                """No request: the answer is given."""

            async def result(self) -> GoalResult:
                return lost if len(repair.absent) == 1 else goal_success(BuildResultStatus.BUILT)

        class Input(FakeChildGoal):
            def __init__(self, answer: GoalResult) -> None:
                self.answer = answer

            async def result(self) -> GoalResult:
                return self.answer

        async def run_the_build(_self: object, _request: object, absent: Mapping[StorePath, DeferredPath]) -> Build:
            repair.absent.append(set(absent))
            return Build()

        async def child_goal(_self: object, drv_path: StorePath, name: str, *, deferrable: bool = False) -> Input:
            assert not deferrable
            repair.asked.append((str(drv_path), name))
            return Input(repair.again[name])

        monkeypatch.setattr(EnsureDerivedPathGoal, "_run_the_build", run_the_build)
        monkeypatch.setattr(EnsureDerivedPathGoal, "_child_goal", child_goal)
        goals = engine(Local([]), Queue({}))
        outputs = {StorePath(path=DRV): ["out", "dev"], StorePath(path=GLIBC): ["out"]}
        async with goals.running():
            goal = await goals.get_ensure_derived_path_goal(DerivedPath(f"{CLANG}!out"), BuildMode.NORMAL, ())
            await goal.subscribe(self.watcher)  # type: ignore[arg-type]  # the goal sends lines, and reads no option
            request = SimpleNamespace(drv_path=CLANG)
            parsed = SimpleNamespace(input_drvs=outputs, output_paths=dict)
            return await goal._build(request, parsed, inputs)  # type: ignore[arg-type]  # noqa: SLF001 -- the step under test


@pytest.mark.anyio
async def test_a_lost_input_is_realised_here_and_the_others_are_left(monkeypatch: pytest.MonkeyPatch) -> None:
    repair = _Repair({"out": _input(OUT)})

    result = await repair.run(
        monkeypatch, [((DRV, ()), _input(OUT, held=True)), ((GLIBC, ()), _input(LIBC, held=True))]
    )

    assert result.result.status == BuildResultStatus.BUILT
    assert repair.asked == [(DRV, "out")]
    assert repair.absent == [{StorePath(path=OUT), StorePath(path=LIBC)}, {StorePath(path=LIBC)}]
    assert repair.watcher.lines == [f"pynixd: aws-arm-big-1 went away with inputs of '{CLANG}'; building them again\n"]


@pytest.mark.anyio
@pytest.mark.parametrize("fails", ["dev", "out"])
async def test_a_lost_input_that_does_not_build_fails_the_goal(monkeypatch: pytest.MonkeyPatch, fails: str) -> None:
    """One output of the input fails and the other does not: the failure counts, in either order."""
    again = {"out": _input(OUT), "dev": _input(DEV, "dev")}
    again[fails] = goal_failure("no", BuildResultStatus.PERMANENT_FAILURE)
    repair = _Repair(again)
    held = _input(OUT, held=True)
    held.resolved_outputs["dev"] = StorePath(path=DEV)

    result = await repair.run(monkeypatch, [((DRV, ()), held)])

    assert repair.asked == [(DRV, "dev"), (DRV, "out")]
    assert len(repair.absent) == 1
    assert result.result.status == BuildResultStatus.DEPENDENCY_FAILED


@pytest.mark.anyio
async def test_a_build_whose_outputs_are_lost_runs_in_a_new_goal(monkeypatch: pytest.MonkeyPatch) -> None:
    """The engine gives one goal for one request, and that goal has its answer already."""
    goals = engine(Local([]), Queue({}))
    first, other = (
        BuildDerivationRequest(
            drv_path=StorePath(path=path),
            derivation=BasicDerivation(platform="x86_64-linux", builder=""),
            build_mode=BuildMode.NORMAL,
        )
        for path in (DRV, GLIBC)
    )
    lost, kept = await goals.get_build_derivation_goal(first), await goals.get_build_derivation_goal(other)

    await goals.forget(lost)

    assert await goals.get_build_derivation_goal(first) is not lost
    assert await goals.get_build_derivation_goal(other) is kept


def test_a_copy_keeps_what_was_lost() -> None:
    lost = goal_failure("gone", BuildResultStatus.TRANSIENT_FAILURE)
    lost.lost_inputs = frozenset({StorePath(path=OUT)})

    assert lost.copy().lost_inputs == {StorePath(path=OUT)}
