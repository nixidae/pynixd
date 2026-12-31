"""What a goal answers: a :class:`BuildResult` and the outputs it found."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from ..build_result import failure, success
from ..serde import BuildResult, BuildResultStatus

if TYPE_CHECKING:
    from pynixd_store.store_path import StorePath

    from ..deferred import DeferredPath


type DynamicPathMap = dict[tuple["StorePath | str", ...], "StorePath"]


@dataclass
class GoalResult:
    """Aggregated result of a goal execution, including build result and output metadata."""

    result: BuildResult
    resolved_outputs: dict[str, StorePath] = field(default_factory=dict)
    produced_paths: set[StorePath] = field(default_factory=set)
    dynamic_paths: DynamicPathMap = field(default_factory=dict)
    #: The derivation whose own build failed and started this failure. A goal
    #: that failed for itself names itself here. A goal that failed because an
    #: input failed names that input, or whatever the input named, so the whole
    #: chain points at the one build that really failed. ``None`` on a success.
    #: :class:`BuildPathsWithResultsGoal` reads it to decide which root of a request
    #: carries the answer. Issue nixidae/nixidae#235.
    failing_derivation: StorePath | None = None
    #: Whether pynixd ended this build because the request that wanted it had
    #: already stopped. Such a result is not an answer: the client asked for
    #: the derivation, pynixd chose not to build it, and Nix reports nothing
    #: for the waitees that ``Goal::amDone`` drops. :meth:`_run_the_root_goals` reads
    #: it and leaves the place of that root empty. Issue nixidae/nixidae#325.
    abandoned: bool = False
    #: The message of an ``Error`` that Nix raises, here or in an input, which
    #: ends the request as it ends ``buildPathsWithResults``: a builder's
    #: (:attr:`BuildResultStatus.RAISED`), or one pynixd raises where Nix does.
    #: ``None`` for every other result. Issues nixidae/nixidae#1277 and nixidae/nixidae#1276.
    raised: str | None = None
    #: The paths of the closure of :attr:`resolved_outputs` that the local store
    #: lacks, each with the narinfo of the substituter that serves it. Not empty
    #: only for an input that the goal deferred: it names the outputs, imports
    #: nothing, and the build that needs them stages them where it runs.
    #: ``docs/design/deferred-inputs.md``, nixidae/nixidae#2022.
    absent: dict[StorePath, DeferredPath] = field(default_factory=dict)
    #: On a failure: the inputs that went with the builder that held them (:attr:`QueuedBuild.lost_inputs`).
    lost_inputs: frozenset[StorePath] = frozenset()

    def copy(self) -> GoalResult:
        """Return a shallow copy of this GoalResult with independent collections."""
        return GoalResult(
            result=self.result,
            resolved_outputs=dict(self.resolved_outputs),
            produced_paths=set(self.produced_paths),
            dynamic_paths=dict(self.dynamic_paths),
            failing_derivation=self.failing_derivation,
            abandoned=self.abandoned,
            raised=self.raised,
            absent=dict(self.absent),
            lost_inputs=self.lost_inputs,
        )

    def with_dynamic_outputs(self, drv_path: StorePath) -> GoalResult:
        """Return a copy with resolved outputs recorded as dynamic under *drv_path*."""
        result = self.copy()
        for output_name, output_path in self.resolved_outputs.items():
            result.dynamic_paths[(drv_path, output_name)] = output_path
        return result

    def with_single_output(self, output_name: str, path: StorePath) -> GoalResult:
        """Return a copy with exactly one resolved output and the given path added to produced paths."""
        result = self.copy()
        result.resolved_outputs = {output_name: path}
        result.produced_paths.add(path)
        return result


def goal_failure(message: str, status: BuildResultStatus = BuildResultStatus.MISC_FAILURE) -> GoalResult:
    """Create a GoalResult wrapping a failure BuildResult."""
    return GoalResult(result=failure(message, status))


def goal_success(status: BuildResultStatus = BuildResultStatus.ALREADY_VALID) -> GoalResult:
    """Create a GoalResult wrapping a success BuildResult."""
    return GoalResult(result=success(status))
