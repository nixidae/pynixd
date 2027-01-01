"""DerivedPath coordinator goal."""

from __future__ import annotations

import dataclasses
import time
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Final, TypeVar

import anyio
import structlog

from nix_daemon_protocol.constants import FEATURE_REALISATION_WITH_PATH
from nix_daemon_protocol.derivation_env import off_loop, text_size
from nix_daemon_protocol.derived_path import DerivedPath, OutputsAll, OutputsNames
from nix_daemon_protocol.protocol import Verbosity
from nix_daemon_protocol.single_derived_path import SingleDerivedPath
from pynixd_store.drv_hash import basic_output_hashes
from pynixd_store.drv_parser import ChildMapNode, from_basic_derivation, keep_parsed, outline, to_basic_derivation
from pynixd_store.hintfmt import (
    ANSI_NORMAL as _ANSI_NORMAL,
    ANSI_RED as _ANSI_RED,
    ERROR_PREFIX,
    magenta as _magenta,
    show_error,
)
from pynixd_store.store_path import StorePath

from .. import metrics
from ..build_result import result_succeeded
from ..reach import RouteSource
from ..routes import RouteError, RouteResult, RuleFailure
from ..serde import (
    BuildDerivationRequest,
    BuildMode,
    BuildResult,
    BuildResultStatus,
    DrvOutput,
    LogNext,
    Realisation,
)
from ..session import detached
from ..staging import InputsUnavailable
from ..store.base import unmarked
from ..system_features import required_features, vouched_for, with_terms
from ..terms import NO_TERMS, Terms
from .built import Under
from .dependencies import DependencyGroupGoal
from .goal import Goal, GoalHolder
from .query_missing import substitutes_allowed
from .realisations import realisations_of, substitutable_realisations
from .resolution import _nix_drv_name, resolve_derivation, unparse_basic_derivation
from .results import GoalResult, goal_failure, goal_success

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable, Mapping, Set

    from pynixd_store.content_address import ContentAddress
    from pynixd_store.drv_parser import Derivation
    from pynixd_store.signing import KeyOverrides

    from ..connection import ClientConn
    from ..deferred import DeferredPath
    from ..limits import Limit, SetLimit
    from ..reach import Reach
    from ..serde import BasicDerivation
    from .build_derivation import BuildDerivationGoal
    from .dispatch_order import DispatchTurn
    from .engine import GoalEngine
    from .results import DynamicPathMap

log = structlog.get_logger(__name__)

U = TypeVar("U")


class Outcome(StrEnum):
    """How an :class:`EnsureDerivedPathGoal` produced its path: the branch a trace reads beside the goal's time."""

    OPAQUE = "opaque"
    NESTED = "nested"
    SUBSTITUTED = "substituted"
    DEFERRED = "deferred"
    ALREADY_REALISED = "already realised"
    REALISED_UPSTREAM = "realised upstream"
    CUT_OFF = "cut off"
    BUILT = "built"
    FAILED = "failed"


_ERROR_PREFIX = ERROR_PREFIX
"""The word that ``showErrorInfo`` of Nix writes in front of a failure; the wire parity run reads these bytes."""


def _show_known_outputs(parsed: Derivation) -> str:
    """The "Output paths:" section that ``showKnownOutputs`` of Nix writes.

    ``showKnownOutputs`` at ``derivation-building-goal.cc:53`` collects the path
    of each output that has one, into a ``StorePathSet``. An output of a
    floating content-addressed derivation has no path yet, and the set
    leaves it out. The set is empty for such a derivation alone, and then
    the section is empty as well.

    The set orders each path by its base name, and every output of one
    derivation is in one store directory, so the order of the whole path is
    the same order.
    """
    paths = sorted({str(path) for path in parsed.output_paths().values() if str(path)})
    if not paths:
        return ""
    return "\nOutput paths:" + "".join(f"\n  {_magenta(path)}" for path in paths)


def _as_an_error(message: str) -> str:
    """Give *message* the shape that ``showErrorInfo`` of Nix gives it.

    ``TunnelLogger::logEI`` at ``daemon.cc`` formats the failure of a goal and
    sends the text as one ``STDERR_NEXT``; the client adds the line feed.
    """
    return show_error(message)


type InputNode = tuple[str, tuple[str, ...]]
"""An input derivation and the chain to it: what Nix makes one goal for."""

LOST_OUTPUT_TRIES: Final = 3
"""How often one goal builds again because a builder went away with what it held. The next loss fails the goal."""


async def _held_and_valid(engine: GoalEngine, path: StorePath) -> bool:
    """Root *path* for the client, then say whether it is valid: ``addTempRoot`` before ``isValidPath``.

    The other order leaves a valid path unrooted until its goal ends, and a collection in between deletes it.
    sg1, 2026-11-30: a valid input got no goal and no root, and its referrer's build failed with
    "path '...-kubevirt-disk-images' is not valid". nixidae/nixidae#1701.
    """
    if engine.hold is not None:
        await engine.hold([path])
    with unmarked(), detached():
        return await engine.ctx.local_store.is_valid_path(StorePath(path=str(path)))


@dataclass
class EnsureDerivedPathGoal(GoalHolder[GoalResult]):
    """Coordinate the production of a derived path via substitution or build."""

    engine: GoalEngine
    derived_path: DerivedPath
    build_mode: BuildMode
    substituter_ids: tuple[str, ...]
    keys: KeyOverrides = ()
    """The client's key settings, which every substitute of this goal must meet."""
    deferrable: bool = False
    """The goal may answer an output that a substituter serves without importing it.

    Only an input of a derivation the local store cannot build is deferrable: its build runs elsewhere, and the
    step that runs it stages the input where it runs (``docs/design/deferred-inputs.md``, nixidae/nixidae#2022).
    """
    _subscribers: list[ClientConn] = field(default_factory=list)
    _watchers: list[ClientConn] = field(default_factory=list)
    """Every client that ever subscribed, for a line that this goal writes.

    :attr:`_subscribers` holds the clients that the build goal has not taken yet,
    and it becomes empty as soon as the build starts. This one keeps them, so
    :meth:`_say` reaches the client after the build as well as before it.
    """

    _build_goal: BuildDerivationGoal | None = None

    _turn: DispatchTurn | None = None
    """The place of this goal in the order of its request, or None.

    A root goal of a request holds a turn, and it may enqueue its build when
    every goal before it decided. A goal below the root holds none, and it
    enqueues as soon as it is ready: the order of Nix reaches the top goals
    of a request, and an input build that waited for a root goal would wait
    for a goal that waits for that input. Issue nixidae/nixidae#246.
    """

    _ahead: Callable[[], None] | None = None
    """Releases what :meth:`_hold_ahead` held."""
    _route: Reach | None = None
    _limits: Mapping[Limit, SetLimit] = field(default_factory=dict)
    _terms: Terms = NO_TERMS
    """The derivation this goal holds in :attr:`Scheduler.ahead` while it waits for its inputs. nixidae/nixidae#1740."""

    outcome: Outcome | None = None
    """The branch the goal took, once it ended."""

    steps: dict[str, float] = field(default_factory=dict)
    """Seconds spent in each step of the goal, for the request's trace. nixidae/nixidae#1713."""

    _wanted_by_a_goal: bool = False
    """True when another goal waits for this one.

    ``Goal::amDone`` at ``goal.cc:214`` of Nix writes the failure of a goal as an
    error message when ``waiters`` is not empty. A goal at the top of the
    request writes no such line, because the caller reports that one through
    ``STDERR_ERROR``. This flag is the ``waiters`` of Nix, reduced to the single
    question that the rule asks.
    """

    def take_a_turn(self, turn: DispatchTurn) -> None:
        """Give this goal its place in the order of one request.

        **A goal takes a turn once, and only before it runs.** The engine
        gives one goal to every root of the request that names the same derived
        path, so a second root can meet a goal that holds a turn already, or that
        started. The first keeps the turn it has, and the second is past the
        gate and would hold this turn for ever. This marks such a turn decided
        at once, so the goals behind it enqueue. Issue nixidae/nixidae#246.
        """
        if self._turn is None and not self.has_started():
            self._turn = turn
            return
        log.debug(
            "dispatch_turn_not_taken",
            derived_path=str(self.derived_path),
            holds_a_turn=self._turn is not None,
            started=self.has_started(),
        )
        turn.decided()

    async def _wait_for_my_turn(self) -> None:
        """Return when every root goal before this one decided."""
        if self._turn is not None:
            await self._turn.wait()

    def _note_that_it_decided(self) -> None:
        """Let the root goals after this one enqueue."""
        if self._turn is not None:
            self._turn.decided()

    async def run_child(self, child: Goal[U]) -> U:
        """Run one child, and give up the place in the order when it may cost one.

        **A goal that waits for another root goal must not hold the line.**
        A request names the derivations in the order of Nix, and a derivation
        early in that order can depend on a derivation late in it. The early
        goal waits for the late one to finish; the late one waits for the
        early one to decide; and neither ever moves.

        :attr:`Goal.may_reach_a_root_goal` answers whether the child can reach such
        a goal. A build goal and a substitute goal cannot, so a wait for one
        of those keeps the place, which is what makes the order of the
        request visible to the scheduler at all. Issue nixidae/nixidae#246.
        """
        if child.may_reach_a_root_goal:
            self._note_that_it_decided()
        return await super().run_child(child)

    def note_a_parent(self) -> None:
        """Record that another goal waits for this one."""
        self._wanted_by_a_goal = True

    def __post_init__(self) -> None:
        """Initialize the GoalHolder base with the shared engine."""
        GoalHolder.__init__(self, self.engine)

    async def subscribe(self, client: ClientConn | None) -> None:
        """Register *client* for every line that this goal writes.

        **One connection subscribes once, whatever number of goals ask for
        it.** :meth:`get_ensure_derived_path_goal` gives one goal for one derived
        path, so a derivation that the client names *and* another derivation
        of the same request depends on is a single goal. :meth:`BuildPathsWithResultsGoal._run`
        subscribes it as a root, and
        :meth:`_realise_input_derivations` subscribes it again as an input. :meth:`_say`
        writes one line for each entry of :attr:`_watchers`, so the second entry
        sent every line of that goal to the same connection twice.

        ``main:build`` measured it. ``nix build -f fod-failing.nix -j1 -L`` names
        x1 to x4, and x4 depends on x2 and x3. The hash mismatch of x2 reached
        the client twice from here, and once more as the answer of the
        request, so the client wrote three ``error:`` lines for one failure.
        ``build.sh:167`` asserts one. Issue nixidae/nixidae#235.
        """
        if client is None:
            return
        async with self._lock:
            if client in self._watchers:
                return
            self._watchers.append(client)
            build_goal = self._build_goal
            if build_goal is None:
                self._subscribers.append(client)
                return
        await build_goal.subscribe(client)

    async def unsubscribe(self, client: ClientConn | None) -> None:
        """Stop sending anything of this goal to *client*.

        **A goal that the request left behind must go quiet, and it must keep
        running.** :func:`_the_result_unless_it_stops` in ``goals/requests.py`` stops
        waiting for a goal when the first failure ends the request, and the
        goal keeps building because a build of pynixd serves every client that
        asked for it. Without this the build of that goal still writes its log
        to a client that has had its answer, and ``build.sh:167`` counts the
        ``error:`` lines. Issue nixidae/nixidae#235.
        """
        if client is None:
            return
        async with self._lock:
            while client in self._watchers:
                self._watchers.remove(client)
            while client in self._subscribers:
                self._subscribers.remove(client)
            build_goal = self._build_goal
        if build_goal is not None:
            await build_goal.unsubscribe(client)

    async def _timed(self, step: str, work: Awaitable[U]) -> U:
        started = time.monotonic()
        try:
            return await work
        finally:
            self.steps[step] = self.steps.get(step, 0.0) + time.monotonic() - started

    async def _run(self) -> GoalResult:
        # **A goal that ends without a build still decided.** It substituted,
        # or the output was valid already, or it failed. Each road lets the
        # root goals after it enqueue, so none of them waits for a turn that
        # cannot come. Issue nixidae/nixidae#246.
        try:
            result = self._name_what_really_failed(await self._timed("the whole goal", self._produce()))
            # The outputs of a nested path are of the derivation that a build made.
            if not self.derived_path.is_opaque and not self.derived_path.is_nested:
                self.engine.built.note(self.derived_path.base_store_path(), result.resolved_outputs)
            await self._timed("hold", self.engine.hold_what_it_made(result))
            return await self._tell_the_client_it_failed(result)
        finally:
            self._note_that_it_decided()
            self._release_ahead()

    async def _hold_ahead(self, drv_path: StorePath, parsed: Derivation) -> None:
        """Count the build this goal will run once its inputs exist, so a pool can launch for it early."""
        self._ahead = await self.engine.expect(
            str(drv_path),
            outline(parsed),
            self.build_mode,
            list(self._watchers),
            self._route,
            self._terms,
            tell=self._say,
        )

    async def _ask_for_a_route(self, drv_path: StorePath, parsed: Derivation) -> GoalResult | None:
        """Take where the rules send this build, and its limits; the failure of the build when a rule gives no answer."""
        try:
            rules = self.engine.rules_for(self._watchers)
            if not rules.in_order:
                return None
            if self.build_mode != BuildMode.NORMAL:
                # It builds here whatever a rule says (`Scheduler.build_derivation`), so the client reads of no pool.
                rules = dataclasses.replace(rules, host_places=False)
            ruling = await self._timed("ask the rules", self.engine.route(rules, drv_path, parsed, self.build_mode))
            self._route, self._limits, self._terms = ruling.place, ruling.limits, ruling.terms
        except RouteError as error:
            rule = error.rule if isinstance(error, RuleFailure) else None
            log.warning(
                "route_failed", drv_path=str(drv_path), rule=None if rule is None else rule.source, error=str(error)
            )
            owner = RouteSource.CLIENT if rule is None else rule.owner
            metrics.ROUTES.labels(result=RouteResult.FAILED, source=owner).inc()
            return goal_failure(f"Cannot build '{_magenta(str(drv_path))}'.\nReason: {error}")
        if self._route is not None and self._route.source is RouteSource.HOST:
            # The client did not ask for it, and would not know why a machine starts.
            name = drv_path.base_name().removesuffix(".drv")
            await self._say(f"'{self._route.rule}' sends '{name}' to {self._route.words()}\n")
        return None

    def _release_ahead(self) -> None:
        release, self._ahead = self._ahead, None
        if release is not None:
            release()

    def _name_what_really_failed(self, result: GoalResult) -> GoalResult:
        """Record the derivation whose own build started this failure.

        A goal that failed because an input failed carries the name that the
        input gave, so the whole chain points at the one build that really
        failed. A goal that failed for itself is that build, so it names
        itself.

        :class:`BuildPathsWithResultsGoal` reads the name. Nix answers for a top goal
        that reached ``amDone`` alone, and a goal that waits for a failed input
        does not reach it when the request stops: ``Worker::removeGoal`` at
        ``worker.cc:173`` clears ``topGoals``, and ``entry-points.cc:93`` skips
        every goal that is still ``ecBusy``. The name is how pynixd tells the
        two apart. Issue nixidae/nixidae#235.
        """
        if result_succeeded(result.result) or result.failing_derivation is not None:
            return result
        named = result.copy()
        named.failing_derivation = self.derived_path.base_store_path()
        return named

    async def _produce(self) -> GoalResult:
        if self.derived_path.is_opaque:
            self.outcome = Outcome.OPAQUE
            return await self._ensure_opaque()
        if self.derived_path.is_nested:
            self.outcome = Outcome.NESTED
            return await self._ensure_nested()
        self.outcome = Outcome.FAILED
        return await self._ensure_flat_derivation()

    async def _tell_the_client_it_failed(self, result: GoalResult) -> GoalResult:
        """Write the failure of a child goal as an error message.

        Nix writes one ``error:`` block for each goal that failed and had a goal
        waiting for it, and one more for the goal at the top of the request.
        A client that asked for a derivation with a failing input therefore
        reads the reason of the input first, and "1 dependency failed" after
        it. pynixd wrote the second line alone, so the reason was lost.

        Issue nixidae/nixidae#227 holds the measurement, and ``main:build-remote`` reads both
        blocks.

        NIX-DEFECT (#23): Nix takes this decision from the shape of the goal
        graph, and the shape is the wrong question. ``waiters`` at ``goal.cc:214``
        answers "does another goal wait for me", and the reporting really asks
        "did the client learn this already". The two answers differ for a
        derivation that the client names *and* another derivation depends on:
        ``waiters`` is not empty, so ``amDone`` writes the block, and the caller
        of ``buildPaths`` then throws the same failure and the client writes it
        again. Nix cannot separate the two questions, because one goal graph
        carries both the dependency edges and the request. pynixd can carry
        the two apart, and it does not, because the wire parity run compares
        the bytes of the two daemons.
        """
        if not self._wanted_by_a_goal or result_succeeded(result.result):
            return result
        detail = str(result.result.error_msg)
        if detail:
            # One line for each block this writes, so a run can count them.
            # `main:build` reads the number of `error:` lines of the client,
            # and a block that goes out twice is invisible without this.
            log.debug("told_the_client_the_reason", derived_path=str(self.derived_path), detail=detail[:80])
            await self._say(_as_an_error(detail))
        return result

    async def _ensure_opaque(self) -> GoalResult:
        store_path = StorePath(self.derived_path.drv_path)
        if self.build_mode == BuildMode.REPAIR:
            return await self._repair_opaque(store_path)
        path = StorePath(path=self.derived_path.drv_path)
        with unmarked(), detached():
            valid = await self.engine.ctx.local_store.is_valid_path(path)
        if valid:
            return self._opaque_success(store_path)

        # A path a backend built is available through pynixd, and it is not in
        # the local store. `NarFromPathHandler` and `DaemonProxy` both read it
        # from the backend that holds it, so a client that asks for it gets it.
        #
        # Only the local store was asked here until issue nixidae/nixidae#199. A fleet build
        # therefore succeeded, recorded its outputs in `ctx.output_locations`,
        # and then failed the very next request for those outputs with "opaque
        # path is not valid locally". `nix copy` asks this way: it realises its
        # installables against the source store first, and a store path
        # installable becomes an opaque derived path.
        #
        # The backend is asked, not the map alone: a backend that lost the path
        # made this succeed and the first read fail (nixidae/nixidae#1382). A
        # denied mapping is dropped, and the path is substituted as if unmapped.
        with detached():
            held = await self.engine.ctx.backend_holds({store_path})
        if store_path in held:
            log.debug("opaque_path_resident_on_backend", path=str(store_path))
            return self._opaque_success(store_path)

        substitute = await self._try_substitute_path(store_path)
        if substitute is not None:
            return substitute
        return goal_failure(
            f"path '{store_path}' is required, but there is no substituter that can build it",
            BuildResultStatus.NO_SUBSTITUTERS,
        )

    async def _repair_opaque(self, store_path: StorePath) -> GoalResult:
        """``Worker::makeGoal`` under repair (``worker.cc:138``): substitute the path again, valid or not, and no more.

        Nix checks no contents and builds nothing here, so a good path with no substituter fails.
        """
        goal = await self.engine.get_substitute_path_goal(store_path, self.substituter_ids, repair=True, keys=self.keys)
        attempt = await self.run_child(goal)
        if attempt.found and result_succeeded(attempt.result.result):
            return self._opaque_success(store_path)
        # `substitution-goal.cc:157`: one answer for a failed substituter and for none.
        return goal_failure(
            f"path '{_magenta(str(store_path))}' is required, but there is no substituter that can build it",
            BuildResultStatus.NO_SUBSTITUTERS,
        )

    @staticmethod
    def _opaque_success(store_path: StorePath) -> GoalResult:
        """An opaque path needs no build, so the path itself is the one output."""
        return GoalResult(
            result=goal_success().result,
            resolved_outputs={"out": store_path},
            produced_paths={store_path},
        )

    async def _ensure_nested(self) -> GoalResult:
        # `derivation-trampoline-goal.cc:103`: the goal that makes the derivation builds in normal mode, and only
        # the derivation it makes is checked or repaired.
        outer_goal = await self.engine.get_ensure_derived_path_goal(
            self.derived_path.outer,
            BuildMode.NORMAL,
            self.substituter_ids,
        )
        outer_goal.note_a_parent()
        await outer_goal.subscribe_many(self._subscribers)
        outer_result = await self.run_child(outer_goal)

        chain_output = self.derived_path.chain[-1]
        inner_drv = outer_result.resolved_outputs.get(chain_output)
        if inner_drv is None:
            # `DerivationTrampolineGoal` at `derivation-trampoline-goal.cc:107`
            # answers this when the goal that makes the derivation failed. The
            # reason itself reaches the client from that goal, which writes it
            # as an error message. `dyn-drv:failing-outer` reads the sentence,
            # and pynixd gave it an internal note with a `!` in the path.
            if not result_succeeded(outer_result.result):
                refusal = goal_failure(
                    f"failed to obtain derivation of '{self.derived_path.outer.to_string()}'",
                    BuildResultStatus.DEPENDENCY_FAILED,
                )
                refusal.failing_derivation = outer_result.failing_derivation
                refusal.raised = outer_result.raised
                return refusal
            return goal_failure(
                f"pynixd: nested derived path did not produce {chain_output}: {self.derived_path}",
                BuildResultStatus.UNKNOWN,
            )
        if not inner_drv.is_derivation():
            # `derivation-trampoline-goal.cc:117` reads the produced path as a
            # derivation, and `requireDerivation` (`path.cc:76`) refuses one
            # that is not. nixidae/nixidae#1005.
            return goal_failure(
                f"error parsing derivation '{inner_drv}': store path '{inner_drv.base()}' is not a valid derivation path",
                BuildResultStatus.MISC_FAILURE,
            )

        wrapped = self.derived_path.wrap(inner_drv)
        remainder_goal = await self.engine.get_ensure_derived_path_goal(
            wrapped, self.build_mode, self.substituter_ids, keys=self.keys
        )
        # No `note_a_parent`: Nix's goals for the derivation made here carry `preserveFailure`
        # (`derivation-trampoline-goal.cc:161`), so the client reads their failure once, from the request.
        await remainder_goal.subscribe_many(self._subscribers)
        result = await self.run_child(remainder_goal)

        nested_result = result.copy()
        for output_name, output_path in result.resolved_outputs.items():
            head: StorePath | str = self.derived_path.base_store_path()
            dynamic_key: tuple[StorePath | str, ...] = (head, *self.derived_path.chain, output_name)
            nested_result.dynamic_paths[dynamic_key] = output_path
        nested_result.produced_paths.add(inner_drv)
        return nested_result

    async def _ensure_flat_derivation(self) -> GoalResult:
        drv_path = StorePath(path=self.derived_path.drv_path)
        parsed = await self._timed("read the derivation", self.engine.ctx.local_store.read_derivation(str(drv_path)))
        if parsed is None:
            # `derivation-trampoline-goal.cc:78-112`: substitute the `.drv`
            # first, and fail only when that fails. nixidae/nixidae#1005.
            obtained = await self._try_substitute_path(drv_path)
            if obtained is not None and result_succeeded(obtained.result):
                parsed = await self.engine.ctx.local_store.read_derivation(str(drv_path))
                self.engine.built.a_drv_came()
        if parsed is None:
            return goal_failure(
                f"failed to obtain derivation of '{drv_path}'",
                BuildResultStatus.DEPENDENCY_FAILED,
            )

        # `*` means every output only as the outputs spec. Inside a chain it
        # is a literal name, which no derivation has (`derivation-goal.cc:376`).
        if isinstance(self.derived_path.outputs, OutputsAll):
            selected_outputs = {output.name for output in parsed.outputs}
        else:
            selected_outputs = self.derived_path.output_names

        known_outputs = {output.name for output in parsed.outputs}
        missing_outputs = selected_outputs - known_outputs
        if missing_outputs:
            return goal_failure(
                f"derivation '{drv_path}' does not have wanted outputs '{min(missing_outputs)}'",
                BuildResultStatus.MISC_FAILURE,
            )

        early_outputs = {name: path for name, path in parsed.output_paths().items() if name in selected_outputs}
        repairing = self.build_mode == BuildMode.REPAIR
        checking = self.build_mode == BuildMode.CHECK
        if checking or repairing:
            early_outputs |= await self._realised_paths(parsed, early_outputs)
        # `derivation-goal.cc:71`: an impure derivation has no valid output to check or repair, so it builds.
        impure = parsed.is_impure
        if repairing and not impure:
            repaired = await self._repair_if_valid(parsed, drv_path, early_outputs)
            if repaired is not None:
                return repaired.with_dynamic_outputs(self.derived_path.base_store_path())
        # Only what the client and the derivation let a substituter give (`misc.cc:240`): deferring is a promise that
        # one will, at staging.
        client = next((c for c in self._watchers if c.options is not None), None)
        if self.deferrable and not (checking or repairing or impure) and substitutes_allowed(parsed, client):
            deferred = await self._timed("defer the known outputs", self._defer_known_outputs(early_outputs))
            if deferred is not None:
                log.debug("ensure_derivation_deferred", drv_path=str(drv_path), absent=len(deferred.absent))
                self.outcome = Outcome.DEFERRED
                return deferred.with_dynamic_outputs(self.derived_path.base_store_path())
        substituted = (
            None
            if repairing
            else await self._timed(
                "substitute the known outputs",
                self._try_substitute_known_outputs(early_outputs, parsed.fixed_out_address()),
            )
        )
        # `derivation-goal.cc:143`: a check builds again what the store holds, so each wanted output must be valid.
        if checking and not impure:
            if substituted is None:
                return goal_failure(
                    f"some outputs of '{_magenta(str(drv_path))}' are not valid, so checking is not possible\n"
                    "Hint: --rebuild and --check error if the derivation was not previously built and cannot be"
                    " substituted.\n"
                    "      Remove it to perform a fresh build, or use --repair to rewrite missing or corrupted builds"
                    " in the store.",
                    BuildResultStatus.MISC_FAILURE,
                )
            if not result_succeeded(substituted.result):
                return substituted
        elif substituted is not None:
            log.debug("ensure_derivation_substituted", drv_path=str(drv_path), outputs=sorted(selected_outputs))
            substituted = await self._timed(
                "say what it produced", self._say_what_it_produced(substituted, parsed, selected_outputs)
            )
            self.outcome = Outcome.SUBSTITUTED
            return substituted.with_dynamic_outputs(self.derived_path.base_store_path())

        # A check or a repair builds the realised outputs again.
        #
        # NIX-DEFECT (#23): `checkPathValidity` (`derivation-goal.cc:361`) answers `AlreadyValid` from a
        # realisation of the unresolved derivation, and no input goal runs. The client then resolves the
        # derivation itself, recursively (`outputs-query.cc:90`), and reads the produced `.drv` of each dynamic
        # input on the way, however deep. Nothing roots that `.drv` (the live output's deriver is the resolved
        # one), and a collection leaves its build-trace row, so the read fails with "does not exist". pynixd
        # deviates: when that resolution would meet a missing produced `.drv`, the goal realises the inputs,
        # which builds it again, then takes the resolved one's cut-off. Lillecarl/nix#422, nixidae/nixidae#1245.
        realised = None if checking or repairing else await self._what_is_built(parsed, selected_outputs)
        if realised is not None:
            log.debug("ensure_derivation_already_realised", drv_path=str(drv_path), outputs=sorted(selected_outputs))
            self.outcome = Outcome.ALREADY_REALISED
            return realised.with_dynamic_outputs(self.derived_path.base_store_path())

        fetched = await self._timed("realise upstream", self._try_realise_upstream(parsed, selected_outputs, drv_path))
        if fetched is not None:
            log.debug("ensure_derivation_realised_upstream", drv_path=str(drv_path))
            self.outcome = Outcome.REALISED_UPSTREAM
            return fetched.with_dynamic_outputs(self.derived_path.base_store_path())

        refusal = await self._refuse_an_impure_input(parsed, drv_path)
        if refusal is not None:
            return refusal

        # Before the inputs: a wrong rule fails now, and not after they are built.
        refusal = await self._ask_for_a_route(drv_path, parsed)
        if refusal is not None:
            return refusal
        await self._hold_ahead(drv_path, parsed)
        inputs = await self._timed("inputs", self._realise_input_derivations(parsed))
        child_results = [result for _, result in inputs]
        failed_inputs = await self._refuse_a_failed_input(
            child_results, drv_path, parsed, nodes=[node for node, _ in inputs]
        )
        if failed_inputs is not None:
            return failed_inputs

        dynamic_paths = {}
        for result in child_results:
            dynamic_paths.update(result.dynamic_paths)

        # **A derivation with an input derivation is resolved, and never
        # merely flattened.** `to_basic_derivation` moves the output path of
        # each input into `inputSrcs` and rewrites nothing else, so a
        # `DownstreamPlaceholder` in the build command stayed as it was and
        # the builder read it as a path. `Derivation::tryResolve` of Nix does
        # both, and this takes the same decision for every derivation rather
        # than for the kinds of output that a predicate lists. That predicate
        # was wrong twice: it missed a floating content-addressed output
        # (nixidae/nixidae#222), and it missed a fixed-output derivation with a
        # content-addressed input, which carries a placeholder as well.
        domain_drv_path = StorePath(str(drv_path))
        if parsed.input_drvs or parsed.dynamic_input_drvs:
            input_paths = await self._input_paths(parsed, dynamic_paths)
            basic = await off_loop(
                text_size(parsed.env), lambda: resolve_derivation(parsed, domain_drv_path, input_paths)
            )
        else:
            basic = await to_basic_derivation(parsed, self.engine.ctx.local_store.read_derivation)

        # **Every output of the derivation goes on the wire, and the wanted
        # ones alone do not.** `BuildDerivation` carries no set of wanted
        # outputs, so the daemon builds each output that the derivation names.
        # It also rewrites `builtins.placeholder <name>` for each of those
        # names, at `derivation-builder.cc:802` of Nix. A derivation that lost
        # an output therefore reached the builder with the placeholder of that
        # output unrewritten, and the builder read a path that is not there.
        # The name of the derivation is also the dedup key of the build, so a
        # request for `drv^out` and a request for `drv^bin` made two builds of
        # one derivation. Issue nixidae/nixidae#217.
        selected_paths = {name: path for name, path in basic.output_paths().items() if name in selected_outputs}
        substituted = (
            None
            if checking or repairing
            else await self._timed(
                "substitute the resolved outputs",
                self._try_substitute_known_outputs(selected_paths, parsed.fixed_out_address()),
            )
        )
        if substituted is not None:
            log.debug("ensure_derivation_substituted", drv_path=str(drv_path), outputs=sorted(selected_outputs))
            await self._timed(
                "record under the resolved one",
                self._record_under_the_resolved_one(parsed, basic, drv_path, selected_paths),
            )
            substituted = await self._timed(
                "say what it produced", self._say_what_it_produced(substituted, parsed, selected_outputs)
            )
            self.outcome = Outcome.SUBSTITUTED
            return substituted.with_dynamic_outputs(self.derived_path.base_store_path())

        ca_derivations = parsed.is_fixed_output and "ca-derivations" in self.engine.ctx.trust.experimental_features
        build_drv_path = (
            await self._path_of_what_it_builds(basic, drv_path)
            if parsed.should_resolve(ca_derivations=ca_derivations)
            else drv_path
        )

        cut_off = (
            None
            if checking or repairing
            else await self._timed(
                "cut off", self._try_realise_the_resolved_one(basic, build_drv_path, drv_path, selected_outputs)
            )
        )
        if cut_off is not None:
            log.debug("ensure_derivation_cut_off", drv_path=str(drv_path), resolved=str(build_drv_path))
            self.outcome = Outcome.CUT_OFF
            cut_off = await self._under_the_original_id(cut_off, parsed)
            cut_off.result = _only_wanted_outputs(cut_off.result, selected_outputs)
            return cut_off.with_dynamic_outputs(self.derived_path.base_store_path())

        request = with_terms(
            BuildDerivationRequest(drv_path=build_drv_path, derivation=basic, build_mode=self.build_mode),
            self._terms,
        )
        result = await self._build(request, parsed, inputs)
        self.outcome = Outcome.BUILT if result_succeeded(result.result) else Outcome.FAILED
        if checking and impure and result_succeeded(result.result):
            # `assertPathValidity` (`derivation-goal.cc:417`): an impure output has no realisation to name.
            return goal_failure("some outputs are unexpectedly invalid", BuildResultStatus.MISC_FAILURE)
        if repairing and result_succeeded(result.result):
            # `derivation-building-goal.cc:1075`.
            for path in basic.output_paths().values():
                self.engine.mark_contents_good(path)
        result = await self._under_the_id_that_pynixd_uses(result, parsed)
        result = await self._name_the_resolved_derivation(result, drv_path, build_drv_path)
        result = result.with_dynamic_outputs(self.derived_path.base_store_path())
        result = await self._under_the_original_id(result, parsed)
        result.result = _only_wanted_outputs(result.result, selected_outputs)
        return result

    async def _build(
        self, request: BuildDerivationRequest, parsed: Derivation, inputs: list[tuple[InputNode, GoalResult]]
    ) -> GoalResult:
        """Build *request*, with its outputs here unless this goal is deferrable.

        A builder can go away with outputs that it held for this request (``docs/design/end-notice.md``). They are built
        again, :data:`LOST_OUTPUT_TRIES` times: the outputs of this build, or the inputs it was to get from there.
        """
        tries = 0
        while True:
            absent_inputs = {path: deferred for _, result in inputs for path, deferred in result.absent.items()}
            build_goal = await self._run_the_build(request, absent_inputs)
            result = await self._timed("build", self.run_child(build_goal))
            if lost := result.lost_inputs:
                # Another request can have started this build, with inputs that are here for this one.
                holders = {str(absent_inputs[path].held_by) for path in lost if path in absent_inputs} or {"a builder"}
            elif result.absent and not self.deferrable:
                brought = await self._timed("pull the held outputs", self._bring_here(result, str(request.drv_path)))
                if result_succeeded(brought.result):
                    return brought
                holders = {str(deferred.held_by) for deferred in result.absent.values()}
                result = brought
            else:
                return result
            if tries == LOST_OUTPUT_TRIES:
                return result
            tries += 1
            metrics.OUTPUTS_LOST.inc()
            await self.engine.forget(build_goal)
            log.warning(
                "held_outputs_built_again", drv_path=str(request.drv_path), holders=sorted(holders), tries=tries
            )
            what = "outputs of" if not lost else "inputs of"
            await self._say(
                f"pynixd: {', '.join(sorted(holders))} went away with {what} '{request.drv_path}'; building them again\n"
            )
            if lost:
                inputs = await self._timed("lost inputs", self._bring_the_lost(parsed, inputs, lost))
                failed = await self._refuse_a_failed_input(
                    [result for _, result in inputs],
                    StorePath(str(request.drv_path)),
                    parsed,
                    nodes=[node for node, _ in inputs],
                )
                if failed is not None:
                    return failed

    async def _run_the_build(
        self, request: BuildDerivationRequest, absent_inputs: Mapping[StorePath, DeferredPath]
    ) -> BuildDerivationGoal:
        """The goal that builds *request*, with its build on the queue."""
        build_goal = await self.engine.get_build_derivation_goal(request)
        if absent_inputs:
            build_goal.defer_inputs(absent_inputs)
        build_goal.wanted(here=not self.deferrable)
        build_goal.route = self._route
        build_goal.limits = self._limits
        async with self._lock:
            self._build_goal = build_goal
            subscribers = list(self._watchers)
            self._subscribers.clear()
        for client in subscribers:
            await build_goal.subscribe(client)
        # **The order of the request reaches the queue here, and here alone.**
        # Every root goal prepares beside its siblings, and this is the one
        # moment that decides which build the queue holds first. The goal
        # waits for the goals before it, starts the build, and waits for that
        # build to reach the queue. It does not wait for the build to end, so
        # the goal after it enqueues while this one builds. Issue nixidae/nixidae#246.
        await self._wait_for_my_turn()
        await build_goal.start()
        await build_goal.wait_until_it_reached_the_queue()
        self._release_ahead()
        self._note_that_it_decided()
        return build_goal

    async def _bring_the_lost(
        self, parsed: Derivation, inputs: list[tuple[InputNode, GoalResult]], lost: Set[StorePath]
    ) -> list[tuple[InputNode, GoalResult]]:
        """*inputs*, with each one that names a path of *lost* realised again, and this time in the local store."""
        again: list[tuple[int, EnsureDerivedPathGoal]] = []
        for index, ((drv_path, _), result) in enumerate(inputs):
            if lost.isdisjoint(result.absent):
                continue  # also when another request's build lost them
            # No dynamic input is ever deferred, so the node is an input derivation, and the goal one output of it.
            for name in sorted(result.resolved_outputs.keys() & set(parsed.input_drvs[StorePath(drv_path)])):
                again.append((index, await self._child_goal(StorePath(drv_path), name)))
        async with self._lock:
            watchers = list(self._watchers)
        for _, goal in again:
            goal.note_a_parent()
            await goal.subscribe_many(watchers)
        found = await self.run_child(DependencyGroupGoal(self.engine, [goal for _, goal in again]))
        fresh = list(inputs)
        for (index, _), result in zip(again, found, strict=True):
            # Two outputs of one node: the failure counts.
            if fresh[index][1] is inputs[index][1] or not result_succeeded(result.result):
                fresh[index] = (inputs[index][0], result)
        return fresh

    async def _under_the_id_that_pynixd_uses(self, result: GoalResult, parsed: Derivation) -> GoalResult:
        """Give the built outputs the key that the rest of this goal reads.

        The feature shape of ``builtOutputs`` carries no realisation id.
        ``worker-protocol.cc:268`` writes a map of output name to
        ``UnkeyedRealisation`` when ``realisation-with-path-not-hash`` is on, and
        a map of ``"<drvHash>!<output>"`` to a whole :class:`Realisation` when it is
        off. Every reader below this line takes the second one:
        :meth:`_under_the_original_id` and :func:`_only_wanted_outputs`, which the
        early cut-off also goes through, key by the id and read :attr:`Realisation.id`.

        So this rebuilds the id from the derivation, which is the one thing
        that holds the hash. :func:`~pynixd_store.drv_hash.output_hashes` is ``staticOutputHashes`` of Nix,
        and the key it makes is what ``DrvOutput::to_string`` writes.

        ``ca:build`` measured what the gap costs. ``testGC`` builds ``rootCA``
        under an out-link, collects garbage, and builds again with ``-j0``. The
        second build must find the realisation that the first one registered.
        Under the feature the first build registered nothing, because
        :meth:`_under_the_original_id` read :attr:`built_outputs` and the answer had
        filled :attr:`built_outputs_by_name` instead. The ``-j0`` build then had no
        road left and failed. Issue #14.
        """
        realised = result.result.realised_outputs()
        if not realised or result.result.built_outputs:
            return result
        hashes = await self.engine.ctx.local_store.output_hashes(parsed)
        if hashes is None:
            return result

        built: dict[str, Realisation] = {}
        for output_name, realisation in realised.items():
            digest = hashes.get(output_name)
            if digest is None:
                continue
            key = f"sha256:{digest}!{output_name}"
            built[key] = realisation.model_copy(update={"id": DrvOutput(key)})
        if not built:
            return result

        log.debug("built_outputs_rekeyed", drv_path=self.derived_path.drv_path, outputs=sorted(built))
        answer = result.copy()
        answer.result = answer.result.model_copy(update={"built_outputs": built})
        return answer

    async def _name_the_resolved_derivation(
        self,
        result: GoalResult,
        original: StorePath,
        built: StorePath,
    ) -> GoalResult:
        """The failure of a resolved build names the resolved derivation.

        Nix says two things when the build of a resolved derivation fails, and
        pynixd said neither.

        The goal of the resolved derivation has a goal that waits for it, so
        ``Goal::amDone`` at ``goal.cc:214`` writes the whole detail as an error
        message. A goal at the top of the request gets no such line, because
        the caller reports that one.

        ``DerivationGoal`` at ``derivation-goal.cc:247`` then answers "build of
        resolved derivation '%s' failed", and that short sentence is the
        result. ``dyn-drv:failing-outer`` reads it.
        """
        if str(original) == str(built) or result_succeeded(result.result) or result.raised is not None:
            # A raised `Error` escapes the worker before the outer goal ends, so Nix names nothing.
            return result
        detail = str(result.result.error_msg)
        if detail:
            # The second site that writes a failure block, beside
            # `_tell_the_client_it_failed`. Counted for the same reason:
            # `main:build` reads the number of `error:` lines of the client.
            log.debug("told_the_client_the_resolved_reason", original=str(original), built=str(built))
            await self._say(_as_an_error(detail))
        return GoalResult(
            result=result.result.model_copy(
                update={"error_msg": f"build of resolved derivation '{built}' failed"},
            ),
            resolved_outputs=result.resolved_outputs,
            produced_paths=result.produced_paths,
            dynamic_paths=result.dynamic_paths,
        )

    async def _realised_paths(
        self, parsed: Derivation, outputs: Mapping[str, StorePath | None]
    ) -> dict[str, StorePath]:
        """``checkPathValidity`` (``derivation-goal.cc:405``): each floating output's path, from its realisation.

        An output whose realisation the store lacks keeps no path, so a check refuses it and a repair builds it.
        """
        floating = {name for name, path in outputs.items() if path is None or not path.base()}
        if not floating or parsed.is_impure:
            return {}
        built = await realisations_of(
            parsed, floating, self.engine.ctx.local_store, self.derived_path.base_store_path()
        )
        if built is None:
            return {}
        return {key.rsplit("!", 1)[1]: StorePath(str(realisation.out_path)) for key, realisation in built.items()}

    async def _what_is_built(self, parsed: Derivation, wanted: set[str]) -> GoalResult | None:
        """The answer for outputs that the derivation does not name and that are built; ``None``, and the inputs come next."""
        if FEATURE_REALISATION_WITH_PATH in self.engine.ctx.local_store.features:
            return await self._timed("find what is built", self._built_under_the_resolved_one(parsed, wanted))
        if not await self._timed("check the resolution", self._resolution_finds_every_drv(parsed, set())):
            return None
        return await self._timed("already realised", self._already_realised(parsed, wanted))

    async def _built_under_the_resolved_one(self, parsed: Derivation, wanted: set[str]) -> GoalResult | None:
        """:meth:`_already_realised` for realisations keyed by path, which are under the resolved derivation.

        NIX-DEVIATION (#27): Nix's daemon looks under the original derivation alone (``derivation-goal.cc:405``), so it
        makes a goal for each input, down to the bottom, and prints ``resolved derivation: ...`` for each, before it finds
        the output. pynixd looks where the client looks (``outputs-query.cc``), and says nothing of a derivation that is
        built. A closure of 2,358 took 25 s, and takes about 1 s (nixidae/nixidae#2420). To reverse it, show an
        answer here that the client then does not find, other than one from a row under the original path alone, which Nix's
        daemon gives too.
        """
        if not self._names_no_path(parsed, wanted):
            return None
        answer = None
        found = await self.engine.built.find(self.derived_path.base_store_path(), wanted, parsed)
        hashes = None if found is None else await self.engine.ctx.local_store.output_hashes(parsed)
        if found is not None and hashes is not None and wanted <= hashes.keys():
            answer = await self._answer_with(
                {
                    key: Realisation(id=DrvOutput(key), out_path=output.path, signatures=list(output.signatures))
                    for name, output in found.items()
                    for key in [f"sha256:{hashes[name]}!{name}"]
                }
            )
        original = found is not None and any(output.under is Under.ORIGINAL for output in found.values())
        metrics.BUILT_OUTPUTS.labels(result="none" if answer is None else "original" if original else "resolved").inc()
        return answer

    @staticmethod
    def _names_no_path(parsed: Derivation, wanted: set[str]) -> bool:
        """Whether only a realisation can name each output of *wanted*, and one can."""
        paths = parsed.output_paths()
        return bool(wanted) and not parsed.is_impure and not any(str(paths.get(name, "")) for name in wanted)

    async def _resolution_finds_every_drv(self, parsed: Derivation, seen: set[str]) -> bool:
        """Whether a client that resolves *parsed* (``outputs-query.cc:90``) finds every ``.drv`` it reads.

        For realisations keyed by the hash of the original derivation. :class:`~pynixd.goals.built.BuiltOutputs` answers
        this for the ones keyed by path.

        The walk follows the client: each static input that resolves, and each dynamic input, whose produced
        ``.drv`` the producer's realisation names. A missing realisation answers false as well: the client
        cannot resolve, and the goal must realise the input. nixidae/nixidae#1245.
        """
        store = self.engine.ctx.local_store
        for input_drv_path in parsed.input_drvs:
            if str(input_drv_path) in seen:
                continue
            seen.add(str(input_drv_path))
            child = await store.read_derivation(str(input_drv_path))
            if child is None:
                return False
            if child.should_resolve(ca_derivations=False) and not await self._resolution_finds_every_drv(child, seen):
                return False
        for producer_path, node in parsed.dynamic_input_drvs.items():
            if not await self._produced_drvs_are_valid(StorePath(str(producer_path)), node, seen):
                return False
        return True

    async def _produced_drvs_are_valid(self, producer_path: StorePath, node: ChildMapNode, seen: set[str]) -> bool:
        store = self.engine.ctx.local_store
        producer = await store.read_derivation(str(producer_path))
        if producer is None:
            return False
        if node.children:
            built = await realisations_of(producer, set(node.children), store, producer_path)
            if built is None:
                return False
            for key, realisation in built.items():
                produced = StorePath(str(realisation.out_path))
                with unmarked(), detached():
                    valid = await store.is_valid_path(produced)
                if not valid:
                    return False
                child = node.children[key.rpartition("!")[2]]
                if not await self._produced_drvs_are_valid(produced, child, seen):
                    return False
        if not producer.should_resolve(ca_derivations=False):
            return True
        return await self._resolution_finds_every_drv(producer, seen)

    async def _already_realised(self, parsed: Derivation, wanted: set[str]) -> GoalResult | None:
        """The realisation of each wanted output, when the store holds one for all of them.

        **A derivation that names no output path is not therefore unbuilt.**
        A floating content-addressed output takes its path from what the build
        makes, so the derivation cannot name it, and a deferred output cannot
        name it either. The store answers instead: a realisation maps
        ``DrvOutput{staticOutputHashes(drv)[name], name}`` to the path.

        ``DerivationGoal::checkPathValidity`` at ``derivation-goal.cc:405`` reads
        it there, and a valid path makes the goal ``AlreadyValid``. pynixd read
        the derivation alone, so it found no path and built the derivation
        again. ``ca:build`` sees it in ``testGC``, which builds with ``-j0`` after a
        garbage collection and expects the rooted output to answer.

        Answers ``None`` when any wanted output names a path already, or when
        the store holds no realisation for one of them. The caller then goes
        on to the inputs and the build. Issue nixidae/nixidae#224.
        """
        if not self._names_no_path(parsed, wanted):
            return None
        built = await realisations_of(parsed, wanted, self.engine.ctx.local_store, self.derived_path.base_store_path())
        return None if built is None else await self._answer_with(built)

    async def _answer_with(self, built: dict[str, Realisation]) -> GoalResult | None:
        """The answer that names the paths of *built*, each substituted when it is gone; ``None`` when one stays away."""
        resolved_outputs: dict[str, StorePath] = {}
        for key, realisation in built.items():
            path = StorePath(str(realisation.out_path))
            if not await _held_and_valid(self.engine, path):
                # A realisation outlives a collection of its path. Nix then
                # substitutes the realised path (`derivation-goal.cc:113-122`)
                # before it builds. nixidae/nixidae#1004.
                substituted = await self._try_substitute_path(path)
                if substituted is None or not result_succeeded(substituted.result):
                    return None
            resolved_outputs[key.rpartition("!")[2]] = path

        answer = goal_success()
        answer.resolved_outputs = resolved_outputs
        answer.produced_paths = set(resolved_outputs.values())
        answer.result = answer.result.model_copy(update={"built_outputs": built})
        return answer

    async def _try_realise_the_resolved_one(
        self,
        basic: BasicDerivation,
        build_drv_path: StorePath,
        drv_path: StorePath,
        wanted: set[str],
    ) -> GoalResult | None:
        """The early cut-off: ask for the realisation of the resolved derivation.

        **Two derivations that resolve to the same one share an output, and
        the id of a realisation no longer says so.** Nix 2.34 keys a
        realisation by ``sha256:<staticOutputHashes(drv)[name]>!<name>``, which
        is a content hash of the normalised derivation, so the two carry the
        **same** id and one lookup finds what either of them put in the cache.
        The master branch keys it by ``{drvPath, outputName}``
        (``realisation.hh:25``), and two derivations that normalise to one thing
        still have two paths.

        Nix keeps the cut-off by asking again under the resolved path.
        ``derivation-goal.cc:199`` reads ``DrvOutput{pathResolved, wantedOutput}``
        for that reason. This is the same step: the resolved derivation is in
        the store by now, so ask the substituters for **its** realisations,
        and read the answer under its path.

        ``ca:issue-13247`` measures it. The test copies the realisations of
        ``use-a-more-outputs`` to a cache, deletes everything, and then
        substitutes ``use-a-prime-more-outputs^first``, whose own realisation
        was never copied. Its comment names the mechanism: "This derivation is
        the same after normalization, so we should get early cut-off, and thus
        a chance to download just the output we want rather than building
        more." Without this step pynixd builds instead, and a build makes
        every output, so ``second`` appears and ``issue-13247.sh:66`` fails.

        The caller gives the answer the id of the **original** derivation
        afterwards, through :meth:`_under_the_original_id`. A client asks under the
        id it knows. Issue #14.
        """
        if not wanted or str(build_drv_path) == str(drv_path):
            return None
        # The store holds *basic* at that path. Reading it back parses and hashes a large text again.
        resolved = from_basic_derivation(basic)
        if resolved.is_impure:
            return None

        # **The local store first, for every client.** Nix 2.35 records a
        # realisation under the resolved derivation (`derivation-goal.cc:240`),
        # so a derivation the stock daemon built answers here. Measured: pynixd
        # rebuilt such a derivation on a builder while `nix-daemon` answered at
        # once. nixidae/nixidae#1004.
        local = await self._valid_realisations(resolved, wanted, build_drv_path)
        if local is not None:
            return local

        client = next((c for c in self._watchers if c.options is not None), None)
        outcome = await self._substitute_realisations(resolved, wanted, build_drv_path, client)
        if isinstance(outcome, GoalResult):
            return outcome
        if not outcome:
            return None
        return await self._valid_realisations(resolved, wanted, build_drv_path)

    async def _valid_realisations(
        self, resolved: Derivation, wanted: set[str], build_drv_path: StorePath
    ) -> GoalResult | None:
        """The realisations of *resolved* in the local store, when every path they name is valid."""
        built = await realisations_of(resolved, wanted, self.engine.ctx.local_store, StorePath(str(build_drv_path)))
        if built is None:
            return None

        resolved_outputs: dict[str, StorePath] = {}
        for key, realisation in built.items():
            path = StorePath(str(realisation.out_path))
            if not await _held_and_valid(self.engine, path):
                return None
            resolved_outputs[key.rpartition("!")[2]] = path

        answer = goal_success()
        answer.resolved_outputs = resolved_outputs
        answer.produced_paths = set(resolved_outputs.values())
        answer.result = answer.result.model_copy(update={"built_outputs": built})
        return answer

    async def _try_realise_upstream(
        self,
        parsed: Derivation,
        wanted: set[str],
        drv_path: StorePath,
    ) -> GoalResult | None:
        """Substitute a content-addressed output by its realisation.

        **A content-addressed output has no store path to substitute by.** The
        derivation names none, so :meth:`_try_substitute_known_outputs` has nothing
        to pass and ``EnsurePath`` upstream has nothing to take. The path exists
        only in a realisation, and the realisation lives in the cache that the
        client named. :meth:`_already_realised` asks the store for one and finds
        none, so the goal took the build road. Issue nixidae/nixidae#237 measured what that
        costs: ``--max-jobs 0`` says "substitute this, do not build it", pynixd
        built anyway, and a build makes **every** output, so
        ``use-a-more-outputs^first`` also produced ``second``.

        This is the road that was missing: :meth:`_substitute_realisations` asks the
        client's substituters for the realisation, as Nix's
        ``DrvOutputSubstitutionGoal`` does. Issues nixidae/nixidae#226,
        nixidae/nixidae#237 and nixidae/nixidae#1169.

        It runs only for a derivation whose wanted outputs name no path. No
        realisation is the ordinary answer for a derivation the client must
        build, and the caller goes on to the inputs and the build.
        """
        if not wanted or parsed.is_impure:
            return None
        paths_of_drv = parsed.output_paths()
        if any(str(paths_of_drv.get(name, "")) for name in wanted):
            return None
        client = next((c for c in self._watchers if c.options is not None), None)
        outcome = await self._substitute_realisations(parsed, wanted, drv_path, client)
        if isinstance(outcome, GoalResult):
            return outcome
        if not outcome:
            return None
        return await self._already_realised(parsed, wanted)

    async def _record_under_the_resolved_one(
        self,
        parsed: Derivation,
        basic: BasicDerivation,
        drv_path: StorePath,
        outputs: Mapping[str, StorePath | None],
    ) -> None:
        """Record each substituted output under the resolved derivation, as its goal's ``checkPathValidity`` does.

        Nix builds a derivation that resolves as its resolved one, and that
        goal registers ``{resolved, output}`` once the path is valid
        (``derivation-goal.cc:402``). The client of Nix 2.35 reads the output
        there: ``deepQueryPartialDerivationOutput`` resolves the derivation and
        asks for that id (``outputs-query.cc:171``), and a missing one aborts
        ``nix-build`` (``nix-build.cc:729``). ``ca:build-cache`` measures it with
        ``dependentNonCA``.
        """
        if "ca-derivations" not in self.engine.ctx.trust.experimental_features:
            return
        if not parsed.should_resolve(ca_derivations=parsed.is_fixed_output):
            return
        resolved_path = await self._path_of_what_it_builds(basic, drv_path)
        if str(resolved_path) == str(drv_path):
            return
        hashes = await basic_output_hashes(basic)
        await self._register_realisations(
            (
                Realisation(id=DrvOutput(f"sha256:{hashes[name]}!{name}"), out_path=StorePath(path))
                for name, path in outputs.items()
                if name in hashes and path is not None and path.base()
            ),
            drv_path=resolved_path,
            check_sigs=False,
        )

    async def _substitute_realisations(
        self, parsed: Derivation, wanted: set[str], drv_path: StorePath, client: ClientConn | None
    ) -> GoalResult | bool:
        """Fetch each wanted output by the realisation a substituter of the goal holds, and record it.

        ``DerivationGoal::haveDerivation`` (``derivation-goal.cc:105``): a
        ``DrvOutputSubstitutionGoal`` reads the realisation, a path substitution
        fetches the path it names, and the store records the realisation
        (``registerDrvOutput``, with ``CheckSigs`` from Nix 2.36 on); the
        path substitution checks the path. False when an output has no
        realisation or no substituter holds its path, and the caller builds.
        A substituter that failed gives the failure of :meth:`_substitutes_failed`.
        """
        queue = self.engine.substitution_queue
        if queue is None or not substitutes_allowed(parsed, client):
            return False
        local = self.engine.ctx.local_store
        search = await substitutable_realisations(
            parsed,
            wanted,
            queue.stores_with_ids(self.substituter_ids),
            local,
            drv_path,
            by_path=FEATURE_REALISATION_WITH_PATH in local.features,
        )
        if search.found is None:
            failure = self._substitutes_failed() if search.substituter_failed else None
            return failure if failure is not None else False
        for realisation in search.found.values():
            fetched = await self._try_substitute_path(StorePath(str(realisation.out_path)))
            if fetched is None:
                log.debug("realisation_path_not_substituted", drv_output=str(realisation.id))
                return False
            if not result_succeeded(fetched.result):
                log.debug("realisation_path_substitution_failed", drv_output=str(realisation.id))
                failure = self._substitutes_failed()
                return failure if failure is not None else False
        await self._register_realisations(search.found.values(), drv_path=drv_path, check_sigs=True)
        return True

    async def _under_the_original_id(self, result: GoalResult, parsed: Derivation) -> GoalResult:
        """Give each realisation the id that the original derivation makes, and register it.

        pynixd resolves a derivation before it sends it, so the daemon builds
        a different ATerm. ``staticOutputHashes`` of the daemon therefore answers
        a different hash, and the daemon registers each realisation under that
        hash. The client holds the original derivation and queries
        ``DrvOutput{staticOutputHashes(original)[name], name}``, at
        ``Store::queryPartialDerivationOutputMap`` in ``store-api.cc:406``. It
        found no realisation, and ``nix-build.cc:730`` and ``built-path.cc:122``
        both stop the program with an assertion.

        Nix 2.34 makes the same correction. ``DerivationGoal`` builds the resolved
        derivation and then re-registers each output under the hash of the
        original one, signed again with the store's keys, because a signature
        covers the id (``derivation-goal.cc:235`` of 2.34). Nix 2.35 keys a
        realisation by the derivation it builds and registers none under the
        original (``derivation-goal.cc:217``): its client resolves the derivation
        itself, and ``record_the_build_trace`` registers the resolved one.
        Issues nixidae/nixidae#221 and nixidae/nixidae#1892.

        This goal makes the correction, and the build goal does not, because
        this goal is the one that holds the original derivation. Issue nixidae/nixidae#223
        gave the build goal the path of the resolved derivation, so the build
        goal can no longer read the original one. A build goal is also shared
        between the clients that ask for it, and each one holds its own
        original derivation.

        NIX-DEFECT (#23): the client of Nix answers a missing realisation
        with ``abort``. ``nix-build.cc:730`` asserts the output path, and
        ``built-path.cc:122`` asserts it again, so a store that registered the
        realisation under another id stops the program with SIGABRT and no
        message. A missing realisation is a state that a store can reach, and
        a client that reads a store over a socket cannot trust the store to
        agree with it. pynixd cannot correct the client, so it must never
        leave that state, and this method is the whole reason.
        """
        built = result.result.built_outputs
        if not built:
            return result

        hashes = await self.engine.ctx.local_store.output_hashes(parsed)
        answer: dict[str, Realisation] = {}
        changed = False
        for key, realisation in built.items():
            output_name = _realisation_output_name(key, realisation)
            digest = None if hashes is None else hashes.get(output_name)
            wanted = f"sha256:{digest}!{output_name}"
            if digest is None or wanted == key:
                answer[key] = realisation
                continue
            changed = True
            answer[wanted] = realisation.model_copy(update={"id": DrvOutput(wanted), "signatures": []})
            log.debug(
                "realisation_rekeyed",
                drv_path=self.derived_path.drv_path,
                output=output_name,
                sent=key,
                original=wanted,
            )

        # `changed or`, and not `needs_realisations` alone. That property asks
        # the derivation whether the store *needs* realisations, and it
        # answers False for every output that names a path -- which an
        # input-addressed output does. A derivation of that shape whose input
        # is content-addressed still gets resolved before it is sent, so the
        # daemon registers under the hash of the resolved ATerm, and the
        # correction above never reached the store.
        #
        # `ca/import-from-derivation` of the functional suite: `nix-daemon`
        # leaves `sha256:749c1858...!out` for `add-path` and pynixd left
        # `sha256:58306574...!out`, both naming the same output path. The
        # client got the right answer, so no wire comparison could see it; the
        # store comparison of issue #39 found it. Issue #40.
        #
        # `changed` is safe where `needs_realisations` was careful. It is true
        # only when the daemon answered with a realisation of its own, and a
        # daemon with `ca-derivations` off answers none -- so it cannot put
        # pynixd back in front of the `RegisterDrvOutput` refusal that
        # `needs_realisations` was written to avoid.
        #
        # **Except for an impure derivation, which `changed` does not cover.**
        # `needs_realisations` answers False for one of those on purpose, and
        # `changed` can be true beside it. Nix guards the registration with
        # `if (!drv->type().isImpure())` at `derivation-goal.cc:226`, because
        # every build of an impure derivation makes a new output and one id
        # cannot hold two. The daemon answers "Trying to register a realisation
        # of '...', but we already have another one locally", the pool
        # discards the connection as dirty, and the temporary roots it held
        # stay in the file. `main:impure-derivations` of the functional suite
        # is where the store comparison saw pynixd registering two of them.
        local = self.engine.ctx.local_store
        if (
            not parsed.is_impure
            and (changed or parsed.needs_realisations)
            and FEATURE_REALISATION_WITH_PATH not in local.features
        ):
            # As the outputs, which carry no signature of pynixd's either (`Executor.keep_outputs`).
            signer = self.engine.ctx.signer if vouched_for(parsed.required_system_features, self._terms) else None
            client = next((c for c in self._watchers if c.options is not None), None)
            named = (
                None if client is None or client.options is None else client.options.overrides.get("secret-key-files")
            )
            registered = (
                answer.values()
                if signer is None
                else await signer.sign_realisations(answer.values(), None if named is None else named.split())
            )
            await self._register_realisations(registered, check_sigs=False)
        if changed:
            result.result = result.result.model_copy(update={"built_outputs": answer})
        return result

    async def _register_realisations(
        self, realisations: Iterable[Realisation], drv_path: StorePath | None = None, *, check_sigs: bool
    ) -> None:
        """Put each realisation in the local store, under the id it now carries, keyed by *drv_path* or the goal's.

        *check_sigs* for what a substituter says, as ``derivation-goal.cc:109`` of Nix 2.36 has it.
        """
        keyed_drv = drv_path or self.derived_path.base_store_path()
        for realisation in realisations:
            if realisation.out_path is None:
                continue
            # `Realisation` carries the bare `<hash>-<name>`, which is
            # `StorePath::to_string` of Nix. `StorePath` of pynixd puts the
            # store directory in front of it again, and `IsValidPath` needs
            # the whole path.
            out_path = StorePath(str(realisation.out_path))
            with unmarked(), detached():
                valid = await self.engine.ctx.local_store.is_valid_path(out_path)
            if not valid:
                continue
            try:
                with unmarked(), detached():
                    await self.engine.ctx.local_store.register_drv_output(
                        realisation, StorePath(path=str(keyed_drv)), check_sigs=check_sigs
                    )
            except Exception:
                log.warning("register_drv_output_failed", drv_output=str(realisation.id), exc_info=True)

    async def _path_of_what_it_builds(
        self,
        basic: BasicDerivation,
        original: StorePath,
    ) -> StorePath:
        """Put the resolved derivation in the store, and answer its path.

        The daemon reads the derivation on the disk, and not the one that
        ``BuildDerivation`` carries. ``queryPartialDerivationOutputMap`` at
        ``derivation-building-goal.cc:1239`` takes the store copy whenever
        ``drvPath`` is valid there, and the client put the original derivation
        in the store when it instantiated it. So a resolved derivation sent
        under the original path answered every question about its outputs from
        the unresolved one: a deferred output had no path, the builder got a
        fallback scratch path, and the build failed with "failed to produce
        output path".

        Nix writes the resolved derivation to the store and builds that path,
        at ``derivation-resolution-goal.cc``. This does the same. Issue nixidae/nixidae#223.

        A store that cannot take a text file keeps the original path, which is
        what pynixd did before.
        """
        name = f"{_nix_drv_name(StorePath(str(original)))}.drv"
        text = await off_loop(text_size(basic.env), lambda: unparse_basic_derivation(basic))
        # The registration checks the derivation at the path, and would parse this text back.
        await keep_parsed(name, text, from_basic_derivation(basic))
        references = {str(path) for path in basic.input_srcs}
        hold = self.engine.hold

        async def root(resolved: str) -> None:
            if hold is not None:
                await hold([StorePath(path=resolved)])

        try:
            with detached():
                path = await self.engine.ctx.local_store.add_text_to_store(name, text, references, root=root)
        except Exception:
            log.warning("resolved_derivation_not_stored", drv_path=str(original), exc_info=True)
            return original
        log.debug("resolved_derivation_stored", original=str(original), resolved=path)
        # **The client reads which derivation the daemon really builds.**
        # `DerivationResolutionGoal` starts an activity with this text at
        # `derivation-resolution-goal.cc:150`, and the plain logger of the
        # client prints the text of an activity with three points after it.
        await self._say(f"resolved derivation: '{original}' -> '{path}'...\n")
        return StorePath(path=path)

    async def _say(self, text: str) -> None:
        """Send one line to each client that watches this goal."""
        async with self._lock:
            watchers = list(self._watchers)
        for client in watchers:
            await client.send(LogNext(text=text))

    async def _say_at(self, level: int, text: str) -> None:
        """``printMsg`` in the daemon: each watcher gets the line unless it is above its verbosity (``daemon.cc:89``)."""
        async with self._lock:
            watchers = list(self._watchers)
        for client in watchers:
            verbosity = client.options.verbosity if client.options is not None else Verbosity.INFO
            if level <= verbosity:
                await client.send(LogNext(text=f"{text}\n"))

    async def _contents_good(self, path: StorePath) -> bool:
        return await self.engine.contents_good(path, self._say_at)

    async def _is_valid(self, path: StorePath) -> bool:
        with unmarked(), detached():
            return await self.engine.ctx.local_store.is_valid_path(StorePath(path=str(path)))

    async def _repair_if_valid(
        self, parsed: Derivation, drv_path: StorePath, outputs: Mapping[str, StorePath | None]
    ) -> GoalResult | None:
        """``DerivationGoal`` under repair (``derivation-goal.cc:78``), up to ``repairClosure``; ``None`` builds again.

        Each output's contents are checked, then substituted with repair, valid or not. Outputs that are
        all valid and good lead to the closure.

        NIX-DEFECT (#23): after ``derivation-goal.cc:136`` gives up on a corrupt
        output, ``acquireResources`` (``build/derivation-building-goal.cc:494``)
        skips the build as if the output were valid, so Nix 2.35 reports the
        corruption, succeeds, and repairs nothing; a corrupt path in the
        closure is the same. pynixd builds the corrupt path again in repair
        mode, as ``replaceValidPath`` (``unix/build/derivation-builder.cc:269``)
        intends; Lillecarl/nix#393 holds the report.
        """
        paths = {name: path for name, path in sorted(outputs.items()) if path is not None and path.base()}
        for path in paths.values():
            if await self._is_valid(path):
                await self._contents_good(path)
        failed = False
        for path in paths.values():
            goal = await self.engine.get_substitute_path_goal(path, self.substituter_ids, repair=True, keys=self.keys)
            attempt = await self.run_child(goal)
            failed = failed or (attempt.found and not result_succeeded(attempt.result.result))
        if failed and (refusal := self._substitutes_failed()) is not None:
            return refusal
        # `checkPathValidity`: an output with no known path is absent, so the derivation builds.
        if len(paths) != len(outputs):
            return None
        for path in paths.values():
            if not (await self._is_valid(path) and await self._contents_good(path)):
                return None
        return await self._repair_closure(parsed, drv_path, paths)

    async def _repair_closure(
        self, parsed: Derivation, drv_path: StorePath, wanted: Mapping[str, StorePath]
    ) -> GoalResult:
        """``DerivationGoal::repairClosure`` (``derivation-goal.cc:277``): the outputs are good; repair what they need.

        A bad path that an input derivation makes is built again in repair mode; any other is substituted
        with repair.
        """
        own = {str(path) for path in parsed.output_paths().values() if str(path)}
        closure = await self.engine.closure(str(path) for path in wanted.values())
        members = sorted((str(p) for p in closure if str(p) not in own), key=lambda p: p.rsplit("/", 1)[-1])
        derivers: dict[str, str] | None = None
        rebuilds: list[EnsureDerivedPathGoal] = []
        substitutes: list[StorePath] = []
        for member in members:
            if await self._contents_good(StorePath(member)):
                continue
            await self._say_at(
                Verbosity.ERROR, f"found corrupted or missing path '{member}' in the output closure of '{drv_path}'"
            )
            if derivers is None:
                derivers = await self._derivers_in_the_input_closure(drv_path)
            deriver = derivers.get(member)
            if deriver is None:
                substitutes.append(StorePath(member))
                continue
            dp = DerivedPath.built(StorePath(deriver), OutputsAll())
            rebuilds.append(
                await self.engine.get_ensure_derived_path_goal(
                    dp, BuildMode.REPAIR, self.substituter_ids, keys=self.keys
                )
            )
        repaired = True
        if rebuilds:
            async with self._lock:
                subscribers = list(self._subscribers)
            for goal in rebuilds:
                goal.note_a_parent()
                await goal.subscribe_many(subscribers)
            results = await self.run_child(DependencyGroupGoal(self.engine, rebuilds))
            repaired = all(result_succeeded(result.result) for result in results)
        for path in substitutes:
            substitute = await self.engine.get_substitute_path_goal(
                path, self.substituter_ids, repair=True, keys=self.keys
            )
            attempt = await self.run_child(substitute)
            repaired = repaired and attempt.found and result_succeeded(attempt.result.result)
        if not repaired:
            return goal_failure(
                f"some paths in the output closure of derivation '{_magenta(str(drv_path))}' could not be repaired",
                BuildResultStatus.MISC_FAILURE,
            )
        answer = goal_success()
        answer.resolved_outputs = dict(wanted)
        answer.produced_paths = set(wanted.values())
        return await self._say_what_it_produced(answer, parsed, set(wanted))

    async def _derivers_in_the_input_closure(self, drv_path: StorePath) -> dict[str, str]:
        """Each output path an input derivation names, and that derivation (``derivation-goal.cc:316``)."""
        local = self.engine.ctx.local_store
        derivers: dict[str, str] = {}
        for path in await self.engine.closure([str(drv_path)]):
            if not str(path).endswith(".drv"):
                continue
            parsed = await local.read_derivation(str(path))
            if parsed is None:
                continue
            for output in parsed.output_paths().values():
                if str(output):
                    derivers[str(output)] = str(path)
        return derivers

    async def _refuse_an_impure_input(self, parsed: Derivation, drv_path: StorePath) -> GoalResult | None:
        """A pure derivation cannot depend on an impure one.

        ``DerivationResolutionGoal::init`` at ``derivation-resolution-goal.cc:67``
        reads each input derivation and raises before it builds any of them.
        The message is the one below, and ``impure-derivations.sh:50`` of the
        functional suite greps for it.

        An impure derivation may depend on an impure one, and so may a
        fixed-output derivation. Neither one takes its output path from the
        hash of its inputs, so an input that changes every build changes
        nothing about it.

        Nix guards the check with the ``impure-derivations`` feature, and pynixd
        cannot ask the setting. It needs no guard: an impure derivation exists
        only when the feature is on.

        Nix throws the message, so it ends the request (:attr:`raised`). As a result
        it would reach the client as a ``MiscFailure``, and Determinate's client
        prints that as "(cancelled)" with no text. nixidae/nixidae#1276.
        """
        if parsed.is_impure or parsed.is_fixed_output:
            return None
        for input_drv_path in parsed.input_drvs:
            given = await self.engine.ctx.local_store.read_derivation(input_drv_path)
            if given is not None and given.is_impure:
                message = f"pure derivation '{drv_path}' depends on impure derivation '{input_drv_path}'"
                refusal = goal_failure(message, BuildResultStatus.UNKNOWN)
                refusal.raised = message
                return refusal
        return None

    async def _input_paths(self, parsed: Derivation, dynamic_paths: DynamicPathMap) -> DynamicPathMap:
        """Name the store path of each output of each input derivation.

        :func:`resolve_derivation` needs one path for each of them, and a child goal
        gives a path only for the outputs that it built.
        :meth:`_input_outputs_requiring_goals` starts no goal for an output that is
        valid already, and a content-addressed input has no path in its own
        derivation. So neither source answers alone.

        A derivation that is not in the store answers with its own path, which
        is what :func:`to_basic_derivation` did before this. That path is not the
        output, and no build works from it, but ``inputSrcs`` is not empty and
        the error that the daemon gives names the derivation. An output that
        the derivation reads but does not name gets nothing, and
        :func:`resolve_derivation` then says which one.
        """
        answer: DynamicPathMap = dict(dynamic_paths)
        for input_drv_path, output_names in parsed.input_drvs.items():
            drv_path = StorePath(input_drv_path)
            static: dict[str, StorePath] | None = None
            for output_name in output_names:
                key = (drv_path, output_name)
                built = dynamic_paths.get(key)
                if built is not None:
                    answer[key] = built
                    continue
                if static is None:
                    input_parsed = await self.engine.ctx.local_store.read_derivation(str(drv_path))
                    if input_parsed is None:
                        log.warning("input_derivation_not_found", drv_path=str(drv_path))
                        static = dict.fromkeys(output_names, drv_path)
                    else:
                        static = input_parsed.output_paths()
                path = static.get(output_name)
                if path:
                    answer[key] = path
        return answer

    async def _refuse_a_failed_input(
        self,
        child_results: list[GoalResult],
        drv_path: StorePath,
        parsed: Derivation,
        nodes: list[InputNode] | None = None,
    ) -> GoalResult | None:
        """Answer a failure when an input derivation did not build.

        **A derivation with a failed input is not built.**
        ``DerivationBuildingGoal::inputsRealised`` of Nix counts the failed
        dependencies and fails the goal, and it starts no builder.

        pynixd read the results of its input goals for their dynamic paths
        alone and then went on. Two things followed from that, and the
        recorded output of ``main:build`` holds both. :func:`resolve_derivation` used
        the output path of an input that nothing built, so ``AddToStore`` of the
        resolved derivation failed with "path '...-x3' is not valid" and
        :meth:`_path_of_what_it_builds` wrote ``resolved_derivation_not_stored``. The
        build request then went to the daemon, which refused it with "Cannot
        build '...-x4.drv'. Reason: 2 dependencies failed."

        The answer was therefore right and the road to it was wrong: pynixd
        asked a daemon to tell it something it already knew. Issue nixidae/nixidae#235.

        **The number in the message is not the number of inputs that failed.**
        ``Goal::amDone`` at ``goal.cc:242`` gives the rule: the first waitee that
        fails increments ``nrFailed``, and when ``keep-going`` is off the same
        branch drops every waitee that is left. The goal then wakes with
        ``nrFailed == 1``, whatever number of inputs would have failed. With
        ``keep-going`` on no waitee is dropped, and the number is the whole
        count.

        ``main:build`` measured it. ``nix build -f fod-failing.nix -L x4`` builds
        x2 and x3, both give a hash mismatch, and ``build.sh:196`` asserts
        "Reason: 1 dependency failed." pynixd counted both and wrote 2.

        pynixd waits for each input goal and Nix stops waiting at the first
        failure. The message is the same, and the timing is not: a second
        input that is still building holds this goal until it ends. Nix does
        not cancel that build either -- it only removes the edge -- so no
        client sees a different set of builds, and a slow second input costs
        pynixd the wait that Nix saves.

        **Nix counts input nodes, not outputs.** ``addWaiteeDerivedPath`` at
        ``derivation-resolution-goal.cc:36`` makes one goal per input with all
        its wanted outputs, so a failed ``in.drv^out,dev`` is one dependency.
        pynixd has a goal per output; *nodes* names each one's input.
        nixidae/nixidae#1005.
        """
        failed_at = [index for index, result in enumerate(child_results) if not result_succeeded(result.result)]
        failed = [child_results[index] for index in failed_at]
        if not failed:
            return None
        client = next((c for c in self._watchers if c.options is not None), None)
        keep_going = bool(client.options.keep_going) if client is not None and client.options is not None else False
        # The shape that `_build_failure_message` of `goals/engine.py` uses
        # for `BuildPaths`. The child that failed has written its own reason
        # already, through `_tell_the_client_it_failed`, so this names the
        # count and does not repeat the text.
        failed_nodes = len(failed) if nodes is None else len({nodes[index] for index in failed_at})
        count = failed_nodes if keep_going else 1
        log.debug(
            "input_derivation_failed",
            drv_path=str(drv_path),
            failed=len(failed),
            reported=count,
            keep_going=keep_going,
        )
        dependency = "dependency" if count == 1 else "dependencies"
        # `inputsRealised` at `derivation-building-goal.cc:111` writes this
        # message. It colours the path and the reason, and it adds the
        # section of `showKnownOutputs` after them. The line feed carries no
        # indent: `_as_an_error` adds the seven spaces when it writes the log
        # line, and the text of the answer keeps none.
        refusal = goal_failure(
            f"Cannot build '{_magenta(str(drv_path))}'.\n"
            f"Reason: {_ANSI_RED}{count} {dependency} failed{_ANSI_NORMAL}." + _show_known_outputs(parsed),
            BuildResultStatus.DEPENDENCY_FAILED,
        )
        # The first failed input is the one that `amDone` counts, so its name
        # is the name of this failure as well.
        refusal.failing_derivation = failed[0].failing_derivation
        refusal.raised = next((f.raised for f in failed if f.raised is not None), None)
        return refusal

    async def _realise_input_derivations(self, parsed: Derivation) -> list[tuple[InputNode, GoalResult]]:
        """Each input goal's result, beside the input node it builds an output of."""
        child_goals: list[EnsureDerivedPathGoal] = []
        nodes: list[InputNode] = []
        deferrable = await self._lets_inputs_wait(parsed)
        for input_drv_path, output_names in parsed.input_drvs.items():
            needed_outputs = await self._input_outputs_requiring_goals(
                StorePath(input_drv_path),
                output_names,
            )
            for output_name in output_names:
                if output_name in needed_outputs:
                    child_goals.append(
                        await self._child_goal(StorePath(input_drv_path), output_name, deferrable=deferrable)
                    )
                    nodes.append((str(input_drv_path), ()))

        for input_drv_path, node in parsed.dynamic_input_drvs.items():
            for child_dp in _child_map_to_derived_paths(StorePath(input_drv_path), node):
                child_goals.append(
                    await self.engine.get_ensure_derived_path_goal(
                        child_dp, self._input_mode, self.substituter_ids, keys=self.keys
                    )
                )
                nodes.append((child_dp.drv_path, child_dp.chain))

        if not child_goals:
            return []

        # **The client watches the build of each input as well.** Nix sends
        # `building '<input>.drv'...` and, when the input fails, `Cannot build
        # '<input>.drv'. Reason: builder failed with exit code N.` A client of
        # pynixd saw neither: it read "1 dependency failed" for the derivation
        # it asked for, and nothing at all about the dependency that failed.
        # `_ensure_nested` already does this for the next level of a dynamic
        # derivation.
        async with self._lock:
            subscribers = list(self._subscribers)
        for goal in child_goals:
            goal.note_a_parent()
            await goal.subscribe_many(subscribers)

        results = await self.run_child(DependencyGroupGoal(self.engine, child_goals))
        return list(zip(nodes, results, strict=True))

    async def _input_outputs_requiring_goals(
        self,
        drv_path: StorePath,
        output_names: list[str],
    ) -> set[str]:
        parsed = await self.engine.ctx.local_store.read_derivation(str(drv_path))
        if parsed is None:
            return set(output_names)
        paths = parsed.output_paths()
        needed: set[str] = set()
        for output_name in output_names:
            output_path = paths.get(output_name)
            # A floating content-addressed output names no path: `StorePath("")`.
            # Nix parses the path of `IsValidPath` before `startWork`, so an
            # empty one ends the session on the wire.
            # `derivation-resolution-goal.cc:46`: under repair every input gets a goal, valid or not.
            if not output_path or self.build_mode == BuildMode.REPAIR:
                needed.add(output_name)
                continue
            if not await _held_and_valid(self.engine, StorePath(str(output_path))):
                needed.add(output_name)
        return needed

    async def _child_goal(
        self, drv_path: StorePath, output_name: str, *, deferrable: bool = False
    ) -> EnsureDerivedPathGoal:
        dp = DerivedPath.built(drv_path, OutputsNames(frozenset({output_name})))
        return await self.engine.get_ensure_derived_path_goal(
            dp, self._input_mode, self.substituter_ids, keys=self.keys, deferrable=deferrable
        )

    async def _lets_inputs_wait(self, parsed: Derivation) -> bool:
        """Whether this derivation's inputs may stay where a substituter serves them (``docs/design/deferred-inputs.md``).

        Only when the local store could never build the derivation, or the client keeps it off that store, so its build
        runs elsewhere and staging puts the inputs there. When another client then lets the build run here, staging
        brings the inputs here first. Not for a check, a repair or an impure derivation, which build here or read the store.
        Not for a derivation that resolves: the resolved ``.drv`` names its inputs as references, which must be
        valid here. Not under ``--fallback``: a deferred input that cannot be had at staging fails the build, where
        the usual path would build the input instead.
        """
        if self.build_mode != BuildMode.NORMAL or parsed.is_impure:
            return False
        ca_derivations = parsed.is_fixed_output and "ca-derivations" in self.engine.ctx.trust.experimental_features
        if parsed.should_resolve(ca_derivations=ca_derivations):
            return False
        options = next((c.options for c in self._watchers if c.options is not None), None)
        if options is not None and options.try_fallback:
            return False
        known_paths = all(path and path.base() for path in parsed.output_paths().values())
        features = required_features(parsed.required_system_features, known_paths=known_paths)
        features |= self._terms.features
        return await self.engine.builds_elsewhere(
            parsed.platform, features, options, list(self._watchers), route=self._route
        )

    @property
    def _input_mode(self) -> BuildMode:
        """``derivation-resolution-goal.cc:46``: an input builds normally, unless the request repairs."""
        return BuildMode.NORMAL if self.build_mode == BuildMode.CHECK else self.build_mode

    async def _bring_here(self, result: GoalResult, drv_path: str) -> GoalResult:
        """*result* with its outputs in the local store: the build left them on its builder for a deferrable goal,
        and this goal needs them here (``docs/design/deferred-outputs.md``).

        A pull that brings nothing fails the goal as a lost deferred input does: ``TransientFailure``.
        """
        scheduler = self.engine.ctx.scheduler
        if scheduler is None:
            return goal_failure("pynixd: outputs held on a builder need a configured scheduler")
        # Before the pull: the staging's roots end with it, and nothing may collect the outputs in between.
        await self.engine.hold_what_it_made(result)
        try:
            await scheduler.bring_here(drv_path, result.absent, result.produced_paths)
        except InputsUnavailable as e:
            return goal_failure(str(e), BuildResultStatus.TRANSIENT_FAILURE)
        here = result.copy()
        here.absent = {}
        return here

    async def _defer_known_outputs(self, output_paths: Mapping[str, StorePath | None]) -> GoalResult | None:
        """Name each output without importing it, when a substituter serves every one the local store lacks.

        ``None`` takes the usual path: an output with no path (a floating content-addressed one), an output no
        substituter serves by :class:`ProbePathGoal`'s rules, or outputs the local store holds already. The answer
        carries in :attr:`GoalResult.absent` the narinfo of each path of their closure that the local store lacks;
        the build that needs them stages them where it runs. Nothing is produced here, so nothing is held for the
        client, and no realisation is written: only an output whose path the derivation names is deferred.
        """
        if not output_paths or any(path is None or not path.base() for path in output_paths.values()):
            return None
        absent: dict[StorePath, DeferredPath] = {}
        for path in output_paths.values():
            if path is None:
                return None
            probe = await self.engine.get_probe_path_goal(path, self.substituter_ids, keys=self.keys)
            availability = await self.run_child(probe)
            if not availability.found:
                return None
            absent.update(availability.absent)
        if not absent:
            return None
        result = goal_success()
        result.resolved_outputs = {name: path for name, path in output_paths.items() if path is not None}
        result.absent = absent
        return result

    async def _try_substitute_known_outputs(
        self, output_paths: Mapping[str, StorePath | None], ca: ContentAddress | None = None
    ) -> GoalResult | None:
        """Substitute each output whose path the derivation already names.

        *ca* is the derivation's fixed address, as ``derivation-goal.cc:122`` passes it.

        **A content-addressed output has no path here, and the empty path is
        not a store path.** :meth:`output_paths` of ``drv_parser.py`` answers
        ``StorePath("")`` for such an output, because the name is what asks the
        store for a realisation. This method takes a path to the wire, so it
        must drop that entry.

        An empty path reached ``EnsurePath`` upstream before this filter, and
        the daemon then closed the connection with no error word:
        ``daemon.cc:701`` parses the store path **before**
        ``logger->startWork()``, so ``canSendStderr`` is still false when
        ``parseStorePath`` throws, and ``daemon.cc:1213`` rethrows for that
        reason. The client of pynixd read the end of the file and reported
        :exc:`IncompleteReadError`. ``ca:build-cache`` and ``ca:issue-13247`` both
        failed that way. Issue nixidae/nixidae#234.
        """
        selected = {name: path for name, path in output_paths.items() if path is not None and path.base()}
        if not selected:
            return None

        results: dict[str, GoalResult] = {}
        for output_name, path in selected.items():
            if await _held_and_valid(self.engine, path):
                results[output_name] = GoalResult(
                    result=goal_success().result,
                    resolved_outputs={output_name: path},
                    produced_paths={path},
                )
                continue
            substituted = await self._try_substitute_path(path, ca)
            if substituted is None:
                return None
            if not result_succeeded(substituted.result):
                return self._substitutes_failed()
            results[output_name] = substituted.with_single_output(output_name, path)

        merged = goal_success()
        for output_name, result in results.items():
            merged.resolved_outputs[output_name] = selected[output_name]
            merged.produced_paths.update(result.produced_paths)
        return merged

    def _substitutes_failed(self) -> GoalResult | None:
        """``derivation-goal.cc:124``: a failed substitution fails the goal, and ``None`` builds it under ``--fallback``."""
        client = next((c for c in self._watchers if c.options is not None), None)
        if client is not None and client.options is not None and client.options.try_fallback:
            return None
        return goal_failure(
            f"some substitutes for the outputs of derivation '{self.derived_path.drv_path}' failed"
            " (usually happens due to networking issues); try '--fallback' to build derivation from source ",
            BuildResultStatus.TRANSIENT_FAILURE,
        )

    async def _say_what_it_produced(
        self,
        result: GoalResult,
        parsed: Derivation,
        wanted: set[str],
    ) -> GoalResult:
        """Put a realisation for each wanted output in the answer.

        A status alone does not name a path.
        ``DerivationBuildingGoal::checkPathValidity`` of Nix answers with one
        realisation for each output it found, and a client reads the output
        paths out of them. pynixd answered an already-valid derived path with
        an empty map, so ``nix build --json`` wrote no ``outputs`` key at all:
        ``BuiltPath::Built::toJSON`` writes that key once for each output.
        Issue nixidae/nixidae#218.

        **The realisation also goes into the store.**
        ``DerivationGoal::checkPathValidity`` at ``derivation-goal.cc:445`` does
        that: the output path is valid, and no realisation names it, so it
        writes one. A client then reads the path back through
        ``queryPartialDerivationOutputMap``. ``ca:build`` needs it, at the second
        build of ``dependentNonCA``: that build is a cut-off, so nothing is
        built and this answer is the whole answer. Issue nixidae/nixidae#223.
        """
        if result.result.built_outputs:
            return result
        hashes = await self.engine.ctx.local_store.output_hashes(parsed)
        if hashes is None:
            return result

        built: dict[str, Realisation] = {}
        for output_name, path in result.resolved_outputs.items():
            digest = hashes.get(output_name)
            if output_name not in wanted or digest is None:
                continue
            # `sha256:<hex>!<name>` is `DrvOutput::to_string` of Nix, and the
            # bare `<hash>-<name>` is `StorePath::to_string`, which is what
            # `Realisation` carries in its JSON.
            key = f"sha256:{digest}!{output_name}"
            # `DrvOutput(key)` and not `key`: the field is a `DrvOutput`, and
            # it parses the two halves that `to_string` joined.
            #
            # `StorePath(path)` and not the base name taken by hand. A
            # `StorePath` holds the base name already, and its pydantic
            # serializer writes that, so the `PurePath(...).name` here made
            # the value the class makes anyway.
            built[key] = Realisation(id=DrvOutput(key), out_path=StorePath(path))
        if not built:
            return result

        if parsed.needs_realisations:
            await self._register_realisations(built.values(), check_sigs=False)

        answer = result.copy()
        answer.result = answer.result.model_copy(update={"built_outputs": built})
        return answer

    async def _try_substitute_path(self, path: StorePath, ca: ContentAddress | None = None) -> GoalResult | None:
        substitute_goal = await self.engine.get_substitute_path_goal(path, self.substituter_ids, ca=ca, keys=self.keys)
        async with self._lock:
            watchers = list(self._watchers)
        for client in watchers:
            await substitute_goal.subscribe(client)
        try:
            attempt = await self.run_child(substitute_goal)
        finally:
            with anyio.CancelScope(shield=True):
                for client in watchers:
                    await substitute_goal.unsubscribe(client)
        return attempt.result if attempt.found else None

    async def subscribe_many(self, clients: list[ClientConn]) -> None:
        for client in clients:
            await self.subscribe(client)


def _child_map_to_derived_paths(drv_path: StorePath, node: ChildMapNode) -> list[DerivedPath]:
    results: list[DerivedPath] = []

    def walk(current: ChildMapNode, chain: tuple[str, ...]) -> None:
        for child_name, child_node in current.children.items():
            walk(child_node, (*chain, child_name))
        results.extend(
            [
                DerivedPath.built(
                    SingleDerivedPath(path=drv_path, outputs=chain), OutputsNames(frozenset({output_name}))
                )
                for output_name in current.outputs
            ]
        )

    walk(node, ())
    return results


def _realisation_output_name(key: str, realisation: Any) -> str:
    name = getattr(realisation.id, "output_name", "")
    return str(name) if name else key.split("!", 1)[-1]


def _only_wanted_outputs(result: BuildResult, wanted: set[str]) -> BuildResult:
    """Keep the outputs that the derived path names, and drop the others.

    The daemon builds every output of the derivation, so it answers with every
    output. A derived path names the outputs that the client wants, and
    ``derivation-goal.cc:291`` of Nix removes each other output from the answer.
    This makes the same removal, so ``drv^out`` answers with ``out`` alone.
    """
    update: dict[str, object] = {}
    built = result.built_outputs
    if built:
        kept = {key: item for key, item in built.items() if _realisation_output_name(key, item) in wanted}
        if len(kept) != len(built):
            update["built_outputs"] = kept
    # The shape a client with `realisation-with-path-not-hash` reads, keyed
    # by output name. nixidae/nixidae#1006.
    by_name = result.built_outputs_by_name
    if by_name:
        kept_by_name = {name: item for name, item in by_name.items() if name in wanted}
        if len(kept_by_name) != len(by_name):
            update["built_outputs_by_name"] = kept_by_name
    return result.model_copy(update=update) if update else result
