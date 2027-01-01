"""BuildDerivation action goal."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, ClassVar

import anyio
import structlog

from pynixd_store.store_path import StorePath

from .. import metrics
from ..build_result import result_succeeded
from ..exceptions import DelegationLoopError
from ..limits import BUILDS_AGAIN, timeout_of, what_ended
from ..reach import RouteSource
from ..routes import RouteResult
from ..serde import (
    BuildDerivationRequest,
    BuildDerivationResponse,
    BuildResult,
    BuildResultStatus,
    LogNext,
)
from ..session import detached
from ..session_options import DaemonHeader, limited
from ..store.base import unmarked
from ..system_features import terms_of
from .goal import ExecutionGoal
from .results import GoalResult, goal_failure

if TYPE_CHECKING:
    from collections.abc import Mapping

    from nix_daemon_protocol.ids import BuildId

    from ..answer import Answer
    from ..build_queue import QueuedBuild
    from ..connection import ClientConn
    from ..deferred import DeferredPath
    from ..limits import Limit, SetLimit
    from ..reach import Reach
    from ..scheduler import Scheduler
    from ..serde import SetOptionsRequest
    from .engine import GoalEngine

log = structlog.get_logger(__name__)

_RECHECK_S = 60.0
"""How often a holder that waits on a build with no limit running looks again."""


_LOST_MACHINE_RECHECK_S = 0.1
"""The shortest pause between two looks at a build whose wait for a machine is nearly over."""


def _tighter(mine: int, owner: int) -> int:
    """My limit, when the owner's does not already end the build first."""
    return mine if mine and (not owner or mine < owner) else 0


def limits_the_owner_leaves(mine: SetOptionsRequest | None, owner: SetOptionsRequest | None) -> tuple[int, int]:
    """``(max-silent-time, timeout)`` in seconds that this holder enforces itself; 0 for none.

    The upstream daemon enforces the owner's limits, so a holder enforces only
    a limit that is tighter than the owner's.
    """
    if mine is None or mine is owner:
        return 0, 0
    if owner is None:
        return int(mine.max_silent_time), timeout_of(mine)
    return (
        _tighter(int(mine.max_silent_time), int(owner.max_silent_time)),
        _tighter(timeout_of(mine), timeout_of(owner)),
    )


def limit_reached(build: QueuedBuild, silent: int, timeout: int, now: float) -> tuple[int | None, float]:
    """The limit in seconds that has passed, or ``None``, and how long to wait before the next look.

    The clock starts when the build starts, as in ``Worker::waitForInput``: time
    in the queue counts against neither limit.
    """
    started = build.started_at
    if started is None:
        return None, _RECHECK_S
    deadlines: list[tuple[float, int]] = []
    if silent:
        deadlines.append(((build.last_output_at or started) + silent, silent))
    if timeout:
        deadlines.append((started + timeout, timeout))
    if not deadlines:
        return None, _RECHECK_S
    deadline, limit = min(deadlines)
    if now >= deadline:
        return limit, 0.0
    return None, deadline - now


def _timed_out(seconds: int) -> BuildDerivationResponse:
    """What Nix answers for a goal it timed out, ``goal.cc:23``."""
    return BuildDerivationResponse(
        result=BuildResult(
            status=BuildResultStatus.TIMED_OUT,
            error_msg=f"timed out after {seconds} seconds",
        )
    )


def _with_the_rule(
    response: BuildDerivationResponse, limits: Mapping[Limit, SetLimit], *, of_another: bool = False
) -> BuildDerivationResponse:
    """*response*, with the rule that set the limit at which the build ended."""
    result = response.result
    if not limits or result_succeeded(result):
        return response
    timed_out = result.status == BuildResultStatus.TIMED_OUT
    said = what_ended(str(result.error_msg), limits, timed_out=timed_out, of_another=of_another)
    if said is None:
        return response
    return response.model_copy(
        update={"result": result.model_copy(update={"error_msg": f"{result.error_msg}\n{said}"})}
    )


def _no_machine(build: QueuedBuild, route: Reach | None, patience: float) -> BuildDerivationResponse:
    """The end of a client's wait for a machine of its pool, with the last reason it read. The pool of its *route*: those
    of *build* are another client's now."""
    place = build.place_words() if route is None else route.words()
    why = f": {build.told_wait}" if build.told_wait else ""
    log.warning("route_timeout", build_id=int(build.build_id), place=place, after_s=patience)
    source = RouteSource.SESSION if route is None else route.source
    metrics.ROUTES.labels(result=RouteResult.TIMEOUT, source=source).inc()
    return BuildDerivationResponse(
        result=BuildResult(
            status=BuildResultStatus.TIMED_OUT,
            error_msg=f"no machine of {place} took the build within {patience:g} seconds{why}",
        )
    )


@dataclass
class BuildDerivationGoal(ExecutionGoal[GoalResult]):
    """Execute a single derivation build via the scheduler's build queue."""

    may_reach_a_root_goal: ClassVar[bool] = False
    """A build goal reaches no root goal, so a caller may wait and keep its place.

    :meth:`_run_and_let_the_next_goal_enqueue` calls the scheduler and nothing else
    before the build is on the queue. :attr:`Goal.may_reach_a_root_goal` gives the
    rule. Issue nixidae/nixidae#246.
    """

    engine: GoalEngine
    request: BuildDerivationRequest
    _subscribers: list[ClientConn] = field(default_factory=list)
    _active_subscribers: list[ClientConn] = field(default_factory=list)
    absent_inputs: dict[StorePath, DeferredPath] = field(default_factory=dict)
    """The deferred inputs the ensure goals found for this build, for :attr:`QueuedBuild.absent_inputs`."""
    route: Reach | None = None
    """Where the client's rule sends the build, in place of what its options say."""
    limits: Mapping[Limit, SetLimit] = field(default_factory=dict)
    """What rules set for this build, in place of the client's options."""
    _build_id: BuildId | None = None
    _wants_here: bool | None = None
    """:meth:`wanted`: ``None`` until an ensure goal says; a caller that says nothing needs the outputs here."""
    _finished: bool = False
    _reached_the_queue: anyio.Event = field(default_factory=anyio.Event)
    """Set when the build is on the queue, or when this goal ends without one.

    A root goal of a request waits for this before it lets the next root goal
    enqueue. The end of the build is far later, and the order needs the
    earlier moment. Issue nixidae/nixidae#246.
    """

    def __post_init__(self) -> None:
        """Initialize the ExecutionGoal base with the shared engine."""
        ExecutionGoal.__init__(self, self.engine)

    def defer_inputs(self, absent: Mapping[StorePath, DeferredPath]) -> None:
        """Add the deferred inputs one ensure goal found; every goal that shares this build adds its own."""
        self.absent_inputs.update(absent)

    def wanted(self, *, here: bool) -> None:
        """An ensure goal waits for this build; *here*: it needs the outputs in the local store.

        Only deferrable input goals alone let the outputs stay on the builder (``docs/design/deferred-outputs.md``).
        A goal that needs them here after the build reached the queue tells the queued build.
        """
        if here:
            self._wants_here = True
            scheduler = self.engine.ctx.scheduler
            if self._build_id is not None and scheduler is not None:
                queued = scheduler.queue.by_id.get(self._build_id)
                if queued is not None:
                    queued.wants_here = True
        elif self._wants_here is None:
            self._wants_here = False

    async def wait_until_it_reached_the_queue(self) -> None:
        """Return when the build is on the queue, or when this goal ended."""
        await self._reached_the_queue.wait()

    async def subscribe(self, client: ClientConn | None) -> None:
        """Register a client for real-time log forwarding during the build."""
        if client is None:
            return
        async with self._lock:
            if self._finished:
                return
            build_id = self._build_id
            if build_id is None:
                self._subscribers.append(client)
                return
        await self._subscribe_active(build_id, client)

    async def unsubscribe(self, client: ClientConn | None) -> None:
        """Stop sending the log of this build to *client*.

        The build runs on for every other client that asked for it. This says
        one client stopped listening, and nothing more. Issue nixidae/nixidae#235.
        """
        if client is None:
            return
        async with self._lock:
            build_id = self._build_id
            while client in self._subscribers:
                self._subscribers.remove(client)
            while client in self._active_subscribers:
                self._active_subscribers.remove(client)
        if build_id is not None:
            await self.engine.unsubscribe_build(build_id, client)

    async def _subscribe_active(self, build_id: BuildId, client: ClientConn) -> None:
        if not await self.engine.subscribe_build(build_id, client):
            return

        should_unsubscribe = False
        async with self._lock:
            if self._finished or self._build_id != build_id:
                should_unsubscribe = True
            else:
                self._active_subscribers.append(client)

        if should_unsubscribe:
            await self.engine.unsubscribe_build(build_id, client)

    async def _run(self) -> GoalResult:
        # **Every road out of this method must let the next goal enqueue.**
        # A goal that fails before it reaches the queue would otherwise hold
        # every root goal after it in the order. Issue nixidae/nixidae#246.
        try:
            return await self._run_and_let_the_next_goal_enqueue()
        finally:
            self._reached_the_queue.set()

    async def _run_and_let_the_next_goal_enqueue(self) -> GoalResult:
        if self.engine.ctx.scheduler is None:
            return goal_failure("pynixd: BuildDerivation requires a configured scheduler")
        # Before the queue: an untrusted request must not join a trusted build of the same derivation either.
        refused = self.engine.refusal(str(self.request.drv_path), self.request.derivation)
        if refused is not None:
            return goal_failure(refused, BuildResultStatus.INPUT_REJECTED)

        # **The build carries the options of the client that asked for it.**
        # A build runs after the request of the client returned, so the
        # connection that runs it must get the set from the queue. Issue nixidae/nixidae#231.
        options = next((c.options for c in self._subscribers if c.options is not None), None)
        # *options* count for the request. The build and this client's own wait for it have the limits of the rules. A
        # client that sent nothing waits without the times of this host, which only the build gets.
        runs_with = limited(options, self.limits, self.engine.ctx.daemon_header)
        waits_with = runs_with if options is not None else limited(None, self.limits, DaemonHeader())
        scheduler = self.engine.ctx.scheduler
        try:
            response, queued = await self._build_once(scheduler, options, runs_with, waits_with)
            while queued is not None and self.engine.request_id in queued.goes_on_for:
                response, queued = await self._build_once(scheduler, options, runs_with, waits_with)
        except DelegationLoopError as exc:
            return goal_failure(str(exc))

        resolved: dict[str, StorePath] = {}
        produced: set[StorePath] = set()

        for name, output in self.request.derivation.outputs.items():
            if output.path:
                path = StorePath(output.path)
                resolved[name] = path
                produced.add(path)

        # `realised_outputs` keys by the output name, whichever of the two
        # wire shapes the answer carried. Issue #14.
        for output_name, realisation in response.result.realised_outputs().items():
            if realisation.out_path:
                path = StorePath(str(realisation.out_path)).with_store_prefix()
                resolved[output_name] = path
                produced.add(path)

        # **A build that failed produced nothing, so it waits for nothing.**
        # `produced` holds the path that the derivation *declares*, which the
        # loop above fills before anything reads the status, so the set is
        # never empty and the wait always ran. A failure means that path
        # cannot appear, so the wait ended at its deadline every time.
        # Measured: 2.0498 s for each failed build of
        # `nix build -f fod-failing.nix -j1 -L`, holding 226 `IsValidPath`
        # queries and nothing else. Issue nixidae/nixidae#326.
        held = dict(queued.held_outputs) if queued is not None and result_succeeded(response.result) else {}
        if result_succeeded(response.result):
            await self._wait_for_local_paths(produced - held.keys())

        status = response.result.status
        if not produced and status == BuildResultStatus.BUILT:
            for path in self.request.derivation.output_paths().values():
                if path:
                    produced.add(path)

        return GoalResult(
            result=response.result,
            resolved_outputs=resolved,
            produced_paths=produced,
            # `BuildQueue.cancel_unwanted` is the only failure that carries no
            # message, and it says the request that wanted this build had
            # already stopped. The mark travels up so the request leaves the
            # place of that root empty rather than reporting a build it chose
            # not to run. Issue nixidae/nixidae#325.
            abandoned=not result_succeeded(response.result) and not response.result.error_msg,
            raised=str(response.result.error_msg) if status == BuildResultStatus.RAISED else None,
            absent=held,
            lost_inputs=frozenset() if queued is None else queued.lost_inputs,
        )

    async def _build_once(
        self,
        scheduler: Scheduler,
        options: SetOptionsRequest | None,
        runs_with: SetOptionsRequest | None,
        waits_with: SetOptionsRequest | None,
    ) -> tuple[BuildDerivationResponse, QueuedBuild | None]:
        """Queue the build, or join the one that is there, and wait for its end.

        After a build that another client's time limit ended (:attr:`QueuedBuild.goes_on_for`), a second call queues a new
        one: it runs with this client's options, or joins that of a client which waited too. Nix does the same: the second
        client waits for the output lock, and builds when the first one gave up (``derivation-building-goal.cc:421``). Each
        attempt ends the wait of the client whose options it had, so there are never more attempts than clients.
        nixidae/nixidae#2427.
        """
        build_id, answer = await scheduler.build_derivation(
            self.request,
            from_goal_path=True,
            goal_request_id=self.engine.request_id,
            options=options,
            delegated=any(c.delegated for c in self._subscribers),
            askers=list(self._subscribers),
            absent_inputs=self.absent_inputs,
            outputs_here=self._wants_here is not False,
            route=self.route,
            runs_with=runs_with,
        )
        queued = scheduler.queue.by_id.get(build_id)
        if queued is not None and queued.request is self.request:
            queued.limits = self.limits
        elif queued is not None and (mine := terms_of(self.request)) != (theirs := terms_of(queued.request)):
            log.info("build_terms_of_another", build_id=int(build_id), terms=theirs.words(), left=mine.words())
            text = (
                f"pynixd: this build started before, for another request, with {theirs.words()}. Your request has "
                f"{mine.words()}\n"
            )
            for client in list(self._subscribers):
                await client.send(LogNext(text=text))
        # The build is on the queue now, so the next root goal of the request
        # may enqueue behind it and the order of the queue decides. Issue nixidae/nixidae#246.
        self._reached_the_queue.set()
        async with self._lock:
            self._build_id = build_id
            if queued is not None and self._wants_here:
                # A goal that said so before `_build_id` named the build: `wanted` could not reach it then.
                queued.wants_here = True
            subscribers = list(self._subscribers)
            self._subscribers.clear()

        for client in subscribers:
            await self._subscribe_active(build_id, client)

        again = False
        try:
            response = await self._wait_within_my_limits(build_id, answer, waits_with)
            async with self._lock:
                active_subscribers = list(self._active_subscribers)
            for client in active_subscribers:
                await self.engine.log_sent(build_id, client)
            again = queued is not None and self.engine.request_id in queued.goes_on_for
        finally:
            async with self._lock:
                self._finished = not again
                active_subscribers = list(self._active_subscribers)
                self._active_subscribers.clear()
                if again:
                    self._build_id = None
                    self._subscribers.extend(active_subscribers)
            for client in active_subscribers:
                await self.engine.unsubscribe_build(build_id, client)
        if again:
            log.info("build_again_within_own_limits", build_id=int(build_id), error=str(response.result.error_msg))
            for client in dict.fromkeys(active_subscribers):
                await client.send(LogNext(text=BUILDS_AGAIN))
        return response, queued

    async def _wait_within_my_limits(
        self,
        build_id: BuildId,
        answer: Answer[BuildDerivationResponse],
        mine: SetOptionsRequest | None,
    ) -> BuildDerivationResponse:
        """The build's answer, or Nix's timeout once this client's own limit passes.

        NIX-DEVIATION (#27): two clients of Nix that want one derivation meet
        at its output lock (``derivation-building-goal.cc:421``), so the second
        waits while the first builds with its own options. ``Worker::waitForInput``
        at ``worker.cc:485`` applies ``max-silent-time`` and ``timeout`` to the
        building goal only. pynixd shares one build, so a client that set a
        limit could wait without end on a build its owner runs without one --
        the shape of the hang in #89. Each holder that is not the owner
        enforces its own limits on its wait instead, and lets go when one
        passes; the build ends only when its last holder lets go. To reverse
        it, measure a client that a later holder's limit failed wrongly.
        Issue nixidae/nixidae#231.
        """
        scheduler = self.engine.ctx.scheduler
        build = None if scheduler is None else scheduler.queue.by_id.get(build_id)
        if scheduler is None or build is None:
            return await answer.wait()
        response = await self._wait_for(scheduler, build, build_id, answer, mine)
        # The limits of the client that started the build ended it, unless this one left it before.
        return _with_the_rule(response, build.limits, of_another=build.limits is not self.limits)

    async def _wait_for(
        self,
        scheduler: Scheduler,
        build: QueuedBuild,
        build_id: BuildId,
        answer: Answer[BuildDerivationResponse],
        mine: SetOptionsRequest | None,
    ) -> BuildDerivationResponse:
        silent, timeout = limits_the_owner_leaves(mine, build.options)
        patience = None if self.route is None else self.route.timeout
        if not silent and not timeout and patience is None:
            return await answer.wait()
        while not answer.done():
            now = time.monotonic()
            passed, wait = limit_reached(build, silent, timeout, now)
            if patience is not None:
                left = build.patience(now).get(self.engine.request_id, patience)
                # The machine may have joined in this moment: then the build runs, and nothing is over.
                if (
                    left <= 0
                    and build.only_rented
                    and await scheduler.queue.release_build(build_id, self.engine.request_id, only_waiting=True)
                ):
                    return _no_machine(build, self.route, patience)
                # Also while it runs, or may run elsewhere: a machine that goes away, or a client that leaves, starts the
                # wait again, and says nothing here.
                wait = min(wait, max(left, _LOST_MACHINE_RECHECK_S))
            if passed is not None:
                if not await scheduler.queue.release_build(build_id, self.engine.request_id):
                    break
                log.info("build_holder_timed_out", build_id=int(build_id), after_s=passed)
                return _with_the_rule(_timed_out(passed), self.limits)
            with anyio.move_on_after(wait):
                await answer.wait()
        return answer.result()

    async def _wait_for_local_paths(self, paths: set[StorePath]) -> None:
        if not paths:
            return
        deadline = anyio.current_time() + 2.0
        while anyio.current_time() < deadline:
            valid_paths = [await self._is_valid_local_path(path) for path in paths]
            if all(valid_paths):
                return
            await anyio.sleep(0.05)

    async def _is_valid_local_path(self, path: StorePath) -> bool:
        with unmarked(), detached():
            return await self.engine.ctx.local_store.is_valid_path(StorePath(path=str(path)))
