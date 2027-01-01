"""Request-local goal registry and daemon request entrypoints."""

from __future__ import annotations

import contextlib
import dataclasses
import hashlib
import json
from functools import cached_property
from typing import TYPE_CHECKING, Any

import anyio
import structlog

from nix_daemon_protocol.derivation_env import off_loop, text_size
from nix_daemon_protocol.derived_path import DerivedPath, OutputsAll
from nix_daemon_protocol.ids import LOCAL_STORE_ID
from nix_daemon_protocol.protocol import Verbosity
from pynixd_store.build_stats import identity_of
from pynixd_store.builder.plugin import SHARED_TREE
from pynixd_store.builder.settings import no_chroot_refusal
from pynixd_store.drv_parser import drv_bytes, outline
from pynixd_store.hintfmt import magenta
from pynixd_store.instance_state import BuildHistory
from pynixd_store.store_path import StorePath
from pynixd_store.verify import RepairError

from .. import metrics, session
from ..build_queue import new_request_id
from ..build_result import result_succeeded
from ..exceptions import BackendError
from ..limits import SetLimit, limit_words
from ..machines import MachinesError
from ..reach import RouteSource
from ..routes import (
    NOTHING_OF_A_TREE,
    ClientFacts,
    Facts,
    RequestRule,
    RouteError,
    RouteResult,
    Rule,
    RuleFailure,
    RulesOfRequest,
    Ruling,
    SetPlugins,
    SetTree,
    facts_of,
    rules_of,
)
from ..rule_plugins import added_plugins, check_tree
from ..serde import (
    BuildDerivationRequest,
    BuildMode,
    BuildPathsRequest,
    BuildPathsResponse,
    BuildPathsWithResultsRequest,
    QueryMissingRequest,
    QueryMissingResponse,
    QueryValidPathsRequest,
)
from ..serde.auth import Role
from ..store.engine_store import EngineStore
from ..system_features import BUILTIN_SYSTEM, SystemFeature, terms_of
from ..terms import NO_TERMS, Terms
from ..tracing import NO_OP_TRACE
from ..trust import plugin_refusal, unsandboxed_refusal
from .build_derivation import BuildDerivationGoal
from .built import BuiltOutputs
from .ensure import EnsureDerivedPathGoal
from .keys import BuildDerivationKey, EnsureDerivedPathKey, ProbePathKey, SubstitutePathKey, keys_for
from .query_missing import QueryMissingPlanGoal
from .requests import BuildPathsWithResultsGoal
from .results import goal_failure, goal_success
from .substitute import ProbePathGoal, SubstituteAttempt, SubstitutePathGoal, substituter_fingerprint

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Iterable, Mapping, Sequence

    from nix_daemon_protocol.ids import BuildId
    from pynixd_store.builder.plugin import SavedTree
    from pynixd_store.content_address import ContentAddress
    from pynixd_store.drv_parser import Derivation
    from pynixd_store.signing import KeyOverrides

    from ..connection import ClientConn
    from ..context import PynixdContext
    from ..limits import Limit
    from ..reach import Reach
    from ..routes import Route
    from ..serde import BasicDerivation, BuildPathsWithResultsResponse, SetOptionsRequest
    from ..substitution_queue import SubstitutionQueue
    from .goal import Goal
    from .results import GoalResult

    Hold = Callable[[Collection[StorePath]], Awaitable[None]]
    """Roots paths for the client's session, at once: :meth:`DaemonProxy.add_temp_roots`."""

log = structlog.get_logger(__name__)


def realised_paths(response: BuildPathsWithResultsResponse) -> list[StorePath]:
    """Each output path a successful entry names, and each opaque path that succeeded."""
    paths: list[StorePath] = []
    for item in response.results:
        if not result_succeeded(item.result):
            continue
        if "!" not in str(item.path):
            paths.append(StorePath(str(item.path)))
        paths.extend(
            StorePath(str(realisation.out_path))
            for realisation in item.result.realised_outputs().values()
            if realisation.out_path
        )
    return paths


def _build_failure_message(failed: list[Any]) -> str:
    """What ``BuildPaths`` tells the client when a build did not succeed.

    ``Store::buildPaths`` of Nix collects the message of each failed goal, so
    this collects the :attr:`error_msg` of each failed result.
    """
    if len(failed) == 1 and str(failed[0].result.error_msg):
        return str(failed[0].result.error_msg)
    # `drvReq->to_string` or the substituted path: the derived path without
    # its last output list, `^` between the levels.
    names = sorted({str(item.path.drv) for item in failed})
    return "build of " + ", ".join(f"'{name}'" for name in names) + " failed"


def _derivation_fingerprint(derivation: BasicDerivation) -> str:
    """A hash of all *derivation* holds. Each variable goes in as its own hash: one can hold tens of megabytes."""
    payload = derivation.model_dump(mode="json", exclude={"env"})
    payload["env"] = {name: hashlib.sha256(drv_bytes(value)).hexdigest() for name, value in derivation.env.items()}
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


class GoalEngine:
    """Request-local active-goal registry and request entrypoint."""

    def __init__(self, ctx: PynixdContext, role: Role) -> None:
        self.ctx = ctx
        self.role = role
        """The role of the client whose request this is. Fixed here, not read from the clients a goal still
        serves: a client that hangs up leaves none, and its builds must not then count as trusted."""
        # What the build queue calls this request. `proxy.py` makes one engine
        # for one request, so the engine *is* the request, and the queue needs
        # a name for it to answer "does any live request still want this
        # build". A counter is enough: the queue compares the names of live
        # engines and nothing else. Issue nixidae/nixidae#325.
        self.request_id = new_request_id()
        self._lock = anyio.Lock()
        self._goals: dict[Any, Goal[Any]] = {}
        self._background: session.SharedGroup | None = None
        self.substitution_import_limiter = anyio.Semaphore(4)
        self._contents: dict[str, bool] = {}
        """``Worker::pathContentsGoodCache`` (``worker.cc:556``): a path's contents are checked once per request."""
        self._rules: dict[Rule, RequestRule] = {}
        self._ended = False
        self.hold: Hold | None = None
        """Roots what each goal makes, for the client of a build request."""

    def _engine_store(self) -> EngineStore:
        store = self.ctx.local_store
        if not isinstance(store, EngineStore):
            raise TypeError("a repair through the goals needs pynixd's own local store")
        return store

    @cached_property
    def built(self) -> BuiltOutputs:
        return BuiltOutputs(self.ctx.local_store, self._root)

    async def _root(self, paths: Collection[StorePath]) -> None:
        if self.hold is not None:
            await self.hold(paths)

    async def closure(self, paths: Iterable[str]) -> set[StorePath]:
        """``computeFSClosure`` of *paths* in the local store."""
        return {StorePath(str(p)) for p in await self._engine_store().engine.query_closure(sorted(paths))}

    async def contents_good(self, path: StorePath, say: Callable[[int, str], Awaitable[None]]) -> bool:
        """``Worker::pathContentsGood`` (``worker.cc:553``): once per path and request, with its two lines."""
        known = self._contents.get(str(path))
        if known is not None:
            return known
        await say(Verbosity.INFO, f"checking path '{path}'...")
        good = self._contents[str(path)] = await self._engine_store().contents_good(str(path))
        if not good:
            await say(Verbosity.ERROR, f"path '{path}' is corrupted or missing!")
        return good

    def mark_contents_good(self, path: StorePath) -> None:
        """``Worker::markContentsGood`` (``worker.cc:572``): this request substituted or built *path*."""
        self._contents[str(path)] = True

    @property
    def substitution_queue(self) -> SubstitutionQueue | None:
        """The scheduler's race over pynixd's substituter backends, or ``None`` without a scheduler."""
        scheduler = self.ctx.scheduler
        return scheduler.substitution_queue if scheduler is not None else None

    @property
    def goal_group(self) -> session.SharedGroup:
        """The task group the goals of this request run in, open inside :meth:`running`."""
        if self._background is None:
            raise RuntimeError("GoalEngine runs its goals only inside `running`")
        return self._background

    @contextlib.asynccontextmanager
    async def running(self) -> AsyncIterator[None]:
        """Run the goals of this request for the body of this block, and cancel what is left at its end."""
        if self._background is not None:
            raise RuntimeError("GoalEngine is running already")
        # A fresh one each time: a `Background` runs once.
        self._background = session.SharedGroup("GoalEngine")
        try:
            async with self._background.running():
                try:
                    yield
                finally:
                    # A build request has released its builds by now. A goal that still runs opens no new rule.
                    self._ended = True
                    for rule in self._rules.values():
                        rule.close()
        finally:
            self._background = None

    @contextlib.asynccontextmanager
    async def _building(self, client: ClientConn | None) -> AsyncIterator[None]:
        """:meth:`running`, for a request that builds: its end is the moment it wants nothing more.

        :meth:`let_go_of_every_build` says what the build queue does with that. Shielded: a hung-up client cancels the
        request, and ``anyio.Lock`` raises at once inside a cancelled scope, which leaves the reference held. Issue #91.

        **It lets go twice.** A goal that :meth:`reap` cancelled can still take a build after the first time: the
        queue's lock was handed to it already, or it had not run its first step. Once :meth:`running` has ended, no goal
        is left to take one. The first time is not enough alone, and the second would wait for a goal in a shielded wait.
        """
        op_trace = client.op_trace if client is not None else NO_OP_TRACE
        try:
            async with self.running():
                try:
                    yield
                finally:
                    with anyio.CancelScope(shield=True), op_trace.stage("let go"):
                        # Before the release: whatever state the goals are in, nobody waits for them now.
                        self.reap()
                        await self.let_go_of_every_build(client)
        finally:
            if (scheduler := self.ctx.scheduler) is not None and scheduler.queue.holds_builds(self.request_id):
                with anyio.CancelScope(shield=True):
                    await self.let_go_of_every_build(client)

    async def let_go_of_every_build(self, client: ClientConn | None) -> None:
        """Give back every build reference that this request took, and *client*'s subscriptions to those builds.

        **The request is the unit that wants a build, and not the goal.** A
        request stops at its first failure with ``keep-going`` off, and the
        goals it leaves behind keep running: :func:`_the_result_unless_it_stops` in
        ``goals/requests.py`` states why, and a build of pynixd serves every
        client that asked for the same derivation. So the moment the request
        answers is the moment this request wants nothing more, whatever state
        its goals are in.

        :meth:`BuildQueue.release_request` ends each build that no other request
        holds. A second call finds nothing held.
        """
        scheduler = self.ctx.scheduler
        if scheduler is None:
            return
        await scheduler.queue.release_request(self.request_id, client)

    async def expect(
        self,
        drv_path: str,
        derivation: BasicDerivation,
        build_mode: BuildMode,
        clients: Sequence[ClientConn],
        route: Reach | None = None,
        terms: Terms = NO_TERMS,
        *,
        tell: Callable[[str], Awaitable[None]],
    ) -> Callable[[], None] | None:
        """:meth:`Scheduler.expect`: hold a build that waits for its inputs in the scheduler's backlog, and how to release it."""
        scheduler = self.ctx.scheduler
        if scheduler is None or self.refusal(drv_path, derivation) is not None:
            return None
        return await scheduler.expect(drv_path, derivation, build_mode, clients, route, terms, tell=tell)

    def rules_for(self, clients: Sequence[ClientConn]) -> RulesOfRequest:
        """The rules to ask for the builds of *clients*. The host's count for a trusted client that waits, and not for
        pynixd's own work. Raises :exc:`RouteError` for options that contradict each other."""
        host = self.ctx.host_rules if clients and self.role >= Role.ADMIN else ()
        builders = any(client.options is not None and "builders" in client.options.overrides for client in clients)
        options = [client.pynixd_options for client in clients]
        rules = rules_of(host, options, builders=builders, enabled=self.ctx.settings.rules.enabled)
        if not clients:
            return rules
        # A request has one client; a goal with more is shared inside of it.
        first = clients[0]
        who = ClientFacts(transport=first.transport, user=first.user, sshKey=first.ssh_key)
        return dataclasses.replace(rules, asked_for=who)

    async def facts(
        self, rules: RulesOfRequest, builds: Mapping[StorePath, Derivation], mode: BuildMode | None = None
    ) -> list[Facts]:
        """What a rule sees of each of *builds*, in their order. *mode* is ``None`` for a plan.

        A ``builtin`` derivation, such as a download, has none: it runs in the daemon that has it, no pool names that system,
        and no rule is asked.
        """
        asked = [
            (path, parsed, outline(parsed)) for path, parsed in builds.items() if parsed.platform != BUILTIN_SYSTEM
        ]
        db = self.ctx.instance_state
        histories = (
            [BuildHistory()] * len(asked) if db is None else await db.histories([identity_of(o) for *_, o in asked])
        )
        return [
            Facts(drv=facts_of(path, parsed, derivation, history=history, mode=mode), client=rules.asked_for)
            for (path, parsed, derivation), history in zip(asked, histories, strict=True)
        ]

    async def route(self, rules: RulesOfRequest, drv_path: StorePath, parsed: Derivation, mode: BuildMode) -> Ruling:
        """:meth:`planned_route` for a build that starts now, counted and logged."""
        ruling = Ruling()
        if not rules.in_order:
            return ruling
        for facts in await self.facts(rules, {drv_path: parsed}, mode):
            ruling = await self.planned_route(rules, facts)
        reach = ruling.place
        if ruling.owners:
            log.info(
                "route_taken",
                drv_path=str(drv_path),
                place=None if reach is None else reach.words(),
                timeout=None if reach is None else reach.timeout,
                rule=None if reach is None else reach.rule,
                limits=limit_words(ruling.limits),
                plugins=None if ruling.plugins is None else f"'{ruling.plugins.rule}' adds {ruling.plugins.words()}",
                tree=None if ruling.tree is None else f"'{ruling.tree.rule}' uses {ruling.tree.tree.words()}",
            )
        for owner in {rule.owner for rule in rules.in_order}:
            if reach is not None and reach.source is owner:
                result = RouteResult.POOL if reach.pools else RouteResult.BUILDERS
            elif any(limit.owner is owner for limit in ruling.limits.values()):
                result = RouteResult.LIMITS
            else:
                result = RouteResult.SANDBOX if owner in ruling.owners else RouteResult.NONE
            metrics.ROUTES.labels(result=result, source=owner).inc()
        return ruling

    async def planned_route(self, rules: RulesOfRequest, facts: Facts) -> Ruling:
        """What *rules* say about the build that *facts* are about: where it runs, with which limits, plugins and saved tree.

        Each rule is asked, also one whose place does not count: it can refuse the build. Raises :exc:`RuleFailure` for a
        rule that fails or answers nonsense, for a plugin that cannot be added, for a tree that cannot be named, and for a place
        that cannot take the build.
        """
        scheduler = self.ctx.scheduler
        if scheduler is None:
            return Ruling()
        place: tuple[Rule, Route] | None = None
        limits: dict[Limit, SetLimit] = {}
        wanted: tuple[Rule, list[str]] | None = None
        tree: tuple[Rule, SavedTree] | None = None
        for rule in rules.in_order:
            route = await self._ask(rule, facts)
            if route.labels:
                facts = facts.model_copy(update={"labels": facts.labels | route.labels})
            if route.limits is not None:
                limits |= {
                    name: SetLimit(value, rule.source, rule.owner) for name, value in route.limits.given().items()
                }
            if route.sandbox is not None and route.sandbox.plugins is not None:
                wanted = (rule, route.sandbox.plugins)
            said = None if route.sandbox is None else route.sandbox.tree
            if said is not None and said != NOTHING_OF_A_TREE:
                tree = (rule, said.over(SHARED_TREE if tree is None else tree[1]))
            if route.names_a_place and (rules.host_places or rule.owner is not RouteSource.HOST):
                place = (rule, route)
        plugins = None if wanted is None else self._added_plugins(*wanted, facts)
        features = {*facts.drv.features, *(() if plugins is None else plugins.names)}
        ruling = Ruling(
            limits=limits, plugins=plugins, tree=None if tree is None else self._named_tree(*tree, features)
        )
        if place is None:
            return ruling
        rule, route = place
        try:
            # Only the place that counts: one that a later rule replaced can be wrong without harm.
            reach = await scheduler.routed(route, facts.drv.system, ruling.terms.features.union(facts.drv.features))
        except MachinesError as error:
            raise RuleFailure(rule, str(error)) from error
        return dataclasses.replace(ruling, place=dataclasses.replace(reach, source=rule.owner, rule=rule.source))

    def _added_plugins(self, rule: Rule, names: list[str], facts: Facts) -> SetPlugins | None:
        scheduler, store = self.ctx.scheduler, self.ctx.local_store
        unsigned = not self.ctx.settings.rules.sign_plugin_outputs
        try:
            added = added_plugins(
                names,
                facts.drv,
                offered=None if scheduler is None else scheduler.plugins_for_rules(),
                unsigned=unsigned,
                signs_each_path=isinstance(store, EngineStore) and store.bucket is not None,
            )
        except RouteError as error:
            raise RuleFailure(rule, str(error)) from error
        return SetPlugins(added, rule.source, rule.owner, unsigned) if added else None

    def _named_tree(self, rule: Rule, tree: SavedTree, features: set[str]) -> SetTree:
        scheduler = self.ctx.scheduler
        try:
            check_tree(tree, features, offered=None if scheduler is None else scheduler.names_trees())
        except RouteError as error:
            raise RuleFailure(rule, str(error)) from error
        return SetTree(tree, rule.source, rule.owner)

    async def _ask(self, rule: Rule, facts: Facts) -> Route:
        try:
            return await self._open_rule(rule).route(facts)
        except RouteError as error:
            raise RuleFailure(rule, str(error)) from error

    def _open_rule(self, rule: Rule) -> RequestRule:
        """*rule*, opened for this request at the first call. :meth:`running` closes it."""
        opened = self._rules.get(rule)
        if opened is None:
            if self._ended:
                raise RouteError("the request has ended")
            if self.ctx.rule_plugin is None:
                raise RouteError("this pynixd reads no rules: it has no plugin for them ('rules.plugin')")
            opened = self._rules[rule] = RequestRule(self.ctx.rule_plugin, rule)
            self.goal_group.spawn(opened.run, session=session.NO_SESSION)
        return opened

    def refusal(self, drv_path: str, derivation: BasicDerivation) -> str | None:
        """Why this request may not build *derivation* on any machine, or ``None``."""
        return (
            self.role_refusal(drv_path, derivation)
            or self.sandbox_refusal(drv_path, derivation)
            or self.unsandboxed_refusal(drv_path, derivation)
        )

    @property
    def _unsandboxed_features(self) -> frozenset[str]:
        """``unsandboxed`` when a pool has ``allow_no_chroot``; without one no machine here asks for what follows."""
        allowed = any(pool.allow_no_chroot for pool in self.ctx.settings.provisioning.pools)
        return frozenset({SystemFeature.UNSANDBOXED}) if allowed else frozenset()

    def unsandboxed_refusal(self, drv_path: str, derivation: BasicDerivation) -> str | None:
        """Why the pools with ``allow_no_chroot`` refuse *derivation*, or ``None``, also when it does not ask for one."""
        if not self._unsandboxed_features & derivation.required_system_features:
            return None
        return unsandboxed_refusal(drv_path, derivation)

    def sandbox_refusal(self, drv_path: str, derivation: BasicDerivation) -> str | None:
        """Why the local store's ``enforce_sandbox`` refuses *derivation*, or ``None``.

        The request answers for every builder, so the client hears it once, and no machine starts for the build. A
        refusal by one builder counts as that machine's fault, and the build goes to the next one.
        """
        return no_chroot_refusal(drv_path, derivation.env) if self.ctx.local_store.enforce_sandbox else None

    def role_refusal(self, drv_path: str, derivation: BasicDerivation) -> str | None:
        """Why the client's role refuses *derivation*, or ``None``: it requires a plugin's feature or a machine outside
        the sandbox, and the client is untrusted."""
        sandbox = self.ctx.local_store.sandbox_builder
        features = sandbox.plugins.features if sandbox is not None else frozenset[str]()
        return plugin_refusal(
            drv_path, derivation.required_system_features, features | self._unsandboxed_features, self.role
        )

    async def builds_elsewhere(
        self,
        platform: str,
        features: set[str],
        options: SetOptionsRequest | None,
        clients: Sequence[ClientConn],
        *,
        route: Reach | None = None,
    ) -> bool:
        """Whether a scheduler that stages deferred inputs must build this elsewhere (:meth:`Scheduler.can_build_here`).
        *route* is where a rule sends the build, in place of what the *clients* say."""
        scheduler = self.ctx.scheduler
        if scheduler is None or not scheduler.defers_inputs:
            return False
        if (route or await scheduler.reach(options, clients)).not_here:
            return True
        return not await scheduler.can_build_here(platform, features, options)

    async def subscribe_build(self, build_id: BuildId, client: ClientConn) -> bool:
        """Subscribe *client* to real-time log output for the given *build_id*."""
        scheduler = self.ctx.scheduler
        if scheduler is None:
            return False
        return await scheduler.queue.subscribe(build_id, client)

    async def log_sent(self, build_id: BuildId, client: ClientConn) -> None:
        """Wait until *client* has the log of *build_id* so far: its answer comes after it."""
        scheduler = self.ctx.scheduler
        if scheduler is not None:
            await scheduler.queue.log_sent(build_id, client)

    async def unsubscribe_build(self, build_id: BuildId, client: ClientConn) -> None:
        """Unsubscribe *client* from real-time log output for the given *build_id*."""
        scheduler = self.ctx.scheduler
        if scheduler is None:
            return
        await scheduler.queue.unsubscribe(build_id, client)

    def reap(self) -> int:
        """Cancel every unfinished goal of this request.

        One engine serves one request, so when the request ends nobody
        watches its goals: answered, failed, or disconnected. A goal whose
        task already finished answers False and keeps its result. Sync, so
        it runs in a ``finally`` under cancellation too. Queue builds live and
        die by their own references (:meth:`let_go_of_every_build` gives this
        request's back next); this only stops the waiting. Issue #79.
        """
        reaped = sum(1 for goal in self._goals.values() if goal.cancel())
        if reaped:
            log.info("goals_reaped", request_id=int(self.request_id), count=reaped)
        else:
            log.debug("goals_reaped", request_id=int(self.request_id), count=0)
        return reaped

    async def hold_what_it_made(self, result: GoalResult) -> None:
        """Root the paths a goal made valid for the client, as the goal ends.

        Nix's worker roots each path as its goal makes it (``derivation-goal.cc:67``, ``substitution-goal.cc``).
        A path rooted only with the answer is dead until then: a collection under pressure takes a ``.drv`` the
        request fetched or built again, and the client's resolution through it fails (nixidae/nixidae#1636).
        """
        if self.hold is None or not result_succeeded(result.result):
            return
        made = result.produced_paths | set(result.resolved_outputs.values())
        if made:
            await self.hold(made)

    async def build_paths(
        self, request: BuildPathsRequest, client: ClientConn | None = None, hold: Hold | None = None
    ) -> BuildPathsResponse:
        """Execute a BuildPaths request, returning a simple success/failure response."""
        if request.build_mode != BuildMode.NORMAL and await self._the_store_answers(request, client):
            straight: BuildPathsResponse = await self._straight_to_the_store(request)
            return straight
        response = await self.build_paths_with_results(
            BuildPathsWithResultsRequest(
                derived_paths=request.derived_paths,
                build_mode=request.build_mode,
            ),
            client=client,
            hold=hold,
        )
        # **The value is always 1, and a failure is an error and not a value.**
        # `daemon.cc:558` of Nix writes `conn.to << 1` after `buildPaths`, and
        # `buildPaths` throws when a build fails. A client of Nix reads the
        # number and drops it, so a value of 0 for success reached no client
        # and no test, and a value of 1 for failure read as success. Issue
        # nixidae/nixidae#216 holds the measurement that found this.
        failed = [item for item in response.results if not result_succeeded(item.result)]
        if failed:
            raise BackendError(_build_failure_message(failed))
        return BuildPathsResponse(value=1)

    async def build_paths_with_results(
        self,
        request: BuildPathsWithResultsRequest,
        client: ClientConn | None = None,
        hold: Hold | None = None,
    ) -> BuildPathsWithResultsResponse:
        """Execute a BuildPathsWithResults request, returning per-path results.

        *hold* roots each path the request realised for the client's session
        before the answer goes out. Nix's worker holds them as temp roots of
        that client (``derivation-goal.cc:67``, ``substitution-goal.cc``); pynixd
        brought them in over a pooled connection, whose roots end when
        ``CollectGarbage`` retires it. nixidae/nixidae#1007.
        """
        if request.build_mode != BuildMode.NORMAL and await self._the_store_answers(request, client):
            straight: BuildPathsWithResultsResponse = await self._straight_to_the_store(request)
            return straight
        op_trace = client.op_trace if client is not None else NO_OP_TRACE
        op_trace.annotate("pynixd.derived_paths", len(request.derived_paths))
        async with self._building(client):
            if (auto_gc := self.ctx.local_store.auto_gc) is not None:
                self.goal_group.spawn(auto_gc.while_building, session=session.current())
            self.hold = hold
            with op_trace.stage("goals"):
                response = await BuildPathsWithResultsGoal(self, request, client).result()
            if hold is not None:
                with op_trace.stage("hold"):
                    outputs = realised_paths(response)
                    await hold(outputs)
                    # The session's roots end with it, and who reads the outputs next may come after that.
                    await self.ctx.local_store.hold({str(path) for path in outputs}, None)
            return response

    async def _the_store_answers(
        self, request: BuildPathsRequest | BuildPathsWithResultsRequest, client: ClientConn | None
    ) -> bool:
        """Whether the local store's daemon answers *request* whole, and the goal system stands aside.

        A check or a repair goes through the goals when the store holds the
        derivation of each derived path; a nested path checks or repairs only
        the derivation it ends in. ``derivation-goal.cc:143`` needs its outputs valid, a
        floating output's path is its realisation's, and an impure one builds
        again with no check of validity (``derivation-goal.cc:71``). A
        repair also needs pynixd's own local store, which checks contents and
        builds, and pynixd's substituters: the daemon's
        ``EnsurePath`` cannot repair. A daemon that builds under repair checks
        each output's contents again, and its client would read the lines
        twice. An opaque path is a substitution, with repair under repair
        and without it under check (``worker.cc:138``). A mode no version of
        Nix defines, and anything else, go to the daemon: pynixd invents no
        behaviour for them.
        """
        if request.build_mode not in (BuildMode.CHECK, BuildMode.REPAIR):
            return True
        if request.build_mode == BuildMode.REPAIR and not await self.repairs_here(client):
            return True
        for path in request.derived_paths:
            if path.is_opaque:
                continue
            parsed = await self.ctx.local_store.read_derivation(path.drv_path)
            if parsed is None:
                return True
        return False

    async def repairs_here(self, client: ClientConn | None) -> bool:
        """Whether pynixd's goals repair for *client*: its own store builds, and its own substituters answer."""
        return isinstance(self.ctx.local_store, EngineStore)

    async def repair_path(self, path: StorePath, client: ClientConn | None) -> None:
        """``Store::repairPath`` (``build/entry-points.cc:118``): substitute *path* with repair, else build its deriver.

        The deriver builds every output in repair mode. Raises :exc:`RepairError` with Nix's text when *path* has no
        valid deriver. Nix makes a fresh ``Worker`` for each path, so each call takes a fresh engine.
        """
        async with self._building(client):
            ids = await self.substituter_ids_for(client)
            substitute = await self.get_substitute_path_goal(path, ids, repair=True, keys=keys_for(client))
            # The client reads "copying path" from the goal's messages (`verify-inner.sh:68`).
            await substitute.subscribe(client)
            try:
                attempt = await substitute.result()
            finally:
                with anyio.CancelScope(shield=True):
                    await substitute.unsubscribe(client)
            if attempt.found and result_succeeded(attempt.result.result):
                return
            engine = self._engine_store().engine
            info = await engine.query_path_info(str(path))
            deriver = str(info.info.deriver) if info is not None else ""
            if not deriver or not await engine.is_valid_path_uncached(deriver):
                raise RepairError(f"cannot repair path '{magenta(str(path))}'")
            every = DerivedPath.built(StorePath(deriver), OutputsAll())
            goal = await self.get_ensure_derived_path_goal(every, BuildMode.REPAIR, ids)
            await goal.subscribe(client)
            await goal.result()

    async def _straight_to_the_store(self, request: Any) -> Any:
        """The local store's daemon does the work for the session's client, and pynixd carries the bytes.

        A repair :meth:`_the_store_answers` names, and a check of what pynixd's
        goals do not build, go to the daemon whole.
        """
        return await self.ctx.local_store.call(request)

    async def query_missing(
        self,
        request: QueryMissingRequest,
        client: ClientConn | None = None,
    ) -> QueryMissingResponse:
        """Execute a read-only QueryMissing request, classifying paths as build/substitute/unknown."""
        async with self.running():
            try:
                return await QueryMissingPlanGoal(self, request, client).result()
            finally:
                self.reap()

    async def get_ensure_derived_path_goal(
        self,
        path: DerivedPath,
        build_mode: BuildMode,
        substituter_ids: tuple[str, ...],
        *,
        keys: KeyOverrides = (),
        deferrable: bool = False,
    ) -> EnsureDerivedPathGoal:
        """Return a deduplicated EnsureDerivedPathGoal for the given derived path, under the client's *keys*.

        *deferrable*: the goal may answer an output a substituter serves without importing it
        (:attr:`EnsureDerivedPathGoal.deferrable`).
        """
        key = EnsureDerivedPathKey(str(path), substituter_fingerprint(substituter_ids), build_mode, keys, deferrable)
        async with self._lock:
            goal = self._goals.get(key)
            if goal is None:
                goal = EnsureDerivedPathGoal(self, path, build_mode, substituter_ids, keys=keys, deferrable=deferrable)
                self._goals[key] = goal
            if not isinstance(goal, EnsureDerivedPathGoal):
                raise TypeError(f"goal key collision for {key}")
            return goal

    async def get_build_derivation_goal(self, request: BuildDerivationRequest) -> BuildDerivationGoal:
        """Return a deduplicated BuildDerivationGoal for the given build request."""
        derivation = request.derivation
        fingerprint = await off_loop(text_size(derivation.env), lambda: _derivation_fingerprint(derivation))
        key = BuildDerivationKey(str(request.drv_path), fingerprint, request.build_mode, terms_of(request))
        async with self._lock:
            goal = self._goals.get(key)
            if goal is None:
                goal = BuildDerivationGoal(self, request)
                self._goals[key] = goal
            if not isinstance(goal, BuildDerivationGoal):
                raise TypeError(f"goal key collision for {key}")
            return goal

    async def forget(self, goal: BuildDerivationGoal) -> None:
        """The next :meth:`get_build_derivation_goal` for the request of *goal* starts a new one: what this one made is lost."""
        async with self._lock:
            for key in [key for key, known in self._goals.items() if known is goal]:
                del self._goals[key]

    async def get_substitute_path_goal(
        self,
        path: StorePath,
        substituter_ids: tuple[str, ...],
        *,
        repair: bool = False,
        ca: ContentAddress | None = None,
        keys: KeyOverrides = (),
    ) -> SubstitutePathGoal:
        """Return a deduplicated SubstitutePathGoal for the given store path, under the client's *keys*.

        The first caller's *ca* holds, as in ``Worker::makePathSubstitutionGoal`` (``worker.cc:110``).
        """
        key = SubstitutePathKey(str(path), substituter_fingerprint(substituter_ids), repair, keys)
        async with self._lock:
            goal = self._goals.get(key)
            if goal is None:
                goal = SubstitutePathGoal(self, path, substituter_ids, repair=repair, ca=ca, keys=keys)
                self._goals[key] = goal
            if not isinstance(goal, SubstitutePathGoal):
                raise TypeError(f"goal key collision for {key}")
            return goal

    async def get_probe_path_goal(
        self, path: StorePath, substituter_ids: tuple[str, ...], *, keys: KeyOverrides = ()
    ) -> ProbePathGoal:
        """Return a deduplicated ProbePathGoal for *path*, under the client's *keys*."""
        key = ProbePathKey(str(path), substituter_fingerprint(substituter_ids), keys)
        async with self._lock:
            goal = self._goals.get(key)
            if goal is None:
                goal = ProbePathGoal(self, path, substituter_ids, keys=keys)
                self._goals[key] = goal
            if not isinstance(goal, ProbePathGoal):
                raise TypeError(f"goal key collision for {key}")
            return goal

    async def substitute_paths(
        self,
        paths: Iterable[StorePath],
        hold: Hold | None = None,
        *,
        substitutes: bool = True,
        ids: tuple[str, ...] | None = None,
        client: ClientConn | None = None,
        keys: KeyOverrides | None = None,
    ) -> dict[StorePath, SubstituteAttempt]:
        """Substitute each path with its closure, all at once: one goal for each, as ``Store::buildPaths`` makes.

        *keys* are the key settings the substitutes must meet; ``None`` takes *client*'s.

        Each goal writes its copy and its failure to *client*.

        *hold* roots each path a goal visits for the client's session, before
        the goal asks whether it is valid, as the substitution goal of Nix does
        (``substitution-goal.cc:33``): references included. nixidae/nixidae#1007.
        Without *substitutes* a valid path still succeeds: the goal asks the
        store before any substituter (``substitution-goal.cc:36``), and
        ``use-substitutes`` off leaves it none (``worker.cc:32``).
        """
        if not substitutes:
            return await self._valid_or_missed(paths, hold)
        if hold is not None:
            self.hold = hold
        if ids is None:
            ids = self.substituter_ids()
        # One query, and no goal for a path the store holds: a builder is asked for hundreds of valid paths per build.
        paths = list(paths)
        attempts = await self._valid(paths, hold)
        missing = [path for path in paths if path not in attempts]
        if not missing:
            return attempts
        async with self.running():
            try:
                keys = keys if keys is not None else keys_for(client)
                goals = {path: await self.get_substitute_path_goal(path, ids, keys=keys) for path in missing}

                async def run_one(path: StorePath, goal: SubstitutePathGoal) -> None:
                    await goal.subscribe(client)
                    try:
                        attempts[path] = await goal.result()
                    finally:
                        with anyio.CancelScope(shield=True):
                            await goal.unsubscribe(client)

                async with anyio.create_task_group() as tg:
                    for path, goal in goals.items():
                        tg.start_soon(run_one, path, goal)
                if hold is not None:
                    await hold([produced for path in missing for produced in attempts[path].result.produced_paths])
                return attempts
            finally:
                self.reap()

    async def _valid_or_missed(
        self, paths: Iterable[StorePath], hold: Hold | None
    ) -> dict[StorePath, SubstituteAttempt]:
        paths = list(paths)
        attempts = await self._valid(paths, hold)
        for path in paths:
            if path not in attempts:
                attempts[path] = SubstituteAttempt(
                    found=False, result=goal_failure(f"pynixd: substitution is off for {path}")
                )
        return attempts

    async def _valid(self, paths: list[StorePath], hold: Hold | None) -> dict[StorePath, SubstituteAttempt]:
        """The success of each of *paths* the store holds (``substitution-goal.cc:36``)."""
        if not paths:
            return {}
        # Rooted before the check, as one write: a root on a path that turns out invalid holds nothing.
        if hold is not None:
            await hold(paths)
        request = QueryValidPathsRequest(paths=set(paths), substitute=0)
        with session.detached():
            response = await self.ctx.local_store.execute(request, mark=False)
        held = {str(path) for path in response.paths}
        attempts: dict[StorePath, SubstituteAttempt] = {}
        for path in paths:
            if str(path) in held:
                result = goal_success()
                result.produced_paths.add(path)
                attempts[path] = SubstituteAttempt(found=True, result=result)
        return attempts

    async def substituter_ids_for(self, client: ClientConn | None) -> tuple[str, ...]:
        """The ids of the backends that stand for *client*'s substituters."""
        queue = self.substitution_queue
        if queue is None:
            return self.substituter_ids()
        return tuple(str(store.store_id) for store in await queue.substituters_for(client))

    def substituter_ids(self) -> tuple[str, ...]:
        """Return the store IDs of all configured substituter stores (skipping local)."""
        return tuple(
            str(store_id)
            for store_id, store in self.ctx.stores.items()
            if store_id != LOCAL_STORE_ID and store.no_schedule
        )
