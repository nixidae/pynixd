"""Substitution goals backed by configured stores."""

from __future__ import annotations

import contextlib
import hashlib
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, ClassVar

import anyio
import structlog

from nix_daemon_protocol.logs import LogNext, LogStartActivity, LogStopActivity
from nix_daemon_protocol.protocol import ActivityType, Verbosity
from pynixd_store.hintfmt import magenta
from pynixd_store.store_path import StorePath

from ..activity import fields, next_activity_id
from ..deferred import DeferredPath
from ..serde import BuildResultStatus
from ..session import detached
from ..store.base import unmarked
from ..store.engine_store import write_router
from ..trust import warning_text
from ..write_router import Signatures
from .goal import ExecutionGoal
from .results import GoalResult, goal_failure, goal_success

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Mapping

    from nix_daemon_protocol.logs import LogMessage
    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd_store.content_address import ContentAddress
    from pynixd_store.signing import KeyOverrides

    from ..connection import ClientConn
    from ..store.base import Store
    from ..substitution_queue import SubstitutionCandidate, SubstitutionQueue
    from .engine import GoalEngine

log = structlog.get_logger(__name__)

_ANSI_RED = "\x1b[31;1m"
_ANSI_NORMAL = "\x1b[0m"

UNSIGNED_REFUSAL = "lacks a signature by a trusted key"
"""The words of ``LocalStore::addToStore`` when no trusted key signed a path (``local-store.cc:1049``)."""


@dataclass(frozen=True)
class SubstituteAttempt:
    """Outcome of a single path substitution attempt."""

    found: bool
    result: GoalResult


@dataclass(frozen=True)
class Availability:
    """Whether a path could be substituted, as :class:`SubstitutePathGoal` decides ``found``, without the import."""

    found: bool
    absent: Mapping[StorePath, DeferredPath] = field(default_factory=dict)
    """Each path of the closure that the local store lacks, with its substituter's info and the trust that found it."""


class _PathGoal[T](ExecutionGoal[T]):
    """What a goal that asks the substituters for one path shares: the hold, the check and the signed candidate."""

    may_reach_a_root_goal: ClassVar[bool] = False
    """A path goal reaches path goals alone, and no root goal.

    :attr:`Goal.may_reach_a_root_goal` gives the rule. Issue nixidae/nixidae#246.
    """

    def __init__(
        self,
        engine: GoalEngine,
        path: StorePath,
        substituter_ids: tuple[str, ...],
        *,
        ca: ContentAddress | None = None,
        keys: KeyOverrides = (),
    ) -> None:
        """*ca* is the path's content address, which lets a substituter of another store directory hold it
        (``substitution-goal.cc:66``). *keys* are the client's key settings, which the signatures must meet.
        """
        super().__init__(engine)
        self.path = path
        self.substituter_ids = substituter_ids
        self.ca = ca
        self.keys = keys
        self._watchers: list[ClientConn] = []
        self._watch_lock = anyio.Lock()

    async def _hold(self) -> None:
        """The session's root, before the check, as `PathSubstitutionGoal::init` takes it (`substitution-goal.cc:33`).

        Without it a reference that is valid, or that its goal imported under a root of the import alone, has no
        root until the request answers, and a collector of a shared store deletes it while the referrer downloads.
        """
        if self.engine.hold is not None:
            await self.engine.hold([self.path])

    async def _signed_candidate(self, queue: SubstitutionQueue) -> tuple[SubstitutionCandidate | None, bool]:
        """The first substitute the client's keys accept, and whether pynixd checked its signatures."""
        stores = queue.stores_with_ids(self.substituter_ids)
        return await self._first_signed(queue, await queue.get_substituters(self.path, stores, ca=self.ca))

    async def _say(self, message: LogMessage) -> None:
        async with self._watch_lock:
            watchers = list(self._watchers)
        for client in watchers:
            await client.send(message)

    async def _first_signed(
        self, queue: SubstitutionQueue, candidates: list[SubstitutionCandidate]
    ) -> tuple[SubstitutionCandidate | None, bool]:
        """The first of *candidates* the client's keys accept, and whether pynixd checked it (``substitution-goal.cc:116``).

        Nix checks before the download and warns for each substitute it skips, then tries the next substituter.
        """
        router = write_router(self.engine.ctx.local_store)
        for candidate in candidates:
            if candidate.substituter.trusted or candidate.substituter.vouches_for(candidate.path_info):
                return candidate, True
            verdict = await router.signatures(candidate.path_info, dict(self.keys))
            if verdict is not Signatures.UNTRUSTED:
                return candidate, verdict is Signatures.TRUSTED
            queue.forget_refused(self.path, candidate.substituter.store_id)
            text = (
                f"ignoring substitute for '{magenta(self.path)}' from '{magenta(candidate.substituter.store.human_readable_uri())}',"
                " as it's not signed by any of the keys in 'trusted-public-keys'"
            )
            await self._say(LogNext(text=warning_text(text)))
        return None, False

    async def _is_valid_local_path(self, path: StorePath) -> bool:
        with unmarked(), detached():
            return await self.engine.ctx.local_store.is_valid_path(StorePath(path=str(path)))


class ProbePathGoal(_PathGoal[Availability]):
    """Answer whether :class:`SubstitutePathGoal` would find a path, and import nothing.

    The same signed candidate and the same references decide it, so a deferred input
    (``docs/design/deferred-inputs.md``) is one the later import can have. A path the local store holds is held for
    the session, as the substitute goal holds it, so it is still there when the build's inputs are staged.
    """

    async def _run(self) -> Availability:
        await self._hold()
        if await self._is_valid_local_path(self.path):
            return Availability(found=True)
        scheduler = self.engine.ctx.scheduler
        if scheduler is None:
            return Availability(found=False)
        candidate, _checked = await self._signed_candidate(scheduler.substitution_queue)
        if candidate is None:
            return Availability(found=False)
        references = [
            await self.engine.get_probe_path_goal(reference, self.substituter_ids, keys=self.keys)
            for reference in sorted(_references(candidate.path_info), key=str)
            if reference != self.path
        ]
        absent = {self.path: DeferredPath(candidate.path_info, self.substituter_ids, self.keys)}
        for reference in await self.run_children(references):
            if not reference.found:
                return Availability(found=False)
            absent.update(reference.absent)
        return Availability(found=True, absent=absent)


class SubstitutePathGoal(_PathGoal[SubstituteAttempt]):
    """Substitute one store path and its reference closure.

    The goal writes its own messages to each client that waits on it, as ``PathSubstitutionGoal`` does: the
    copy, and why it failed. One goal serves every request for its path, so a reference that two
    requests share writes its failure once to each client.
    """

    def __init__(
        self,
        engine: GoalEngine,
        path: StorePath,
        substituter_ids: tuple[str, ...],
        *,
        repair: bool = False,
        ca: ContentAddress | None = None,
        keys: KeyOverrides = (),
    ) -> None:
        """Initialize the goal with the path to substitute and eligible substituter IDs.

        With *repair*, a valid path is substituted again (``substitution-goal.cc:36``); its references are not.
        *ca* and *keys* as for :class:`_PathGoal`.
        """
        super().__init__(engine, path, substituter_ids, ca=ca, keys=keys)
        self.repair = repair
        self._references: list[SubstitutePathGoal] = []

    async def subscribe(self, client: ClientConn | None) -> None:
        """Send *client* the messages of this goal and of the goals for its references."""
        if client is None:
            return
        async with self._watch_lock:
            if client in self._watchers:
                return
            self._watchers.append(client)
            references = list(self._references)
        for reference in references:
            await reference.subscribe(client)

    async def unsubscribe(self, client: ClientConn | None) -> None:
        """Send *client* nothing more: its request has its answer."""
        if client is None:
            return
        async with self._watch_lock:
            if client not in self._watchers:
                return
            self._watchers.remove(client)
            references = list(self._references)
        for reference in references:
            await reference.unsubscribe(client)

    async def _run(self) -> SubstituteAttempt:
        log.debug("substitute_path_start", path=str(self.path), substituters=self.substituter_ids)
        await self._hold()
        if not self.repair and await self._is_valid_local_path(self.path):
            log.debug("substitute_path_already_valid", path=str(self.path))
            result = goal_success()
            result.produced_paths.add(self.path)
            return SubstituteAttempt(found=True, result=result)

        scheduler = self.engine.ctx.scheduler
        if scheduler is None:
            return SubstituteAttempt(
                found=False,
                result=goal_failure(
                    "pynixd: substitution requires a configured scheduler",
                    BuildResultStatus.UNKNOWN,
                ),
            )

        queue = scheduler.substitution_queue
        candidate, checked = await self._signed_candidate(queue)
        if candidate is None:
            log.info("substitute_path_miss", path=str(self.path))
            return SubstituteAttempt(
                found=False,
                result=goal_failure(
                    f"pynixd: no substituter has path: {self.path}",
                    BuildResultStatus.UNKNOWN,
                ),
            )

        reference_goals: list[SubstitutePathGoal] = []
        for reference in sorted(_references(candidate.path_info), key=str):
            if reference == self.path:
                continue
            reference_goals.append(
                await self.engine.get_substitute_path_goal(reference, self.substituter_ids, keys=self.keys)
            )
        async with self._watch_lock:
            self._references = reference_goals
            watchers = list(self._watchers)
        for reference_goal in reference_goals:
            for client in watchers:
                await reference_goal.subscribe(client)
        log.info(
            "substitute_path_hit",
            path=str(self.path),
            store_id=candidate.substituter.store_id,
            references=len(reference_goals),
        )

        reference_results = await self.run_children(reference_goals)
        for reference_result in reference_results:
            if not reference_result.found:
                # No substituter has the reference, so none can provide this
                # path: Nix's `ecNoSubstituters`, after which the derivation
                # builds (`derivation-goal.cc:124`).
                return SubstituteAttempt(
                    found=False,
                    result=goal_failure(
                        f"pynixd: cannot substitute {self.path}; missing reference",
                        BuildResultStatus.UNKNOWN,
                    ),
                )
            if not _result_succeeded(reference_result.result):
                return SubstituteAttempt(found=True, result=reference_result.result)

        log.info("substitute_path_import_start", path=str(self.path), store_id=candidate.substituter.store_id)
        async with self._copying(candidate.substituter.store):
            import_result = await queue.substitute(
                self.path, (candidate.substituter,), repair=self.repair, ca=self.ca, checked=checked
            )
        if import_result.gone:
            # A substitute that vanished is no substitute, and no failure (`substitution-goal.cc:269`).
            await self._say(LogNext(text=warning_text(import_result.error)))
        elif not import_result.substituted and UNSIGNED_REFUSAL not in import_result.error:
            await self._say(LogNext(text=f"{_ANSI_RED}error:{_ANSI_NORMAL} {import_result.error}\n"))
        if not import_result.substituted:
            # A substitute the daemon refused for its signature is one Nix
            # never takes (`substitution-goal.cc:116`): no substituter, not a
            # failed copy.
            unsigned = UNSIGNED_REFUSAL in (import_result.error or "")
            return SubstituteAttempt(
                found=not (unsigned or import_result.gone),
                result=goal_failure(
                    f"pynixd: failed to substitute {self.path}: {import_result.error}",
                    BuildResultStatus.TRANSIENT_FAILURE,
                ),
            )

        result = goal_success()
        log.info("substitute_path_import_done", path=str(self.path), store_id=candidate.substituter.store_id)
        self.engine.mark_contents_good(self.path)
        result.produced_paths.add(self.path)
        result.resolved_outputs["out"] = self.path
        return SubstituteAttempt(found=True, result=result)

    @contextlib.asynccontextmanager
    async def _copying(self, source: Store) -> AsyncIterator[None]:
        """``actSubstitute`` (``substitution-goal.cc:230``) and the ``actCopyPath`` of ``copyStorePath`` (``store-api.cc:914``) under it."""
        path, uri = str(self.path), source.human_readable_uri()
        substitute, copy = next_activity_id(), next_activity_id()
        await self._say(
            LogStartActivity(
                act_id=substitute,
                level=Verbosity.ERROR,
                type=ActivityType.SUBSTITUTE,
                text="",
                fields=fields((path, uri)),
            )
        )
        destination = self.engine.ctx.local_store.human_readable_uri()
        await self._say(
            LogStartActivity(
                act_id=copy,
                level=Verbosity.INFO,
                type=ActivityType.COPY_PATH,
                text=f"copying path '{path}' from '{uri}'",
                fields=fields((path, uri, destination)),
                parent=substitute,
            )
        )
        try:
            yield
        finally:
            with anyio.CancelScope(shield=True):
                await self._say(LogStopActivity(act_id=copy))
                await self._say(LogStopActivity(act_id=substitute))


def substituter_fingerprint(substituter_ids: tuple[str, ...]) -> str:
    """Return a deterministic hash fingerprint for a set of substituter IDs."""
    payload = "\0".join(substituter_ids).encode()
    return hashlib.sha256(payload).hexdigest()


def _references(info: ValidPathInfo) -> set[StorePath]:
    return {StorePath(str(path)) for path in info.info.references}


def _result_succeeded(result: GoalResult) -> bool:
    try:
        return BuildResultStatus(result.result.status).is_success
    except ValueError:
        return False
