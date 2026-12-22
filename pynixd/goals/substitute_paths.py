"""EnsurePath (op 10) and QueryValidPaths with ``substitute`` (op 31), on pynixd's substitution goals.

``Store::ensurePath`` (``build/entry-points.cc:99``) runs one path substitution
goal. ``Store::substitutePaths`` (``store-api.cc:724``), which the daemon runs
for a QueryValidPaths with ``substitute`` (``daemon.cc:334``), runs one for each
missing path that is not a derivation. Both are the same work, so the route
of EnsurePath decides both: on ``pynixd``, the engine's :class:`SubstitutePathGoal`
fetches, and the NAR goes in through the route of AddToStoreNar
(:meth:`SubstitutionQueue.substitute`). Outside the test stores the route is
``daemon``, and the daemon substitutes as before.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import structlog

from nix_daemon_protocol.ensure_path import EnsurePathRequest, EnsurePathResponse
from nix_daemon_protocol.logs import LogNext
from nix_daemon_protocol.query_valid_paths import QueryValidPathsRequest
from pynixd_store.hintfmt import magenta
from pynixd_store.store_path import StorePath

from ..build_result import result_succeeded
from ..exceptions import BackendError
from ..session import detached
from ..store.engine_store import EngineStore
from ..trust import warning_text

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Iterable

    from pynixd_store.signing import KeyOverrides

    from ..connection import ClientConn
    from ..staging import Import
    from ..store import Store
    from ..substitution_queue import SubstitutionQueue
    from .engine import GoalEngine, Hold
    from .substitute import SubstituteAttempt

log = structlog.get_logger(__name__)

ENSURE_PATH_OP = EnsurePathRequest.op


async def pynixd_substitutes(store: Store, client: ClientConn | None, queue: SubstitutionQueue | None) -> bool:
    """Whether pynixd, and not the daemon, substitutes into *store* for *client*: a store pynixd manages."""
    return queue is not None and isinstance(store, EngineStore)


def no_substituter(path: object) -> str:
    """The failure of a substitution goal that got no path (``substitution-goal.cc:160``)."""
    return f"path '{magenta(path)}' is required, but there is no substituter that can build it"


async def ensure_path(
    engine: GoalEngine, request: EnsurePathRequest, client: ClientConn | None, hold: Hold | None
) -> EnsurePathResponse:
    """``Store::ensurePath``: substitute the path, or fail with the words of ``tryThrowBuildError``.

    A miss and a failed fetch end in the same error, as in Nix. A failed
    fetch logs its cause first (``substitution-goal.cc:275``).
    """
    path = StorePath(str(request.path))
    attempt = (await substitute(engine, [path], client, hold))[path]
    if not result_succeeded(attempt.result.result):
        raise BackendError(no_substituter(path))
    return EnsurePathResponse(value=1)


async def substitute_paths(
    engine: GoalEngine, request: QueryValidPathsRequest, client: ClientConn | None, hold: Hold | None
) -> QueryValidPathsRequest:
    """``Store::substitutePaths``, and the query that follows it, which a local store answers without the flag.

    ``LocalStore::queryValidPaths`` ignores ``substitute`` (``local-store.cc:844``).
    A failure is a warning and not an error (``store-api.cc:738``): the answer
    then leaves that path out.
    """
    wanted = [StorePath(str(path)) for path in request.paths if not str(path).endswith(".drv")]
    attempts = await substitute(engine, wanted, client, hold)
    failed = sorted(str(path) for path, attempt in attempts.items() if not _missed_or_done(attempt))
    if failed and client is not None:
        # `Store::buildPaths` (`build/entry-points.cc:36`) throws the one
        # failure itself, or one error that names every failed path.
        names = ", ".join(f"'{path}'" for path in failed)
        text = no_substituter(failed[0]) if len(failed) == 1 else f"build of {magenta(names)} failed"
        await client.send(LogNext(text=warning_text(text)))
    return request.model_copy(update={"substitute": 0})


def staging_importer(engine: Callable[[], GoalEngine]) -> Callable[[Hold], Import]:
    """Staging's import (:class:`Stager`): the substitute goals of a fresh *engine*, under the substituters and keys
    that deferred each path, rooted by the staging's *hold*. Answers the paths the local store then holds."""

    def importer(hold: Hold) -> Import:
        async def run(paths: Collection[StorePath], ids: tuple[str, ...], keys: KeyOverrides) -> set[StorePath]:
            attempts = await engine().substitute_paths(paths, hold, ids=ids, keys=keys)
            return {
                path for path, attempt in attempts.items() if attempt.found and result_succeeded(attempt.result.result)
            }

        return run

    return importer


async def valid_substituting(
    engine: GoalEngine, store: Store, queue: SubstitutionQueue | None, paths: Iterable[StorePath]
) -> set[StorePath]:
    """Which of *paths* *store* holds once it substituted them, by the route a client's query takes.

    pynixd's goals substitute when they stand for the store's substituters; else a relay's daemon does, and
    an engine store answers from its catalog alone.
    """
    request = QueryValidPathsRequest(paths=set(paths), substitute=1)
    if await pynixd_substitutes(store, None, queue):
        request = await substitute_paths(engine, request, None, None)
    with detached():
        response = await store.execute(request)
    return {StorePath(str(path)) for path in response.paths}


async def substitute(
    engine: GoalEngine, paths: Iterable[StorePath], client: ClientConn | None, hold: Hold | None
) -> dict[StorePath, SubstituteAttempt]:
    """Run the goals, which write each copy and the cause of each failed fetch to *client* (``substitution-goal.cc:275``).

    A path that no substituter has logs nothing: Nix's goal ends quietly
    with ``ecNoSubstituters``.
    """
    options = client.options if client is not None else None
    substitutes = options is None or bool(options.use_substitutes)
    ids = await engine.substituter_ids_for(client)
    attempts = await engine.substitute_paths(paths, hold=hold, substitutes=substitutes, ids=ids, client=client)
    for path, attempt in attempts.items():
        if not _missed_or_done(attempt):
            log.info("substitute_failed", path=str(path), reason=attempt.result.result.error_msg)
    return attempts


def _missed_or_done(attempt: SubstituteAttempt) -> bool:
    """A path no substituter has is no failure: ``Store::queryMissing`` calls it unknown (``misc.cc:311``)."""
    return not attempt.found or result_succeeded(attempt.result.result)
