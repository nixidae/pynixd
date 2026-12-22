"""Which inputs each builder's own substituters hold: what a delegation does not send.

:meth:`prepare_build` asks the builder to substitute the input closure first
(:func:`stream_paths_store_to_store` with ``substitute``), and pushes only the rest.
A price that counts every path the builder lacks counted those too: over three
days, sg1's estimates summed 183 GB of inputs, and the transfers sent 21 GB.
nixidae/nixidae#1808.

The builder answers ``QuerySubstitutablePaths`` itself, with its own
substituters. sg1 took 13 s for 1000 paths cold, and 1 s warm: too slow for a
scheduling pass. So the pass reads the answers kept here, and asks for the
paths it does not know in the background. A build priced with unknown paths
counts them as sent, and the pass prices it again once the answers land.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Protocol

import anyio
import structlog

from nix_daemon_protocol.query_substitutable_paths import (
    QuerySubstitutablePathsRequest,
    QuerySubstitutablePathsResponse,
)

from ._lazy import ssh_errors
from .exceptions import BackendError, InfrastructureError

if TYPE_CHECKING:
    from collections.abc import Callable, Collection

    from anyio.abc import TaskGroup

    from nix_daemon_protocol.ids import StoreId
    from pynixd_store.store_path import StorePath

__all__ = ["AnswersSubstitutes", "Substitutes"]

log = structlog.get_logger(__name__)

_ASK_TIMEOUT = 120.0
"""Seconds one ask may take: sg1 took 44 s for 3975 paths cold."""
_ASK_CHUNK = 2000
_ABSENT_SECONDS = 600.0
"""How long a path no substituter held counts as absent: a cache can receive it later."""
_FAILED_SECONDS = 300.0
"""How long a store that failed an ask is not asked again: a build pod store refuses every ask."""
_MAX_KNOWN = 200_000
"""Answers kept per store; past it the store's answers start again."""


class AnswersSubstitutes(Protocol):
    """A store that says which of some paths its substituters hold."""

    async def execute(self, request: QuerySubstitutablePathsRequest, /) -> QuerySubstitutablePathsResponse: ...


@dataclass(slots=True)
class _Store:
    known: dict[StorePath, float | None] = field(default_factory=dict)
    """Each answered path: ``None`` when a substituter holds it, else when it was found absent."""
    wanted: set[StorePath] = field(default_factory=set)
    answering: AnswersSubstitutes | None = None
    asking: bool = False
    failed_at: float | None = None
    generation: int = 0
    """Counts the answers that arrived; a price read at an older generation is read again."""


class Substitutes:
    """The builders' answers to ``QuerySubstitutablePaths``, kept across builds and asked for in the background."""

    def __init__(self, on_learned: Callable[[], None] = lambda: None) -> None:
        self.on_learned = on_learned
        """Called when answers arrive: the scheduler runs a pass that prices the waiting builds again."""
        self.task_group: TaskGroup | None = None
        """Where the asks run, :meth:`Scheduler.workers`; with none, nothing is asked and unknown paths count as sent."""
        self._stores: dict[StoreId, _Store] = {}

    def split(
        self, store_id: StoreId, paths: Collection[StorePath], now: float
    ) -> tuple[set[StorePath], set[StorePath]]:
        """Of *paths*: those the store's substituters hold, and those not yet known."""
        known = self._store(store_id).known
        held: set[StorePath] = set()
        unknown: set[StorePath] = set()
        for path in paths:
            if path not in known:
                unknown.add(path)
                continue
            absent_at = known[path]
            if absent_at is None:
                held.add(path)
            elif now - absent_at >= _ABSENT_SECONDS:
                unknown.add(path)
        return held, unknown

    def generation(self, store_id: StoreId) -> int:
        return self._store(store_id).generation

    def want(self, store_id: StoreId, answering: AnswersSubstitutes, paths: Collection[StorePath]) -> None:
        """Ask *answering* about *paths* in the background, unless it failed an ask a short time ago."""
        entry = self._store(store_id)
        if self.task_group is None:
            return
        if entry.failed_at is not None and time.monotonic() - entry.failed_at < _FAILED_SECONDS:
            return
        entry.answering = answering
        entry.wanted.update(paths)
        if not entry.asking:
            entry.asking = True
            self.task_group.start_soon(self._ask, store_id)

    def record(self, store_id: StoreId, asked: Collection[StorePath], held: Collection[StorePath], now: float) -> None:
        entry = self._store(store_id)
        if len(entry.known) + len(asked) > _MAX_KNOWN:
            entry.known.clear()
        for path in asked:
            entry.known[path] = now
        for path in held:
            entry.known[path] = None
        entry.generation += 1

    async def _ask(self, store_id: StoreId) -> None:
        """Ask the store about its wanted paths, one chunk at a time, until none is left."""
        entry = self._store(store_id)
        try:
            while entry.wanted and entry.answering is not None:
                now = time.monotonic()
                _, unknown = self.split(store_id, entry.wanted, now)
                entry.wanted.clear()
                chunk = set(list(unknown)[:_ASK_CHUNK])
                entry.wanted.update(unknown - chunk)
                if not chunk:
                    continue
                try:
                    with anyio.fail_after(_ASK_TIMEOUT):
                        answer = await entry.answering.execute(QuerySubstitutablePathsRequest(paths=chunk))
                except (TimeoutError, BackendError, InfrastructureError, OSError, EOFError, *ssh_errors()):
                    log.debug("substitutes_unknown", store_id=store_id, paths=len(chunk), exc_info=True)
                    entry.failed_at = time.monotonic()
                    entry.wanted.clear()
                    return
                entry.failed_at = None
                self.record(store_id, chunk, set(answer.paths), time.monotonic())
                log.debug("substitutes_learned", store_id=store_id, asked=len(chunk), held=len(answer.paths))
                self.on_learned()
        except Exception:
            # The asks share `Scheduler.workers` with every build: an escape would cancel them all.
            log.exception("substitutes_ask_crashed", store_id=store_id)
            entry.failed_at = time.monotonic()
            entry.wanted.clear()
        finally:
            entry.asking = False

    def _store(self, store_id: StoreId) -> _Store:
        entry = self._stores.get(store_id)
        if entry is None:
            entry = self._stores[store_id] = _Store()
        return entry
