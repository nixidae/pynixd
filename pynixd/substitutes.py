"""Which inputs each builder's own substituters hold: what a delegation does not send.

:meth:`prepare_build` asks the builder to substitute the input closure first
(:func:`stream_paths_store_to_store` with ``substitute``), and pushes only the rest.
A price that counts every path the builder lacks counted those too: over three
days, sg1's estimates summed 183 GB of inputs, and the transfers sent 21 GB.
nixidae/nixidae#1808.

The builder answers ``QuerySubstitutablePaths`` itself, with its own
substituters. sg1 took 13 s for 1000 paths cold, and 1 s warm: too slow for a
scheduling pass. So the pass reads the answers kept here, and asks for the
paths it does not know in the background. Until the answers land, a path of
cache.nixos.org counts as held, and any other unknown path as sent
(:func:`~pynixd.placement.missing_inputs`); then the pass prices the build again.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final, NamedTuple, Protocol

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

__all__ = ["PUBLIC_CACHE_KEY", "AnswersSubstitutes", "KnownSubstitutes", "Substitutes"]

log = structlog.get_logger(__name__)

_ASK_TIMEOUT = 120.0
"""Seconds one ask may take: sg1 took 44 s for 3975 paths cold."""
_ASK_CHUNK = 2000
_ABSENT_SECONDS = 600.0
"""How long a path no substituter held counts as absent: a cache can receive it later."""
_HELD_SECONDS = 86_400.0
"""When a path that a substituter held is asked about again: a pool lives as long as pynixd, and a cache can drop it."""
PUBLIC_CACHE_KEY: Final = "cache.nixos.org-1"
"""A path with a signature of this key counts as held until the builder answers. No other key: those of a private cache
sign paths too, and a rented machine cannot download from there. nixidae/nixidae#2492."""
_FAILED_SECONDS = 300.0
"""How long a store that failed an ask is not asked again: a build pod store refuses every ask."""
_MAX_KNOWN = 200_000
"""Answers kept per store; past it the store's answers start again."""


class AnswersSubstitutes(Protocol):
    """A store that says which of some paths its substituters hold."""

    async def execute(self, request: QuerySubstitutablePathsRequest, /) -> QuerySubstitutablePathsResponse: ...


@dataclass(slots=True)
class _Caches:
    """What the substituters of a builder hold, or those of a pool: each machine of one has the same."""

    held: dict[StorePath, float] = field(default_factory=dict)
    """Each path that a substituter holds, and when the builder said so."""
    absent: dict[StorePath, float] = field(default_factory=dict)
    generation: int = 0
    """Counts what changes a price; one read at an older generation is read again."""


@dataclass(slots=True)
class _Asks:
    """The questions to one store. A machine of a pool that ends takes only its own with it."""

    caches: str
    answering: AnswersSubstitutes
    wanted: set[StorePath] = field(default_factory=set)
    asking: bool = False
    failed_at: float | None = None
    """When the last ask failed; ``None`` once one works."""


class KnownSubstitutes(NamedTuple):
    held: set[StorePath]
    unknown: set[StorePath]
    ask: set[StorePath]
    """The unknown ones, and those whose answer is old. An old "held" counts until the new answer."""


class Substitutes:
    """The builders' answers to ``QuerySubstitutablePaths``, kept across builds and asked for in the background.

    *caches* is :func:`~pynixd.placement.shared_id`: the pool of a store, or the store.
    """

    def __init__(self, on_learned: Callable[[], None] = lambda: None) -> None:
        self.on_learned = on_learned
        """Called when a price may change: the scheduler runs a pass that prices the waiting builds again."""
        self.task_group: TaskGroup | None = None
        """Where the asks run, :meth:`Scheduler.workers`; with none, nothing is asked."""
        self._caches: dict[str, _Caches] = {}
        self._asks: dict[StoreId, _Asks] = {}

    def split(self, caches: str, paths: Collection[StorePath], now: float) -> KnownSubstitutes:
        """Of *paths*: those the substituters hold, those not known, and those to ask about."""
        entry = self._known(caches)
        held = {path for path in paths if path in entry.held}
        unknown = {
            path
            for path in paths
            if path not in held and ((at := entry.absent.get(path)) is None or now - at >= _ABSENT_SECONDS)
        }
        return KnownSubstitutes(held, unknown, unknown | {p for p in held if now - entry.held[p] >= _HELD_SECONDS})

    def generation(self, caches: str) -> int:
        return self._known(caches).generation

    def refuses(self, store_id: StoreId) -> bool:
        """Whether the store's last ask failed, however long ago: a build pod store refuses each one."""
        asks = self._asks.get(store_id)
        return asks is not None and asks.failed_at is not None

    def want(self, store_id: StoreId, caches: str, answering: AnswersSubstitutes, paths: Collection[StorePath]) -> None:
        """Ask *answering* about *paths* in the background, unless it failed an ask a short time ago."""
        if self.task_group is None or not paths:
            return
        asks = self._asks.setdefault(store_id, _Asks(caches, answering))
        if asks.failed_at is not None and time.monotonic() - asks.failed_at < _FAILED_SECONDS:
            return
        asks.answering = answering
        asks.wanted.update(paths)
        if not asks.asking:
            asks.asking = True
            self.task_group.start_soon(self._ask, store_id, asks)

    def record(self, caches: str, asked: Collection[StorePath], held: Collection[StorePath], now: float) -> None:
        entry = self._known(caches)
        if len(entry.held) + len(entry.absent) + len(asked) > _MAX_KNOWN:
            entry.held.clear()
            entry.absent.clear()
        for path in asked:
            entry.held.pop(path, None)
            entry.absent[path] = now
        for path in held:
            entry.absent.pop(path, None)
            entry.held[path] = now
        entry.generation += 1

    async def _ask(self, store_id: StoreId, asks: _Asks) -> None:
        """Ask the store about its wanted paths, one chunk at a time, until none is left."""
        try:
            while asks.wanted:
                known = self.split(asks.caches, asks.wanted, time.monotonic())
                asks.wanted.clear()
                chunk = set(list(known.ask)[:_ASK_CHUNK])
                asks.wanted.update(known.ask - chunk)
                if not chunk:
                    continue
                try:
                    with anyio.fail_after(_ASK_TIMEOUT):
                        answer = await asks.answering.execute(QuerySubstitutablePathsRequest(paths=chunk))
                except (TimeoutError, BackendError, InfrastructureError, OSError, EOFError, *ssh_errors()):
                    log.debug("substitutes_unknown", store_id=store_id, paths=len(chunk), exc_info=True)
                    self._failed(asks)
                    return
                asks.failed_at = None
                self.record(asks.caches, chunk, set(answer.paths), time.monotonic())
                log.debug("substitutes_learned", store_id=store_id, asked=len(chunk), held=len(answer.paths))
                self.on_learned()
        except Exception:
            # The asks share `Scheduler.workers` with every build: an escape would cancel them all.
            log.exception("substitutes_ask_crashed", store_id=store_id)
            self._failed(asks)
        finally:
            asks.asking = False

    def _failed(self, asks: _Asks) -> None:
        """No answer comes for the wanted paths. The first failure ends the guess, so the waiting builds need a new price."""
        first = asks.failed_at is None
        asks.failed_at = time.monotonic()
        asks.wanted.clear()
        if first:
            self._known(asks.caches).generation += 1
            self.on_learned()

    def _known(self, caches: str) -> _Caches:
        return self._caches.setdefault(caches, _Caches())
