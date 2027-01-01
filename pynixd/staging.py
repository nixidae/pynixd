"""Staging: a build's deferred inputs, imported where the build needs them (``docs/design/deferred-inputs.md``).

A goal may name an input that a substituter serves without importing it (:class:`DeferredPath`). The run of the
build is the one place that knows its target, so the run decides which of those inputs the local store must hold:
the ones a builder lacks and the push must send, or all of them for a build here. A build with no deferred input
stages nothing and asks nothing more than it did before. nixidae/nixidae#2022.
"""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING, Protocol

import structlog

from nix_daemon_protocol.store_path import StorePath
from pynixd_store.parts import Kind, timed

from .exceptions import PynixdError

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Iterable, Mapping, Set

    from nix_daemon_protocol.ids import StoreId
    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd_store.signing import KeyOverrides

    from .deferred import DeferredPath

log = structlog.get_logger(__name__)


class InputsUnavailable(PynixdError):
    """A deferred input could not be imported: no substituter serves it now. Not retryable: the same path would fail."""

    def __init__(self, drv_path: str, paths: Collection[StorePath]) -> None:
        self.paths = frozenset(paths)
        super().__init__(
            f"some substitutes for the inputs of derivation '{drv_path}' failed"
            f" (usually happens due to networking issues): {', '.join(sorted(map(str, self.paths)))}"
        )


class ClosureReader(Protocol):
    """Whatever answers the closure of a set of paths: a store, or :class:`InputView`."""

    async def query_closure_with_info(self, paths: Set[StorePath], /) -> list[ValidPathInfo]: ...


class Closures(ClosureReader, Protocol):
    """A store as far as validity and closures go."""

    async def query_valid_paths(self, paths: Set[StorePath], /, *, substitute: bool = False) -> set[StorePath]: ...


type Import = Callable[[Collection[StorePath], tuple[str, ...], KeyOverrides], Awaitable[set[StorePath]]]
"""Import paths into the local store from these substituters under these keys; answer the ones it then holds."""

type Pull = Callable[[StoreId, Collection[StorePath]], Awaitable[set[StorePath]]]
"""Pull paths a build left on this store into the local store (``docs/design/deferred-outputs.md``); answer the ones
it then holds."""


def deferred_closure(
    paths: Iterable[StorePath], absent: Mapping[StorePath, DeferredPath]
) -> dict[StorePath, DeferredPath]:
    """The deferred paths that *paths* reach through deferred paths' references; *paths* themselves included."""
    todo = [path for path in paths if path in absent]
    found: dict[StorePath, DeferredPath] = {}
    while todo:
        path = todo.pop()
        if path in found:
            continue
        found[path] = absent[path]
        todo.extend(StorePath(str(ref)) for ref in absent[path].info.info.references if StorePath(str(ref)) in absent)
    return found


class InputView:
    """The local store, plus the deferred inputs of one build: the closure answers as if they were imported."""

    def __init__(self, local: ClosureReader, absent: Mapping[StorePath, DeferredPath]) -> None:
        self.local = local
        self.absent = absent

    async def query_closure_with_info(self, paths: Set[StorePath]) -> list[ValidPathInfo]:
        """The closure of *paths*: the local store's part from the store, the deferred part from the narinfos.

        With nothing deferred this is the local store's own answer, and the only query.
        """
        deferred = deferred_closure(paths, self.absent)
        if not deferred:
            return await self.local.query_closure_with_info(paths)
        rest = {StorePath(str(ref)) for d in deferred.values() for ref in d.info.info.references} | set(paths)
        rest -= deferred.keys()
        local = await self.local.query_closure_with_info(rest) if rest else []
        return [info for info in local if info.path not in deferred] + [d.info for d in deferred.values()]


class Staged:
    """The staging of one run: what it imported is rooted until the run ends."""

    def __init__(
        self,
        drv_path: str,
        local: Closures,
        absent: Mapping[StorePath, DeferredPath],
        importer: Import | None,
        puller: Pull | None = None,
    ) -> None:
        self.drv_path = drv_path
        self.local = local
        self.absent = absent
        self._import = importer
        self._pull = puller
        self.view = InputView(local, absent)

    async def held_elsewhere(self, paths: Iterable[StorePath]) -> dict[StoreId, set[StorePath]]:
        """The paths of *paths* that a build left on its builder and the local store still lacks, by that builder."""
        held = {p: d.held_by for p in paths if (d := self.absent.get(p)) is not None and d.held_by is not None}
        if not held:
            return {}
        here = await self.local.query_valid_paths(set(held))
        by_store: dict[StoreId, set[StorePath]] = {}
        for path, store_id in held.items():
            if path not in here:
                by_store.setdefault(store_id, set()).add(path)
        return by_store

    async def into_local(self, paths: Iterable[StorePath], target: Closures | None = None) -> set[StorePath]:
        """Import the deferred paths of the closure of *paths* that the local store lacks; answer what it imported.

        *target*: only the ones *target* lacks too, asked in one query, so a builder that holds an input never
        makes the local store download it. Raises :exc:`InputsUnavailable` for a path no import gives.
        """
        wanted = deferred_closure(paths, self.absent)
        if not wanted:
            return set()
        if target is not None:
            with timed("store answer", Kind.STORE_ANSWER):
                held = await target.query_valid_paths(set(wanted))
            wanted = {p: d for p, d in wanted.items() if p not in held}
        lacking = set(wanted) - await self.local.query_valid_paths(set(wanted))
        if not lacking:
            return set()
        groups: dict[tuple[tuple[str, ...], KeyOverrides], list[StorePath]] = {}
        pulls: dict[StoreId, list[StorePath]] = {}
        for path in sorted(lacking, key=str):
            deferred = wanted[path]
            if deferred.held_by is not None:
                pulls.setdefault(deferred.held_by, []).append(path)
            else:
                groups.setdefault((deferred.substituter_ids, deferred.keys), []).append(path)
        imported: set[StorePath] = set()
        # The held paths first: the pull brings their closure, which often holds a substituter path too.
        for store_id, group in pulls.items():
            imported |= await self._pulled(store_id, group)
        if pulls and groups:
            imported |= await self.local.query_valid_paths(lacking - imported)
        for (ids, keys), group in groups.items():
            if self._import is None:
                break
            if rest := [p for p in group if p not in imported]:
                imported |= await self._import(rest, ids, keys)
        if still := lacking - imported:
            raise InputsUnavailable(self.drv_path, still)
        log.info(
            "staging_imported",
            drv=self.drv_path,
            paths=len(imported),
            nar_bytes=sum(wanted[p].info.info.nar_size for p in imported if p in wanted),
        )
        return imported

    async def _pulled(self, store_id: StoreId, paths: list[StorePath]) -> set[StorePath]:
        """The paths of *paths* a pull from *store_id* brought; a failed pull brings none, and its reason is logged."""
        if self._pull is None:
            return set()
        try:
            return await self._pull(store_id, paths)
        except Exception as e:  # noqa: BLE001 -- the caller names every path no pull brought: InputsUnavailable
            log.warning("staging_pull_failed", drv=self.drv_path, store_id=store_id, paths=len(paths), error=str(e))
            return set()

    async def before_pull(self, outputs: Iterable[StorePath], target: Closures) -> None:
        """Import the deferred inputs the outputs refer to, so the pull takes them from a substituter, not the builder.

        A confined pull refuses a path the local store lacks that is no output, so for a build pod this is required.
        A path no import gives is left to the pull. With nothing deferred, nothing is asked.
        """
        if not self.absent:
            return
        infos = await target.query_closure_with_info(set(outputs))
        referenced = [info.path for info in infos if info.path in self.absent]
        if not referenced:
            return
        try:
            await self.into_local(referenced)
        except InputsUnavailable as e:
            log.info("staging_left_to_the_pull", drv_path=self.drv_path, paths=len(e.paths))


type Hold = Callable[[Collection[StorePath]], Awaitable[None]]
"""Roots paths against the local store's collector for one staging."""


class Stager:
    """Opens the staging of each run. *importer* and *roots* are ``None`` where the instance cannot substitute.

    *roots* opens a temporary roots session for one staging; *importer* imports under that session's hold, and
    *puller* pulls under it the paths a build left on its builder (``docs/design/deferred-outputs.md``).
    """

    def __init__(
        self,
        local: Closures,
        importer: Callable[[Hold], Import] | None,
        roots: Callable[[], contextlib.AbstractAsyncContextManager[Hold]] | None,
        puller: Callable[[Hold], Pull] | None = None,
    ) -> None:
        self.local = local
        self._importer = importer
        self._roots = roots
        self._puller = puller

    @contextlib.asynccontextmanager
    async def staging(self, drv_path: str, absent: Mapping[StorePath, DeferredPath]) -> AsyncIterator[Staged]:
        """The staging of a run of *drv_path*. With nothing deferred: no root session, and nothing it does queries."""
        if not absent or (self._importer is None and self._puller is None) or self._roots is None:
            yield Staged(drv_path, self.local, absent, None)
            return
        async with self._roots() as hold:
            yield Staged(
                drv_path,
                self.local,
                absent,
                None if self._importer is None else self._importer(hold),
                None if self._puller is None else self._puller(hold),
            )
