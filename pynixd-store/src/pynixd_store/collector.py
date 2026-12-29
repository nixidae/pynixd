"""``LocalStore::collectGarbage`` of Nix 2.35 (``gc.cc:356``) over the engine.

One collection holds the big lock for writing and serves the roots socket
while it walks. From each candidate it walks the referrers: a root, a
temporary root or a live path anywhere in that closure keeps the candidate,
and otherwise the whole closure goes, referrers first. ``keep-outputs`` and
``keep-derivations`` widen the walk for the whole store only; Nix 2.34 also
widens it for named paths, and 2.35 stopped (``gc.cc:598``, ``:691``).
"""

from __future__ import annotations

import os
from collections import deque
from dataclasses import dataclass, field
from functools import partial
from typing import TYPE_CHECKING

import anyio
import anyio.from_thread
import anyio.to_thread
from anyio.lowlevel import checkpoint

from nix_daemon_protocol.protocol import GCAction, Verbosity
from nix_daemon_protocol.store_path import StorePath

from . import collect
from .errors import PynixdError
from .hintfmt import ANSI_NORMAL, ANSI_RED, magenta
from .liveness import unlink_stale_auto_roots, walk_root_sources
from .optimise import render_size

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable
    from pathlib import Path

    from .collect import Report
    from .engine import StoreEngine
    from .liveness import RootWalk


_LINES_PER_TURN = 1_000
"""The report lines between two turns of the event loop: a report no client reads never waits, and a collection reports
hundreds of thousands of links."""


class PathInUse(PynixdError):
    """``invalidatePathChecked`` refuses a path a valid path still refers to (``local-store.cc:1366``)."""


def _refusal(path: str, reason: str) -> PynixdError:
    return PynixdError(f"Cannot delete path '{magenta(path)}' because it's {reason}.")


class _LimitReached(Exception):
    """``GCLimitReached``: the collection freed more than ``max-freed``."""


@dataclass
class Collection:
    """The state of one ``collectGarbage`` call: Nix's :attr:`roots`, :attr:`alive`, :attr:`dead` and ``referrersCache``."""

    engine: StoreEngine
    options: collect.GCOptions
    settings: collect.GCSettings
    server: collect.RootsServer
    report: Report
    results: collect.GCResults = field(default_factory=collect.GCResults)
    roots: set[str] = field(default_factory=set)
    #: The first link of each permanent root, and the first label of each temporary root, for a refusal's reason.
    root_names: dict[str, str] = field(default_factory=dict)
    alive: set[str] = field(default_factory=set)
    dead: set[str] = field(default_factory=set)
    #: Paths whose whole closure is in :attr:`alive`, so marking them again adds nothing.
    closed: set[str] = field(default_factory=set)
    referrers: dict[str, set[str]] = field(default_factory=dict)
    #: The links each deleted file with more than one link left, by inode, for :attr:`LinksCleanup.DYING`.
    shared: dict[int, int] = field(default_factory=dict)

    @property
    def whole_store(self) -> bool:
        return self.options.paths is None

    @property
    def refuses(self) -> bool:
        """A named path that cannot go fails the request with the reason the walk found.

        NIX-DEVIATION (#27): upstream 2.35 walks on and then says only "since it is still alive" (``gc.cc:780``).
        pynixd refuses at the first root, temporary root or unnamed referrer, as Determinate v3.24.0 does
        (``gc.cc:748``, ``:762``, ``:777``), so the client learns why. Upstream's suite checks only the exit code
        (``gc.sh:23``, ``gc-runtime.sh``); Determinate's greps the reason (``gc.sh:24``, ``:27``, ``gc-runtime.sh:30``).
        Determinate also refuses for an unnamed referrer under :attr:`GCAction.RETURN_LIVE` and :attr:`GCAction.RETURN_DEAD`; pynixd does not,
        because those actions delete nothing. Reverse it if a client parses upstream's text.
        """
        return self.options.action == GCAction.DELETE_SPECIFIC

    def _label(self, name: str) -> str:
        """A runtime or temporary root's name as the client may see it. A ``gcroots`` link is never censored."""
        return collect.CENSORED if self.options.censor else name

    @property
    def deletes(self) -> bool:
        return self.options.action in {GCAction.DELETE_DEAD, GCAction.DELETE_SPECIFIC}

    async def run(self) -> collect.GCResults:
        await self._find_roots()
        await anyio.to_thread.run_sync(collect.sync_point, collect.SYNC_AFTER_ROOTS)
        try:
            if self.options.paths is None:
                await self._whole_store()
            else:
                await self._specific(self.options.paths)
        except _LimitReached:
            pass
        finally:
            await self._unlink_dying_links()
        if self.deletes:
            await self.engine.db.nix.forget_dead_drv_traces()
        if self.options.action == GCAction.RETURN_LIVE:
            self.results.paths = set(self.alive)
        elif self.options.action == GCAction.RETURN_DEAD:
            self.results.paths = set(self.dead)
        elif self.options.links is collect.LinksCleanup.SWEEP and self.engine.keeps_files:
            await self._sweep_links()
        return self.results

    @property
    def ignores_temp_roots(self) -> bool:
        """The walk skips each temporary root it read (``gc.cc:770`` of Determinate v3.24.0); the deletion loop does not."""
        return self.options.ignore_liveness and collect.in_nix_test()

    async def _find_roots(self) -> None:
        """``findRootsNoTemp`` then ``findTempRoots`` (``gc.cc:520``). The lock is held, so no permanent root appears."""
        await self.report(Verbosity.INFO, "finding garbage collector roots...")
        layout = self.engine.layout
        state_dir, store_dir = layout.state_dir, str(layout.store_dir)
        permanent = not self.options.ignore_liveness
        if permanent:
            stale = partial(unlink_stale_auto_roots, state_dir, store_dir, host_root=layout.host_root)
            for link, target in await anyio.to_thread.run_sync(stale):
                await self.report(Verbosity.INFO, f'removing stale link from "{link}" to "{target}"')
        # Not this process's own holds: :meth:`_spares` answers for them, and knows whose they are.
        but = self.engine.asked.files()
        walk = await anyio.to_thread.run_sync(
            partial(walk_root_sources, state_dir, store_dir, reap=True, host_root=layout.host_root, but=but)
        )
        if permanent:
            await self._permanent_roots(walk)
        for reaped in walk.reaped:
            await self.report(Verbosity.INFO, f'removing stale temporary roots file "{reaped}"')
        for path, labels in walk.temporary.items():
            self.server.temp_roots.add(_hash_part(path))
            if not self.ignores_temp_roots:
                self.roots.add(path)
                self.root_names.setdefault(path, f"in use by '{magenta(self._label(min(labels)))}'")

    async def _permanent_roots(self, walk: RootWalk) -> None:
        """``findRootsNoTemp`` (``gc.cc:293``): the valid paths of the ``gcroots`` links and the runtime roots."""
        for path in walk.unreadable:
            await self.report(Verbosity.INFO, f'cannot read potential root "{path}"')
        links = {path: {self._label(name) for name in names} for path, names in walk.runtime.items()}
        for link, path in walk.stable.items():
            links.setdefault(path, set()).add(link)
        self.roots = {path.path for path in await self.engine.query_valid_paths(set(links))}
        self.root_names = {path: f"referenced by the GC root '{magenta(min(links[path]))}'" for path in self.roots}
        for link, path in sorted(walk.stable.items()):
            # A plain file under `gcroots` that names an invalid path is skipped without a word (`gc.cc:280`).
            if path not in self.roots and os.path.islink(link):
                try:
                    target = await anyio.to_thread.run_sync(os.readlink, link)
                except OSError:
                    # Gone since the walk read it: Nix read it once, and this line is all that is lost.
                    continue
                await self.report(Verbosity.INFO, f'skipping invalid root from "{link}" to "{target}"')

    async def _specific(self, paths: frozenset[str]) -> None:
        action = self.options.action
        if action == GCAction.DELETE_DEAD:
            await self.report(Verbosity.INFO, "deleting garbage within specified paths...")
        elif action == GCAction.DELETE_SPECIFIC:
            await self.report(Verbosity.INFO, "deleting specified paths...")
        else:
            await self.report(Verbosity.INFO, "determining live/dead paths...")
        for path in sorted(paths, key=_base_name):
            await self._maybe_delete_referrers_closure(path)
            if path in self.dead:
                continue
            if action == GCAction.DELETE_SPECIFIC:
                # The walk refused with its reason; a path kept after the walk has none.
                raise _refusal(path, "in use by another process or path")
            await self.report(Verbosity.DEBUG, f"cannot delete '{path}' because it's still alive")

    async def _whole_store(self) -> None:
        if self.options.max_freed == 0:
            return
        action = self.options.action
        if action == GCAction.DELETE_DEAD:
            await self.report(Verbosity.INFO, "deleting garbage...")
        elif action == GCAction.DELETE_SPECIFIC:
            raise PynixdError("Cannot delete the entire store")
        else:
            await self.report(Verbosity.INFO, "determining live/dead paths...")
        layout = self.engine.layout
        store_dir = str(layout.store_dir)
        names = await self.engine.store_dir_entries()
        if not self.deletes:
            await self._answer_whole_store(names)
            return
        for name in names:
            await checkpoint()
            if collect.store_base_name(f"{store_dir}/{name}", store_dir) is not None:
                await self._maybe_delete_referrers_closure(f"{store_dir}/{name}")
            else:
                await self._delete_from_store(name, known=False)

    async def _answer_whole_store(self, names: list[str]) -> None:
        """:attr:`GCAction.RETURN_LIVE` and :attr:`GCAction.RETURN_DEAD` of the whole store: the walk's answer from closure queries.

        The walk asks the database once per path and per edge, about 1 ms each: 40+ minutes on dynhetz's
        436k paths, under the exclusive GC lock (nixidae/nixidae#1655). The walk keeps a path when a chain of
        its referrers reaches a root, so the live paths are the ``markAlive`` closure of the roots, one query.
        A valid row with no directory is dead when the walk would reach it as a referrer of a dead entry.

        NIX-DEVIATION (#27): a valid root with no directory counts as live here. Nix's walk (``gc.cc:821``)
        meets such a root only through a referrer, so its answer can call a path dead that the root keeps.
        Measure: a store whose valid rows all have a directory answers as Nix does.
        """
        store_dir = str(self.engine.layout.store_dir)
        entries: set[str] = set()
        for name in names:
            await checkpoint()
            path = f"{store_dir}/{name}"
            if collect.store_base_name(path, store_dir) is not None:
                entries.add(path)
            else:
                # `deleteFromStore` runs for every action (`gc.cc:821`): Nix's read-only walk deletes these too.
                await self._delete_from_store(name, known=False)
        seeds = set(self.roots)
        if not self.ignores_temp_roots:
            held = self.server.temp_roots
            seeds |= {path for path in entries if _hash_part(path) in held}
        keep = self.settings.keep_derivations, self.settings.keep_outputs
        self.alive = await self._closure(seeds, *keep) | (seeds & entries)
        self.dead = entries - self.alive
        valid = {path.path for path in await self.engine.query_all_valid_paths()}
        for path in sorted(valid - self.alive - entries):
            if await self._closure({path}, *keep) & self.dead:
                self.dead.add(path)

    async def _closure(self, seeds: set[str], keep_derivations: bool, keep_outputs: bool) -> set[str]:
        return await self.engine.db.query_closure(
            seeds, keep_derivations=keep_derivations, keep_outputs=keep_outputs, keep_produced=False
        )

    async def _maybe_delete_referrers_closure(self, start: str) -> None:
        """``maybeDeleteReferrersClosure`` (``gc.cc:581``): delete *start* and its referrers, or none of them."""
        visited: dict[str, None] = {}
        todo: deque[str] = deque()

        def enqueue(path: str) -> None:
            if path not in visited:
                visited[path] = None
                todo.append(path)

        try:
            enqueue(start)
            while todo:
                await checkpoint()
                path = todo.popleft()
                if path in self.alive:
                    await self.report(Verbosity.DEBUG, f"cannot delete '{start}' because '{path}' is alive")
                    self.alive.add(start)
                    return
                if path in self.dead:
                    continue
                outside = (
                    self.options.paths is not None
                    and not self.options.delete_referrers
                    and path not in self.options.paths
                )
                # Determinate checks the named paths first (`gc.cc:744`), upstream the roots (`gc.cc:643`).
                if outside and self.refuses:
                    raise _refusal(start, f"referenced by path '{magenta(path)}'")
                if path in self.roots:
                    if self.refuses:
                        raise _refusal(start, self.root_names[path])
                    await self.report(Verbosity.DEBUG, f"cannot delete '{path}' because it's a root")
                    self.alive.add(start)
                    await self._mark_alive(path)
                    return
                if outside:
                    await self.report(
                        Verbosity.DEBUG,
                        f"cannot delete '{start}' because '{path}' is not in the specified paths to delete",
                    )
                    return
                if not self.ignores_temp_roots and not self.server.hold(_hash_part(path)):
                    if self.refuses:
                        # A root sent over the socket has no label; Determinate names it `{nix-process:unknown}`.
                        raise _refusal(start, f"in use by '{magenta(self._label('{temp:unknown}'))}'")
                    await self.report(Verbosity.DEBUG, f"cannot delete '{path}' because it's a temporary root")
                    self.alive.add(start)
                    await self._mark_alive(path)
                    return
                if self._spares(path):
                    if self.refuses:
                        raise _refusal(start, "in use by a connected client")
                    await self.report(Verbosity.DEBUG, f"cannot delete '{path}' because a client asked for it")
                    self.alive.add(start)
                    await self._mark_alive(path)
                    return
                if await self.engine.is_valid_path_uncached(path):
                    await self._visit_edges(path, enqueue)
            await self._delete_closure(set(visited))
        finally:
            await self.server.release()

    def _spares(self, path: str) -> bool:
        """A client was told of *path*, and this collection keeps such a path (:class:`collect.Spare`)."""
        match self.options.spare:
            case collect.Spare.ASKED:
                return self.engine.asked.holds(path)
            case collect.Spare.SESSIONS:
                return self.engine.asked.in_session(path, but=self.options.asker)
            case collect.Spare.NOTHING:
                return False

    async def _visit_edges(self, path: str, enqueue: Callable[[str], None]) -> None:
        if path not in self.referrers:
            self.referrers[path] = {referrer.path for referrer in await self.engine.query_gc_referrers(path)}
        for referrer in sorted(self.referrers[path], key=_base_name):
            enqueue(referrer)
        if not self.whole_store:
            return
        # With keep-derivations a derivation goes only with the outputs it made.
        if self.settings.keep_derivations and path.endswith(".drv"):
            outputs = (await self.engine.query_derivation_output_maps([path])).get(StorePath(path=path), {})
            for output in outputs.values():
                info = await self.engine.query_path_info(output.path)
                if info is not None and info.info.deriver is not None and info.info.deriver.path == path:
                    enqueue(output.path)
        # With keep-outputs an output goes only with its derivers.
        if self.settings.keep_outputs:
            for deriver in sorted(await self.engine.query_valid_derivers(path), key=lambda p: p.name):
                enqueue(deriver.path)

    async def _delete_closure(self, visited: set[str]) -> None:
        """The deletion loop of ``maybeDeleteReferrersClosure`` (``gc.cc:715``): referrers before references."""
        infos = await self.engine.query_path_infos(visited)
        references = {info.path.path: {ref.path for ref in info.info.references} for info in infos}
        # A closure of thousands of referrers sorted on the loop stalled it 2.7 s (nixidae/nixidae#1655).
        ordered = await anyio.to_thread.run_sync(collect.topo_sort_paths, visited, references)
        for path in ordered:
            # Alive: a referrer that this loop kept needs it.
            if path in self.dead or path in self.alive:
                continue
            self.dead.add(path)
            if not self.deletes:
                continue
            # A root may have arrived over the socket since the walk saw this path.
            if not self.server.hold(_hash_part(path)):
                await self.report(
                    Verbosity.DEBUG, f"not deleting '{path}' because it became a temporary root after initial scan"
                )
                await self._mark_alive(path)
                continue
            if self._spares(path):
                await self.server.release()
                await self.report(
                    Verbosity.DEBUG, f"not deleting '{path}' because a client asked for it after initial scan"
                )
                await self._mark_alive(path)
                continue
            try:
                try:
                    with self.engine.asked.deleting(path):
                        await self._invalidate_path_checked(path)
                    await self._delete_from_store(_base_name(path), known=True)
                    self.referrers.pop(path, None)
                except PathInUse as exc:
                    # `printError("BUG: %s", e.what())`: `what()` carries the `error:` prefix (`error.cc:276`).
                    await self.report(Verbosity.ERROR, f"BUG: {ANSI_RED}error:{ANSI_NORMAL} {exc}")
            finally:
                await self.server.release()

    async def _mark_alive(self, path: str) -> None:
        """``markAlive`` (``gc.cc:598``): *path* and its closure. An invalid path keeps only itself, as Nix's catch does."""
        self.alive.add(path)
        if path in self.closed:
            return
        outputs = self.whole_store and self.settings.keep_outputs
        derivers = self.whole_store and self.settings.keep_derivations
        seen: set[str] = set()
        todo = [path]
        while todo:
            current = todo.pop()
            if current in seen:
                continue
            seen.add(current)
            if current in self.closed:
                continue
            info = await self.engine.query_path_info(current)
            if info is None:
                return
            todo.extend(ref.path for ref in info.info.references if ref.path != current)
            if outputs and current.endswith(".drv"):
                maps = await self.engine.query_derivation_output_maps([current])
                for output in maps.get(StorePath(path=current), {}).values():
                    if await self.engine.is_valid_path_uncached(output.path):
                        todo.append(output.path)
            deriver = info.info.deriver.path if info.info.deriver is not None else ""
            if derivers and deriver and await self.engine.is_valid_path_uncached(deriver):
                todo.append(deriver)
        self.alive |= seen
        self.closed |= seen

    async def _invalidate_path_checked(self, path: str) -> None:
        """``invalidatePathChecked`` (``local-store.cc:1357``): no valid referrer but itself, then invalidate."""
        if not await self.engine.is_valid_path_uncached(path):
            return

        def committed(referrers: set[str]) -> None:
            if not referrers:
                self.engine.invalidate_path_info_cache_for(path)

        if referrers := await self.engine.db.nix.invalidate_path_checked(path, committed):
            names = ", ".join(f"'{referrer}'" for referrer in sorted(referrers, key=_base_name))
            raise PathInUse(f"cannot delete path '{magenta(path)}' because it is in use by {magenta(names)}")

    async def _delete_from_store(self, base_name: str, *, known: bool) -> None:
        """``deleteFromStore`` (``gc.cc:540``): delete one name of the store directory and count it."""
        layout = self.engine.layout
        path = f"{layout.store_dir}/{base_name}"
        real_path = layout.real_store_dir / base_name
        held: int | None = None
        if base_name.startswith("tmp-") and self.engine.keeps_files:
            held = await anyio.to_thread.run_sync(collect.lock_tmp_dir, real_path)
            if held is None:
                await self.report(Verbosity.DEBUG, f'skipping locked tempdir "{real_path}"')
                return
        try:
            if self.options.on_delete is None:
                await self.report(Verbosity.INFO, f"deleting '{path}'")
            self.results.paths.add(path)
            try:
                freed = await self.engine.delete_store_path(base_name, self.shared if self._frees_dying else None)
            except collect.DeleteError as exc:
                what = "store path" if known else "garbage in store directory"
                exc.with_trace(f"While deleting {what} {collect.path_fmt(real_path)}")
                raise
        finally:
            if held is not None:
                os.close(held)
        self.results.bytes_freed += freed
        if self.options.on_delete is not None:
            await self.options.on_delete(path, freed)
        if self.results.bytes_freed > self.options.max_freed:
            await self.report(Verbosity.INFO, f"deleted more than {self.options.max_freed} bytes; stopping")
            raise _LimitReached

    @property
    def _frees_dying(self) -> bool:
        return self.options.links is collect.LinksCleanup.DYING and self.engine.keeps_files

    async def _unlink_dying_links(self) -> None:
        """:attr:`LinksCleanup.DYING`: the ``.links`` entries of the deleted files that no store file shares any more.

        It runs after a failed or cancelled delete too, for the paths that went before it: an automatic
        collection never sweeps, so an entry it skips stays until a manual one. An entry it cannot read
        stays for the next sweep, so its failure fails nothing.
        """
        dying = {inode for inode, left in self.shared.items() if left == 1}
        self.shared.clear()
        if not dying:
            return
        links_dir = self.engine.layout.links_dir
        links = self.engine.db.links
        try:
            with anyio.CancelScope(shield=True):
                unlinked, entries = await self._unlink_dying(links_dir, dying)
            await self._say_unlinked(unlinked)
            rows = await links.count() if entries else None
            if rows is not None and rows < entries:
                # The rows Nix's optimiser, or a pynixd that delegated its writes, never wrote.
                await self.report(Verbosity.TALKATIVE, f"indexing {entries} links...")
                await anyio.to_thread.run_sync(links.record_all, collect.link_entries(links_dir))
        except OSError as exc:
            await self.report(Verbosity.ERROR, f"cannot free the links in {collect.path_fmt(links_dir)}: {exc}")

    async def _unlink_dying(self, links_dir: Path, dying: set[int]) -> tuple[list[str], int]:
        """The entries of *dying* the index names, then one listing for the rest.

        The names of the entries it unlinked, and the count of entries the listing saw: 0 when the index named every one.
        A listing costs 6.0 s cold for 3.5M entries on dynhetz, and an index lookup a stat per entry.
        """
        links = self.engine.db.links
        names = await links.named(dying)
        found = await anyio.to_thread.run_sync(collect.unlink_named, links_dir, names)
        await links.forget([*found.unlinked, *found.stale])
        unlinked = [name for _, name in found.unlinked]
        missed = (dying - names.keys()) | {inode for inode, _ in found.stale}
        if not missed:
            return unlinked, 0
        listed = await anyio.to_thread.run_sync(collect.unlink_unshared_links, links_dir, missed)
        await links.record(listed.kept)
        return unlinked + [link.name for link in listed.unlinked], listed.entries

    async def _say_unlinked(self, names: Iterable[str]) -> None:
        links_dir = str(self.engine.layout.links_dir)
        for count, name in enumerate(names):
            if count % _LINES_PER_TURN == 0:
                await checkpoint()
            await self.report(Verbosity.TALKATIVE, f'deleting unused link "{links_dir}/{name}"')

    async def _sweep_links(self) -> None:
        """The ``.links`` sweep (``gc.cc:896``): an entry with one link is no file's any more."""
        await self.report(Verbosity.INFO, "deleting unused links...")
        # A thread runs on after a cancel, and the lock with it, while the roots server is gone: every build waits.
        sweep = await anyio.to_thread.run_sync(
            collect.sweep_unused_links, self.engine.layout.links_dir, anyio.from_thread.check_cancelled
        )
        await self.engine.db.links.forget(sweep.gone)
        await self._say_unlinked(name for _, name in sweep.gone)
        await self.report(Verbosity.INFO, f"note: hard linking is currently saving {render_size(sweep.saving)}")


def _base_name(path: str) -> str:
    return path.rsplit("/", 1)[-1]


def _hash_part(path: str) -> str:
    return _base_name(path)[: collect.HASH_LEN]
