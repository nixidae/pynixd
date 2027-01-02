"""GC roots that a plugin names, and the collections that wait for them.

``docs/design/gc-root-sources.md`` says why it works like this.
"""

from __future__ import annotations

import os
import time
from collections import Counter
from itertools import batched
from typing import TYPE_CHECKING, Final

import anyio
import anyio.lowlevel
import anyio.to_thread
import structlog

from pynixd_store.roots import make_symlink
from pynixd_store.store_path import StorePath

from . import metrics
from .store.engine_store import EngineStore

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Iterable, Mapping
    from pathlib import Path

    from pynixd_store.engine import StoreEngine

    from .store import Store

log = structlog.get_logger(__name__)

PLUGIN_ROOTS: Final = "gcroots/pynixd-plugins"
"""Under the state directory. This module alone writes there, and removes what no plugin names."""
MAX_NAME_PART: Final = 255
LINK_MARK: Final = "="
"""Before the hash part in the name of a link. No part of a root's name starts with it: a root below the link of another
one would write into the store path behind that link."""
RELINK_SECONDS: Final = 300.0
"""Between two looks at the links: a full disk refused some, or the process before this one removed them while it still ran."""
PATHS_PER_HOLDER: Final = 5_000
"""To hold or let go of this many paths keeps the event loop busy for a few milliseconds."""


class RootSet:
    """The GC roots of one plugin. pynixd keeps each path and its closure.

    From its making until the first :meth:`replace`, no collection of the store deletes.
    """

    def __init__(self, engine: StoreEngine, name: str, plugin: str, *, writes_links: Callable[[], bool]) -> None:
        self.name = name
        self.store_dir = str(engine.layout.store_dir)
        """Each path of :meth:`replace` starts with it."""
        self._engine = engine
        self._plugin = plugin
        self._writes_links = writes_links
        self._tree = engine.layout.state_dir / PLUGIN_ROOTS / name
        self._replacing = anyio.Lock()
        self._held: frozenset[str] = frozenset()
        self._holders: list[object] = []
        self._links: Mapping[str, str] = {}
        self._linked = True
        """Whether the last look found or wrote every link. A disk that refused one may have refused a temporary root."""
        self._wait = f"the GC roots '{name}', which the plugin {plugin} has not given since pynixd started"
        engine.gc_waits.add(self._wait)
        metrics.GC_ROOTS_WAITING.labels(plugin=plugin).set(1)

    async def replace(self, roots: Mapping[str, Collection[str]]) -> frozenset[str]:
        """Keep the paths of *roots* and no others: every root that counts now, as a name and its full store paths.

        A name has one part or more, with a ``/`` between two; :func:`check_name` has the rules. A path need not be in
        the store: pynixd keeps it from when it comes. :exc:`ValueError` for a bad name or path, and the roots before
        stay.

        The answer is the names whose links are not all on the disk. pynixd keeps their paths until it ends, and not
        after it.

        Call it only with an answer that is complete: what it does not name can go at once.
        """
        entries = [(name, tuple(paths)) for name, paths in roots.items()]
        # In the order of the calls: a slow older answer must not come after a newer one, and let its paths go.
        async with self._replacing:
            links, paths = await anyio.to_thread.run_sync(_read, entries, self.store_dir)
            await self._hold(paths)
            # Before the links: a full disk refuses them, and a collection is what makes space.
            self._engine.gc_waits.discard(self._wait)
            metrics.GC_ROOTS_WAITING.labels(plugin=self._plugin).set(0)
            self._links = links
            unlinked = await self._sync()
            metrics.GC_ROOTS_PATHS.labels(plugin=self._plugin).set(len(paths))
            metrics.GC_ROOTS_REPLACED.labels(plugin=self._plugin).set(time.time())
            return unlinked

    async def relink(self) -> None:
        """Write again each link that is not there."""
        async with self._replacing:
            if not self._linked:
                await self._hold(self._held)
            await self._sync()

    async def _sync(self) -> frozenset[str]:
        """Make the links right; the names of the roots that lack one."""
        sync = sync_links if self._writes_links() else right_links
        linked = await anyio.to_thread.run_sync(sync, self._tree, self._links)
        self._linked = len(linked) == len(self._links)
        return frozenset(link.rpartition("/")[0] for link in self._links.keys() - linked)

    async def missing(self, paths: Collection[str] | None = None) -> frozenset[str]:
        """Those of *paths* that are not in the store; by default, of all that the last :meth:`replace` named."""
        asked = self._held if paths is None else frozenset(paths)
        return asked - {str(path) for path in await self._engine.query_valid_paths(asked)}

    async def let_go(self) -> None:
        """Hold nothing in memory any more and end the wait, at the end of the server. The links stay for the next
        start."""
        self._engine.gc_waits.discard(self._wait)
        metrics.GC_ROOTS_WAITING.labels(plugin=self._plugin).set(0)
        holders, self._holders, self._held = self._holders, [], frozenset()
        await self._let_go(holders)

    async def _hold(self, paths: frozenset[str]) -> None:
        """Hold *paths* as open sessions do, and then let go of what the call before held."""
        if paths == self._held and self._linked:
            return
        holders: list[object] = []
        try:
            for some in batched(paths, PATHS_PER_HOLDER, strict=False):
                holders.append(object())
                await self._engine.asked.hold(some, holders[-1])
                await anyio.lowlevel.checkpoint()
        except BaseException:
            await self._let_go(holders)
            raise
        before, self._holders, self._held = self._holders, holders, paths
        await self._let_go(before)
        log.info("gc_roots_held", plugin=self._plugin, paths=len(paths))

    async def _let_go(self, holders: Iterable[object]) -> None:
        # Shielded: nobody else knows these holders, so what a cancellation left would be held until pynixd ends.
        with anyio.CancelScope(shield=True):
            for holder in holders:
                self._engine.asked.release(holder)
                await anyio.lowlevel.checkpoint()


def make_root_sets(
    plugins: Iterable[tuple[str, str]], store: Store, *, writes_links: Callable[[], bool]
) -> dict[str, RootSet]:
    """The roots of each of *plugins*, a plugin's name and the name of its roots, by the first.

    Make them before *store* serves. :exc:`ValueError` when the collections of *store* would not wait for them.
    """
    plugins = list(plugins)
    if not plugins:
        return {}
    twice = [name for name, count in Counter(name for _, name in plugins).items() if count > 1]
    if twice:
        raise ValueError(f"two of server_plugins have the same gc_roots: {', '.join(twice)}")
    if not isinstance(store, EngineStore) or store.engine.gc_elsewhere:
        raise ValueError(f"gc_roots in server_plugins needs a store that pynixd collects, and {store.store_id} is none")
    return {plugin: RootSet(store.engine, name, plugin, writes_links=writes_links) for plugin, name in plugins}


async def keep_links(sets: Collection[RootSet]) -> None:
    """Look at the links of *sets* from time to time, in the one process that they belong to."""
    while True:
        # Polled: nobody tells of a link that went, or of a disk that has space again.
        await anyio.sleep(RELINK_SECONDS)
        for roots in sets:
            await roots.relink()


def tell_others(state_dir: Path, names: Collection[str]) -> None:
    """Warn of the links whose plugin is not in the settings. Blocks on the file system.

    They stay: another pynixd on the same store can have that plugin.
    """
    try:
        trees = [
            tree for tree in (state_dir / PLUGIN_ROOTS).iterdir() if tree.name not in names and any(tree.iterdir())
        ]
    except OSError:
        return
    for tree in trees:
        log.warning(
            "gc_roots_without_plugin",
            links=str(tree),
            fix="they hold their paths until somebody removes this directory: no entry of server_plugins has this gc_roots",
        )


def check_name(name: str) -> None:
    """Refuse a name that no root can have. ``<namespace>/<name>`` of a Kubernetes object is always good."""
    for part in name.split("/"):
        if (
            part in {"", ".", ".."}
            or part.startswith(LINK_MARK)
            or "\0" in part
            or len(os.fsencode(part)) > MAX_NAME_PART
        ):
            raise ValueError(f"not a name of a GC root: {name!r}")


def _read(entries: Iterable[tuple[str, tuple[str, ...]]], store_dir: str) -> tuple[dict[str, str], frozenset[str]]:
    """Each link of *entries*, relative to the plugin's tree, with its store path; and all the paths.

    A link has the hash part alone as its name: a whole base name with the suffix of a link that is being written is
    longer than a file name may be.
    """
    links: dict[str, str] = {}
    named: set[str] = set()
    for name, paths in entries:
        check_name(name)
        for text in paths:
            path = StorePath.canonical_in_store(text, store_dir)
            named.add(str(path))
            first = link = f"{name}/{LINK_MARK}{path.hash_part()}"
            # Two paths can have one hash part: a typing error in the name of one must not cost the other.
            count = 1
            while links.setdefault(link, str(path)) != str(path):
                count += 1
                link = f"{first}{LINK_MARK}{count}"
    return links, frozenset(named)


def right_links(tree: Path, wanted: Mapping[str, str]) -> set[str]:
    """Those of *wanted* that *tree* has."""
    return {name for name, target in wanted.items() if _is_link(tree / name, target)}


def sync_links(tree: Path, wanted: Mapping[str, str]) -> set[str]:
    """Make *tree* hold *wanted*, and nothing else; the links that are right at the end.

    The new ones first, so a path that moves from one root to another always has a link. One that a full disk refuses
    keeps its old link. Blocks on the file system.
    """
    right: set[str] = set()
    refused: set[str] = set()
    failed: OSError | None = None
    for name, target in wanted.items():
        link = tree / name
        try:
            if not _is_link(link, target):
                make_symlink(str(link), target)
            right.add(name)
        except OSError as exc:
            refused.add(target)
            failed = exc
    if failed is not None:
        log.warning("gc_root_links_not_written", links=len(wanted) - len(right), error=str(failed))
    try:
        _remove_unwanted(tree, wanted, refused)
    except OSError as exc:
        # They hold more than somebody needs, until the next call.
        log.warning("gc_root_links_not_removed", error=str(exc))
    return right


def _is_link(link: Path, target: str) -> bool:
    try:
        return os.readlink(link) == target
    except OSError:  # no link, or one that went in between
        return False


def _remove_unwanted(tree: Path, wanted: Mapping[str, str], refused: Collection[str]) -> None:
    for directory, folders, files in tree.walk(top_down=False):
        for entry in (*files, *(name for name in folders if (directory / name).is_symlink())):
            link = directory / entry
            if str(link.relative_to(tree)) not in wanted and not (link.is_symlink() and os.readlink(link) in refused):
                link.unlink()
        if directory != tree and not any(directory.iterdir()):
            directory.rmdir()
