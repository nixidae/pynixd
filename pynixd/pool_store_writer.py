"""What a machine writes into the store that all machines of its pool share, after its builds.

The option ``bucket.catalog`` of the plugin ``impure-cache`` puts it in the place of :class:`~pynixd.large_results.LargeResults`.
``docs/design/shared-pool-store.md``, "The writer on the machine".
"""

from __future__ import annotations

import contextlib
import time
from dataclasses import dataclass, field
from functools import partial
from typing import TYPE_CHECKING, Final

import anyio
import anyio.lowlevel
import structlog

from nix_daemon_protocol.hash import parse_any_sha256
from pynixd_store.nar_check import AddError
from pynixd_store.shared_catalog import SharedCatalog
from pynixd_store.source import Pieces

from .exceptions import leaves
from .large_results import (
    PAUSE_SECONDS,
    PAUSED,
    POOL_STORE,
    RESULTS,
    STALL_SECONDS,
    TOO_LONG,
    Watched,
    any_is_large,
    why,
)
from .store.catalog_login import login
from .store.engine_store import write_router
from .store.pool_keeper import PoolKeeper, Round
from .store.s3_binary_cache import PoolResultsStore
from .store.shared_pool import SharedPoolStore
from .store.transfer import referenced_first
from .unvouched import UnvouchedPaths
from .write_router import Signatures

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Mapping, Sequence

    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd_store.register import Registration
    from pynixd_store.source import Source
    from pynixd_store.store_path import StorePath

    from .config import ImpureCacheBucketSpec, PoolCatalogSpec
    from .context import PynixdContext
    from .housekeeping import Note
    from .store.binary_cache import NarInfo
    from .store.engine_store import EngineStore

    type Conninfo = Callable[[], Awaitable[str]]

log = structlog.get_logger(__name__)

OF_THE_POOL: Final = frozenset({POOL_STORE, RESULTS})
ASKED_AT_ONCE: Final = 64
"""A slow answer of the pool's cache closes it for a while, and a closure can have thousands of paths."""
RESERVE_SECONDS: Final = 120.0
"""How long after its stop a round may still end the paths that it is at. Then it is cancelled."""
DAY_SECONDS: Final = 24 * 3600


@dataclass(slots=True)
class _Known:
    """What the caches say of some paths."""

    public: set[StorePath] = field(default_factory=set)
    """A cache that is not the pool's has them, in a form that this machine takes."""
    pool: dict[StorePath, set[bytes]] = field(default_factory=dict)
    """The hash of the NAR of each that the store has. Not `results/`: that takes a result with an unsigned input of a client."""
    silent: set[StorePath] = field(default_factory=set)
    """A public cache did not answer, and none that did has them."""


@dataclass(slots=True)
class _Roots:
    """The paths whose closures a round writes or touches, by the reason."""

    results: list[StorePath] = field(default_factory=list)
    used: list[StorePath] = field(default_factory=list)
    inputs: list[StorePath] = field(default_factory=list)

    def ordered(self) -> list[StorePath]:
        return list(dict.fromkeys([*self.results, *self.used, *self.inputs]))


class _LocalPaths:
    """The store of this machine: a :class:`~pynixd.store.shared_pool.PathSource`."""

    def __init__(self, local: EngineStore, unwanted: Callable[[StorePath], bool]) -> None:
        self._local = local
        self._unwanted = unwanted

    @contextlib.asynccontextmanager
    async def nar(self, info: ValidPathInfo) -> AsyncIterator[Source]:
        # Around the whole upload: the last parts and the join in the bucket fall into the time after the last read.
        with anyio.fail_after(STALL_SECONDS) as stall:
            async with Pieces(self._local.read_nar(info.path, info.info.nar_size)) as nar:
                yield _Wanted(Watched(nar, stall), partial(self._unwanted, info.path))

    async def registration(self, info: ValidPathInfo) -> Registration:
        return (await self._local.engine.prepare_registrations([info]))[0]


class _Wanted:
    """*source*, until nobody wants it. Its add then fails as with a damaged one, so it cleans up and gives its claim back."""

    def __init__(self, source: Source, unwanted: Callable[[], bool]) -> None:
        self._source = source
        self._unwanted = unwanted

    async def read(self, n: int) -> bytes:
        if self._unwanted():
            raise AddError("this machine ends, and its results go first")
        return await self._source.read(n)

    async def skip(self, n: int) -> None:
        await self._source.skip(n)


class PoolStoreWriter:
    """Does the housekeeping of one machine for the store below ``store/``. No failure fails a build: its answer went out before."""

    def __init__(
        self,
        ctx: PynixdContext,
        local: EngineStore,
        bucket: ImpureCacheBucketSpec,
        catalog: PoolCatalogSpec,
        *,
        conninfo: Conninfo | None = None,
    ) -> None:
        if bucket.publish_from is None:
            raise ValueError("a catalog needs publish_from")
        self._ctx = ctx
        self._local = local
        self._publish_from = bucket.publish_from
        self._inputs_from = bucket.inputs_from
        self._region = bucket.region
        self._catalog = catalog
        self._conninfo = conninfo
        self._keeper: PoolKeeper | None = None
        self.wait_for_limit: Callable[[float], Awaitable[None]] = anyio.sleep
        self._stopped = False
        """Holds until the round has ended: a build can begin and end between two looks."""
        self._ends = False
        self._closed_until = 0.0
        self._tidy = False
        """A build stopped the sweep or the collection of the last round."""
        self._refused: set[str] = set()
        """The roots that were left out and named."""
        self._public: set[StorePath] = set()
        """Large inputs that a public cache has. They need no second question."""

    def stop(self) -> None:
        """End the round that runs, after the paths that it is at."""
        self._stopped = True

    def machine_ends(self) -> None:
        """This machine goes soon: from here on only results go up."""
        self._ends = True

    async def work(self, notes: Sequence[Note], seconds: float) -> tuple[bool, list[str]]:
        """One round for all *notes*, which has *seconds*. Whether they are worked off, and what to tell the controller."""
        # Before the first wait: a build that begins from here on stops this round.
        self._stopped = False
        if time.monotonic() < self._closed_until:
            return True, [f"nothing went into the store of the pool: {PAUSED}"]
        done = Round()
        said: list[str] = []
        began = time.monotonic()
        reason: str | None = TOO_LONG
        timed_out = False

        async def stop_in_time() -> None:
            nonlocal timed_out
            await self.wait_for_limit(seconds)
            # After a build began, the limit counts from the end of that one.
            timed_out = not self._stopped
            self.stop()

        try:
            with anyio.move_on_after(seconds + RESERVE_SECONDS):
                async with anyio.create_task_group() as tg:
                    tg.start_soon(stop_in_time)
                    # Kept, not raised: the group would wrap it.
                    failed = await self._round(notes, done, said)
                    tg.cancel_scope.cancel()
                reason = None if failed is None else why(failed)
        finally:
            seconds_taken = time.monotonic() - began
            if sent := done.added.written:
                size = sum(info.info.nar_size for info in sent)
                log.info("pool_store_written", count=len(sent), nar_bytes=size, seconds=round(seconds_taken, 1))
                said.append(
                    f"put {len(sent)} paths, {size / 1e9:.2f} GB, into the store of the pool in {seconds_taken:.0f} s"
                )
        if done.swept:
            said.append(f"cleaned up {done.swept} unfinished adds or deletes in the store of the pool")
        if done.collected is not None and done.collected.paths:
            freed = done.collected.size_before - done.collected.size_after
            said.append(f"deleted {done.collected.paths} old paths, {freed / 1e9:.1f} GB, from the store of the pool")
        said += [f"the store of the pool was not tidied: {left}" for left in done.untidy]
        added = done.connected and not done.added.waiting
        if reason is TOO_LONG and added:
            said.append(f"the store of the pool was not tidied: {reason}")
        elif reason is not None:
            self._closed_until = time.monotonic() + PAUSE_SECONDS
            log.warning("pool_store_closed", reason=reason, pause_seconds=PAUSE_SECONDS)
            said.append(f"not all went into the store of the pool: {reason}")
        elif done.added.failed:
            path, reason = min(done.added.failed.items())
            said.append(f"{len(done.added.failed)} paths did not go into the store of the pool: {path[44:]}: {reason}")
        # A round that stopped for a build has the rest of its work before it. After the limit the machine ends, or a next build has it.
        again = self._stopped and not timed_out and reason is None
        self._tidy = again and done.connected
        if done.added.waiting and not again and reason is None:
            said.append(f"{len(done.added.waiting)} paths did not go into the store of the pool: {TOO_LONG}")
        return not again, said

    async def _round(self, notes: Sequence[Note], done: Round, said: list[str]) -> Exception | None:
        try:
            roots = await self._roots(notes, said)
            closures = await self._closures(roots, said)
            if not closures and not self._tidy:
                return None
            cache = self._ctx.stores.get(POOL_STORE)
            if not isinstance(cache, PoolResultsStore) or not cache.opened or not self._ctx.started(cache):
                # No pause: the cache opens by itself.
                said.append("nothing went into the store of the pool: this machine could not open it")
                return None
            keeper = self._keeper = self._keeper or self._open(cache)
            needed = {info.path for path in roots.results for info in closures.get(str(path), ())}
            source = _LocalPaths(self._local, lambda path: self._ends and path not in needed)
            await keeper.round(closures, source, done, tidy=self._tidy)
        except Exception as error:
            log.warning("pool_store_round_failed", exc_info=True)
            first = next(iter(leaves(error)), error)
            return first if isinstance(first, Exception) else error
        return None

    def _open(self, cache: PoolResultsStore) -> PoolKeeper:
        conninfo = self._conninfo or login(self._catalog, self._region, lambda: cache.bucket.credentials)
        store = SharedPoolStore(
            SharedCatalog(conninfo),
            cache.bucket,
            label=POOL_STORE,
            store_dir=str(self._local.engine.layout.store_dir),
            compression=cache.compression,
            positions=self._local.engine.hashes_self_reference_positions,
            building=lambda: self._stopped,
        )
        return PoolKeeper(store, capacity=self._catalog.capacity, keep_seconds=self._catalog.keep_days * DAY_SECONDS)

    # ── What goes in ────────────────────────────────────────────────

    async def _roots(self, notes: Sequence[Note], said: list[str]) -> _Roots:
        local = self._local
        roots = _Roots()
        for note in notes:
            if await any_is_large(local, note.outputs, self._publish_from):
                roots.results += sorted(note.outputs)
        if self._ends:
            return roots
        used = {path for note in notes for path in note.used}
        inputs = {path for note in notes for path in note.inputs}
        if self._inputs_from is None:
            used, inputs = used | inputs, set()
        least = self._inputs_from or self._publish_from
        # One question for both. A build that failed can name an input that never came here.
        valid = await local.query_valid_paths(used | inputs)
        held = {info.path: info for info in await local.query_closure_with_info(valid)}
        large = {path for path, info in held.items() if info.info.nar_size >= least} - {*roots.results, *self._public}
        known = await self._ask(large)
        self._public |= known.public
        of_inputs = _reached(inputs & valid, held)
        for path in sorted(large - known.public):
            if path in known.pool:
                roots.used.append(path)
            elif path in of_inputs and path not in known.silent:
                roots.inputs.append(path)
        if left := (known.silent & of_inputs) - known.pool.keys():
            said.append(
                f"{len(left)} inputs did not go into the store of the pool: a cache did not say whether it has them"
            )
        return roots

    async def _closures(self, roots: _Roots, said: list[str]) -> dict[str, list[ValidPathInfo]]:
        """Each root with its closure, references first. Without those that hold a path which nobody vouches for: the other machines
        take each path without a signature."""
        paths = roots.ordered()
        held = {info.path: info for info in await self._local.query_closure_with_info(paths)}
        refused = await UnvouchedPaths(self._local).among(held.keys())
        doubtful = {
            path: info
            for path, info in held.items()
            if path not in refused and not (info.info.ultimate or info.info.sigs or str(info.info.ca))
        }
        there = (await self._ask(doubtful)).pool
        refused |= {
            path
            for path, info in doubtful.items()
            if parse_any_sha256(str(info.info.nar_hash)) not in there.get(path, set())
        }
        closures: dict[str, list[ValidPathInfo]] = {}
        for path in paths:
            # Each one walks a closure of thousands of paths.
            await anyio.lowlevel.checkpoint()
            closure = _reached({path}, held)
            if bad := closure & refused:
                if str(path) not in self._refused:
                    self._refused.add(str(path))
                    said.append(
                        f"{path.name} did not go into the store of the pool: nobody vouches for {min(bad).name}"
                    )
            else:
                closures[str(path)] = referenced_first([held[each] for each in held if each in closure])
        return closures

    async def _ask(self, paths: Collection[StorePath]) -> _Known:
        """What each cache of this machine says of *paths*."""
        known = _Known()
        if (scheduler := self._ctx.scheduler) is None:
            return known
        queue = scheduler.substitution_queue
        router = write_router(self._local)

        async def taken(narinfo: NarInfo) -> bool:
            return await router.signatures(narinfo.valid_path_info, {}) is not Signatures.UNTRUSTED

        slots = anyio.CapacityLimiter(ASKED_AT_ONCE)

        async def ask(path: StorePath) -> None:
            async with slots:
                found, unanswered = await queue.ask_every_cache(path.hash_part())
            for substituter, _, narinfo in found:
                if narinfo.path != path:
                    continue
                if substituter.store_id == POOL_STORE:
                    known.pool.setdefault(path, set()).add(parse_any_sha256(str(narinfo.valid_path_info.info.nar_hash)))
                elif substituter.store_id != RESULTS and (substituter.trusted or await taken(narinfo)):
                    known.public.add(path)
            if path not in known.public and unanswered.keys() - OF_THE_POOL:
                known.silent.add(path)

        async with anyio.create_task_group() as tg:
            for path in paths:
                tg.start_soon(ask, path)
        return known


def _reached(paths: Collection[StorePath], held: Mapping[StorePath, ValidPathInfo]) -> set[StorePath]:
    """*paths* and all that they refer to."""
    found, todo = set(paths), list(paths)
    while todo:
        # Not `keys() - found` first: that is a set of the whole closure for each path.
        new = (held[todo.pop()].info.references & held.keys()) - found
        found |= new
        todo.extend(new)
    return found
