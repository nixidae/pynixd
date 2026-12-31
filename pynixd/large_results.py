"""Large results of this machine in the bucket of its pool, so that the next machine downloads them in place of a build.

The option ``bucket.publish_from`` of the plugin ``impure-cache`` turns it on. ``docs/design/cache-in-a-bucket.md``, "Large results".
``bucket.inputs_from`` adds the large inputs that no cache has. ``docs/design/inputs-in-the-bucket.md``.
"""

from __future__ import annotations

import contextlib
import math
import time
from typing import TYPE_CHECKING, Final

import anyio
import structlog

from nix_daemon_protocol.ids import StoreId
from pynixd_store.source import Pieces

from .config import ImpureCachePluginSpec, LocalSocketStoreSpec
from .exceptions import UpstreamsUnanswered, leaves
from .store.binary_cache import BinaryCacheStore
from .store.engine_store import write_router
from .store.transfer import referenced_first
from .unvouched import UnvouchedPaths
from .write_router import Signatures

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Collection
    from contextlib import AbstractAsyncContextManager

    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd_store.source import Source
    from pynixd_store.store_path import StorePath

    from .config import ImpureCacheBucketSpec
    from .context import PynixdContext
    from .store import Store
    from .store.binary_cache import StagedNar

    type Turn = Callable[[], Awaitable[None]]
    """Returns when no build runs on this machine."""
    type Step = Callable[[], AbstractAsyncContextManager[anyio.CancelScope]]
    """Goes around each piece of a publication, and gives the scope whose deadline each read moves."""

log = structlog.get_logger(__name__)

RESULTS: Final = StoreId("pool-results")
"""The store of ``results/`` in the bucket: a substituter of this machine, and what :class:`LargeResults` writes."""
POOL_STORE: Final = StoreId("pool-store")
"""The store of ``store/`` in the bucket, when it has a ``catalog``: a substituter of this machine, and what
:class:`~pynixd.pool_store_writer.PoolStoreWriter` writes."""
LIMIT_SECONDS: Final = 300.0
"""What a publication may take while a build waits for it."""
STALL_SECONDS: Final = 60.0
"""How long nothing may be read from the store. The last parts and the join in the bucket fall into it."""
INPUTS_LIMIT_SECONDS: Final = 60.0
"""What the inputs of one build may take, after its results, while the build waits. What is done by then stays."""
PAUSE_SECONDS: Final = 600.0
TOO_LONG: Final = "it took too long"
PAUSED: Final = f"an upload failed less than {PAUSE_SECONDS / 60:.0f} minutes before"
UPLOADS_AT_ONCE: Final = 4


def bucket_of_results(local: Store) -> ImpureCacheBucketSpec | None:
    """The bucket that takes the large results of *local*, or ``None``."""
    if not isinstance(local.spec, LocalSocketStoreSpec):
        return None
    for plugin in local.spec.derivation_plugins:
        if isinstance(plugin, ImpureCachePluginSpec) and plugin.bucket is not None and plugin.bucket.publish_from:
            return plugin.bucket
    return None


class Watched:
    """*source*, which moves the deadline of *stall* at each read."""

    def __init__(self, source: Source, stall: anyio.CancelScope) -> None:
        self._source = source
        self._stall = stall

    async def read(self, n: int) -> bytes:
        data = await self._source.read(n)
        if not self._stall.cancel_called:
            self._stall.deadline = anyio.current_time() + STALL_SECONDS
        return data

    async def skip(self, n: int) -> None:
        await self._source.skip(n)


def _at_once(stall: anyio.CancelScope) -> Step:
    """The steps of a publication that a build waits for. They share *stall*."""
    return lambda: contextlib.nullcontext(stall)


def _aside(turn: Turn) -> Step:
    """The steps of one that nobody waits for: each one waits for its *turn*, then has a *stall* of its own. The time that
    a build takes in between counts for none."""

    @contextlib.asynccontextmanager
    async def step() -> AsyncIterator[anyio.CancelScope]:
        await turn()
        with anyio.fail_after(STALL_SECONDS) as stall:
            yield stall
        if stall.cancel_called:
            # A read in a thread outlives the cancel, and `fail_after` raises only past the deadline.
            raise TimeoutError

    return step


async def any_is_large(local: Store, outputs: Collection[StorePath], least: int) -> bool:
    infos = [await local.query_path_info(path) for path in outputs]
    return any(info is not None and info.info.nar_size >= least for info in infos)


def why(error: BaseException) -> str:
    return TOO_LONG if isinstance(error, TimeoutError) else str(error) or type(error).__name__


class LargeResults:
    """Writes each result of at least *publish_from* bytes to the store :data:`RESULTS`, with what a machine needs to take it.

    No failure fails a build: its outputs are registered already.
    """

    def __init__(self, ctx: PynixdContext, publish_from: int, inputs_from: int | None = None) -> None:
        self._ctx = ctx
        self._publish_from = publish_from
        self._inputs_from = inputs_from
        self._closed_until = 0.0
        self._inputs_closed_until = 0.0
        # Two builds that end together often have the same inputs.
        self._inputs_lock = anyio.Lock()
        self._settled: set[StorePath] = set()
        """The inputs that need no question: a cache has them, or they are in :attr:`_left_out`."""
        self._left_out: set[StorePath] = set()
        """The inputs that nobody vouches for, and those that refer to one."""

    async def wants(self, outputs: set[StorePath], inputs: Collection[StorePath]) -> bool:
        """Whether a build that made *outputs* from *inputs* can leave something to write."""
        return (self._inputs_from is not None and bool(inputs)) or await self._any_is_large(outputs)

    async def publish(
        self, outputs: set[StorePath], say: Callable[[str], Awaitable[None]], turn: Turn | None = None
    ) -> None:
        """Write *outputs*, all of one build, when one of them is large; *say* takes a line for the log of the build.

        All: a machine that lacks one of them has to build. With *turn* no build waits for this one, and it goes aside
        for each that starts.
        """
        names = ", ".join(sorted(path.name for path in outputs))
        if time.monotonic() < self._closed_until:
            if turn is not None:
                await say(f"pynixd: {names} did not go into the bucket of the pool: {PAUSED}\n")
            return
        started = time.monotonic()
        sent: list[ValidPathInfo] | None = None
        reason = TOO_LONG
        try:
            if not await self._any_is_large(outputs):
                return
            if (cache := self._cache()) is None:
                # No pause: the cache opens by itself.
                await say(f"pynixd: {names} did not go into the bucket of the pool: this machine could not open it\n")
                return
            if turn is None:
                with anyio.move_on_after(LIMIT_SECONDS), anyio.move_on_after(STALL_SECONDS) as stall:
                    sent = await self._write(cache, outputs, _at_once(stall), say)
            else:
                sent = await self._write(cache, outputs, _aside(turn), say)
        except Exception as e:
            reason = why(e)
            log.warning("large_results_failed", paths=names, exc_info=True)
        if sent is None:
            self._closed_until = time.monotonic() + PAUSE_SECONDS
            log.warning("large_results_left_out", paths=names, reason=reason, pause_seconds=PAUSE_SECONDS)
            await say(f"pynixd: {names} did not go into the bucket of the pool: {reason}\n")
            return
        seconds = time.monotonic() - started
        if not sent:
            return
        size = sum(info.info.nar_size for info in sent)
        log.info("large_results_published", paths=names, count=len(sent), nar_bytes=size, seconds=round(seconds, 1))
        await say(
            f"pynixd: put {names} into the bucket of the pool ({len(sent)} paths, {size / 1e9:.1f} GB) in {seconds:.0f} s\n"
        )

    async def publish_inputs(
        self, inputs: Collection[StorePath], say: Callable[[str], Awaitable[None]], turn: Turn | None = None
    ) -> None:
        """Write what no cache has of the large ones among *inputs*, all that a build could read, and of what those refer to.
        *turn* is as for :meth:`publish`."""
        if self._inputs_from is None:
            return
        if time.monotonic() < self._inputs_closed_until:
            if turn is not None:
                await say(f"pynixd: no input went into the bucket of the pool: {PAUSED}\n")
            return
        started = time.monotonic()
        sent: list[ValidPathInfo] = []
        reason: str | None = TOO_LONG
        # The limit of the whole is enough while a build waits.
        step = _at_once(anyio.CancelScope()) if turn is None else _aside(turn)
        try:
            with anyio.move_on_after(INPUTS_LIMIT_SECONDS if turn is None else math.inf):
                async with self._inputs_lock:
                    wanted = await self._large_inputs(inputs, self._inputs_from)
                    if not wanted:
                        return
                    if (cache := self._cache()) is None:
                        # No pause: the cache opens by itself.
                        await say("pynixd: no input went into the bucket of the pool: this machine could not open it\n")
                        return
                    await self._write_inputs(cache, wanted, sent, step, say)
                reason = None
        except Exception as e:
            first = next(iter(leaves(e)), e)
            reason = why(first)
            log.warning("inputs_to_bucket_failed", exc_info=True)
        size = sum(info.info.nar_size for info in sent)
        seconds = time.monotonic() - started
        if sent:
            log.info("inputs_to_bucket", count=len(sent), nar_bytes=size, seconds=round(seconds, 1))
            await say(
                f"pynixd: put {len(sent)} inputs, {size / 1e9:.2f} GB, into the bucket of the pool in {seconds:.0f} s\n"
            )
        if reason is not None:
            self._inputs_closed_until = time.monotonic() + PAUSE_SECONDS
            log.warning("inputs_to_bucket_left_out", reason=reason, pause_seconds=PAUSE_SECONDS)
            await say(f"pynixd: not every input went into the bucket of the pool: {reason}\n")

    async def _large_inputs(self, inputs: Collection[StorePath], least: int) -> list[ValidPathInfo]:
        """The inputs to ask for: each large one and all that it refers to, references first, without the settled ones."""
        closure = {info.path: info for info in await self._ctx.local_store.query_closure_with_info(inputs)}
        # A settled one too: a time limit can settle a path, and not one that refers to it.
        todo = [info.path for info in closure.values() if info.info.nar_size >= least]
        wanted = set(todo)
        while todo:
            # Not `keys() - wanted` first: that is a set of the whole closure for each path.
            new = (closure[todo.pop()].info.references & closure.keys()) - wanted
            wanted |= new
            todo.extend(new)
        return referenced_first([info for path, info in closure.items() if path in wanted - self._settled])

    async def _write_inputs(
        self,
        cache: BinaryCacheStore,
        wanted: list[ValidPathInfo],
        sent: list[ValidPathInfo],
        step: Step,
        say: Callable[[str], Awaitable[None]],
    ) -> None:
        """Write those of *wanted*, references first, that somebody vouches for and no cache has; *sent* gets each one."""
        async with step():
            there = await self._in_a_cache(wanted)
        unvouched = await UnvouchedPaths(self._ctx.local_store).among({info.path for info in wanted})
        missing: list[ValidPathInfo] = []
        for info in wanted:
            path = info.path
            if path in there:
                self._settled.add(path)
            elif (
                path in unvouched or not (info.info.sigs or str(info.info.ca)) or info.info.references & self._left_out
            ):
                # Other machines take a path of the bucket without a signature, so this would vouch for it.
                self._left_out.add(path)
                self._settled.add(path)
            else:
                missing.append(info)
        if not missing:
            return
        size = sum(info.info.nar_size for info in missing)
        await say(
            f"pynixd: putting {len(missing)} inputs, {size / 1e9:.2f} GB, into the bucket of the pool for the next machine\n"
        )
        for info in missing:
            async with (
                step() as stall,
                Pieces(self._ctx.local_store.read_nar(info.path, info.info.nar_size)) as nar,
            ):
                await cache.publish(await cache.stage_nar(info, Watched(nar, stall)))
            sent.append(info)
            self._settled.add(info.path)

    async def _in_a_cache(self, infos: list[ValidPathInfo]) -> set[StorePath]:
        """Those of *infos* that this machine can substitute. :exc:`UpstreamsUnanswered` when a cache did not say so of one that no other has.

        Not :meth:`_missing`: its question takes a cache that failed for one that lacks the path.
        """
        if (scheduler := self._ctx.scheduler) is None:
            return set()
        queue = scheduler.substitution_queue
        router = write_router(self._ctx.local_store)
        there: set[StorePath] = set()
        silent: dict[StoreId, str] = {}

        async def ask(path: StorePath) -> None:
            found, unanswered = await queue.ask_every_cache(path.hash_part())
            for substituter, _, narinfo in found:
                if narinfo.path == path and (
                    substituter.trusted
                    or await router.signatures(narinfo.valid_path_info, {}) is not Signatures.UNTRUSTED
                ):
                    there.add(path)
                    return
            silent.update(unanswered)

        async with anyio.create_task_group() as tg:
            for info in infos:
                tg.start_soon(ask, info.path)
        if silent:
            raise UpstreamsUnanswered("; ".join(f"{store_id}: {why}" for store_id, why in sorted(silent.items())))
        return there

    async def _any_is_large(self, outputs: set[StorePath]) -> bool:
        return await any_is_large(self._ctx.local_store, outputs, self._publish_from)

    def _cache(self) -> BinaryCacheStore | None:
        cache = self._ctx.stores.get(RESULTS)
        if not isinstance(cache, BinaryCacheStore) or not cache.opened or not self._ctx.started(cache):
            return None
        return cache

    async def _write(
        self,
        cache: BinaryCacheStore,
        outputs: set[StorePath],
        step: Step,
        say: Callable[[str], Awaitable[None]],
    ) -> list[ValidPathInfo]:
        """The paths that it wrote: those of the closure of *outputs* that no cache of this machine has."""
        async with step():
            missing = await self._missing(await self._ctx.local_store.query_closure_with_info(outputs))
        if not missing:
            return []
        if unvouched := await UnvouchedPaths(self._ctx.local_store).among({info.path for info in missing}):
            # Other machines take a path of the bucket without a signature, so this would vouch for it.
            named = min(path.name for path in unvouched)
            await say(f"pynixd: nothing went into the bucket of the pool: nobody may sign {named}\n")
            return []
        size = sum(info.info.nar_size for info in missing)
        await say(f"pynixd: putting {len(missing)} paths, {size / 1e9:.1f} GB, into the bucket of the pool\n")
        staged = await self._stage(cache, missing, step)
        # A machine that reads one narinfo has to find those of the references.
        for info in missing:
            async with step():
                await cache.publish(staged[info.path])
        return missing

    async def _missing(self, closure: list[ValidPathInfo]) -> list[ValidPathInfo]:
        """The paths of *closure*, in its order, that this machine could not substitute. A machine takes a path only with all its references."""
        scheduler = self._ctx.scheduler
        if scheduler is None:
            return closure
        queue = scheduler.substitution_queue
        router = write_router(self._ctx.local_store)
        stores = tuple(queue.substituters())
        there: set[StorePath] = set()

        async def ask(path: StorePath) -> None:
            for candidate in await queue.get_substituters(path, stores):
                if (
                    candidate.substituter.trusted
                    or await router.signatures(candidate.path_info, {}) is not Signatures.UNTRUSTED
                ):
                    there.add(path)
                    return

        async with anyio.create_task_group() as tg:
            for info in closure:
                tg.start_soon(ask, info.path)
        return [info for info in closure if info.path not in there]

    async def _stage(
        self, cache: BinaryCacheStore, infos: list[ValidPathInfo], step: Step
    ) -> dict[StorePath, StagedNar]:
        """The NAR of each of *infos* in the bucket, where nobody sees it yet."""
        local = self._ctx.local_store
        slots = anyio.CapacityLimiter(UPLOADS_AT_ONCE)
        staged: dict[StorePath, StagedNar] = {}
        # Kept, not raised: the group would wrap it, and the log of the build gets its text.
        failed: list[Exception] = []

        async def stage(info: ValidPathInfo) -> None:
            async with slots:
                try:
                    async with step() as stall, Pieces(local.read_nar(info.path, info.info.nar_size)) as nar:
                        staged[info.path] = await cache.stage_nar(info, Watched(nar, stall))
                except Exception as e:
                    failed.append(e)
                    tg.cancel_scope.cancel()

        async with anyio.create_task_group() as tg:
            for info in infos:
                tg.start_soon(stage, info)
        if failed:
            raise failed[0]
        return staged
