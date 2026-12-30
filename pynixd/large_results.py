"""Large results of this machine in the bucket of its pool, so that the next machine downloads them in place of a build.

The option ``bucket.publish_from`` of the plugin ``impure-cache`` turns it on. ``docs/design/cache-in-a-bucket.md``, "Large results".
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Final

import anyio
import structlog

from nix_daemon_protocol.ids import StoreId
from pynixd_store.source import Pieces

from .config import ImpureCachePluginSpec, LocalSocketStoreSpec
from .store.binary_cache import BinaryCacheStore
from .store.engine_store import write_router
from .unvouched import UnvouchedPaths
from .write_router import Signatures

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd_store.source import Source
    from pynixd_store.store_path import StorePath

    from .config import ImpureCacheBucketSpec
    from .context import PynixdContext
    from .store import Store
    from .store.binary_cache import StagedNar

log = structlog.get_logger(__name__)

RESULTS: Final = StoreId("pool-results")
"""The store of ``results/`` in the bucket: a substituter of this machine, and what :class:`LargeResults` writes."""
LIMIT_SECONDS: Final = 300.0
"""What a publication may take. The build waits for it."""
STALL_SECONDS: Final = 60.0
"""How long nothing may be read from the store. The last parts and the join in the bucket fall into it."""
PAUSE_SECONDS: Final = 600.0
UPLOADS_AT_ONCE: Final = 4


def bucket_of_results(local: Store) -> ImpureCacheBucketSpec | None:
    """The bucket that takes the large results of *local*, or ``None``."""
    if not isinstance(local.spec, LocalSocketStoreSpec):
        return None
    for plugin in local.spec.derivation_plugins:
        if isinstance(plugin, ImpureCachePluginSpec) and plugin.bucket is not None and plugin.bucket.publish_from:
            return plugin.bucket
    return None


class _Watched:
    """*source*, which moves the deadline of *stall* at each read."""

    def __init__(self, source: Source, stall: anyio.CancelScope) -> None:
        self._source = source
        self._stall = stall

    async def read(self, n: int) -> bytes:
        data = await self._source.read(n)
        self._stall.deadline = anyio.current_time() + STALL_SECONDS
        return data

    async def skip(self, n: int) -> None:
        await self._source.skip(n)


class LargeResults:
    """Writes each result of at least *publish_from* bytes to the store :data:`RESULTS`, with what a machine needs to take it.

    No failure fails a build: its outputs are registered already.
    """

    def __init__(self, ctx: PynixdContext, publish_from: int) -> None:
        self._ctx = ctx
        self._publish_from = publish_from
        self._closed_until = 0.0

    async def publish(self, outputs: set[StorePath], say: Callable[[str], Awaitable[None]]) -> None:
        """Write *outputs*, all of one build, when one of them is large; *say* takes a line for the log of the build.

        All: a machine that lacks one of them has to build.
        """
        if time.monotonic() < self._closed_until:
            return
        names = ", ".join(sorted(path.name for path in outputs))
        started = time.monotonic()
        sent: list[ValidPathInfo] | None = None
        reason = "it took too long"
        try:
            if not await self._any_is_large(outputs):
                return
            if (cache := self._cache()) is None:
                # No pause: the cache opens by itself.
                await say(f"pynixd: {names} did not go into the bucket of the pool: this machine could not open it\n")
                return
            with anyio.move_on_after(LIMIT_SECONDS), anyio.move_on_after(STALL_SECONDS) as stall:
                sent = await self._write(cache, outputs, stall, say)
        except Exception as e:
            reason = str(e) or type(e).__name__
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

    async def _any_is_large(self, outputs: set[StorePath]) -> bool:
        infos = [await self._ctx.local_store.query_path_info(path) for path in outputs]
        return any(info is not None and info.info.nar_size >= self._publish_from for info in infos)

    def _cache(self) -> BinaryCacheStore | None:
        cache = self._ctx.stores.get(RESULTS)
        if not isinstance(cache, BinaryCacheStore) or not cache.opened or not self._ctx.started(cache):
            return None
        return cache

    async def _write(
        self,
        cache: BinaryCacheStore,
        outputs: set[StorePath],
        stall: anyio.CancelScope,
        say: Callable[[str], Awaitable[None]],
    ) -> list[ValidPathInfo]:
        """The paths that it wrote: those of the closure of *outputs* that no cache of this machine has."""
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
        staged = await self._stage(cache, missing, stall)
        # A machine that reads one narinfo has to find those of the references.
        for info in missing:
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
        self, cache: BinaryCacheStore, infos: list[ValidPathInfo], stall: anyio.CancelScope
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
                    async with Pieces(local.read_nar(info.path, info.info.nar_size)) as nar:
                        staged[info.path] = await cache.stage_nar(info, _Watched(nar, stall))
                except Exception as e:
                    failed.append(e)
                    tg.cancel_scope.cancel()

        async with anyio.create_task_group() as tg:
            for info in infos:
                tg.start_soon(stage, info)
        if failed:
            raise failed[0]
        return staged
