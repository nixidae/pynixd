"""Deletes the build logs of a bucket store that no path of it needs, after a copy to the cold tier.

A log is ``log/<name of the .drv>``, and the catalog does not name it, so no delete of a path takes it along. The
store has a use for a log while the ``.drv`` is valid, or a valid path has it as its deriver: ``nix log`` finds the log
of a path through its deriver. The listing of a :class:`BucketMeter` names the logs, those of paths that left long ago
too.
"""

from __future__ import annotations

import contextlib
import re
import time
from itertools import batched
from typing import TYPE_CHECKING, Final

import anyio
import structlog

from pynixd_store.bucket_gc import LOG_PREFIX
from pynixd_store.errors import BucketFault

from . import metrics

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable

    from pynixd_store.bucket_content import Listed
    from pynixd_store.bucket_gc import BucketMeter
    from pynixd_store.local_store_db import LocalStoreDB

    from .store.binary_cache import BinaryCacheStore

log = structlog.get_logger(__name__)

LOG_GRACE: Final = 24 * 3600.0
"""The seconds after its write that a log stays without a path: a build stores its log before its outputs are valid,
and somebody may want the log of a failed build whose ``.drv`` the store never had."""

STOP_AFTER_FAULTS: Final = 10
"""The faults that end a sweep: then a bucket is down or refuses, and the next listing starts again."""

_CONCURRENCY: Final = 8
_BATCH: Final = 100
"""The logs copied and deleted between two questions to the database."""
_ASKED_AT_ONCE: Final = 5000

_DRV_NAME = re.compile(r"[0-9a-z]{32}-[^/]+\.drv")


class BuildLogSweep:
    """One sweep of the logs in *bucket*, the bucket of the store at *db*. With an *archive*, no log goes that it lacks."""

    def __init__(
        self, bucket: BinaryCacheStore, db: LocalStoreDB, meter: BucketMeter, archive: BinaryCacheStore | None
    ) -> None:
        self.bucket = bucket
        self.db = db
        self.meter = meter
        self.archive = archive
        self._faults = 0

    async def run(self, logs: Iterable[Listed]) -> list[Listed]:
        """Delete the logs of *logs* that no path needs; the logs that stay. Raises :exc:`DatabaseError`."""
        left = {found.name: found for found in logs}
        listed = len(left)
        written_before = time.time() - LOG_GRACE
        old = [
            found
            for found in left.values()
            if found.modified < written_before and _DRV_NAME.fullmatch(found.name.removeprefix(LOG_PREFIX))
        ]
        unused: list[Listed] = []
        for asked in batched(old, _ASKED_AT_ONCE, strict=False):
            unused += await self._unused(asked)
        for batch in batched(unused, _BATCH, strict=False):
            copied = await self._each(batch, self._copy) if self.archive is not None else list(batch)
            # Asked again: a path that came back since, or a rebuild that wrote a new log, needs this one.
            for found in await self._each(await self._unused(copied), self._delete):
                del left[found.name]
            if self._faults >= STOP_AFTER_FAULTS:
                break
        if unused:
            log.info(
                "gc_build_logs_swept",
                store_id=self.bucket.store_id,
                logs=listed,
                unused=len(unused),
                deleted=listed - len(left),
                archive=None if self.archive is None else self.archive.store_id,
                faults=self._faults,
            )
        return list(left.values())

    async def _unused(self, logs: Iterable[Listed]) -> list[Listed]:
        drvs = {f"{self.bucket.store_dir}/{found.name.removeprefix(LOG_PREFIX)}": found for found in logs}
        used = await self.db.bucket_nar.used_logs(drvs) if drvs else set()
        return [found for drv, found in drvs.items() if drv not in used]

    async def _each(self, logs: Iterable[Listed], step: Callable[[Listed], Awaitable[None]]) -> list[Listed]:
        """The logs of *logs* that *step* did its work for. A fault costs its log, which the next sweep meets again."""
        done: list[Listed] = []
        limiter = anyio.CapacityLimiter(_CONCURRENCY)

        async def one(found: Listed) -> None:
            async with limiter:
                if self._faults >= STOP_AFTER_FAULTS:
                    return
                try:
                    await step(found)
                except BucketFault as fault:
                    self._faults += 1
                    log.warning("gc_build_log_kept", name=found.name, error=str(fault))
                else:
                    done.append(found)

        async with anyio.create_task_group() as tg:
            for found in logs:
                tg.start_soon(one, found)
        return done

    async def _copy(self, found: Listed) -> None:
        if self.archive is None:
            raise RuntimeError("a copy needs an archive")
        # Every fault keeps the log, "gone" too: S3 answers so for a log that these credentials may not read.
        async with contextlib.aclosing(self.bucket.stream_object(found.name, "none")) as pieces:
            text = b"".join([piece async for piece in pieces])
        if len(text) != found.size:
            raise BucketFault(f"{found.name} has {len(text)} bytes, and the listing said {found.size}")
        await self.archive.put_log(found.name.removeprefix(LOG_PREFIX), text)

    async def _delete(self, found: Listed) -> None:
        await self.bucket.delete_file(found.name)
        self.meter.deleted(found)
        metrics.GC_BUCKET_LOGS_DELETED.inc()
