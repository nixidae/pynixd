"""Corrects a bucket store's database when a read finds that the bucket lost a NAR object (nixidae/nixidae#2042).

The database says which paths are valid, and a bucket can lose an object without it. The path then stayed valid, so no
client fetched it again, and each read of it failed. ``nix-store --verify`` finds such a path too, by a question per
object: this task asks only about a path that a read found gone.
"""

from __future__ import annotations

from functools import partial
from typing import TYPE_CHECKING, Final

import anyio
import structlog

from nix_daemon_protocol.store_path import StorePath
from pynixd_store.database import DatabaseError
from pynixd_store.errors import BucketFault

from . import metrics

if TYPE_CHECKING:
    from pynixd_store.bucket_content import BucketContent
    from pynixd_store.engine import StoreEngine

    from .substitution_queue import SubstitutionQueue

log = structlog.get_logger(__name__)

RETRY: Final = 30.0
"""The wait, in seconds, after a bucket or a database that did not answer."""

TRIES: Final = 10
"""The tries for one path. A bucket that answers 403 for an absent object never says that it is gone."""

DROP_TIMEOUT: Final = 120.0


class BucketLossWatch:
    """Takes what :attr:`BucketContent.lost_nars <pynixd_store.bucket_content.BucketContent.lost_nars>` collects.

    A lost path that no valid path refers to is made invalid, so the next client that wants it gets it from a
    substituter or a build. A path that others refer to may not become invalid: a substituter gives its object back,
    or the path stays as it is and the log says so.
    """

    def __init__(self, engine: StoreEngine, content: BucketContent, queue: SubstitutionQueue) -> None:
        self.engine = engine
        self.content = content
        self.queue = queue
        self._failed: dict[str, int] = {}

    async def run(self) -> None:
        while True:
            again = [path for path in sorted(await self.content.lost_nars.take()) if not await self._corrected(path)]
            if again:
                await anyio.sleep(RETRY)
                for path in again:
                    self.content.lost_nars.add(path)

    async def _corrected(self, path: str) -> bool:
        """:meth:`_correct`; ``False`` when it failed and *path* gets another try."""
        try:
            await self._correct(path)
        except Exception as error:  # noqa: BLE001 -- one path's failure is logged; raised, it would end the daemon
            failed = self._failed.pop(path, 0) + 1
            expected = isinstance(error, (BucketFault, DatabaseError))
            if failed >= TRIES:
                log.error("bucket_loss_given_up", path=path, tries=failed, error=str(error), exc_info=not expected)
                return True
            self._failed[path] = failed
            log.warning("bucket_loss_unhandled", path=path, retry=RETRY, error=str(error), exc_info=not expected)
            return False
        self._failed.pop(path, None)
        return True

    async def _correct(self, path: str) -> None:
        if not await self.engine.is_valid_path_uncached(path):
            # A collection or a try that stopped after it made the path invalid left the narinfo and the row.
            await self.content.finish(StorePath(path).name)
            return
        if not await self.content.is_lost(path):
            return
        referrers = {str(referrer) for referrer in await self.engine.query_referrers(path)} - {path}
        if not referrers:
            await self._drop(path)
            return
        result = await self.queue.substitute(StorePath(path), repair=True)
        if result.substituted:
            self._say(path, "restored")
            return
        metrics.BUCKET_LOST.labels(result="kept").inc()
        log.error(
            "bucket_object_lost",
            path=path,
            result="kept",
            referrers=len(referrers),
            first=min(referrers),
            error=result.error,
            detail="the path stays valid because others refer to it, and each read of it fails: "
            "`nix-store --verify --repair` tries to build it again",
        )

    async def _drop(self, path: str) -> None:
        # Shielded: a stop between the database and the bucket would leave a narinfo that names no object.
        with anyio.fail_after(DROP_TIMEOUT, shield=True):
            # A referrer that registers from here on makes the delete fail on its foreign key, and the next try sees it.
            dropped = await self.content.lost(path, partial(self.engine.invalidate_path, path))
            if dropped and path.endswith(".drv"):
                await self.engine.db.nix.forget_dead_drv_traces()
        if dropped:
            self._say(path, "dropped")

    @staticmethod
    def _say(path: str, result: str) -> None:
        metrics.BUCKET_LOST.labels(result=result).inc()
        log.warning("bucket_object_lost", path=path, result=result)
