"""What a collection reads of a bucket store's space: the catalog, against a capacity the operator gives.

A bucket has no ``statvfs``. S3 has no call for a bucket's size, and a quota shows only when it refuses a write. The
catalog names every NAR object with its size, so their sum is the usage, with what a :class:`BucketMeter` adds.
"""

from __future__ import annotations

import contextlib
import math
from collections import Counter
from typing import TYPE_CHECKING, Any, Final

import structlog

from .gc import GarbagePlanner
from .local_store_db import LocalStoreDB
from .sql.bucket_nar import OBJECT_BLOCK

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

    from .asked import AskedPaths
    from .bucket_content import Listed, NarBucket
    from .bucket_nar_tables import HeldObject
    from .store_layout import StoreLayout

log = structlog.get_logger(__name__)


LOG_PREFIX: Final = "log/"
"""Where a binary cache keeps build logs, each named by its derivation."""


def footprint(size: int) -> int:
    """What an object of *size* bytes counts for in the usage, as :attr:`BucketNarSql.usage` counts it."""
    return -(-size // OBJECT_BLOCK) * OBJECT_BLOCK


def take_objects(ordered: Iterable[str], held: Mapping[str, HeldObject], need: int) -> tuple[list[str], int]:
    """The leading paths whose deletes free *need* bytes of the bucket, and the bytes.

    Each path takes its narinfo. Paths with one NAR share its object, which goes with the last of them.
    """
    batch: list[str] = []
    named: Counter[str] = Counter()
    freed = 0
    for path in ordered:
        if freed >= need:
            break
        batch.append(path)
        nar = held.get(path)
        if nar is None:
            continue
        named[nar.url] += 1
        freed += OBJECT_BLOCK
        if named[nar.url] == nar.paths:
            freed += footprint(nar.file_size)
    return batch, freed


class BucketMeter:
    """The bytes in a bucket that its catalog does not name: build logs, and objects a crash or a lost catalog left.

    They count toward a quota as a NAR does, so the usage without them reads low. Only a listing finds them, one
    request per 1000 objects, so :meth:`measure` runs seldom and :attr:`strays` holds between runs.
    """

    def __init__(self, bucket: NarBucket) -> None:
        self._bucket = bucket
        self.strays = 0
        self.logs: list[Listed] = []
        """The build logs the last listing named."""

    async def measure(self, db: LocalStoreDB) -> int:
        """List the bucket and set :attr:`strays`. Raises :exc:`BucketFault`, and :attr:`strays` stands.

        Adds and deletes go on meanwhile. The larger catalog sum of the two around the listing is subtracted:
        strays that read low cost a later pass, and strays that read high delete paths for nothing.
        """
        _objects, before = await db.bucket_nar.usage()
        total = 0
        logs: list[Listed] = []
        async with contextlib.aclosing(self._bucket.listing()) as listing:
            async for found in listing:
                total += footprint(found.size)
                if found.name.startswith(LOG_PREFIX):
                    logs.append(found)
        _objects, after = await db.bucket_nar.usage()
        self.strays = max(0, total - max(before, after))
        self.logs = logs
        return self.strays

    def deleted(self, found: Listed) -> None:
        """Count *found*, a stray, out: it left the bucket after the listing."""
        self.strays = max(0, self.strays - footprint(found.size))


class BucketPlanner(GarbagePlanner):
    """:class:`GarbagePlanner` of a store whose paths are in a bucket of *capacity* bytes; ``None`` is no bound."""

    on_disk = False

    def __init__(
        self,
        layout: StoreLayout | None,
        db: Any,  # noqa: ANN401 -- as the base
        *,
        capacity: int | None,
        meter: BucketMeter,
        asked: AskedPaths | None = None,
    ) -> None:
        super().__init__(layout, db, asked=asked)
        self.capacity = capacity
        self.meter = meter

    def disk_usage(self) -> tuple[int, int] | None:
        """``None``: the disk under the store directory holds the catalog, and no path."""
        return None

    def device(self) -> int | None:
        return None

    async def usage(self) -> tuple[int, int] | None:
        if self.capacity is None or not isinstance(self.db, LocalStoreDB) or not self.db.active:
            return None
        try:
            _objects, used = await self.db.bucket_nar.usage()
        except Exception:
            log.warning("gc_bucket_usage_failed", exc_info=True)
            return None
        return used + self.meter.strays, self.capacity

    async def settled_usage(self) -> tuple[int, int] | None:
        """:meth:`usage`: a deleted object's row goes with it."""
        return await self.usage()

    async def take_to_free(
        self, ordered: Sequence[str], need: int, seconds: float = math.inf
    ) -> tuple[list[str], int] | None:
        """From the catalog, in one query: *seconds* bounds nothing."""
        del seconds
        return take_objects(ordered, await self.db.bucket_nar.holders(ordered), need)

    async def space_of(self, paths: Iterable[str]) -> int | None:
        """``None``: the delete answers the size of each object it removed."""
        del paths
        return None
