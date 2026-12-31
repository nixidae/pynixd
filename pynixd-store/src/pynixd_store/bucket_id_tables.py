"""The id of the bucket a catalog wrote: ``PynixdBucketId``. nixidae/nixidae#1923."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .database import Row, Session
    from .local_store_db import LocalStoreDB


@dataclass(frozen=True, slots=True)
class CatalogId:
    """The id a catalog holds, and whether the bucket's object held it once."""

    bucket_id: str
    written: bool


class BucketIdTables:
    def __init__(self, db: LocalStoreDB) -> None:
        self._db = db

    async def find(self) -> CatalogId | None:
        async with self._db.transaction() as session:
            row = await session.fetchone(session.sql.bucket_id.find)
        return None if row is None else CatalogId(bucket_id=str(row[0]), written=row[1] is not None)

    async def intend(self, bucket_id: str) -> CatalogId:
        """Propose *bucket_id*; the answer is the id the catalog holds, which another process may have decided."""

        async def write(session: Session) -> Row | None:
            await session.execute(session.sql.bucket_id.intend, {"bucket_id": bucket_id})
            return await session.fetchone(session.sql.bucket_id.find)

        row = await self._db.run_write("BucketIdTables.intend", write)
        if row is None:
            raise RuntimeError("PynixdBucketId has no row after its insert")
        return CatalogId(bucket_id=str(row[0]), written=row[1] is not None)

    async def written(self, bucket_id: str) -> None:
        await self._db.execute(self._db.sql.bucket_id.written, {"bucket_id": bucket_id, "at": int(time.time())})
