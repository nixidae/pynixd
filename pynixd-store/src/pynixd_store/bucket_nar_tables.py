"""Where a bucket store keeps the NAR of each path, in the store database: ``PynixdBucketNar``. nixidae/nixidae#1845."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable

    from .local_store_db import LocalStoreDB


@dataclass(frozen=True, slots=True)
class BucketNar:
    """The object that holds a path's NAR, and the file the narinfo names: ``None`` until the object is stored."""

    url: str
    compression: str
    file_hash: str | None
    file_size: int | None


@dataclass(frozen=True, slots=True)
class HeldObject:
    """The NAR object of one path, and how many paths name it."""

    url: str
    file_size: int
    paths: int


class BucketNarTables:
    def __init__(self, db: LocalStoreDB) -> None:
        self._db = db

    async def intend(self, path: str, url: str, compression: str) -> None:
        async with self._db.transaction() as session:
            await session.execute(session.sql.bucket_nar.intend, {"path": path, "url": url, "compression": compression})

    async def stored(self, path: str, nar: BucketNar) -> None:
        """*path*'s row names *nar*, whose file is in the bucket now."""
        params = {
            "path": path,
            "url": nar.url,
            "compression": nar.compression,
            "file_hash": nar.file_hash,
            "file_size": nar.file_size,
        }
        async with self._db.transaction() as session:
            await session.execute(session.sql.bucket_nar.stored, params)

    async def find(self, path: str) -> BucketNar | None:
        async with self._db.transaction() as session:
            row = await session.fetchone(session.sql.bucket_nar.find, {"path": path})
        if row is None:
            return None
        return BucketNar(
            url=str(row[0]),
            compression=str(row[1]),
            file_hash=None if row[2] is None else str(row[2]),
            file_size=None if row[3] is None else int(row[3]),
        )

    async def stored_at(self, url: str) -> BucketNar | None:
        """A row whose object *url* is in the bucket, or ``None``."""
        async with self._db.transaction() as session:
            row = await session.fetchone(session.sql.bucket_nar.stored_at, {"url": url})
        if row is None:
            return None
        return BucketNar(url=url, compression=str(row[0]), file_hash=str(row[1]), file_size=int(row[2]))

    async def sharers(self, url: str, path: str) -> int:
        """How many rows of paths other than *path* name object *url*."""
        async with self._db.transaction() as session:
            row = await session.fetchone(session.sql.bucket_nar.sharers, {"url": url, "path": path})
        return 0 if row is None else int(row[0])

    async def forget(self, path: str) -> None:
        async with self._db.transaction() as session:
            await session.execute(session.sql.bucket_nar.forget, {"path": path})

    async def unfinished(self) -> list[tuple[str, str]]:
        """``(path, url)`` of each row whose path is not valid.

        No transaction, as :meth:`usage`: on sg1 this held the write lock for 5 s. A caller that acts on a row checks
        it again under the path's lock.
        """
        async with self._db.connection() as session:
            rows = await session.fetchall(session.sql.bucket_nar.unfinished)
        return [(str(row[0]), str(row[1])) for row in rows]

    async def usage(self) -> tuple[int, int]:
        """``(objects, bytes)`` the stored paths fill in the bucket: each NAR object once, and a narinfo per path.

        No transaction: it takes the write lock, and this reads every row (0.6 s for 300000) at each watermark poll.
        """
        async with self._db.connection() as session:
            row = await session.fetchone(session.sql.bucket_nar.usage)
        return (0, 0) if row is None else (int(row[0]), int(row[1]))

    async def holders(self, paths: Iterable[str]) -> dict[str, HeldObject]:
        """The stored object of each of *paths* that has one."""
        async with self._db.connection() as session:
            params = {"paths": session.sql.codec.path_set(paths)}
            rows = await session.fetchall(session.sql.bucket_nar.holders, params)
        return {str(row[0]): HeldObject(str(row[1]), int(row[2]), int(row[3])) for row in rows}

    async def used_logs(self, drvs: Iterable[str]) -> set[str]:
        """The derivations of *drvs* whose build log the store has a use for: valid, or the deriver of a valid path."""
        async with self._db.connection() as session:
            params = {"drvs": session.sql.codec.path_set(drvs)}
            rows = await session.fetchall(session.sql.bucket_nar.used_logs, params)
        return {str(row[0]) for row in rows}
