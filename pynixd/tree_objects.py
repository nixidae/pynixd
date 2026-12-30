"""A bucket of S3 for the trees of ``impure-cache``: :class:`~pynixd_store.builder.tree_bucket.Bucket` over :class:`~pynixd.store.s3_bucket.S3Bucket`."""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING, Final, Literal

import aiohttp
import anyio

from pynixd_store import s3_url
from pynixd_store.builder.tree_bucket import TreeFault

from .exceptions import CacheFault
from .store.s3_bucket import S3Bucket

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator, Sequence

DELETES_AT_ONCE: Final = 32
NAME: Final = "the bucket of impure-cache"


class S3Trees:
    """The prefix that *url*, an ``s3://`` address, names. It holds nothing between two uses."""

    def __init__(self, url: str) -> None:
        self.address = s3_url.parse(url)
        self.name = self.address.bucket

    @contextlib.asynccontextmanager
    async def open(self) -> AsyncIterator[S3Objects]:
        at = self.address
        base = s3_url.https_url(
            at.bucket, at.key, region=at.region, scheme=at.scheme, endpoint=at.endpoint, style=at.style
        )
        async with aiohttp.ClientSession() as session:
            bucket = S3Bucket(
                base,
                key=at.key,
                region=s3_url.DEFAULT_REGION if at.region is None else at.region,
                profile=at.profile,
                label=NAME,
                session=lambda: session,
                chunk_size=0,
                parts_in_flight=1,
                key_write_interval=0,
            )
            await bucket.start()
            yield S3Objects(bucket)


class S3Objects:
    def __init__(self, bucket: S3Bucket) -> None:
        self._bucket = bucket

    async def read(self, name: str) -> bytes | None:
        with _as_tree_fault():
            status, content = await self._bucket.send("GET", name)
        if status == 404:
            return None
        if status != 200:
            raise TreeFault(f"GET {name}: HTTP {status}")
        return content

    async def write(self, name: str, content: bytes) -> None:
        with _as_tree_fault():
            await self._bucket.expect("PUT", name, content)

    async def delete_below(self, prefix: str) -> None:
        failed: list[TreeFault] = []
        slots = anyio.CapacityLimiter(DELETES_AT_ONCE)

        async def delete(name: str) -> None:
            async with slots:
                try:
                    with _as_tree_fault():
                        await self._bucket.delete(name)
                except TreeFault as e:
                    failed.append(e)

        with _as_tree_fault():
            names = [name async for name in self._bucket.names(prefix)]
        async with anyio.create_task_group() as tg:
            for name in names:
                tg.start_soon(delete, name)
        if failed:
            raise failed[0]

    async def links(self, method: Literal["GET", "PUT"], names: Sequence[str], seconds: int) -> list[str]:
        with _as_tree_fault():
            return await self._bucket.links(method, names, seconds)


@contextlib.contextmanager
def _as_tree_fault() -> Iterator[None]:
    try:
        yield
    except CacheFault as e:
        raise TreeFault(str(e)) from e
