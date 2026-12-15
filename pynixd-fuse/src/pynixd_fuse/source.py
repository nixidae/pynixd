"""Where a FUSE view reads store paths from: the narrow interface nixidae/nixidae#1846 asks of a store.

`CacheSource` reads one of pynixd's binary-cache stores, so the view reads every cache pynixd substitutes from:
`http(s)://`, `s3://` (botocore's credentials, SigV4), `file://`.
"""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING, Final, Protocol

import anyio.to_thread

from pynixd.store import is_binary_cache
from pynixd.store_url import spec_for
from pynixd_store.nar_info import parse_nar_info

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator

    from pynixd.store.binary_cache import BinaryCacheStore
    from pynixd_store.nar_info import NarInfo

STORE_DIR: Final = "/nix/store"


class Source(Protocol):
    store_dir: str

    async def nar_info(self, hash_part: str) -> NarInfo | None:
        """The path's narinfo, unverified; `None` when the source does not hold it."""
        ...

    async def listing(self, info: NarInfo) -> bytes | None:
        """The path's NAR listing as JSON; `None` when the source publishes none."""
        ...

    def nar(self, info: NarInfo) -> AsyncGenerator[bytes]:
        """The path's NAR, uncompressed and unverified."""
        ...


class CacheSource:
    """*store*, a binary cache of pynixd's, as a `Source`."""

    def __init__(self, store: BinaryCacheStore) -> None:
        self._store = store
        self.store_dir = store.store_dir

    async def nar_info(self, hash_part: str) -> NarInfo | None:
        fetched = await self._store.fetch_narinfo(hash_part)
        if fetched is None:
            return None
        # The raw text again: the view reads pynixd-store's `NarInfo`, and pynixd's parse gives another type.
        return parse_nar_info(fetched[0], self.store_dir, f"{hash_part}.narinfo")

    async def listing(self, info: NarInfo) -> bytes | None:
        text = await self._store.get_listing(info.path.hash_part())
        return None if text is None else text.encode(errors="surrogateescape")

    async def nar(self, info: NarInfo) -> AsyncGenerator[bytes]:
        async with contextlib.aclosing(self._store.stream_object(info.url, info.compression)) as pieces:
            async for piece in pieces:
                yield piece


@contextlib.asynccontextmanager
async def open_cache(url: str) -> AsyncIterator[CacheSource]:
    """The binary cache at *url*, a substituter URL as Nix takes it, open for the block."""
    spec = spec_for(url)
    if spec is None:
        raise ValueError(f"pynixd opens no store for '{url}'")
    # Imports the store's module, which blocks.
    await anyio.to_thread.run_sync(spec.load_backend)
    store = spec.to_store(str(spec.store_id))
    if not is_binary_cache(store):
        raise ValueError(f"'{url}' is no binary cache")
    async with store:
        yield CacheSource(store)
