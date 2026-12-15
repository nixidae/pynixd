"""Where a FUSE view reads store paths from: the narrow interface nixidae/nixidae#1846 asks of a store."""

from __future__ import annotations

from typing import TYPE_CHECKING, Final, Protocol

from pynixd_store.nar_info import parse_nar_info

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    import httpx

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
        """The bytes of the file *info*'s `URL` names, compressed as its `Compression` says."""
        ...


class HttpBinaryCache:
    """A binary cache over HTTP, as Nix's `HttpBinaryCacheStore` reads one."""

    def __init__(self, client: httpx.AsyncClient, url: str, store_dir: str = STORE_DIR) -> None:
        self._client = client
        self._url = url.rstrip("/")
        self.store_dir = store_dir

    async def _get(self, name: str) -> bytes | None:
        # httpx undoes the Content-Encoding (zstd for cache.nixos.org's `.ls`).
        response = await self._client.get(f"{self._url}/{name}")
        if response.status_code in {403, 404}:
            return None
        response.raise_for_status()
        return response.content

    async def nar_info(self, hash_part: str) -> NarInfo | None:
        name = f"{hash_part}.narinfo"
        text = await self._get(name)
        if text is None:
            return None
        return parse_nar_info(text.decode(errors="surrogateescape"), self.store_dir, f"{self._url}/{name}")

    async def listing(self, info: NarInfo) -> bytes | None:
        return await self._get(f"{info.path.hash_part()}.ls")

    async def nar(self, info: NarInfo) -> AsyncGenerator[bytes]:
        async with self._client.stream("GET", f"{self._url}/{info.url}") as response:
            response.raise_for_status()
            async for chunk in response.aiter_bytes():
                yield chunk
