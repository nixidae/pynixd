"""Where a FUSE view reads store paths from: the narrow interface nixidae/nixidae#1846 asks of a store.

`CacheSource` reads one of pynixd's binary-cache stores, so the view reads every cache pynixd substitutes from:
`http(s)://`, `s3://` (botocore's credentials, SigV4), `file://`.
"""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING, Final, Protocol

import aiohttp
import anyio.to_thread

from pynixd.exceptions import CacheFault
from pynixd.store import is_binary_cache
from pynixd.store_url import spec_for
from pynixd_store.errors import BucketObjectDamaged, BucketObjectGone
from pynixd_store.nar_info import parse_nar_info

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Iterator

    from pynixd.store.binary_cache import BinaryCacheStore
    from pynixd_store.nar_info import NarInfo

STORE_DIR: Final = "/nix/store"


class SourceFault(Exception):
    """A read the source could not answer. *transient*: asking again can succeed, as Nix's `isTransientError`
    judges a transfer (connection errors, HTTP 408, 429, 5xx); *status* is the HTTP status, if one came."""

    def __init__(self, message: str, *, transient: bool, status: int | None = None) -> None:
        super().__init__(message)
        self.transient = transient
        self.status = status


class Source(Protocol):
    """Each read raises `SourceFault` when it fails; a miss is `None`, not a fault."""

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


@contextlib.contextmanager
def _faults() -> Iterator[None]:
    """pynixd's store errors as `SourceFault`."""
    try:
        yield
    except (BucketObjectGone, BucketObjectDamaged) as e:
        # An answer about the object, not a fault of the cache: asking again gets the same answer.
        raise SourceFault(str(e), transient=False) from e
    except CacheFault as e:
        raise SourceFault(str(e), transient=e.transient, status=e.status) from e
    except (aiohttp.ClientError, TimeoutError, ConnectionError) as e:
        # A transfer cut short after its status: `stream_object` passes these on.
        raise SourceFault(f"{type(e).__name__}: {e}", transient=True) from e


class CacheSource:
    """*store*, a binary cache of pynixd's, as a `Source`."""

    def __init__(self, store: BinaryCacheStore) -> None:
        self._store = store
        self.store_dir = store.store_dir

    async def nar_info(self, hash_part: str) -> NarInfo | None:
        with _faults():
            text = await self._store.read_narinfo(hash_part)
        if text is None:
            return None
        try:
            return parse_nar_info(text, self.store_dir, f"{hash_part}.narinfo")
        except ValueError as e:
            raise SourceFault(str(e), transient=False) from e

    async def listing(self, info: NarInfo) -> bytes | None:
        with _faults():
            text = await self._store.get_listing(info.path.hash_part())
        return None if text is None else text.encode(errors="surrogateescape")

    async def nar(self, info: NarInfo) -> AsyncGenerator[bytes]:
        with _faults():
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
