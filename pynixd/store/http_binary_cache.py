"""A binary cache over HTTP: Nix's ``HttpBinaryCacheStore``."""

from __future__ import annotations

import contextlib
import io
import random
from typing import TYPE_CHECKING, Any, Final
from urllib.parse import urljoin

import aiohttp
import anyio
import structlog
from yarl import URL

from pynixd_store.builder.settings import TransferSettings
from pynixd_store.transfer_retry import ErrorKind, http_error_kind, next_delay_ms, retry_after_ms
from pynixd_store.url import display_url

from ..config import HTTPBinaryCacheSpec
from ..cooldown import Cooldown
from ..exceptions import CacheFault, CacheUnopened, NarGone, StoreDirMismatch
from .binary_cache import BinaryCacheStore, default_cache_info, open_codec, parse_cache_info, pull, read_ahead

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Buffer, Callable, Mapping

    from ..config import S3BinaryCacheSpec
    from .binary_cache import NarInfo

log = structlog.get_logger(__name__)

_transfer = TransferSettings()
_rng: Final = random.Random()  # noqa: S311 -- jitter spreads retries; no secret


def configure_transfer(settings: TransferSettings) -> None:
    """Nix's ``fileTransferSettings``, read once from the daemon's nix.conf: one for every binary cache."""
    global _transfer  # noqa: PLW0603 -- Nix's settings are global too
    _transfer = settings


class _Refused(CacheFault):
    """A request the cache answered with a failure status, with what decides whether to ask again."""

    def __init__(self, message: str, status: int, body: str | None, retry_after: int | None) -> None:
        super().__init__(message, status)
        self.body = body
        self.retry_after = retry_after


async def _refusal(url: str, response: aiohttp.ClientResponse) -> _Refused:
    body = await response.text(errors="replace")
    after = response.headers.get("Retry-After")
    return _Refused(
        f"{display_url(url)}: HTTP {response.status}",
        response.status,
        body,
        None if after is None else retry_after_ms(after),
    )


async def _retrying[T](url: str, attempt: Callable[[], Awaitable[T]]) -> T:
    """*attempt*, asked again after a transient failure as ``maybeRetry`` (``filetransfer.cc:942``) does.

    NIX-DEVIATION (#27): Nix resumes a NAR with a ``Range`` request once bytes reached the sink. pynixd asks
    again only before the first byte: the decompressor and the reader hold what came. nixidae/nixidae#1700.
    """
    tries = 0
    while True:
        error: Exception
        try:
            return await attempt()
        except _Refused as e:
            status, body, after, error = e.status or 0, e.body, e.retry_after, e
        except (TimeoutError, aiohttp.ClientError, OSError) as e:
            status, body, after, error = 0, None, None, e
        tries += 1
        if http_error_kind(status, body) is not ErrorKind.TRANSIENT or tries >= _transfer.tries:
            raise error
        delay = next_delay_ms(_transfer, tries, status, after, _rng)
        log.warning(
            "http_cache_retry",
            url=display_url(url),
            error=str(error),
            delay_ms=delay,
            attempt=tries,
            tries=_transfer.tries,
        )
        await anyio.sleep(delay / 1000)


_HTTP_CHUNK_SIZE = 1024 * 1024
"""What one hop to the event loop takes of a NAR's body, and half of what aiohttp buffers before it stops reading.

aiohttp's default (:obj:`read_bufsize` 64 KiB) pauses the socket at 128 KiB, so a busy loop stalls the download too.
With 8 clients keeping the loop busy, the zstd toolchain came at 29.0 MB/s with 256 KiB and the default, and at
35.9 MB/s with this (``internal.tests.substitute-throughput``).
"""
# A stall, not a total: Nix bounds a transfer by `connect-timeout` and
# `stalled-download-timeout` (`filetransfer.hh:56`, `:66`), never its length.
# A total turns a slow narinfo read into "no substitute". nixidae/nixidae#1265.
_TRANSFER_TIMEOUT = aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=60)


class HTTPBinaryCacheStore(BinaryCacheStore):
    """Read-only Store backed by the Nix HTTP binary cache protocol."""

    def __init__(self, spec: HTTPBinaryCacheSpec | S3BinaryCacheSpec, url: str | None = None) -> None:
        """*url* is the cache's base URL, and an :class:`HTTPBinaryCacheSpec` gives its own."""
        super().__init__(spec)
        if url is None:
            if not isinstance(spec, HTTPBinaryCacheSpec):
                raise TypeError(f"{type(spec).__name__} names no URL of its own")
            url = spec.url
        self.url = _normalise_base_url(url)
        self.held_key = self.url
        self.max_concurrent = spec.max_concurrent
        self.health_window = spec.health_window
        self.drop_unopened = spec.drop_unopened
        self.opening = Cooldown()
        self._opened = True
        self._session: aiohttp.ClientSession | None = None
        self._semaphore: Any = None

    async def start(self, sync_paths: bool = True) -> None:
        """Initialise HTTP session, load nix-cache-info, and configure concurrency."""
        if self._started:
            return
        self._session = aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(limit=100, force_close=False),
            timeout=aiohttp.ClientTimeout(total=30),
            read_bufsize=_HTTP_CHUNK_SIZE,
        )
        try:
            info = await self._load_cache_info()
        except CacheUnopened as e:
            if self.drop_unopened:
                await self.close()
                raise
            # NIX-DEVIATION (#27): `getDefaultSubstituters` (`store-registration.cc:88`) drops a cache whose
            # `init` throws, and the next daemon worker opens it again, 30 s for a dead host.
            # `maybeDisable` (`http-binary-cache-store.cc:94`) waits 60 s, but only under `--fallback` and
            # only in one worker. pynixd keeps the configured cache out of every substituter list
            # (`opened`) while a `Cooldown` runs, opens it again after, and doubles the wait at each
            # failure. Measure how often a cache opens on the first try after its cooldown to reverse it.
            # nixidae/nixidae#1257.
            # structlog renders `exc_info` on a warning as a bare `True`, not as a traceback.
            log.warning(
                "http_cache_info_fetch_failed",
                store_id=self.store_id,
                url=display_url(self.url),
                error=str(e),
                retry_in=self.opening.failed(),
            )
            info = default_cache_info(self.priority, self.store_dir)
            self._opened = False
            if self._background.open:
                self._background.spawn(self._open_after_cooldown)
        self._take_cache_info(info)
        concurrency = self.max_concurrent
        if concurrency is None:
            concurrency = 100
        self._semaphore = anyio.Semaphore(concurrency)
        self._started = True

    @property
    def opened(self) -> bool:
        return self._opened

    async def _open_after_cooldown(self) -> None:
        while not self._opened:
            await anyio.sleep(self.opening.remaining)
            try:
                info = await self._load_cache_info()
            except CacheUnopened as e:
                log.warning(
                    "http_cache_info_fetch_failed",
                    store_id=self.store_id,
                    url=display_url(self.url),
                    error=str(e),
                    retry_in=self.opening.failed(),
                )
                continue
            except StoreDirMismatch:
                # Nix's refusal (`binary-cache-store.cc:58`) is final: the cache stays out.
                log.exception("http_cache_store_dir_mismatch", store_id=self.store_id, url=display_url(self.url))
                return
            self._take_cache_info(info)
            self.opening.succeeded()
            self._opened = True
            log.info("http_cache_opened", store_id=self.store_id, url=display_url(self.url))

    async def close(self) -> None:
        if self._session is not None:
            await self._session.close()
            self._session = None
        self._started = False

    def human_readable_uri(self) -> str:
        return self.url

    def nar_url(self, narinfo: NarInfo) -> str:
        """The cache URL, a slash, and the narinfo's URL, as Nix's ``getFile`` builds it.

        :func:`urljoin` followed an absolute or ``//host`` URL out of the cache.
        nixidae/nixidae#1008.
        """
        return self.object_url(narinfo.url)

    def object_url(self, name: str) -> str:
        """The cache URL, a slash, and *name*: :meth:`nar_url` of a narinfo whose URL is *name*."""
        return f"{self.url.rstrip('/')}/{name.lstrip('/')}"

    def stream_nar(self, narinfo: NarInfo) -> AsyncGenerator[bytes]:
        return self.stream_object(narinfo.url, narinfo.compression)

    async def stream_object(self, url: str, compression: str) -> AsyncGenerator[bytes]:
        session = self._require_session()
        nar_url = self.object_url(url)

        async def opened() -> aiohttp.ClientResponse:
            response = await session.get(
                self._sent(nar_url),
                headers=await self._headers(nar_url),
                raise_for_status=False,
                timeout=_TRANSFER_TIMEOUT,
            )
            if response.status == 200:
                return response
            try:
                if response.status in (403, 404):
                    raise NarGone(
                        f"file '{url}' does not exist in binary cache '{display_url(self.url)}'", response.status
                    )
                raise await _refusal(nar_url, response)
            finally:
                response.release()

        response = await _retrying(nar_url, opened)
        async with response:
            if compression == "none":
                async for chunk in response.content.iter_chunked(_HTTP_CHUNK_SIZE):
                    yield chunk
                return
            codec = open_codec(compression, io.BufferedReader(_SocketReader(response.content), _HTTP_CHUNK_SIZE))
            async with contextlib.aclosing(read_ahead(pull(codec), self._background)) as pieces:
                async for piece in pieces:
                    yield piece

    async def _load_cache_info(self) -> dict[str, str]:
        """``nix-cache-info``, or :exc:`CacheUnopened` where ``BinaryCacheStore::init`` throws.

        A 404 throws too: ``init`` then writes the file (``binary-cache-store.cc:50``), and
        an upload to an HTTP cache fails as "does not appear to be a binary cache"
        (``http-binary-cache-store.cc:76``).
        """
        session = self._require_session()
        url = urljoin(self.url, "nix-cache-info")
        try:
            async with session.get(
                self._sent(url), headers=await self._headers(url), raise_for_status=False
            ) as response:
                if response.status == 404:
                    raise CacheUnopened(f"'{display_url(self.url)}' does not appear to be a binary cache")
                if response.status != 200:
                    raise CacheUnopened(f"{display_url(url)}: HTTP {response.status}")
                text = await response.text()
        except (TimeoutError, aiohttp.ClientError, OSError) as e:
            raise CacheUnopened(f"{display_url(url)}: {e!r}") from e
        return parse_cache_info(text, self.priority, self.store_dir)

    async def _get_file(self, name: str) -> str | None:
        session = self._require_session()
        url = urljoin(self.url, name)

        async def fetched() -> str | None:
            async with session.get(
                self._sent(url),
                headers=await self._headers(url),
                raise_for_status=False,
                timeout=_TRANSFER_TIMEOUT,
            ) as response:
                if response.status == 404:
                    return None
                if response.status != 200:
                    raise await _refusal(url, response)
                return await response.text()

        async with self._semaphore:
            try:
                return await _retrying(url, fetched)
            except (TimeoutError, aiohttp.ClientError, OSError) as ex:
                raise CacheFault(f"{display_url(url)}: {ex!r}") from ex

    def _sent(self, url: str) -> str | URL:
        """*url* as the request line carries it."""
        return url

    async def _headers(self, url: str) -> Mapping[str, str]:
        """The headers of a GET of *url*; a cache that signs its requests adds them here."""
        return {}

    def _require_session(self) -> aiohttp.ClientSession:
        if self._session is None:
            raise RuntimeError("HTTPBinaryCacheStore is not started")
        return self._session


class _SocketReader(io.RawIOBase):
    """A response body as a blocking file, for a codec on a worker thread."""

    def __init__(self, content: aiohttp.StreamReader) -> None:
        self._content = content

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: Buffer) -> int:
        view = memoryview(buffer)
        data = anyio.from_thread.run(self._content.read, len(view))
        view[: len(data)] = data
        return len(data)


def _normalise_base_url(url: str) -> str:
    stripped = url.strip()
    if not stripped:
        raise ValueError("HTTP binary cache URL must not be empty")
    if not stripped.endswith("/"):
        return f"{stripped}/"
    return stripped
