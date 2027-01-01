"""A binary cache over HTTP: Nix's ``HttpBinaryCacheStore``."""

from __future__ import annotations

import contextlib
import io
import random
import re
import time
from collections import deque
from typing import TYPE_CHECKING, Any, Final, Protocol
from urllib.parse import urljoin

import aiohttp
import anyio
import structlog
from yarl import URL

from pynixd_store.builder.settings import TransferSettings
from pynixd_store.transfer_retry import ErrorKind, http_error_kind, next_delay_ms, retry_after_ms
from pynixd_store.url import display_url

from .. import ca_trust
from ..config import HTTPBinaryCacheSpec
from ..cooldown import Cooldown
from ..exceptions import CacheFault, CacheUnopened, NarGone, StoreDirMismatch
from .binary_cache import BinaryCacheStore, default_cache_info, open_codec, parse_cache_info, pull, read_ahead
from .ranges import RANGE_BYTES, RangedObject

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Buffer, Callable, Mapping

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
    A NAR in ranges (:mod:`.ranges`) gets each range again, as the reader sees only a whole one.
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

_SLOW_SECONDS: Final = 15
_SLOW_BYTES: Final = 15_000
"""A range that brings fewer bytes than this in :data:`_SLOW_SECONDS` is asked again. The packs of a build tree have the same limit."""
_STOP_SECONDS: Final = 30
"""How long a reader waits for the requests of its ranges to end."""

_CONTENT_RANGE: Final = re.compile(r"bytes (?P<first>[0-9]+)-(?P<last>[0-9]+)/(?P<total>[0-9]+)")
"""``Content-Range`` of a ``206``: the first and the last byte of the answer, and the size of the object.

Matches ``bytes 0-8388607/4300000000``; not ``bytes 0-8388607/*``, which tells no size."""


class _Body(Protocol):
    async def read(self, n: int, /) -> bytes: ...


def _checked_range(url: str, response: aiohttp.ClientResponse, at: int, size: int) -> tuple[int, str | None]:
    """The size and the ``ETag`` of the object, from a ``206`` that must hold *size* bytes at *at*, or all from there."""
    said = response.headers.get("Content-Range", "")
    found = _CONTENT_RANGE.fullmatch(said)
    if found is None or "Content-Encoding" in response.headers:
        raise CacheFault(f"{display_url(url)}: a range with no use: {said!r}", response.status)
    total = int(found["total"])
    if int(found["first"]) != at or int(found["last"]) != min(at + size, total) - 1:
        raise CacheFault(f"{display_url(url)}: {said!r} is not the range at {at}", response.status)
    return total, response.headers.get("ETag")


def _range_headers(at: int, size: int) -> dict[str, str]:
    # Without the second one aiohttp asks for gzip, and no one can decode the middle of that.
    return {"Range": f"bytes={at}-{at + size - 1}", "Accept-Encoding": "identity"}


async def _whole_range(content: aiohttp.StreamReader, size: int) -> deque[bytes]:
    """The *size* bytes of a range, in the pieces they came in: a join would hold the event loop."""
    pieces: deque[bytes] = deque()
    left = size
    while left > 0:
        due = left - min(left, _SLOW_BYTES)
        with anyio.fail_after(_SLOW_SECONDS):
            while left > due:
                piece = await content.readany()
                if not piece:
                    raise aiohttp.ClientPayloadError(f"a range ended {left} bytes early")
                pieces.append(piece)
                left -= len(piece)
    if left < 0:
        raise CacheFault(f"a range had {-left} bytes too many")
    return pieces


class HTTPBinaryCacheStore(BinaryCacheStore):
    """Read-only Store backed by the Nix HTTP binary cache protocol."""

    ranges_in_flight: int = 1
    """Ranges at once over the large NARs that the store reads. 1: each NAR is one request."""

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
        self._ranged = 0
        """The NARs that come in ranges now."""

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
        in_ranges = self.ranges_in_flight > 1 and narinfo.file_size > RANGE_BYTES and self._background.open
        return self._stream(narinfo.url, narinfo.compression, in_ranges=in_ranges)

    def stream_object(self, url: str, compression: str) -> AsyncGenerator[bytes]:
        return self._stream(url, compression, in_ranges=False)

    async def _get(self, url: str, asked: Mapping[str, str]) -> aiohttp.ClientResponse:
        return await self._require_session().get(
            self._sent(url),
            headers=await self._headers(url, asked),
            raise_for_status=False,
            timeout=_TRANSFER_TIMEOUT,
            ssl=await ca_trust.context(),
        )

    async def _stream(self, url: str, compression: str, *, in_ranges: bool) -> AsyncGenerator[bytes]:
        nar_url = self.object_url(url)

        async def opened() -> aiohttp.ClientResponse:
            response = await self._get(nar_url, _range_headers(0, RANGE_BYTES) if in_ranges else {})
            if response.status == 200 or (in_ranges and response.status == 206):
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
        async with response, self._body(url, nar_url, response) as body:
            if compression == "none":
                while chunk := await body.read(_HTTP_CHUNK_SIZE):
                    yield chunk
                return
            codec = open_codec(compression, io.BufferedReader(_SocketReader(body), _HTTP_CHUNK_SIZE))
            async with contextlib.aclosing(read_ahead(pull(codec), self._background)) as pieces:
                async for piece in pieces:
                    yield piece

    @contextlib.asynccontextmanager
    async def _body(self, url: str, nar_url: str, first: aiohttp.ClientResponse) -> AsyncIterator[_Body]:
        """The body of the object that *first* is the answer for: *first*'s own, or all ranges when it has the first one."""
        if first.status != 206:
            yield first.content
            return
        total, etag = _checked_range(nar_url, first, 0, RANGE_BYTES)
        opened: aiohttp.ClientResponse | None = first

        async def fetch(at: int, size: int) -> deque[bytes]:
            async def once() -> deque[bytes]:
                nonlocal opened
                if at == 0 and opened is not None:
                    response, opened = opened, None
                else:
                    response = await self._later_range(url, nar_url, at, size)
                async with response:
                    if _checked_range(nar_url, response, at, size) != (total, etag):
                        raise CacheFault(f"{display_url(nar_url)} changed while it was read")
                    return await _whole_range(response.content, size)

            return await _retrying(nar_url, once)

        self._ranged += 1
        ranges = RangedObject(fetch, total, lambda: self.ranges_in_flight // self._ranged, self._background.owner)
        started = time.monotonic()
        scope = self._background.spawn(ranges.run, name="nar_ranges")
        try:
            yield ranges
            log.info(
                "nar_read_in_ranges",
                url=display_url(nar_url),
                bytes=total,
                seconds=round(time.monotonic() - started, 2),
                slowest_range=round(ranges.slowest, 2),
            )
        finally:
            self._ranged -= 1
            scope.cancel()
            with anyio.move_on_after(_STOP_SECONDS, shield=True):
                await ranges.ended.wait()

    async def _later_range(self, url: str, nar_url: str, at: int, size: int) -> aiohttp.ClientResponse:
        """The open ``206`` for *size* bytes at *at* of an object that has already answered once."""
        try:
            response = await self._get(nar_url, _range_headers(at, size))
        except CacheFault as e:
            # The signature failed: credentials that could not be refreshed now.
            raise _Refused(str(e), 0, None, None) from e
        if response.status == 206:
            return response
        try:
            if response.status == 200:
                raise CacheFault(f"{display_url(nar_url)}: the cache stopped to answer in ranges", 200)
            if response.status == 404:
                raise NarGone(f"file '{url}' does not exist in binary cache '{display_url(self.url)}'", 404)
            raise await _refusal(nar_url, response)
        finally:
            response.release()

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
                self._sent(url),
                headers=await self._headers(url),
                raise_for_status=False,
                ssl=await ca_trust.context(),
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
                ssl=await ca_trust.context(),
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

    async def _headers(self, url: str, asked: Mapping[str, str] | None = None) -> Mapping[str, str]:
        """The headers of a GET of *url*, *asked* among them; a cache that signs its requests adds its own here."""
        del url
        return asked or {}

    def _require_session(self) -> aiohttp.ClientSession:
        if self._session is None:
            raise RuntimeError("HTTPBinaryCacheStore is not started")
        return self._session


class _SocketReader(io.RawIOBase):
    """A response body as a blocking file, for a codec on a worker thread."""

    def __init__(self, content: _Body) -> None:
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
