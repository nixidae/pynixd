"""A binary cache in an S3 bucket: Nix's :class:`S3BinaryCacheStore`, HTTP with an AWS SigV4 signature on each request.

Nix 2.35 reads S3 as plain HTTP through curl (``CURLOPT_AWS_SIGV4``, ``filetransfer.cc:728``) and resolves the
credentials through aws-crt (``aws-creds.cc``). Here an :class:`S3Bucket` resolves them, signs and sends.

With a ``secret_key`` the store also takes writes (:meth:`BinaryCacheStore.stage`, :meth:`publish`): the cold tier of
nixidae/nixidae#1417. So does :class:`PoolResultsStore`, without a key.
"""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING, Final, final
from urllib.parse import urljoin

import anyio
import structlog
from botocore.exceptions import BotoCoreError
from botocore.session import Session

from pynixd_store.s3_url import DEFAULT_REGION
from pynixd_store.url import display_url

from ..exceptions import CacheFault, CacheUnopened, NarGone
from .binary_cache import CacheWrites, parse_cache_info
from .http_binary_cache import HTTPBinaryCacheStore
from .s3_bucket import S3Bucket, sent_url, write_interval
from .s3_upload import CACHE_INFO_TYPE, cache_info_text

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Mapping

    from yarl import URL

    from pynixd_store.bucket_content import Listed
    from pynixd_store.builder.spec import AwsCredentials
    from pynixd_store.source import Source

    from ..cold_losses import LossLog
    from ..config import NarCompression, S3BinaryCacheSpec
    from .binary_cache import NarInfo
    from .s3_upload import FileDigest

log = structlog.get_logger(__name__)

RESULTS_QUESTION_SECONDS: Final = 10.0
"""How long :class:`PoolResultsStore` may take for a small file."""
ROLE_SECONDS: Final = 20.0
"""How long a start waits for the credentials of a machine that has just booted."""
ROLE_INTERVAL: Final = 2.0


def resolve_aws_credentials(profile: str | None) -> AwsCredentials | None:
    """``getCredentials`` (``aws-creds.cc``) for a ``builtin:fetchurl`` of ``s3://``: botocore's chain for *profile*.

    ``None`` when the chain finds none or fails: Nix's parent drops the error (``derivation-builder.cc:638``). Blocks.
    """
    try:
        credentials = Session(profile=profile).get_credentials()
        frozen = None if credentials is None else credentials.get_frozen_credentials()
    except BotoCoreError as e:
        log.debug("s3_fetch_credentials_failed", profile=profile, error=str(e))
        return None
    if frozen is None:
        return None
    return {"access_key_id": frozen.access_key, "secret_access_key": frozen.secret_key, "session_token": frozen.token}


class S3BinaryCacheStore(HTTPBinaryCacheStore):
    """Store over an ``s3://`` binary cache; it uploads when its spec names a ``secret_key``."""

    def __new__(cls, spec: S3BinaryCacheSpec) -> S3BinaryCacheStore:
        """:class:`WritableS3BinaryCacheStore` when the spec names a ``secret_key``, as ``pathlib.Path()`` gives a :class:`PosixPath`."""
        target: type[S3BinaryCacheStore] = cls
        if cls is S3BinaryCacheStore and spec.writable:
            target = WritableS3BinaryCacheStore
        return object.__new__(target)

    def __init__(self, spec: S3BinaryCacheSpec) -> None:
        super().__init__(spec, spec.url())
        self.bucket = S3Bucket(
            self.url,
            key=spec.key,
            region=DEFAULT_REGION if spec.region is None else spec.region,
            profile=spec.profile,
            label=self.store_id,
            session=self._require_session,
            chunk_size=spec.multipart_chunk_size,
            parts_in_flight=spec.parts_in_flight,
            compression_threads=spec.compression_threads,
            key_write_interval=write_interval(self.url) if spec.key_write_interval is None else spec.key_write_interval,
        )
        self.ranges_in_flight = spec.ranges_in_flight
        self.secret_key_file = spec.secret_key
        self._writes = spec.writable
        self.compression = spec.compression
        self.gc_cold = spec.gc_cold
        self.gc_cold_verify = spec.gc_cold_verify
        self.losses: LossLog | None = None
        """Where a cold tier's 404s go, once something corrects its record from them."""
        if "." in spec.bucket and spec.addressing_style == "auto" and not spec.has_endpoint:
            log.warning("s3_dotted_bucket_takes_path_style", store_id=self.store_id, bucket=spec.bucket)

    @property
    def region(self) -> str:
        return self.bucket.region

    @property
    def profile(self) -> str | None:
        return self.bucket.profile

    @property
    def writable(self) -> bool:
        return self._writes

    async def start(self, sync_paths: bool = True) -> None:
        if not self._started:
            await self.bucket.start()
            await self._load_secret_key()
        await super().start(sync_paths)

    def _sent(self, url: str) -> URL:
        return sent_url(url)

    async def _headers(self, url: str, asked: Mapping[str, str] | None = None) -> Mapping[str, str]:
        if self.bucket.credentials is None:
            return asked or {}
        return await self.bucket.signed("GET", url, b"", asked)

    async def _load_cache_info(self) -> dict[str, str]:
        """A writable cache without ``nix-cache-info`` gets one, as ``BinaryCacheStore::init`` writes it."""
        if not self.writable or self.bucket.credentials is None:
            return await super()._load_cache_info()
        try:
            status, body = await self.bucket.send("GET", "nix-cache-info")
            if status == 404:
                text = cache_info_text(self.store_dir)
                await self.bucket.expect("PUT", "nix-cache-info", text.encode(), content_type=CACHE_INFO_TYPE)
                log.info("s3_cache_info_written", store_id=self.store_id, url=display_url(self.url))
                return parse_cache_info(text, self.priority, self.store_dir)
        except CacheFault as e:
            raise CacheUnopened(str(e)) from e
        if status != 200:
            raise CacheUnopened(f"{urljoin(self.url, 'nix-cache-info')}: HTTP {status}")
        return parse_cache_info(body.decode(), self.priority, self.store_dir)

    async def _get_file(self, name: str) -> str | None:
        text = await super()._get_file(name)
        if text is None and self.losses is not None and "/" not in name and name.endswith(".narinfo"):
            self.losses.missing(name.removesuffix(".narinfo"))
        return text

    async def stream_nar(self, narinfo: NarInfo) -> AsyncGenerator[bytes]:
        try:
            async with contextlib.aclosing(super().stream_nar(narinfo)) as chunks:
                async for chunk in chunks:
                    yield chunk
        except NarGone as e:
            if self.losses is not None and e.status == 404:
                self.losses.missing(narinfo.path.hash_part())
            raise

    async def _put_nar(self, name: str, source: Source, *, size: int, compression: NarCompression) -> FileDigest:
        return await self.bucket.upload(name, source, size=size, compression=compression)

    async def _put_file(self, name: str, data: bytes, *, content_type: str) -> None:
        await self.bucket.expect("PUT", name, data, content_type=content_type)

    async def _delete_file(self, name: str) -> bool:
        return await self.bucket.delete(name)

    def listing(self) -> AsyncGenerator[Listed]:
        return self.bucket.listing()

    async def _has_file(self, name: str) -> bool:
        """A HEAD of the object, never the narinfo cache."""
        return await self.bucket.exists(name)


@final
class WritableS3BinaryCacheStore(S3BinaryCacheStore, CacheWrites):
    """:class:`S3BinaryCacheStore` that takes writes: the spec names a ``secret_key``."""


@final
class PoolResultsStore(S3BinaryCacheStore, CacheWrites):
    """The large results of a pool's machines (:class:`~pynixd.config.PoolResultsSpec`), which only these machines write and read.

    Each question for a path waits for each substituter, and nothing needs this one: what it lacks is built. So it gets
    :data:`RESULTS_QUESTION_SECONDS` for an answer, and one failure closes it until its cooldown ends.
    """

    async def _load_cache_info(self) -> dict[str, str]:
        with anyio.move_on_after(ROLE_SECONDS):
            # Nothing tells when the role of a young machine is there, so this asks again.
            while self.bucket.credentials is None:
                await self.bucket.start()
                if self.bucket.credentials is None:
                    await anyio.sleep(ROLE_INTERVAL)
        if self.bucket.credentials is None:
            raise CacheUnopened(f"{self.store_id} has no AWS credentials")
        try:
            with anyio.fail_after(RESULTS_QUESTION_SECONDS):
                return await super()._load_cache_info()
        except TimeoutError as e:
            raise CacheUnopened(f"{self.store_id} did not answer") from e

    async def _get_file(self, name: str) -> str | None:
        try:
            with anyio.fail_after(RESULTS_QUESTION_SECONDS):
                return await super()._get_file(name)
        except TimeoutError as e:
            self._close_for_a_while("no answer")
            raise CacheFault(f"{self.store_id} did not answer for {name}") from e
        except CacheFault as e:
            self._close_for_a_while(str(e))
            raise

    def _close_for_a_while(self, why: str) -> None:
        if self._opened and self._background.open:
            self._opened = False
            log.warning("pool_results_closed", store_id=self.store_id, error=why, retry_in=self.opening.failed())
            self._background.spawn(self._open_after_cooldown)
