"""A binary cache in an S3 bucket: Nix's `S3BinaryCacheStore`, HTTP with an AWS SigV4 signature on each request.

Nix 2.35 reads S3 as plain HTTP through curl (`CURLOPT_AWS_SIGV4`, `filetransfer.cc:728`) and resolves the
credentials through aws-crt (`aws-creds.cc`). Here an `S3Bucket` resolves them, signs and sends.

With a `secret_key` the store also uploads (`upload`): the cold tier of nixidae/nixidae#1417.
"""

from __future__ import annotations

import contextlib
from dataclasses import dataclass
from typing import TYPE_CHECKING
from urllib.parse import urljoin

import anyio
import anyio.to_thread
import structlog
from botocore.exceptions import BotoCoreError
from botocore.session import Session

from nix_daemon_protocol.signature import Signature
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from pynixd_store.s3_url import DEFAULT_REGION
from pynixd_store.signing import PublicKey, SecretKey, check_signatures, sign_path_info
from pynixd_store.source import Pieces
from pynixd_store.url import display_url

from ..exceptions import CacheFault, CacheUnopened, PathGone
from .base import unmarked
from .binary_cache import parse_cache_info
from .http_binary_cache import HTTPBinaryCacheStore
from .s3_bucket import S3Bucket, sent_url
from .s3_upload import CACHE_INFO_TYPE, NARINFO_TYPE, FileDigest, Uploaded, cache_info_text, nar_object, narinfo_text

if TYPE_CHECKING:
    from collections.abc import Mapping

    from yarl import URL

    from nix_daemon_protocol.store_path import StorePath
    from pynixd_store.builder.spec import AwsCredentials

    from ..config import S3BinaryCacheSpec
    from .base import Store

log = structlog.get_logger(__name__)


@dataclass(frozen=True, slots=True)
class StagedNar:
    """A path whose NAR is in the bucket and whose narinfo is not: `stage` made it, `publish` commits it."""

    info: ValidPathInfo
    """Signed by the store's key."""
    url: str
    digest: FileDigest


def resolve_aws_credentials(profile: str | None) -> AwsCredentials | None:
    """`getCredentials` (`aws-creds.cc`) for a `builtin:fetchurl` of `s3://`: botocore's chain for *profile*.

    `None` when the chain finds none or fails: Nix's parent drops the error (`derivation-builder.cc:638`). Blocks.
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
    """Store over an `s3://` binary cache; it uploads when its spec names a `secret_key`."""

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
            key_write_interval=spec.key_write_interval,
        )
        self.secret_key_file = spec.secret_key
        self.compression = spec.compression
        self.gc_cold = spec.gc_cold
        self.gc_cold_verify = spec.gc_cold_verify
        self._secret_key: SecretKey | None = None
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
        return self.secret_key_file is not None

    @property
    def joins_every_client(self) -> bool:
        """The cold tier holds what the collector took from the local store, so every client reaches it."""
        return self.gc_cold

    def vouches_for(self, info: ValidPathInfo) -> bool:
        """NIX-DEVIATION (#27): `substitution-goal.cc:116` takes a substitute only under the client's
        `trusted-public-keys`. A cold tier's path is one pynixd signed and the collector deleted from the local
        store, so its own key admits it: a client that sends its own keys still gets back what the collector took.
        Without it that client rebuilds the path. Reverse it if the cold tier serves paths pynixd did not upload.
        """
        key = self._secret_key
        if not self.gc_cold or key is None:
            return False
        return check_signatures(info, {key.name: PublicKey(key.name, key.public_key_bytes)}, self.store_dir) > 0

    async def start(self, sync_paths: bool = True) -> None:
        if not self._started:
            await self.bucket.start()
            if self.secret_key_file is not None:
                self._secret_key = await anyio.to_thread.run_sync(SecretKey.from_file, self.secret_key_file)
        await super().start(sync_paths)

    def _sent(self, url: str) -> URL:
        return sent_url(url)

    async def _headers(self, url: str) -> Mapping[str, str]:
        if self.bucket.credentials is None:
            return {}
        return await self.bucket.signed("GET", url, b"")

    async def _load_cache_info(self) -> dict[str, str]:
        """A writable cache without `nix-cache-info` gets one, as `BinaryCacheStore::init` writes it."""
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

    async def upload(self, local: Store, path: StorePath) -> Uploaded:
        """Put *path* of *local* into the bucket, signed: the NAR first, the narinfo last, unless it is there.

        The narinfo is the commit: a client sees the path only once its NAR is whole. `UPLOADED` comes from the
        narinfo PUT's own answer, `PRESENT` from a HEAD of the bucket, never from the narinfo cache. Its
        references are the caller's to upload first. Raises `CacheFault` when the bucket refuses.
        """
        if await self.holds(path):
            log.debug("s3_upload_present", store_id=self.store_id, path=str(path))
            return Uploaded.PRESENT
        await self.publish(await self.stage(local, path))
        return Uploaded.UPLOADED

    async def stage(self, local: Store, path: StorePath) -> StagedNar:
        """Sign *path* of *local* and put its NAR in the bucket; no client sees it until `publish`.

        Raises `PathGone` when *local* no longer holds it, `CacheFault` when the bucket refuses.
        """
        key = self._secret_key
        if key is None:
            raise CacheFault(f"{self.store_id} has no secret_key, so it does not upload", status=403)
        # An upload reads a GC candidate: marking it would make it fresh again.
        with unmarked():
            info = await local.query_path_info(path)
        if info is None:
            raise PathGone(f"{path} is not valid in {local.store_id}")
        signature = Signature(sign_path_info(key, info))
        info = ValidPathInfo(path=path, info=info.info.model_copy(update={"sigs": {*info.info.sigs, signature}}))
        url = nar_object(info, self.compression)
        async with contextlib.aclosing(Pieces(local.read_nar(info.path, info.info.nar_size))) as nar:
            digest = await self.bucket.upload(url, nar, size=info.info.nar_size, compression=self.compression)
        return StagedNar(info=info, url=url, digest=digest)

    async def publish(self, staged: StagedNar) -> None:
        """Put the narinfo of *staged*: the commit. Its references are the caller's to publish first."""
        info, digest = staged.info, staged.digest
        text = narinfo_text(
            info, url=staged.url, compression=self.compression, file_hash=digest.nix32, file_size=digest.size
        )
        await self.bucket.expect("PUT", f"{info.path.hash_part()}.narinfo", text.encode(), content_type=NARINFO_TYPE)
        self.add_path_info(info)
        log.info(
            "s3_uploaded", store_id=self.store_id, path=str(info.path), nar_size=info.info.nar_size, size=digest.size
        )

    async def holds(self, path: StorePath) -> bool:
        """Whether the bucket has *path*'s narinfo now, asked with a HEAD; `CacheFault` when it cannot say."""
        return await self.bucket.exists(f"{path.hash_part()}.narinfo")
