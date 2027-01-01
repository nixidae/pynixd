"""One S3 bucket over HTTP: AWS SigV4 signatures, per-object write gates, multipart uploads, deletes and listings.

The transport alone, with no binary-cache rules: :class:`S3BinaryCacheStore` holds one, and so can any store whose objects
live in a bucket. botocore resolves the credentials and signs; aiohttp carries the request. nixidae/nixidae#1840.
"""

from __future__ import annotations

import contextlib
import functools
import math
import os
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final, NamedTuple
from urllib.parse import quote, urljoin, urlsplit, urlunsplit
from xml.etree import ElementTree

import aiohttp
import anyio
import anyio.to_thread
import structlog
from botocore.auth import S3SigV4Auth, S3SigV4QueryAuth
from botocore.awsrequest import AWSRequest
from botocore.exceptions import BotoCoreError, ClientError
from botocore.session import Session
from yarl import URL

from pynixd_store.source import CHUNK, Prefixed, read_up_to
from pynixd_store.url import display_url

from .. import ca_trust
from ..exceptions import CacheFault
from .s3_upload import (
    FAST_LEVEL,
    NAR_TYPE,
    FileDigest,
    Parts,
    complete_body,
    compressor,
    error_of,
    list_page,
    part_size,
    shrinks,
    upload_id,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Mapping, Sequence

    from anyio.streams.memory import MemoryObjectSendStream
    from botocore.credentials import Credentials

    from pynixd_store.bucket_content import Listed
    from pynixd_store.source import Source

    from ..config import NarCompression

log = structlog.get_logger(__name__)

_UPLOAD_TIMEOUT: Final = aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=300)
"""A stall, not a total. ``CompleteMultipartUpload`` answers only once the bucket joined the parts."""

_SMALL_TIMEOUT: Final = aiohttp.ClientTimeout(total=10)
"""For the small objects that several machines write, where a request without an answer must not hold the others up."""

_ABORT_TIMEOUT_S: Final = 30

_SIGNERS: Final = 16
"""Threads that make signatures, apart from the common pool. Each NAR on its way into the store holds two threads of that pool
while it waits for bytes, and in ranges the request for these bytes waits for its signature: 20 NARs would wait for ever."""

AGAIN_AFTER: Final = (0.5, 1.0)
"""The seconds before each further try of a write that failed for now."""

READ_AHEAD: Final = 2
"""The pieces that wait between the reader of a NAR and its compression."""

SAMPLE_BYTES: Final = 8 * CHUNK
"""What the level of the compression follows. A NAR of this size or less has no sample."""

THREADS_FROM: Final = 32 * CHUNK
"""The size of a NAR from which :attr:`S3BinaryCacheSpec.compression_threads` counts. Threads cost their start."""

_WRITES: Final = frozenset({"PUT", "POST", "DELETE"})
"""Methods that write the object they name; :meth:`expect` gates them by key."""

_GATES_KEPT: Final = 1024
"""Gates past this many are pruned of the idle ones whose interval has run out."""


class _Answer(NamedTuple):
    status: int
    body: bytes
    etag: str | None


class Version(NamedTuple):
    """What an object holds, and the ``ETag`` that names this version of it."""

    body: bytes
    etag: str


@dataclass
class _KeyGate:
    """The writes to one object, one at a time."""

    lock: anyio.Lock = field(default_factory=anyio.Lock)
    ready: float = -math.inf
    """The monotonic time from which the next write may start."""
    doubted: bool = False
    """The write that holds :attr:`lock` was answered, and an earlier request of it was not: that one can still arrive."""


R2_HOSTS: Final = ".r2.cloudflarestorage.com"
"""The end of every host name of R2's S3 API: the account is in front, maybe with a jurisdiction and the bucket."""

R2_WRITE_INTERVAL_S: Final = 1.0
"""R2 takes one write a second to an object (its limits page)."""

LATE_WRITE_S: Final = 1.0
"""From the start of a write that got no answer to the next write to its object. The server may still apply the first one, and
the last write applied stays."""


def write_interval(url: str) -> float:
    """The ``key_write_interval`` of a bucket at *url* whose configuration gives none."""
    return R2_WRITE_INTERVAL_S if (urlsplit(url).hostname or "").endswith(R2_HOSTS) else 0.0


def _canonical(url: str) -> str:
    """*url* with its path encoded as SigV4 canonicalises it: every byte but ``A-Za-z0-9-._~/``, an escape kept.

    botocore signs the path as it is given, and a server signs its own encoding of it. R2 answered 403 for the build
    trace of a derivation with ``+`` in its name (nixidae/nixidae#1589).
    """
    parts = urlsplit(url)
    return urlunsplit(parts._replace(path=quote(parts.path, safe="/~%")))


def sent_url(url: str) -> URL:
    """*url* as aiohttp must send it for its signature to hold."""
    # `encoded`: yarl decodes what it need not escape, and the signature covers the encoded path.
    return URL(_canonical(url), encoded=True)


_UNSIGNED_AUTO_HEADERS = ("Content-Type",)
"""aiohttp adds ``Content-Type: application/octet-stream`` to any request with a body, ``b""`` included, after
the signature is made. Ceph RGW answers such a request ``AccessDenied`` (measured on sg1, 2026-12-14: a GET of
``nix-cache-info`` 403, the same signature without the header 404); R2 and moto accept it. A content type the
caller names is in the signed headers and still goes."""


class S3Bucket:
    """The objects under *url*, the HTTP base of a prefix *key* in one bucket; names are relative to it."""

    def __init__(
        self,
        url: str,
        *,
        key: str,
        region: str,
        profile: str | None,
        label: str,
        session: Callable[[], aiohttp.ClientSession],
        chunk_size: int,
        parts_in_flight: int,
        key_write_interval: float,
        compression_threads: int = 0,
    ) -> None:
        self.url = url
        prefix = key.strip("/")
        self.prefix = f"{prefix}/" if prefix else ""
        """The key of every object starts with this; :meth:`names` strips it."""
        self.root = url.removesuffix(self.prefix)
        """The bucket's own URL, where ``ListObjectsV2`` is asked."""
        self.region = region
        self.profile = profile
        self.label = label
        """Names the bucket's owner in logs and errors."""
        self._session = session
        self.chunk_size = chunk_size
        self.parts_in_flight = parts_in_flight
        self.compression_threads = min(compression_threads, os.process_cpu_count() or 1)
        self._part_slots: anyio.CapacityLimiter | None = None
        self.key_write_interval = key_write_interval
        self._gates: dict[str, _KeyGate] = {}
        self.credentials: Credentials | None = None
        self._signers: anyio.CapacityLimiter | None = None

    async def start(self) -> None:
        # The chain may ask the instance metadata service, which blocks.
        self.credentials = await anyio.to_thread.run_sync(self.resolve_credentials, abandon_on_cancel=True)

    def resolve_credentials(self) -> Credentials | None:
        """botocore's chain for *profile*: environment, profile files, SSO, web identity, ECS, IMDS.

        Without credentials Nix warns and sends the request unsigned (``filetransfer.cc:1309``), so a public bucket
        still answers.
        """
        try:
            credentials = Session(profile=self.profile).get_credentials()
        except BotoCoreError as e:
            log.warning("s3_credentials_failed", store_id=self.label, profile=self.profile, error=str(e))
            return None
        if credentials is None:
            log.warning("s3_no_credentials", store_id=self.label, profile=self.profile)
        return credentials

    async def signed(
        self, method: str, url: str, body: bytes, headers: Mapping[str, str] | None = None
    ) -> dict[str, str]:
        """*headers* and the SigV4 headers for *method* on *url* with *body*.

        The payload is always hashed into the signature. botocore leaves an ``https`` request's payload
        unsigned unless told (:meth:`S3SigV4Auth._should_sha256_sign_payload`), so moto over ``http`` and R2 over
        ``https`` would take different branches; this way both take one.
        """
        credentials = self.credentials
        if credentials is None:
            raise CacheFault(f"{self.label} has no AWS credentials")

        def sign() -> dict[str, str]:
            # In a thread: a refreshable credential refreshes over the network, and the signature hashes
            # the whole body, a part of up to `multipart_chunk_size` bytes or more.
            request = AWSRequest(method=method, url=_canonical(url), data=body, headers=dict(headers or {}))
            request.context["payload_signing_enabled"] = True
            S3SigV4Auth(credentials.get_frozen_credentials(), "s3", self.region).add_auth(request)
            return dict(request.headers.items())

        if self._signers is None:
            self._signers = anyio.CapacityLimiter(_SIGNERS)
        try:
            return await anyio.to_thread.run_sync(sign, abandon_on_cancel=True, limiter=self._signers)
        except (BotoCoreError, ClientError) as e:
            raise CacheFault(f"{self.label} cannot refresh its AWS credentials: {e}") from e

    async def links(self, method: str, names: Sequence[str], seconds: int) -> list[str]:
        """An address for *method* on each of *names* that needs no credentials, for *seconds* or until those of the bucket end."""
        credentials = self.credentials
        if credentials is None:
            raise CacheFault(f"{self.label} has no AWS credentials")

        def sign() -> list[str]:
            signer = S3SigV4QueryAuth(credentials.get_frozen_credentials(), "s3", self.region, expires=seconds)
            requests = [AWSRequest(method=method, url=_canonical(urljoin(self.url, name))) for name in names]
            for request in requests:
                signer.add_auth(request)
            return [request.url for request in requests]

        try:
            return await anyio.to_thread.run_sync(sign, abandon_on_cancel=True)
        except (BotoCoreError, ClientError) as e:
            raise CacheFault(f"{self.label} cannot refresh its AWS credentials: {e}") from e

    async def send(
        self, method: str, name: str, body: bytes = b"", *, query: str = "", content_type: str | None = None
    ) -> tuple[int, bytes]:
        """One signed request on object *name*: the status and the body."""
        answer = await self._request(method, urljoin(self.url, name), body, query=query, content_type=content_type)
        return answer.status, answer.body

    async def _request(
        self,
        method: str,
        url: str,
        body: bytes = b"",
        *,
        query: str = "",
        content_type: str | None = None,
        condition: Mapping[str, str] | None = None,
        timeout: aiohttp.ClientTimeout = _UPLOAD_TIMEOUT,  # noqa: ASYNC109 -- aiohttp's own, for one request
    ) -> _Answer:
        """*query* is already encoded; yarl keeps a valid ``%XX`` as it is, so the signature covers the sent string.

        aiohttp sends a PUT or a DELETE again when a connection ends with no answer. The first one can then still arrive, which
        :attr:`_KeyGate.doubted` says to whoever holds the object.
        """
        gate = self._gates.get(url.removeprefix(self.url)) if method in _WRITES else None
        sent = 0

        async def count(request: aiohttp.ClientRequest, handler: aiohttp.ClientHandlerType) -> aiohttp.ClientResponse:
            nonlocal sent
            sent += 1
            if gate is not None and sent > 1:
                gate.doubted = True
            return await handler(request)

        url += f"?{query}" if query else ""
        headers = dict(condition or {})
        if content_type is not None:
            headers["Content-Type"] = content_type
        signed = await self.signed(method, url, body, headers)
        try:
            async with self._session().request(
                method,
                sent_url(url),
                data=body,
                headers=signed,
                skip_auto_headers=_UNSIGNED_AUTO_HEADERS,
                raise_for_status=False,
                timeout=timeout,
                middlewares=(count,),
                ssl=await ca_trust.context(),
            ) as response:
                return _Answer(response.status, await response.read(), response.headers.get("ETag"))
        except (TimeoutError, aiohttp.ClientError, OSError) as e:
            raise CacheFault(f"{method} {display_url(url)}: {e!r}") from e

    @contextlib.asynccontextmanager
    async def writing(self, name: str, *, part: bool = False) -> AsyncIterator[_KeyGate]:
        """Hold object *name* for one write: no other write to it until this one ends, and none starting within
        :attr:`key_write_interval` of this one's start, or within :data:`LATE_WRITE_S` when it got no answer.

        A *part* of an upload holds nothing when the interval is 0: S3 takes parts in any order, and one connection to it is
        slower than the disk. Writes of a whole object stay in order with any interval. A build log and a realisation have no
        other lock.
        """
        if part and not self.key_write_interval:
            yield _KeyGate()
            return
        if len(self._gates) > _GATES_KEPT:
            now = time.monotonic()
            for key, idle in list(self._gates.items()):
                if not idle.lock.locked() and idle.ready <= now:
                    del self._gates[key]
        gate = self._gates.setdefault(name, _KeyGate())
        async with gate.lock:
            # R2's limit is a rate, and nothing tells when a late write arrives: there is nothing to wait on but time.
            await anyio.sleep(max(0.0, gate.ready - time.monotonic()))
            started = time.monotonic()
            # For a body that raises or is cancelled: the request has no answer.
            gate.ready = started + max(self.key_write_interval, LATE_WRITE_S)
            gate.doubted = False
            yield gate
            if not gate.doubted:
                gate.ready = started + self.key_write_interval

    async def expect(
        self, method: str, name: str, body: bytes = b"", *, query: str = "", content_type: str | None = None
    ) -> bytes:
        """The body of a request that must answer 2xx with no S3 ``<Error>``; :exc:`CacheFault` otherwise.

        A ``PUT`` goes again after a failure that can pass: it writes the same object.
        """

        async def ask() -> bytes:
            async with self.writing(name) if method in _WRITES else contextlib.nullcontext():
                status, answer = await self.send(method, name, body, query=query, content_type=content_type)
            return self._checked(method, name, status, answer)

        return await self._again(ask) if method == "PUT" else await ask()

    async def _again[T](self, ask: Callable[[], Awaitable[T]], *, unanswered: bool = True) -> T:
        """*ask*, and again after a :attr:`~CacheFault.transient` fault. Without *unanswered* only when the bucket did answer."""
        for seconds in AGAIN_AFTER:
            try:
                return await ask()
            except CacheFault as e:
                if not e.transient or (e.status is None and not unanswered):
                    raise
                log.info("s3_write_again", store_id=self.label, error=str(e)[:300], after_seconds=seconds)
            await anyio.sleep(seconds)
        return await ask()

    def _checked(self, method: str, name: str, status: int, answer: bytes) -> bytes:
        error = error_of(answer)
        if not 200 <= status < 300 or error is not None:
            raise CacheFault(
                f"{method} {name} in '{self.label}': HTTP {status} {error or answer[:200]!r}",
                # A 200 with an `<Error>` body is how `CompleteMultipartUpload` reports an internal error,
                # which S3 documents as one to retry.
                status=status if not 200 <= status < 300 else 500,
            )
        return answer

    async def exists(self, name: str) -> bool:
        """Whether the bucket has object *name* now, asked with a HEAD; :exc:`CacheFault` when it cannot say."""
        status, _ = await self.send("HEAD", name)
        if status in (200, 404):
            return status == 200
        raise CacheFault(f"HEAD {name} in '{self.label}': HTTP {status}", status=status)

    async def delete(self, name: str) -> bool:
        """Remove object *name*. S3 answers 204 whether or not it was there; :exc:`CacheFault` when it refuses.

        ``False`` when it went twice (:meth:`_request`): the bucket did the second one, and the first can still arrive.
        """
        async with self.writing(name) as gate:
            answer = await self._request("DELETE", urljoin(self.url, name))
            twice = gate.doubted
        self._checked("DELETE", name, answer.status, answer.body)
        return not twice

    async def _small(
        self,
        method: str,
        name: str,
        body: bytes = b"",
        *,
        outcomes: frozenset[int],
        condition: Mapping[str, str] | None = None,
        content_type: str | None = None,
    ) -> _Answer:
        """A request on a small object, sent again after a failure that can pass. A status of *outcomes* is an answer, no failure."""

        async def ask() -> _Answer:
            async with self.writing(name) if method in _WRITES else contextlib.nullcontext():
                answer = await self._request(
                    method,
                    urljoin(self.url, name),
                    body,
                    content_type=content_type,
                    condition=condition,
                    timeout=_SMALL_TIMEOUT,
                )
            if answer.status in outcomes:
                return answer
            if answer.status == 409:
                # Another request on the object won. S3 documents it as one to send again.
                raise CacheFault(f"{method} {name} in '{self.label}': HTTP 409", status=503)
            self._checked(method, name, answer.status, answer.body)
            return answer

        return await self._again(ask)

    async def read(self, name: str) -> Version | None:
        """Object *name* and its version now, or ``None`` when the bucket has none."""
        answer = await self._small("GET", name, outcomes=frozenset({404}))
        if answer.status == 404:
            return None
        if answer.etag is None:
            raise CacheFault(f"GET {name} in '{self.label}' has no ETag")
        return Version(answer.body, answer.etag)

    async def put_new(self, name: str, body: bytes, *, content_type: str) -> bool:
        """Put object *name* unless the bucket has one, and whether it did.

        ``False`` can also mean this very request, sent twice after an answer that was lost: :meth:`read` tells.
        """
        answer = await self._small(
            "PUT",
            name,
            body,
            outcomes=frozenset({412}),
            condition={"If-None-Match": "*"},
            content_type=content_type,
        )
        return answer.status != 412

    async def replace(self, name: str, etag: str, body: bytes, *, content_type: str) -> bool:
        """Put object *name* in place of its version *etag*, and whether it did. ``False`` is as for :meth:`put_new`."""
        answer = await self._small(
            "PUT",
            name,
            body,
            outcomes=frozenset({404, 412}),
            condition={"If-Match": etag},
            content_type=content_type,
        )
        return answer.status not in (404, 412)

    async def delete_version(self, name: str, etag: str) -> None:
        """Remove object *name* if it is still the version *etag*. One that is gone, or another version, is no error."""
        await self._small("DELETE", name, outcomes=frozenset({404, 412}), condition={"If-Match": etag})

    async def remove(self, name: str) -> None:
        """:meth:`delete`, sent again after a failure that can pass."""
        await self._small("DELETE", name, outcomes=frozenset({404}))

    async def put(self, name: str, body: bytes, *, content_type: str) -> None:
        """Put the small object *name* in place of any other."""
        await self._small("PUT", name, body, outcomes=frozenset(), content_type=content_type)

    async def names(self, prefix: str = "", *, page_size: int | None = None) -> AsyncIterator[str]:
        """The name of every object whose name starts with *prefix*, in key order (:meth:`listing`)."""
        async with contextlib.aclosing(self.listing(prefix, page_size=page_size)) as objects:
            async for found in objects:
                yield found.name

    async def listing(self, prefix: str = "", *, page_size: int | None = None) -> AsyncGenerator[Listed]:
        """Every object whose name starts with *prefix*, a ``ListObjectsV2`` page at a time.

        *page_size* is ``max-keys``; ``None`` is the bucket's own, 1000 on S3 and R2.
        """
        token: str | None = None
        while True:
            query = f"list-type=2&prefix={quote(self.prefix + prefix, safe='')}"
            if page_size is not None:
                query = f"max-keys={page_size}&{query}"
            if token is not None:
                query = f"continuation-token={quote(token, safe='')}&{query}"
            status, answer, _ = await self._request("GET", self.root, query=query)
            page = self._checked("GET", f"?{query}", status, answer)
            try:
                keys, token = list_page(page)
            except (ValueError, ElementTree.ParseError) as e:
                raise CacheFault(f"'{self.label}' answered no listing: {page[:200]!r}") from e
            for found in keys:
                yield found._replace(name=found.name.removeprefix(self.prefix))
            if token is None:
                return

    def _slots(self) -> anyio.CapacityLimiter:
        if self._part_slots is None:
            self._part_slots = anyio.CapacityLimiter(self.parts_in_flight)
        return self._part_slots

    async def upload(self, name: str, source: Source, *, size: int, compression: NarCompression) -> FileDigest:
        """*source*, *size* bytes, compressed into object *name*: one PUT when it fits a part, else a multipart upload.

        Parts of different objects go up at once, up to :attr:`parts_in_flight` over the whole bucket; reading waits for a
        free slot. The parts of one object are writes to one object, so :meth:`writing` decides whether they overlap.
        The next piece is read while one compresses.
        """
        digest = FileDigest()
        if compression == "zstd" and size > SAMPLE_BYTES:
            sample, _ended = await read_up_to(source, SAMPLE_BYTES)
            source = Prefixed(sample, source)
            if not await anyio.to_thread.run_sync(shrinks, sample):
                squeeze = compressor(compression, level=FAST_LEVEL)
            else:
                squeeze = compressor(compression, threads=self.compression_threads if size >= THREADS_FROM else 0)
        else:
            squeeze = compressor(compression)
        parts = Parts(part_size(size, self.chunk_size))
        etags: dict[int, str] = {}
        multipart: str | None = None
        failed: list[Exception] = []
        slots = self._slots()
        rest = b""

        def take(chunk: bytes | None) -> list[bytes]:
            data = squeeze.flush() if chunk is None else squeeze.compress(chunk)
            digest.update(data)
            return parts.feed(data)

        try:
            async with anyio.create_task_group() as tg:
                # A failure is kept, not raised: the group would wrap it, and callers match `CacheFault` and
                # `PathGone` by class.
                async def put(upload: str, number: int, part: bytes, slot: object) -> None:
                    async def ask() -> str:
                        async with self.writing(name, part=True):
                            return await self.put_part(name, upload, number, part)

                    try:
                        etags[number] = await self._again(ask)
                    except Exception as e:
                        failed.append(e)
                        tg.cancel_scope.cancel()
                    finally:
                        slots.release_on_behalf_of(slot)

                async def send(part: bytes) -> None:
                    nonlocal multipart, sent
                    upload = multipart
                    if upload is None:
                        # A lost answer may name an upload that nobody would end.
                        created = await self._again(
                            lambda: self.expect("POST", name, query="uploads", content_type=NAR_TYPE), unanswered=False
                        )
                        upload = multipart = quote(upload_id(created), safe="")
                    sent += 1
                    slot = object()
                    await slots.acquire_on_behalf_of(slot)
                    tg.start_soon(put, upload, sent, part, slot)

                async def read(ahead: MemoryObjectSendStream[bytes]) -> None:
                    async with ahead:
                        try:
                            while chunk := await source.read(CHUNK):
                                try:
                                    await ahead.send(chunk)
                                except anyio.BrokenResourceError:
                                    return  # the loop below failed, and says why
                        except Exception as e:
                            # Before the stream ends: its end says that the NAR is whole.
                            failed.append(e)
                            tg.cancel_scope.cancel()

                sent = 0
                try:
                    ahead, chunks = anyio.create_memory_object_stream[bytes](READ_AHEAD)
                    tg.start_soon(read, ahead)
                    async with chunks:
                        async for chunk in chunks:
                            for part in await anyio.to_thread.run_sync(take, chunk):
                                await send(part)
                    for part in await anyio.to_thread.run_sync(take, None):
                        await send(part)
                    rest = parts.rest()
                    if multipart is not None and rest:
                        await send(rest)
                except Exception as e:
                    failed.append(e)
                    tg.cancel_scope.cancel()
            if failed:
                raise failed[0]
            if multipart is None:
                await self.expect("PUT", name, rest, content_type=NAR_TYPE)
                return digest
            await self.expect(
                "POST", name, complete_body([etags[n] for n in sorted(etags)]), query=f"uploadId={multipart}"
            )
        except BaseException as cause:
            if multipart is not None:
                # What ended the upload: a cancelled client, a failed part and a shutdown abort alike (#1926).
                why = {
                    "cause": type(cause).__name__,
                    "error": str(cause)[:300],
                    "cancelled": isinstance(cause, anyio.get_cancelled_exc_class()),
                }
                with anyio.CancelScope(shield=True), anyio.move_on_after(_ABORT_TIMEOUT_S):
                    try:
                        await self._again(functools.partial(self._abort, name, multipart))
                    except (CacheFault, RuntimeError):
                        # The bucket keeps the parts until its lifecycle rule ends the upload. RuntimeError: a
                        # shutdown closed the owner's session under the cancelled upload.
                        log.warning("s3_multipart_abort_failed", store_id=self.label, object=name, exc_info=True, **why)
                    else:
                        log.warning("s3_multipart_aborted", store_id=self.label, object=name, **why)
            raise
        return digest

    async def _abort(self, name: str, multipart: str) -> None:
        """One ``AbortMultipartUpload``. 404: an earlier one, whose answer was lost, ended it."""
        async with self.writing(name):
            status, answer = await self.send("DELETE", name, query=f"uploadId={multipart}")
        if status != 404:
            self._checked("DELETE", name, status, answer)

    async def put_part(self, name: str, multipart: str, number: int, part: bytes) -> str:
        """One ``UploadPart``; its ETag, which ``CompleteMultipartUpload`` names it by."""
        url = urljoin(self.url, name) + f"?partNumber={number}&uploadId={multipart}"
        signed = await self.signed("PUT", url, part)
        try:
            async with self._session().put(
                sent_url(url),
                data=part,
                headers=signed,
                skip_auto_headers=_UNSIGNED_AUTO_HEADERS,
                raise_for_status=False,
                timeout=_UPLOAD_TIMEOUT,
                ssl=await ca_trust.context(),
            ) as response:
                body = await response.read()
                etag = response.headers.get("ETag")
                if response.status != 200 or etag is None:
                    raise CacheFault(
                        f"part {number} of {name} in '{self.label}': HTTP {response.status} {body[:200]!r}",
                        status=response.status if response.status != 200 else 500,
                    )
                return etag
        except (TimeoutError, aiohttp.ClientError, OSError) as e:
            raise CacheFault(f"part {number} of {name}: {e!r}") from e
