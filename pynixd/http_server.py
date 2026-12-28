"""Unified HTTP server for pynixd.

Provides:

- Nix binary cache protocol (narinfo, NAR streaming, uploads)
- Prometheus metrics endpoint (/metrics)
- Kubernetes health check endpoint (/healthz)

Supports granular enabling of features (cache vs metrics) and
optional basic auth/TLS.
"""

from __future__ import annotations

import base64
import binascii
import bz2
import contextlib
import gzip
import lzma
import re
import socket
import ssl
import tempfile
import time
from http import HTTPStatus
from pathlib import Path
from typing import TYPE_CHECKING

import anyio
import brotli
import lz4.frame
import structlog
import zstandard as zstd
from aiohttp import web
from anyio.lowlevel import checkpoint
from anyio.to_thread import run_sync
from passlib.apache import HtpasswdFile

from nix_daemon_protocol.store_dir import store_dir
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from pynixd_store.nar_info import parse_nar_info
from pynixd_store.source import Pieces, on_a_thread
from pynixd_store.store_path import StorePath

from . import metrics
from .exceptions import UpstreamsUnanswered
from .store.abilities import NarHashIndex
from .store.base import for_client
from .store.engine_store import write_router

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Generator, Hashable, Sequence
    from typing import Any

    from .health import HealthReport
    from .store.base import Store
    from .substitution_queue import SubstitutionQueue

log = structlog.get_logger(__name__)


def _decompressed(path: Path) -> Generator[bytes]:
    """The NAR an upload holds, decompressed by its file name's extension."""
    ctx: contextlib.AbstractContextManager[Any]
    if path.name.endswith(".xz"):
        ctx = lzma.open(path, "rb")  # noqa: SIM115 -- the `with ctx` below closes it
    elif path.name.endswith(".bz2"):
        ctx = bz2.open(path, "rb")  # noqa: SIM115 -- the `with ctx` below closes it
    elif path.name.endswith(".gz"):
        ctx = gzip.open(path, "rb")  # noqa: SIM115 -- the `with ctx` below closes it
    elif path.name.endswith(".zst"):
        ctx = zstd.ZstdDecompressor().stream_reader(path.open("rb"))
    elif path.name.endswith(".lz4"):
        ctx = lz4.frame.open(path, "rb")
    elif path.name.endswith(".br"):
        decompressor = brotli.Decompressor()
        with path.open("rb") as file:
            while chunk := file.read(1024 * 1024):
                yield decompressor.process(chunk)
        return
    else:
        ctx = path.open("rb")
    with ctx as file:
        while chunk := file.read(1024 * 1024):
            yield chunk


_FILE_FIELDS = ("URL:", "Compression:", "FileHash:", "FileSize:")
_PROBES = frozenset({"/healthz", "/readyz"})
"""Kubernetes' probes: no credentials."""


_NAR_FILE = re.compile(r"(?P<hash>[0-9a-z]+)\.nar(?P<ext>\.(?:xz|bz2|gz|zst|lz4|br))?")
"""A NAR file's name in a binary cache, ``nar/<hash>.nar<compression>``. Nix names it by the file
hash in Nix32 (``binary-cache-store.cc``), other uploaders by a hash in Base16. An upload is stored
under this name, so it holds nothing but a hash, ``.nar`` and a compression suffix."""


_STORE_HASH = re.compile(r"[0-9a-df-np-sv-z]{32}")
"""A store path's hash part, 160 bits in Nix32 (``StorePath::HashLen``): the only name a ``.narinfo`` has.
A request names one, and it reaches the store's lookup and each upstream's URL, so nothing else may."""


NARINFO_MAX_SIZE = 16 * 1024**2
"""The largest ``.narinfo`` an upload may send. A reference takes about 60 bytes, so this holds over
250,000; the application's own limit, 1 TiB, is for NARs."""


class UploadNeedsCredentialsError(ValueError):
    """Uploads are on, and nothing authenticates them."""


def _uncompressed_narinfo(raw: str, path_hash: str) -> str:
    """An upstream ``.narinfo``, describing the raw NAR this cache streams.

    The four fields of the upstream's file go, and ``URL`` and ``Compression:
    none`` take their place. NarHash, NarSize and the signatures stay: a
    signature covers the path, NarHash, NarSize and references
    (``path-info.cc:50`` ``fingerprint``), never the file. ``Compression`` is
    always written, because an absent one means bzip2 (``nar-info.cc:101``).

    **One URL, one set of bytes.** Nix keeps a narinfo for 30 days
    (``narinfo-cache-positive-ttl``) and honours no HTTP header that would
    shorten it. A URL that served an upstream's xz file and then a local raw
    NAR failed with "input compression not recognized".
    nixidae/nixidae#1137.
    """
    kept = [line for line in raw.splitlines() if not line.startswith(_FILE_FIELDS)]
    return "\n".join([*kept, f"URL: nar/{path_hash}.nar", "Compression: none"]) + "\n"


class PynixdHttpServer:
    """Unified HTTP server for pynixd.

    Supports reading and (optionally) writing paths via standard protocol,
    and exposing Prometheus metrics.
    """

    def __init__(
        self,
        local_store: Store,
        *,
        enable_cache: bool = True,
        enable_metrics: bool = True,
        metrics_no_auth: bool = True,
        username: str | None = None,
        password: str | None = None,
        htpasswd_path: str | Path | None = None,
        priority: int = 30,
        upload_dir: str | Path | None = None,
        health_check: Callable[[], HealthReport] | None = None,
        ready_check: Callable[[], HealthReport] | None = None,
        substitution_queue: SubstitutionQueue | None = None,
        upstream_race: bool = True,
        idle_timeout: float = 75.0,
    ) -> None:
        """Initialize the HTTP server and register route handlers.

        Args:
            local_store: Backing store for path resolution and NAR streaming.
            enable_cache: Whether to serve binary cache endpoints.
            enable_metrics: Whether to expose a Prometheus ``/metrics`` endpoint.
            metrics_no_auth: Allow unauthenticated access to ``/metrics``.
            username: Basic auth username (or ``None`` to disable auth).
            password: Basic auth password.
            htpasswd_path: Path to an htpasswd file (overrides username/password).
            priority: Cache priority advertised in ``/nix-cache-info``.
            upload_dir: Directory for staging NAR uploads (``None`` disables uploads).
            health_check: Returns the server's own verdict for ``/healthz``.
                ``None`` leaves the endpoint answering 200 unconditionally,
                which is what a cache started without a Server does.
            ready_check: The verdict for ``/readyz``; ``None`` answers as ``/healthz``.
            substitution_queue: Races the HTTP substituters on a local
                cache miss. ``None`` keeps every miss a 404. Issue #85.
            upstream_race: Whether a local miss may ask the substituters.
            idle_timeout: Seconds a connection may take to send a request's complete headers.
        """
        self._health_check = health_check
        self._ready_check = ready_check
        self.idle_timeout = idle_timeout
        self.store = local_store
        self.substitution_queue = substitution_queue
        self.upstream_race = upstream_race
        self.enable_cache = enable_cache
        self.enable_metrics = enable_metrics
        self.metrics_no_auth = metrics_no_auth
        self.username = username
        self.password = password
        self.htpasswd = None
        if htpasswd_path:
            self.htpasswd = HtpasswdFile(str(htpasswd_path))
        self.priority = priority
        self.upload_dir = Path(upload_dir) if upload_dir else None
        # An upload adds a store path and writes the disk, so a PUT that anyone who reaches
        # the port may send is a store anyone may fill.
        if self.upload_dir and enable_cache and username is None and self.htpasswd is None:
            raise UploadNeedsCredentialsError(
                "HTTP uploads (http_upload_dir) need http_user and http_pass, or http_htpasswd"
            )
        if self.upload_dir:
            self.upload_dir.mkdir(parents=True, exist_ok=True)

        # aiohttp applies the last middleware innermost, so this one wraps the
        # auth middleware and counts a rejected request as well as a served one.
        self.app = web.Application(
            middlewares=[self.metrics_middleware, self.auth_middleware],
            client_max_size=1024**4,  # 1 TiB
        )
        self.draining = False
        """Set by a hand-over: each response then closes its connection, and the client reconnects to the successor."""
        self.app.on_response_prepare.append(self._close_when_draining)

        self.app.router.add_get("/healthz", self.handle_healthz)
        self.app.router.add_get("/readyz", self.handle_readyz)

        if self.enable_metrics:
            self.app.router.add_get("/metrics", self.handle_metrics)

        if self.enable_cache:
            self.app.router.add_get("/nix-cache-info", self.handle_cache_info)
            self.app.router.add_get("/{hash}.narinfo", self.handle_narinfo)
            self.app.router.add_get("/nar/{filename:.+}", self.handle_nar)

            if self.upload_dir:
                self.app.router.add_put("/nar/{filename:.+}", self.handle_put_nar)
                self.app.router.add_put("/{hash}.narinfo", self.handle_put_narinfo)

    # ── Middleware ─────────────────────────────────────────────────────

    @web.middleware
    async def metrics_middleware(
        self,
        request: web.Request,
        handler: Callable[[web.Request], Awaitable[web.StreamResponse]],
    ) -> web.StreamResponse:
        """Count and time every request, by the route pattern it matched."""
        started = time.monotonic()
        status = "500"
        try:
            response = await handler(request)
        except web.HTTPException as exc:
            status = str(exc.status)
            raise
        else:
            status = str(response.status)
            return response
        finally:
            resource = request.match_info.route.resource
            # A request that matched no route reports one series, and not one
            # per path somebody probed.
            route = resource.canonical if resource is not None else "unmatched"
            metrics.HTTP_REQUESTS.labels(route=route, method=request.method, status=status).inc()
            metrics.HTTP_REQUEST_DURATION.labels(route=route, method=request.method).observe(
                time.monotonic() - started,
            )

    @web.middleware
    async def auth_middleware(
        self,
        request: web.Request,
        handler: Callable[[web.Request], Awaitable[web.StreamResponse]],
    ) -> web.StreamResponse:
        """Enforce HTTP Basic Auth on all endpoints except healthz and optionally metrics."""
        # Health checks and metrics bypass auth
        if request.path in _PROBES:
            return await handler(request)
        if self.enable_metrics and self.metrics_no_auth and request.path == "/metrics":
            return await handler(request)

        if self.username is None and self.htpasswd is None:
            return await handler(request)

        auth_header = request.headers.get("Authorization", "")
        if not auth_header.startswith("Basic "):
            return web.Response(
                status=HTTPStatus.UNAUTHORIZED,
                headers={"WWW-Authenticate": 'Basic realm="nix-cache"'},
                text="Authentication required\n",
            )

        try:
            auth_decoded = base64.b64decode(auth_header[6:]).decode("utf-8")
            user, passwd = auth_decoded.split(":", 1)
        except (ValueError, UnicodeDecodeError, binascii.Error):
            return web.Response(
                status=HTTPStatus.UNAUTHORIZED,
                text="Malformed credentials\n",
            )

        if self.htpasswd:
            if not self.htpasswd.check_password(user, passwd):
                return web.Response(
                    status=HTTPStatus.FORBIDDEN,
                    text="Invalid credentials\n",
                )
        elif self.username is not None and (user != self.username or passwd != self.password):
            return web.Response(
                status=HTTPStatus.FORBIDDEN,
                text="Invalid credentials\n",
            )

        return await handler(request)

    # ── Handlers ──────────────────────────────────────────────────────

    async def _close_when_draining(self, _request: web.Request, response: web.StreamResponse) -> None:
        # Not `RequestHandler.close`: aiohttp 3.14 keeps a keep-alive connection open through it (tests.upgrade).
        if self.draining:
            response.force_close()

    async def handle_healthz(self, request: web.Request) -> web.Response:
        """Kubernetes health check endpoint.

        Answers 503 with the failing check named, so a probe's own response
        body says why rather than sending the reader to a log. With no health
        callback wired it reports 200 and says so, because a server that cannot
        assess itself must not claim the interfaces are up.
        """
        if self._health_check is None:
            return web.Response(status=HTTPStatus.OK, text="ok\nhealth: not assessed\n")

        report = self._health_check()
        status = HTTPStatus.OK if report.ok else HTTPStatus.SERVICE_UNAVAILABLE
        return web.Response(status=status, text=report.as_text())

    async def handle_readyz(self, request: web.Request) -> web.Response:
        """Kubernetes readiness: with a lease, only its holder is ready (docs/design/upgrade-handover.md)."""
        if self._ready_check is None:
            return await self.handle_healthz(request)
        report = self._ready_check()
        status = HTTPStatus.OK if report.ok else HTTPStatus.SERVICE_UNAVAILABLE
        return web.Response(status=status, text=report.as_text())

    async def handle_metrics(self, request: web.Request) -> web.Response:
        """Expose Prometheus metrics."""
        await anyio.to_thread.run_sync(metrics.read_file_facts)
        body, content_type = metrics.get_metrics_response()
        # aiohttp: charset must not be in content_type argument
        content_type_only = content_type.split(";")[0]
        return web.Response(body=body, content_type=content_type_only)

    async def handle_cache_info(self, request: web.Request) -> web.Response:
        """Serve the ``/nix-cache-info`` endpoint with store metadata."""
        lines = [
            f"StoreDir: {store_dir()}",
            "WantMassQuery: 1",
            f"Priority: {self.priority}",
        ]
        return web.Response(text="\n".join(lines) + "\n")

    async def handle_narinfo(self, request: web.Request) -> web.Response:
        """Serve a ``.narinfo`` file for a given store path hash."""
        hash_part = request.match_info["hash"]
        if not _STORE_HASH.fullmatch(hash_part):
            return web.Response(status=HTTPStatus.NOT_FOUND, text="not found\n")

        # Resolve hash → full path
        path = await self.resolve_path(hash_part)
        if path is None:
            return await self.handle_upstream_narinfo(hash_part)

        # Get path info
        vinfo = await self.get_path_info(path)
        if vinfo is None:
            return await self.handle_upstream_narinfo(hash_part)

        narinfo = vinfo.to_narinfo()
        return web.Response(
            text=narinfo,
            content_type="text/x-nix-narinfo",
        )

    async def handle_upstream_narinfo(self, hash_part: str) -> web.Response:
        """Answer a local ``.narinfo`` miss from the fastest upstream.

        The winner's text goes out describing the raw NAR, so the client
        fetches the NAR here and :meth:`handle_nar` chooses the upstream. The
        losing requests are not cancelled: they land in the substitution
        caches and rank that later choice by priority. Issue #85.
        """
        if not self.upstream_race or self.substitution_queue is None:
            return web.Response(status=HTTPStatus.NOT_FOUND, text="not found\n")

        winner = await self.substitution_queue.race_http_narinfo(hash_part)
        if winner is None:
            # 404 also when an upstream gave no answer, unlike the NAR's 503: a client asks for the narinfo of each
            # path it is about to build. While one upstream was down, Nix 2.36 failed each such build after 38 s of
            # 503s, and with `--fallback` it turned this cache off for 60 s. A 404 costs less: the client remembers
            # it for an hour (`narinfo-cache-negative-ttl`). nixidae/nixidae#2359.
            return web.Response(status=HTTPStatus.NOT_FOUND, text="not found\n")

        log.info(
            "http_cache_narinfo_upstream_hit",
            hash=hash_part,
            store_id=winner.store.store_id,
        )
        return web.Response(
            text=_uncompressed_narinfo(winner.raw, winner.info.path.hash_part()),
            content_type="text/x-nix-narinfo",
        )

    async def handle_nar(self, request: web.Request) -> web.StreamResponse:
        """Stream raw NAR data for a given store path."""
        filename = request.match_info["filename"]
        name = _NAR_FILE.fullmatch(filename)
        if name is None:
            return web.Response(status=HTTPStatus.NOT_FOUND, text="not found\n")
        hash_part = name["hash"]

        if name["ext"]:
            # We only serve raw NARs. If Nix asks for .xz or other, we return 404
            # so it might fall back to .nar if it wants.
            return web.Response(
                status=HTTPStatus.NOT_FOUND,
                text="compression not supported\n",
            )

        path = await self.resolve_path(hash_part)
        if path is None:
            return await self.handle_upstream_nar(request, hash_part)

        # Get path info for NAR size (needed for Content-Length and streaming)
        # A large NAR on a slow line outlives the hold of an answer.
        transfer = object()
        try:
            vinfo = await self.get_path_info(path, transfer)
            if vinfo is None:
                return await self.handle_upstream_nar(request, hash_part)
            return await self._stream_nar(request, path, vinfo)
        finally:
            self.store.release_holds(transfer)

    async def _stream_nar(self, request: web.Request, path: StorePath, vinfo: ValidPathInfo) -> web.StreamResponse:
        response = web.StreamResponse(
            status=HTTPStatus.OK,
            headers={
                "Content-Type": "application/x-nix-nar",
                "Content-Length": str(vinfo.info.nar_size),
            },
        )
        await response.prepare(request)

        try:
            async with contextlib.aclosing(
                self.store.read_nar(StorePath(path=str(path)), vinfo.info.nar_size)
            ) as chunks:
                async for chunk in chunks:
                    await response.write(chunk)
                    # aiohttp's `write` awaits its payload writer, so this loop
                    # has backpressure. It still needs a guaranteed suspension:
                    # the daemon read is served from a buffer and the write
                    # returns below the high-water mark, so neither reaches the
                    # event loop. See `wire.forward_raw`.
                    await checkpoint()
                    metrics.HTTP_NAR_BYTES_SENT.inc(len(chunk))
        except Exception:
            log.exception("nar_from_path_streaming_failed", path=path)
            # Response already started — can't change status code.
            # We close the connection abruptly to signal failure.
            # aiohttp: force-close the underlying transport.
            if request.protocol and request.protocol.transport:
                request.protocol.transport.close()
            raise

        await response.write_eof()
        return response

    async def handle_upstream_nar(self, request: web.Request, hash_part: str) -> web.StreamResponse:
        """Stream a NAR the local store does not hold, decompressed.

        The source is the highest-priority upstream that answered for the
        hash, not the fastest: the race already happened for the
        ``.narinfo``, so this ranks its results instead of re-racing. No
        redirect: an upstream's file is compressed, and the narinfo this
        cache served says ``Compression: none``. nixidae/nixidae#1137.
        """
        if not self.upstream_race or self.substitution_queue is None:
            return web.Response(status=HTTPStatus.NOT_FOUND, text="not found\n")
        try:
            source = await self.substitution_queue.upstream_nar_source(hash_part)
        except UpstreamsUnanswered as ex:
            # Nix asks again after a 503, and never after a 404 (`filetransfer.cc:821`).
            log.warning("http_cache_nar_unanswered", hash=hash_part, upstreams=str(ex))
            return web.Response(status=HTTPStatus.SERVICE_UNAVAILABLE, text=f"no answer from an upstream: {ex}\n")
        if source is None:
            log.warning("http_cache_nar_missing", hash=hash_part)
            return web.Response(status=HTTPStatus.NOT_FOUND, text="not found\n")
        store, narinfo = source
        log.info("http_cache_nar_upstream", hash=hash_part, store_id=store.store_id, compression=narinfo.compression)
        metrics.HTTP_CACHE_UPSTREAM.labels(result="stream").inc()

        response = web.StreamResponse(
            status=HTTPStatus.OK,
            headers={
                "Content-Type": "application/x-nix-nar",
                "Content-Length": str(narinfo.valid_path_info.info.nar_size),
            },
        )
        await response.prepare(request)
        try:
            async with contextlib.aclosing(store.stream_nar(narinfo)) as chunks:
                async for chunk in chunks:
                    await response.write(chunk)
                    metrics.HTTP_NAR_BYTES_SENT.inc(len(chunk))
        except Exception:
            log.exception("upstream_nar_streaming_failed", hash=hash_part, store_id=store.store_id)
            if request.protocol and request.protocol.transport:
                request.protocol.transport.close()
            raise

        await response.write_eof()
        return response

    async def handle_put_nar(self, request: web.Request) -> web.Response:
        """Receive NAR data and save it to a temporary file."""
        if not self.upload_dir:
            return web.Response(
                status=HTTPStatus.METHOD_NOT_ALLOWED,
                text="Upload disabled\n",
            )

        filename = request.match_info["filename"]
        name = _NAR_FILE.fullmatch(filename)
        if name is None:
            log.warning("invalid_nar_upload_name", filename=filename)
            return web.Response(
                status=HTTPStatus.BAD_REQUEST,
                text="A NAR upload is named <hash>.nar, with an optional compression suffix\n",
            )
        hash_part = name["hash"]
        final = self.upload_dir / filename
        log.info("receiving_nar_upload", hash=hash_part, path=str(final), filename=filename)
        # Into a file of its own, renamed over the name once it is whole: two uploads of one NAR
        # each write their own file, and a reader of the name sees one whole upload or none.
        fd, part = await run_sync(lambda: tempfile.mkstemp(prefix=".upload-", suffix=".part", dir=self.upload_dir))
        try:
            async with await anyio.open_file(fd, "wb") as f:
                async for chunk in request.content.iter_any():
                    await f.write(chunk)
                    metrics.HTTP_NAR_BYTES_RECEIVED.inc(len(chunk))
            nar_size = (await anyio.Path(part).stat()).st_size
            await anyio.Path(part).replace(final)
        except BaseException:
            with anyio.CancelScope(shield=True), contextlib.suppress(OSError):
                await anyio.Path(part).unlink()
            raise
        log.info("nar_upload_complete", hash=hash_part, size=nar_size)
        return web.Response(status=HTTPStatus.OK, text="ok\n")

    async def handle_put_narinfo(self, request: web.Request) -> web.Response:
        """Receive .narinfo, parse it, and finalize the upload to the Nix store."""
        if not self.upload_dir:
            return web.Response(
                status=HTTPStatus.METHOD_NOT_ALLOWED,
                text="Upload disabled\n",
            )

        content = await request.clone(client_max_size=NARINFO_MAX_SIZE).text()

        try:
            parsed = parse_nar_info(content, store_dir(), request.path)
        except ValueError as e:
            log.warning("invalid_narinfo_upload", error=str(e))
            return web.Response(
                status=HTTPStatus.BAD_REQUEST,
                text=f"Invalid .narinfo: {e}\n",
            )
        vinfo = parsed.path_info()

        # The URL is usually "nar/<narhash>.nar[.comp]"; `parse_nar_info` refuses a narinfo without one.
        nar_file = _NAR_FILE.fullmatch(parsed.url.rsplit("/", 1)[-1])
        if nar_file is None:
            return web.Response(status=HTTPStatus.BAD_REQUEST, text=f"Invalid .narinfo: URL {parsed.url!r}\n")
        nar_hash_part = nar_file["hash"]

        # Check for any compressed variant
        nar_temp_path = None
        for ext in ["", ".xz", ".bz2", ".gz", ".zst", ".lz4", ".br"]:
            p = anyio.Path(self.upload_dir / f"{nar_hash_part}.nar{ext}")
            if await p.exists():
                nar_temp_path = p
                break

        if not nar_temp_path:
            log.warning(
                "nar_missing_for_narinfo",
                nar_hash=nar_hash_part,
                path=str(vinfo.path),
            )
            return web.Response(
                status=HTTPStatus.NOT_FOUND,
                text=f"NAR {nar_hash_part} not found. Upload it first.\n",
            )

        log.info("finalizing_upload_to_store", path=str(vinfo.path))
        try:
            async with Pieces(on_a_thread(_decompressed(Path(nar_temp_path)))) as nar:
                await write_router(self.store).import_nar(vinfo, nar, dont_check_sigs=False)
        except Exception as e:
            log.exception("finalize_upload_failed", path=str(vinfo.path))
            return web.Response(
                status=HTTPStatus.INTERNAL_SERVER_ERROR,
                text=f"Finalize failed: {e}\n",
            )
        finally:
            # Clean up temporary NAR
            with anyio.CancelScope(shield=True), contextlib.suppress(OSError):
                await nar_temp_path.unlink()

        # Not `vinfo`: an import of a path the store already holds reads nothing, so what the
        # uploader claimed (references, signatures, address) is not what the store holds.
        self.store.forget_path_info(vinfo.path)
        log.info("upload_to_store_complete", path=str(vinfo.path))
        return web.Response(status=HTTPStatus.OK, text="ok\n")

    # ── Path resolution helpers ───────────────────────────────────────

    async def resolve_path(self, hash_part: str) -> StorePath | None:
        """Resolve a store hash or NAR hash to a full store path."""
        if (
            len(hash_part) == 64
            and isinstance(self.store, NarHashIndex)
            and (found := await self.store.query_path_from_nar_hash(hash_part)) is not None
        ):
            return found

        found = await self.store.query_path_from_hash_part(hash_part)
        return None if found is None else StorePath(str(found))

    async def get_path_info(self, path: StorePath, holder: Hashable | None = None) -> ValidPathInfo | None:
        with for_client(holder):
            return await self.store.query_path_info(path)

    # ── Lifecycle ─────────────────────────────────────────────────────

    async def start(
        self,
        host: str = "",
        port: int = 8080,
        ssl_cert: str | None = None,
        ssl_key: str | None = None,
        sockets: Sequence[socket.socket] = (),
    ) -> tuple[web.AppRunner, int]:
        """Start the HTTP server, on *sockets* when given. Returns (runner, bound_port)."""
        ssl_ctx = None
        if ssl_cert and ssl_key:
            ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ssl_ctx.load_cert_chain(ssl_cert, ssl_key)
            scheme = "https"
        else:
            scheme = "http"

        # aiohttp's `keepalive_timeout`, 3630 s by default: a peer that trickles a request's headers held a
        # connection that long. aiohttp from 3.14.5 also arms it before the first request.
        runner = web.AppRunner(self.app, keepalive_timeout=self.idle_timeout)
        await runner.setup()
        sites: list[web.BaseSite] = [web.SockSite(runner, sock, ssl_context=ssl_ctx) for sock in sockets] or [
            web.TCPSite(runner, host, port, ssl_context=ssl_ctx)
        ]
        for site in sites:
            await site.start()

        # Resolve the actual bound port (important when port=0). The server is
        # uvloop's under uvloop, which is not an asyncio.Server.
        bound_port: int = runner.addresses[0][1]
        log.info(
            "pynixd_http_server_listening",
            scheme=scheme,
            host=host,
            port=bound_port,
            enable_cache=self.enable_cache,
            enable_metrics=self.enable_metrics,
        )
        return runner, bound_port


# Backward compatibility alias
BinaryCacheServer = PynixdHttpServer


async def serve_standby_probes(host: str, port: int, state: Callable[[], str]) -> web.AppRunner:
    """The probes of an instance before its store opens: ``/healthz`` 200, ``/readyz`` 503, nothing else.

    *state* is a line that says what the instance waits for. The caller cleans the runner up before the server's own
    HTTP listener binds the port.
    """

    async def healthz(_request: web.Request) -> web.Response:
        return web.Response(text=f"ok\n{state()}\n")

    async def readyz(_request: web.Request) -> web.Response:
        return web.Response(status=HTTPStatus.SERVICE_UNAVAILABLE, text=f"unready\n{state()}\n")

    app = web.Application()
    app.router.add_get("/healthz", healthz)
    app.router.add_get("/readyz", readyz)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, host, port).start()
    log.info("standby_probes_listening", host=host, port=port)
    return runner
