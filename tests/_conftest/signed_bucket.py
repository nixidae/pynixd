"""A bucket of S3 in the test's own event loop that checks each signature itself, in a header or in a link.

moto checks no signed link while it checks signatures: it answers 500. The check here is the documented one and shares no code with
botocore, which signs.
"""

from __future__ import annotations

import contextlib
import hashlib
import hmac
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final
from urllib.parse import quote, unquote
from xml.sax.saxutils import escape

from aiohttp import web

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable
    from pathlib import Path

    import pytest

SECRET: Final = "the/secret"


def _hmac_key(day: str, region: str, service: str) -> bytes:
    key = f"AWS4{SECRET}".encode()
    for part in (day, region, service, "aws4_request"):
        key = hmac.digest(key, part.encode(), "sha256")
    return key


def signed_well(request: web.Request, body: bytes) -> bool:
    """Whether the signature of *request* is the one of :data:`SECRET` for what it asks."""
    pairs = [pair for pair in request.rel_url.raw_query_string.split("&") if pair]
    query = {name: unquote(value) for name, _, value in (pair.partition("=") for pair in pairs)}
    if "X-Amz-Signature" in query:
        credential, names, sent = (query[f"X-Amz-{name}"] for name in ("Credential", "SignedHeaders", "Signature"))
        at, digest = query["X-Amz-Date"], "UNSIGNED-PAYLOAD"
        pairs = [pair for pair in pairs if not pair.startswith("X-Amz-Signature=")]
    elif "Authorization" in request.headers:
        credential, names, sent = (
            part.partition("=")[2]
            for part in request.headers["Authorization"].removeprefix("AWS4-HMAC-SHA256 ").split(", ")
        )
        at, digest = request.headers["X-Amz-Date"], hashlib.sha256(body).hexdigest()
    else:
        return False
    _key, day, region, service, _ = credential.split("/")
    canonical = "\n".join(
        [
            request.method,
            quote(unquote(request.rel_url.raw_path), safe="/-_.~"),
            # A name without a value is signed with its `=`.
            "&".join(sorted(pair if "=" in pair else f"{pair}=" for pair in pairs if pair)),
            *(f"{name}:{request.headers[name].strip()}" for name in names.split(";")),
            "",
            names,
            digest,
        ]
    )
    text = f"AWS4-HMAC-SHA256\n{at}\n{day}/{region}/{service}/aws4_request\n{hashlib.sha256(canonical.encode()).hexdigest()}"
    return hmac.compare_digest(hmac.new(_hmac_key(day, region, service), text.encode(), "sha256").hexdigest(), sent)


@dataclass
class SignedBucket:
    """*objects* by their key. *instead* may answer a request in place of the bucket, also later or never."""

    objects: dict[str, bytes] = field(default_factory=dict)
    asked: list[tuple[str, str]] = field(default_factory=list)
    instead: Callable[[str, str], web.StreamResponse | Awaitable[None] | None] = lambda _method, _key: None
    endpoint: str = ""
    cut: int = 0
    """How many of the next requests get no answer: the connection ends."""
    parts: dict[str, dict[int, bytes]] = field(default_factory=dict)
    """The uploads in parts that nobody ended, by key."""

    async def answer(self, request: web.Request) -> web.StreamResponse:
        body = await request.read()
        key = unquote(request.rel_url.raw_path).removeprefix("/cache/")
        self.asked.append((request.method, key))
        if self.cut and request.transport is not None:
            self.cut -= 1
            request.transport.close()
            return web.Response()
        if not signed_well(request, body):
            return web.Response(status=403)
        if (other := self.instead(request.method, key)) is not None:
            if isinstance(other, web.StreamResponse):
                return other
            await other
        match request.method:
            case "POST" if "uploads" in request.query:
                self.parts[key] = {}
                return web.Response(text="<R><UploadId>one</UploadId></R>")
            case "PUT" if "partNumber" in request.query:
                self.parts[key][int(request.query["partNumber"])] = body
                return web.Response(headers={"ETag": '"etag"'})
            case "POST" if "uploadId" in request.query:
                self.objects[key] = b"".join(part for _number, part in sorted(self.parts.pop(key).items()))
                return web.Response(text="<R></R>")
            case "DELETE" if "uploadId" in request.query:
                self.parts.pop(key, None)
                return web.Response(status=204)
            case "PUT":
                self.objects[key] = body
                return web.Response()
            case "DELETE":
                self.objects.pop(key, None)
                return web.Response(status=204)
            case "GET" if key == "":
                prefix = request.query["prefix"]
                found = "".join(
                    f"<Contents><Key>{escape(name)}</Key><Size>{len(content)}</Size></Contents>"
                    for name, content in sorted(self.objects.items())
                    if name.startswith(prefix)
                )
                space = 'xmlns="http://s3.amazonaws.com/doc/2006-03-01/"'
                return web.Response(
                    text=f"<ListBucketResult {space}>{found}<IsTruncated>false</IsTruncated></ListBucketResult>"
                )
            case "GET" if key in self.objects:
                return web.Response(body=self.objects[key])
            case _:
                return web.Response(status=404)


@contextlib.asynccontextmanager
async def signed_bucket(monkeypatch: pytest.MonkeyPatch, home: Path) -> AsyncIterator[SignedBucket]:
    """The bucket ``cache``, with keys for it in the environment."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "key")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", SECRET)
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    monkeypatch.setenv("AWS_CONFIG_FILE", "/dev/null")
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(home / "none"))
    bucket = SignedBucket()
    app = web.Application(client_max_size=1 << 30)
    app.router.add_route("*", "/{path:.*}", bucket.answer)
    # A request that never gets its answer must not hold the end of the test.
    runner = web.AppRunner(app, shutdown_timeout=0.1)
    await runner.setup()
    try:
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        bucket.endpoint = f"http://127.0.0.1:{runner.addresses[0][1]}"
        yield bucket
    finally:
        await runner.cleanup()
