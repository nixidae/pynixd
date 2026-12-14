"""An S3 request carries no header its signature leaves out: Ceph RGW refuses an unsigned `Content-Type`."""

from __future__ import annotations

import aiohttp
from aiohttp import web
from aiohttp.test_utils import TestServer
from botocore.credentials import Credentials

from pynixd.store.s3_bucket import S3Bucket
from pynixd_store.s3_url import https_url


def _signed_names(request: web.Request) -> set[str]:
    authorization = request.headers["Authorization"]
    return set(authorization.split("SignedHeaders=")[1].split(",")[0].split(";"))


async def test_every_content_type_sent_is_signed() -> None:
    seen: list[tuple[str, str | None, set[str]]] = []

    async def record(request: web.Request) -> web.Response:
        await request.read()
        seen.append((request.method, request.headers.get("Content-Type"), _signed_names(request)))
        return web.Response(status=200, headers={"ETag": '"e"'})

    app = web.Application()
    app.router.add_route("*", "/{tail:.*}", record)
    async with TestServer(app) as server, aiohttp.ClientSession() as session:
        endpoint = f"http://{server.host}:{server.port}"
        bucket = S3Bucket(
            https_url("cache", "", endpoint=endpoint, style="path"),
            key="",
            region="us-east-1",
            profile=None,
            label="probe",
            session=lambda: session,
            chunk_size=5 * 1024 * 1024,
            parts_in_flight=1,
            key_write_interval=0,
        )
        bucket.credentials = Credentials("AKIDEXAMPLE", "secret")
        await bucket.send("GET", "nix-cache-info")
        await bucket.send("PUT", "x.narinfo", b"StorePath: x\n", content_type="text/x-nix-narinfo")
        await bucket.put_part("nar/x.nar.zst", "upload", 1, b"part")

    assert [method for method, _, _ in seen] == ["GET", "PUT", "PUT"]
    for method, content_type, signed in seen:
        assert content_type is None or "content-type" in signed, (method, content_type, signed)
    assert seen[1][1] == "text/x-nix-narinfo"
