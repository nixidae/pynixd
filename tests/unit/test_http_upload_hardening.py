"""The HTTP cache's uploads: who may send one, what it may be named, and what it leaves behind.

nixidae/security#1, #2, #3 and #4.
"""

from __future__ import annotations

from http import HTTPStatus
from typing import TYPE_CHECKING, Any

import anyio
import pytest
from aiohttp import BasicAuth
from aiohttp.test_utils import TestClient, TestServer

from nix_daemon_protocol.ids import LOCAL_STORE_ID
from pynixd import http_server
from pynixd.config import LocalSocketStoreSpec
from pynixd.http_server import PynixdHttpServer, UploadNeedsCredentialsError
from pynixd.store.local_daemon import LocalStore

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

AUTH = BasicAuth("u", "p")
NAR_FILE = "1" * 52 + ".nar.xz"
PATH = f"/nix/store/{'a' * 32}-x"


def _server(upload_dir: Path, **auth: Any) -> PynixdHttpServer:
    spec = LocalSocketStoreSpec(store_id=LOCAL_STORE_ID, managed=False, monitor=False)
    return PynixdHttpServer(LocalStore(spec), upload_dir=upload_dir, **auth)


def test_uploads_without_credentials_are_refused_at_start(tmp_path: Path) -> None:
    with pytest.raises(UploadNeedsCredentialsError):
        _server(tmp_path)
    _server(tmp_path, username="u", password="p")


async def test_a_put_without_credentials_is_refused(tmp_path: Path) -> None:
    async with TestClient(TestServer(_server(tmp_path, username="u", password="p").app)) as client:
        response = await client.put(f"/nar/{NAR_FILE}", data=b"x")
        assert response.status == 401
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    "name",
    ["a/b/decoy.nar", ".nar", "x.nar.exe", "a-b.nar", "1" * 52 + ".narx", "1" * 52, "%2e%2e/x.nar"],
)
async def test_a_nar_named_otherwise_is_refused(tmp_path: Path, name: str) -> None:
    """Only `<hash>.nar<compression>` reaches a file name (nixidae/security#1)."""
    upload = tmp_path / "up"
    async with TestClient(TestServer(_server(upload, username="u", password="p").app)) as client:
        response = await client.put(f"/nar/{name}", data=b"x", auth=AUTH)
        assert response.status in (400, 404), name
    assert not list(upload.iterdir())
    assert sorted(p.name for p in tmp_path.iterdir()) == ["up"]


async def test_a_nar_is_stored_under_its_name_and_nothing_else(tmp_path: Path) -> None:
    async with TestClient(TestServer(_server(tmp_path, username="u", password="p").app)) as client:
        response = await client.put(f"/nar/{NAR_FILE}", data=b"whole", auth=AUTH)
        assert response.status == 200
    assert [p.name for p in tmp_path.iterdir()] == [NAR_FILE]
    assert (tmp_path / NAR_FILE).read_bytes() == b"whole"


async def test_two_uploads_of_one_nar_do_not_interleave(tmp_path: Path) -> None:
    """Each body arrives in two pieces, taking turns. Written in place, the file held one
    upload's first piece after the other's second (nixidae/security#4)."""
    turns = [anyio.Event() for _ in range(4)]

    def body(first: bytes, second: bytes, wait: int, done: int, then: int) -> AsyncIterator[bytes]:
        async def pieces() -> AsyncIterator[bytes]:
            if wait >= 0:
                await turns[wait].wait()
            yield first
            await anyio.sleep(0.05)
            turns[done].set()
            await turns[then].wait()
            yield second

        return pieces()

    async with TestClient(TestServer(_server(tmp_path, username="u", password="p").app)) as client:
        statuses: list[int] = []

        async def put(data: AsyncIterator[bytes], last: int) -> None:
            response = await client.put(f"/nar/{NAR_FILE}", data=data, auth=AUTH)
            statuses.append(response.status)
            turns[last].set()

        async with anyio.create_task_group() as tg:
            tg.start_soon(put, body(b"AAAA", b"aaaa", -1, 0, 1), 2)
            tg.start_soon(put, body(b"BB", b"bb", 0, 1, 2), 3)
    assert statuses == [200, 200]
    assert (tmp_path / NAR_FILE).read_bytes() in (b"AAAAaaaa", b"BBbb")
    assert [p.name for p in tmp_path.iterdir()] == [NAR_FILE]


async def test_an_upload_leaves_the_stores_own_info_cached(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The import of a path the store holds reads nothing, so the uploader's narinfo is not the
    path's info and is not cached as it (nixidae/security#3)."""

    class Router:
        async def import_nar(self, *_: Any, **__: Any) -> None:
            pass

    monkeypatch.setattr(http_server, "write_router", lambda _store: Router())
    server = _server(tmp_path, username="u", password="p")
    held = object()
    server.store.path_info_cache[PATH] = held  # type: ignore[assignment]  # a marker, never read as info
    narinfo = (
        f"StorePath: {PATH}\nURL: nar/{NAR_FILE}\nCompression: xz\n"
        f"NarHash: sha256:{'1' * 52}\nNarSize: 8\nReferences: \nSig: k:{'A' * 86}==\n"
    )
    async with TestClient(TestServer(server.app)) as client:
        assert (await client.put(f"/nar/{NAR_FILE}", data=b"x", auth=AUTH)).status == 200
        response = await client.put(f"/{'a' * 32}.narinfo", data=narinfo, auth=AUTH)
        assert response.status == 200, await response.text()
    assert PATH not in server.store.path_info_cache


async def test_a_narinfo_past_its_limit_is_refused_unread(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A `.narinfo` was read into memory under the application's 1 TiB limit for NARs (nixidae/security#56)."""
    monkeypatch.setattr(http_server, "NARINFO_MAX_SIZE", 1024)
    server = _server(tmp_path, username="u", password="p")
    async with TestClient(TestServer(server.app)) as client:
        response = await client.put(f"/{'a' * 32}.narinfo", data=b"x" * 2048, auth=AUTH)
        assert response.status == HTTPStatus.REQUEST_ENTITY_TOO_LARGE, await response.text()
