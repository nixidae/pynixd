"""Machines on one shared pool store: a bucket in memory, a real PostgreSQL, and a seam at each request. ``docs/design/shared-pool-store.md``.

A *seam* gets each request to the bucket and each transaction of the catalog as a call that it makes, or makes late, twice or never. So a test
decides what a machine that dies, or an answer that is lost, leaves behind.
"""

from __future__ import annotations

import hashlib
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Protocol, override

from nix_daemon_protocol.store_path import StorePath
from pynixd.store.s3_bucket import Version
from pynixd.store.s3_upload import FileDigest
from pynixd.store.shared_pool import SharedPoolStore, named_object, narinfo_name
from pynixd_store import register
from pynixd_store.bucket_content import Listed, StoredFile
from pynixd_store.shared_catalog import Claimed, Leftover, Limits, SharedCatalog
from pynixd_store.source import CHUNK, Pieces
from tests.unit.test_bucket_content import _info, _nar

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Container, Iterable, Mapping

    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd.config import NarCompression
    from pynixd_store.source import Source

type Request = Callable[[], Awaitable[Any]]  # Any: each request has an answer of its own type.


class Seam(Protocol):
    """Gets the step, the object or the path that it is about, and the request itself."""

    async def __call__[T](self, step: str, name: str, request: Callable[[], Awaitable[T]], /) -> T: ...


async def straight[T](_step: str, _name: str, request: Callable[[], Awaitable[T]]) -> T:
    return await request()


@dataclass(slots=True)
class Held:
    body: bytes
    modified: float

    @property
    def etag(self) -> str:
        return f'"{hashlib.md5(self.body, usedforsecurity=False).hexdigest()}"'


@dataclass
class Wire:
    """One machine's way to *objects*, the bucket of all: a :class:`~pynixd.store.shared_pool.PoolObjects`."""

    objects: dict[str, Held]
    seam: Seam = straight

    async def read(self, name: str) -> Version | None:
        async def request() -> Version | None:
            held = self.objects.get(name)
            return None if held is None else Version(held.body, held.etag)

        return await self.seam("read", name, request)

    async def put(self, name: str, body: bytes, *, content_type: str) -> None:
        del content_type

        async def request() -> None:
            self.objects[name] = Held(body, time.time())

        await self.seam("put", name, request)

    async def put_new(self, name: str, body: bytes, *, content_type: str) -> bool:
        del content_type

        async def request() -> bool:
            if name in self.objects:
                return False
            self.objects[name] = Held(body, time.time())
            return True

        return await self.seam("put_new", name, request)

    async def replace(self, name: str, etag: str, body: bytes, *, content_type: str) -> bool:
        del content_type

        async def request() -> bool:
            held = self.objects.get(name)
            if held is None or held.etag != etag:
                return False
            self.objects[name] = Held(body, time.time())
            return True

        return await self.seam("replace", name, request)

    async def delete_version(self, name: str, etag: str) -> None:
        async def request() -> None:
            held = self.objects.get(name)
            if held is not None and held.etag == etag:
                del self.objects[name]

        await self.seam("delete_version", name, request)

    async def remove(self, name: str) -> None:
        async def request() -> None:
            self.objects.pop(name, None)

        await self.seam("remove", name, request)

    async def upload(self, name: str, source: Source, *, size: int, compression: NarCompression) -> FileDigest:
        assert compression == "none"
        body = b""
        while piece := await source.read(CHUNK):
            body += piece
        assert len(body) == size

        async def request() -> None:
            self.objects[name] = Held(body, time.time())

        await self.seam("upload", name, request)
        digest = FileDigest()
        digest.update(body)
        return digest

    async def listing(self, prefix: str = "") -> AsyncGenerator[Listed]:
        async def request() -> list[Listed]:
            return [Listed(n, len(h.body), h.modified) for n, h in sorted(self.objects.items()) if n.startswith(prefix)]

        for found in await self.seam("listing", prefix, request):
            yield found


class Catalog(SharedCatalog):
    """The transactions that write, each a seam. Its COMMIT is inside."""

    seam: Seam = staticmethod(straight)

    @override
    async def claim(self, path: str, rest: str, compression: str) -> str | Claimed | Leftover:
        call = super().claim
        return await self.seam("claim", path, lambda: call(path, rest, compression))

    @override
    async def holds(self, path: str, name: str) -> bool:
        call = super().holds
        return await self.seam("holds", path, lambda: call(path, name))

    @override
    async def register(self, name: str, file: StoredFile, registration: register.Registration) -> bool:
        call = super().register
        return await self.seam("register", registration.path, lambda: call(name, file, registration))

    @override
    async def take(self, path: str, name: str | None = None, *, unused_since: int | None = None) -> str | None:
        call = super().take
        return await self.seam("take", path, lambda: call(path, name, unused_since=unused_since))

    @override
    async def forget(self, path: str, name: str) -> None:
        call = super().forget
        await self.seam("forget", path, lambda: call(path, name))


@dataclass
class LocalPaths:
    """The store of a machine that has every path: a :class:`~pynixd.store.shared_pool.PathSource`."""

    nars: Mapping[str, bytes]
    asked: list[str] = field(default_factory=list)

    def nar(self, info: ValidPathInfo) -> Pieces:
        self.asked.append(str(info.path))
        return Pieces(self._pieces(str(info.path)))

    async def _pieces(self, path: str) -> AsyncIterator[bytes]:
        yield self.nars[path]

    async def registration(self, info: ValidPathInfo) -> register.Registration:
        async def none(_path: str) -> None:
            return None

        return await register.prepare(info, "/nix/store", (), none)


def store_path(number: int, name: str) -> str:
    return f"/nix/store/{number:032d}-{name}"


async def closure(
    paths: Mapping[str, Iterable[str]], *, large: Container[str] = (), padding: int = 0
) -> tuple[list[ValidPathInfo], LocalPaths]:
    """An info for each path with its references, in the given order, and a store that has them. Those of *large* have *padding* bytes more."""
    nars = {path: _nar(f"{path}\n".encode() + b"x" * (padding if path in large else 0)) for path in paths}
    infos = []
    for path, references in paths.items():
        info = await _info(path, nars[path])
        wanted = {type(info.path)(reference) for reference in references}
        infos.append(info.model_copy(update={"info": info.info.model_copy(update={"references": wanted})}))
    return infos, LocalPaths(nars)


def use_seam(store: SharedPoolStore, objects: dict[str, Held], seam: Seam) -> None:
    assert isinstance(store.catalog, Catalog)
    store.catalog.seam = seam
    store.bucket = Wire(objects, seam)


PATIENT = Limits(answer=100.0, statement=90.0, lock=80.0, idle_in_transaction=90.0)
"""All machines of a test run in one process. When it gets no CPU for some seconds, the one that holds a lock stands still, and
the limits of a real machine would then end the statement of another."""


@asynccontextmanager
async def machine(
    conninfo: str, objects: dict[str, Held], seam: Seam = straight, *, claim_seconds: int = 900
) -> AsyncIterator[SharedPoolStore]:
    async def ask() -> str:
        return conninfo

    async with Catalog(ask, limits=PATIENT, claim_seconds=claim_seconds) as catalog:
        store = SharedPoolStore(catalog, Wire(objects), label="pool", compression="none", ask_again=0.05)
        await store.claim()
        # From here on: the claim of the bucket has tests of its own.
        use_seam(store, objects, seam)
        yield store


async def faults_at_rest(store: SharedPoolStore, objects: Mapping[str, Held]) -> list[str]:
    """What is not consistent, when nobody writes and the sweep and the listing ran: ``check_shared_store`` of the design."""
    async with store.catalog._session() as session:  # noqa: SLF001 -- the checker shares no statement with what it checks
        rows = {
            str(path): (str(url), file_hash, size)
            for path, url, file_hash, size in await session.fetchall(
                "SELECT path, url, fileHash, fileSize FROM PynixdBucketNar"
            )
        }
        valid = {str(path) for (path,) in await session.fetchall("SELECT path FROM ValidPaths")}
    nars = {name for name in objects if name.startswith("nar/")}
    narinfos = {name: objects[name].body for name in objects if name.endswith(".narinfo")}
    faults = [f"{path} is valid and has no row" for path in valid - rows.keys()]
    faults += [f"{path} has a row and is not valid" for path in rows.keys() - valid]
    faults += [f"no row names {name}" for name in nars - {url for url, _, _ in rows.values()}]
    faults += [f"no row for {name}" for name in narinfos.keys() - {narinfo_name(path) for path in rows}]
    for path in valid & rows.keys():
        url, file_hash, size = rows[path]
        if url not in nars:
            faults.append(f"{path} has no object")
            continue
        digest = FileDigest()
        digest.update(objects[url].body)
        if (digest.nix32, digest.size) != (file_hash, size):
            faults.append(f"{path} has the wrong file in its row")
        text = narinfos.get(narinfo_name(path))
        if text is None or named_object(text) != url:
            faults.append(f"{path} has {'no narinfo' if text is None else 'the narinfo of another object'}")
    for name, text in narinfos.items():
        fields = dict(line.split(": ", 1) for line in text.decode().splitlines())
        if fields["URL"] not in nars:
            faults.append(f"{name} names an object that is gone")
        faults += [
            f"{name} refers to {reference}, which has no narinfo"
            for reference in fields["References"].split()
            if f"{StorePath(f'/nix/store/{reference}').hash_part()}.narinfo" not in narinfos
        ]
    return sorted(faults)
