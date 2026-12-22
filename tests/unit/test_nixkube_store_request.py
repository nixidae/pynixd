"""nixkube's store-request socket as a substituter (`pynixd/store/nixkube_store_request.py`). nixidae/nixidae#1975.

The query asks nixkube, which puts the closure's files in place; the import only registers them.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Iterable, Mapping
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import anyio
import pytest
from anyio.abc import SocketStream
from anyio.streams.buffered import BufferedByteReceiveStream

from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from pynixd.config import NixkubeStoreRequestSpec, PynixdSettings
from pynixd.exceptions import BackendError
from pynixd.store.nixkube_store_request import NixkubeStoreRequest, RegistrationError, parse_registration
from pynixd.store_url import substituter_spec
from pynixd.write_router import EngineWrites, RelayWrites
from pynixd_store.add import AddError, ImportSettings
from pynixd_store.errors import PynixdError

LIB = "/nix/store/" + "l" * 32 + "-lib"
APP = "/nix/store/" + "a" * 32 + "-app"
DRV = "/nix/store/" + "d" * 32 + "-app.drv"
HASH = "1" * 64
# `nix-store --dump-db` of APP's closure: LIB has no deriver, so its deriver line is empty.
REGISTRATION = f"{LIB}\n{HASH}\n120\n\n0\n{APP}\n{'2' * 64}\n340\n{DRV}\n2\n{APP}\n{LIB}\n"


def test_a_registration_gives_each_path_its_info() -> None:
    lib, app = parse_registration(REGISTRATION, 7)
    assert (str(lib.path), lib.info.deriver, lib.info.nar_size, lib.info.references) == (LIB, None, 120, set())
    assert str(lib.info.nar_hash) == HASH
    assert str(app.info.deriver) == DRV
    assert {str(path) for path in app.info.references} == {APP, LIB}
    assert app.info.registration_time == 7
    assert not app.info.sigs


@pytest.mark.parametrize(
    "text",
    [
        f"{LIB}\n{HASH}\n120\n\n",  # ends inside a path
        f"{LIB}\n{HASH}\nbig\n\n0\n",  # no size
        f"{LIB}\n{HASH}\n120\n\n0\n\nmore\n",  # text after the last path
    ],
)
def test_a_broken_registration_is_refused(text: str) -> None:
    with pytest.raises(RegistrationError):
        parse_registration(text, 0)


@asynccontextmanager
async def _nixkube(socket: Path, answer: Mapping[str, object]) -> AsyncIterator[list[list[str]]]:
    """A stand-in for nixkube's socket: it answers *answer* to each request, and records each request's paths."""
    asked: list[list[str]] = []

    async def handle(stream: SocketStream) -> None:
        async with stream:
            line = await BufferedByteReceiveStream(stream).receive_until(b"\n", 1 << 20)
            asked.append(json.loads(line)["paths"])
            await stream.send((json.dumps(answer) + "\n").encode())

    async def serve() -> None:
        await listener.serve(handle)

    listener = await anyio.create_unix_listener(socket)
    async with listener, anyio.create_task_group() as tg:
        tg.start_soon(serve)
        yield asked
        tg.cancel_scope.cancel()


def _store(socket: Path) -> NixkubeStoreRequest:
    return NixkubeStoreRequest(NixkubeStoreRequestSpec(store_id=StoreId("nixkube"), socket_path=socket))


async def test_a_query_asks_nixkube_once_for_the_closure(tmp_path: Path) -> None:
    socket = tmp_path / "sock"
    answer = {"paths": [LIB, APP], "added": [APP], "registration": REGISTRATION}
    async with _nixkube(socket, answer) as asked:
        store = _store(socket)
        info = await store.query_path_info(StorePath(path=APP))
        assert info is not None
        assert info.info.nar_size == 340
        # LIB came in APP's answer: no second request.
        assert await store.is_valid_path(StorePath(path=LIB))
        closure = await store.closure_infos(StorePath(path=APP))
    assert asked == [[APP]]
    assert sorted(str(info.path) for info in closure) == [APP, LIB]


async def test_a_refusal_is_no_substitute(tmp_path: Path) -> None:
    socket = tmp_path / "sock"
    async with _nixkube(socket, {"error": "the namespace takes no requests"}) as asked:
        store = _store(socket)
        with pytest.raises(BackendError, match="the namespace takes no requests"):
            await store.query_path_info(StorePath(path=APP))
        assert await store.query_valid_paths([StorePath(path=APP)]) == set()
    assert asked == [[APP], [APP]]


async def test_no_socket_is_a_backend_error(tmp_path: Path) -> None:
    with pytest.raises(BackendError, match="no answer"):
        await _store(tmp_path / "absent").query_path_info(StorePath(path=APP))


@pytest.mark.parametrize(
    ("url", "trusted"),
    [
        ("nixkube-store-request:///run/nixkube-store/sock", False),
        ("nixkube-store-request:///run/nixkube-store/sock?trusted=1", True),
    ],
)
def test_the_url_opens_the_store(url: str, trusted: bool) -> None:
    spec = substituter_spec(url, PynixdSettings())
    assert isinstance(spec, NixkubeStoreRequestSpec)
    assert spec.socket_path == Path("/run/nixkube-store/sock")
    assert spec.trusted is trusted
    assert isinstance(spec.to_store(str(spec.store_id)), NixkubeStoreRequest)


@pytest.mark.parametrize("url", ["nixkube-store-request://relative/sock", "nixkube-store-request:///run/sock?root=/x"])
def test_the_daemon_answers_a_url_pynixd_cannot_read(url: str) -> None:
    assert substituter_spec(url, PynixdSettings()) is None


class _Roots:
    def __init__(self) -> None:
        self.held: list[str] = []
        self.closed = False

    async def add(self, path: object) -> bool:
        self.held.append(str(path))
        return True

    async def close(self) -> None:
        self.closed = True


class _Engine:
    """What `register_in_place` uses of a `StoreEngine`, over a store directory in *files*."""

    read_only = False
    writable = True

    def __init__(self, files: Path, valid: Iterable[str] = (), **settings: Any) -> None:
        self.layout = SimpleNamespace(real_store_dir=files)
        self.valid = {StorePath(path=path) for path in valid}
        self._settings = ImportSettings(**settings)
        self.registered: list[str] = []
        self.roots = _Roots()

    async def settings(self) -> ImportSettings:
        return self._settings

    async def query_valid_paths(self, paths: Iterable[str]) -> set[StorePath]:
        return {StorePath(path=path) for path in paths} & self.valid

    def check_signatures(self, info: ValidPathInfo, settings: ImportSettings, *_: Any) -> None:
        raise AddError(f"cannot add path '{info.path}' because it lacks a signature by a trusted key")

    def temp_roots(self) -> _Roots:
        return self.roots

    async def register_valid_paths(self, infos: Iterable[ValidPathInfo]) -> None:
        self.registered.extend(str(info.path) for info in infos)


def _in_place(tmp_path: Path, *names: str) -> Path:
    files = tmp_path / "store"
    files.mkdir()
    for name in names:
        (files / Path(name).name).mkdir()
    return files


async def test_the_import_registers_the_files_in_place(tmp_path: Path) -> None:
    files = _in_place(tmp_path, LIB, APP)
    engine = _Engine(files, valid=[LIB], require_sigs=False)
    remembered: list[str] = []
    writes = EngineWrites(engine, "local", lambda info: remembered.append(str(info.path)))  # type: ignore[arg-type]  # a stand-in engine
    await writes.register_in_place(parse_registration(REGISTRATION, 1), dont_check_sigs=False)
    assert engine.registered == [APP]
    assert remembered == [APP]
    assert engine.roots.held == [APP]
    assert engine.roots.closed
    # Nothing written or deleted: both directories as they were.
    assert sorted(path.name for path in files.iterdir()) == sorted(Path(path).name for path in (LIB, APP))


async def test_the_import_refuses_files_not_in_place(tmp_path: Path) -> None:
    engine = _Engine(_in_place(tmp_path, LIB), require_sigs=False)
    writes = EngineWrites(engine, "local", lambda info: None)  # type: ignore[arg-type]  # a stand-in engine
    with pytest.raises(PynixdError, match="did not put its files in place"):
        await writes.register_in_place(parse_registration(REGISTRATION, 1), dont_check_sigs=False)
    assert engine.registered == []


async def test_an_untrusted_registration_names_the_fix(tmp_path: Path) -> None:
    engine = _Engine(_in_place(tmp_path, LIB, APP), require_sigs=True)
    writes = EngineWrites(engine, "local", lambda info: None)  # type: ignore[arg-type]  # a stand-in engine
    with pytest.raises(PynixdError, match=r"\?trusted=1"):
        await writes.register_in_place(parse_registration(REGISTRATION, 1), dont_check_sigs=False)
    assert engine.registered == []
    await writes.register_in_place(parse_registration(REGISTRATION, 1), dont_check_sigs=True)
    assert sorted(engine.registered) == [APP, LIB]


async def test_a_relay_registers_nothing_in_place() -> None:
    relay = RelayWrites(None)  # type: ignore[arg-type]  # the relay's daemon is never reached
    with pytest.raises(PynixdError, match="relay"):
        await relay.register_in_place(parse_registration(REGISTRATION, 1), dont_check_sigs=True)
