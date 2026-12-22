"""Who writes a store (`pynixd/write_router.py`): the engine refuses by its reason table, in order; a relay forwards."""

from __future__ import annotations

from collections.abc import AsyncGenerator, AsyncIterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from nix_daemon_protocol.content_address import ContentAddress
from nix_daemon_protocol.logs import LogNext
from nix_daemon_protocol.nar_hash import NARHash
from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
from nix_daemon_protocol.protocol import Verbosity
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from nix_daemon_protocol.wire_time import Time
from pynixd.write_router import (
    Dump,
    EngineWrites,
    RelayWrites,
    Signatures,
    Write,
    WriteClient,
    _client_log,
    pynixd_import,
)
from pynixd_store.add import ImportSettings
from pynixd_store.errors import PynixdError
from pynixd_store.hintfmt import magenta
from pynixd_store.payload import Nar, Payload, Tree
from pynixd_store.source import Source

STORE = "router-test"


def _info(ca: str = "") -> ValidPathInfo:
    return ValidPathInfo(
        path=StorePath(path="/nix/store/" + "a" * 32 + "-p"),
        info=UnkeyedValidPathInfo(
            deriver=None,
            nar_hash=NARHash(hash="0" * 64),
            references=set(),
            registration_time=Time(ts=1),
            nar_size=96,
            ultimate=False,
            sigs=set(),
            ca=ContentAddress(value=ca),
        ),
    )


class _Engine:
    read_only = False

    def __init__(self, *, writable: bool = True, keeps_files: bool = True, **settings: Any) -> None:
        self.writable = writable
        self.keeps_files = keeps_files
        self._settings = ImportSettings(**settings)
        self.added: list[str] = []
        self.forgotten: list[str] = []
        self.trees: list[Path | None] = []

    async def import_nar(self, info: ValidPathInfo, payload: Payload, **_: Any) -> None:
        self.trees.append(payload.files if isinstance(payload, Tree) else None)

    async def settings(self) -> ImportSettings:
        return self._settings

    async def add_to_store(self, info: ValidPathInfo, payload: Payload, **_: Any) -> None:
        if not isinstance(payload, Nar):
            raise TypeError(f"a client's add is a NAR, not {payload!r}")
        await payload.source.skip(info.info.nar_size)
        self.added.append(str(info.path))

    def invalidate_path_info_cache_for(self, path: object) -> None:
        self.forgotten.append(str(path))


class _Daemon:
    """A stand-in `DaemonWrites`: what reached the daemon."""

    def __init__(self) -> None:
        self.added: list[str] = []

    async def add_to_store(self, info: ValidPathInfo, source: Source, **_: Any) -> None:
        await source.skip(info.info.nar_size)
        self.added.append(str(info.path))

    async def add_multiple_to_store(
        self, count: int, paths: AsyncIterator[tuple[ValidPathInfo, Source]], **_: Any
    ) -> list[ValidPathInfo]:
        infos = []
        async for info, nar in paths:
            await nar.skip(info.info.nar_size)
            infos.append(info)
        self.added.extend(str(info.path) for info in infos)
        return infos


def _router(**engine: Any) -> EngineWrites:
    return EngineWrites(
        _Engine(**engine),  # type: ignore[arg-type]  # a stand-in engine
        STORE,
        lambda info: None,
    )


def _relay(daemon: _Daemon) -> RelayWrites:
    return RelayWrites(daemon)  # type: ignore[arg-type]  # a stand-in daemon


class _Bytes:
    """A `Source` of *size* zero bytes."""

    def __init__(self, size: int) -> None:
        self.left = size

    async def read(self, n: int) -> bytes:
        taken = min(n, self.left)
        self.left -= taken
        return bytes(taken)

    async def skip(self, n: int) -> None:
        self.left -= n


async def _paths(*infos: ValidPathInfo) -> AsyncGenerator[tuple[ValidPathInfo, Source]]:
    for info in infos:
        yield info, _Bytes(info.info.nar_size)


async def test_the_engine_takes_a_plain_import() -> None:
    await _router().refuse(Write(op="AddToStoreNar", info=_info()))


async def test_the_engine_syncs_an_import_itself() -> None:
    """`fsync-store-paths` and `auto-optimise-store` are the engine's own steps (`add._move_into_place`)."""
    router = _router(auto_optimise_store=True, fsync_store_paths=True)
    await router.refuse(Write(op="AddToStoreNar", info=_info()))


async def test_the_engine_repairs_a_nar_import() -> None:
    """`LocalStore::addToStore` restores over a valid path with repair (`local-store.cc:1054`)."""
    await _router().refuse(Write(op="AddToStoreNar", repair=True, info=_info()))


async def test_the_engine_repairs_a_dump() -> None:
    """`addToStoreFromDump` restores over a valid path with repair (`local-store.cc:1249`)."""
    write = Write(op="AddToStore", repair=True, dump=Dump("x", "fixed:r:sha256", frozenset()))
    await _router().refuse(write)


async def test_the_engine_imports_a_git_path_with_git_hashing() -> None:
    write = Write(op="AddToStoreNar", info=_info("fixed:git:sha1:" + "0" * 40))
    await _router(experimental_features=frozenset({"git-hashing"})).refuse(write)


@pytest.mark.parametrize(
    ("engine", "write", "refusal"),
    [
        ({"writable": False}, Write(op="AddToStoreNar", repair=True), "the store database is not writable"),
        (
            {},
            Write(op="AddMultipleToStore", info=_info("fixed:git:sha1:" + "0" * 40)),
            f"experimental Nix feature '{magenta('git-hashing')}' is disabled; "
            f"add '--extra-experimental-features {magenta('git-hashing')}' to enable it",
        ),
    ],
)
async def test_the_engine_refuses_with_the_first_reason(engine: dict[str, Any], write: Write, refusal: str) -> None:
    """`content-address.cc:17` and `experimental-features.cc:342`: Nix's own refusal of a Git address."""
    with pytest.raises(PynixdError) as raised:
        await _router(**engine).refuse(write)
    assert str(raised.value) == refusal


async def test_add_multiple_refuses_a_path_the_engine_cannot_write() -> None:
    router = _router(writable=False)
    with pytest.raises(PynixdError, match="the store database is not writable"):
        await router.add_multiple_to_store(
            Write(op="AddMultipleToStore"), 1, _paths(_info()), dont_check_sigs=True, client=WriteClient()
        )
    engine = router.engine
    assert isinstance(engine, _Engine)
    assert engine.added == []


@pytest.mark.parametrize(("keeps_files", "given"), [(True, Path("/data/nix/store/x")), (False, None)])
async def test_an_import_offers_the_tree_only_to_an_engine_that_keeps_files(
    keeps_files: bool, given: Path | None
) -> None:
    """A bucket store's engine refuses a tree; a substitution from a local store gives one. sg1, 2026-12-14."""
    router = _router(keeps_files=keeps_files)
    await router.import_nar(_info(), _Bytes(96), dont_check_sigs=True, tree=Path("/data/nix/store/x"))
    engine = router.engine
    assert isinstance(engine, _Engine)
    assert engine.trees == [given]


async def test_pynixd_imports_follow_add_to_store_nar() -> None:
    write = pynixd_import(_info())
    assert write.op == "AddToStoreNar"
    await _router().refuse(write)


async def test_a_relay_sends_an_import_to_its_daemon_unchecked() -> None:
    """A relay checks no signature itself: its daemon checks them when it imports the path."""
    daemon = _Daemon()
    relay = _relay(daemon)
    assert await relay.signatures(_info(), {}) is Signatures.UNCHECKED
    await relay.import_nar(_info(), _Bytes(96), dont_check_sigs=True)
    assert daemon.added == [str(_info().path)]


async def test_a_relay_roots_each_path_its_daemon_added_for_the_session() -> None:
    """The session holds each path, as Nix's worker does for its client. nixidae/nixidae#1007."""
    daemon = _Daemon()
    rooted: list[str] = []

    async def root(path: str) -> None:
        rooted.append(path)

    other = _info().model_copy(update={"path": StorePath(path="/nix/store/" + "b" * 32 + "-q")})
    await _relay(daemon).add_multiple_to_store(
        Write(op="AddMultipleToStore"), 2, _paths(_info(), other), dont_check_sigs=True, client=WriteClient(root=root)
    )
    assert daemon.added == rooted == [str(_info().path), str(other.path)]


async def test_add_multiple_refuses_a_git_path_itself_and_keeps_the_path_before() -> None:
    """The loop of `daemon.cc:505`: each path is refused or taken on its own. A Git path is Nix's refusal."""
    plain = _info()
    git = _info("fixed:git:sha1:" + "0" * 40).model_copy(
        update={"path": StorePath(path="/nix/store/" + "b" * 32 + "-g")}
    )
    router = _router()
    with pytest.raises(PynixdError, match="git-hashing"):
        await router.add_multiple_to_store(
            Write(op="AddMultipleToStore"), 2, _paths(plain, git), dont_check_sigs=True, client=WriteClient()
        )
    engine = router.engine
    assert isinstance(engine, _Engine)
    assert engine.added == [str(plain.path)]


class _Client:
    """A stand-in `ClientConn`: the options SetOptions left, and what was sent."""

    def __init__(self, verbosity: Verbosity | None) -> None:
        self.options = None if verbosity is None else SimpleNamespace(verbosity=verbosity)
        self.sent: list[str] = []

    async def send(self, message: LogNext) -> None:
        self.sent.append(message.text)


@pytest.mark.parametrize(
    ("verbosity", "sent"),
    [
        (None, ["info\n"]),
        (Verbosity.ERROR, []),
        (Verbosity.TALKATIVE, ["info\n", "talkative\n"]),
    ],
)
async def test_a_line_above_the_client_verbosity_is_dropped(verbosity: Verbosity | None, sent: list[str]) -> None:
    """`TunnelLogger::log` (`daemon.cc:89`); before SetOptions the daemon's own `lvlInfo` (`logging.cc:161`)."""
    client = _Client(verbosity)
    await _client_log(client, Verbosity.INFO, "info")  # type: ignore[arg-type]  # a stand-in connection
    await _client_log(client, Verbosity.TALKATIVE, "talkative")  # type: ignore[arg-type]  # a stand-in connection
    assert client.sent == sent
