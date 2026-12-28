"""`migrate = false`: a pynixd that shares its store leaves each schema step to the other one. nixidae/nixidae#2310.

The older schema is a recorded version of one less: every table is there, so nothing else than the wait can stop the start.
"""

from __future__ import annotations

import contextlib
import socket
import sqlite3
from contextlib import closing
from typing import TYPE_CHECKING

import aiohttp
import anyio
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server, instance
from pynixd.exceptions import PynixdError
from pynixd.instance import StandbyStopped
from pynixd.store import local_store_for
from pynixd_store import db_migrations
from pynixd_store.db_migrations import REQUIRED_VERSION, SCHEMA_TABLE, TARGET_VERSION
from tests.conftest import make_test_spec

if TYPE_CHECKING:
    from pathlib import Path


def _server(root: Path, *, migrate: bool, http_port: int | None = None) -> Server:
    # `migrate = false` is SQLite's alone, and the module reads `db.sqlite` itself.
    spec = make_test_spec(store_path=root, no_probe=True, migrate=migrate, postgres=None)
    return Server(stores={StoreId("local"): local_store_for(spec)}, unix_path=None, ssh_port=None, http_port=http_port)


def _db(root: Path) -> Path:
    return root / "nix/var/nix/db/db.sqlite"


def _record(root: Path, version: int) -> None:
    with closing(sqlite3.connect(_db(root))) as conn, conn:
        conn.execute(f"UPDATE {SCHEMA_TABLE} SET version = ?", (version,))


def _recorded(root: Path) -> int:
    with closing(sqlite3.connect(_db(root))) as conn:
        return int(conn.execute(f"SELECT version FROM {SCHEMA_TABLE}").fetchone()[0])


@pytest.fixture
async def older(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A store whose database an older pynixd wrote."""
    monkeypatch.setattr(instance, "_SCHEMA_POLL_SECONDS", 0.05)
    async with _server(tmp_path, migrate=True):
        pass
    _record(tmp_path, REQUIRED_VERSION - 1)
    return tmp_path


def _errors(error: BaseException) -> list[BaseException]:
    if isinstance(error, BaseExceptionGroup):
        return [inner for nested in error.exceptions for inner in _errors(nested)]
    return [error]


async def _failed_start(server: Server) -> list[BaseException]:
    with pytest.raises(BaseException) as raised:  # noqa: PT011 -- a group or the error itself, read below
        async with server:
            pass
    return _errors(raised.value)


async def test_the_start_waits_until_the_other_pynixd_made_the_step(older: Path) -> None:
    started = anyio.Event()

    async def other() -> None:
        with anyio.move_on_after(1) as waited:
            await started.wait()
        assert waited.cancelled_caught, "it started on the older schema"
        assert _recorded(older) == REQUIRED_VERSION - 1
        _record(older, REQUIRED_VERSION)

    async with anyio.create_task_group() as tg:
        tg.start_soon(other)
        async with _server(older, migrate=False) as server:
            started.set()
            assert server.ctx.db is not None
            assert server.ctx.db.schema.usable


async def test_the_other_pynixd_makes_the_step(older: Path) -> None:
    """The control: with the default the same start makes the step."""
    async with _server(older, migrate=True):
        assert _recorded(older) == REQUIRED_VERSION


async def test_a_stop_ends_the_wait(older: Path) -> None:
    server = _server(older, migrate=False)
    server.stop_waiting()
    errors = await _failed_start(server)
    assert any(isinstance(error, StandbyStopped) for error in errors), errors
    assert _recorded(older) == REQUIRED_VERSION - 1


async def test_a_store_with_no_database_waits_for_one(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The new pod can come first on a new node. The wait makes no database."""
    monkeypatch.setattr(instance, "_SCHEMA_POLL_SECONDS", 0.05)

    async def other() -> None:
        await anyio.sleep(0.5)
        assert not _db(tmp_path).exists()
        async with _server(tmp_path, migrate=True):
            pass

    async with anyio.create_task_group() as tg:
        tg.start_soon(other)
        async with _server(tmp_path, migrate=False):
            assert _recorded(tmp_path) == REQUIRED_VERSION


async def test_a_program_that_opens_the_store_itself_is_refused(older: Path) -> None:
    store = local_store_for(make_test_spec(store_path=older, no_probe=True, migrate=False, postgres=None))
    with pytest.raises(PynixdError, match="'migrate' is off"):
        await store.start()
    assert _recorded(older) == REQUIRED_VERSION - 1


async def test_the_probes_say_what_the_start_waits_for(older: Path) -> None:
    with closing(socket.create_server(("127.0.0.1", 0))) as free:
        port = free.getsockname()[1]
    server = _server(older, migrate=False, http_port=port)

    async def probe(path: str) -> tuple[int, str]:
        async with (
            aiohttp.ClientSession() as session,
            session.get(f"http://127.0.0.1:{port}{path}") as answer,
        ):
            return answer.status, await answer.text()

    async def other() -> None:
        while True:
            with contextlib.suppress(aiohttp.ClientConnectionError):
                assert (await probe("/healthz"))[0] == 200
                status, text = await probe("/readyz")
                break
            await anyio.sleep(0.05)
        _record(older, REQUIRED_VERSION)
        assert status == 503
        assert f"schema version {REQUIRED_VERSION - 1}" in text

    with anyio.fail_after(30):
        async with anyio.create_task_group() as tg:
            tg.start_soon(other)
            async with server:
                assert (await probe("/healthz"))[0] == 200


async def test_an_additive_step_needs_no_wait(older: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _record(older, REQUIRED_VERSION)
    step = db_migrations.Migration(
        version=TARGET_VERSION + 1,
        name="more",
        statements=("CREATE TABLE IF NOT EXISTS PynixdMore (path TEXT PRIMARY KEY)",),
        creates=("PynixdMore",),
        additive=True,
    )
    monkeypatch.setattr(db_migrations, "MIGRATIONS", (*db_migrations.MIGRATIONS, step))
    monkeypatch.setattr(db_migrations, "TARGET_VERSION", step.version)
    async with _server(older, migrate=False) as server:
        assert server.ctx.db is not None
        assert server.ctx.db.schema.usable
        assert server.ctx.db.schema.version == REQUIRED_VERSION
    with closing(sqlite3.connect(_db(older))) as conn:
        assert conn.execute("SELECT count(*) FROM PynixdMore").fetchone() == (0,)
