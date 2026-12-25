"""A store pynixd manages does not start on pynixd tables that a newer pynixd wrote (nixidae/nixidae#2195).

Without its tables the collector frees nothing, and on a bucket store a full bucket then fails every push.
"""

from __future__ import annotations

import sqlite3
from contextlib import closing
from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.store.local_engine_store import LocalEngineStore
from pynixd_store.db_migrations import SCHEMA_TABLE, TARGET_VERSION
from pynixd_store.errors import PynixdError
from tests.conftest import make_test_spec

if TYPE_CHECKING:
    from pathlib import Path


async def _serve(store_path: Path, socket_path: Path) -> None:
    store = LocalEngineStore(make_test_spec(store_id="local", store_path=store_path, no_probe=True))
    async with Server(stores={StoreId("local"): store}, unix_path=socket_path, ssh_port=None, http_port=None):
        pass


def _record(store_path: Path, version: int) -> None:
    with closing(sqlite3.connect(store_path / "nix" / "var" / "nix" / "db" / "db.sqlite")) as db, db:
        db.execute(f"UPDATE {SCHEMA_TABLE} SET version = ?", (version,))


def _errors(error: BaseException) -> list[BaseException]:
    if isinstance(error, BaseExceptionGroup):
        return [inner for nested in error.exceptions for inner in _errors(nested)]
    return [error]


@pytest.mark.parametrize("version", [TARGET_VERSION, TARGET_VERSION + 1])
async def test_a_newer_schema_stops_the_start(tmp_path: Path, version: int) -> None:
    """The control records this pynixd's own version, and the store starts again."""
    store_path = tmp_path / "store"
    store_path.mkdir()
    await _serve(store_path, tmp_path / "first.sock")
    _record(store_path, version)

    if version == TARGET_VERSION:
        await _serve(store_path, tmp_path / "second.sock")
        return
    with pytest.raises(BaseException) as raised:  # noqa: PT011 -- a group or the error itself, read below
        await _serve(store_path, tmp_path / "second.sock")
    refusals = [e for e in _errors(raised.value) if isinstance(e, PynixdError)]
    assert refusals, f"no PynixdError in {raised.value!r}"
    assert f"schema version {version}" in str(refusals[0])
    assert "does not start" in str(refusals[0])
