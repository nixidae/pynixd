"""The settings of the connections to the store's SQLite database (`LocalSocketStoreSpec.sqlite`)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from nix_daemon_protocol.ids import StoreId
from pynixd.config import LocalSocketStoreSpec
from pynixd.store.engine_store import EngineStore
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.sqlite_db import SQLITE_DEFAULTS, SqliteConnections


def _spec(**update: Any) -> LocalSocketStoreSpec:
    return LocalSocketStoreSpec(**{"store_id": StoreId("local"), "store_path": Path("/s"), **update})


@pytest.mark.parametrize(
    ("update", "message"),
    [
        ({"managed": False, "socket_path": "/d.sock", "sqlite": {}}, "sqlite needs a store pynixd serves"),
        ({"postgres": {"conninfo": "dbname=nix"}, "sqlite": {}}, "postgres takes no sqlite"),
        ({"sqlite": {"writers": 2}}, "Extra inputs"),
        ({"sqlite": {"readers": 0}}, "greater than or equal to 1"),
        ({"sqlite": {"readers": 65}}, "less than or equal to 64"),
        ({"sqlite": {"reader_cache_mib": 0}}, "greater than or equal to 1"),
        ({"sqlite": {"writer_cache_mib": 4097}}, "less than or equal to 4096"),
    ],
)
def test_a_block_that_would_do_nothing_or_harm_is_refused(update: dict[str, Any], message: str) -> None:
    with pytest.raises(ValidationError, match=message):
        _spec(**update)


@pytest.mark.parametrize(
    ("block", "expected"),
    [
        (None, SQLITE_DEFAULTS),
        ({}, SQLITE_DEFAULTS),
        (
            {"readers": 3, "reader_cache_mib": 4, "writer_cache_mib": 5},
            SqliteConnections(readers=3, reader_cache_mib=4, writer_cache_mib=5),
        ),
    ],
)
async def test_the_store_opens_its_database_with_the_settings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, block: dict[str, int] | None, expected: SqliteConnections
) -> None:
    opened: list[SqliteConnections] = []

    class Seen(Exception):  # noqa: N818 -- not an error
        pass

    async def capture(*_: Any, connections: SqliteConnections = SQLITE_DEFAULTS, **__: Any) -> LocalStoreDB:
        opened.append(connections)
        raise Seen

    monkeypatch.setattr(LocalStoreDB, "open", capture)
    store = EngineStore(_spec(store_path=tmp_path, sqlite=block))
    with pytest.raises(Seen):
        await store.start()
    assert opened == [expected]
