"""A store pynixd manages answers each operation it owns itself, and refuses the rest (nixidae/nixidae#1155)."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from typing import TYPE_CHECKING, Any

import pytest
from prometheus_client import REGISTRY

from nix_daemon_protocol.ensure_path import EnsurePathRequest
from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.query_path_infos import QueryPathInfosRequest
from pynixd.config import LocalSocketStoreSpec
from pynixd.exceptions import NoDaemonError, StoreClosed
from pynixd.serde import (
    IsValidPathRequest,
    IsValidPathResponse,
    QueryPathInfoRequest,
    QueryPathInfoResponse,
    QueryValidPathsRequest,
    StorePath,
)
from pynixd.store import local_store_for
from pynixd.store.served import ServedLocalStore
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.store_layout import StoreLayout

if TYPE_CHECKING:
    from pathlib import Path

    from nix_daemon_protocol.wire_ops import WireRequest

HELLO = "/nix/store/00000000000000000000000000000001-hello"
STORE = StoreId("local")


def _store_db(root: Path) -> None:
    """A store database that holds `HELLO`."""
    db_path = root / "nix" / "var" / "nix" / "db" / "db.sqlite"
    db_path.parent.mkdir(parents=True)
    with closing(sqlite3.connect(db_path)) as conn, conn:
        conn.execute(
            "CREATE TABLE ValidPaths (id INTEGER PRIMARY KEY, path TEXT UNIQUE NOT NULL, "
            "deriver TEXT, registrationTime INTEGER)",
        )
        conn.execute("INSERT INTO ValidPaths (id, path, registrationTime) VALUES (1, ?, 0)", (HELLO,))


def _store(root: Path) -> tuple[ServedLocalStore, list[Any]]:
    """A store pynixd manages, whose host's wire, faked, says every path is invalid."""
    store = local_store_for(LocalSocketStoreSpec(store_id=STORE, store_path=root, managed=True))
    asked: list[Any] = []

    async def call(
        request: WireRequest,
        suppress_last: bool = False,
        raise_on_error: bool = False,
        skip_probe: bool = False,
        keep_logs: bool = False,
    ) -> Any:
        asked.append(request)
        if isinstance(request, IsValidPathRequest):
            return IsValidPathResponse(valid=False)
        return QueryPathInfoResponse(valid=False)

    store.daemon_client.call = call  # type: ignore[method-assign]  # the daemon of this test
    return store, asked


def _count(name: str, **labels: str) -> float:
    return REGISTRY.get_sample_value(name, {"store_id": STORE, **labels}) or 0.0


@pytest.mark.anyio
class TestTheAnswers:
    async def test_pynixd_answers_without_the_daemon(self, tmp_path: Path) -> None:
        _store_db(tmp_path)
        store, asked = _store(tmp_path)
        async with await LocalStoreDB.open(StoreLayout.chroot(tmp_path)) as store.engine.db:
            answer = await store.execute(IsValidPathRequest(path=StorePath(path=HELLO)), skip_probe=True)
        assert answer.valid is True
        assert asked == []

    async def test_a_substitute_query_is_answered_from_the_catalog(self, tmp_path: Path) -> None:
        """`LocalStore::queryValidPaths` ignores `substitute` (`local-store.cc:844`).

        The daemon substitutes before it asks (`daemon.cc:377`); in pynixd the proxy does that part
        (`substitute_paths`). A query that still carries the flag, because nothing here substitutes, gets
        the catalog's answer, not a refusal for want of a daemon.
        """
        _store_db(tmp_path)
        store, asked = _store(tmp_path)
        missing = StorePath(path="/nix/store/00000000000000000000000000000002-gone")
        request = QueryValidPathsRequest(paths={StorePath(path=HELLO), missing}, substitute=1)
        async with await LocalStoreDB.open(StoreLayout.chroot(tmp_path)) as store.engine.db:
            answer = await store.execute(request, skip_probe=True)
        assert {str(path) for path in answer.paths} == {HELLO}
        assert asked == []

    async def test_an_inactive_database_falls_through_and_counts_it(self, tmp_path: Path) -> None:
        """A store that has not opened its database has no answer, its host has no daemon, and the client reads which.

        `QueryPathInfo` raised "Database not active" here: only `IsValidPath`
        checked the database before it read.
        """
        store = local_store_for(LocalSocketStoreSpec(store_id=STORE, store_path=tmp_path, managed=True))
        assert not store.db.active
        before = _count("pynixd_op_fallthrough_total", op="QueryPathInfo")
        with pytest.raises(StoreClosed, match="store local is not open, so it does not answer QueryPathInfo"):
            await store.execute(QueryPathInfoRequest(path=StorePath(path=HELLO)), skip_probe=True)
        assert _count("pynixd_op_fallthrough_total", op="QueryPathInfo") == before + 1

    async def test_a_store_that_closed_says_so(self, tmp_path: Path) -> None:
        """pynixd closes its database before its last sessions end (nixidae/nixidae#2508).

        The batch operations of pynixd reach the host on a way of their own, so one of them is here too.
        """
        _store_db(tmp_path)
        store = local_store_for(LocalSocketStoreSpec(store_id=STORE, store_path=tmp_path, managed=True))
        store.engine.db = await LocalStoreDB.open(StoreLayout.chroot(tmp_path))
        hello = StorePath(path=HELLO)
        assert (await store.execute(QueryValidPathsRequest(paths={hello}), skip_probe=True)).paths == {hello}
        await store.engine.db.close()
        for request in (QueryValidPathsRequest(paths={hello}), QueryPathInfosRequest(paths={hello})):
            with pytest.raises(StoreClosed, match="pynixd starts or stops"):
                await store.execute(request, skip_probe=True)

    async def test_an_open_store_still_names_the_missing_daemon(self, tmp_path: Path) -> None:
        """An operation nobody answers on an open store is a question for a Nix daemon, not a closed store."""
        _store_db(tmp_path)
        store = local_store_for(LocalSocketStoreSpec(store_id=STORE, store_path=tmp_path, managed=True))
        async with await LocalStoreDB.open(StoreLayout.chroot(tmp_path)) as store.engine.db:
            with pytest.raises(NoDaemonError, match="EnsurePath"):
                await store.execute(EnsurePathRequest(path=StorePath(path=HELLO)), skip_probe=True)
