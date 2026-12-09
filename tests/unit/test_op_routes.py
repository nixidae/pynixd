"""The route of each operation of the local store: daemon or pynixd.

nixidae/nixidae#1155 moves operations from the daemon into pynixd one at a
time. The route says who answers, so an answer moves with a setting and
moves back without a revert. `pynixd/op_routes.py` says what each route does.
"""

from __future__ import annotations

import sqlite3
from contextlib import closing
from typing import TYPE_CHECKING, Any

import pytest
from prometheus_client import REGISTRY
from pydantic import ValidationError

from nix_daemon_protocol.ids import StoreId
from pynixd.config import LocalSocketStoreSpec
from pynixd.exceptions import NoDaemonError
from pynixd.op_routes import OpRoute, Owned, routes_for
from pynixd.serde import IsValidPathRequest, IsValidPathResponse, QueryPathInfoRequest, QueryPathInfoResponse, StorePath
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


def _store(root: Path, **routes: OpRoute) -> tuple[ServedLocalStore, list[Any]]:
    """A store pynixd manages, whose host's wire, faked, says every path is invalid."""
    store = local_store_for(LocalSocketStoreSpec(store_id=STORE, store_path=root, op_routes=routes, daemon=False))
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


class TestTheConfig:
    def test_an_unknown_operation_is_refused(self) -> None:
        with pytest.raises(ValidationError, match="NoSuchOp"):
            LocalSocketStoreSpec(op_routes={"NoSuchOp": OpRoute.pynixd})

    def test_a_store_without_a_database_answers_through_the_daemon(self) -> None:
        with pytest.raises(ValidationError, match="use_db"):
            LocalSocketStoreSpec(use_db=False, op_routes={"IsValidPath": OpRoute.pynixd})

    def test_a_route_to_an_operation_pynixd_cannot_answer_is_refused(self, tmp_path: Path) -> None:
        # The builds stay the daemon's longest (`docs/design/daemonless.md`).
        with pytest.raises(ValueError, match="no answer to BuildPaths"):
            _store(tmp_path, BuildPaths=OpRoute.pynixd)

    def test_the_machine_s_store_leaves_writes_to_its_daemon(self) -> None:
        assert LocalSocketStoreSpec().mode.pynixd_writes is False

    def test_a_route_to_an_answer_that_writes_needs_the_opt_in(self) -> None:
        writes = {37: Owned("own_add_signatures", default=OpRoute.pynixd, writes=True)}
        named = {"AddSignatures": OpRoute.pynixd}
        with pytest.raises(ValueError, match="pynixd_writes is off"):
            routes_for(writes, named, has_daemon=True, pynixd_writes=False)
        assert routes_for(writes, named, has_daemon=True, pynixd_writes=True).routes == {37: OpRoute.pynixd}

    def test_an_answer_that_writes_defaults_to_the_daemon_even_with_the_opt_in(self) -> None:
        """Its declared default is `pynixd`; only a route set by hand takes it."""
        writes = {37: Owned("own_add_signatures", default=OpRoute.pynixd, writes=True)}
        assert routes_for(writes, {}, has_daemon=True, pynixd_writes=True).routes == {37: OpRoute.daemon}


@pytest.mark.anyio
class TestTheRoutes:
    async def test_pynixd_answers_without_the_daemon(self, tmp_path: Path) -> None:
        _store_db(tmp_path)
        store, asked = _store(tmp_path)
        async with await LocalStoreDB.open(StoreLayout.chroot(tmp_path)) as store.engine.db:
            answer = await store.execute(IsValidPathRequest(path=StorePath(path=HELLO)), skip_probe=True)
        assert answer.valid is True
        assert asked == []

    async def test_an_inactive_database_falls_through_and_counts_it(self, tmp_path: Path) -> None:
        """A store that has not opened its database has no answer, and its host has no daemon to ask.

        `QueryPathInfo` raised "Database not active" here: only `IsValidPath`
        checked the database before it read.
        """
        store = local_store_for(LocalSocketStoreSpec(store_id=STORE, store_path=tmp_path, daemon=False))
        assert not store.db.active
        before = _count("pynixd_op_fallthrough_total", op="QueryPathInfo")
        with pytest.raises(NoDaemonError, match="QueryPathInfo"):
            await store.execute(QueryPathInfoRequest(path=StorePath(path=HELLO)), skip_probe=True)
        assert _count("pynixd_op_fallthrough_total", op="QueryPathInfo") == before + 1

    async def test_a_route_set_by_hand_needs_the_database(self, tmp_path: Path) -> None:
        store, _ = _store(tmp_path, QueryPathInfo=OpRoute.pynixd)
        with pytest.raises(RuntimeError, match="QueryPathInfo need the store database"):
            store.engine_store._refuse_routes_without_a_database()
