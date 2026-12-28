"""A relay keeps pynixd's own records in a database of pynixd's, never in its daemon's (`instance_db`).

A relay's store database is the Nix daemon's, and pynixd does not write it. The provisioner's machines, the
placement trace and the build observations are the instance's records (`docs/design/store-architecture.md`,
"Data owners"), so pynixd keeps them in a file of its own. Without one, a NixOS host in `replace` mode with
provisioning pools refused to start: "provisioning pools need the store database".
"""

from __future__ import annotations

import sqlite3
from contextlib import closing
from typing import TYPE_CHECKING, Any

from nix_daemon_protocol.ids import StoreId
from pynixd import Server, builder_platforms
from pynixd.config import ReverseAcceptorSettings
from pynixd_store.db_migrations import TABLE_PREFIX
from tests._conftest.nix_config import for_test_store
from tests._conftest.reference_daemon import relayed_daemon
from tests.conftest import make_test_spec

if TYPE_CHECKING:
    from pathlib import Path

    from pynixd.config import LocalSocketStoreSpec


def _server(relay: LocalSocketStoreSpec, tmp_path: Path, instance_db: Path, **settings: Any) -> Server:  # Any: settings
    return Server(
        stores={StoreId("local"): relay.to_store("local")},
        unix_path=tmp_path / "pynixd.sock",
        ssh_port=None,
        http_port=None,
        instance_db=instance_db,
        **settings,
    )


def _tables(db: Path) -> set[str]:
    with closing(sqlite3.connect(db)) as conn:
        return {str(row[0]) for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}


async def test_a_relay_keeps_its_records_across_a_restart(tmp_path: Path) -> None:
    root = tmp_path / "store"
    instance_db = tmp_path / "state" / "instance.sqlite"
    spec = make_test_spec(store_id="local", store_path=root, no_probe=True, nix_config=for_test_store(substituters=()))
    async with relayed_daemon(spec) as relay:
        async with _server(relay, tmp_path, instance_db) as server:
            assert server.ctx.db is None, "a relay reads no store database"
            records = server.ctx.instance_state
            assert records is not None
            await records.provisioned.record_launch("i-1", "arm", "test", "token", 1000)
        async with _server(relay, tmp_path, instance_db) as server:
            records = server.ctx.instance_state
            assert records is not None
            assert [row.id for row in await records.provisioned.live()] == ["i-1"]
    daemon_tables = _tables(root / "nix" / "var" / "nix" / "db" / "db.sqlite")
    assert "ValidPaths" in daemon_tables
    assert not {name for name in daemon_tables if name.startswith(TABLE_PREFIX)}, daemon_tables


async def test_a_restarted_relay_waits_for_a_builder_that_dialled_the_last_one(tmp_path: Path) -> None:
    """Placement queues a build for a platform in the matrix, and refuses it at once without. The new main of a
    hand-over refused every build that came before the builder dialled again (tests.upgrade `remote`)."""
    instance_db = tmp_path / "state" / "instance.sqlite"
    acceptor = ReverseAcceptorSettings(
        enabled=True, host="127.0.0.1", port=0, host_key_path=tmp_path / "key", authorized_builder_keys=None
    )
    spec = make_test_spec(
        store_id="local", store_path=tmp_path / "store", no_probe=True, nix_config=for_test_store(substituters=())
    )
    async with relayed_daemon(spec) as relay:
        async with _server(relay, tmp_path, instance_db, reverse_acceptor=acceptor) as server:
            await builder_platforms.remember(server.ctx.instance_state, "builder", {"x86_64-linux": {"remote"}})
        async with _server(relay, tmp_path, instance_db, reverse_acceptor=acceptor) as server:
            assert server.ctx.db is None, "a relay reads no store database"
            assert server.scheduler is not None
            assert server.scheduler.dynamic_feature_matrix == {"x86_64-linux": {"remote"}}
