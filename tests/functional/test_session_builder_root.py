"""A store root a trusted client names in `builders` builds with no Nix daemon (`build-remote.sh:20`)."""

from __future__ import annotations

import sqlite3
from typing import TYPE_CHECKING

import anyio

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.store import get_current_system, local_store_for
from pynixd.store.local_engine_store import LocalEngineStore
from tests.conftest import CLIENT_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from pathlib import Path

EXPRESSION = """
derivation {{
  name = "session-root-{nonce}";
  system = "{system}";
  builder = "/bin/sh";
  args = [ "-c" "echo {nonce} > $out" ];
}}
"""


async def test_two_names_of_one_new_root_open_at_once(tmp_path: Path) -> None:
    """Two lines that differ in a feature are two stores on one root, and their starts run at once
    (nixidae/nixidae#2386). Both make the root's database."""
    local = local_store_for(make_test_spec(store_id="local", store_path=tmp_path / "local", no_probe=True))
    async with Server(
        stores={StoreId("local"): local}, unix_path=tmp_path / "pynixd.sock", ssh_port=None, http_port=None
    ) as server:
        builders = server.ctx.session_builders
        assert builders is not None
        async with anyio.create_task_group() as tg:
            for root in range(4):
                for feature in ("foo", "bar"):
                    tg.start_soon(builders.stores_for, f"{tmp_path / str(root)} {get_current_system()} - 1 1 {feature}")
        assert len(builders._open) == 8


async def test_a_client_s_store_root_builds_its_build(tmp_path: Path) -> None:
    root = tmp_path / "machine"
    nix_file = tmp_path / "build.nix"
    socket = tmp_path / "pynixd.sock"
    system = get_current_system()
    nix_file.write_text(EXPRESSION.format(nonce=tmp_path.name, system=system))  # noqa: ASYNC240 -- test setup

    local = local_store_for(make_test_spec(store_id="local", store_path=tmp_path / "local", no_probe=True))
    # A server of its own: it closes the session's store, and that store's builder, when the test ends.
    async with Server(stores={StoreId("local"): local}, unix_path=socket, ssh_port=None, http_port=None) as server:
        rc, stdout, _stderr, stdboth = await run_subproc(
            [
                str(CLIENT_BIN),
                "build",
                # Not ssh-ng: its client sends no `SetOptions`, so `builders` never reaches pynixd.
                "--store",
                f"unix://{socket}?root={tmp_path / 'local'}",
                "--builders",
                f"{root} {system}",
                "--max-jobs",
                "0",
                "--file",
                str(nix_file),
                "--no-link",
                "--print-out-paths",
            ]
        )
        assert rc == 0, f"build failed:\n{stdboth}"
        builders = server.ctx.session_builders
        assert builders is not None
        [store] = [store for store in builders._open.values() if store.spec.store_path == root]
        assert isinstance(store, LocalEngineStore), type(store).__name__

    out = stdout.strip()
    database = root / "nix" / "var" / "nix" / "db" / "db.sqlite"
    with sqlite3.connect(f"file:{database}?mode=ro", uri=True) as db:
        assert db.execute("SELECT 1 FROM ValidPaths WHERE path = ?", (out,)).fetchone() is not None
