"""A store root a trusted client names in `builders` builds with no Nix daemon (`build-remote.sh:20`)."""

from __future__ import annotations

import sqlite3
from typing import TYPE_CHECKING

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
