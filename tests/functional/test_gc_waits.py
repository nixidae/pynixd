"""A store whose roots come from outside deletes nothing until they are all known. nixidae/nixidae#1223.

nixkube's central learns roots from Kubernetes after its start. A client that collects before would delete what an object
names.
"""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.store import local_store_for
from pynixd.store.local_engine_store import LocalEngineStore
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from pathlib import Path

WAITS_FOR = "the objects of the cluster"
COMMANDS = {
    "nix-store --gc": True,
    "nix-store --delete": True,
    "nix store gc": True,
    "nix store delete": True,
    "pynixd gc --execute": True,
    "nix-store --gc --print-dead": False,
    "nix-store --gc --print-live": False,
    "nix-store --gc --print-roots": False,
    "pynixd gc": False,
}
"""Each command, and whether it deletes."""


@pytest.mark.parametrize("command", COMMANDS)
async def test_no_client_deletes_before_the_roots_are_known(tmp_path: Path, command: str) -> None:
    root, socket, text = tmp_path / "local", tmp_path / "pynixd.sock", tmp_path / "text"
    text.write_text("named by an object that pynixd has not read")
    local = local_store_for(make_test_spec(store_path=root, no_probe=True, gc_allow_execute=True))
    assert isinstance(local, LocalEngineStore)
    local.engine.gc_waits.add(WAITS_FOR)
    async with Server(stores={StoreId("local"): local}, unix_path=socket, ssh_port=None, http_port=None):
        store = ["--store", f"unix://{socket}?root={root}"]
        _rc, out, _err, _both = await run_subproc([str(NIX_BIN), "store", "add-path", *store, str(text)])
        path = out.strip()
        program, *arguments = command.split()
        if program == "pynixd":
            words = [sys.executable, "-m", "pynixd", *arguments, "--socket", str(socket)]
        else:
            words = [str(NIX_BIN.with_name(program)), *arguments, *store]
        if "delete" in command:
            words.append(path)
        here = root / path.lstrip("/")
        deletes = COMMANDS[command]

        rc, _out, _err, both = await run_subproc(words, expected_retcode=None)
        assert here.exists(), both
        assert (rc == 0) is not deletes, both
        assert (WAITS_FOR in both) is deletes, both

        local.engine.gc_waits.discard(WAITS_FOR)
        rc, _out, _err, both = await run_subproc(words, expected_retcode=None)
        assert rc == 0, both
        # pynixd's own pass keeps a path that a client asked for a short time ago.
        assert here.exists() is (not deletes or program == "pynixd"), both
