"""A cleanup that fails leaves the build's own result to the client (nixidae/nixidae#2240)."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.store import local_store_for
from pynixd_store.builder.site import BuildPaths
from tests._conftest.nix_config import for_test_store
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from pathlib import Path

    from pynixd_store.builder.helpers import Helpers


@pytest.mark.parametrize(
    ("script", "code", "says"), [("echo > $out", 0, ""), ("exit 3", 1, "exit code 3")], ids=["built", "failed"]
)
async def test_a_cleanup_that_fails_does_not_replace_the_result(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, script: str, code: int, says: str
) -> None:
    refused: list[Path] = []

    async def refuse(self: BuildPaths, _helpers: Helpers | None) -> None:
        refused.append(self.top)
        raise FileNotFoundError(2, "No such file or directory", "input.drv")

    monkeypatch.setattr(BuildPaths, "remove", refuse)
    root = tmp_path / "store"
    socket = tmp_path / "pynixd.sock"
    spec = make_test_spec(
        store_id="local", store_path=root, no_probe=True, managed=True, nix_config=for_test_store(substituters=())
    )
    expr = (
        'derivation { name = "cleanup-fails"; system = builtins.currentSystem; builder = "/bin/sh"; '
        f'args = [ "-c" "{script}" ]; }}'
    )
    async with Server(
        stores={StoreId("local"): local_store_for(spec)}, unix_path=socket, ssh_port=None, http_port=None
    ):
        _rc, _out, _err, said = await run_subproc(
            [NIX_BIN, "build", "--store", f"unix://{socket}?root={root}", "--impure", "--no-link", "--expr", expr],
            expected_retcode=code,
        )
    assert refused, "no sandbox was cleaned, so this proves nothing"
    assert says in said
    assert "input.drv" not in said
