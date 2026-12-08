"""A client that names a substituter only a daemon reaches, on a store with no daemon.

pynixd has no backend for a `file://` directory it cannot read (`substituter_spec`), and asks the daemon behind it
(`DaemonSubstitution`). A store with no daemon has none to ask. The daemon route is the reference: the daemon
drops the cache it cannot read, and the client's command goes on without it.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest

from pynixd.op_routes import OpRoute
from tests.conftest import NIX_BIN, run_subproc
from tests.functional.test_local_build_parity import _serve

if TYPE_CHECKING:
    from pathlib import Path

_EXPR = (
    'derivation { name = "uncovered-substituter"; system = builtins.currentSystem; builder = "/bin/sh"; '
    'args = [ "-c" "echo built > $out" ]; }'
)

_OPS = ("BuildDerivation", "EnsurePath")

COMMANDS: dict[str, tuple[str, ...]] = {
    "build": (),
    "dry-run": ("--dry-run",),
    "repair": ("--repair",),
}


async def _run(tmp_path: Path, route: OpRoute, command: str) -> tuple[int, str]:
    spec_args: dict[str, Any] = {"daemon": False} if route is OpRoute.pynixd else {}
    serve = tmp_path / f"{command}-{route.name}"
    serve.mkdir()
    unreadable = serve / "cache"
    unreadable.mkdir(mode=0)
    try:
        async with _serve(serve, route, ops=_OPS, **spec_args) as (url, _root):
            rc, out, err, _both = await run_subproc(
                [
                    NIX_BIN,
                    "build",
                    "--store",
                    url,
                    "--impure",
                    "--no-link",
                    "--print-out-paths",
                    "--option",
                    "substituters",
                    f"file://{unreadable}",
                    *COMMANDS[command],
                    "--expr",
                    _EXPR,
                ],
                expected_retcode=None,
            )
    finally:
        unreadable.chmod(0o700)
    return rc, out if rc == 0 else err


@pytest.mark.parametrize("command", sorted(COMMANDS))
async def test_a_substituter_only_a_daemon_reaches_is_left_out_with_no_daemon(tmp_path: Path, command: str) -> None:
    there = await _run(tmp_path, OpRoute.daemon, command)
    here = await _run(tmp_path, OpRoute.pynixd, command)

    assert there[0] == 0, there
    assert here == there
