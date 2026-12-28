"""`only_no_chroot`: the store of a pool machine builds outside the sandbox, and nothing else. nixidae/nixidae#2360.

The store is at `NIX_STORE_DIR`, not at a chroot root: a chroot store always sandboxes.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from tests._conftest.reference_daemon import Side
from tests.conftest import run_subproc
from tests.functional.test_build_without_sandbox import ALONE, PROBE, _drv, _keep_store_dirs, _serve

if TYPE_CHECKING:
    from pathlib import Path

__all__ = ["_keep_store_dirs"]

FAKE = "sha256-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
FIXED = f'outputHashMode = "flat"; outputHashAlgo = "sha256"; outputHash = "{FAKE}";'


async def _build(tmp_path: Path, expr: str, *options: str, sandbox: str = "true") -> tuple[int, str]:
    async with _serve(tmp_path, Side.pynixd, sandbox, only_no_chroot=True) as (nix, env, _state):
        rc, _out, _err, both = await run_subproc(
            [*nix[:1], "build", *nix[1:], "--no-link", "--print-build-logs", *options, "--expr", expr],
            expected_retcode=None,
            env=dict(env),
            nix_config=ALONE,
        )
    return rc, both


@pytest.mark.parametrize("sandbox", ["true", "relaxed"])
async def test_a_derivation_that_asks_to_leave_the_sandbox_leaves_it(tmp_path: Path, sandbox: str) -> None:
    """`sandbox = true` is what the installer's nix.conf has, and Nix refuses the derivation there."""
    rc, said = await _build(tmp_path, _drv("only-open", PROBE, "__noChroot = true;"), sandbox=sandbox)
    assert rc == 0, said
    assert "built on host" in said


@pytest.mark.parametrize("extra", ["", FIXED], ids=["plain", "fixed"])
async def test_every_other_derivation_is_refused_whatever_the_client_sets(tmp_path: Path, extra: str) -> None:
    for options in ((), ("--option", "sandbox", "relaxed"), ("--option", "sandbox", "false")):
        rc, said = await _build(tmp_path, _drv("only-closed", PROBE, extra), *options)
        assert rc != 0
        assert "has no '__noChroot', and this store builds only derivations with '__noChroot'" in said, said
        assert "built on" not in said
