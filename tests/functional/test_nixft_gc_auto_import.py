"""`autoGC()` before an import writes its NAR (`local-store.cc:1151`, `:1533`), held to three arms.

`gc-auto.sh` reaches the collection through a build. These tests reach it through the two imports
that wait for it: `addToStoreFromDump` (op 7, `nix store add-path`) and `addToStore` per path of
AddMultipleToStore (op 44, `nix copy`). The limits are `gc-auto.sh`'s: three dead paths, 100 bytes
free, `--max-free 2K`. Each path's NAR is over 2K, so one path goes and two are left, on every arm.
"""

from __future__ import annotations

import enum
from typing import TYPE_CHECKING

import pytest

from pynixd_store.autogc import FREE_SPACE_FILE
from tests._conftest.nix_config import for_test_store
from tests.conftest import NIX_BIN, run_subproc
from tests.functional._nixft import Arm, arm_store, copy_nix_tests, file_url
from tests.functional.test_build_without_sandbox import _keep_store_dirs
from tests.functional.test_nixft_gc_auto import LIMITS

if TYPE_CHECKING:
    from pathlib import Path

    from tests.functional._nixft import ArmStore

__all__ = ["_keep_store_dirs"]


class Import(enum.Enum):
    ADD_PATH = enum.auto()
    COPY = enum.auto()


async def _nix(store: ArmStore, *args: str | Path) -> str:
    _rc, out, _err, _both = await run_subproc([NIX_BIN, *args], env=dict(store.env), nix_config=store.config)
    return out.strip()


async def _valid(store: ArmStore, path: str) -> bool:
    rc, _out, _err, _both = await run_subproc(
        [NIX_BIN, "path-info", "--store", store.url, path],
        expected_retcode=None,
        env=dict(store.env),
        nix_config=store.config,
    )
    return rc == 0


@pytest.mark.parametrize("how", list(Import))
@pytest.mark.parametrize("arm", list(Arm))
async def test_an_import_short_of_min_free_collects_dead_paths_to_max_free(
    tmp_path: Path, arm: Arm, how: Import, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Of three dead paths two are left, and the imported path is valid."""
    copy_nix_tests(tmp_path, "nar-access.sh")
    source = tmp_path / "nar-access.sh"
    free = tmp_path / "fake-free"
    free.write_text("1100\n")
    monkeypatch.setenv(FREE_SPACE_FILE, str(free))
    config = for_test_store(substituters=())
    async with arm_store(tmp_path, arm, config) as store:
        garbage = [
            await _nix(store, "store", "add-path", "--store", store.url, "--name", f"garbage{n}", source)
            for n in (1, 2, 3)
        ]
        cache = file_url(tmp_path / "cache")
        if how is Import.COPY:
            fresh = await _nix(store, "store", "add-path", "--store", cache, "--name", "fresh", source)
        free.write_text("100\n")
        if how is Import.ADD_PATH:
            fresh = await _nix(store, "store", "add-path", "--store", store.url, "--name", "fresh", source, *LIMITS)
        else:
            await _nix(store, "copy", "--from", cache, "--to", store.url, "--no-check-sigs", fresh, *LIMITS)
        left = [path for path in garbage if await _valid(store, path)]
        assert await _valid(store, fresh)
    assert len(left) == 2, left
