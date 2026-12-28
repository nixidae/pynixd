"""The ``background`` sync of new paths: docs/design/background-sync.md, nixidae/nixidae#1080."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest

from pynixd_store import background_sync
from pynixd_store.add import ImportSettings, syncs_each_path
from pynixd_store.background_sync import BackgroundSync

if TYPE_CHECKING:
    from pynixd_store.nix_tables import NixTables

STORE = Path("/nix/store")


class _Nix:
    def __init__(self) -> None:
        self.newest = 0

    async def newest_valid_path_id(self) -> int:
        return self.newest


@pytest.fixture
def synced(monkeypatch: pytest.MonkeyPatch) -> list[Path]:
    calls: list[Path] = []
    monkeypatch.setattr(background_sync, "sync_filesystem", calls.append)
    return calls


def _sync(nix: _Nix) -> BackgroundSync:
    return BackgroundSync(cast("NixTables", nix), STORE)


async def test_the_first_step_syncs_and_sets_the_mark(synced: list[Path]) -> None:
    nix = _Nix()
    nix.newest = 7
    sync = _sync(nix)
    covered_before = sync.covers
    await sync.step()
    assert (covered_before, synced, sync.mark, sync.covers) == (False, [STORE], 7, True)


async def test_an_idle_store_runs_no_syncfs(synced: list[Path]) -> None:
    """A collection can delete the newest rows; the next row still gets a larger id, so "not larger" is idle."""
    nix = _Nix()
    nix.newest = 7
    sync = _sync(nix)
    await sync.step()
    nix.newest = 5
    await sync.step()
    assert (len(synced), sync.mark) == (1, 7)
    nix.newest = 8
    await sync.step()
    assert (len(synced), sync.mark) == (2, 8)


async def test_a_failed_syncfs_leaves_the_mark(monkeypatch: pytest.MonkeyPatch) -> None:
    def fails(_directory: Path) -> None:
        raise OSError(5, "Input/output error")

    nix = _Nix()
    nix.newest = 3
    sync = _sync(nix)
    monkeypatch.setattr(background_sync, "sync_filesystem", fails)
    with pytest.raises(OSError, match="Input/output error"):
        await sync.step()
    assert (sync.mark, sync.covers) == (None, False)


async def test_each_path_syncs_until_a_step_covers_it(synced: list[Path]) -> None:
    del synced
    settings = ImportSettings(fsync_metadata=True)
    engine: Any = SimpleNamespace(background_sync=None)
    assert syncs_each_path(engine, settings), "the mode path"
    sync = _sync(_Nix())
    engine.background_sync = sync
    assert syncs_each_path(engine, settings), "before the first step"
    await sync.step()
    assert not syncs_each_path(engine, settings)
    nothing: Any = SimpleNamespace(background_sync=None)
    assert not syncs_each_path(nothing, ImportSettings(fsync_metadata=False))


async def test_a_stop_syncs_without_the_database(synced: list[Path]) -> None:
    """The server closes the store's database before the store: a stop that read the largest id synced nothing."""

    class _Closed(_Nix):
        async def newest_valid_path_id(self) -> int:
            raise AssertionError("the stop read the database")

    sync = _sync(_Closed())
    sync.mark = 4
    await sync.flush()
    assert (synced, sync.mark) == ([STORE], 4)
    assert sync.finished is not None
