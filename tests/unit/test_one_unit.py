"""An add that fails takes its files back, and only when it knows that no row has them (nixidae/nixidae#2364)."""

from __future__ import annotations

import asyncio
import threading
from typing import TYPE_CHECKING, cast

import anyio
import pytest

from pynixd_store import add
from pynixd_store.database import DatabaseError

if TYPE_CHECKING:
    from pathlib import Path

    from pynixd_store.engine import StoreEngine

pytestmark = pytest.mark.anyio

VALID, ORPHAN = "/nix/store/a-valid", "/nix/store/b-orphan"


class Engine:
    """Answers which paths have a row, or fails."""

    def __init__(self, error: Exception | None = None) -> None:
        self.error = error

    async def query_valid_paths(self, paths: object) -> set[str]:
        del paths
        if self.error is not None:
            raise self.error
        return {VALID}


def _real(tmp_path: Path) -> dict[str, Path]:
    real = {path: tmp_path / path.rsplit("/", 1)[-1] for path in (VALID, ORPHAN)}
    for files in real.values():
        files.write_text("x")
    return real


async def test_only_a_path_without_a_row_loses_its_files(tmp_path: Path) -> None:
    real = _real(tmp_path)
    with pytest.raises(ArithmeticError):
        async with add.one_unit(cast("StoreEngine", Engine()), real):
            raise ArithmeticError
    assert (real[VALID].exists(), real[ORPHAN].exists()) == (True, False)


async def test_a_database_without_an_answer_keeps_the_files(tmp_path: Path) -> None:
    """The row can be there. The caller hears of the first error, not of this one."""
    real = _real(tmp_path)
    with pytest.raises(ArithmeticError):
        async with add.one_unit(cast("StoreEngine", Engine(DatabaseError("no slot"))), real):
            raise ArithmeticError
    assert (real[VALID].exists(), real[ORPHAN].exists()) == (True, True)


async def test_a_database_that_never_answers_keeps_the_files(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A shield is around the question, so its limit is its only end."""
    real = _real(tmp_path)
    engine = Engine()

    async def never(paths: object) -> set[str]:
        del paths
        await anyio.sleep_forever()
        return set()

    monkeypatch.setattr(engine, "query_valid_paths", never)
    monkeypatch.setattr(add, "_VALIDITY_PATIENCE_S", 0.05)
    with pytest.raises(ArithmeticError), anyio.fail_after(30):
        async with add.one_unit(cast("StoreEngine", engine), real):
            raise ArithmeticError
    assert (real[VALID].exists(), real[ORPHAN].exists()) == (True, True)


async def test_the_caller_goes_on_when_the_files_are_gone(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """It frees the path's lock then, and the next add places its files at the same path."""
    real, go, began = _real(tmp_path), threading.Event(), threading.Event()
    seen: list[bool] = []
    remove = add._remove_orphans

    def slow(orphans: list[Path]) -> None:
        began.set()
        go.wait(30)
        remove(orphans)

    monkeypatch.setattr(add, "_remove_orphans", slow)

    async def fail() -> None:
        try:
            async with add.one_unit(cast("StoreEngine", Engine()), real):
                raise ArithmeticError
        finally:
            seen.append(real[ORPHAN].exists())

    task = asyncio.create_task(fail())  # noqa: TID251 -- `Task.cancel()` is the subject
    await anyio.to_thread.run_sync(began.wait, 30)
    for _ in range(2):
        task.cancel()
        await anyio.sleep(0.02)
    assert not task.done()
    go.set()
    with anyio.fail_after(30):
        await asyncio.wait({task})
    assert seen == [False]
    assert task.cancelled()
