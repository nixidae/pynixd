"""Two builds that make the same content-addressed paths in opposite orders both finish."""

from __future__ import annotations

from typing import TYPE_CHECKING

import anyio
import pytest

from nix_daemon_protocol.store_path import StorePath
from pynixd_store.add import release_locks
from pynixd_store.builder.outputs import Collected, Placement, place_outputs

if TYPE_CHECKING:
    from pathlib import Path


@pytest.mark.parametrize("step", [1, -1], ids=["same-order", "opposite-order"])
async def test_both_builds_finish(tmp_path: Path, step: int) -> None:
    store = tmp_path / "store"
    store.mkdir()
    names = ["a" * 32 + "-x-b", "b" * 32 + "-x-c"]
    asked = {0: 0, 1: 0}
    both = anyio.Event()
    finished: list[int] = []

    def collected(build: int, order: list[str]) -> Collected:
        placements = []
        for n in order:
            actual = tmp_path / f"{build}-{n}"
            actual.write_text("same")
            placements.append(
                Placement(
                    path=StorePath(n),
                    scratch=StorePath("c" * 32 + n[32:]),
                    actual=actual,
                    dest=store / n,
                    locked=True,
                    fixed=None,
                )
            )
        return Collected({}, [], None, placements=placements)

    async def build(number: int, order: list[str]) -> None:
        made = collected(number, order)

        async def is_valid(_path: StorePath) -> bool:
            asked[number] += 1
            if all(asked.values()):
                both.set()
            # Each build holds its first lock before either asks for its second.
            with anyio.move_on_after(0.5):
                await both.wait()
            return False

        await place_outputs(StorePath("d" * 32 + "-x.drv"), made, repair=False, is_valid=is_valid)
        await release_locks(made.locks, delete=True)
        finished.append(number)

    with anyio.move_on_after(5):
        async with anyio.create_task_group() as tg:
            tg.start_soon(build, 0, names)
            tg.start_soon(build, 1, names[::step])
    assert sorted(finished) == [0, 1]
