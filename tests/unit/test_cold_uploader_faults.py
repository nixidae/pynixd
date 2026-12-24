"""`ColdUploader` lives through a database that does not answer: its loops are the daemon's, and an error ends it."""

from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import anyio

from pynixd.cold_losses import Losses, LossLog
from pynixd.cold_tier import ColdUploader
from pynixd_store.local_store_db import DatabaseError

if TYPE_CHECKING:
    from pynixd.cold_tier import ColdTier

PATH = "/nix/store/00000000000000000000000000000001-a"


class _HeldBy:
    """Refuses the first reads, then answers one uncovered path."""

    def __init__(self, refusals: int) -> None:
        self.refusals = refusals
        self.asked: list[int] = []

    async def uncovered(self, _stores: set[str], after: int) -> list[tuple[int, str]]:
        self.asked.append(after)
        if self.refusals:
            self.refusals -= 1
            raise DatabaseError("server closed the connection unexpectedly")
        return [(7, PATH)] if after < 7 else []


async def test_losses_that_could_not_be_handled_are_taken_again() -> None:
    """The newer answer for a path wins over the one put back: a row between the two is not stale."""
    losses = LossLog()
    losses.missing("old")
    losses.forgot({PATH})
    losses.forgot(set())
    batch = await losses.take()
    batch.hash_parts["old"] = 1
    losses.missing("old")
    losses.restore(batch)
    with anyio.fail_after(5):
        again = await losses.take()

    assert again.forgotten == {PATH}
    assert again.hash_parts["old"] > 1
    assert not Losses()


async def test_a_fill_the_database_refuses_is_made_by_a_later_poll() -> None:
    """The first fill and the next both fail; the third reads from the row the first would have."""
    held_by = _HeldBy(refusals=2)
    tier = SimpleNamespace(
        cold=SimpleNamespace(store_id="cold"), keys={"cold"}, _db=lambda: SimpleNamespace(held_by=held_by)
    )
    uploader = ColdUploader(cast("ColdTier", cast("Any", tier)), workers=0, poll=0.01)

    async with anyio.create_task_group() as tg:
        tg.start_soon(uploader.run)
        with anyio.fail_after(10):
            while PATH not in uploader.queue:
                await uploader.progress()
        tg.cancel_scope.cancel()

    assert held_by.asked[:3] == [0, 0, 0]
