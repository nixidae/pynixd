"""`ColdUploader` lives through a database that does not answer: its loops are the daemon's, and an error ends it."""

from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import anyio
import anyio.lowlevel
import pytest

from pynixd.cold_losses import Losses, LossLog
from pynixd.cold_tier import ColdTier, ColdUploader
from pynixd.exceptions import CacheFault
from pynixd.gc import Collector, _Job
from pynixd.gc_activity import GCRun
from pynixd_store.local_store_db import DatabaseError

if TYPE_CHECKING:
    from nix_daemon_protocol.store_path import StorePath

PATH = "/nix/store/00000000000000000000000000000001-a"


class _HeldBy:
    """Refuses the first reads, then answers one uncovered path."""

    def __init__(self, refusals: int) -> None:
        self.refusals = refusals
        self.asked: list[int] = []

    async def newest_row(self) -> int:
        return 7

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


class _Recorded:
    """`PynixdHeldBy` as a dict of store to paths."""

    def __init__(self, rows: dict[str, set[str]]) -> None:
        self.rows = rows

    async def held(self, stores: set[str], paths: list[str]) -> set[str]:
        return set().union(*(self.rows.get(store, set()) for store in stores)) & set(paths)

    async def forget(self, store: str, paths: set[str]) -> None:
        self.rows[store] -= paths


class _Bucket:
    gc_cold_verify = True
    held_key = "cold"
    store_id = "cold"
    losses = None

    def __init__(self, holds: set[str], *, answers: bool = True) -> None:
        self._holds = holds
        self._answers = answers
        self.asked: list[str] = []

    async def holds(self, path: StorePath) -> bool:
        self.asked.append(str(path))
        await anyio.lowlevel.checkpoint()
        if not self._answers:
            raise CacheFault("HTTP 503", 503)
        return str(path) in self._holds


def _tier(bucket: _Bucket, rows: dict[str, set[str]], monkeypatch: pytest.MonkeyPatch) -> ColdTier:
    tier = ColdTier(cast("Any", bucket), [cast("Any", SimpleNamespace(held_key="stable"))], cast("Any", None))
    monkeypatch.setattr(tier, "_db", lambda: SimpleNamespace(held_by=_Recorded(rows)))
    return tier


OTHERS = [f"/nix/store/{index:032d}-other" for index in range(40)]


async def test_a_bucket_that_does_not_answer_is_one_fault_and_forgets_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    """The questions go out together: their faults came as an exception group, which the collector does not take."""
    rows = {"cold": {PATH, *OTHERS}}
    tier = _tier(_Bucket(set(), answers=False), rows, monkeypatch)

    with pytest.raises(CacheFault, match="503"):
        await tier.missing([PATH, *OTHERS])

    assert rows == {"cold": {PATH, *OTHERS}}


async def test_only_a_path_that_no_stable_store_holds_is_asked_for(monkeypatch: pytest.MonkeyPatch) -> None:
    rows = {"cold": {PATH, *OTHERS[:2]}, "stable": {OTHERS[0]}}
    bucket = _Bucket({OTHERS[1]})

    assert await _tier(bucket, rows, monkeypatch).missing([PATH, *OTHERS[:3]]) == {PATH}

    assert sorted(bucket.asked) == sorted([PATH, OTHERS[1]])
    assert rows["cold"] == set(OTHERS[:2])


@pytest.mark.parametrize(("started", "failed"), [(False, False), (True, True), (True, False)])
async def test_a_pass_deletes_nothing_while_the_cold_store_has_not_started(
    monkeypatch: pytest.MonkeyPatch, started: bool, failed: bool
) -> None:
    """A configured store is in the stores before its start ends. A cold store that still starts, or whose start
    failed, cannot answer for its paths, so the pass that would ask it deletes nothing. The control asks the bucket.
    nixidae/nixidae#2377."""
    bucket = _Bucket({PATH})
    tier = _tier(bucket, {"cold": {PATH}}, monkeypatch)
    ctx = SimpleNamespace(
        started=lambda store: started,
        failed_starts={"cold": SimpleNamespace(store=bucket)} if failed else {},
    )
    collector = Collector(cast("Any", ctx))
    job = _Job(GCRun("execute"))
    serves = started and not failed

    assert await collector._cold_still_holds(tier, [PATH], job) is serves

    assert bucket.asked == ([PATH] if serves else [])
    assert [line.text for line in job.lines] == (
        [] if serves else ["the cold tier has not started and cannot answer for its paths: this pass deletes nothing"]
    )
