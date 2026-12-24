"""What a collection reads of a bucket store's space: usage, what a delete frees, and what the catalog does not name."""

from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.protocol import GCAction, Verbosity
from pynixd_store.bucket_content import Listed
from pynixd_store.bucket_gc import BucketMeter, BucketPlanner, footprint, take_objects
from pynixd_store.bucket_nar_tables import HeldObject
from pynixd_store.collect import GCOptions, GCSettings
from pynixd_store.database import DatabaseError
from pynixd_store.errors import BucketFault
from pynixd_store.sql.bucket_nar import OBJECT_BLOCK
from tests.unit.test_bucket_content import HELLO, TWIN, _add, _info, _lab, _nar

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator
    from pathlib import Path

    from pynixd.store import LocalBinaryCacheStore

OTHER = "/nix/store/" + "3" * 32 + "-other"
BLOCK = OBJECT_BLOCK


async def _say_nothing(_level: Verbosity, _text: str) -> None:
    pass


def _on_disk(cache: LocalBinaryCacheStore) -> int:
    """The cache's files but `nix-cache-info`, each rounded up as a quota counts it."""
    files = [p for p in cache.path.rglob("*") if p.is_file() and p.name != "nix-cache-info"]
    return sum(footprint(p.stat().st_size) for p in files)


async def test_usage_is_what_the_bucket_holds_with_a_shared_object_once(tmp_path: Path) -> None:
    async with _lab(tmp_path) as (engine, cache):
        planner = BucketPlanner(engine.layout, engine.db, capacity=10**9, meter=BucketMeter(cache))
        assert await planner.usage() == (0, 10**9)
        shared, other = _nar(b"shared"), _nar(bytes(range(256)) * 100)
        for path, nar in ((HELLO, shared), (TWIN, shared), (OTHER, other)):
            await _add(engine, await _info(path, nar), nar)
        assert len(list((cache.path / "nar").iterdir())) == 2
        objects, used = await engine.db.bucket_nar.usage()
        assert objects == 5
        assert used == _on_disk(cache)
        assert await planner.usage() == (used, 10**9)


async def test_a_bucket_without_a_capacity_reads_no_usage(tmp_path: Path) -> None:
    """Not the disk under the catalog: that reading said nothing of the bucket."""
    async with _lab(tmp_path) as (engine, cache):
        planner = BucketPlanner(engine.layout, engine.db, capacity=None, meter=BucketMeter(cache))
        assert await planner.usage() is None
        assert planner.disk_usage() is None


async def test_what_a_plan_counts_is_what_the_delete_frees(tmp_path: Path) -> None:
    async with _lab(tmp_path) as (engine, cache):
        planner = BucketPlanner(engine.layout, engine.db, capacity=10**9, meter=BucketMeter(cache))
        nar = _nar(b"shared")
        for path in (HELLO, TWIN):
            await _add(engine, await _info(path, nar), nar)
        before = await planner.usage()
        batch, freed = await planner.take_to_free([HELLO, TWIN], 10**9) or ([], 0)
        assert batch == [HELLO, TWIN]
        await engine.collect_garbage(GCOptions(GCAction.DELETE_DEAD), settings=GCSettings(), report=_say_nothing)
        after = await planner.usage()
        assert before is not None
        assert after == (0, 10**9)
        assert freed == before[0]
        assert _on_disk(cache) == 0


def test_a_shared_object_counts_with_the_last_path_that_names_it() -> None:
    held = {HELLO: HeldObject("nar/a", 10 * BLOCK, 2), TWIN: HeldObject("nar/a", 10 * BLOCK, 2)}
    assert take_objects([HELLO], held, 10**9) == ([HELLO], BLOCK)
    assert take_objects([HELLO, TWIN, OTHER], held, 2 * BLOCK) == ([HELLO, TWIN], 12 * BLOCK)
    # A third path outside the batch names the object: it stays, whatever goes here.
    kept = {path: HeldObject("nar/a", 10 * BLOCK, 3) for path in (HELLO, TWIN)}
    assert take_objects([HELLO, TWIN], kept, 10**9) == ([HELLO, TWIN], 2 * BLOCK)
    assert take_objects([HELLO], held, 0) == ([], 0)


async def test_what_no_path_names_counts_toward_the_usage(tmp_path: Path) -> None:
    """A build log and an object from a lost catalog fill the bucket's quota; a path does not count twice."""
    async with _lab(tmp_path) as (engine, cache):
        meter = BucketMeter(cache)
        planner = BucketPlanner(engine.layout, engine.db, capacity=10**9, meter=meter)
        nar = _nar(b"hello")
        await _add(engine, await _info(HELLO, nar), nar)
        (cache.path / "log").mkdir()
        (cache.path / "log" / "x.drv").write_bytes(b"l" * (3 * BLOCK + 1))
        (cache.path / "nar" / "orphan.nar").write_bytes(b"o" * BLOCK)
        _objects, named = await engine.db.bucket_nar.usage()
        # `nix-cache-info` is one block, the log four, the orphan one.
        assert await meter.measure(engine.db) == 6 * BLOCK
        assert await planner.usage() == (named + 6 * BLOCK, 10**9)


async def test_a_catalog_that_does_not_answer_has_no_usage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A usage of zero would end a drive as reached; none makes a pass with a target delete nothing."""
    async with _lab(tmp_path) as (engine, cache):
        planner = BucketPlanner(engine.layout, engine.db, capacity=10**9, meter=BucketMeter(cache))

        async def refuse() -> tuple[int, int]:
            raise DatabaseError("server closed the connection unexpectedly")

        monkeypatch.setattr(engine.db.bucket_nar, "usage", refuse)
        assert await planner.usage() is None
        assert await planner.settled_usage() is None


def test_a_path_without_an_object_frees_nothing_and_goes_along() -> None:
    held = {TWIN: HeldObject("nar/a", BLOCK, 1)}
    assert take_objects([HELLO, TWIN], held, 1) == ([HELLO, TWIN], 2 * BLOCK)


async def test_an_add_during_the_listing_is_no_stray() -> None:
    """The listing may see an object that the catalog named only after it began. Counted as a stray, it would cost paths."""

    class Bucket:
        async def listing(self) -> AsyncGenerator[Listed]:
            yield Listed("nar/a", BLOCK, 0.0)
            yield Listed("nar/new", 2 * BLOCK, 0.0)

    sums = iter([(1, BLOCK), (2, 3 * BLOCK), (2, 3 * BLOCK), (1, BLOCK)])

    class Catalog:
        async def usage(self) -> tuple[int, int]:
            return next(sums)

    meter = BucketMeter(Bucket())  # type: ignore[arg-type]  # only the listing is asked
    db = SimpleNamespace(bucket_nar=Catalog())
    # An add, then a delete, between the two readings of the catalog.
    assert [await meter.measure(db) for _ in range(2)] == [0, 0]  # type: ignore[arg-type]  # one query


async def test_a_listing_that_fails_keeps_the_last_answer(tmp_path: Path) -> None:
    class Broken:
        async def listing(self) -> AsyncGenerator[Listed]:
            yield Listed("log/a", BLOCK, 0.0)
            raise BucketFault("the second page failed")

    async with _lab(tmp_path) as (engine, _cache):
        meter = BucketMeter(Broken())  # type: ignore[arg-type]  # only the listing is asked
        meter.strays = 7
        with pytest.raises(BucketFault):
            await meter.measure(engine.db)
        assert meter.strays == 7
