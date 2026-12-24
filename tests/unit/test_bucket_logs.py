"""`BuildLogSweep`: which build logs leave a bucket store, and that none leaves before the cold tier has it."""

from __future__ import annotations

import os
import time
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

import pytest

from pynixd import bucket_logs
from pynixd.bucket_logs import LOG_GRACE, STOP_AFTER_FAULTS, BuildLogSweep
from pynixd.config import LocalBinaryCacheSpec
from pynixd.exceptions import CacheFault, NarGone
from pynixd_store import register
from pynixd_store.bucket_gc import BucketMeter, footprint
from pynixd_store.database import DatabaseError
from pynixd_store.signing import SecretKey
from tests.unit.test_bucket_content import _lab

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterable
    from pathlib import Path

    from pynixd.store import LocalBinaryCacheStore
    from pynixd_store.engine import StoreEngine
    from pynixd_store.local_store_db import LocalStoreDB


def _name(digit: int, name: str = "x.drv") -> str:
    return f"{digit:032d}-{name}"


BUILT, KEPT, UNUSED = (_name(digit) for digit in (1, 2, 3))
OUTPUT = f"/nix/store/{_name(9, 'x')}"


def _registration(path: str, deriver: str | None = None) -> register.Registration:
    return register.Registration(
        path=path,
        nar_hash=bytes([0x11]) * 32,
        registration_time=1_700_000_000,
        deriver=deriver,
        nar_size=120,
        ultimate=False,
        sigs=(),
        ca=None,
        references=frozenset(),
        derivation_outputs={},
    )


class _Bench:
    """A bucket store, a cold tier, and logs written *age* seconds ago."""

    def __init__(self, engine: StoreEngine, cache: LocalBinaryCacheStore, cold: LocalBinaryCacheStore) -> None:
        self.engine = engine
        self.cache = cache
        self.cold = cold
        self.meter = BucketMeter(cache)

    async def put(self, *names: str, age: float = 2 * LOG_GRACE) -> None:
        for name in names:
            await self.cache.put_log(name, name.encode())
            os.utime(self.cache.path / "log" / name, (time.time() - age,) * 2)

    async def sweep(self, *, archive: bool = True) -> set[str]:
        """Sweep after a listing; the logs that the sweep says stay."""
        await self.meter.measure(self.engine.db)
        sweep = BuildLogSweep(self.cache, self.engine.db, self.meter, self.cold if archive else None)
        return {found.name.removeprefix("log/") for found in await sweep.run(self.meter.logs)}

    @staticmethod
    def logs(cache: LocalBinaryCacheStore) -> set[str]:
        return {found.name for found in (cache.path / "log").glob("*")}


@asynccontextmanager
async def _bench(tmp_path: Path) -> AsyncIterator[_Bench]:
    key = tmp_path / "cold.sec"
    key.write_text(SecretKey.generate("cold-test").to_string())  # noqa: ASYNC240 -- test setup
    cold = LocalBinaryCacheSpec(path=tmp_path / "cold", secret_key=key).to_store("cold")
    await cold.start()
    async with _lab(tmp_path) as (engine, cache):
        yield _Bench(engine, cache, cold)


async def test_a_log_goes_once_its_derivation_and_all_it_built_are_gone(tmp_path: Path) -> None:
    async with _bench(tmp_path) as bench:
        await bench.engine.db.nix.register_valid_paths(
            [_registration(f"/nix/store/{KEPT}"), _registration(OUTPUT, f"/nix/store/{BUILT}")]
        )
        await bench.put(BUILT, KEPT, UNUSED)
        assert await bench.sweep() == {BUILT, KEPT}
        assert bench.logs(bench.cache) == {BUILT, KEPT}
        # Where Nix's `getBuildLogExact` reads it, whole.
        assert (bench.cold.path / "log" / UNUSED).read_bytes() == UNUSED.encode()  # noqa: ASYNC240 -- test assertion
        assert bench.logs(bench.cold) == {UNUSED}


async def test_a_store_without_a_cold_tier_deletes_the_log(tmp_path: Path) -> None:
    async with _bench(tmp_path) as bench:
        await bench.put(UNUSED)
        assert await bench.sweep(archive=False) == set()
        assert bench.logs(bench.cache) == set()
        assert bench.logs(bench.cold) == set()


async def test_a_new_log_and_a_name_that_is_no_log_stay(tmp_path: Path) -> None:
    async with _bench(tmp_path) as bench:
        await bench.put(UNUSED, age=LOG_GRACE / 2)
        (bench.cache.path / "log" / "notes.txt").write_text("a hand put it here")
        os.utime(bench.cache.path / "log" / "notes.txt", (0, 0))
        assert await bench.sweep() == {UNUSED, "notes.txt"}
        assert bench.logs(bench.cache) == {UNUSED, "notes.txt"}


async def test_the_usage_falls_with_the_logs(tmp_path: Path) -> None:
    """Counted until the next listing, six hours on, the logs that went would cost paths."""
    async with _bench(tmp_path) as bench:
        await bench.put(UNUSED)
        before = await bench.meter.measure(bench.engine.db)
        await bench.sweep()
        assert bench.meter.strays == before - footprint(len(UNUSED))
        assert await bench.meter.measure(bench.engine.db) == bench.meter.strays


@pytest.mark.parametrize("fault", [CacheFault("HTTP 503", 503), NarGone("HTTP 403", 403)])
async def test_a_log_that_cannot_be_read_stays(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: CacheFault | NarGone
) -> None:
    """S3 answers 403 for a log the credentials may not read, and the store reads that as gone."""
    async with _bench(tmp_path) as bench:
        await bench.put(UNUSED)

        async def refuse(_url: str, _compression: str) -> AsyncIterator[bytes]:
            raise fault
            yield b""

        monkeypatch.setattr(bench.cache, "stream_object", refuse)
        assert await bench.sweep() == {UNUSED}
        assert bench.logs(bench.cache) == {UNUSED}
        assert bench.logs(bench.cold) == set()


async def test_a_cold_tier_that_refuses_keeps_every_log_and_is_not_asked_for_long(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with _bench(tmp_path) as bench:
        names = {_name(digit) for digit in range(100, 200)}
        await bench.put(*names)
        asked: list[str] = []

        async def refuse(drv: str, _log: bytes) -> None:
            asked.append(drv)
            raise CacheFault("HTTP 403", 403)

        monkeypatch.setattr(bench.cold, "put_log", refuse)
        assert await bench.sweep() == names
        assert bench.logs(bench.cache) == names
        assert len(asked) < STOP_AFTER_FAULTS + bucket_logs._CONCURRENCY
        monkeypatch.undo()
        assert await bench.sweep() == set()
        assert bench.logs(bench.cold) == names


async def test_a_refused_delete_costs_its_log_alone(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async with _bench(tmp_path) as bench:
        await bench.put(BUILT, UNUSED)
        delete = bench.cache.delete_file

        async def refuse(name: str) -> None:
            if name.endswith(BUILT):
                raise CacheFault("HTTP 503", 503)
            await delete(name)

        monkeypatch.setattr(bench.cache, "delete_file", refuse)
        assert await bench.sweep() == {BUILT}
        assert bench.logs(bench.cache) == {BUILT}


async def test_a_path_that_comes_back_during_the_copy_keeps_its_log(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A rebuild writes its log under the same name: the delete would take the new one."""
    async with _bench(tmp_path) as bench:
        await bench.put(UNUSED)
        put = bench.cold.put_log

        async def rebuilt(drv: str, log: bytes) -> None:
            await put(drv, log)
            await bench.engine.db.nix.register_valid_paths([_registration(f"/nix/store/{UNUSED}")])

        monkeypatch.setattr(bench.cold, "put_log", rebuilt)
        assert await bench.sweep() == {UNUSED}
        assert bench.logs(bench.cache) == {UNUSED}


async def test_a_database_that_does_not_answer_deletes_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """After the copy, too: the second answer is the one that lets a log go."""
    async with _bench(tmp_path) as bench:
        await bench.put(UNUSED)
        tables = bench.engine.db.bucket_nar
        answers: list[set[str]] = [set()]

        async def once(_drvs: Iterable[str]) -> set[str]:
            if not answers:
                raise DatabaseError("server closed the connection unexpectedly")
            return answers.pop()

        monkeypatch.setattr(type(tables), "used_logs", staticmethod(once))
        with pytest.raises(DatabaseError):
            await bench.sweep()
        assert bench.logs(bench.cache) == {UNUSED}


async def test_the_statement_names_valid_derivations_and_derivers(store_db: LocalStoreDB) -> None:
    drvs = [f"/nix/store/{name}" for name in (BUILT, KEPT, UNUSED)]
    assert await store_db.bucket_nar.used_logs(drvs) == set()
    await store_db.nix.register_valid_paths([_registration(drvs[1]), _registration(OUTPUT, drvs[0])])
    assert await store_db.bucket_nar.used_logs(drvs) == set(drvs[:2])
    assert await store_db.bucket_nar.used_logs([]) == set()
