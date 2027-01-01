"""Nix's statements (`pynixd_store/sql/nix.py`) on both engines: one store, the same answers.

`test_postgres_statements.py` has the server's parse of each statement.
"""

from __future__ import annotations

import dataclasses
import re
from typing import TYPE_CHECKING, Final

import anyio

from nix_daemon_protocol.signature import Signature
from pynixd_store import register
from pynixd_store.sql.nix import sqlite
from tests._conftest.engines import sqlite_store

if TYPE_CHECKING:
    from pathlib import Path

    import pytest

    from pynixd_store.local_store_db import LocalStoreDB

LIBC = "/nix/store/00000000000000000000000000000001-libc"
HELLO = "/nix/store/00000000000000000000000000000002-hello"
DRV = "/nix/store/00000000000000000000000000000003-hello.drv"
ABSENT = "/nix/store/00000000000000000000000000000009-absent"
HASH = bytes([0x11]) * 32
OTHER_HASH = bytes([0x22]) * 32
SIG_A = Signature("cache-a:YWJj")
SIG_B = Signature("cache-b:ZGVm")

READ_THE_WHOLE_STORE: Final = {
    "any_valid_path",
    "all_valid_paths",
    "path_from_nar_hash",
    "dead_drv_traces",
}
"""The statements that may scan a table: they want all of it, or Nix has no index for what they ask."""


def _registration(
    path: str, references: frozenset[str] = frozenset(), outputs: dict[str, str] | None = None
) -> register.Registration:
    return register.Registration(
        path=path,
        nar_hash=HASH,
        registration_time=1_700_000_000,
        deriver=DRV if path == HELLO else None,
        nar_size=1 << 33,
        ultimate=path == HELLO,
        sigs=(SIG_B.to_str(),) if path == HELLO else (),
        ca=None,
        references=references,
        derivation_outputs=outputs or {},
        provenance='{"type":"test"}' if path == HELLO else None,
    )


async def _store(db: LocalStoreDB) -> None:
    await db.nix.register_valid_paths(
        [
            _registration(LIBC),
            _registration(HELLO, frozenset({LIBC, HELLO})),
            _registration(DRV, outputs={"out": HELLO}),
        ]
    )


async def test_the_reads_answer_what_the_registration_wrote(store_db: LocalStoreDB) -> None:
    await _store(store_db)
    assert store_db.sql.nix.provenance

    info = await store_db.nix.path_info(HELLO)
    assert info is not None
    assert {str(r) for r in info.info.references} == {LIBC, HELLO}
    assert (str(info.info.deriver), info.info.nar_size, info.info.ultimate) == (DRV, 1 << 33, True)
    assert info.info.provenance == '{"type":"test"}'
    assert await store_db.nix.path_info(ABSENT) is None

    assert await store_db.nix.is_valid_path(LIBC)
    assert not await store_db.nix.is_valid_path(ABSENT)
    assert {str(p) for p in await store_db.nix.all_valid_paths()} == {LIBC, HELLO, DRV}
    assert {str(p) for p in await store_db.nix.valid_paths([LIBC, ABSENT])} == {LIBC}
    assert {str(p) for p in await store_db.nix.referrers(LIBC)} == {HELLO}
    assert {str(p) for p in await store_db.nix.valid_derivers(HELLO)} == {DRV}
    assert {str(p) for p in await store_db.nix.closure([HELLO])} == {LIBC, HELLO}
    sizes = await store_db.nix.closure_sizes([HELLO])
    assert {str(p): size for p, size in sizes.items()}.keys() == {LIBC, HELLO}
    assert {str(p): size for p, size in sizes.items()}[HELLO] == 1 << 33
    assert await store_db.nix.closure_sizes([ABSENT]) == {}
    closure = await store_db.nix.closure_with_info([HELLO])
    assert [str(i.path) for i in closure] == [LIBC, HELLO]
    assert {str(r) for r in closure[1].info.references} == {LIBC, HELLO}
    infos = {str(i.path): i for i in await store_db.nix.path_infos([HELLO, LIBC, ABSENT])}
    assert infos.keys() == {LIBC, HELLO}
    assert {str(r) for r in infos[HELLO].info.references} == {LIBC, HELLO}

    outputs = await store_db.nix.derivation_outputs(DRV)
    assert outputs is not None
    assert {name: str(path) for name, path in outputs.items()} == {"out": HELLO}
    assert await store_db.nix.derivation_outputs(LIBC) == {}
    assert await store_db.nix.derivation_outputs(ABSENT) is None
    maps = await store_db.nix.derivation_output_maps([DRV, LIBC])
    assert {str(d): {n: str(p) for n, p in m.items()} for d, m in maps.items()} == {DRV: {"out": HELLO}}

    lower = "/nix/store/00000000000000000000000000000002"
    assert str(await store_db.nix.path_in_range(lower, lower + "\x7f")) == HELLO
    assert await store_db.nix.path_in_range(lower + "-z", lower + "\x7f") is None
    assert await store_db.nix.path_from_nar_hash(HASH) is not None
    assert await store_db.nix.path_from_nar_hash(OTHER_HASH) is None


async def test_no_other_statement_reads_a_whole_table(tmp_path: Path) -> None:
    """``ORDER BY vp.id`` made ``closure_with_info`` read every path of the store. nixidae/nixidae#2339."""
    db = sqlite_store(tmp_path)
    scans: dict[str, list[str]] = {}
    planned = 0
    try:
        for name, statement in dataclasses.asdict(sqlite(provenance=True)).items():
            # The schema of this store has no `Realisations`, which an older Nix made.
            if not isinstance(statement, str) or "Realisations" in statement:
                continue
            named = dict.fromkeys(re.findall(r":(\w+)", statement))
            rows = await db.fetchall(f"EXPLAIN QUERY PLAN {statement}", named or (None,) * statement.count("?"))
            planned += 1
            # `c` and `closure` are the recursive tables, and a virtual table is `json_each` over the arguments. The
            # subquery is one page of the build trace: how it reads the table is a step of its own.
            found = [
                step
                for step in (str(row[3]) for row in rows)
                if step.startswith("SCAN ")
                and "VIRTUAL TABLE" not in step
                and step not in {"SCAN c", "SCAN closure", "SCAN CONSTANT ROW", "SCAN (subquery-1)"}
            ]
            if found:
                scans[name] = found
    finally:
        await db.close_db_pool()

    assert planned > 30
    assert scans.keys() == READ_THE_WHOLE_STORE, scans


async def test_the_writes_change_what_the_reads_answer(store_db: LocalStoreDB) -> None:
    await _store(store_db)
    await _store(store_db)
    assert len(await store_db.nix.all_valid_paths()) == 3

    assert await store_db.nix.add_signatures(HELLO, [SIG_A])
    assert not await store_db.nix.add_signatures(ABSENT, [SIG_A])
    info = await store_db.nix.path_info(HELLO)
    assert info is not None
    assert {sig.to_str() for sig in info.info.sigs} == {SIG_A.to_str(), SIG_B.to_str()}

    await store_db.nix.update_path_hashes(LIBC, nar_hash=OTHER_HASH, nar_size=7)
    libc = await store_db.nix.path_info(LIBC)
    assert libc is not None
    assert (libc.info.nar_hash.hash, libc.info.nar_size) == (OTHER_HASH.hex(), 7)

    trace = DRV.removeprefix("/nix/store/")
    await store_db.nix.register_drv_output(trace, "out", HELLO, [SIG_B], by_path=True)
    await store_db.nix.register_drv_output(trace, "out", HELLO, [SIG_A], by_path=True)
    found = await store_db.nix.realisation(trace, "out", by_path=True)
    assert found is not None
    assert (str(found[0]), found[1]) == (HELLO, [SIG_A.to_str(), SIG_B.to_str()])
    assert await store_db.nix.realisation(trace, "dev", by_path=True) is None

    await store_db.nix.invalidate_path(DRV)
    assert not await store_db.nix.is_valid_path(DRV)
    assert await store_db.nix.valid_derivers(HELLO) == set()


async def test_a_checked_invalidate_names_the_referrers_or_removes_the_path(store_db: LocalStoreDB) -> None:
    await _store(store_db)

    assert await store_db.nix.invalidate_path_checked(LIBC) == {HELLO}
    assert await store_db.nix.path_info(LIBC) is not None

    # HELLO refers to itself, which keeps nothing.
    assert await store_db.nix.invalidate_path_checked(HELLO) == set()
    assert await store_db.nix.path_info(HELLO) is None
    assert await store_db.nix.invalidate_path_checked(LIBC) == set()
    assert await store_db.nix.path_info(LIBC) is None
    assert await store_db.nix.invalidate_path_checked(ABSENT) == set()


async def test_a_checked_invalidate_waits_for_a_referrer_another_transaction_adds(store_db: LocalStoreDB) -> None:
    """The other registration is not committed when the check starts: its referrer counts, and no foreign key fails."""
    await store_db.nix.register_valid_paths([_registration(LIBC)])
    answers: list[set[str]] = []

    async def invalidate() -> None:
        answers.append(await store_db.nix.invalidate_path_checked(LIBC))

    async with anyio.create_task_group() as tg, store_db.backend.transaction("test") as session:
        await register.register_valid_paths(session, [_registration(HELLO, frozenset({LIBC}))])
        tg.start_soon(invalidate)
        # Time for the check to reach the lock; a late one gives the same answer.
        await anyio.sleep(0.3)
        assert answers == []

    assert answers == [{HELLO}]
    assert await store_db.nix.path_info(LIBC) is not None


async def test_a_collection_forgets_the_trace_of_a_produced_drv_it_deleted(store_db: LocalStoreDB) -> None:
    """A trace row naming a gone `.drv` goes; one naming a valid `.drv` or a gone output stays (#1837)."""
    await _store(store_db)
    produced_gone = "/nix/store/00000000000000000000000000000004-gone.drv"
    output_gone = "/nix/store/00000000000000000000000000000005-gone"
    await store_db.nix.register_drv_output("a.drv.drv", "out", produced_gone, [], by_path=True)
    await store_db.nix.register_drv_output("b.drv.drv", "out", DRV, [], by_path=True)
    await store_db.nix.register_drv_output("c.drv", "out", output_gone, [], by_path=True)

    assert await store_db.nix.forget_dead_drv_traces() == 1
    assert await store_db.nix.realisation("a.drv.drv", "out", by_path=True) is None
    kept = await store_db.nix.realisation("b.drv.drv", "out", by_path=True)
    assert kept is not None and str(kept[0]) == DRV
    gone_output = await store_db.nix.realisation("c.drv", "out", by_path=True)
    assert gone_output is not None and str(gone_output[0]) == output_gone

    await store_db.nix.invalidate_path(DRV)
    assert await store_db.nix.forget_dead_drv_traces() == 1
    assert await store_db.nix.realisation("b.drv.drv", "out", by_path=True) is None


async def test_the_search_for_dead_traces_takes_no_write_lock(
    store_db: LocalStoreDB, monkeypatch: pytest.MonkeyPatch
) -> None:
    """It reads the whole table: from disk, under the lock, it kept every writer out for 6 s on dynhetz."""
    await _store(store_db)
    await store_db.nix.register_drv_output("b.drv.drv", "out", DRV, [], by_path=True)

    def refuse(*_args: object) -> None:
        raise AssertionError("a write transaction")

    monkeypatch.setattr(store_db, "run_write", refuse)
    assert await store_db.nix.forget_dead_drv_traces() == 0


async def test_a_trace_whose_drv_came_back_since_the_search_stays(store_db: LocalStoreDB) -> None:
    await _store(store_db)
    await store_db.nix.register_drv_output("b.drv.drv", "out", DRV, [], by_path=True)
    await store_db.nix.invalidate_path(DRV)
    async with store_db.connection() as session:
        dead = await register.dead_drv_traces(session)
    assert len(dead) == 1

    await _store(store_db)
    async with store_db.backend.transaction("test") as session:
        assert await register.forget_dead_drv_traces(session, dead) == 0
    assert await store_db.nix.realisation("b.drv.drv", "out", by_path=True) is not None
