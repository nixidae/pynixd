"""The `PynixdLink` rows of a new path are part of its registration: an add waits for the turn to write once.

`docs/design/database-access.md`, step 4.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest

from pynixd_store import links_tables, register
from pynixd_store.add import FlatHasher, PlacedFile, add_dump, flat
from pynixd_store.content_address import Method
from pynixd_store.database import DatabaseError
from pynixd_store.db_migrations import SchemaState
from pynixd_store.payload import Nar
from pynixd_store.source import Pieces
from tests.unit.test_import_off_loop import CONFIG, PATH, _engine, _info, _pieces, _tree

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from pynixd_store.database import Write
    from pynixd_store.engine import StoreEngine

pytestmark = pytest.mark.anyio


def _writes(engine: StoreEngine, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The name of each write transaction of the store from here on."""
    names: list[str] = []
    run_write = engine.db.run_write

    async def noted(
        name: str, write: Write[Any], until: float | None = None, committed: Callable[[Any], None] | None = None
    ) -> Any:  # noqa: ANN401 -- the answer of whichever write it is
        names.append(name)
        return await run_write(name, write, until, committed)

    monkeypatch.setattr(engine.db, "run_write", noted)
    return names


def _entries(engine: StoreEngine) -> dict[int, str]:
    return {entry.lstat().st_ino: entry.name for entry in engine.layout.links_dir.iterdir()}


async def _add(engine: StoreEngine, nar: bytes, *, repair: bool = False, optimise: bool = True) -> None:
    await engine.add_to_store(_info(nar), Nar(Pieces(_pieces(nar))), repair=repair, auto_optimise=optimise)


def _staged(engine: StoreEngine, name: str, data: bytes) -> PlacedFile:
    staged = engine.layout.real_store_dir / f".staged-{name}"
    staged.write_bytes(data)
    hasher = FlatHasher(len(data))
    hasher.update(data)
    return flat(name, hasher.finish(staged), str(engine.layout.store_dir))


@pytest.mark.parametrize("way", ["nar", "dump", "files"])
async def test_an_add_makes_one_write_transaction(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, way: str) -> None:
    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine:

        async def config() -> dict[str, Any]:
            return CONFIG | {"auto-optimise-store": {"value": True}}

        async def root(_path: str) -> None:
            pass

        engine._read_config = config
        writes = _writes(engine, monkeypatch)
        if way == "nar":
            await _add(engine, nar)
        elif way == "dump":
            source = Pieces(_pieces(b"x" * 1000))
            await add_dump(engine, "f", Method.FLAT, "sha256", frozenset(), source, root=root)
        else:
            await engine.add_placed([_staged(engine, "one", b"1" * 1000), _staged(engine, "two", b"2" * 1000)])
        assert writes == ["register_valid_paths"]
        entries = _entries(engine)
        assert len(entries) == {"nar": 3, "dump": 1, "files": 2}[way]
        assert await engine.db.links.named(entries) == entries


async def test_what_is_more_than_one_transaction_holds_goes_before_the_registration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(links_tables, "_TRANSACTION_ROWS", 10)
    source = tmp_path / "src"
    nar = _tree(source, files=22)
    async with _engine(tmp_path / "root") as engine:
        writes = _writes(engine, monkeypatch)
        await _add(engine, nar)
        assert writes == ["LinkTables.record", "LinkTables.record", "register_valid_paths"]
        entries = _entries(engine)
        assert len(entries) == 25
        assert await engine.db.links.named(entries) == entries


async def test_rows_that_fail_before_the_registration_do_not_end_the_add(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fails(*_args: object, **_kwargs: object) -> None:
        raise DatabaseError("no space")

    monkeypatch.setattr(links_tables, "_TRANSACTION_ROWS", 1)
    monkeypatch.setattr(links_tables, "_record", fails)
    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine:
        await _add(engine, nar)
        assert await engine.is_valid_path_uncached(str(PATH))
        assert await engine.db.links.count() == 1


async def test_a_refused_registration_leaves_no_row(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async def refused(*_args: object) -> None:
        raise RuntimeError("the database refused the row")

    nar = _tree(tmp_path / "src")
    monkeypatch.setattr(register, "register_valid_paths", refused)
    async with _engine(tmp_path / "root") as engine:
        with pytest.raises(RuntimeError, match="refused the row"):
            await _add(engine, nar)
        assert await engine.db.links.count() == 0
        assert not await engine.is_valid_path_uncached(str(PATH))
        assert not engine.layout.real_path(PATH).exists()


async def test_a_refused_row_takes_the_registration_with_it(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async def beside(_links: object) -> list[dict[str, object]]:
        return [{"inode": 1, "digest": bytes(32)}, {"inode": 2, "digest": None}]

    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine:
        monkeypatch.setattr(engine.db.links, "beside", beside)
        with pytest.raises(DatabaseError, match="NOT NULL"):
            await _add(engine, nar)
        assert await engine.db.links.count() == 0
        assert not await engine.is_valid_path_uncached(str(PATH))
        assert not engine.layout.real_path(PATH).exists()


async def test_a_repair_records_its_new_entries(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine:
        await _add(engine, nar, optimise=False)
        assert await engine.db.links.count() == 0
        writes = _writes(engine, monkeypatch)
        await _add(engine, nar, repair=True)
        assert writes == ["register_valid_paths"]
        entries = _entries(engine)
        assert len(entries) == 3
        assert await engine.db.links.named(entries) == entries


async def test_an_add_goes_on_where_the_own_tables_are_not_usable(tmp_path: Path) -> None:
    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine:
        schema = engine.db.schema
        engine.db.schema = SchemaState(version=0, usable=False)
        await _add(engine, nar)
        assert await engine.is_valid_path_uncached(str(PATH))
        engine.db.schema = schema
        assert await engine.db.links.count() == 0


async def test_the_rows_are_in_the_order_of_their_inodes(tmp_path: Path) -> None:
    """Two transactions of PostgreSQL that lock the same rows in another order end one another."""
    async with _engine(tmp_path / "root") as engine:
        rows = await engine.db.links.beside([(inode, "0" * 52) for inode in (7, 5, 6)])
        assert [row["inode"] for row in rows] == [5, 6, 7]
