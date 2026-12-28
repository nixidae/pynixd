"""`docs/architecture/store-database.md` describes each table pynixd adds to a store database, and no other.

Both ways, so a new table with no section is red, and a section whose table is gone too. The picture names each table
without its prefix. It does not check that a sentence is true.
"""

from __future__ import annotations

import re
from pathlib import Path

from pynixd_store.db_migrations import TABLE_PREFIX, TARGET_VERSION, expected_tables
from pynixd_store.postgres_schema import LEASE_TABLE

DOCS = Path(__file__).resolve().parents[2] / "docs" / "architecture"
SECTION = re.compile(rf"^### `({TABLE_PREFIX}\w+)`$", re.MULTILINE)
NAMED = re.compile(rf"\b{TABLE_PREFIX}[A-Z]\w+")
NODE = re.compile(r'\[label = "([A-Z]\w+)\\n')
NIX_TABLES = {"ValidPaths", "Refs", "DerivationOutputs", "BuildTraceV3"}


def _tables() -> set[str]:
    return {*expected_tables(TARGET_VERSION), LEASE_TABLE}


def _page() -> str:
    return (DOCS / "store-database.md").read_text(encoding="utf-8")


def test_the_page_has_one_section_for_each_table() -> None:
    assert sorted(SECTION.findall(_page())) == sorted(_tables())


def test_the_page_names_no_other_table() -> None:
    assert set(NAMED.findall(_page())) <= _tables()


def test_the_picture_has_each_table() -> None:
    nodes = NODE.findall((DOCS / "store-database.dot").read_text(encoding="utf-8"))
    assert sorted(nodes) == sorted({table.removeprefix(TABLE_PREFIX) for table in _tables()} | NIX_TABLES)
