"""pynixd as its next version would be: this one, with one more additive schema step. tests.shared-store runs it.

The columns go on two tables that the pynixd without the step writes, so its inserts are tested too.
"""

from __future__ import annotations

from pynixd_store import db_migrations
from pynixd_store.db_migrations import LINK_TABLE, PATH_ACCESS_TABLE, Column, Migration

AHEAD = Migration(
    version=db_migrations.TARGET_VERSION + 1,
    name="one-step-ahead",
    statements=("CREATE TABLE IF NOT EXISTS PynixdAhead (path TEXT PRIMARY KEY)",),
    creates=("PynixdAhead",),
    columns=(Column(PATH_ACCESS_TABLE, "ahead", "INTEGER"), Column(LINK_TABLE, "ahead", "INTEGER")),
    additive=True,
)
db_migrations.MIGRATIONS = (*db_migrations.MIGRATIONS, AHEAD)
# Before any other module of pynixd reads it.
db_migrations.TARGET_VERSION = AHEAD.version

if __name__ == "__main__":
    from pynixd.__main__ import main

    main()
