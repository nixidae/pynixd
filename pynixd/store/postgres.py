"""The store database on a PostgreSQL server (nixidae/nixidae#1209).

psycopg loads with this module, and :mod:`pynixd.store` loads it for the first store whose spec names ``postgres``.
"""

from __future__ import annotations

import os
import socket
from typing import TYPE_CHECKING

import anyio.to_thread

from pynixd_store import sql
from pynixd_store.database import DatabaseError
from pynixd_store.lease import Lease, LeaseTiming, holder_name
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.postgres_db import PostgresBackend
from pynixd_store.sqlite_db import holds_valid_paths

if TYPE_CHECKING:
    from pynixd_store.store_layout import StoreLayout

    from ..config import PostgresSpec


def open_lease(spec: PostgresSpec) -> Lease | None:
    """The lease that *spec* names, not taken yet; ``None`` for a database that one instance writes alone."""
    lease = spec.lease
    if lease is None:
        return None
    pod = lease.holder or os.environ.get("HOSTNAME") or socket.gethostname()
    return Lease(
        spec.conninfo.get_secret_value(),
        holder_name(pod),
        LeaseTiming(ttl=lease.ttl, renew=lease.renew, grace=lease.grace),
        local_deadline=lease.local_deadline,
        checks=lease.fence_database,
        bucket_seconds=lease.bucket_seconds,
    )


async def open_postgres_db(spec: PostgresSpec, layout: StoreLayout, fence: Lease | None = None) -> LocalStoreDB:
    """Open the store database on the server that *spec* names, or raise :exc:`DatabaseError`.

    A server database with no valid path beside a ``db.sqlite`` that holds some is refused: a collection would
    find every path in the store dead and delete it. So is one beside the ``db.sqlite`` that a move renamed
    (docs/design/database-move.md). A store under a *fence* writes only while it holds the lease.
    """
    backend = PostgresBackend(
        spec.conninfo.get_secret_value(),
        sql.POSTGRES,
        max_conns=spec.max_conns,
        open_seconds=spec.open_seconds,
        fence=fence,
    )
    db = await LocalStoreDB.open_backend(backend, layout)
    try:
        if await db.fetchone(db.sql.nix.any_valid_path, ()) is None:
            if await anyio.to_thread.run_sync(holds_valid_paths, layout.db_path):
                raise DatabaseError(
                    f"{layout.db_path} holds valid paths and the PostgreSQL database holds none: stop pynixd and "
                    "run `pynixd store move-to-postgres`; with an empty database pynixd would collect every path"
                )
            # After a move, settings that name another, empty database would collect the moved store.
            if await anyio.to_thread.run_sync(holds_valid_paths, layout.moved_db_path):
                raise DatabaseError(
                    f"the store moved to PostgreSQL ({layout.moved_db_path} holds its paths), and the PostgreSQL "
                    "database holds none: the settings name another database"
                )
    except BaseException:
        await db.close()
        raise
    return db
