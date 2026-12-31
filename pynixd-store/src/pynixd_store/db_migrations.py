"""The schema of the tables that pynixd adds to a Nix store database.

pynixd keeps its own tables in Nix's ``db.sqlite``. Nix reads its own tables by
name and never enumerates the file, so an extra table is invisible to it. The
gain is that a query can join pynixd's rows against ``ValidPaths`` in one
statement, with no second file and no attach.

**pynixd counts its schema separately from Nix.** Nix keeps its version in the
text file ``nix/var/nix/db/schema``, beside the database. pynixd keeps its own
in the ``PynixdSchema`` table, and the two never meet. pynixd does not use
``PRAGMA user_version`` either: that is one integer for the whole file, Nix does
not use it today, and two writers of one slot cannot both be right.

Every table that pynixd owns starts with ``Pynixd``. The prefix is what makes
the tables of the two programs tellable apart inside one file, and it removes
the chance that Nix later adds a table of the same plain name.

Before this module, :meth:`LocalStoreDB.open` ran ``DROP TABLE IF EXISTS
DerivationStats`` and created the table again, on every start. That is a
migration that answers every version question with "delete the data". It also
made the build statistics useless for the thing that reads them: the
scheduler asks :meth:`expected_build_ms` how long a derivation took before, and
the answer was always "no record" after a restart.

**Two pynixd of different age can share one store**, and a rollback starts an older one on a newer database. An
older pynixd refuses a version it does not know. So a step that it can ignore is :attr:`Migration.additive`: the
database keeps its version, and the step's tables and columns are the record that it ran.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final

import aiosqlite
import structlog

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from pathlib import Path

log = structlog.get_logger(__name__)

TABLE_PREFIX = "Pynixd"
"""Each table pynixd owns starts with this. See the module docstring."""

SCHEMA_TABLE = f"{TABLE_PREFIX}Schema"

_CREATE_SCHEMA_TABLE = f"""
CREATE TABLE IF NOT EXISTS {SCHEMA_TABLE} (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    version INTEGER NOT NULL,
    updatedAt INTEGER NOT NULL
)
"""

_BUSY_TIMEOUT_MS = 15_000
"""How long to wait for the write lock of the store database.

Nix waits an hour (``sqlite.cc``, ``sqlite3_busy_timeout``), because a Nix command
that cannot write has failed. pynixd waits far less, because it has an answer
that is not failure: run without the tables of this module, and keep every
other operation. A daemon that is slow to start is worse than a daemon that
starts without a statistics table.
"""


@dataclass(frozen=True, slots=True)
class Column:
    """A column a step adds to a table that an earlier step created."""

    table: str
    name: str
    type: str


_ADDITIVE_STATEMENT: Final = re.compile(
    r"CREATE TABLE IF NOT EXISTS (?P<table>\w+) |CREATE INDEX IF NOT EXISTS \w+ ON (?P<indexed>\w+) ?\("
)
_ADDITIVE_COLUMN_TYPES: Final = frozenset({"TEXT", "INTEGER", "REAL", "BLOB"})
"""A plain type takes ``NULL``: an older pynixd inserts rows without the column."""


@dataclass(frozen=True)
class Migration:
    """One step from schema version ``version - 1`` to *version*.

    *creates* and *drops* name the tables that the step adds and removes.
    They are not documentation: :func:`expected_tables` folds them to get the set of
    tables that a given version must have, and :func:`apply_migrations` compares
    that set against the file. See :func:`_repair_reason`.

    Each statement can run twice. ``ALTER TABLE ADD COLUMN`` cannot, so a new column goes into *columns*, and a run
    adds only the ones the file lacks.

    *additive* says that a pynixd without this step can still read and write the store. The database then keeps its
    version (:data:`REQUIRED_VERSION`), so that pynixd starts on it, beside a newer one or after a rollback. It is a
    promise about the rows too: the older pynixd builds, adds and deletes paths and writes none of them. Each reader
    must take a missing row as "nothing is known", and a row of a path that is gone, or that came back, as stale.
    """

    version: int
    name: str
    statements: tuple[str, ...] = ()
    creates: tuple[str, ...] = ()
    drops: tuple[str, ...] = ()
    columns: tuple[Column, ...] = ()
    additive: bool = False

    def __post_init__(self) -> None:
        if self.additive and (fault := self._not_additive()) is not None:
            raise ValueError(f"migration {self.name} is not additive: {fault}")

    def _not_additive(self) -> str | None:
        if self.drops:
            return "it drops a table"
        if not self.creates and not self.columns:
            return "it creates no table and no column, so nothing records that it ran"
        for statement in self.statements:
            match = _ADDITIVE_STATEMENT.match(statement)
            if match is None or (match["table"] or match["indexed"]) not in self.creates:
                return f"it can only create its own tables and their indexes, not {statement!r}"
            if "REFERENCES" in statement.upper():
                return "a foreign key can refuse a write of the older pynixd"
        for column in self.columns:
            if column.type not in _ADDITIVE_COLUMN_TYPES:
                return f"column {column.name} must have a plain type, not {column.type!r}"
        return None


DERIVATION_STATS_TABLE = f"{TABLE_PREFIX}DerivationStats"
DERIVATION_SHAPE_TABLE = f"{TABLE_PREFIX}DerivationShape"
"""The attribute names and features behind each shape hash, once per hash."""
BUILD_OBSERVATION_TABLE = f"{TABLE_PREFIX}BuildObservation"
BUILD_OBSERVATION_SAMPLE_TABLE = f"{TABLE_PREFIX}BuildObservationSample"
"""What each build cost, by phase, the last few per identity and store.

Raw rows, not a running average: an estimator can change, and an outlier can
go, without losing the history. nixidae/nixidae#1001.

Rule: no pruning drops the last row of an identity and store, however old.
It keeps the newest ``BUILT`` row, or the newest row if none built. A rebuild
months later still needs it, and store GC never deletes these rows.
nixidae/nixidae#1211.
"""

PLACEMENT_DECISION_TABLE = f"{TABLE_PREFIX}PlacementDecision"
"""One row per placement decision of the scheduler. nixidae/nixidae#1070."""
PLACEMENT_CANDIDATE_TABLE = f"{TABLE_PREFIX}PlacementCandidate"
PROVISIONED_INSTANCE_TABLE = f"{TABLE_PREFIX}ProvisionedInstance"
"""Every builder machine the provisioner started, live or ended, nixidae/nixidae#1198.

A row is written before the provider is asked, so a crash between the two
leaves a row that names the machine, and the next start ends it."""
"""One row per store a decision weighed or left out, keyed by the decision."""

PATH_ACCESS_TABLE = f"{TABLE_PREFIX}PathAccess"
HELD_BY_TABLE = f"{TABLE_PREFIX}HeldBy"
"""The paths a cold tier or a stable substituter answered it holds, by the store's key. nixidae/nixidae#1417.

The collector reads it in place of a network question per planned path. A row is never wrong for a
store that removes nothing, and the key names the bucket, so a move to another bucket starts empty."""
BUCKET_NAR_TABLE = f"{TABLE_PREFIX}BucketNar"
"""Where the NAR of each path of a bucket store is (:mod:`bucket_content`), and the file the narinfo names. nixidae/nixidae#1845.

A row is written before the NAR's first byte goes to the bucket, with no file hash. A row whose path is not valid
is an add that did not finish, or a delete that did not finish: the sweep removes its narinfo, and its NAR when
no other row names the same object. Two paths with one NAR hash share one object, so a delete counts by ``url``."""
LINK_TABLE = f"{TABLE_PREFIX}Link"
"""The ``.links`` entry of each inode: its name as the 32-byte digest. nixidae/nixidae#1937.

An automatic collection looks up the entries of the files it deleted here, in place of a listing of ``.links``
(6.0 s cold for 3.5M entries). The key is the inode alone: btrfs gives each subvolume its own device number. A
row is an index, never the truth: Nix's own collector and optimiser change ``.links`` without it, so each reader
checks the entry on disk, and a stale or missing row costs one listing."""
BUILDER_PLATFORM_TABLE = f"{TABLE_PREFIX}BuilderPlatform"
"""Each system a dialling builder registered, with its features (space-separated, as Nix's ``system-features``).

A new holder of the lease, or a restarted pynixd, seeds its scheduler from the rows seen recently, so a build
queues until the builder dials again. docs/design/builder-platforms.md."""
OPTIMISE_QUEUE_TABLE = f"{TABLE_PREFIX}OptimiseQueue"
"""Each valid path whose files the deferred ``auto-optimise-store`` pass has still to link (:mod:`deferred_optimise`).

The build's registration writes the row in its own transaction, so a crash keeps it. The pass deletes it when the
path is linked, or no longer valid. The files are on this machine, so the queue is this machine's."""
DRV_HASH_TABLE = f"{TABLE_PREFIX}DrvHash"
"""The proved hashes of each derivation, by its ``ValidPaths.id``: docs/design/derivation-hash-table.md. nixidae/nixidae#2371."""

UNSYNCED_TABLE = f"{TABLE_PREFIX}Unsynced"
"""Each valid path whose files may not be on the disk yet: docs/design/unsynced-paths.md. nixidae/nixidae#2404.

The registration writes the row in its own transaction, and a step deletes it after a ``syncfs``. A start after a stop of
the machine checks the paths with a row. A step compares ``seq``, never ``id``: a repair writes the files of a valid path
again, and its ``id`` stays. ``AUTOINCREMENT``, or a table that another process emptied would give a number again."""
BUCKET_ID_TABLE = f"{TABLE_PREFIX}BucketId"
"""The id of the bucket this catalog wrote, one row: :data:`bucket_content.ID_OBJECT` holds the same. nixidae/nixidae#1923.

``writtenAt`` is ``NULL`` until the object holds the id: a start that finds it ``NULL`` puts the object again, so a
crash between the row and the object refuses no later start."""
BUILD_ACCESS_TABLE = f"{TABLE_PREFIX}BuildAccess"
"""When each store path was last named as a build input.

Build-kind observations land here instead of ``PynixdPathAccess``: a build
that touches a compiler must not freshen it the way serving it to a
client does, or build garbage never ages out. Nothing reads this table
yet -- it reserves the signal for liveness -- and the planner ignores it
on purpose. Issue #65.
"""
LIVENESS_ROOT_TABLE = f"{TABLE_PREFIX}GCRoot"
LIVENESS_TABLE = f"{TABLE_PREFIX}Live"
LIVENESS_STREAK_TABLE = f"{TABLE_PREFIX}LivenessStreak"
"""When each store path was last named over the daemon protocol.

The key is the path text. The ``id`` of ``ValidPaths`` would do too: it is ``AUTOINCREMENT``, so SQLite gives no
number twice.

A new column of pynixd follows the camelCase of the database it lives in.
"""

DROP_PATH_ACCESS_INDEX: Final = "DROP INDEX IF EXISTS idx_pynixd_path_access_time"
"""An index that older releases create and no statement of any release reads. It was a quarter of what dynhetz wrote to
the WAL. Not a :class:`Migration`: an older pynixd runs without it, so the version must not move."""

MIGRATIONS: tuple[Migration, ...] = (
    Migration(
        version=1,
        name="derivation-stats",
        statements=(
            f"CREATE TABLE IF NOT EXISTS {DERIVATION_STATS_TABLE} ("
            "pname TEXT NOT NULL, "
            "platform TEXT NOT NULL, "
            "derivation_json TEXT, "
            "cpu_user_us INTEGER, "
            "cpu_system_us INTEGER, "
            "duration_ms INTEGER NOT NULL, "
            "last_built_at INTEGER NOT NULL, "
            "PRIMARY KEY (pname, platform)"
            ")",
            f"CREATE INDEX IF NOT EXISTS idx_pynixd_drv_stats_lookup ON {DERIVATION_STATS_TABLE}(pname, platform)",
            # The unprefixed table of the version that had no versions. Its
            # rows are not worth keeping: the code that made it dropped it on
            # every start, so it never held more than one run of builds.
            "DROP TABLE IF EXISTS DerivationStats",
        ),
        creates=(DERIVATION_STATS_TABLE,),
    ),
    Migration(
        version=2,
        name="path-access",
        statements=(
            f"CREATE TABLE IF NOT EXISTS {PATH_ACCESS_TABLE} ("
            "path TEXT PRIMARY KEY, "
            "lastReferencedAt INTEGER NOT NULL"
            ")",
        ),
        creates=(PATH_ACCESS_TABLE,),
    ),
    Migration(
        version=3,
        name="liveness",
        statements=(
            # The roots Nix would trace, as the mirror last saw them. `link`
            # is the filesystem link for stable roots; volatile roots
            # (`proc`, `temp`) never land here -- they join the closure
            # query as a parameter, because they change every pass and
            # writing them would churn the table for no reader.
            f"CREATE TABLE IF NOT EXISTS {LIVENESS_ROOT_TABLE} ("
            "link TEXT PRIMARY KEY, "
            "target TEXT NOT NULL, "
            "kind TEXT NOT NULL"
            ")",
            f"CREATE INDEX IF NOT EXISTS idx_pynixd_gcroot_kind ON {LIVENESS_ROOT_TABLE}(kind)",
            # The collector keeps the live set in memory and does not use this table. An older pynixd writes it on
            # each pass, so to drop it would break a rollback.
            f"CREATE TABLE IF NOT EXISTS {LIVENESS_TABLE} (path TEXT PRIMARY KEY, epoch INTEGER NOT NULL)",
            f"CREATE INDEX IF NOT EXISTS idx_pynixd_live_epoch ON {LIVENESS_TABLE}(epoch)",
        ),
        creates=(LIVENESS_ROOT_TABLE, LIVENESS_TABLE),
    ),
    Migration(
        version=4,
        name="liveness-streak",
        statements=(
            # Nothing reads or writes this table. Dropping it takes a migration, and a new schema version refuses
            # the hand-over of a running pynixd.
            f"CREATE TABLE IF NOT EXISTS {LIVENESS_STREAK_TABLE} ("
            "id INTEGER PRIMARY KEY CHECK (id = 1), "
            "agreements INTEGER NOT NULL, "
            "divergences INTEGER NOT NULL, "
            "checks INTEGER NOT NULL, "
            "live INTEGER NOT NULL, "
            "updatedAt INTEGER NOT NULL"
            ")",
        ),
        creates=(LIVENESS_STREAK_TABLE,),
    ),
    Migration(
        version=5,
        name="build-access",
        statements=(
            f"CREATE TABLE IF NOT EXISTS {BUILD_ACCESS_TABLE} ("
            "path TEXT PRIMARY KEY, "
            "lastBuildReferencedAt INTEGER NOT NULL"
            ")",
        ),
        creates=(BUILD_ACCESS_TABLE,),
    ),
    Migration(
        version=6,
        name="single access table",
        statements=(
            # The build table never earned a reader: freshness for build
            # inputs rejoined the access table instead, expanded by
            # context-specific closures at flush. Its rows die with it;
            # they were a signal, never a record anyone owned.
            f"DROP TABLE IF EXISTS {BUILD_ACCESS_TABLE}",
        ),
        creates=(),
        drops=(BUILD_ACCESS_TABLE,),
    ),
    Migration(
        version=7,
        name="build-observations",
        statements=(
            f"CREATE TABLE IF NOT EXISTS {DERIVATION_SHAPE_TABLE} ("
            "shape TEXT PRIMARY KEY, "
            "keys TEXT NOT NULL, "
            "features TEXT NOT NULL"
            ")",
            f"CREATE TABLE IF NOT EXISTS {BUILD_OBSERVATION_TABLE} ("
            "id INTEGER PRIMARY KEY, "
            "name TEXT NOT NULL, "
            "system TEXT NOT NULL, "
            "shape TEXT NOT NULL, "
            "storeId TEXT NOT NULL, "
            "status INTEGER NOT NULL, "
            "queuedMs INTEGER, "
            "inputsMs INTEGER, "
            "inputsBytes INTEGER, "
            "buildMs INTEGER, "
            "cpuUserUs INTEGER, "
            "cpuSystemUs INTEGER, "
            "pullMs INTEGER, "
            "pullBytes INTEGER, "
            "finishedAt INTEGER NOT NULL"
            ")",
            f"CREATE INDEX IF NOT EXISTS idx_pynixd_build_observation_identity ON {BUILD_OBSERVATION_TABLE}"
            "(name, system, shape, storeId, finishedAt)",
            # One row per pname and platform, overwritten by each build, and
            # read by no decision. The observations replace it.
            f"DROP TABLE IF EXISTS {DERIVATION_STATS_TABLE}",
        ),
        creates=(DERIVATION_SHAPE_TABLE, BUILD_OBSERVATION_TABLE),
        drops=(DERIVATION_STATS_TABLE,),
    ),
    Migration(
        version=8,
        name="build-observations-by-store",
        statements=(
            # A store's link rates read its newest rows across every identity.
            f"CREATE INDEX IF NOT EXISTS idx_pynixd_build_observation_store ON {BUILD_OBSERVATION_TABLE}(storeId, id)",
        ),
    ),
    Migration(
        version=9,
        name="placement-trace",
        statements=(
            f"CREATE TABLE IF NOT EXISTS {PLACEMENT_DECISION_TABLE} ("
            "id INTEGER PRIMARY KEY, "
            "decidedAtMs INTEGER NOT NULL, "
            "passId INTEGER NOT NULL, "
            "buildId TEXT NOT NULL, "
            "attempt INTEGER NOT NULL, "
            "drvPath TEXT NOT NULL, "
            "name TEXT NOT NULL, "
            "system TEXT NOT NULL, "
            "shape TEXT NOT NULL, "
            "outcome TEXT NOT NULL, "
            "reason TEXT, "
            "chosenStoreId TEXT, "
            "queuedMs INTEGER NOT NULL, "
            "expectedBuildMs INTEGER, "
            "preferLocal INTEGER NOT NULL, "
            "localCanBuild INTEGER NOT NULL, "
            "localSlotFull INTEGER, "
            "localWaitMs INTEGER, "
            "weights TEXT NOT NULL, "
            "observationId INTEGER"
            ")",
            f"CREATE INDEX IF NOT EXISTS idx_pynixd_placement_decision_build ON {PLACEMENT_DECISION_TABLE}(buildId)",
            f"CREATE TABLE IF NOT EXISTS {PLACEMENT_CANDIDATE_TABLE} ("
            "decisionId INTEGER NOT NULL, "
            "storeId TEXT NOT NULL, "
            "rank INTEGER, "
            "reason TEXT, "
            "chosen INTEGER NOT NULL, "
            "roomy INTEGER, "
            "failedHere INTEGER NOT NULL, "
            "cpuUtilization REAL, "
            "cpuIdlePoints REAL, "
            "cpuPsi REAL, "
            "cpuPsiPoints REAL, "
            "ioPsi REAL, "
            "ioPsiPoints REAL, "
            "unmonitoredPoints REAL, "
            "inFlight INTEGER, "
            "concurrencyPoints REAL, "
            "assignedThisPass INTEGER, "
            "herdPoints REAL, "
            "scorePenalty REAL, "
            "loadScore REAL, "
            "threshold REAL, "
            "passed INTEGER, "
            "transferSeconds REAL, "
            "transferPoints REAL, "
            "priority REAL, "
            "finalScore REAL, "
            "inputsBytes INTEGER, "
            "pullBytes INTEGER, "
            "sendBytesPerS REAL, "
            "receiveBytesPerS REAL, "
            "dispatchMs INTEGER, "
            "buildMs INTEGER, "
            "buildSource TEXT, "
            "shipMs INTEGER, "
            "pullMs INTEGER, "
            "slotWaitMs INTEGER, "
            "totalMs INTEGER, "
            "PRIMARY KEY (decisionId, storeId)"
            ") WITHOUT ROWID",
        ),
        creates=(PLACEMENT_DECISION_TABLE, PLACEMENT_CANDIDATE_TABLE),
    ),
    Migration(
        version=10,
        name="build-observation-resources",
        # What the builder measured, nixidae/nixidae#1187. A row from before has none.
        columns=(
            Column(BUILD_OBSERVATION_TABLE, "resourceSource", "TEXT"),
            Column(BUILD_OBSERVATION_TABLE, "peakMemoryBytes", "INTEGER"),
            Column(BUILD_OBSERVATION_TABLE, "ioReadBytes", "INTEGER"),
            Column(BUILD_OBSERVATION_TABLE, "ioWriteBytes", "INTEGER"),
            Column(BUILD_OBSERVATION_TABLE, "cpuStallUs", "INTEGER"),
            Column(BUILD_OBSERVATION_TABLE, "memoryStallUs", "INTEGER"),
            Column(BUILD_OBSERVATION_TABLE, "ioStallUs", "INTEGER"),
        ),
    ),
    Migration(
        version=11,
        name="build-observation-samples",
        # The builder's time series, nixidae/nixidae#1187; pruned with its observation.
        statements=(
            f"CREATE TABLE IF NOT EXISTS {BUILD_OBSERVATION_SAMPLE_TABLE} ("
            "observationId INTEGER NOT NULL, "
            "atMs INTEGER NOT NULL, "
            "cpuUs INTEGER NOT NULL, "
            "memoryBytes INTEGER NOT NULL, "
            "ioReadBytes INTEGER NOT NULL, "
            "ioWriteBytes INTEGER NOT NULL, "
            "PRIMARY KEY (observationId, atMs)"
            ") WITHOUT ROWID",
        ),
        creates=(BUILD_OBSERVATION_SAMPLE_TABLE,),
    ),
    Migration(
        version=12,
        name="build-observation-host-cost",
        # A VM build's VMM, as the host measured it, nixidae/nixidae#1187. A row from before has none.
        columns=(
            Column(BUILD_OBSERVATION_TABLE, "hostResourceSource", "TEXT"),
            Column(BUILD_OBSERVATION_TABLE, "hostCpuUserUs", "INTEGER"),
            Column(BUILD_OBSERVATION_TABLE, "hostCpuSystemUs", "INTEGER"),
            Column(BUILD_OBSERVATION_TABLE, "hostPeakMemoryBytes", "INTEGER"),
        ),
    ),
    Migration(
        version=13,
        name="provisioned-instances",
        statements=(
            f"CREATE TABLE IF NOT EXISTS {PROVISIONED_INSTANCE_TABLE} ("
            "id TEXT PRIMARY KEY, "
            "pool TEXT NOT NULL, "
            "provider TEXT NOT NULL, "
            "providerId TEXT, "
            "state TEXT NOT NULL, "
            "tokenSha256 TEXT NOT NULL, "
            "launchedAtMs INTEGER NOT NULL, "
            "registeredAtMs INTEGER, "
            "storeId TEXT, "
            "endedAtMs INTEGER, "
            "endReason TEXT"
            ")",
            f"CREATE INDEX IF NOT EXISTS idx_pynixd_provisioned_instance_live ON {PROVISIONED_INSTANCE_TABLE}(endedAtMs)",
        ),
        creates=(PROVISIONED_INSTANCE_TABLE,),
    ),
    Migration(
        version=14,
        name="held-by",
        statements=(
            f"CREATE TABLE IF NOT EXISTS {HELD_BY_TABLE} ("
            "store TEXT NOT NULL, "
            "path TEXT NOT NULL, "
            "recordedAt INTEGER NOT NULL, "
            "PRIMARY KEY (store, path)"
            ")",
        ),
        creates=(HELD_BY_TABLE,),
    ),
    Migration(
        version=15,
        name="build-observation-cores",
        # The cores a build ran with, nixidae/nixidae#1558. A row from before has none.
        columns=(Column(BUILD_OBSERVATION_TABLE, "cores", "INTEGER"),),
    ),
    Migration(
        version=16,
        name="build-observation-oom-kills",
        # The processes the OOM killer ended in an attempt, nixidae/nixidae#1558. A row from before has none.
        columns=(Column(BUILD_OBSERVATION_TABLE, "oomKills", "INTEGER"),),
    ),
    Migration(
        version=17,
        name="bucket-nar",
        statements=(
            f"CREATE TABLE IF NOT EXISTS {BUCKET_NAR_TABLE} ("
            "path TEXT PRIMARY KEY, "
            "url TEXT NOT NULL, "
            "compression TEXT NOT NULL, "
            "fileHash TEXT, "
            "fileSize INTEGER"
            ")",
            f"CREATE INDEX IF NOT EXISTS idx_pynixd_bucket_nar_url ON {BUCKET_NAR_TABLE}(url)",
        ),
        creates=(BUCKET_NAR_TABLE,),
    ),
    Migration(
        version=18,
        name="links",
        statements=(
            f"CREATE TABLE IF NOT EXISTS {LINK_TABLE} (inode INTEGER PRIMARY KEY, digest BLOB NOT NULL CHECK (length(digest) = 32))",
        ),
        creates=(LINK_TABLE,),
    ),
    Migration(
        version=19,
        name="builder-platforms",
        statements=(
            f"CREATE TABLE IF NOT EXISTS {BUILDER_PLATFORM_TABLE} ("
            "storeId TEXT NOT NULL, "
            "system TEXT NOT NULL, "
            "features TEXT NOT NULL, "
            "seenMs INTEGER NOT NULL, "
            "PRIMARY KEY (storeId, system)"
            ")",
        ),
        creates=(BUILDER_PLATFORM_TABLE,),
    ),
    Migration(
        version=20,
        name="optimise-queue",
        statements=(
            f"CREATE TABLE IF NOT EXISTS {OPTIMISE_QUEUE_TABLE} (path TEXT PRIMARY KEY, queuedAt INTEGER NOT NULL)",
        ),
        creates=(OPTIMISE_QUEUE_TABLE,),
    ),
    Migration(
        version=21,
        name="bucket-id",
        statements=(
            f"CREATE TABLE IF NOT EXISTS {BUCKET_ID_TABLE} ("
            "id INTEGER PRIMARY KEY CHECK (id = 1), "
            "bucketId TEXT NOT NULL, "
            "writtenAt INTEGER"
            ")",
        ),
        creates=(BUCKET_ID_TABLE,),
    ),
    Migration(
        version=22,
        name="builder-platform-node",
        # The node of a dialling builder, nixidae/nixidae#2343: a builder that another of its node replaced may not
        # come. A row of an older pynixd has NULL and is not seeded; a builder with no node has "".
        columns=(Column(BUILDER_PLATFORM_TABLE, "node", "TEXT"),),
        additive=True,
    ),
    Migration(
        version=23,
        name="unsynced",
        statements=(
            f"CREATE TABLE IF NOT EXISTS {UNSYNCED_TABLE} (seq INTEGER PRIMARY KEY AUTOINCREMENT, id INTEGER NOT NULL)",
        ),
        creates=(UNSYNCED_TABLE,),
        additive=True,
    ),
    Migration(
        version=24,
        name="drv-hash",
        statements=(
            f"CREATE TABLE IF NOT EXISTS {DRV_HASH_TABLE} ("
            "drvId INTEGER PRIMARY KEY, "
            "version INTEGER NOT NULL, "
            "deferred INTEGER NOT NULL, "
            "hash BLOB NOT NULL CHECK (length(hash) = 32), "
            "outputs TEXT NOT NULL"
            ")",
        ),
        creates=(DRV_HASH_TABLE,),
        additive=True,
    ),
    Migration(
        version=25,
        name="build-observation-copy-times",
        # The parts of inputsMs and pullMs, nixidae/nixidae#2492. An older pynixd leaves them empty.
        columns=(
            Column(BUILD_OBSERVATION_TABLE, "sendMs", "INTEGER"),
            Column(BUILD_OBSERVATION_TABLE, "receiveMs", "INTEGER"),
            Column(BUILD_OBSERVATION_TABLE, "fetchMs", "INTEGER"),
            Column(BUILD_OBSERVATION_TABLE, "importMs", "INTEGER"),
            Column(BUILD_OBSERVATION_TABLE, "waitMs", "INTEGER"),
        ),
        additive=True,
    ),
)

TARGET_VERSION = MIGRATIONS[-1].version if MIGRATIONS else 0
"""The newest step this pynixd knows. It refuses a database that records a higher version."""


def required_version(migrations: Sequence[Migration]) -> int:
    """The newest step that a pynixd without it cannot ignore."""
    return max((step.version for step in migrations if not step.additive), default=0)


REQUIRED_VERSION = required_version(MIGRATIONS)
"""The version a database records once this pynixd migrated it. The steps after it are all additive."""


def expected_tables(version: int) -> frozenset[str]:
    """The tables that a database at *version* must hold."""
    tables: set[str] = {SCHEMA_TABLE}
    for migration in MIGRATIONS:
        if migration.version > version:
            break
        tables.update(migration.creates)
        tables.difference_update(migration.drops)
    return frozenset(tables)


@dataclass(frozen=True)
class SchemaState:
    """What :func:`apply_migrations` found, and what the caller may do with it."""

    version: int
    usable: bool
    reason: str | None = None
    applied: tuple[str, ...] = field(default_factory=tuple)
    newer: bool = False
    """A newer pynixd wrote the tables. A store pynixd manages does not start on them: its collector reads these
    tables, and without them it frees nothing (nixidae/nixidae#2195)."""
    older: bool = False
    """The tables wait for a step that this process leaves to another pynixd (``migrate=False``)."""


def _unusable(version: int, reason: str) -> SchemaState:
    return SchemaState(version=version, usable=False, reason=reason, newer=version > TARGET_VERSION)


type Shape = Mapping[str, frozenset[str]]
"""The columns of each table, all in lower case: SQLite ignores the case of a name, and PostgreSQL folds it."""


def pending_steps(version: int, shape: Shape) -> tuple[Migration, ...]:
    """The steps that a database at *version* with the tables of *shape* still needs, in order."""

    def ran(step: Migration) -> bool:
        return all(table.lower() in shape for table in step.creates) and all(
            column.name.lower() in shape.get(column.table.lower(), frozenset()) for column in step.columns
        )

    return tuple(step for step in MIGRATIONS if step.version > version and not (step.additive and ran(step)))


async def _shape(conn: aiosqlite.Connection) -> Shape:
    async with conn.execute(
        "SELECT lower(t.name), lower(c.name) FROM sqlite_master t JOIN pragma_table_info(t.name) c"
        f" WHERE t.type = 'table' AND t.name LIKE '{TABLE_PREFIX}%'",
    ) as cursor:
        rows = await cursor.fetchall()
    shape: dict[str, set[str]] = {}
    for table, column in rows:
        shape.setdefault(str(table), set()).add(str(column))
    return {table: frozenset(columns) for table, columns in shape.items()}


async def _column_names(conn: aiosqlite.Connection, table: str) -> frozenset[str]:
    async with conn.execute("SELECT name FROM pragma_table_info(?)", (table,)) as cursor:
        return frozenset(str(row[0]) for row in await cursor.fetchall())


async def _current_version(conn: aiosqlite.Connection, shape: Shape) -> int:
    """The recorded version, or 0 when this database has no pynixd tables yet."""
    if SCHEMA_TABLE.lower() not in shape:
        return 0
    async with conn.execute(f"SELECT version FROM {SCHEMA_TABLE} WHERE id = 1") as cursor:
        row = await cursor.fetchone()
    return int(row[0]) if row is not None else 0


def _repair_reason(version: int, shape: Shape) -> str | None:
    """Why the recorded version does not describe the file, or ``None``.

    A version of pynixd that predates this module drops and recreates its
    table on every start. Run that version against a database a newer pynixd
    migrated, and the file loses a table while the version column still claims
    to have it. The newer pynixd then runs no migration, because the number
    says it is current, and queries a table that is not there.

    Every migration can run twice, so the answer is to migrate again from zero.
    """
    missing = [table for table in expected_tables(version) if table.lower() not in shape]
    if not missing:
        return None
    return f"the database records schema version {version}, but {', '.join(sorted(missing))} is missing"


async def apply_migrations(
    db_path: Path, *, read_only: bool, immutable: bool = False, migrate: bool = True
) -> SchemaState:
    """Run each step up to :data:`TARGET_VERSION` that the pynixd tables of *db_path* lack.

    The database then records :data:`REQUIRED_VERSION`, or keeps a higher version that this pynixd knows.

    This never raises. Every failure gives a :class:`SchemaState` with :attr:`SchemaState.usable`
    false, and the caller answers each query that needs a pynixd table with
    "no record". The tables of Nix are not touched and stay readable, so the
    fast paths that read ``ValidPaths`` keep working either way.

    The whole migration runs in one ``BEGIN IMMEDIATE`` transaction, and reads
    the recorded version inside it. Two pynixd daemons that start together on
    one store therefore cannot both migrate: the second one takes the write
    lock after the first commits, and reads the version the first one wrote.

    With *migrate* false it runs additive steps alone, and answers :attr:`SchemaState.older` where another is missing.
    """
    if TARGET_VERSION == 0:
        return SchemaState(version=0, usable=True)

    mode = "ro&immutable=1" if immutable else "ro" if read_only else "rw"
    read_only = read_only or immutable
    try:
        # A connection of its own, and not one from the pool. The migration
        # drives its transaction by hand, so it must own the connection's
        # isolation level, and a pooled connection is shared with code that
        # calls `commit` for itself.
        async with aiosqlite.connect(
            f"file:{db_path}?mode={mode}",
            uri=True,
            isolation_level=None,
        ) as conn:
            await conn.execute(f"PRAGMA busy_timeout = {_BUSY_TIMEOUT_MS}")
            if read_only:
                return await _inspect_read_only(conn)
            if not migrate and (state := await _left_to_another(conn)) is not None:
                return state
            return await _migrate(conn, additive_only=not migrate)
    except (aiosqlite.Error, OSError) as exc:
        log.warning("pynixd_schema_unavailable", db_path=str(db_path), error=str(exc))
        return _unusable(0, f"the pynixd tables could not be opened: {exc}")


async def _inspect_read_only(conn: aiosqlite.Connection) -> SchemaState:
    """Report whether tables pynixd cannot write are already current."""
    shape = await _shape(conn)
    version = await _current_version(conn, shape)
    if not REQUIRED_VERSION <= version <= TARGET_VERSION:
        return _unusable(
            version,
            f"the store database is read-only at schema version {version}, and pynixd needs version {REQUIRED_VERSION}",
        )
    repair = _repair_reason(version, shape)
    if repair is not None:
        return _unusable(version, f"{repair}, and the store database is read-only")
    if pending := pending_steps(version, shape):
        names = ", ".join(step.name for step in pending)
        return _unusable(version, f"the store database is read-only, and lacks the tables of {names}")
    return SchemaState(version=version, usable=True)


async def _left_to_another(conn: aiosqlite.Connection) -> SchemaState | None:
    """The state of tables that another pynixd must bring up, or ``None`` where only additive steps can be missing."""
    # One read transaction, so the version and the tables are of one moment. A wait asks this again and again, and so
    # takes no write lock.
    await conn.execute("BEGIN")
    try:
        shape = await _shape(conn)
        version = await _current_version(conn, shape)
    finally:
        await conn.execute("ROLLBACK")
    if version > TARGET_VERSION:
        return _unusable(version, _newer_reason(version))
    return _older(version, shape)


def _older(version: int, shape: Shape) -> SchemaState | None:
    reason = _repair_reason(version, shape)
    if version < REQUIRED_VERSION:
        reason = f"the store database holds pynixd schema version {version}, and this pynixd needs {REQUIRED_VERSION}"
    return None if reason is None else SchemaState(version=version, usable=False, reason=reason, older=True)


def _newer_reason(version: int) -> str:
    return (
        f"the store database holds pynixd schema version {version}, and this "
        f"pynixd knows version {TARGET_VERSION}. A newer pynixd wrote it."
    )


async def _migrate(conn: aiosqlite.Connection, *, additive_only: bool) -> SchemaState:
    await conn.execute("BEGIN IMMEDIATE")
    try:
        shape = await _shape(conn)
        version = await _current_version(conn, shape)
        recorded = max(version, REQUIRED_VERSION)

        if version > TARGET_VERSION:
            await conn.execute("ROLLBACK")
            return _unusable(version, _newer_reason(version))
        if additive_only and (older := _older(version, shape)) is not None:
            await conn.execute("ROLLBACK")
            return older

        repair = _repair_reason(version, shape)
        if repair is not None:
            log.warning("pynixd_schema_repair", version=version, reason=repair)
            version = 0

        await conn.execute(_CREATE_SCHEMA_TABLE)
        applied = await _run_steps(conn, pending_steps(version, shape))
        await conn.execute(DROP_PATH_ACCESS_INDEX)
        await conn.execute(
            f"INSERT INTO {SCHEMA_TABLE} (id, version, updatedAt) VALUES (1, ?, unixepoch()) "
            f"ON CONFLICT (id) DO UPDATE SET version = excluded.version, updatedAt = excluded.updatedAt",
            (recorded,),
        )
        await conn.execute("COMMIT")
    except aiosqlite.Error as exc:
        # One transaction holds every step, so the file still describes the
        # version it described before this call.
        try:
            await conn.execute("ROLLBACK")
        except aiosqlite.Error:
            log.debug("pynixd_schema_rollback_failed", exc_info=True)
        log.warning("pynixd_schema_migration_failed", error=str(exc))
        return _unusable(0, f"a pynixd schema migration failed: {exc}")

    if applied:
        log.info("pynixd_schema_migrated", version=recorded, applied=list(applied))
    return SchemaState(version=recorded, usable=True, applied=applied)


async def _run_steps(conn: aiosqlite.Connection, steps: Sequence[Migration]) -> tuple[str, ...]:
    applied: list[str] = []
    for migration in steps:
        for statement in migration.statements:
            await conn.execute(statement)
        for column in migration.columns:
            if column.name not in await _column_names(conn, column.table):
                await conn.execute(f"ALTER TABLE {column.table} ADD COLUMN {column.name} {column.type}")
        applied.append(migration.name)
    return tuple(applied)


def migration_versions() -> Sequence[int]:
    """The version of each migration, in order. ``tests/unit`` checks the shape."""
    return [migration.version for migration in MIGRATIONS]
