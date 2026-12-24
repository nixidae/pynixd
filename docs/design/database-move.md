# Moving a store's database from SQLite to PostgreSQL

A store that pynixd manages keeps its database in `db.sqlite`, or on a PostgreSQL server
(`stores.local.postgres`). This page is the design of the command that moves a store from the first to the
second. The maintainer decided on an explicit command on 2026-12-24.

## Why a command

pynixd refuses to open an empty PostgreSQL database beside a `db.sqlite` that holds valid paths
(`store/postgres.py`, `open_postgres_db`). A collection on the empty database would find every path in the store
dead and delete it. The refusal is right, but it means that no store with paths can change to PostgreSQL. A NixOS
host is such a store from its first boot: the installer registers the system's closure in `db.sqlite`.
`tests.upgrade`'s `pg-owned-handover` found this on 2026-12-24.

The maintainer chose an explicit command over a move at start. A move at start would let a configuration change
put the store's truth somewhere new, with no step where the operator sees it. A wrong `conninfo` would then move
the store to the wrong server.

## The operator's steps

On a host where pynixd manages the store, pynixd is the daemon: a NixOS switch needs it to build the new
generation. So the settings change first:

1. Set `stores.local.postgres.conninfo` and switch. The reload restarts pynixd, because the store's database
   moves (`handover.LOCATION_FIELDS`). The new pynixd refuses to start, and its error names the command.
2. Stop pynixd: `systemctl stop pynixd`.
3. Run `PYNIXD_CONFIG=/etc/pynixd/pynixd.json pynixd store move-to-postgres`. It reads the conninfo from the
   same settings file as the daemon, so the database it fills is the one pynixd opens. It has no `--conninfo`.
   The NixOS module sets `PYNIXD_CONFIG` for the unit only, so the command needs it.
4. Start pynixd.

The store has no daemon from step 1 to step 4. The command prints a JSON report on stdout: the rows it copied per
table, the rows it dropped, and the new name of `db.sqlite`.

## What the command does

1. It takes the store's big lock (`<state>/db/big-lock`) exclusive, and does not wait. pynixd and Nix hold that
   lock shared for as long as a store is open (`create_store.open_local_store`, Nix's `local-store.cc`). So a
   running pynixd, or a Nix process with the store open, makes the command fail at once. It holds the lock until it
   ends. A unit that restarts in a loop takes the lock at each start: so step 2 above stops it.
2. It opens `db.sqlite`. The Nix schema (`<state>/db/schema`) must be version 10, the one pynixd opens; the
   command runs none of Nix's migrations. It brings pynixd's own tables to the current version, as a start of
   pynixd does (`db_migrations.apply_migrations`), because the pynixd that ran last may be older.
3. It refuses a table in `db.sqlite` that is neither copied nor named below, if the table holds a row. A table it
   does not know is data it would lose.
4. It opens the server database and creates the schema (`postgres_schema.migrate`). It refuses a database whose
   tables hold any row, or that has a lease table: a move is for one node.
5. It copies every table in one transaction on the server, with `COPY FROM STDIN`, and streams the rows from
   `db.sqlite`: `Refs` on a host has millions of rows. After the copy it counts each table on both sides. A
   difference that the table below does not name aborts the transaction.
6. It commits. Then it checkpoints `db.sqlite` and renames it to `db.sqlite.moved-to-postgres`, with its `-wal` and
   `-shm` files.

If the command stops between step 6's commit and its rename, the server holds the paths and `db.sqlite` also
does. pynixd opens such a store on the server: the refusal is only for an empty server database. A second run of
the command refuses, because the server is not empty. The operator renames `db.sqlite` by hand.

## The tables

The two schemas hold the same facts in different shapes (`postgres_schema.py`, `sql/codec.py`). Each table that
the server schema has is copied with the conversion that this table names. A meta test holds the list to both
schemas: a new table or column with no entry fails it.

| Table | Conversion |
| --- | --- |
| `ValidPaths` | `hash` from `sha256:<base16>` to its 32 bytes; `ultimate` from 1 or NULL to a boolean; `sigs` from text with spaces to an array; `provenance` is NULL if `db.sqlite` lacks the column. The `id` stays. |
| `Refs`, `DerivationOutputs` | none: the ids stay |
| `BuildTraceV3` | `signatures` from text with spaces to an array |
| `PynixdPathAccess`, `PynixdLive` | the path becomes its `ValidPaths` id. A row of a path that is not valid is dropped and counted: the server schema cannot name it |
| `PynixdDerivationShape` | `keys` and `features` from a JSON array to an array |
| `PynixdPlacementDecision` | `preferLocal`, `localCanBuild`, `localSlotFull` to booleans; `weights` from JSON text to `jsonb` |
| `PynixdPlacementCandidate` | `chosen`, `roomy`, `passed` to booleans |
| every other pynixd table | none |
| `PynixdSchema` | not copied: `migrate` writes the server's own version |

Tables in `db.sqlite` that the server schema lacks:

- `Realisations` and `RealisationsRefs`, the content-addressed tables of Nix 2.34. The server keeps
  `BuildTraceV3`, the shape of Nix 2.35. The command refuses if either holds a row.
- `SchemaMigrations` and `sqlite_sequence`: SQLite's and Nix's bookkeeping. The server does not need them.

After the copy, each identity column's sequence starts after the largest id that the copy wrote. Otherwise the next
insert takes an id that a copied row holds.

## After the move

- pynixd refuses an empty server database beside `db.sqlite.moved-to-postgres` that holds valid paths, as it
  refuses one beside a filled `db.sqlite`. Without this, settings that name a wrong or a new database would open
  the moved store on an empty database, and a collection would delete every path. The maintainer chose this over
  a store identity on 2026-12-24. Settings that name another store's filled database still open, as for every
  store on PostgreSQL.
- A rollback to settings with no `postgres` finds `schema` and no `db.sqlite`. pynixd refuses to open it, as Nix
  does (`openDB` creates a database only when `schema` is missing), and the error names the moved file.
- Nix's own CLI reads `db.sqlite` when it opens the store directly: root's Nix does with the default
  `store = auto`. After a move it finds no database and fails: "cannot open SQLite database" (`tests.upgrade`
  `pg-move`, 2026-12-24). So the NixOS module sets `store = daemon` in nix.conf when the machine's own store
  (`store_path` `/`, no `store_dir`) is on PostgreSQL, and root's commands go to pynixd. A store under another
  root leaves the machine's store to Nix: `tests.ha-build-pods` failed to boot with `daemon` there, as the
  vivarium agent's `nix-store --load-db` went to pynixd. The maintainer chose nix.conf over `NIX_REMOTE` on 2026-12-24: sudo drops the
  variable. Nix's own daemon gets `NIX_CONFIG="store = local"`, so it never dials itself.
- With `store = daemon`, every Nix command waits while pynixd refuses to start, `nixos-rebuild --rollback` too:
  its `nix-env --set` needs the daemon. To go back, run an earlier generation's
  `/nix/var/nix/profiles/system-N-link/bin/switch-to-configuration switch`, which runs no Nix (`pg-move`'s
  control does).
- `store` in nix.conf overrides `NIX_REMOTE`, which only gives the setting its default. A build that runs Nix
  (recursive Nix) and reads `/etc/nix/nix.conf` outside a sandbox reaches pynixd's main socket, not the socket
  pynixd gives the build (`builder/local.py`).
- `nix --store local` by hand still finds no database. If it creates an empty `db.sqlite` and registers paths
  there, pynixd does not see them. This is true of every store on PostgreSQL (nixidae/nixidae#2093).
- `db.sqlite.moved-to-postgres` is the state before the move. It does not follow later writes. There is no command
  that moves a store back.
- A hand-over works on the moved store as on any store on PostgreSQL with no lease (`tests.upgrade`,
  `pg-owned-*`).

## Tests

- Unit (`tests/unit/test_database_move.py`, on the unit guest's PostgreSQL): a filled `db.sqlite` is moved, and
  each store query returns the same answer on both engines. An add after the move succeeds; with the sequence
  reset removed it fails (the control). A `db.sqlite` with no `BuildTraceV3` and no `provenance` moves. Refusals:
  the big lock held, a server with rows, a server with a lease table, a Nix 2.34 realisation, an unknown table with
  a row. A failed count check leaves the server empty. The guard refuses an empty server beside the moved file.
- Meta: every server table and column has an entry in the move's table.
- Guest (`tests.upgrade`, node `ownedPg`): the node boots on SQLite. The phase `pg-move` follows the operator's
  steps: it switches to the PostgreSQL settings, sees pynixd refuse, stops it, runs the command and starts it.
  Every path that was valid is valid. A path added after the move and a path added before it survive a collection
  and a restart when a root holds them. The control: settings that name an empty database make pynixd refuse. Then
  the `pg-owned-*` phases run the hand-over on the moved store.
- A measurement of the move's time at a host's row count goes in this page.
