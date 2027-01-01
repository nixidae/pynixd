# The store database

Nix keeps one database beside the store. It says which paths are complete, and what each path
needs. pynixd adds tables of its own to it: when a path was last used, what a build cost, which
machines pynixd started. This page says what each table is for, why it has its shape, and what you
lose when a row is gone.

It is for a reader who knows Nix. [How pynixd works](index.md) explains the words.

## The picture

```{graphviz} store-database.dot
```

Yellow tables are Nix's. All others are pynixd's, and their names start with `Pynixd`: "PathAccess"
is `PynixdPathAccess`. Green tables say something about a store path. Blue tables say something about
a build or a builder. Purple tables stand alone. pynixd does not use the grey ones.

A solid arrow joins on the id of a row. A dashed arrow joins on text. The database does not guard a
dashed arrow, so a green row can name a path that is gone. Each reader expects that.

Four things explain most of the shapes:

- **Nix's tables hold the truth, and most of pynixd's hold help.** Without its help, pynixd is slower
  or knows less, and the store is still correct. The exceptions are the tables of
  [a store in a bucket](#a-store-in-a-bucket) and [the lease](#two-pynixd-on-one-database).
- **A green table names a path by its text, not by its id.** `PynixdHeldBy` and `PynixdBucketNar` must:
  they have rows for paths that are not in this store, and such a path has no id.
- **Some tables are for people.** pynixd writes the samples of a build and the list of shapes, and does not
  read them. A person does, to find out what a build used. Only the grey tables have no reader at all, and get no
  new rows.
- **pynixd's tables are in Nix's file**, so one query can join "last used" with "what needs what". The
  garbage collector does that for all paths at once.

## Where the database is

| Store | Database | pynixd's tables |
| --- | --- | --- |
| [managed](index.md#relay-or-managed-store), the default | `/nix/var/nix/db/db.sqlite` | in the same file |
| managed, [on PostgreSQL](../guides/postgres.md) | a PostgreSQL server | in the same database |
| relay | `db.sqlite`, which `nix-daemon` writes | in a file of pynixd's own, `/var/lib/pynixd/instance.sqlite` |

For a relay, pynixd never writes the database of the store. Its own file has every table of this page,
but only the blue ones get rows.

## Nix's own tables

| Table | One row is | Rows |
| --- | --- | --- |
| `ValidPaths` | a complete store path: its hash, size, signatures, the derivation that made it, and when it came | one per path |
| `Refs` | "path A needs path B", with both ids | several per path |
| `DerivationOutputs` | an output that a `.drv` file names | one or more per `.drv` |
| `BuildTraceV3` | the path that a content-addressed derivation really made | one per such output |

A row of `ValidPaths` takes about 430 bytes, one of `Refs` 60, one of `DerivationOutputs` 220 and one of
`BuildTraceV3` 250.

On SQLite, these tables stay exactly as Nix makes them. pynixd adds no column, index or trigger. So
Nix can open the store at any time, and `nix-daemon` can take it back. pynixd writes the same rows
that Nix writes. `ValidPaths` has an index that Nix makes itself, on the path. It has none on the hash.

On PostgreSQL, only pynixd reads the tables, so it makes them itself, with the same columns.
[Below](#sqlite-and-postgresql) are the differences.

Nix writes `registrationTime` once, when the path comes in. pynixd does not change it, because
`nix-collect-garbage --delete-older-than` and other tools read it as the age of the path. That is why
"last used" needs a place of its own.

## About store paths

### `PynixdPathAccess`

When a path was last used.

- **Why:** the [garbage collector](../guides/garbage-collection.md) deletes what nobody used for a long
  time. Nix knows only when a path came in.
- **Why this shape:** one small row per path, because it changes again and again while the row in
  `ValidPaths` does not. On PostgreSQL the key is the id of the path, so the row goes with the path.
  On SQLite the key is the text of the path. No reason for that is on record.
- **Written** about a second after a client or a build used a path, for that path and for all that it
  needs. The write lets all other writes go first. A path that was written less than 5 minutes ago is
  left out. Without that, busy clients wrote the same rows again and again, and that was most of what
  pynixd wrote.
- **Read** by the garbage collector, for the age of each path. The age is never older than
  `registrationTime`.
- **A lost row:** the path counts as last used when it came in. The collector can delete it too early,
  but never while something needs it.
- **Pruned** each hour on SQLite: the rows of paths that are gone.
- **Size:** at most one row per path, about 200 bytes each.

### `PynixdGCRoot`

The links that keep a path alive, such as a profile or a `result` link, and the path that each one
names. An object of Kubernetes has the same name
([GC roots from Kubernetes objects](../design/kubernetes-gc-roots.md)). It is not this table: nixkube makes links for it, and a link
gets its row here as each link does.

- **Why:** each pass of the collector compares the links on the disk with this table. When none changed,
  and no path came or went, the set of needed paths from the last pass is still right, and pynixd does
  not compute it again. The table is a cache: the links on the disk decide.
- **Why this shape:** the key is the link, because a link names one path and can move to another. Roots
  that change all the time, such as the files of running programs, are not in the table. The process
  remembers those. No reason is on record why it does not remember these links too.
- **Written** by a pass of the collector, and only for links that changed.
- **Read** by the same pass.
- **A lost row** costs nothing: each pass reads the links on the disk first and puts back what is missing.
- **Pruned** by the same pass.
- **Size:** one row per link, so it is small.

### `PynixdHeldBy`

"This other store has this path too."

- **Why:** a collector with a [cold tier](../guides/s3.md#a-cold-tier) may delete a path only when
  another store has it. It would have to ask over the network for each path.
- **Why this shape:** the key is the other store and the path. The store is named by its address, not by
  its name in the settings, so another bucket starts with no rows. The row stays after the local path is
  deleted, because the other store still has the path.
- **Written** when pynixd uploads a path, or when another store says that it has it.
- **Read** by the collector, and by the uploader to find what still has to go up.
- **A lost row** costs one question over the network.
- **Pruned** when the other store turns out not to have the path any more. Else rows stay.
- **Size:** one row per path and store, about 350 bytes each. Much of that is the address of the other
  store, which is in the row and again in the index: a short address makes it 290.

The rows of the store `unvouched` have another meaning. They name the paths that a
[build outside the sandbox](../guides/cloud-builders.md#run-tests-that-cannot-run-in-the-sandbox) made, or one that
got [a plugin from a rule](../guides/build-routes.md#give-a-build-a-plugin) while `rules.sign_plugin_outputs` was false.
The upload to the cold tier does not sign these, and a request signs no realisation of them. Here a lost row matters: pynixd would sign the path.
A row goes away when a plain build makes the path again, after it was deleted.

### `PynixdOptimiseQueue`

The paths whose equal files pynixd still has to link together.

- **Why:** with `auto-optimise-store`, equal files share their space on the disk. To link a large
  output takes long, and the client would wait. With `deferred_optimise`, the build answers first and
  pynixd links later.
- **Why this shape:** the row is written together with the path in `ValidPaths`, so a crash between the
  two cannot lose it. It holds no hashes, because the path can be deleted and built again before its turn.
- **Written** when a build registers its output.
- **Read** at the start, and while no build runs.
- **A lost row:** the path takes more space until `nix store optimise` runs.
- **Pruned** when the path is linked, or gone.
- **Size:** nearly empty on a store that has time between builds.

### `PynixdUnsynced`

The paths whose files may not be on the disk yet.

- **Why:** Linux keeps new files in memory for a while. After a power loss a valid path can have empty
  files. So pynixd checks the hash of the paths that had no sync yet, and only of these.
- **Why this shape:** the row is written together with the path in `ValidPaths`, so a power loss that keeps the
  path keeps the row too. The key is a number that never comes back, and not the path: a path that is repaired while
  a sync runs gets a new row, and that sync does not remove it. The row with the number 0 is no path. It says that
  a sync failed, and it keeps all rows until a start has checked them.
- **Written** when a path is registered, unless pynixd synced its files before.
- **Read** each minute, and at the start.
- **A lost row:** a damaged path stays valid.
- **Pruned** after the sync of the file system each minute, and at a clean stop: at most 500 rows at a time.
- **Size:** the new paths of one minute, a few bytes each.

### `PynixdDrvHash`

The hashes of each `.drv`, as the derivations that use it need them.

- **Why:** to check the output paths of a new `.drv`, pynixd needs a hash of each `.drv` below it. pynixd keeps
  them in memory, and a restart loses that. To read 38,000 files again took 35 seconds.
- **Why this shape:** the key is the id in `ValidPaths`, which never names two paths. A row is true for ever: pynixd
  writes one only when the text of the `.drv` is the one that its path stands for, and the same holds for all below it.
  All outputs of a derivation have one hash. The version is that of pynixd's code for these hashes. A row of another version does not count.
- **Written** some seconds after a client added the `.drv`, or another one above it. In transactions of 200 rows.
- **Read** when the memory does not know an input of a new `.drv`.
- **A lost row** costs the read of one file.
- **Pruned** each hour, when the path is gone. On PostgreSQL the row goes with the path.
- **Size:** one row per `.drv`, about 50 bytes.

### `PynixdLive`

Nothing reads or writes it. The collector keeps the set of needed paths in memory. To write that set held the
write lock for many seconds. The table stays because an older pynixd still writes it, so without it you
could not go back to that version.

## About builds and builders

### `PynixdBuildObservation`

What one build cost: how long it waited, sent its inputs, built and brought back its outputs, and
how much processor, memory and disk it used.

- **Why:** pynixd chooses a machine by how long the build takes there and how much memory it needs. Only
  earlier builds can say that.
- **Why this shape:** each build is a row, and not one average per package. A better way to estimate can
  then use the old rows, and one strange build can be left out. A row does not name the `.drv` file,
  because that changes with each update. It names the package without its version, the system and the
  "shape": a hash of the names of the derivation's attributes. So the next version of a package finds
  the history of the last one.
  The time of the inputs is there as a whole and in its parts. Only the part in which bytes cross the network
  tells how fast the connection is.
- **Written** when a build ends.
- **Read** for each build that waits for a machine: the median time, the memory, and the speed of the
  connection to each builder.
- **A lost row:** the estimate is worse. With no row at all, the cost of the build is unknown.
- **Pruned** at each write: the newest 20 per package, shape and machine stay, and the newest one that
  succeeded. Time does not remove rows, so a rebuild after months still has its estimate.
- **Size:** about 290 bytes per row, at most 21 rows per package, shape and machine.

### `PynixdBuildObservationSample`

The use of processor, memory and disk during one build, step by step.

- **Why:** a person can see when a build needs its memory, and not only how much. pynixd itself does not
  read it.
- **Why this shape:** many small rows per build, stored in the order of build and time, because a reader
  always wants one whole build.
- **Written and pruned** with the row of its build.
- **A lost row** leaves a gap in the picture of one build.
- **Size:** 45 bytes per row. A long build has many.

### `PynixdDerivationShape`

Which attribute names and features one "shape" stands for.

- **Why:** the shape is a hash, and nobody can read a hash. This table explains it to a person. No part of
  pynixd reads it.
- **Why this shape:** many builds have the same shape, so the long list is stored once.
- **Written** when a build ends, if the shape is new.
- **A lost row:** you cannot say any more what the hash means. No estimate changes.
- **Pruned:** never.
- **Size:** one row per shape, about 770 bytes each.

### `PynixdPlacementDecision`

Why an older pynixd sent a build to a machine, or why the build waited.

- **Why:** nothing needs it now. pynixd sends each decision to a trace collector
  ([](../guides/monitoring.md)), and writes no row here.
- **Why it is still here:** without the table, an older pynixd cannot use the database. It goes with
  the next change that an older pynixd cannot read ([](../design/placement-spans.md)).
- **Pruned** by age, after 7 days. pynixd looks every 10 minutes, because an older pynixd can write rows
  again after a way back.
- **A lost row** costs nothing.
- **Size:** about 870 bytes per row, until the last ones are 7 days old.

### `PynixdPlacementCandidate`

One machine that such a decision looked at, with each part of its score.

- **Pruned** with its decision.
- **Size:** about 140 bytes per row: the number of decisions, times the number of machines.

### `PynixdBuilderPlatform`

Each [reverse builder](../guides/reverse-builder.md) that pynixd has seen, with its systems, its
features and its node in the cluster.

- **Why:** such a builder connects to pynixd, so pynixd cannot call it. After a restart, pynixd must know
  that a builder for `aarch64-linux` will come back. Else each build for it fails at once.
- **Why this shape:** one row per builder and system. The features are one text, because pynixd always
  reads all of them.
- **Written** when a builder connects, and while it stays.
- **Read** at the start, and when a second pynixd takes over.
- **A lost row:** a build for that system can fail until the builder connects again.
- **Pruned** 7 days after pynixd last saw the builder (`remember_platforms`).
- **Size:** a few rows per builder.

### `PynixdProvisionedInstance`

Each machine that pynixd rented or started as a [cloud builder](../guides/cloud-builders.md).

- **Why:** a machine costs money until it is ended. After a crash, pynixd must find the ones that it
  started.
- **Why this shape:** pynixd writes the row *before* it asks for the machine. So there is no moment with a
  machine and no row. The secret with which the machine joins is stored as a hash only.
- **Written** at the launch, when the machine joins, and at its end.
- **Read** at the start, and when a machine joins.
- **A lost row:** the machine cannot join. pynixd also finds its machines by their tag at the cloud, and
  ends those with no row.
- **Pruned:** never. An ended machine keeps its row, with the reason of its end. Nobody decided that, but
  the rows show what was rented.
- **Size:** one row per machine that ever ran, some hundred bytes each.

## A store in a bucket

These two tables have rows only when
[the whole store is in a bucket](../guides/s3.md#the-whole-store-in-a-bucket). They are not help but
truth: the database alone says where the files of a path are.

### `PynixdBucketNar`

The object in the bucket that holds the files of a path.

- **Why:** two paths with the same content share one object, and an object can have more than one possible
  name. So the name does not follow from the path.
- **Why this shape:** one row per path. pynixd writes it *before* the upload, with no file hash. A row with
  no hash, or with no valid path, is an upload or a deletion that did not end, and the next start cleans it
  up. An index on the object says how many paths share it: the last one deletes the object.
- **Written** when a path is added or deleted.
- **Read** each time somebody reads the path.
- **A lost row:** pynixd cannot read the path any more, although the object is still there.
- **Pruned** with the path.
- **Size:** one row per path, 410 bytes each.

### `PynixdBucketId`

One row: the id of the bucket that belongs to this database.

- **Why:** settings can name the wrong bucket. A collector that works on another store's bucket would
  delete that store. The bucket holds the same id in an object, and pynixd does not start when they differ.
- **Why this shape:** the row has a time that stays empty until the id is in the bucket. So a crash between
  the two does not block the next start.
- **Written** at the first start. **Read** at each start.
- **A lost row:** pynixd takes the id from the bucket again. For that one start, the check protects
  nothing.
- **Pruned:** never.

## Tables that stand alone

### `PynixdLink`

Which entry of `/nix/store/.links` a file belongs to.

- **Why:** equal files share one entry in `.links`. When the collector deletes a file, it must also delete
  the entry that nobody uses any more. Else the space is not free. The disk does not say which entry it is,
  and to list `.links` takes seconds with millions of entries.
- **Why this shape:** the key is the inode, the number that the disk gives a file: the collector has nothing
  else in its hand. The name of the entry is 32 bytes, not text, because there are millions of rows. No
  device number is in it, because btrfs gives each subvolume its own.
- **Written** when pynixd links a file, and when a collector had to list `.links`. The rows of a new path are in
  the transaction that makes the path valid. Of more than 1,000 rows, the first ones go before it.
- **Read** by the collector. Nix changes `.links` without this table, so each reader looks at the disk too.
- **A lost row** costs one listing of `.links`.
- **Pruned** when the entry is deleted.
- **Size:** one row per entry, about 50 bytes each: 180 MB for 3.5 million entries.

### `PynixdSchema`

One row: the version of pynixd's tables. [Below](#versions) is how it works.

- **Why this shape:** Nix has its own version, in a file beside the database. SQLite has a number for this
  too, but one for the whole file, and two programs cannot share it.
- **A lost row:** pynixd runs all steps again. Each step can run twice, so no data is lost.

### `PynixdLivenessStreak`

Nothing reads or writes it. It counted how often pynixd and Nix agreed on what is needed. To delete a
table takes a new version, and that costs a [restart](../guides/upgrades.md#when-pynixd-restarts-instead)
of each running pynixd.

(two-pynixd-on-one-database)=

### `PynixdLease`

One row, on PostgreSQL only: which pynixd may write now, and until when.

- **Why:** [two pynixd can share a store](../guides/postgres.md#two-pynixd-on-one-store), and one waits
  until the other fails. The one that failed may come back, and must not write then.
- **Why this shape:** the row has a number that grows with each change of the holder. Each write reads it in
  its own transaction, so a pynixd that lost the lease cannot write, also when it does not know that yet. The
  time is that of the server, because the clocks of two machines differ.
- **Written** every 5 seconds by the holder.
- **Read** by each write, and by the pynixd that waits.
- **A lost row:** no pynixd can write until one starts again and makes the row.

It is not in the list of [versions](#versions): a pynixd that waits needs the table before it may change
any other.

## SQLite and PostgreSQL

Both have the same tables and the same columns, but for the lease. The differences come from two facts.
Only pynixd reads the PostgreSQL tables, so a value can have its natural type. And SQLite has one writer at
a time, while PostgreSQL has many, at the price of a trip over the network for each statement.

| | SQLite | PostgreSQL |
| --- | --- | --- |
| Key of `PynixdPathAccess` and `PynixdLive` | the text of the path | the id of the path; the row goes with the path |
| A hash in `ValidPaths` | text, as Nix writes it | 32 bytes |
| A list, such as signatures | one text | an array |
| Yes or no | 1, 0 or nothing | true or false |
| Index on the hash of a path | none, because the table is Nix's | one, for the binary cache server |

[The move to PostgreSQL](../design/database-move.md) lists each column that changes.

(versions)=

## Versions

Each change to pynixd's tables is a numbered step. At its start, pynixd compares the number in
`PynixdSchema` with the steps that it knows, and runs the ones that are missing, all or none.

There are two kinds of step:

- **An additive step** only adds a table or a column that an older pynixd can ignore. The number in the
  database does *not* change. pynixd sees from the tables themselves that the step has run.
- **Any other step** raises the number. An older pynixd then does not start on the database.

So after an additive step you can go back to the version before it with nothing to do. For other steps, see
[before you go back to an older version](../guides/upgrades.md#before-you-go-back-to-an-older-version).

An additive step may not use a foreign key. Nix, or an older pynixd, deletes paths and does not know the new
table, and a foreign key could refuse that.

Two pynixd of different age can share one store. The older one works on, and the newer one takes a missing
row as "not known". With `migrate = false`, a pynixd leaves the steps to the other one, and
[waits for them](../guides/upgrades.md#two-pynixd-on-one-store).

## Look at it yourself

```console
$ sudo sqlite3 -readonly /nix/var/nix/db/db.sqlite \
    'SELECT count(*) FROM PynixdPathAccess'
```

Reading is safe while pynixd runs. Do not write to the tables by hand.

The sizes on this page are from the SQLite database of a store in daily use, indexes included. Only the size
of `PynixdBucketNar` is from made-up rows.
The tables are in `pynixd-store/src/pynixd_store/db_migrations.py`, and for PostgreSQL in
`postgres_schema.py` beside it. `tests/unit/test_store_database_doc.py` fails when a table is missing here.
