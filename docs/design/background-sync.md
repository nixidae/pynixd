# Background sync of new paths

Status: the setting `sync` and the steps with `syncfs` are built, nixidae/nixidae#1080. The mark, the check by id, and
the times of the heartbeat on this page are **replaced**: [a table of the paths that are not synced
yet](unsynced-paths.md) says which paths a start checks. The page stays for the measurements, and for the last section: what
the check does with a damaged path that something rooted reaches is still open.

## Problem

A store with `fsync-metadata` on (Nix's default) syncs each new path and its
directory before it registers the path (`add.placement_for`, and
`builder/local.py` for build outputs). That is the fix of
nixidae/nixidae#1699: a hard reset on sg1 left 40 zero-length files under
valid paths. Its cost falls on a client that adds one path at a time, such as
an evaluator that writes `.drv` files:

| method, 300 files of 2,784 bytes, dynhetz (btrfs, load 34) | time for all 300 |
| --- | --- |
| `fsync` of each file and its directory, one at a time | 6.9 to 8.6 s |
| the same, 16 at a time | 0.75 to 0.80 s |
| one `syncfs` | 0.2 to 1.4 s |

`nix-instantiate --read-write-mode` of 3,000 new `.drv` files took 196 to 292 s
through pynixd and 4 to 10 s against `nix-daemon`. These numbers are of the file
system alone. The first step of the work measures the gain in pynixd itself; if
the evaluator case does not gain several times, the work stops there.

## The mode

A setting with two values:

- `path`: sync each path before its row. Today's behaviour and the default.
  Nothing else changes in it: no task, no mark, today's heartbeat and time
  check. A file system with much other dirty data (dynhetz holds VM images)
  pays no `syncfs` each minute. On Linux the native extension starts the writes
  of all files of a path before its first `fsync` (`sync_file_range`). Each file
  still has its own `fsync`, and a write that fails to start fails the add. In a guest with ext4,
  the syncs of 14 paths with 3,572 files took 2.1 s in place of 16.6 s. On
  btrfs there is no difference.
- `background`: register at once. A background task runs `syncfs` and records
  how far the disk is known to hold.

A store that changes to `background` keeps syncing each path until its first
step has ended. Then a mark from an earlier `background` run never covers a row
that a `path` run left without a step behind it.

`background` applies to a store whose files are on this machine
(`DiskContent`). A bucket store keeps its own durability and ignores it.
pynixd refuses `background` with `fsync-metadata = false`: that sets SQLite's
`synchronous = OFF`, a crash can then damage the database itself, and no mark
in it proves anything.

A node builder must not use `background` before its cluster's nixkube pin has
d62dff9a, which makes NixOSRollout sync before it switches. The setting's
documentation says so.

## The durable mark

`ValidPaths.id` grows with each row. A copy brings its own `registrationTime`
(`daemon.cc:982`); 2,657 of 272,708 rows on dynhetz are over 5 minutes older
than a row before them. So the check reads ids, not times.

One step of the background task:

1. Read `max(id)` of `ValidPaths`: *M*. If it is not larger than the mark, stop:
   an idle machine writes nothing. Not larger, rather than equal: a collection
   can delete the newest rows, and `AUTOINCREMENT` gives the next row a larger
   id than any before.
2. `syncfs` the file system of the store directory.
3. Write *M* as the mark, if it is larger than the mark.

The mark moves only after a `syncfs`. A row may come from another process that
syncs nothing: `nix-daemon` and root's Nix leave `fsync-store-paths` off, and a
second pynixd may run either mode (nixidae/nixidae#2317).

The task keeps two times:

- *finished*: when the last step that ended had started, before it read
  `max(id)`; a step that stopped early because no row was new counts. The
  heartbeat writes it: a row registered during the `syncfs` is above *M*, so
  only the start time is covered.
- *synced*: when the last `syncfs` that ended had started. `_share` reads it
  (below): an early stop runs no `syncfs`, and a `.links` inode of an `add` in
  flight has no row yet, so no step saw it.

**Invariant.** The files of a path are on the file system before the statement
that gives its row an id. Before the INSERT, not only before the commit:
PostgreSQL gives ids before the commit, so id 9 can commit after id 10. Then
every row with an id up to *M* has its files on the disk after step 2. One
`syncfs` covers the writes of every process on the file system, so the mark
holds for all of them.

**Writers of files under a row that exists already:**

- A repair keeps the path's id. It syncs that path itself, in every mode.
- A path that is valid already and registered again keeps its id, and may gain
  references to new paths. Its files do not change, so the mark holds; but the
  check computes referrers from `Refs`, never from ids. Inside one
  `register_valid_paths` batch the referrer can have the smaller id too.
- An optimise relinks a file of an old path to a `.links` inode, which can be
  the inode of a newer file with no sync yet. The optimise inside `add` makes
  such entries at any time, also during a batch of the deferred or the
  whole-store optimise. So `_share` fsyncs the `.links` inode before its rename
  when the inode's ctime is not older than *synced* (ctime, because the store
  sets every mtime to 1). An optimise that root's Nix
  runs (`nix-store --optimise`) stays uncovered.

## Where the mark lives

In a row of the store database. SQLite runs the store database in WAL mode with
`synchronous = NORMAL`. A crash can lose the last commits, and `sqlite_sequence`
with them, so ids come back. A mark in the same database is lost with the rows
it covers, so "the mark survived and its rows did not" cannot happen. The same
holds for PostgreSQL.

No table that exists can hold it: `PynixdSchema` has one fixed row, and Nix's
`SchemaMigrations` is Nix's. So it is a schema step, with a way back in
`docs/guides/upgrades.md`, and n-docs hears of it. A hand-over refuses a schema
step, so it costs one full restart. The step does not land alone: it waits for
the next change that needs a step, or for a time when dynhetz and sg1 restart
anyway. The coordinator names that time. The move to PostgreSQL (`database_move.py`)
names every table; the mark's table is one it does not copy, so the server
starts with no mark.

## The check at start

`EngineStore._check_unclean_stop` runs when a marker of a run that did not stop
cleanly is found (`unclean.py`, one marker per process since
nixidae/nixidae#2311). Today it hashes the paths registered since 120 s before
the newest heartbeat of the dead runs. With the mark:

Each marker says its run's mode.

- A dead `background` run: hash the paths with an id above the mark. With no
  mark yet (it crashed before its first step ended), the time check: it synced
  each path until then.
- A dead `path` run: the time check of today, by that run's heartbeat. It
  synced each path. The mark can be weeks old then, and hashing from it would
  take as long as a full verify.
- A dead run of a version without the mode: both checks, the paths above the
  mark and the time check. Such a run does not say its mode, and it may have
  followed a crashed `background` run whose paths above the mark it checked
  only by time. A path above the mark is not known to be on disk, whoever
  wrote it. The cost is the paths since the last step of a `background` run,
  so it grows with the time spent on the older version.
- Dead runs of both kinds: both checks. The time check alone misses the copied
  paths of the `background` run above the mark.

A missing mark never means that every path is on disk. With no mark, the check
is the time check, which holds because a store that changes to `background`
syncs each path until its first step has ended.

nixidae/nixidae#2344 adds a listing of the store directory against every valid
path to the same check: a collection's delete of a row can be lost while its
unlink survives, so an old path is valid with no files. gc writes that part.

## A damaged path

In this order:

1. **Repair** it from a substituter. It keeps its id and syncs itself.
2. **Cannot repair, and nothing rooted reaches it** (no GC root, profile,
   running process, or temporary root: a path that a `nix-daemon`'s client
   uses counts): remove it with its referrers. Compute the referrers from
   `Refs`, transitively, and delete all their rows in one transaction, as
   `invalidate_path_checked` does for one path, so that a `nix-daemon` beside
   pynixd cannot register a new referrer in between. Hold `gc.lock` and read
   the temporary roots: a `nix-daemon` may already serve clients. Then delete
   the files, each under its path lock.
3. **Cannot repair, and something rooted reaches it**: keep it, log at error,
   count it in a metric. One damaged file in a leaf would otherwise take the
   running system's toplevel and pynixd's own program with it; a system with
   one damaged file may still boot, one without its toplevel does not. Never
   invalidate a rooted path and leave its files: a collection takes only valid
   paths as roots, and would delete them.

**When.** pynixd hashes before the store serves. Then it repairs, with one
limit of 60 s for the whole set: before the start there are no goals and maybe
no network, and systemd's start timeout bounds the start. Then cases 2 and 3.
If `gc.lock` is not free within the limit (a `nix-daemon`'s collection can hold
it for minutes), case 2 is handled as case 3. After the start, pynixd tries the
repair again in the background for each path that case 3 kept.

gc reviews this part.

## Stops and failures

- **A clean stop** runs one step before it removes its marker. If that step
  fails or does not end in 60 s, the marker stays, and the next start checks.
- **The heartbeat** of a `background` run writes *finished*, never the present
  time; its first beat in `_check_unclean_stop` runs a step first.
  `unclean.find` takes the newest heartbeat of the dead runs because each one
  proves the disk held what came before it, which is true only when a step
  stands behind each beat. A `path` run beats as today: its own paths are
  synced, and the 120 s window covers a `nix-daemon` beside it.
- **`syncfs` fails** (`EIO`): Linux marks the failed pages clean and reports the
  error once, so the next `syncfs` can succeed with the data lost. The mark
  freezes for the rest of this boot, new paths sync one at a time again, and
  the marker stays at stop. The frozen state keeps the boot id: a check in the
  same boot reads the page cache and finds the files good, so only the next boot
  can trust a check. Linux before 5.8 reports no such error from `syncfs` at all
  (`man 2 syncfs`); `background` refuses to start there.
- **`syncfs` hangs**: it runs on a thread, so registrations go on, and the mark
  stands still. New paths sync one at a time again once either bound passes:
  60 s since the mark last moved, or more bytes registered above the mark than
  the check hashes in about 10 s (measured on dynhetz before it lands). A gauge
  shows the seconds since the mark moved.

## Hand-over and older processes

- Both processes of a hand-over run the task; either may move the mark, because
  the mark only ever names rows whose files a `syncfs` covered. It moves forward
  only.
- An older pynixd ignores the mark, and keeps its row. After a clean stop that is
  harmless. After a crash it checks by time, which misses copied paths.
  `docs/guides/upgrades.md` says: stop cleanly before going back to a version
  without the mode. When that older pynixd crashes in turn, the next pynixd with
  the mode checks the paths above the mark too (The check at start).
- A path that an older pynixd deletes and that comes back later gets a new,
  higher id. It is above the mark until the next step, and a crash before then
  costs one check of it. The check hashes; a good path passes it.

## Guard tests

A guest that loses its page cache: a QEMU guest whose store is on its own disk,
not the tmpfs overlay that vivarium gives `/nix/store`. A container guest shares
the host's kernel and loses nothing. Raise `vm.dirty_expire_centisecs` in the
guest so that the kernel does not write a file back first.

1. **The check.** Hold the task (a step interval of hours). Add a path, check
   that its id is above the mark, kill the VMM, boot from the same disk. The
   path is valid with good contents, or repaired, or gone with its referrers.
   Red without the check: the path stays valid with empty files.
2. **Another writer.** `nix-daemon` adds a path beside a `background` pynixd,
   wait for a step, kill the VMM, boot. The path is then below the mark and not
   checked, so it must be valid with good contents. Red if a step moves the mark
   without a `syncfs`.

## Measurements

The evaluator case in a guest whose disk syncs (`diskFlush`), seconds for 3,000
new `.drv` files, three rounds each (nixidae/nixidae#1080):

| daemon | seconds |
| --- | --- |
| `nix-daemon` | 1.9, 2.1, 1.5 |
| pynixd, `path` | 190, 206, 118 |
| pynixd, no sync at all | 20, 27, 10 |

The third row also had SQLite's `synchronous = OFF`, so 7.6 to 12 times is an
upper bound of what `background` gains, and only on a disk where a sync is slow.

On dynhetz, `background` removed every per-path sync, and one add still took 72
to 226 ms. Of that, 50 to 70 % was two database transactions
(nixidae/nixidae#2364). There the sync is not the main cost of an add; the
database is.

Still to measure: the cost of one step under build load, and the hashing rate of
the check, for the bytes bound (registrations per active minute on dynhetz: p50
11 MB, p90 302 MB, p99 2.7 GB).

## Open

- Case 3 of a damaged path: keep it (recommended, with gc) or remove it. User
  may want to choose.
