# The table of paths that are not synced yet

Status: built, nixidae/nixidae#2404. pynixd writes each path that may not be on
the disk yet into a table of its own, in the transaction that registers the path. A background task syncs the disk and empties the
table. A start checks exactly the paths in the table. The idea is the maintainer's (2026-12-28). It replaces the heartbeat, and the
stored mark that [the background sync](background-sync.md) planned. Nothing is left for somebody else to decide.

## Problem

After a power loss, a valid path can have files that never reached the disk (nixidae/nixidae#1699). So a start has to know
which paths to check. Today it guesses from times: each process keeps a marker file with the time of its last heartbeat, and a
start hashes each path that was registered after the marker of a process that did not stop cleanly.

On 2026-12-28 that guess stopped a build machine for nine and a half minutes. A process left its marker at the end of a
hand-over (measured; why is not known). Each later start was a hand-over, which checks nothing and leaves the marker. Six hours
later a full start hashed 94,000 paths, 144 GB, and found nothing: the machine had been up for 15 days. systemd ended the start
after 90 s, again and again. The start now asks systemd for more time (`start_check.py`), so it ends. It still checks for minutes.

Reviews of a repair of the markers found more that times cannot say (read in the code):

- A copied path brings its own `registrationTime`, so the check by time misses it.
- A marker that a start could not check is hidden by a newer one.
- A failed `syncfs` is forgotten: the next heartbeats write the present time again.

## What exists

| What | Where | Used here |
| --- | --- | --- |
| Marker files with a time, and the heartbeat | `pynixd_store/unclean.py`, `EngineStore._heartbeat` | go: they say when, and not which paths |
| A lock file for each process, and the lock `.check` around a start's check | `unclean.Marker`, `unclean.checking`, `unclean.find` | stay: they say whether another pynixd runs |
| The background sync: a step each minute, `syncfs`, a mark in memory | `background_sync.py` | the step stays, the mark goes: it dies with the process |
| A table with a row in the registration's transaction | `PynixdOptimiseQueue`, `NixTables.register_valid_paths` | the pattern to follow |
| The check itself | `Content.recover`, `_drop_lost` | stays |
| Files with no row are removed | `Collector`, "garbage in store directory", as Nix (`gc.cc`) | stays |

Searched for: unsynced, dirty, pending, durable, mark, journal, in the tables, settings and design pages.

## Options

| Option | Gain | Cost and risk |
| --- | --- | --- |
| **A. A table of unsynced paths** (chosen) | exact, for each mode and version side by side. A process that dies leaves nothing behind that another cannot finish | about 6 us for each path, one schema step |
| B. One stored mark: each id up to it is synced | no row for each path. It also names paths of other programs | a path that synced on its own has an id above the mark, so mixed modes and older versions need a rule each (`background-sync.md` has four). Refused |
| C. Repair the markers: a process sweeps the marker of one that it saw die | no schema step | written and reviewed three times: 25 findings, and it still guesses from times. Refused |
| D. Sync each path before its row, always | no check at all | 196 to 292 s for 3,000 small files, against 4 to 10 s (nixidae/nixidae#1080). Stays as the mode `path` |

Measured for A on the build machine, 5,000 transactions of one path each, four rounds in turn: 25.1 to 31.6 us without the
row, 31.7 to 32.7 us with it. One `DELETE` of 5,000 rows in memory: under 1 ms.

## Design

**The table.** `PynixdUnsynced` has two columns, and no foreign key, as each table of ours:

- `seq`, an `INTEGER PRIMARY KEY AUTOINCREMENT`. A step compares `seq` and never `id`: a repair writes the files of a path that is valid
  already, and registers it again with its old id. A step that ran at that moment would delete the row of files that it did not sync.
  `AUTOINCREMENT`, because SQLite else gives the numbers of an emptied table again, and a slow step of another process would delete the new rows.
- `id`, the `ValidPaths.id` of the path. The writing statement finds it, as nixidae/nixidae#2374 asks of each table.

A row with the `seq` 0, which no path gets, is the **barrier**: while it is there, no step of any process deletes a row.

1. **Register.** Each registration writes a row, unless its caller says that it synced the files. The caller decides once, before it moves the
   files, and hands the answer on. To ask the mode again at the registration is wrong: a failed step changes it in between.
   So the mode `path` has rows too, for a path that an in-place substituter put there (`register_in_place`). With `fsync-metadata = false`, and
   for a store that keeps no files here, there is no row.
2. **Step**, each 60 s in both modes, and at a clean stop. Read the largest `seq`. No row: stop. Run `syncfs`. Delete the
   rows up to that `seq`, 500 in each transaction. A process that finds the barrier behaves as after a failure of its own. The files of a path are written before its row, so the `syncfs` covers them, whichever process wrote
   them. A step uses one descriptor that the process opened before its first write and keeps open. Linux tells of a failed write once
   to each descriptor that is open, but only one time to all that open later. The collector also runs `syncfs`, and could take the error away.
3. **Start.** Under the lock `.check`, as today, a start looks whether another process holds its lock file.
   - Nobody: it runs `Content.recover`, always. That compares the valid paths with the store directory (`_drop_lost`), hashes the paths in the table and
     removes the damaged ones. For a bucket it finishes the adds and deletes that stopped part way. Then it deletes the barrier and runs one step.
   - Somebody: it checks nothing.
   - Then it takes its own lock file, and leaves `.check`. A checker that dies frees `.check`, and the next start finds nobody and checks.
   - A start that is stopped during its check closes the store with no last step: that step would delete rows that nobody checked.
   - A marker of an older pynixd goes only after a `syncfs`, also when no path has a row: that process may have been killed while the machine
     went on, and then the check read its paths from memory.
4. **A failed `syncfs`, or a store directory that is not mounted.** The process writes the barrier, runs no more steps, and each new path syncs
   on its own. Else a second pynixd, which knows nothing of the failure, would delete the rows. This holds for each `syncfs` of pynixd, the
   collector's too (`StoreEngine.sync_files`): a process that starts just after it would hear of no error.
5. **No table:** a schema step can fail, as on a full disk. The store still serves, so that somebody can free space. Each path then syncs on
   its own, and one that a substituter placed waits for a `syncfs` before its row.

**What goes:** the time in the marker files, the heartbeat, the margin of 120 s, `predecessor_runs`, `BackgroundSync.mark`, `finished` and `flush`, and
`newest_valid_path_id`.

**Why a power loss leaves no gap.** SQLite in WAL mode with `synchronous = NORMAL` loses only the last commits, in order:

| Lost | Then |
| --- | --- |
| the registration of a new path | both rows are gone. The files have no row, and a full collection removes them |
| the files, not the registration | the row in the table is there too, so the start checks the path |
| the `DELETE` of a step | the start checks paths that are good |
| the delete of a path by a collection, whose files are gone | the comparison at the start finds a valid path with no files. It takes 0.3 s for 355,977 paths (measured), so each start that is alone does it, also after a clean stop |
| the registration of a repair | the old row stays, over the new files. So a repair always syncs its own files, in each mode |
| the delete of a path, and its registration when it came back | the old row returns, over files that may be empty. So an add of a path that this process deleted since its last sync of the log syncs the log of the database first (`fdatasync`), before it moves files |
| the files of a recent path that an older path was linked to | the older path has no row. So the two passes that link paths registered earlier (`DeferredOptimiser`, `DiskContent.optimise`) sync the shared file before they link to it |

A sync of the log takes 9 ms (p50; p99 29 to 37 ms, on the build machine), and no write lock is held meanwhile. After each delete it
would add 45 s to a collection of 5,000 paths. An add of a path that was just deleted is rare.

**Order of landing.** The repairs of the last three rows of that table are safe alone, and close gaps that exist today. They land first. Then the
rows, the step and the start together, because each needs the others.

## The one writer

SQLite admits one writer at a time, so a new write must be worth its turn ([database access](database-access.md)).

- **The row** is in the transaction of the registration. It takes no turn of its own, and holds the lock for about 6 us more. It can never go "later":
  a crash between the two would lose it.
- **The delete is many small writes, never one large one.** Its size follows the burst before it, and a statement on the writer blocks all other writers until
  it ends. So a transaction deletes 500 rows at most and then goes to the end of the writer queue, and others get in between. An idle store
  writes nothing. Nobody waits for it, and a late one only makes a start check paths that are good: it goes to `execute_later` once that exists (nixidae/nixidae#2364).
- **The barrier** is one row, and not a change of each row, for the same reason.
- `syncfs`, the sync of the log and the check hold no turn and no connection.

## Owners

| Thing | Made by | Changed by | Ended by |
| --- | --- | --- | --- |
| a row of `PynixdUnsynced` | the registration, in its transaction | nobody | a step of any pynixd on the store, after its `syncfs`; the start, after its check |
| the barrier | a process whose `syncfs` failed, or whose store directory is not mounted | nobody | the start that is alone, after its check |
| a process's lock file | each process at start | nobody | the kernel frees the lock when the process ends. The process, or the next start that is alone, removes the file |
| the descriptor for `syncfs` | `EngineStore`, at start | nobody | its close, or a `syncfs` that outlives the close |
| the step | one task of `EngineStore` in each process | | the stop, after one last step |
| the paths deleted since the last sync of the log | each delete, in memory | | a sync of the log |

Two processes may run steps at once: each deletes only rows that its own `syncfs` covered.

## Waits

| Who waits, for what | What ends it | The other side is cancelled | It raises or dies | It never answers | The one who waits is cancelled |
| --- | --- | --- | --- | --- | --- |
| A start, for `.check` while another start checks | that start leaves it | the lock goes with it, and this start checks | the same | it asks systemd for time for 30 minutes in all (`StartCheck.waits`), then systemd ends it | it closes the file |
| The step, for `syncfs` | the kernel | a thread: not cancelled | `OSError`: the barrier, and no more steps | the rows pile up, and the gauge shows it | the thread stays, the rows stay |
| The step, for the writer queue of the database | its turn (`database-access.md`) | as each writer | as each writer | the limits of that page | the rows stay |
| An add of a path that was just deleted, for the sync of the log | the kernel | a thread: not cancelled | `OSError`: the add fails, no file has moved | as each `fsync` in the mode `path` | the path is not registered |
| A clean stop, for the last step | the step ends | does not apply | logged; the rows stay | 60 s, then it goes on, and the rows stay | shielded, as today |

**The last step needs the database.** `Server.close` closes it before it closes the stores. So the last step runs before that, after the
builds and the collector have ended. If it does not run, the next start that is alone checks the paths of the last minute.

## Harm to others

A build that writes much makes one `syncfs` slow. It holds no lock and no database connection meanwhile, so nobody waits for it. A client that adds
many paths makes many rows, a few bytes each, for a minute. A process that dies holds nothing that another one needs.

## Seen from outside

- The gauge `pynixd_unsynced_paths`, and the count in the `sync` row of `pynixd state`.
- `unclean_stop_checked` at a start that found rows, with their number. Today's `removed` and `kept` stay.
- A `syncfs` that fails: `background_sync_failed`, as today, and the gauge no longer falls.

## Upgrade

One schema step, additive: an older pynixd can run beside it, so a hand-over works and no full restart is needed.

- **The older process still runs:** its lock file is held, so the new one is not alone and checks nothing. The paths that the older one registers have no row.
  It covers them with its own marker: a clean stop syncs them and removes the marker.
- **A marker with a time that nobody holds** gets its check by time from the first start that is alone, once, and then goes. This is the check that took minutes on
  2026-12-28. It can happen one more time.
- **Way back:** a hand-over to the older version, or a clean stop. The older one ignores the table. After a crash of the new version, run
  `nix-store --verify --check-contents` first: the older one would check nothing.
- **An older version ran in between** and crashed: its marker is there, and the next start of the new one that is alone checks by it.
- `nix-daemon`, and root's Nix, write no rows. Their new paths are as safe as Nix makes them, which syncs no path by default. Today's check by
  time takes some of them along by chance. A step's `syncfs` covers them, but only while pynixd has rows of its own.

The large schema step of nixidae/nixidae#2374 makes `ValidPaths.id` the key everywhere, and this table has it already.

## Tests

| What | Must fail without the change |
| --- | --- |
| A path in the `background` mode has a row in the same transaction, and a step removes it after its `syncfs` | no row |
| The mode `path` writes no row for a path that it synced, and one for a path that a substituter placed | a row for each, or none |
| A step fails between the placement of a path and its registration: the path has a row | no sync and no row |
| A row registered during a `syncfs` stays | it goes, unsynced |
| A valid path is repaired during a `syncfs`: its row stays | the step deletes it by its old id |
| Two processes run steps, the table is emptied and a new row comes in between: it stays | its number is given again, and the slow step deletes it |
| A step over 1,200 rows takes three transactions, and a registration that waits gets in between | one statement holds the lock for all |
| A `syncfs` fails, then a second process starts and steps: the rows stay | the second one deletes them |
| The collector's `syncfs` gets the error first: the next step fails too | the step succeeds, and the rows go |
| A process is killed beside another one: the other one empties the table | the rows stay until a full start |
| Hand-over, kill, hand-over, full start: only the paths of the last minute are checked | the check takes all since the kill |
| A copied path with an old `registrationTime` is checked | the check by time misses it |
| Two starts wait while a third checks, and the third is killed: one of them checks | both serve unchecked paths |
| The store directory is not mounted, then a second process starts: the rows stay | the rows go |
| A start of a bucket store that is alone finishes an add that stopped part way, with no marker | the row and the object stay |
| After `Server.close` the table is empty | the rows of the last minute stay |
| A hand-over from the version before: the new process takes the old one for running | it checks, and removes a marker in use |
| A repair syncs its files before its registration, in the mode `background` | it does not |
| A path is deleted and added again: the log is synced before its files move | it is not |
| A pass links an older path to a file of a recent one: the file is synced first | it is not |
| A QEMU guest whose disk loses its cache, killed in the middle: each valid path is good after the start | a valid path with empty files |
| A start is stopped during its check: the rows stay | the stop runs a last step, and deletes them unchecked |
| A step is cancelled, and its `syncfs` fails later: the next step fails | it succeeds, and the rows go |
| Upgrade with a marker, way back, and up again | a path stays unchecked |

The tests of the heartbeat went with it.

## Findings

One fresh review, 2026-12-28. Each finding was read again in the code before it was accepted.

| Finding | Answer |
| --- | --- |
| a lost commit brings an old row back over new files: a repair, and a path that was collected and came back | accepted. The repair syncs. A sync of the log after each delete was refused for its cost: the add does it when the path was just deleted |
| a pass links an old path to a file that is not synced | accepted: a sync before the link |
| "the rows stay" holds in one process only | accepted, as the barrier. A boot id in each row was refused: a network volume can lose writes with no reboot, and it saves only a check of one minute's paths |
| the collector can take the error of `syncfs` away | accepted: one descriptor for the life of the process |
| the mode is asked twice, and a substituter's paths are never synced | accepted: a row unless the caller synced |
| a start can take a dead checker for a finished one | accepted: `.check` stays. The new lock file is gone from the design; the lock files of today say the same |
| the last step has no database | accepted: it moves in front of the close |
| a hand-over does not refuse an additive step | accepted: the page was wrong, and it is better so |
| bucket stores were not covered | accepted: a start that is alone always calls `recover` |
| the mark and its reads are not needed | accepted: they go |
| the maintainer: a large statement blocks all other writers | accepted: batches of 500 rows, and one barrier row in place of a mark on each row |
| found by the author: a repair during a `syncfs`, and a number that SQLite gives again | `seq` with `AUTOINCREMENT` |

One fresh review of the code, 2026-12-28. Accepted, and each has a test: a step that waited behind the last one hung the process at a stop; the
marker of a killed older pynixd went before any `syncfs`; a schema step that failed stopped each add; a failed `syncfs` of the collector reached
the other processes too late. Found by the tests before it: a start that was stopped during its check ran a last step, and emptied the table.

## Open

Left out on purpose:

- **A failed `syncfs` and a restart in the same boot.** The kernel reports the error once, and a check then reads the lost pages from the memory and
  finds them good. As today. Dropping a file's cached pages before its hash could cure it; not tried.
- **Two processes on one store:** one deletes a path, the other one adds it again within a minute, and the power fails in that minute. The second does not
  know of the delete, so it does not sync the log. The old row can return. As today.
- **The delete of a path by Nix itself**, and an add of it by pynixd within that minute: the same.
- **A damaged path that stays** because another one needs it is checked once, as today. The log names it.
- Whether `background` becomes the default mode. The table makes it safe; that is a decision of its own.
