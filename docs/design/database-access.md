# Database access: one writer at a time, a whole write in one call

**Status: accepted on 2026-12-28. Steps 1 to 4 are built.** nixidae/nixidae#2364, part A. Three reviews are worked in, see
[Findings](#findings). Slow and unfair writes come from many writers that ask SQLite for one lock, and from a lock that is held
while the event loop does other work. The design puts every writer of pynixd into one queue, and then runs a whole write as one
call to a thread. All choices are made; [Open](#open) lists the delays that remain and what is left out.

[The store engine](store-engine.md) says which package the database code is in, and
[the store architecture](store-architecture.md) which class owns it. This page says who waits for whom, and what ends each wait.
[The store database](../architecture/store-database.md) explains the tables.

## Problem

Measured on a build machine with 16 cores and a store database of 2.7 GB, and on a copy of that database, 2026-12-26 to 2026-12-28.
nixidae/nixidae#2364 has the commands.

| what a user sees | number |
| --- | --- |
| a write waits for other writes of the same pynixd | 5.5 s with eight writers |
| a client waits for a checkpoint that its own COMMIT started | 1.2 s, and 20 s on a busy disk |
| all pooled reads stop while another process holds the write lock | up to one hour |
| every later question of a kind waited for ever, twice on 2026-12-28 | an outage each; fixed in a2f5c473 |
| a registration, database part, median: quiet minute, busy minute | 1 to 2 ms, 27 to 35 ms. In the busy one 19 ms are changes of thread and turns of the event loop |

The causes:

1. SQLite has no queue for writers. Each sleeps and asks again, so the last one can lose many times. (Measured.)
2. A caller takes a connection and sends one statement after the other. Each goes to a thread and back, and the way back waits for
   the event loop. A registration of one path is 13 such calls, and the write lock is held during 8 of them. (Measured.)
3. A write that waits for the lock keeps one of the eight pooled connections, for up to 30 s at a time. Eight such writes stop
   every pooled read. (Read in the code.)
4. The automatic checkpoint of the WAL runs inside the COMMIT that fills it. (Measured.)
5. In a shared read, one caller reads for all others and hands its turn on. A caller that has left can get the turn. (Measured; the
   known case is fixed, the hand-over of the turn is still there.)
6. When a caller is cancelled two times in a row, the pool loses its connection slot for good, and the caller goes on while its
   COMMIT still runs. It takes two cancellations of `asyncio` itself; those of `anyio` are safe. (Measured on `main`.)

**What this does not solve.** Adding 300 `.drv` files took 9 s on a quiet machine and 113 s on a busy one. Most of that is
outside the database: this design pays for about 6 s of the 113 (an estimate from the last row of the table).

## What exists

| what | where | use here |
| --- | --- | --- |
| slots with names, a report and metrics | `db_slots.py` `DatabaseSlots` | one more of size 1 is the queue of the writers |
| connection pool, 8 `aiosqlite` connections, each with a thread of its own | `sqlite_db.py` `SqliteBackend.acquire_conn` | stays; a whole write runs on such a thread |
| a cancelled caller waits until its connection is closed | `sqlite_db.py` `SqliteBackend._checkin` | stays, and cause 6 is fixed in it |
| one place that nearly all write transactions pass | `sqlite_db.py` `SqliteBackend.transaction` | takes the writer slot |
| wait for the lock of another process, with a patience | `nix_tables.py` `NixTables._write` | stays the loop that runs a refused write again |
| one call for a whole read | `aiosqlite` `execute_fetchall` | replaces three calls |
| who holds the write lock, also of another process | `write_lock.py` | names the holder in the error |
| where the time of a call goes | `crossings.py` | one more field, `commit` |
| checkpoint after a collection | `sqlite_db.py` `checkpoint_wal` | shares its code with the new loop |
| one read for many callers | `coalesce.py` `CoalescedReads` | a leader for each batch, and no turn |
| a connection of a worker thread | `database.py` `sync_session` | stays as it is, for the collector |

## Options

| | what | gain | cost |
| --- | --- | --- | --- |
| A | today | — | the problem above |
| B | the writer slot, and a write in a thread of `anyio`, on a writer connection of its own | short writes | the caller can go on while its write still runs; the pool's writers stay outside the queue |
| C | a thread and a queue of our own | the best slowest write | about 400 lines. A draft of it had two ways to wait for ever |
| F | the writer slot for **all** writers, statements as today | the simplest change that ends causes 1 and 3 | the lock is still held during 8 turns of the event loop |
| D | F, and a whole write as one call on the thread of its pooled connection | F, and short writes | uses private parts of `aiosqlite`, as pynixd does already |
| E | F, and each write in a thread of `anyio` on a fresh connection | as D | as B: the caller can go on too early |

Milliseconds, 40 registrations a second beside 4 other writers, the event loop half busy, 4 s for each cell, two runs, load 14 to 24:

| | registration, median | registration, 99 % | other writers, slowest |
| --- | --- | --- | --- |
| A | 14, 10 | 533, 114 | 1,546, 636 |
| B | 4, 3 | 28, 68 | 434, 116 |
| F | 11, 7 | 40, 80 | 38, 91 |
| D | 4, 4 | 117, 13 | 122, 39 |

The runs are short, so only the large differences count: the queue for all writers cuts the slowest write, and one call cuts the
median. B, D and E are equal in speed. **What a cancellation does decides between them.** A caller was cancelled before, in and after the
transaction and in a running statement, by `anyio`, by `asyncio`, and by `asyncio` twice. Right means: the rows do not change after the
caller goes on, no slot is lost, and the work that follows a commit ran.

| | right, of 12 |
| --- | --- |
| E (and B): a thread of `anyio`, under a shield | 4: those by `anyio` |
| D with the clean-up of today | 1 |
| D with the clean-up [below](#a-wait-that-nothing-cuts-short) | 12 |

`Task.cancel()` of `asyncio` goes through a shield of `anyio`. In E the caller then asks whether the path is valid, reads "no",
and removes the files. Then the COMMIT lands: a valid path without files.

**D is chosen, and F is the first half of it.** C is refused because its gain is in the slowest hundredth only, and D does not need its code.

## Design

A **write** is a function of a `Session`. It runs statements and returns a value. It waits for nothing but its session.

### Step 1: a checkpoint that no client waits for

Built: `WalCheckpointer` in `pynixd-store/src/pynixd_store/wal_checkpoint.py`. It looks at the WAL every 5 s, on a connection of its
own. At 40,000 pages (Nix's number, 160 MB) it does this:

1. Three times: a copy with `PASSIVE`, which keeps nobody out, then a sync of the database file. SQLite syncs the file itself only after a
   copy during which nobody wrote. Beside steady writers that is the last step alone, and then all writers wait for the disk.
2. One more `PASSIVE`, for what the writers added during the last sync. When it leaves more than 1,000 pages, a reader still uses an old
   state, such as the plan of a collection. The loop stops here, and tries again after 15 s.
3. Once `RESTART`: it takes the write lock, copies the pages that are left, and waits up to 100 ms for the readers. Then the WAL starts
   again. When a reader stays, it tries again after 15 s.

| 40,000 pages, one writer every 2 ms, six readers of 5 ms, load 71 | slowest COMMIT, two runs |
| --- | --- |
| before: the copy inside a COMMIT | 362 and 383 ms |
| `RESTART` without the sync before it | 242 and 350 ms |
| as built | 110 and 91 ms |

- The sync uses one descriptor that stays open for the life of the process. To close any descriptor of the file drops all locks that
  SQLite has on it in this process.
- The writers' own checkpoint moves to 400,000 pages while the loop works, and back to 40,000 when it fails. It needs SQLite 3.51.3:
  3.51.0 has `NOOP`, which only counts, and 3.51.3 repairs a race between a checkpoint and a writer that can corrupt a database. With an
  older one the loop does not start.
- A WAL of three times its limit gets the warning `db_wal_grows`, every 10 minutes at most.
- `checkpoint_wal` after a collection keeps its `TRUNCATE`. The loop does not copy earlier than at 40,000 pages, because the first write
  after each copy syncs the head of the WAL with the lock held, up to 0.4 s.

This step is safe alone. It comes first: behind one queue, all writers would wait for a slow COMMIT.

### Step 2: one queue for all writers

Four changes, each a commit, each safe alone after step 1. **When it is urgent, step 1 and the first of these are enough.**

**2.1 The writer slot.** Built: `SqliteBackend.transaction` takes `SqliteBackend.writers`, a `DatabaseSlots` of size 1, then the
connection of the writes, then the write lock. That connection is not one of the pool ([why](writer-cache.md)), so no read waits for a
write, and reads go on beside a foreign lock.

- BEGIN asks for the lock for 250 ms (`busy_timeout`, which goes back to 30 s for the rest), waits 50 ms in the event loop, and asks
  again, until its patience is over. It **keeps the slot**: while another process has the lock, nobody behind could write either.
  250 ms is how long a cancelled caller waits for SQLite, which does not end such a wait before. 50 ms are there because SQLite can
  refuse at once.
- The patience counts from the call. It covers the queue and the lock: 5 minutes for Nix's own tables, 30 s for
  all others. Then the caller gets `DatabaseBusy`. The error names the write that had the slot, or the process that had the lock.
- A COMMIT that SQLite refuses (without a WAL, beside a reader) is rolled back, and `NixTables._write` runs the function again
  until the patience is over, as it does today for an hour. Writes that are not functions fail then, as today.
- The flush of the used paths and `prune_path_access` hold a connection when they begin a transaction. They give it back first. A task that
  holds a slot of the pool or of the writers and asks for the writer slot gets an error at once.
- `TimedConnection.end` closes a connection in a wait that nothing cuts short, see below, and then both slots go back. This ends cause 6.
  BEGIN, COMMIT and ROLLBACK need no such wait of their own: the close is behind them in the queue of the same thread. With only that
  wait uncut, all cancellations of the tests end right.
- After `close`, nobody opens a connection: nobody would close it, and its thread keeps the process alive.
- The roots report of an administrator sends its progress to the client, so it reads on a connection of its own, and not of the pool.
- `.links` rows go in transactions of 1,000 rows, not 50,000, so that others get in between.
- The `RESTART` of step 1 takes the writer slot. So it does not fight with pynixd's own writers, and the queue shows it.

**2.2 Limits and reports.** Built: 120 s for a read's slot, and `close` gives an error at once to all who wait for a slot (`DatabaseSlots.close`).
A slot that is held for over 10 s gets the log line `db_slots_held` at least every 10 s, also when nobody waits. A write has its own name there, in
`db_slots_waited_for` and in each error. `pynixd state --section database` shows the holders of this moment, and asks the database nothing for it.

Built: the last flush has 30 s in all, not 30 s for each of three tries, and the rows of nixidae/nixidae#2371 are in it
(`LocalStoreDB.close`). Its writes give up after 28 s, so their error still names who has the lock. When the 30 s are over, the log says
`db_last_flush_cut`.

**2.3 One call for one statement.** Built: each method of `SqliteSession` is one call to the thread, not up to three
(`SqliteSession._in_thread`). A registration goes from 13 calls to 8.

**2.4 The shared read.** Built: `CoalescedReads` has the form [below](#the-shared-read).

### Step 3: a whole write in one call

Built: `LocalStoreDB.run_write(name, write, until, committed)`. It takes the slot and a connection, and gives the thread of that connection
one call: BEGIN, the function, COMMIT, or ROLLBACK after any error. The writes that a client or a build waits for (`NixTables._write`:
registration, signatures, the build trace, invalidation, hashes) and the `.links` rows use it. So do the writers of statistics: the build
history, the placement trace, the last-used times, and what a bucket or a cache holds. All others stay as after step 2.

Measured on dynhetz over 21 hours, before the statistics moved: a row of the build history held the write lock for 26.2 ms in 11 calls, and
SQLite worked for 1.8 ms of it. The writers of statistics held it for 1,001 s of 2,290 s in all. The placement trace also writes at most
50 rows in a transaction.

- **The function stays `async`, and pynixd steps through it in the thread**, where the session answers at once. So one function serves both
  databases. A wait for something else raises at once and rolls back, and a check over the syntax tree finds it before that. Refused:
  plain functions. They need a second `register.py` for PostgreSQL, or PostgreSQL in threads, which nobody can end from outside.
- **A write that asked for the lock and got it runs to its end.** A cancelled caller waits for it, and then gets its cancellation. While it
  waits for the slot, or between two tries of BEGIN, it leaves at once and has written nothing.
- **`committed` runs in the event loop right after the COMMIT**, once, before the caller hears of a cancellation. It holds all that must follow
  a commit: the caches above the store (`_on_change`), `optimiser.wake()`, and the notes for the table of `.drv` hashes. An error in it is
  logged as `db_after_commit_failed`. The write stays a success.
- **No shield is around the registration of a new path** (`engine.py`, `add.py`, `builder/local.py`). It would cover the queue as well, so a
  client that left would keep the lock of its path for the whole patience. When the cancellation comes after the COMMIT, `one_unit` reads that
  the path is valid and keeps its files. Two kinds keep their shield, queue included. **A repair**, from the moment that its files are in
  place: the path is valid, so `one_unit` would keep the new files under the hash of the old ones. **A bucket**, from its published narinfo
  on: others read it, and it would name a path that is not valid.
- **On PostgreSQL**, `run_write` sends the statements one by one. A cancellation cuts them and rolls back, so a limit of the caller holds, as
  today. Only COMMIT is shielded: one that is cut can still land. `Task.cancel()` goes through that shield: nixidae/nixidae#2400.

### Step 4: the `.links` rows in the registration

Status: built. An add made two write transactions: its `.links` rows, then its registration. They are one, so an add asks for the
turn to write once. On dynhetz, writers waited 60 s of 650 s behind `LinkTables.record`.

exists: `nix_tables.register_valid_paths`, which takes `optimise`, `unsynced` and `moved` into its transaction already. `links` is one more.

| part | change |
| --- | --- |
| `LinkTables.beside(links)` | new: the rows of *links* that go into the registration, at most 1,000. What is more, it writes first, each 1,000 rows in a transaction of their own, as `record` does |
| `register_valid_paths(..., links=rows)` | writes them in its transaction, after the paths |
| `engine._register`, `engine.register_valid_paths` | hand *links* down |
| `stage_into_place` | returns the entries it made, and `add_to_store` registers them |
| `add_dump`, `add_placed`, the output of a build | the same |
| `LinkTables.record` | stays, for the optimiser, `optimise` and the collector |

**When the registration fails.** Its rows are gone with it. The entries in `.links` are there, with no row, and the collector lists
`.links` for an inode that has none. The same holds for each error or cancellation between the placement and the commit. The next add
of the same file finds the entry, so it does not count it as new and writes no row either.

**When the rows fail.** For `record` that is a line in the log. In the registration it is the end of the add. The statement is an upsert with no
foreign key, on a table that `usable` has seen. What is left are errors that also refuse the registration: a full disk, a lost server, a
lost lease. Damage to this one table alone would also end each add: a database that is damaged needs repair, and an add that goes on
hides it. On PostgreSQL there is one more, a deadlock with `LinkTables.forget`, when both have two inodes in another order. So `_rows`
sorts by inode.

**How long the writer is held.** 1,000 upserts into a table of 3.5 million rows take 1.1 ms when the inodes are new and rise, as btrfs
gives them, and 107 ms when they are random. That is the work `record` had, in one turn and not in two.

**Refused:** `execute_soon` for these rows. One add makes one statement. While 30 clients add, the queue gets one turn in 31, so it is full
after 1,000 paths and drops the rest. Each dropped row costs a later collection a listing of `.links`.

| test | planted fault |
| --- | --- |
| an add of a NAR, a dump, many files, and an inline build: one write transaction each, and a row for each entry | the rows are written by `record` |
| 25 entries with a limit of 10: three transactions, the last with the registration | all in one |
| rows that fail before the registration: the add goes on | the error goes up |
| the registration is refused, or its rows are: no row, no path, no file | |
| a client leaves while the rows before the registration wait: a new path is gone, a repaired one gets its row | |
| a repair of a path writes its new entries | |
| a store whose own tables are not usable: the add goes on | no question for `usable` |

### Step 5: one call for one statement of a write

nixidae/nixidae#2497. Status: built.

The maintainer's direction: a caller gets no connection. It hands over its statement, and the connection goes back when that is done. Steps 3 and 4 did it for the
writes that run often. 19 writes and 4 reads still use `LocalStoreDB.transaction`, which holds the one writer from statement to statement: BEGIN, each
statement and COMMIT are a call to the thread each, and between them the writer waits for the event loop. The words "today" and "still" in this
step mean the time before it.

`LocalStoreDB` and `InstanceDB` get two methods, and `RecordsDB` names them. Exists: `run_write`, and both are one line on top of it; `fetchone` and
`fetchall` are the same thing for a read.

| method | answers | for |
| --- | --- | --- |
| `execute(sql, params, name=, until=)` | the number of rows it changed | one statement |
| `executemany(sql, rows, name=, until=)` | nothing | one statement for each row, in one transaction |
| `run_write(name, write, until, committed)` | what `write` returns | more than one statement |

- **The name** is the caller's function, as in `transaction` today. So the lines of `db_crossings` keep their names.
- **`rows` is a sequence**, not an iterator: a caller may run the same write twice.
- **Then `transaction` goes away** on `LocalStoreDB`, `InstanceDB` and `RecordsDB`. A test over the syntax tree finds one that comes back.
- **The engines do not change.** `SqliteBackend.transaction` then has only tests as its callers. Its removal is a piece of its own, because 40 places in the tests hold the write lock with it.

Who moves where:

| to | writes |
| --- | --- |
| `execute` | `BucketIdTables.written`; `BucketNarTables.intend`, `stored`, `forget`; `BuilderPlatformTables.seen`, `forget`; `ProvisioningTables`, all four; `UnsyncedTables.synced`, `block`, `unblock`; `LocalStoreDB._prune` |
| `executemany` | `OptimiseQueueTables.done`, `DrvHashTable.write`, `BuilderPlatformTables.record` |
| `run_write` | `BucketIdTables.intend`, which writes and then reads; `NixTables.forget_dead_drv_traces`, whose statement `register.py` holds |
| `fetchone` | the reads `BucketIdTables.find`; `BucketNarTables.find`, `stored_at`, `sharers` |

#### A cancelled caller

Today a cancellation cuts such a write between two statements and rolls it back. With `run_write` on SQLite, a write that has the lock runs to its end. Then a
`Task.cancel()` is raised, and a cancelled scope of `anyio` speaks at the caller's next wait. A cancellation during COMMIT does the same today: it becomes the usual
case, so each write must stand it:

| write | what the row then means | who repairs it |
| --- | --- | --- |
| `ProvisioningTables.registered` | the token is used, and the builder got no answer | a scope: `join` answers, and `left` ends the machine. `Task.cancel()` comes only when pynixd stops, and its provisioner ends each live row then, or at the next start |
| `ProvisioningTables.record_launch` | a launch that never reached the provider | the provisioner, after `launch_timeout`, at its end or at the next start |
| `BucketNarTables.intend` | an add that stopped part way | the next add of the path, the next start, or `retry_unfinished`, as after a crash |
| `BucketNarTables.stored` in a repair | **a valid path whose bytes do not match its hash** | nobody: see below |
| the others | the row says what is true | - |

**A repair of a path in a bucket** can bring other bytes, when a build is not reproducible. The row then named the new object, and the hash of the path changed later, in the
registration. A narinfo that failed to go in between left the two apart for good, and so did a crash; a cancellation would have done it often. Now `Placed.moved` carries the
object, and the registration writes the row in its own transaction. With the same bytes the row changes at once, also under the key of a new epoch.
A repair that fails puts the old narinfo back, because the new one names an object with no row. A crash between the narinfo and the registration leaves it so,
until the next repair or signature of the path; pynixd reads its rows, so only a client that uses the bucket as a plain cache sees it.

#### The four reads

A transaction for a read takes SQLite's write lock, so it waits behind all writers. `BucketNarTables.unfinished` was the first to stop that; it held the lock for 5 s on sg1.

**On PostgreSQL the transaction also reads the lease**, so an instance that lost it gets `LeaseLost` from these reads today, and gets an answer after this step.
What a wrong answer could do:

| read | then | what holds without the lease check |
| --- | --- | --- |
| `BucketIdTables.find` | `claim` compares ids, and may propose one | the proposal is a write, with the lease check |
| `BucketNarTables.find` | a read of a NAR; `remove_locked`, as `sharers` | a stale read of a NAR is harmless |
| the same, in a repair | the object is put again | `_key` asks its own clock for the lease, before the first byte. Without a lease the key has no epoch, and could be another holder's |
| the same, in `publish` | the narinfo is replaced | the lock of the path, asked right before; it was asked only after the put |
| `BucketNarTables.stored_at` | an add takes the object of another path | the row and the registration are writes, with the lease check |
| `BucketNarTables.sharers` | **the object is deleted from the bucket** | `BucketContent._fenced`: this process still holds the lock of the object's key, which each adder of that key needs, and its lease has time left by its own clock. And the key names the epoch: a later holder writes no row with it, so "nobody shares it" stays true |

A delete in the bucket cannot join a transaction, so the lease check of `sharers` never covered it: the lease could go between the two. The epoch in the key does
([upgrade-handover.md](upgrade-handover.md)). Without a lease there was no check, and nothing changes.

A read now waits for a reader's place, 120 s at most, and not 30 s for the writer.

### Step 6: a write that lets the others go first

nixidae/nixidae#2497. Status: built.

The maintainer's decisions (2026-12-31):

- `execute_soon` puts a statement into a queue and answers at once. The queue runs while no other write runs or waits. It does no batching.
- The use of paths has a controller of its own. It commits every second or every 100 or 1,000 paths, and puts its statements on `execute_soon`.

#### What it gains, and what not

| | |
| --- | --- |
| **gains** | a write that somebody waits for no longer stands behind the times of last use. Each statement writes 100 rows and not 200, so the lock is held for less time |
| **the most it can gain** | 12 s of the 650 s that writers had their turn while others waited: 1.8 %. One statement holds the lock for 6 ms on average (14.7 s / 2,324) |
| **is so already** | each chunk of a flush is a transaction of its own in the queue of the writers, so a write waits for one chunk at most today too. The gate takes away the chunk that stands in the queue before it, not the one that runs |
| **cannot gain** | a statement that runs is not interrupted. `mark_paths` already answers at once, so no caller gets its answer sooner from the queue itself |
| **does not see** | another process, and the threads of the collector with a connection of their own (`refresh_roots`, `LinkTables.record_all`) |

#### The parts

| part | file | what it does |
| --- | --- | --- |
| `DatabaseSlots.idle(until)` | `db_slots.py` | the gate: waits until nobody has a slot and nobody waits for one |
| `SoonWrites` | `soon_writes.py`, new | the queue. `LocalStoreDB.execute_soon` puts a statement in |
| `PathUse` | `path_use.py`, new | the controller of the use of paths |

`run_write`, `SqliteBackend._writer`, the `Backend` protocol, `RecordsDB` and `InstanceDB` do not change.

exists: `db_slots.py` `DatabaseSlots`, first in, first out: it gets the gate. `local_store_db.py` `mark_paths`, the two sets and `flush_references`: they move into `PathUse`.
`asked.py` `AskedPaths` keeps what clients were told of for 15 minutes, so a collection needs nothing new. None found for a write behind the others: priority, soon, later, idle, defer,
in `pynixd-store`, `pynixd` and the design pages.

#### The gate

```python
class DatabaseSlots:
    _emptied: anyio.Event | None = None
    """Somebody waits in :meth:`idle`."""

    async def idle(self, until: float) -> None:
        """Wait until nobody has a slot and nobody waits for one; until *until* or :meth:`close` at most. It takes nothing."""
        while not self._closed and (self._held or self._queue):
            left = until - time.monotonic()
            if left <= 0:
                return
            if self._emptied is None:
                self._emptied = anyio.Event()
            with anyio.move_on_after(left):
                await self._emptied.wait()

    def _wake(self) -> None:
        if self._emptied is not None and (self._closed or not (self._held or self._queue)):
            self._emptied.set()
            self._emptied = None
```

`_wake` is called at three places, each before anything that can raise, such as a log line:

1. `release`, after the checkout left `_held`.
2. `_dequeue`, straight after `del self._queue[checkout]`. One that gives up in the queue gives its slot back inside `anyio`, and not through `release`. Without this wake, the gate waits until its time is over.
3. `close`.

Why it is right:

- **`idle` takes nothing.** So a cancellation there has nothing to give back, and loses no wake.
- After `idle` there is no turn of the event loop before `writers.acquire` takes the slot. If that changes one day, the statement stands in the ordinary queue, and nothing is wrong.
- A wake can come too early: `_dequeue` of a caller that gets its slot in the same step. The loop looks again.
- The checkpoint takes its slot in the same object (`wal_checkpoint.py` `_restart_is_busy`), so the gate sees it.

**One ordinary write waits for one statement of the queue at most**, because one task runs the queue, one statement at a time.

#### The queue

```python
class _Statement(NamedTuple):
    name: str
    sql: str
    params: Params
    aside_until: float
    """From then on it waits as any other write (:data:`ASIDE_S` after it was put in)."""


class SoonWrites:
    def __init__(self, db: LocalStoreDB) -> None: ...

    dropped: int
    """The statements that the database refused, and those that found the queue full."""

    @property
    def waiting(self) -> int: ...
    def put(self, name: str, sql: str, params: Params) -> None: ...
    async def empty(self) -> None:
        """Wait until each statement has run or was dropped. It does not make them faster."""

    async def run(self) -> None:
        """The loop of the store."""

    async def drain(self, until: float) -> None:
        """Run all of them in the caller's task, with no gate. For the close, when :meth:`run` has ended or never began."""


class LocalStoreDB:
    def execute_soon(self, sql: str, params: Params = (), *, name: str | None = None) -> None:
        """Run one statement later, behind the writes that somebody waits for. Its loss must be no error, nor a second run.

        It answers nothing, and says no error. The statements run in their order, each in a transaction of its own.
        *name* as in :meth:`execute`.
        """
```

`run` is this loop. On PostgreSQL there is no gate: the server has many writers.

```python
while True:
    while self._queue:
        if (writers := self._db.queues.get("write")) is not None:
            await writers.idle(self._queue[0].aside_until)
        try:
            await self._write_first()
        except DatabaseBusy:
            await anyio.sleep(AGAIN_S)
    self._put = anyio.Event()
    await self._put.wait()
```

| question | answer |
| --- | --- |
| how long it waits for others | `ASIDE_S` = 5 s, **from when it was put in**, not from when it is the first. So 1,000 statements on a store that never rests are late by 5 s and their own time, not by 5,000 s |
| when it leaves the queue | in `committed` of `run_write`, which on SQLite runs exactly when the rows are there. A `Task.cancel()` during the write raises after the COMMIT. Without this, the close would run the statement a second time |
| `DatabaseBusy` | it stays the first, and the loop tries again after 1 s. Nothing else could write either. Each try has the patience of 30 s, and logs who has the lock, as today |
| any other `DatabaseError`, also `LeaseLost` | it is dropped. The next one runs |
| any other exception | a bug. It leaves the loop, and ends the store, as in every loop of `Background` |
| how many | `MOST` = 1,000. One more is dropped. `PathUse` never puts in more |
| what the log says | `db_soon_dropped` with the name, the last error and the count: at the first one, and then once a minute at most |
| a read-only or closed store | `execute_soon` does nothing, as `mark_paths` today |
| before `start` | it waits in the queue. `close` runs it, also when `start` was never called |
| a crash | loses the queue |
| `Task.cancel()` on PostgreSQL | can hide a COMMIT that landed. The statement then runs twice, so each user must bear that; `touch` does |

After an error, `_write_first` removes the statement only when it still is the first: on PostgreSQL the connection can fail after the COMMIT, when `committed` has removed it already.

#### The controller of the use of paths

`LocalStoreDB.mark_paths` and `mark_path` stay, as one line each: `execution.py` has them in a protocol, and four callers use them. They also ask for `schema.usable`.

```python
class PathUse:
    def __init__(self, db: LocalStoreDB) -> None: ...

    pending: dict[MarkKind, set[str]]

    def mark(self, paths: Iterable[StorePath | str], kind: MarkKind) -> None: ...
    async def run(self) -> None:
        """The loop of the store."""

    async def write(self, until: float) -> None:
        """All that is pending, now, in the caller's task: ``drain``, then a round with ``drain``. For the close and the tests."""

    async def _round(self, out: Callable[[], Awaitable[None]]) -> float | None:
        """Write what is pending. The seconds of its reads, or ``None`` when something was not written."""
```

The loop:

1. Wait for the first path. **No path: no timer and no work.**
2. Wait for a second, or for the 1,000th path.
3. One round, with `out` = `SoonWrites.empty`.
4. Rest for ten times as long as the reads of the round took, but for 1 s at least and 60 s at most. After a round that failed: 30 s.
5. Paths that came in the meantime count at once in steps 1 and 2.

A round:

1. Copy the sets, and note `soon.dropped`.
2. Read the closures, and the rows that are older than `touch_resolution_s`, on one connection. These are the statements of today. Sort the rows in the order of the table, as today.
3. Give the connection back. Put one `touch` for each 100 rows on `execute_soon`, 1,000 statements at most, and wait for `out()`. Then the next 1,000.
4. **The paths leave the sets when all of it has run and `soon.dropped` is the same.** Else they stay. A second round writes only what is still too old, so this costs little.

| question | answer |
| --- | --- |
| "100 or 1,000 paths" | 1,000 used paths end the wait, and one statement has 100 rows. They do not end the rest, so rounds begin a second apart at least. Measured for 15 s with paths in random order, all with an old time: at 1,000 a second 16 MB written, and 3 MB with the flush each 5 s; at 3,000 a second 48 MB, and 9 MB. With a round for each 1,000 paths it was 126 MB. It ends when each path was written once, for 5 minutes. One used path can stand for thousands of rows: a system has 4,260 |
| the rest | the reads for one system take 50 to 60 ms on dynhetz (measured). A client that builds names it all the time, so a round each second would cost 5 times what it costs today, and more for a large build. With the rest, the reads use a tenth of one thread at most. Up to 100 ms of reads, the second of the maintainer holds |
| a statement is lost | the paths stay, and the next round writes them. This is today's rule, and it matters: an old time on a **dependency** also deletes the path above it, however new that one is (`Collector._plan_lru`) |
| a path that is not valid yet | gets no row, as today. The next use of it writes it |
| a path that is deleted | `touch` takes only valid paths. The row of a path that came back is never older than its registration (`SQLITE_SEEN`) |
| `touch` runs late | it writes the time at which it runs, so the path looks newer, and stays |
| a clock that jumps | the waits use the monotonic clock. A time in the future is too old for `outdated`, as today |
| a lower `touch_resolution_s`, also 0 | is read in each round. Nothing else depends on it |
| memory | the paths of the running round and of the time after it, as today. No list of what was written |

#### A collection

Nothing changes: it does not wait for the queue.

- A use is in the table after about 1 s, plus the rest of at most ten reads and 60 s, plus 5 s and the ordinary queue on a store that never rests. Today it is 5 s, plus the ordinary queue.
- pynixd's own collections keep each path that a client was told of for 15 minutes, and what it refers to (`AskedPaths`, `GarbagePlanner.asked_paths`). A build holds its inputs. So a path that was used some seconds ago does not depend on the table.
- `gc_max_age` and `gc_min_life` are hours or days.
- **PostgreSQL**: the same. The queue of another instance could not be asked anyway.

#### Start, close, hand-over

**Start.** `LocalStoreDB.start` spawns one task, `_loops`, in the task group of the store. It runs three loops in a task group of its own: `PathUse.run`, `SoonWrites.run`, and `_write_drv_hashes`. The third is
the second half of `flush_loop`: every 5 s, `drv_hashes.write()`. `flush_scope` is the cancel scope of this task, and `_flush_ended` its end, as today.

**Close** (`_end_loops_and_flush`):

1. Cancel `flush_scope`, and wait for the end of the task. A statement that runs ends first, because `run_write` waits for it.
2. In the 30 s of `_LAST_FLUSH_S`, with the 28 s of `_LAST_WRITES_S` as `until`: `path_use.write(until)`, then `drv_hashes.write(CLOSING_S, until)`. After an error the round has two more tries, a second apart: no other round comes, and a server that starts again ends each connection once.
3. The checkpoint loop and the pool, as today.

`write(until)` first runs what is in the queue, then one round. Both need no loop, so a database that never had one closes the same way. A `DatabaseBusy` ends it: its try had all the time there was.
`db_last_flush_cut` gets the field `soon`.

**Hand-over.** The old process closes, as above. The new one has a queue of its own. Both may write one row; the last time wins, and both are right.

**A cancelled close.** By a scope: the shield lets it go on. By `Task.cancel()`: the rest of the queue and the paths are lost, and the pool closes, as today.

#### Owners

| thing | owner | ends |
| --- | --- | --- |
| the three loops | the task group of the store, through `LocalStoreDB._loops` | cancelled at `close`, or with the store |
| a statement in the queue | `SoonWrites` | its COMMIT, its error, or the end of the process |
| the paths that are pending | `PathUse` | when all their rows are written |

#### Waits

| who waits, for what | what ends it | the other side is cancelled | raises or dies | never answers | the waiter is cancelled |
| --- | --- | --- | --- | --- | --- |
| 16. the queue at the gate, for the writers | nobody has the turn or waits for it | `_dequeue` or `release` wakes it | the same | 5 s after the statement was put in, then it is an ordinary write: row 1 | it holds nothing |
| 17. `PathUse`, for the queue to be empty | the last statement ran or was dropped | only by the close, which cancels both | the store ends | the lock of another process: no limit, and the paths wait in memory, as today. The log names the process each 30 s | the paths stay pending |
| 18. `PathUse`, for a path | the first one | - | - | - | - |

#### Seen from outside

- `pynixd_store_db_soon_waiting` and `pynixd_store_db_soon_dropped_total`, with the label `store_id`, in `StoreDatabaseCollector`.
- The line `db_soon_dropped`, and the debug line `path_use_written`.
- `db_crossings` names the write `PathUse`. The wait at the gate is before the write, so `queue_ms` does not have it, and no new field is needed.

#### What changes where

| file | change |
| --- | --- |
| `db_slots.py` | `idle`, `_wake`, the three calls |
| `soon_writes.py` | new, about 110 lines |
| `path_use.py` | new, about 130 lines: `MarkKind`, `_touch`'s statement, `_expand_closure`, `TOUCH_RESOLUTION_S` and the round |
| `local_store_db.py` | loses these, `_TOUCH_CHUNK`, `flush_references`, `flush_retry_seconds` and the two sets. Gets `execute_soon`, `soon`, `path_use`, `_loops`. `reference_flush_interval` becomes `drv_hash_interval`: it is the time of that loop alone |
| `engine_store.py:1205` | sets `db.path_use.touch_resolution_s` |
| `metrics.py` | the two metrics |
| `tests/functional/test_gc_max_age.py` `_freeze_tracker` | `db.flush_scope.cancel()` with an `assert` that it is there, and no `getattr`: a new name would switch it off without a word, for all the files that import it |
| `tests/unit/test_path_access.py`, `test_path_access_statements.py`, `test_db_write_hygiene.py`, `test_s3_upload.py`, `test_gc_build_kind.py` | `flush_references()` becomes `path_use.write(until)`, and the two sets `path_use.pending[...]`. The tests of three tries become tests of paths that stay |
| `docs/architecture/store-database.md`, `docs/design/derivation-hash-table.md`, `docs/design/shared-pool-store.md:49` | "every few seconds" is every second; the names |
| this page | rows 12 and 13 of Waits name `path_use.write`; the rows above |

In commits: the gate with the queue; `PathUse`; the rename and the documents.

#### Refused

| what | why |
| --- | --- |
| `run_write(..., soon=True)` for `DrvHashTable.write`, `_prune`, `sweep_chunk`, `synced` | nobody asked for it, and no number says that they disturb. With one user of the gate, there is no `anyio.Lock`, no order between users, and no short `until` that a lock would keep too long |
| `executemany_soon`, and `execute_soon` on `InstanceDB` and `RecordsDB` | no user |
| `soon_written()`, which makes the queue an ordinary writer | the close has `drain`, and a collection does not need it |
| a collection that writes first | see [A collection](#a-collection). It would hold up each pass on a full disk by up to 30 s, and it would write the marks of the tests over the times that they set |
| a memory of the paths of the last 5 minutes | a lost statement would hide its paths for 5 minutes. A row can then be 10 minutes old and not 5. A path that was named before it was valid would not bring its dependencies. It does not help for builds, where each one names a new derivation above the same closure. The rest between two rounds does, and has no state |
| dropping a statement after three busy tries | 90 s, and then a loss, for a lock that nobody else has either |
| a field `aside_ms` in `db_crossings` | the wait is outside the write |
| a priority inside `DatabaseSlots` | a second queue in the object that each read passes. `idle` is one method |

#### Tests

A prototype on the real `DatabaseSlots`, `SqliteBackend` and `LocalStoreDB` passed on `asyncio` and `uvloop`, with the fork of `anyio` that pynixd uses. Each fault in the last column was planted, and was found.

| test | planted fault |
| --- | --- |
| one waits for the turn and gives up, by `Task.cancel()`, by a scope and by its patience, before and after it was given the turn: the queue goes on within a second | no wake in `_dequeue` |
| the holder leaves: the queue goes on | no wake in `release` |
| `close` with a statement at the gate: it is refused at once | no wake in `close` |
| ordinary writes without a pause, 20 statements: all are in after one time `ASIDE_S`, not after 20, and none before | the time counts from the first place; no gate |
| the task of the queue is cancelled while its statement runs, by scope and by `Task.cancel()`: the drain does not run it again | it leaves the queue after the call, not in `committed` |
| random, 25 seeds: writes that leave in both ways or have 4 ms of patience, a close at a random moment, then the drain. Each statement is there once, in its order. No ordinary write waited for more than one. No slot is taken | no wake in `release` |
| 99 paths wait for the second, and the last one of a full round does not. No path: no round | |
| 250,000 rows: none is dropped | |
| close with no loop writes all that is pending, once | |

These are in `test_soon_writes.py` and `test_path_use.py`, and beside them:

- A statement that fails does not stop the next. A full queue drops and counts, and the log has one line in a minute.
- A lock of another process: the statement stays, and is written when the lock goes. `close` behind it has one limit: `test_a_stop_behind_a_foreign_lock_has_one_limit` stays, with the name `PathUse`.
- A statement of a round fails: the paths stay pending, and the next round writes them. Fault: the paths leave when they are put in.
- A round that reads for 0.2 s is followed by 2 s without a read. Fault: no rest.
- PostgreSQL: the queue does not ask the gate, and a lost lease drops the statement and ends nothing.
- An ordinary write that asks after a statement at the gate goes first. The prototype shows this only through the time in "ordinary writes without a pause": its random runs also pass without the gate, because one flusher in a queue that is first in, first out is never ahead of a write more than once.
- `execute_soon` returns while another write has the lock.
- The check over the syntax tree in `test_writer_queue.py` reads the two new files.

After it is live: `db_crossings` of `PathUse` and of the registrations for a day on dynhetz, against the 12 s of 650 s.

### A wait that nothing cuts short

Three things need it: the end of a write, the close of a connection, and the removal of files in `one_unit`. Each is one call to a thread,
and the thread sets a future when it is over.

- The caller waits **on that future**, in a loop, **and** under a shield of `anyio`. The loop is against `Task.cancel()`, which the shield
  does not stop. The shield is against `anyio`, which cancels again at each turn of the event loop: without it, a wait of 1.5 s used
  1.4 s of the processor.
- `pynixd_store/uncut.py` `until_done` is this wait.
- There is **no task** in between. At the end of the event loop, `asyncio` cancels every task that is left, and an inner task would end
  before its write.
- Then `committed` runs and the slots go back, in code that does not wait. After that the caller gets its cancellation.
- **A cancellation by `asyncio` wins over an error.** The error is logged. `asyncio` cancels only once, so a caller that saw only the error
  would go on working. A scope of `anyio` cancels again at the next wait, so there the caller gets the error.
- `one_unit` keeps the files when its question to the database fails, and raises the first error, not that one.

A probe of this form was right in all cases: three kinds of cancel, each before the lock, in the function, in a statement and together with an
error; the end of the event loop during a write; and no use of the processor.

### The shared read

`is_valid_path` and the build trace answer many callers with one read: a large build asked for 1,464 paths at once, and a client behind
them waited 6.5 s. An answer is never older than its question, because a caller roots a path and then asks if it is valid.
So nobody joins a read that has begun.

| | how | what is wrong or right |
| --- | --- | --- |
| W1 | before: the first caller reads for all, and hands the turn on | the turn can go to a caller that has left |
| W2 | a task of the store reads | `NixTables` has no owner for a task; a start, a stop and their order are new |
| W3 | no sharing | on PostgreSQL the queue comes back; on SQLite the event loop reads, and can stop for 5 s without a WAL |
| W4 | each batch has a leader, and no turn exists | chosen |

In W4 the first caller opens a batch and leads it. Others join until its read begins. The leader closes the batch, reads, and sets the
batch's event in a `finally`. Only one leader reads at a time.

- **The leader is shielded**, so a caller that stays waits for two reads at most. Without the shield it waited 104 and 116 ms
  while 200 leaders left one after the other in mid-read, and 58 and 55 ms with it (one read took 40 ms).
- **When a leader is cancelled all the same** (`Task.cancel()`), its batch has no answer, and those who wait ask again. They do not get
  its cancellation as an error.
- An error goes to every caller of the batch, to each as an exception of its own and of the same type.
- **Each caller has a limit of its own, 130 s**, for the reads of others. Then it gets `DatabaseBusy`.
- **The read has 130 s too.** The shield keeps out the limits of the leader's own caller, so without this one a server that never answers
  would hold the leader for ever. The read is then cancelled, and its callers get `DatabaseBusy`. On SQLite the leader still waits
  for the thread, so a read on a frozen disk has [no limit](#a-wait-without-a-limit).
- A leader that gives up waiting takes nobody with it: its batch has no answer, and the others ask again with their own patience.
- The limit is longer than the 120 s for a connection, whose error names who has the connections.
- `uncut.py` `cut_after` is the limit. A `Task.cancel()` that comes while the cut read cleans up wins over the error.
- 200 random runs with cancellations of both kinds and errors: no caller hung, no answer was too old. A batch that others join after its
  read began failed 18 of 20 runs, and a leader that tells nobody 10 of 20. 1,464 questions at once take 23 ms and one read.

### PostgreSQL stays as it is

The server queues its writers, so there is no writer slot, and several writes run at once on the pool of 8. This design changes only the
shared read there.

**Refused here: limits against a server that stops answering.** They were a part of this design. A review and a test showed that each limit opens a new
question: a COMMIT that a limit cuts can still land later, so the files must stay until its result is known, and the pool of
`psycopg` has waits of its own. That is a design of its own, nixidae/nixidae#2400, with these findings.

## Owners

| thing | owner | ends |
| --- | --- | --- |
| the writer slot | the caller of `transaction` or `run_write` | when its connection waits for the next write or is closed; no cancellation cuts that short |
| a write that runs | the thread of its connection. The caller waits for it always, so nothing outlives its caller | COMMIT, or ROLLBACK |
| a pooled connection | who has its slot, else the pool | closed after an error or a cancellation, and at `close` |
| the connection of the writes | who has the writer slot, else `SqliteBackend._write_conn` | closed after an error of the database or a cut call, and at `close`. A cancellation during a COMMIT closes it not: that write is over |
| the write lock of SQLite | the running write | COMMIT, ROLLBACK, or the end of the connection |
| the checkpoint loop and its connection | the task group of the store | cancelled at `close` |
| a batch of the shared read | its leader | the leader's `finally` |

**Order of locks:** temporary root → path lock → writer slot → write lock of SQLite. A read takes a slot of the pool, and nothing after it. A task with
a slot of the pool that begins a write gets an error: it would keep a reader's place for as long as it waits. Who
holds a slot waits for nothing but the database: a check over the syntax tree is a test (`test_writer_queue.py`).

Two writers stay outside the queue: `refresh_roots` and `LinkTables.record_all`, which run in worker threads of the collector with a
connection of their own. They take the lock as another process does, for short transactions, and give up after 5 s, as today.

## Waits

Rows 1 to 13 are SQLite. "Drops" is what a killed process does: the kernel frees its locks. "Its patience" is 5 min or 30 s from the call.

| who waits, for what | what ends it | the other side is cancelled | raises or dies | never answers | the waiter is cancelled |
| --- | --- | --- | --- | --- | --- |
| 1. a write, for the writer slot (`DatabaseSlots.acquire`) | the write before it is over | its clean-up gives the slot back | the same | its patience, then `DatabaseBusy` with the holder's name | leaves the queue; it has written nothing |
| 2. a write with the writer slot, for its connection to open. Only the first one, and one after an error | the file is open | gives the writer slot back | the caller gets the error | as 4 | gives the writer slot back; it has written nothing |
| 3. a write, for the lock of another process (BEGIN) | that process commits | another process: as "dies" | drops | its patience, then `DatabaseBusy` with pid and command | goes on after 250 ms at most. If the lock came in that time, as 4 |
| 4. a write in step 3, for its function and COMMIT | they are over | the thread is not cancelled | ROLLBACK, and the caller gets the error | a frozen disk: no limit, a person ends it, see [below](#a-wait-without-a-limit) | waits to the end, then goes on; `committed` ran if the rows are there |
| 5. COMMIT without a WAL, for readers | they are done; new readers are kept out | closes its connection | drops | 30 s, then ROLLBACK and once more, until its patience is over | as 4 |
| 6. a read, for a slot of the pool | a holder is done | its clean-up gives the slot back | the same | 120 s, then `DatabaseBusy` with the holders | leaves the queue |
| 7. a read, for its statement | it is over | the thread is not cancelled | the caller gets the error | as 4, for one of the readers' connections | the statement is interrupted; goes on when the connection is closed. Without a WAL, behind a COMMIT: up to 30 s |
| 8. a caller of a shared read, for the leader | the event of the batch | asks again | an error of its own | its own 130 s, then `DatabaseBusy` | leaves; it was promised nothing |
| 9. a leader, for the leader before it and then for its read | that read is over | gives the lock back | the same | 130 s for each. After the first only it gets an error, after the second its batch does | waits to the end: two reads, or both limits |
| 10. the clean-up of an add, for the answer whether its path is valid (`one_unit`) | the read | keeps the files | keeps the files | 130 s, then keeps the files | shielded, so this limit is its end |
| 11. the checkpoint, for writers and readers | they are done | as 1 | logged, again after 5 s | gives up after 100 ms for each lock, again after 15 s | the store closes: interrupted, then closed |
| 12. `close`, for running writes | they are over; after the last flush, who waits for a slot gets an error at once | as 1 | goes on | no limit: the log names the holder, and systemd ends the process | waits to the end, then goes on |
| 13. the last writes at a stop (`PathUse.write`, `DrvHashTable.write`) | the write | as 1 | logged; the times of last use of some seconds are lost | 30 s in all, but a COMMIT that runs, and a flush that the stop finds at work, end as 4 | shielded |
| 14. PostgreSQL: a statement or COMMIT | the answer | another machine: as "dies" | the connection is dropped, the caller gets the error | as today: no limit for a server that is stopped, nixidae/nixidae#2400. A shared read, and the question of `one_unit`, end after 130 s | as today |
| 15. PostgreSQL: a connection of the pool | one comes back | its clean-up gives it back | the same | 30 s, the default of `psycopg_pool` | leaves the queue |

No wait outlives a restart of pynixd: a queue is in memory, and a new process begins with an empty one.

### A wait without a limit

A thread that waits for a disk cannot be stopped from outside. A shared read then holds its leader, and the others get an error after 130 s. When the disk is frozen, a write holds the slot, and all other writes end
after their patience with the name of that write. pynixd does not end itself: a large write on a slow disk is slow and
right. A timer of the event loop reports a slot that is held for over 10 s, **also when nobody waits for it**, and the age counts from the
call and not from the last report. `pynixd state` shows the holder too.

## Harm to others

| who | what | what the others lose |
| --- | --- | --- |
| a client with many paths, or 16 substitutions at once | one write for each path, first come first served | nothing but their place in the queue |
| a client with 10,000 paths in one registration | one transaction, as in Nix | the queue stands for 0.5 to 1.8 s, and for 1.6 to 4.0 s with 10,000 derivations. See [Open](#open) |
| a collection | writes of 1,000 rows | one such write at a time |
| another process that holds the lock | every write waits | writes fail after 5 min or 30 s. Reads go on |
| a client that leaves at any moment | — | nothing |
| a reader that stays open | the WAL grows | disk space, as today; the warning `db_wal_grows` |
| a PostgreSQL server that stops answering | its statements wait | the store does not answer until the server does, as today: nixidae/nixidae#2400 |

## Seen from outside

| failure | what shows it | today |
| --- | --- | --- |
| writes wait | metrics `pynixd_store_db_slot_waiters` and `pynixd_store_db_slot_wait_seconds_max`, with the label `kind`: `pool`, `write` | the same |
| one write or read holds a slot | log `db_slots_held`, at least every 10 s: who, for how long, and how many wait. `pynixd state` | the log |
| another process holds the lock | log `db_write_lock_timeout` after 30 s, with pid and command; the error of the client has them too | the log only |
| a write held the lock for over 1 s | log `db_write_lock_held` | the same |
| where the time goes | log `db_crossings`, every minute; `queue` is the wait of a write for its turn, `commit` a part of `sqlite`. Of `locked`, `cpu` is what the thread computed; `runnable` is its wait for a processor, and `from_disk` counts the writes that read from a disk with the lock in hand. `read_kib` is how much they read, before COMMIT and in it. For one operation: [Slow operations](slow-operations.md) | the same |
| the checkpoint loop fails | log `db_checkpoint_loop_failed` | — |
| what follows a commit fails | log `db_after_commit_failed` | — |

## Upgrade

- No table changes. The way back is the older program.
- In a hand-over, both processes write the same database, each with its own queue. To each other they are "another process", which SQLite
  allows. The old one may drain for up to a day, but it holds the lock only for one write. When it is the one that others wait for, the error
  and the log name it by its pid, as any other process. Both may run a checkpoint loop: SQLite allows one checkpoint at a time, and the other tries again.
- The writes of the table of `.drv` hashes (nixidae/nixidae#2371) pass `transaction` with no connection held, as all others.

## Tests

Each fault is put into the code first, and the test must fail with it. Tests cancel with an `anyio` scope, with `Task.cancel()`, and with
two in a row.

| for | test | the planted fault |
| --- | --- | --- |
| waits 1 to 5 | the caller leaves in the queue, in BEGIN, in the function, in COMMIT and after it: rows are there exactly when COMMIT succeeded, they do not change after the caller goes on, `committed` ran exactly then, no slot is lost | the clean-up of today; a shield of `anyio` alone |
| a wait that nothing cuts short | a long write whose caller left uses no processor time; the event loop ends during a write; a cancellation and an error together end in the cancellation | no shield; an inner task; the error raised first |
| an error at each point | the connect, BEGIN, the function, COMMIT, ROLLBACK, `committed` and a log line raise: the caller gets an answer, and the next write passes | a slot that is not given back |
| patience | behind a foreign lock, a write with 0.5 s ends at about 0.5 s, though one with 60 s has the slot. When readers hold all connections, a write goes on | no limit on the wait for the slot |
| reads beside a foreign lock | 20 writes wait, and a pooled read answers | the slot after the connection |
| wait 3 | a second process holds the lock, dies with it, or never lets go: the write lands, lands, ends at its patience | a loop without an end |
| wait 5 | without a WAL, a reader stays longer than one try of COMMIT: the registration lands | no second try |
| waits 8, 9 | the random runs above, and a read that never answers: all callers end at the limit | a batch that is joined late; a leader that tells nobody; no limit of the caller |
| wait 10 | the pool is full while an add fails: the files stay | no limit |
| wait 12 | close with waiting writes, a running one, a foreign lock, and twice | a waiter that is not told |
| wait 13 | a stop behind a foreign lock ends after one limit | three tries with a limit each |
| step 1 | the size of the WAL beside a steady writer, short reads, an old reader, a slow sync; no writer waits for the sync; SQLite's lock stays; a loop that raises | twelve, in `test_wal_checkpoint.py`: no last step, no sync, a closed descriptor, and others |
| order of locks | the check over the syntax tree, and the error at run time | a transaction inside a connection |
| after a commit | a build that is cancelled in its registration: its outputs are linked | the wake after `run_write` |
| harm | 16 clients, one with 10,000 paths: no other waits longer than that one write and its own | `.links` rows in one transaction |
| all at once | random, with a seed, on a real file: writers, readers, shared questions, callers that leave, functions that raise, a second process with the lock. Every caller has an answer, the rows fit the answers, no slot is taken, `close` returns | each fault above, one at a time |

The last one runs a fixed number of seeds in the suite and more by hand. `test_coalesced_reads.py`, `test_db_write_lock.py` and
`test_db_write_hygiene.py` change, because they test the turn, the wait of an hour and the automatic checkpoint. So does the entry
"coalesced read" in the glossary. The 300 `.drv` files of the problem run before and after, on a quiet and on a busy machine.

## Findings

One review looked for faults (F), one for a simpler design (S), one read the page after both (R): 46 findings and some claims, each read in the
code or measured again. All of them are in
[a comment on the issue](https://github.com/nixidae/nixidae/issues/2364#issuecomment-8159582739). Below is the one that decided between the
ways, and those that were refused, in whole or in part, or accepted with a change:

| finding | answer | reason or change |
| --- | --- | --- |
| F1 `Task.cancel()` goes through the shield, and the files of a path go before its COMMIT lands | accepted | measured. It decides against B and E |
| F14 fair between writes, not between clients; 10,000 paths not measured | accepted in part | measured. Fairness between clients is nixidae/nixidae#2342 |
| S4 no writer connection by hand: the pool's thread, or a fresh connection in a thread | accepted in part | a thread as those of the pool have. The other one fails F1. Since then the writes have [a connection of their own](writer-cache.md), for its cache |
| S6 a leader for each batch | accepted, with a change | those who wait ask again when a leader is cancelled, and do not get an error |
| S9 no explicit shield, because `anyio.to_thread.run_sync` has one | refused | that shield does not stop `Task.cancel()` (F1) |
| S9 no error at run time for a wait inside a held slot | refused | with a queue of one, such a caller waits for itself until its patience is over. The check is one comparison |
| R13 "250 ms at most" is false when the lock comes after the caller left | accepted, the row is corrected | refused: a flag for the thread. It would see only `Task.cancel()`, and the write is right in both cases |

## Open

Nothing is left to decide. These delays remain for others, with their numbers:

- **5 minutes** for a write of Nix's own tables behind a foreign lock, where Nix waits for an hour. The longest foreign lock seen was about
  1.5 minutes. **30 s** for all other writes, and **120 s** for a read. Each error names the holder. (Accepted by the coordinator, 2026-12-28.)
- **Up to 4 s** when one client registers 10,000 derivations at once. Nix has the same transaction, and half a registration must not be
  seen, so it cannot be split. 1,000 paths take under 1 s. (Accepted.)
- **Without a limit: a frozen disk stops all writes** until a person ends it. The report names the write that waits. As today. (Accepted.)
- **Without a limit: a PostgreSQL server that stops answering stops the store**, as today. nixidae/nixidae#2400 comes before a store that others depend on
  moves to PostgreSQL. (Decided by the coordinator.)

Left out on purpose:

- Limits for PostgreSQL: nixidae/nixidae#2400. Until then an operator ends the stopped server process.
- The other writes stay statement by statement (part B). They are in the queue, and the lock is held for longer than needed.
- Synchronous reads on the event loop without a WAL: nixidae/nixidae#2397.
- A line to a client that waits for a long time. Until then the log says it.

Until this is built, an operator who sees `db_write_lock_timeout` finds the process in that line, and can end it.
