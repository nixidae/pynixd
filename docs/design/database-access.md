# Database access: one writer at a time, a whole write in one call

**Status: accepted on 2026-12-28. Steps 1, 2 and 3 are built. 4 is not.** nixidae/nixidae#2364, part A. Three reviews are worked in, see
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
- `flush_references` and `prune_path_access` hold a connection when they begin a transaction. They give it back first. A task that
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

One add makes two write transactions: its `.links` rows, then its registration. They become one. It is a step of its own because it was not
built yet, and because an error in the `.links` rows is only logged today and would then end the add.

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
| 13. the last flush at a stop | its write | as 1 | logged; the times of last use of some seconds are lost | 30 s in all, but a COMMIT that runs, and a flush that the stop finds at work, end as 4 | shielded |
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
