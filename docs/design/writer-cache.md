# Settings for the connections to SQLite, and a connection for the writes

nixidae/nixidae#2364. Status: both steps are built. No larger value is in use yet: see [below](#between-the-steps).

pynixd writes to the store database through one connection at a time. That connection keeps almost nothing in memory, so
a write reads the same database pages from the disk again and again, while it holds the write lock. This page gives the
writes a connection of their own, and three settings: how many connections read, and how much a reader and the writer keep in
memory. The defaults keep today's sizes. The settings are the maintainer's decision (2026-12-31).

## The problem

On dynhetz, the registration of new paths holds the write lock for 58 % of all time that anybody holds it
(2026-12-31, 9 hours, 12,703 builds). It takes 1.2 ms at the median in a quiet minute and 44 ms in the worst ones. 60 to 85 % of the
registrations read from the disk with the lock in hand. In the slow minutes the processor work is about 9 % of the time, in the
quiet ones 64 %. The lock is held 3.4 % of the day. So this is about the slow minutes, not about more writes for each second.

Two facts together cause the reads:

1. **The cache is small.** pynixd sets no `cache_size`, so each connection keeps 2 MB, SQLite's default. The database has 2.7 GB. The
   kernel keeps more, but it gives that memory to the builds when they need it.
2. **The cache does not last.** A write takes the connection that came back to the pool last. SQLite empties a connection's cache when
   another connection has committed. So the next writer often starts with nothing, whatever the size.

Measured on a copy of the live database: registrations of one path with 12 references, 2,000 in each run, the second half counted. The kernel's
copy of the file was dropped every 200 registrations, as memory pressure does.

| cache | writing connections | mean | read from the disk for each |
| --- | --- | --- | --- |
| 2 MB | 1 | 1.6 ms | 43 KB |
| 2 MB | 2, in turn at random | 1.5 ms | 44 KB |
| 64 MB | 1, two runs | 0.8 and 0.4 ms | 3 to 4 KB |
| 64 MB | 2, two runs | 4.5 and 1.5 ms | 43 to 159 KB |

The process grew by about 33 MiB with 64 MB, so the limit was never reached. The references came from the newest 60,000 paths.

**These numbers show fewer reads, and not yet a gain on a loaded machine.** Equal runs differ by 2 to 3 times. A second test ran a mix of 60 %
registrations and 40 % deletes beside a program that needs memory, in one cgroup with a limit of 320 MiB and with swap. Each round ran both
sizes at the same time:

| round | 2 MB: median, mean, p95 | 64 MB: median, mean, p95 | read before COMMIT, 2 MB and 64 MB |
| --- | --- | --- | --- |
| 1 | 6.5, 11.4, 35 ms | 1.1, 2.5, 6 ms | 92 and 8 KB |
| 2 | 13.3, 17.2, 40 ms | 2.3, 4.1, 11 ms | 221 and 22 KB |
| 3, disturbed | 10.5, 13.7, 35 ms | 4.1, **26.9, 97** ms | 104 and 7 KB |
| 4, disturbed | no result | 9.6, **91.9, 683** ms | 29 KB for 64 MB |

Another test suite loaded the machine in rounds 3 and 4. The median was better in each round, but the slow writes were slower there. The
cause is not known. One possible cause: the kernel can swap the cache out, and then a write waits for the swap with the lock in hand.

## What exists

| What | Where | Used here |
| --- | --- | --- |
| The queue of writers: one at a time in this process | `SqliteBackend.writers` | stays; it makes one connection enough |
| The pool, 8 connections, and its slots | `SqliteBackend.acquire_conn`, `slots`, `max_conns` | stays, for the readers alone. `max_conns` gets its value from a setting |
| Settings of PostgreSQL | `postgres.max_conns` | stay as they are |
| How many prices are read at once: 6, chosen for 8 connections | `_READS_AT_ONCE` in `placement.py` | follows the number of readers |
| Pragmas for each connection, once | `_apply_writer_pragmas` | stays. The cache size is set where the file is opened |
| A connection that failed is closed and never used again | `_checkin` | stays, for the writer too |
| Writes of worker threads, on fresh connections | `sync_session(write=True)` | stay |

Searched for: cache_size, mmap_size, page cache, writer connection; in the code, the design pages and the issues. No
use of the first three. [Database access](database-access.md) looked at writer connections: options B and E there put a write
in a thread of `anyio`, and were refused because a cancelled caller could go on while its write still ran. This page keeps the pool's
thread, so that reason does not apply.

## Options

| Option | Gain | Cost |
| --- | --- | --- |
| A. Only a larger `cache_size` for each connection | none measured | up to 8 times the memory |
| **B. The writer keeps its connection, and the sizes are settings** (chosen) | with 64 MB: 2 to 4 times in the test, on a machine with enough memory | one more connection and thread, and the memory that is set |
| C. `mmap_size` | not measured | reads go through the kernel's cache, which is what the builds take away. An I/O error becomes a signal that ends the process |
| D. Read the pages before the lock, on a reading connection | not measured | each write is done twice, and the writer's own cache still starts empty |

**A second cause that no cache of SQLite changes.** COMMIT can read too. After a RESTART the WAL is written over from its start, and its
frames do not start at a page of the kernel. So the kernel first reads the old page, when it has dropped it. The review measured 16 KB
for each write and a COMMIT of 0.4 ms in place of 0.04 ms.

**Another way, with no code:** `MemoryLow` for the cgroup of pynixd's own process, whose builds are in a cgroup beside it. It could keep the
kernel's copy of the database, the WAL, and a cache of SQLite in memory. The cgroups above it need the value too. Not
measured. It is compared with B before a machine gets a larger cache.

## Step 1: say what is read, and where

`db_crossings` counts the uses that read from the disk, and not how much. So a cache that saves nine of ten reads would hardly show. Each kind gets
`read_kib`: the sum of what its uses read before COMMIT, and in it. The second number is what this page does not change.

## Step 2: the settings, and the writer's connection

```json
{"stores": {"local": {"sqlite": {"readers": 8, "reader_cache_mib": 2, "writer_cache_mib": 2}}}}
```

| Setting | Meaning | Default | Limits |
| --- | --- | --- | --- |
| `readers` | connections that read, opened when needed | 8 | 1 to 64: each one is a thread |
| `reader_cache_mib` | the cache of **each** reader | none set: SQLite's 2,000 KiB | 1 to 4,096 |
| `writer_cache_mib` | the cache of the one connection that writes | the same | the same |

- **They are for SQLite alone.** PostgreSQL has many readers and many writers at once, and its server has the cache. Nothing changes for
  it. A store with `sqlite` and `postgres` does not start, and the message says why.
- **There is no number of writers.** SQLite admits one.
- **Each commit empties a reader's cache**, and dynhetz makes about 270 a minute. So `reader_cache_mib` can help inside one long read, such as a
  closure, and hardly between two reads. Not measured. With `readers = 1`, one long read stops all others.
- **The start takes the values once.** They are no reason for a restart in `handover.py`: the next process has them.

**Which databases get them**

| Who opens | Gets the block |
| --- | --- |
| a managed store, relocated or of a bucket (`EngineStore`) | yes |
| the same, `read_only` or `immutable` | yes; `writer_cache_mib` has no effect |
| a relay | no. The block is refused, as each setting that a relay cannot serve (`_check_the_cell`), and its own small database keeps the defaults |
| the lower store of an overlay, a substituter that is a local store | no, defaults |
| migrations, the move to PostgreSQL, the checkpointer, `checkpoint_wal`, snapshots, worker threads (`sync_session`) | no, defaults: few or short |
| the reader of each client session (`SyncReader`) | no: the memory would grow with the clients |

**How many prices are read at once.** `placement.py` reads 6, whatever the database is. On SQLite it becomes `readers - 2`, at least 1 and at most 6. On PostgreSQL it
stays 6. The number comes from the records database (`RecordsDB.reads_at_once`).

**The connection of the writer**

`SqliteBackend` gets the field `_write_conn`: the connection of the last write that is over, or `None`.

1. **Take.** A write has its turn (`writers`) and takes `_write_conn`, or opens a new connection. It takes no slot of the pool, and never a
   reader's connection. A read never takes `_write_conn`. Else a write does what `acquire_conn` does today:
   - it asks `writers.refuse_when_closed()` before it opens a connection and after it. Without the second one, a connection that opens during
     `close` keeps its thread for ever;
   - it sets the clocks back (`begin`), and reports the use to `db_crossings`, an error too;
   - it applies the writer's pragmas each time: the limit of the checkpoint moves, and `synchronous` arrives after the first use.
2. **Set the cache size** in the function that opens the file, in the same call of the thread. A second call could be cancelled, and nobody would know the
   connection.
3. **Say that a write is over.** The write marks its connection, because `_checkin` sees only "ended well" or "did not":

   | End | Mark |
   | --- | --- |
   | `run_write`: COMMIT answered, also when the caller was cancelled | over |
   | `run_write`: refused by its own rules, and ROLLBACK went well | over |
   | `run_write`: an error of the database, or ROLLBACK failed | none |
   | `transaction`: COMMIT answered | over |
   | `transaction`: any other end | none: a cancelled BEGIN can still get the lock, and a cancelled ROLLBACK can still run |

4. **Give back.** With the mark, no open transaction, and `writers` not closed, the connection goes into `_write_conn`. In each other case it is
   closed, as today, and the next write opens a new one. `in_transaction` is read only with the mark: after a cut call it would stop
   the event loop until the statement ends (measured: 2.8 s).
5. **Close.** `_close_connections` ends every connection in `_all_conns`, the writer's too, and clears `_write_conn`.

**What changes in who waits for whom:** a write no longer waits for a reader that is slow to give its connection back, and a write
takes no place of a reader. At most `readers + 1` connections are open for each database.

A task that has a reader's connection and begins a write is refused, as today. It would keep the place of a reader for as long as it waits
for its turn, up to 5 minutes, and a few of these stop all reads. The message says that.

**Without a WAL** a reader and a writer keep each other out, as today, and SQLite's lock keeps them from a deadlock. The size counts there in one more way: a write
that outgrows its cache keeps the readers out before its COMMIT. With 64 MiB that begins later.

SQLite takes the memory of a cache page by page, so a small database takes little.

## What still empties the cache

| Who commits | How often | Effect |
| --- | --- | --- |
| another program: Nix, or the old pynixd in a hand-over | seldom where pynixd is the daemon. Each new process starts with nothing | the next write starts with an empty cache, as today |
| pynixd's worker threads: `refresh_roots`, `LinkTables.record_all` | when a root changed, and after a listing of `.links` that found missing rows | the same |
| `checkpoint_wal`: TRUNCATE on a connection of its own | after each collection, 72 times in 9 hours | the same |

The review measured what does not: the own COMMIT and ROLLBACK, another connection that reads or rolls back, and each checkpoint of
another connection but TRUNCATE, RESTART too. dynhetz makes about 270 writes a minute, so these cases cost little.

## Failures

- **A write that fails for a full disk or a lock**: its connection is closed, and the next write starts cold.
- **`close` while a write runs**: see 3.
- **A wrong page in the cache**: SQLite checks before each transaction whether another connection committed. pynixd adds no rule
  of its own.
- **Memory**: up to `readers * reader_cache_mib + writer_cache_mib` for each process, and an idle pynixd keeps it. During a hand-over two
  processes have it. The kernel can swap it out. The guide says so beside the settings.
- **A read inside another read** in one task would wait for itself with `readers = 1`. The review found none.
- **The way back**: a pynixd that does not know `sqlite` refuses to start with it. Take the block away first (`upgrades.md`).

## Tests

- Two writes one after the other use the same connection, with reads between them and beside them.
- A read never gets the writer's connection, also when all others are in use.
- After a cancelled `run_write` whose COMMIT went through, and after a refused registration: the same connection serves the next write.
- After a failed COMMIT and after a write that left a transaction open: the connection is closed, and the next write works on a new one.
- A commit of another connection between two writes: the second write sees it.
- `close` during a write, after one, and while the writer's connection opens: no connection and no thread is left.
- A `transaction` cancelled in BEGIN, and cancelled twice in ROLLBACK: its connection is closed. The event loop does not stop when a write is
  cut in a long statement.
- A kept connection gets a changed checkpoint limit and a changed `synchronous`.
- Without a WAL: a write beside readers that are all in use.
- One run of the unit suite with `readers = 1`.
- Each setting reaches its own kind of connection and no other: writer, reader, `SyncReader`, `sync_session`.
- `readers` reads run at once and one more waits. A write goes on while all readers are in use, and a read while a write runs.
- `sqlite` beside `postgres`, and on a relay, is refused. An unknown name and a value outside the limits too. Without `sqlite`, no pragma is set.
- The prices read at once: 1, 1, 6 and 6 for 1, 3, 8 and 64 readers, and 6 on PostgreSQL.
- Tests that change: `test_writer_queue.py` (four count the writer among the slots, two of them would then never end), and `test_local_build_parity.py`,
  which must read `synchronous` from the writer's connection.
- Planted faults: a reader takes `_write_conn`; the field keeps a closed connection; the pragma is missing.

## Pages that change with the code

`database-access.md` (the order of locks, the owners, wait row 2, finding S4), `slow-operations.md`, the glossary's "Database Slot", `monitoring.md` ("eight
connections"; `pool` has no writes any more), `upgrades.md`, and a guide that says what the memory adds up to.

## Between the steps

Step 2 landed before the numbers were there, because its defaults change no size. A larger value on dynhetz waits for both:

1. Step 1 runs for a day there. When most of what is read comes in COMMIT, the WAL is the case to solve, and a larger cache is not tried.
2. The test under a memory limit runs again on a quiet machine, five rounds or more: 2 MB, 64 MB, and `MemoryLow`. The mean and the 95th percentile
   must be better too, and not the median alone.

## After a larger value runs

Compare a day with the day before, for `register_valid_paths` and `invalidate_path_checked`, in minutes with a like number of builds: the first number of
`read_kib` for each use, and `locked_ms` less `commit_ms`, median and 95th percentile. When the first does not fall to less than half, or the 95th percentile
grows, the value goes back.
