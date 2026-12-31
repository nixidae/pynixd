# A connection for the writes, with a cache of its own

nixidae/nixidae#2364. Status: design, reviewed once. Step 1 comes first, and decides whether step 2 is built.

pynixd writes to the store database through one connection at a time. That connection keeps almost nothing in memory, so
a write reads the same database pages from the disk again and again, while it holds the write lock. This page gives the
writes a connection of their own that keeps those pages.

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
| The pool, 8 connections, and its slots | `SqliteBackend.acquire_conn`, `slots` | stays; a write still takes a slot |
| Pragmas for each connection, once | `_apply_writer_pragmas` | takes the cache size for the writer |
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
| **B. The writer keeps its connection, with 64 MB** (chosen) | 2 to 4 times in the test | one more connection and thread, up to 64 MB |
| C. `mmap_size` | not measured | reads go through the kernel's cache, which is what the builds take away. An I/O error becomes a signal that ends the process |
| D. Read the pages before the lock, on a reading connection | not measured | each write is done twice, and the writer's own cache still starts empty |

**A second cause that no cache of SQLite changes.** COMMIT can read too. After a RESTART the WAL is written over from its start, and its
frames do not start at a page of the kernel. So the kernel first reads the old page, when it has dropped it. The review measured 16 KB
for each write and a COMMIT of 0.4 ms in place of 0.04 ms.

**Another way, with no code:** `MemoryLow` for the cgroup of pynixd's own process, whose builds are in a cgroup beside it. It could keep the
kernel's copy of the database, the WAL, and a cache of SQLite in memory. The cgroups above it need the value too. Not
measured. It is compared with B before B is built.

## Step 1: say what is read, and where

`db_crossings` counts the uses that read from the disk, and not how much. So a cache that saves nine of ten reads would hardly show. Each kind gets
`read_kib`: the sum of what its uses read before COMMIT, and in it. The second number is what this page does not change.

## Step 2: the writer's connection

`SqliteBackend` gets one field, `_write_conn`: the connection of the last write that ended well, or `None`.

1. **Take.** `acquire_conn` with a write's turn takes `_write_conn` and sets the field to `None`. When it is `None`, it opens a new
   connection. It never takes an idle one of the readers. A read never takes `_write_conn`.
2. **Set up.** A connection that is opened for a write gets `cache_size = -65536` (64 MiB). This does not go into `_writer_pragmas`: each
   connection of the pool gets those, and `sync_session(write=True)` too.
3. **Give back.** `_checkin` puts the connection into `_write_conn` when the whole write is over, no transaction is open, and the
   connection is still in `_all_conns`. `close` empties that list before its first `await`, so a connection that comes back later is
   closed. Whether the connection still answers is no test for that: in 28 of 60 runs of the review it did.
4. **A write that is over keeps its connection**, also when its caller was cancelled or the write's own rules refused it (`RegistrationError`): the
   thread has done COMMIT or ROLLBACK, and the state is known. Today both close it. In each other case it is closed, and the next write
   opens a new one.
5. **Close.** `_close_connections` ends every connection in `_all_conns`, and the writer's is one of them. It clears `_write_conn` too.

Nothing changes in who waits for whom. The writer still needs the turn and then a slot. So at most 8 connections are in use, and at
most 9 are open.

The size is a constant and no setting. SQLite takes the memory page by page, so a small database takes little.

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
- **Memory**: up to 64 MiB for each process and database, and an idle pynixd keeps it. During a hand-over two processes have it. The
  kernel can swap it out.

## Tests

- Two writes one after the other use the same connection, with reads between them and beside them.
- A read never gets the writer's connection, also when all others are in use.
- After a cancelled `run_write` whose COMMIT went through, and after a refused registration: the same connection serves the next write.
- After a failed COMMIT and after a write that left a transaction open: the connection is closed, and the next write works on a new one.
- A commit of another connection between two writes: the second write sees it.
- `close` during a write, and after one: no connection and no thread is left.
- The cache size is 64 MiB on the writer, and the default on a reader and in `sync_session(write=True)`.
- Planted faults: a reader takes `_write_conn`; the field keeps a closed connection; the pragma is missing.

## Between the steps

1. Step 1 runs for a day on dynhetz. When most of what is read comes in COMMIT, the WAL is the case to solve, and step 2 is not built.
2. The test under a memory limit runs again on a quiet machine, five rounds or more: 2 MB, 64 MB, and `MemoryLow`. Step 2 is built only when its
   mean and its 95th percentile are better too, and not the median alone.

## After step 2 runs

Compare a day with the day before, for `register_valid_paths` and `invalidate_path_checked`, in minutes with a like number of builds: the first number of
`read_kib` for each use, and `locked_ms` less `commit_ms`, median and 95th percentile. When the first does not fall to less than half, or the 95th percentile
grows, the change goes out again.
