# Slow operations: which wait made it slow

**Status:** built, 2026-12-29. One review is worked in. nixidae/nixidae#2405.

A slow operation can wait for a database connection, for SQLite's write lock or for a worker thread. The totals of each wait are
known, but not which of them made one operation slow. This design gives each operation, root goal and build phase the sum of its
own waits, and the longest of them as child spans.

[Database access](database-access.md) says who waits for whom in the database. [Waits](waits.md) says what ends each wait. This page
only makes waits visible. It changes none.

## What exists

| what | where | what it lacks |
| --- | --- | --- |
| the parts of each use of a connection | `crossings.py` `Crossings.add` | it knows no operation, and hears nothing of a use that failed |
| who waits for a connection or for the turn to write | `db_slots.py` `DatabaseSlots`, log `db_slots_waited_for`, metrics `pynixd_store_db_slot_*` | no operation |
| who has the write lock | `write_lock.py` `holding` | nobody asks it before a timeout |
| what the worker threads do | `worker_threads.py` `WorkerThreadUse` | a sample each 0.25 s, with no operation |
| spans of operations, slow root goals and build phases | `tracing.py`, `tracing_otel.py` | they show no wait |

## Options

| | gain | cost |
| --- | --- | --- |
| A. More fields in the log line `db_crossings` | the least work | a total again: it does not name the operation |
| B. A span for each use of the database | complete | 35 µs each, and thousands for one build of a large graph |
| **C. Each wait goes to the trace that is open in the caller's context; the trace adds up, and shows the longest** | an answer for each slow operation | about 5 µs for each use, and one context variable |

C is chosen.

## Design

A **part** is one wait or use that is over, well or not, with its name, its length and its seconds by kind:

| kind | is the time for |
| --- | --- |
| `write_queue` | the turn among the writers of this process |
| `connection` | one of the readers' connections, 8 unless [set](writer-cache.md). A write has its own |
| `write_lock` | SQLite's lock, which another process has. The pauses between two tries count |
| `sqlite` | SQLite itself, with the disk sync of a COMMIT and the waits for Python's interpreter lock |
| `loop` | the way to the connection's thread and back to the event loop |
| `caller` | the caller's own work while it had the connection |
| `shared_read` | a read that another caller does for this one, and the end of the read before it (`CoalescedReads`) |
| `worker_thread` | one of the 40 threads |
| `in_thread` | the work in that thread: files, hashes, locks of paths |
| `import_slot` | the turn to import a path from a cache |
| `shared_import` | an import that another caller started |
| `store_connection` | a connection to another store |
| `store_answer` | a builder's answer which paths it has. It can load them from its caches first |
| `cache_answer` | the answers of the caches about one path |
| `cache_download` | the bytes of a path from a cache, without the time to write them |

1. **Who tells.** These places call one function, `tell(part)` in `pynixd_store/parts.py`: `SqliteBackend` for each use of the database,
   also for one that never got its turn or its connection; `CoalescedReads.get`; `SubstitutionQueue.substitute`; the connection pool
   of a store; and `TimedLimiter`, which limits the imports. `ThreadLimiter` is one too. It replaces anyio's default pool when pynixd
   starts. anyio has no public way for that, so a test checks that the pool of a running loop is the timed one.
2. **Who hears.** `tell` gives the part to one observer of the process. The observer is in `pynixd/`, so the store package needs no
   tracer. It catches every error of the observer and logs the first: a write is committed by then, and an error would say
   that it failed.
3. **Where it goes.** A context variable holds the open `Parts`. `DaemonProxy.op_loop`, a root goal and `BuildTrace.phase` each open one. A task
   copies its caller's context, so the work of an operation finds it. `Parts` has a parent and passes each part on, so a root
   goal and its operation both count it. A `Parts` that has ended still passes parts on. When its parent has ended too, or it has none, it
   refuses, because a shared task can outlive its operation. The `Parts` of an operation or a phase has no parent.
4. **What a span shows.** Attributes with the sums: `pynixd.parts.<kind>_ms` and `pynixd.parts.db_uses`. Parts can overlap, so a sum can be longer
   than the span. Then the 20 longest parts of 25 ms or more, as child spans. A part of a write that waited names the write
   that had the turn when this one asked (`pynixd.parts.behind`), or the checkpoint that had it. It is the function that the holder ran at that moment. More can be in the queue
   between them. A root goal shows only the sums, because its operation has the
   children.
5. **A part that no open trace takes**, such as one of a background loop, is a trace of its own when it takes
   `tracing.slow_op_seconds` or longer. Work in a thread is not: a loop can sit in its thread for as long as pynixd runs.

Metrics count every use of the database, with or without tracing:

- `pynixd_db_use_seconds_total{db,use,kind}`: where the time went;
- `pynixd_db_uses_total{db,use,result}`: `result` is `ok`, `failed` or `cancelled`.

`db` is the file name of the database. They are counters and no histograms: about 100 functions use the database, and each bucket would be a series for each of them. The
spread is in `db_crossings`. That line gets the new part `queue`: for a write, `slot` had both the turn and the connection.

**No values.** A part has the name of a function and no text of a statement, so no path or name of a client gets in.

### What stays invisible

- A read on the event loop (`SyncReader`, 3 µs, up to 2,400 a second). A slow one stalls the loop, and
  `pynixd_event_loop_lag_*` shows that.
- What a shared wait was for. The parts of a goal, a build or an import that several callers share are in the trace of the first one. The
  others show `shared_read` or `shared_import`, or nothing for a shared goal.
- The database use of a store on PostgreSQL. All other kinds show for it.
- The work of a build between its phases, such as the record of its statistics.
- Locks inside pynixd: the walk over derivations (`drv_walk.py`), the build queue, and the limit of an HTTP cache.
- Work of the garbage collector, which has connections of its own.

## Harm to others

| who | what they lose |
| --- | --- |
| each use of the database | 4.5 µs of the event loop, beside 113 µs for the smallest read: 0.5 ms a second at 100 uses a second (measured) |
| each call to a worker thread | 2.4 µs, beside 47 µs for an empty one (measured) |
| a client with 10,000 small paths | each add has a span today. It gets children only for parts of 25 ms or more |
| the exporter | at most 20 more spans for each operation and each build phase, and one for each slow part of no trace. A full queue drops spans, as today |

## Seen from outside

| failure | what shows it |
| --- | --- |
| the observer raises | log `part_not_observed`, once, and the operation goes on |
| tracing is off | the metrics stay, no span is made |

## Tests

| for | test | the planted fault |
| --- | --- | --- |
| each kind | a use waits for exactly one thing: the sum of that kind has the time, the others do not | the turn counted as `connection` |
| nesting | a use in a root goal in an operation is in both | no parent |
| a task that outlives its operation | its part is a trace of its own, and the ended span stays as it was | no refusal |
| a failed use | BEGIN gives up; a caller leaves the queue, the wait for a connection, and a running statement: one part each, with the error and the right kind, and no slot is lost | parts only from a clean end; the pauses not counted; the cut statement not counted |
| an observer that raises | the write is committed, and the caller gets no error | no catch |
| the limiters | two calls on one thread: one wait, two works. A cancelled wait is told and keeps no place | a wait told for a free place; a pool that is not timed |
| no values | each name of a part in a run of the store is a name in the code | a statement in the part |

## Upgrade

No table and no setting changes. The way back is the older program.
