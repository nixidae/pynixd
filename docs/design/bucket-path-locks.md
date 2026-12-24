# Bucket path locks across processes (design, nixidae/nixidae#2154)

## Problem

During a hand-over on a bucket store, two pynixd processes write one bucket and one database. `PathLocks`
(`pynixd_store/path_locks.py`) serializes work on a path or an object only inside one process:

- `BucketContent.put` takes an unfinished row of the same path for an add that stopped, and removes it. The row
  can be the other process's upload, still running.
- `remove_locked` and the end of a repairing `put` count the object's sharers, then delete the object. The other
  process can add a sharing row between the count and the delete.

The result can be a valid path whose object is gone. A store with a lease refuses the hand-over (it restarts), so
only a bucket store without a lease, on SQLite or on PostgreSQL, has two writers.

## Decided

The maintainer chose a lock that both processes see, over a refused hand-over (2026-12-24).

## Design

`BucketContent.locks` gets a second implementation of the same interface: `SharedPathLocks`.

- `hold(key)` takes the process-local lock first (the queue inside one process stays as it is), then the shared
  lock. Release is in the reverse order.
- `key in locks` stays process-local. `retry_unfinished` only marks paths for `LostNars`; the delete then runs
  through `finish`, which takes the shared lock and checks under it that the path is still not valid. That check
  exists already (`finish`, "the collector may name the row of an add that held the lock").
- Keys are what they are now: a store path, or an object URL. The lock order stays: a path before its object.
- Scope: an add holds the path from before the row is written until the path is registered, the upload included
  (`engine.add_to_store` holds it around `_put_held`, registration and all). Between `stored` and the registration
  the path is not valid yet, so a hold that ended at `stored` would let another process's `finish` delete the row
  and the object. A delete holds the path for the narinfo, the row and the object. So add and delete exclude each
  other across the row and the object, as one process does today.
- A successor never cleans up its predecessor's running uploads at start: `check_after_unclean_stop` stays skipped
  when `predecessor_runs`.

One mechanism per database engine, because the database is the one thing both processes share:

| Engine | Lock | Crash | Wait |
| --- | --- | --- | --- |
| PostgreSQL | session advisory lock on one dedicated connection per process, key `hashtextextended(key, 0)` | the server ends the session, which frees its locks | `LISTEN pynixd_path_locks` first, then `pg_try_advisory_lock`, then wait for a `NOTIFY` (each release sends one) or a slow retry, as a dead session sends none |
| SQLite | an OFD byte-range lock (`F_OFD_SETLK`) on `<state>/db/bucket.locks`, one byte at offset hash(key) mod 2^31 | the kernel frees an OFD lock when its file closes | `F_OFD_SETLK` again every 50 ms under `fail_after`: `fcntl` has no wait that a task can cancel |

- A hash collision makes two keys share one lock, and that only serializes work if the process counts. An OFD lock
  belongs to the open file, so a second key on the same byte in the same process gets it at once, and the release
  of the first key frees the byte for the other process while the second key still holds it (measured by the
  reviewer, 2026-12-24). So the SQLite lock counts the holders of each byte in the process and unlocks at zero; a
  unit test forces two keys onto one byte. PostgreSQL counts session advisory locks itself.
- LISTEN comes before the try: with try first, a release between the try and the LISTEN is missed, and the waiter
  hangs until the slow retry.
- The lock connection is outside the pool, as the lease's is. On PostgreSQL with a lease (no hand-over) the shared
  lock still runs: one round trip per add and delete, beside a NAR upload. A setting could turn it off there; not
  proposed until a measurement says it costs.
- A lost lock connection (PostgreSQL restarts) cancels every body that holds a shared lock, and the connection
  opens again. The adds fail, as they do anyway while the database is gone, and the GC loops live through it
  (bf2f3589). With a lease the process ends anyway, as the lease is lost too.

## Open: the first hand-over from a release without shared locks

The old binary holds in-process locks only, so the first hand-over to a binary with shared locks has the race of
nixidae/nixidae#2154 once more. The old binary cannot learn to refuse. Two ways:

- `pynixd handover` of the new binary refuses when the old process's answer does not say it takes shared locks (a
  new field in the offer answer), and the unit restarts once. Every later hand-over overlaps.
- Accept the race for that one upgrade, and say so in the release note.

## Tests

- Unit, both engines: two `SharedPathLocks` on one database exclude each other; a cancelled wait takes nothing; a
  closed holder (connection or file) frees the lock; two keys on one SQLite byte stay exclusive across processes;
  a release between LISTEN and the try wakes the waiter.
- Unit: the race itself. Process A starts an add (row `intended`, upload held on an event); process B's `put` of
  the same path waits instead of removing A's row. Control: in-process `PathLocks` removes it.
- Guest: `tests.upgrade` gets a bucket cell (SQLite and PostgreSQL, no lease): a hand-over during a collection and
  an add of one path; every valid path keeps its object. Control: in-process locks, where the check fails or the
  run says why it cannot catch the race.

## Not in scope

- nixidae/nixidae#2155 (`local_store_key` dumps the whole bucket spec): a separate fix, as the hand-over of a
  bucket store stays allowed.
- `EngineStore._leftovers` on a disk store's hand-over: the collector's owner leaves it as it is.
- `BuildLogSweep` (`bucket_logs.py`) deletes `log/<drv>` objects with no lock. A rebuild in the other process can
  write a new log between the sweep's last database read and its delete, and the sweep deletes it. That costs one
  build log and no path, so the lock does not cover logs.
