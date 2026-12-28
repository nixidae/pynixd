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

`PathLocks` takes a second lock after its own, `PathLocks.shared`: a `SharedLocks` (`shared_locks.py`) that the
store database's backend makes (`Backend.shared_locks`), and `EngineStore` sets on a bucket store as it starts.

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
  while the predecessor holds its `unclean.RunLock`.

One mechanism per database engine, because the database is the one thing both processes share:

| Engine | Lock | Crash | Wait |
| --- | --- | --- | --- |
| PostgreSQL | session advisory lock on one dedicated connection per process, key `hashtextextended(key, 0)` | the server ends the session, which frees its locks | a second connection `LISTEN`s on `pynixd_path_locks` from the start; a waiter takes the wake event, then tries `pg_try_advisory_lock`, then waits for the event (each release sends a `NOTIFY`) or 5 s, as a dead session sends none |
| SQLite | an OFD byte-range lock (`F_OFD_SETLK`) on `<state>/db/bucket.locks`, one byte at offset hash(key) mod 2^31 | the kernel frees an OFD lock when its file closes | `F_OFD_SETLK` again every 50 ms until the lock is free or the task is cancelled: `fcntl` has no wait that a task can cancel |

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
- A lost lock connection (PostgreSQL restarts) cancels every body that holds a shared lock, which raises
  `SharedLockLost`, and the next lock opens the connection again. A loop of its own asks each connection that holds
  a lock every 5 s, so a lost connection is seen within about 5 s plus a 10 s answer timeout. The adds fail, as they do anyway while the database is gone, and the GC loops live through it
  (bf2f3589). With a lease the process ends anyway, as the lease is lost too.

## A lost lock

The server frees a dead session's locks at once, and the process learns of it at its next ping. Between the two,
a body went on without its lock (found by review, 2026-12-24): a delete removed the object and the row of the
other process's add, and a cancelled add's cleanup removed the other process's row. So:

- `BucketContent` asks `holds` of each lock just before a narinfo delete, an object delete, a row removal and an
  add's registration, on the lock connection, and raises `SharedLockLost` when the lock is gone. The sweep finishes
  the work later. That is one more round trip per add and per delete step.
- A cancelled add removes its row only while it still holds the path's and the object's locks.
- A repair that lost the lock after its registration keeps the old object as a stray, and the add stands.
- A request already sent when the lock goes is not covered: one bucket request, one row removal, or the
  registration after its check. An epoch in
  the key closes that gap for a store with a lease; a store without one accepts it.
- The lock connection's statements run shielded, read to their answer: a cancelled try left the connection busy,
  so the next statement lost every holder of the process, and a try the server had granted kept its lock.
- The ping runs in a loop of its own, and both connections connect with a 10 s limit.

## The first hand-over from a release without shared locks

The old binary holds in-process locks only, so the first hand-over to a binary with shared locks would have the race
of nixidae/nixidae#2154 once more. The old binary cannot learn to refuse, so the new one does (maintainer,
2026-12-24): `Answer.shared_locks` says that the old main's bucket store shares its locks, and `pynixd handover` of
a bucket store restarts the unit when the answer lacks it. That is one restart, at the first upgrade; every later
hand-over overlaps. A store whose backend gives no shared lock (a platform without OFD locks) answers ``false`` too.

## Tests

- Unit, both engines: two `SharedLocks` on one database exclude each other; a cancelled wait takes nothing; a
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
