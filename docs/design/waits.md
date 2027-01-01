# Waits: nobody can stop the others

**Status:** proposed, 2026-12-28, version 4. Change 1 is built for builds, the metric of change 2, of change 3 the threads that read a peer's
bytes, and change 6; nothing else is. The issues are named with each
change. Those in nixidae/security are private until their fix is live, and this page then gets their measurements.

One pynixd process serves every client of a machine. On 2026-12-28 two waits with no end stopped a whole machine. The way chosen
is one rule for every wait on somebody else, a number for each kind of wait, and seven local changes with what the code
already has. The points under [Open](#open) have a recommendation each.

Other pages own a part: a builder that says nothing is in [](liveness.md), the database is in nixidae/nixidae#2364, the start of the
stores in nixidae/nixidae#2377. This page gives them the rule and one number to compare with.

## Problem

| 2026-12-28, one machine | What stopped | Cause |
| --- | --- | --- |
| 16:09, 39 minutes | every question about a cache | all of them waited for the start of every store. One builder accepted the login and then said nothing (nixidae/nixidae#2377) |
| 17:34, 7 minutes, and 17:59 | every add and query | a shared read gave its turn to a caller that had left (fixed in a2f5c473) |
| the same day | 25 CI jobs on other machines | their builds were on that machine, and nothing gave up on it (nixidae/nixidae#1901) |

They are three of many. All of pynixd was read for this page: 1,765 lines that can wait, which gave 352 waits on somebody else.
187 of them have no answer, or an unsettled one, to this question: what ends the wait when the other side is cancelled, raises, dies or
stays silent. This count is from reading, and a wait can be in it twice. Most of them stop one request, one path or one store.
Some stop everybody, and most of those were reproduced on a private server. The steps are in the issues.

**Threads.** 285 calls go to a worker thread, and all share anyio's one pool of 40. On a workstation with a processor of 16 threads,
40 of them existed at once on three days of the week to 28 December, and 41 on the last day. The fullest stack dump has 30 busy, 21 of them
in `_optimise` at the end of builds, so clients waited for those. Transfers held at most 11. Dumps are written only when the event loop
stalls, so all of these are lower bounds. No metric shows the pool, so whether a client waited for a thread is not known. Change 2
adds that metric.

## What exists

- `anyio.to_thread.run_sync(limiter=...)` takes a limiter for each use. `own_thread()` (`pynixd_store/threads.py`) makes one for one call.
- `shared_locks.py` asks for a file lock with `LOCK_NB`, and asks again after 50 ms. No thread waits.
- `Answer`, `Goal`, `Memo` and the import of `SubstitutionQueue` give one result to many. They are right today.
- `_Sender` (`build_queue.py`) writes a build's log to one client, at that client's speed.
- `_until_silent` (`store/daemon.py`) and `_while_the_builder_answers` (`builders.py`) limit the silence of a peer.
- anyio knows who holds a lock or a place: `Lock.statistics().owner`, `CapacityLimiter.statistics().borrowers`.
- `_await_chain` (`health.py`) lists the functions that a task waits in. `WorkerThreadMonitor` fails `/healthz` when no
  thread was free for 30 s.
- `tests/client` has random operations with a client that leaves, and `fault_proxy.py` has a peer that goes silent.

## Options

| | Gain | Cost |
| --- | --- | --- |
| A. Repair each reproduced fault alone | least work | the next one is written next week. The fault of 17:34 was in code one day old, with four tests for cancelled callers |
| B. General building blocks: a wrapper for threads, one class for shared answers, one for places, a queue for each client, a lint rule | one place to get right | five new parts below code that works. Version 1 proposed this. Two reviews found that three of the five fit their users badly |
| **C. One rule, one number for each kind of wait, seven local changes, and tests that look for any wait with no end** | each change is small and lands alone | the rule is kept by review and tests, not by a type |

C is chosen. The simplest change that makes the outages of 2026-12-28 impossible is A, and it is done or under way.

## Design

### The rule

> **Hold nothing that others need while you wait for somebody who can stay silent.**

Clients, builders, stores, caches, hooks, other processes and the network can stay silent for ever. The disk counts as ours: a disk
that hangs stops pynixd, and this page does not change that. A reviewer checks:

1. **No thread of a shared pool waits for a peer or a file lock.** A thread that does has a limiter of its own.
2. **Work that others wait for never waits for a client.**
3. **A place or a lock that others need is held for a silent peer only with a limit**, counted while somebody waits for it.
4. **A client that leaves never stops shared work for the others.** Its end always sets the answer: a value, an error, or "cancelled".
   The server runs the work, or a client's task leads it. It may lead when the others go on without it, and each of them has a limit of its
   own. The shared read of the database works this way (nixidae/nixidae#2364).
5. **A release never waits for a peer, and an error in one step does not skip the next.**
6. **An answer never says "nobody has it" while a store that could change it still starts.** One exception, by name: the start of
   the stores ([](store-architecture.md)). Nix's protocol has no "not known yet", so after 30 s a question about a cache is answered without
   the stores that still start. No cache keeps that answer, pynixd's or a client's.

**Order of taking**, for work that needs several: temporary root, path lock, writer slot, slot of the pool, SQLite's write lock.

### The numbers

Each of the 187 waits is of one of these kinds. The list with the kind of each one is in nixidae/security#109. **Silence** is the time
since the last byte, so work that goes on is never cut. A wait with no number here is one that a person can end, or that holds
nothing of others; the reason says which.

| The wait | Waits | Limit | Reason for the number, and whom it can hurt |
| --- | --- | --- | --- |
| a new connection to a store or builder, from the dial to the end of Nix's handshake | 29 | 60 s; the start of a store 120 s, and questions wait 30 s for it | `HANDSHAKE_TIMEOUT` exists. The others are in nixidae/nixidae#2377. Hurts a builder that boots for longer than a minute: it is tried again |
| a probe build | 2 | 120 s | `STORE_START_LIMIT` in the same fix. A probe is a small build on a machine that may be busy |
| an answer to a read of a remote store that takes no lock, the wait for its connection included | 10 | 300 s | `read_timeout` exists. Nobody known |
| an answer of a remote store that may wait for a lock: a write, a new root, a collection | 2 | none of its own; a store that is silent is asked for a new session after 300 s, and again after each 300 s more. It has 60 s for the login and 60 s for the handshake | the store may wait for a build or a collection there, and that is right. An upload is of this kind too: the store takes the path's lock before the first byte. [](liveness.md), part K. Hurts a store too busy for a handshake in 60 s: its upload starts again |
| a builder that is asked to keep a build's outputs | 1 | 300 s in all: their closure, its turn, a new connection and the roots (`HOLD_LIMIT`) | the row above does not apply: a build that cannot leave its outputs there pulls them. Hurts a build that ends during a long collection of its builder: it copies outputs that nobody needs here, and keeps its place on the builder for that time |
| the next bytes of a transfer from a store | 15 | 300 s without a byte | the same number as Nix's `stalled-download-timeout`. HTTP downloads keep their 60 s. Nobody known |
| a place in a pool, or a turn | 8 | none of its own | it ends because each holder has one of the limits here. Two have none: a write on a store that hangs and still answers new sessions ([](liveness.md), part K), and a client that stops reading a download, until change 7 |
| a client that is silent in the middle of a transfer, while somebody waits for the lock or place that it holds | 7 | 300 s of both: silent, and waited for | without a waiter there is no limit, so a copy that stalls hurts nobody and is not cut. Hurts a person who stops a copy that another one needs: it must be started again |
| a client that holds nothing of others | 5 | none | a stopped `nix build` may stay for a week. The end of its connection ends it |
| a file lock of another process | 9 | none, named after 60 s | the other process can be a build of hours. Nix waits too. To give up would fail work that is right |
| the collector of another process | 2 | a question 1 s, an add none | see change 4 |
| a worker thread | 9 | none | no thread waits for a peer after change 3, so each one ends by its own work |
| who a user is, which may ask the network | 2 | 10 s, then the client is refused, or the build fails, with a log line | a local file takes microseconds. Hurts a machine whose directory service is slower than that |
| the disk | 9 | none | nothing can be done without it |
| a small program that only tells something: `nix config show`, a credential helper | 5 | 60 s | `nix config show` took 0.02 s. A credential helper may ask a server. Hurts one that waits for a person |
| a hook of the user | 4 | none, named after 60 s | an upload of a large output can take hours, and Nix sets no limit. See Open 3 |
| the state of a plugin, in a collection | 1 | 600 s | a cache with many files takes minutes to delete. Then the pass goes on without it |
| the end of a program that pynixd stops | 9 | 5 s, then `SIGKILL`, then 30 s | 5 s is `STOP_GRACE`. A killed process that is not gone after 30 s hangs in the kernel. The build fails, and a log line names what stayed |
| a virtual machine of a build | 3 | 60 s to start, 30 s to stop | `READY_SECONDS` of the other kind is 60. Hurts a very busy host |
| a build itself | 3 | none; a builder that runs pynixd beats each minute, and after 180 s of silence it is asked for the outputs | `max-silent-time` and `timeout` are the user's limits. The beat is in [](liveness.md), part A |
| the database | 9 | SQLite 3600 s, PostgreSQL 60 s | the first exists. The second is for a server that is gone and not for a slow query: `tcp_user_timeout`. Owner: nixidae/nixidae#2364 |
| the stop of the server | 15 | 60 s for all steps together | systemd kills the service after 90 s by default. Clients get their error at the same time, not in turn |
| the start of the local store | 5 | none, named after 10 s | nothing can be served without it. The service manager's limit ends it |
| a message in a hand-over | 5 | 30 s | `ADOPT_TIMEOUT` exists. Both sides are on one machine |
| a call to a cloud or a cluster | 2 | 60 s | exists. One slow pool no longer holds back the other pools |
| two that wait for each other | 6 | none: a check | a number would only fail them later. Each needs a check for the circle, or one order of taking |

The other 11: six waits go away (changes 1 and 5), two are about the order of builds, and three are faults in the list that are no waits.

### The changes

Each is safe alone. **1 and the page about builders are enough when it is urgent**: they cover what stopped the machine, or can stop it in normal work.

| | Change | Where | Issue, owner |
| --- | --- | --- | --- |
| 1 | no write to a client before the others get their answer, or under a lock that others need | `build_queue.py` (written); `collector.py`, `collect.py`, `engine.py` | nixidae/security#108, #111 |
| 2 | what waits is visible: a metric of the pools, then `wait_stuck` | `health.py` | this page |
| 3 | no shared thread waits for a peer or a file lock, and a release cannot be lost | `pynixd_store/add.py`, `store/binary_cache.py`, the places under Threads | nixidae/security#107 |
| 4 | a root during a collection: no shared thread waits for the collector, and pynixd's own collector is asked directly | `temp_roots.py`, `asked.py`, `collect.py` | nixidae/security#110 |
| 5 | each step of an end runs, whatever the step before did | `impure_cache.py`, `containerfile.py`, `builder/local.py`, `deferred_optimise.py` | this page |
| 6 | the start of a substituter or a builder that a client names holds up only those who name it | `store_start.py`, `substituters.py`, `session_builders.py` | nixidae/nixidae#2386 |
| 7 | a silent client loses a lock or place that somebody waits for | `engine.py`, `nar_from_path.py`, `http_server.py` | this page |
| - | the limits for remote stores, a probe that always sets its answer, and a lock for each store when a connection closes | `store/`, `instance.py`, `output_holds.py` | nixidae/nixidae#2377, #2379, #2388, by their owner |

**A collection's report (1).** Its lines go through a sender for that client, as a build's log does. The collector writes to nobody.
It answers a session that asks to keep a path first, and reports after that. The lines wait in a `LiveLog`, which goes to a file when
it is large: at a high verbosity a million links are 110 MB. A client that is slow holds up only its own report. **A client that leaves
still ends its collection**, as today and as in Nix. A collection is that client's work, and not shared. Warnings about a path that is
added go out after the path's lock is free, too.

**Metric (2).** `pynixd_worker_threads{limiter,use}` and `pynixd_worker_thread_waiters` say what is so now. Two counters have the seconds that
threads were used, by `use`, and the seconds that calls waited. `use` is one of a small fixed set, such as `optimise`, `nar`, `lock`. The counters matter more
than the gauges: a full pool of two seconds is lost between two scrapes. A task samples anyio's limiter four times a second, so none of
the 286 calls changes. The log line `worker_threads_full` comes when calls have waited for 1 s.

**Threads (3).** A thread that waits for the bytes of a peer gets `CapacityLimiter(1)` of its own, `own_thread()`: in
`stage_into_place` and `add_dump` (`add.py`), and in `pull` (`binary_cache.py`). Built on 2026-12-31, because two such threads also waited for
each other: with 40 substitutions at once, 40 unpacks held every place, and each waited for a decompression that needed one
(nixidae/nixidae#2479). Such a thread costs about 100 KiB (measured). Their number is bounded by the sessions. When the
service's `TasksMax` is reached, no thread starts, that operation fails, and a log line says it. These wait in a shared thread too, by reading, and
get one limiter for each kind, with 8 places: the credential helpers (`s3_bucket.py:163`, `ec2.py:341`, `local.py:1021`), and the lookup of
users (`unix_server.py:181`, `builder/users.py:73`). The locks at `cgroup.py:220`, `swap_hold.py:143` and `ssh_known_hosts.py:104` are asked for as below.

**File locks (3).** One task for each path asks, because the gate in this process stays in front. It asks after 50 ms, then more
slowly, up to 1 s. Nix asks every 5 s in a build. A cancelled caller leaves no lock behind. `add_placed` takes many
locks in one thread and goes past the gate; it takes them with `acquire_all`. The locks of an impure cache's key and of a containerfile's
slot are asked for in the same way: a thread cannot leave `flock` when its build is cancelled.
The cost: a process that waits inside `flock` gets the lock before one that asks.

**A release (3).** A task of the server runs it, and keeps it until it ran. Each lock is closed in a `finally`, also when the mark for "stale" cannot be written
on a full disk. The caller waits with the helper of `pynixd_store` that no cancellation cuts short, because a shield of anyio does not
stop a plain `Task.cancel()`; it goes on after 30 s. No thread is reserved for this: when no thread waits for a lock, a release only waits
for work that ends.

**A root during a collection (4).** Each new root must reach a running collector, and it answers with one byte. While pynixd's own collection runs, a root costs 5 to 6 times as much: 18.5 ms against 3.1 ms at the median
with 40 sessions (a private server, 28 December, by the author of nixidae/nixidae#2364).

- **pynixd's own collector** gets the roots of one call directly, without the socket. The caller waits only while one of its own paths is
  being deleted. The root goes into the file first, for the next collection.
- **A collector of another process** keeps the socket. Each session has its own connection to it, as today, and its own task on the event loop
  in place of the shared thread. One connection for all would be wrong: the collector holds its byte back while it deletes the path that was asked for,
  and everybody behind that root would wait. A probe showed 3.00 s for an unrelated root, against 0.4 ms.
- **A question waits 1 s at most**, and not at all while the session's oldest root without an answer is older than 1 s. Without that a copy of
  5,000 paths would take 83 minutes longer. It then gets its answer without the protection, and one log line says so. Since
  nixidae/nixidae#2317 a question about a valid path protects it until the client leaves. Nix promises no such thing.
- **An add, a build and an explicit hold wait without a limit**, because to go on could lose the path. They hold up nobody else.
- When the socket closes, the task tries `gc.lock` again for each root without an answer, as today. A connect to a full queue is tried
  again after 50 ms. `anyio.connect_unix` cannot be used there: it takes a whole processor while it waits.

**The lock of a path stays before the bytes**, as in Nix. To take it later looked better in version 1. It was wrong: a second upload
could remove the files of a valid path.

**Ends (5).** The key of an impure cache is given back also when the unmount fails or takes long. A builder whose log has ended gets
`SIGTERM` and then no limit; it gets the 5 s and the `SIGKILL` that a stopped one gets. The pass that links equal files
keeps a path's lock while builds run; it gives the lock back when it pauses.

## Owners

| Thing | Made by | Changed by | Ended by |
| --- | --- | --- | --- |
| the limiter of a transfer | the add or the download | nobody | the same, with its call |
| a file lock | the task that asks | the same | the release, or the kernel when the process ends |
| a release | the holder of the lock | nobody | a task of the store, after it ran |
| the lines of a collection for its client | the collection | its sender | the end of the client's operation |
| the talk with another collector: a socket and the roots without an answer | a task of the session's roots, at the first root that finds `gc.lock` taken | the same | the same, when the socket closes and no root is left, or with the session |
| the state of `wait_stuck` | the monitor in `health.py` | the monitor | the process |

## Waits

Only waits that changes 1 and 3 to 6 add or end in another way. Those of change 2 are on their owner's page.

| Who waits, for what | What ends it | Other side cancelled | Raises or dies | Never answers | The one who waits is cancelled |
| --- | --- | --- | --- | --- | --- |
| the sender of a collection's lines, for its client | the client reads | a person or a program: as for a lost connection | the client is gone: its operation is cancelled, and the collection with it | no limit: it holds only its own lines | the lines go |
| the answer of a collection or of a verify, for its sender | the last line is out | the sender's end wakes it | the same | as above. No lock is held then | nothing is held |
| a transfer's thread, for bytes of its peer | they come, or the stream ends | the call into the loop raises in the thread | the read raises | a store 300 s. A client 300 s, counted while somebody waits for the path. Then the transfer fails, its files go and its lock is free | the read is cancelled, and the thread ends |
| a release, for a worker thread | another call ends | the release is a task of the server; only the stop ends it | an error is logged, this lock is closed all the same, and the next one is released | the disk hangs. The caller goes on after 30 s | the caller leaves; the release stays |
| the stop, for releases that are left | they ran | cannot happen: the stop owns them | logged | 10 s. The kernel frees the locks with the process | the process ends |
| a caller, for a path's lock | the holder gives it back | the holder's `finally` gives it back | the kernel frees it | no limit; `wait_stuck` names it after 60 s | it stops asking and holds nothing |
| a collection, for `gc.lock` | readers give it back | the same | the kernel frees it | no limit; the same line. A new root goes on beside it | it stops asking |
| a question, for another collector's byte | the byte comes | another process: as for one that dies | the socket closes, and it asks again | 1 s, and no wait while an older root has none | it leaves. The byte still comes to the task, which drops it |
| an add or a build, for the same byte | the same | the same | the same | no limit, see change 4; `wait_stuck` names it | the same |
| a question to a new substituter, for its start | the start ends | the start is a task of the server | each one that waits gets "not available", and nobody dials again until the pause is over | the start's limit, 120 s | it leaves; the start goes on |
| a build, for the start of a builder that its client names | the start ends | the same | the build of each one that waits fails, and the next one dials again | the same | the same |
| a build, for the close of a builder that its client names again | the close ends | the close is a task of the server | the server ends, as for each of its loops | 300 s, the drain's limit | it leaves; the close goes on |
| a call for one of 8 places: a credential helper or a user's name | another such call ends | the place comes back | the same | each has its own limit, 60 s and 10 s. The thread stays until the call returns, so 8 that never return stop this kind of call, with an error for each caller | it leaves the line |
| the end of a build, for the unmount of its cache | it is unmounted | cannot happen: shielded | logged, and the key is given back | 30 s, then the key is given back and a log line says that the mount is left | shielded |
| a build's end, for its killed processes | they are gone | cannot happen: shielded | they are gone | 30 s, then the build fails and a log line names them | shielded |

## Harm to others

- **A client that is silent or reads nothing:** its own session, thread, roots and builds. While it is in the middle of a transfer it holds one path or
  one place, for up to 300 s after somebody waits for it. **One that sends a byte now and then is not silent**, and has no limit: Open 1.
- **A client that opens many sessions:** memory and threads, and places at a builder. A limit for each user is not on this page.
- **A builder or store:** its own places, up to 300 s for the requests that chose it, and up to 30 s for a question while it starts.
- **Another process** that holds the lock of a path: those who need that path. **A stopped collection of another process:** adds and builds,
  as with Nix. Questions go on.
- **A hook that never ends:** its build and all who asked for it, and its place. As many of them as there are places stop all builds.

## Seen from outside

| Failure | Today | Then |
| --- | --- | --- |
| no free thread | `/healthz` fails after 30 s | also the metrics of change 2 |
| an operation that should be short takes over 60 s | its age in `pynixd state` | also the log line `wait_stuck` |
| a limit of this page ended a wait | - | one log line for each, `wait_ended`, with the kind, the peer and the seconds |
| another collector is silent | nothing | `collector_silent` once, and `collector_answers` when it is over |

`wait_stuck` is written once, and again when the time has doubled. It has the operation, the client and the functions that
the task waits in. When the innermost one is a lock or a limiter of anyio, it also names the task that holds it. For an event, a
condition or a file lock nobody knows the holder, and the line says so. The database's slots know theirs, and are asked. It reads memory only, so it works when no thread is free. It
cancels nothing, and it does not touch `/healthz`: in Kubernetes that would restart the process, and end every build.

## Upgrade

No change of the database, a file or the protocol. Path locks stay `flock` on the same files, so an old and a new pynixd,
and Nix, can use one store. The way back is the older version.

**The start of a store that a client names (6).** One lock covered every such start, for the substituters and again for the builders, so one
silent machine held up each client that named another one. Now a start is a task of the server, one for each address at a time
(`SharedStarts`). Those who name the address wait for its outcome and for nothing else.

- **A client that leaves ends its own wait alone.** The start goes on, and a store that dials ends it at its limit. A failure then counts
  for the pause of a substituter also when nobody is left. Otherwise a person who stops a slow command and runs it again waits each time.
- **Everybody who waits gets the same outcome**, a failure too. With a lock for each address, ten clients of a dead machine would wait for ten
  starts, one after the other. `Memo` and the `SingleFlight` of the FUSE store share an answer as well, but there the first caller runs the
  work, and its end is the end of that run.
- **The limit is that of a configured store**, `start_limit`: 120 s, more when the login may take longer, and none for a store that
  does not dial.
- **A builder is closed when nobody needs it** (`SessionBuilders.reap`). Its id is a digest of its machine, so a store that opened during the
  close would be the one that the close removes. A client that names a closing machine waits for that close, up to 300 s, and then the
  machine opens again. Closes run at once. A call that still collects its machines keeps those that are open: no session's value
  and no build names them yet.
- **A line that pynixd refuses** fails before any of its machines is dialled.

A client that names a good and a silent substituter still waits for the silent one, up to the limit, as before. A client that names none
names the configured ones: when the start of one failed, each of these clients waits for its next start, at the end of each pause.

## Tests

| Fault | Test |
| --- | --- |
| 1: a client of a build reads nothing | functional, Unix and SSH: the others end while it has unread lines. Written, seen to fail |
| 1: a collection and its client | functional, steps in the issue. The collection ends when that client leaves |
| 2: the metric | unit: a full pool: the seconds waited grow, and the seconds of the right `use` |
| 3: silent peers | functional, steps in the issue: then an add and a new client in 5 s |
| 3: a release finds no thread, or cannot write its mark | unit: then a thread comes free: the lock is free. The next lock of the same call too |
| 3: a build that waits for a key is cancelled | unit: the holder leaves, and the key is free |
| 4: a collector of another process | functional, steps in the issue: 100 questions in 5 s in total. No added path is lost |
| 4: pynixd's own collection runs | a benchmark with 40 sessions: the median of a root is at most twice the one without a collection. While one large path is deleted, another root does not wait |
| 5: a step of the end raises or hangs | unit, one for each: the key, the lock and the slot are free |
| 6: one substituter or builder does not start | unit: a question to another one is answered; 10 that wait for the dead one dial it once; the one who asked first leaves, and the others get their answer |
| 6: a builder is named during its close | unit: it opens after the close, and another close and another client go on |
| 7: a silent client | unit with a short limit: it is cut only while somebody waits, and the one who waits goes on |
| 2: an operation waits for ever | unit: `wait_stuck` names the holder |

Each is seen to fail without its change. `test_temp_roots_writer.py` and `test_asked_roots.py` change with 4, `test_path_locks.py` with 3. [](liveness.md) gets the row for
answers that may wait for a lock, and `docs/architecture/build-paths.md` the rule for a client that does not read.

**Two tests that look for faults nobody thought of:**

- **A shuffled loop, for code without threads.** 2 to 6 callers use one class. A seed picks the order of the callbacks and
  the moment at which a caller leaves. Then a fresh caller must get its answer. With the fault of 17:34 put back,
  39 of 1,500 rounds found it, in under a second. The code of today passes all.
- **A storm, for the server.** 20 clients in each round ask, build, and leave at a random step. Then a fresh client must
  get an answer in 5 s. The same fault was found in 6 s with each of two seeds. The code of today passed 452 rounds.
  It goes into the extended suite, and silent peers are added with changes 3 and 4.

Both print a seed that repeats the round. Each is run once with its fault put back, and must find it. A run in which no
client left counts as failed. `tests/_conftest/invariants.py` gets one check after each test: no thread is taken and no path lock is held.

## Findings

Four reviews: two of version 1, one of version 2, one of version 3. The full table is in nixidae/security#109. What changed the design:

| Finding | Answer | Reason |
| --- | --- | --- |
| a path's lock taken after the bytes can remove the files of a valid path | accepted | a probe did it. The lock stays where it is |
| a self check in `/healthz` restarts the process and ends builds | accepted | the check is gone |
| messages to a client that are dropped can crash Nix | accepted | true: `progress-bar.cc` asserts that the activity of a log line exists. Nothing is dropped |
| one class for shared answers does not fit most of its seven users | accepted | `Memo` must not hand on an error, and `Goal` is right already. Rule 4 stays |
| "ready stores only" gives wrong answers after a restart | accepted | rule 6 says what the answer is |
| waits that stop everybody had no owner: import places, new substituters, the lock of `OutputHolds` | accepted | named above, changes 2 and 6 |
| a limit on another collector's byte can lose a path, in three ways | accepted | the file first, a connection for each session, and no limit for an explicit hold |
| 1 s for each new path makes a large copy an hour longer | accepted | a question does not wait behind an older one |
| threads reserved for releases do not stop the leak | accepted | the 30 s also cancelled a release that waited for a reserved one. The server keeps it now, and no thread is reserved |
| rule 5 had no change | accepted | change 5 |
| 300 s for every answer of a store cuts writes that are right | accepted | a push to a store that collects or builds the same path waits longer. Such answers have no number |
| 600 s of silence cuts a copy whose cache stalls twice, and does not stop one that sends a byte now and then | accepted | the limit counts only while somebody waits. The rest is Open 1 |
| one connection to a collector for all sessions makes one deletion block everybody | accepted | measured. Each session keeps its own |
| a collection that goes on without its client cannot be stopped with Ctrl-C | accepted | the client's end still ends it |
| a release that fails on a full disk keeps its lock | accepted | a `finally` for each lock |
| a user's name can come from the network | accepted | a limiter and a limit of its own |
| `_optimise` in the dumps is a part of the build and not in the background | accepted | true. The text said the opposite |
| code that we do not control needs a limiter of 8 | refused for now | a limiter holds for no code that starts threads itself |
| the shuffled loop cannot test threads | accepted | it is for code without threads. The storm covers the rest |

## Open

The recommendation holds until the maintainer says something else.

1. **A client that sends or reads one byte now and then keeps a path or a place for ever.** Recommended: accept it, as Nix does. A lowest speed would cut slow
   links. A limit for each user is the better answer where users do not trust each other.
2. **Does `_optimise` get a limiter of its own?** Recommended: decide after a week of the metric. It held 21 threads once.
3. **A hook has no limit.** Recommended: accept it, as Nix does, and name it after 60 s. The other way is a setting with a number.
4. **A silent builder or store holds its requests for up to 300 s, and a cache question 30 s while it starts.** Recommended: accept both.

Left out on purpose: the order in which builds get their turn, and the six circles, of which nixidae/security#102 is one. They stop one build or
one user of a feature.

Until it is built: `pynixd state` shows each client's operation and its age. The oldest one is where to look.
