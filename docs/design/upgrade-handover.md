# Upgrading pynixd without losing builds

Status: implemented. `pynixd handover` is the NixOS unit's `ExecReload=`
(`nix/nixos/default.nix`). The measurements below, from 2026-10-22, come from `tests.handover` (`tests/derivations/handover`), a
vivarium UML guest with pynixd in `replace` mode and small toy units
(`tests/handover/toy.py`). Each toy proves one thing that systemd or
nix-daemon does. None of them is pynixd. The sections up to "Open questions at
the time" are the proposal of that date: "today" in them is pynixd before the
hand-over, and a *managed* pynixd then ran a private nix-daemon. A pynixd that
manages its store runs no daemon, and hands over: see "Two processes on a store
pynixd manages" below.

Run it:

```sh
nix build --file . internal.tests.handover.driver   # then run its bin/ with --out <abs dir>
```

Each fact below is marked **measured** (a `[measure]` line of that session)
or **read** (source or documentation, not run). The logs are in the session's
`--out` directory: `log` holds every `[measure]` line. The numbers here are
from run 8, the last full run; runs 5 to 7 gave the same results within a
second.

## Recommendation

1. **Now: set `stopIfChanged = false` on `pynixd.service`.** One line in
   `nix/nixos/default.nix`. A switch then restarts pynixd and leaves
   `pynixd.socket` bound. Clients that connect during the switch wait in
   the backlog instead of failing. In-flight builds still die.
2. **Next: hand over on reload (approach B).** `reloadIfChanged = true`,
   and an `ExecReload=` that starts the new pynixd beside the old one. The
   old one stops accepting, finishes its sessions and builds, and exits.
   This is the only approach that keeps every kind of work: client
   sessions, queued builds, local builds, remote SSH builds and reverse
   builders. It costs a drain mode in `Server`, listener hand-over, and a
   rule for the overlap of two schedulers.
3. **Not now: the file descriptor store (approach A) and a persisted queue
   (approach C).** A works for local builds only, and needs pynixd to
   serialise every session and connection at a frame boundary. C keeps
   nothing a client can see.

The reasons are in the comparison table and the sections after it.

## What a restart does today

| Fact | How known |
| --- | --- |
| `systemctl restart pynixd` with a user's build running for a moment: the client fails with `error: pynixd: server is shutting down` (rc 1). The restart takes 2.0 s. | measured, `restart` phase |
| The build in nix-daemon dies with pynixd's connection: no builder 3 s later, the upstream journal says `interrupted by the user`, and the output is not valid after the build's whole length. | measured, `restart` phase |
| `RuntimeDirectory=pynixd` is emptied on restart: a file in `/run/pynixd` is gone. | measured, `restart` phase |
| pynixd keeps no queue on disk. Its tables in `db.sqlite` hold statistics, access times and liveness, not work. | read, `db_migrations.py` |
| `Server.close` closes the listeners, answers every session with an error (`sessions.py`), then cancels every build (`Scheduler.stop` leaves `workers()`). | read, `instance.py`, `scheduler.py` |

So a restart loses everything in flight. A client of `nix build` does not
retry: its command fails.

### Why the build dies: nix-daemon watches its client

**read**: `processConnection` in `src/libstore/daemon.cc` starts a
`MonitorFdHup` on the client's descriptor. A hang-up interrupts the worker,
which kills the build. `nix-daemon --stdio` (an `ssh-ng://` builder) runs the
same `processConnection` on stdin, so a remote build dies the same way when
its SSH channel closes.

**measured** (`hangup` phase, raw protocol in `toy.py direct`):

| Client | Builder 3 to 5 s later | Output |
| --- | --- | --- |
| closes its connection mid-build | dead; journal says `interrupted by the user` | never valid |
| forks; parent exits; child holds the fd and reads nothing for 15 s | alive | valid; the child read `ok` after 35.5 s |
| same, with a build that writes 200 000 log lines while nobody reads for 20 s | not checked | valid; result after 38.7 s |

The last row shows that an unread connection does not kill a chatty build.
It does not show whether the build stalled while nobody read.

So nix-daemon watches the descriptor, not the process. A build survives
the death of pynixd if any process still holds the connection. A new
process can then read the rest of the answer from the middle of the
operation: the toy adopted the connection after `STDERR_START_ACTIVITY`
for the build, and read the log, `STDERR_LAST` and the result.

## How `switch-to-configuration` drives pynixd

**read**, `switch-to-configuration-ng` `main.rs` `handle_modified_unit`: a
changed service with `X-StopIfChanged=true` (the NixOS default) goes into
the stop list, and so does every active `.socket` unit of the same name. The
socket is started again after activation. `stopIfChanged = false` gives a
single `restart` job instead. `reloadIfChanged = true` gives a `reload` job,
and wins over both when the unit is not also in the restart list. A changed
`.socket` unit is never restarted (`FIXME: do something?`).

**measured** (`switch-stop` and `switch-nostop` phases, a probe client
querying the daemon socket every 0.2 s during the switch):

| pynixd unit | s-t-c output | Probe queries during the switch | Switch time |
| --- | --- | --- | --- |
| default (`stopIfChanged = true`) | `stopping ... pynixd.service, pynixd.socket` and later `starting ... pynixd.socket` | 6 ok, **8 failed over 4.0 s**: `Connection reset by peer` | 8.6 s |
| `stopIfChanged = false` | `restarting ... pynixd.service` | 13 ok, **0 failed** | 8.1 s |

With the default, the daemon socket of the whole machine is closed from the
stop phase to the start phase, activation included. That window grows with
whatever else the switch does: in run 4, one reload that hung for 30 s
stretched it to 34.6 s and 99 failed queries.

In both rows the pynixd client's build had run for 0.6 s, and it died
(`server is shutting down`).

## Approach A: the file descriptor store

pynixd sends each client and upstream connection to systemd with
`FDSTORE=1`. The next pynixd gets them back in `LISTEN_FDS` and continues.

**measured** (`fdstore` phase, `toy.py fdstore`, `FileDescriptorStoreMax=4`):

| Transition | Parked build |
| --- | --- |
| `systemctl restart` | survives; the new instance adopts the fd and reads `ok` |
| `systemctl stop`, default `FileDescriptorStorePreserve` | dies 3 s later |
| `systemctl stop` then `start`, `FileDescriptorStorePreserve=yes` | survives the stopped unit; the new instance reads `ok` |
| s-t-c, default `stopIfChanged` (stop and start) | lost; the new instance found no fd and started the build again |
| s-t-c, `stopIfChanged = false` (restart) | survives; adopted, `ok` |
| s-t-c, `FileDescriptorStorePreserve=yes` (stop and start) | survives; adopted, `ok` |

So systemd carries the descriptors through an upgrade, if the unit has
`stopIfChanged = false` or `FileDescriptorStorePreserve=yes`.

What pynixd would have to write down beside each descriptor (**read**):

- A client session (`DaemonProxy`): negotiated version and features, role
  and user name, schedule mode, the last `SetOptions`, its temporary roots
  (a flock'd file per session, `temp_roots.py`, released when the old
  process dies and to be written again), and the operation in flight with
  its request.
- An upstream connection: version, features, which operation it is in,
  and the build it serves.
- Bytes already read but not parsed. pynixd reads through asyncio streams,
  so the old process must stop each reader at a frame boundary and pass its
  buffer on. The toy reads raw from a blocking socket and has no buffer.
- The queue (`QueuedBuild`): request, options, wanters, retries, failures
  per store. The new scheduler rebuilds the DAG from that.

What it cannot carry: SSH connections. `store/ssh.py` and the reverse
transport use asyncssh in process, so the encryption state dies with the
process. A remote build dies with it (`nix-daemon --stdio` sees the
hang-up). Reverse builders reconnect with backoff (`reverse_client.py`).

Cost: high. Every operation must be resumable or replayable. A client
blocked in `BuildPaths` could have its request run again by the new
process, since a build of valid paths is a no-op; most other operations
are short and could be failed. Gain: local builds and client sessions
survive. Remote builds do not.

## Approach B: hand over on reload, then drain

The new pynixd starts beside the old one and takes the listeners. The old
one stops accepting, finishes what it has, and exits.

**measured** (`switch-*` and `overlap-restart` phases, `toy.py
overlap-*`, `Type=notify`, `NotifyAccess=all`, `reloadIfChanged = true`):

1. s-t-c sends a **reload**, not a restart (`reloading the following
   units: ... toy-overlap.service`). The switch exits 0 and does not wait
   for the drain.
2. `ExecReload=` comes from the **new** unit file, after `daemon-reload`.
   So it names the new store path and carries the new `Environment=`. That
   is how the old process learns where the new binary is.
3. The reload process gets the listening socket from the old main over a
   Unix socket (`SCM_RIGHTS`), forks the new binary with it as fd 3 and
   `LISTEN_PID` set to the child, and waits for it. The child sends
   `MAINPID=<own pid>` and `READY=1`. systemd moves the main PID (1265 to
   1523) and logs `Supervising process 1523 which is not our child`. The
   unit stays `active`.
4. The old process gets `drain`, closes its listener and keeps working. Its
   in-flight client got `ok` from the old process (`A 1265 ok 1`). A new
   client got its answer from the new one (`B 1523 ok 1`). The old process
   exited by itself when its last client finished.
5. A later `systemctl stop` killed the new main normally. systemd's line
   `Unit process ... remains running after unit stopped` is a race in its
   log: the pid was gone when checked.
6. **A restart during the drain kills the old process.**
   `KillMode=control-group` covers every process of the unit. Its client got no answer
   (`overlap-restart` phase). So a `systemctl restart`, or a switch to a
   configuration that restarts rather than reloads, ends the drain.
7. **A crash of the new main is noticed, despite the warning in point 3.**
   `kill -9` of the handed-over main: 1 s later the unit is `activating`
   with `NRestarts 1`, 3 s later `active` with a new main
   (`overlap-crash` phase). The journal says `Main process exited,
   code=killed, status=9/KILL` and `Scheduled restart job`. So
   `Restart=on-failure` still works, and no watchdog is needed for this.
   **read**: the failed unit is cleaned up under `KillMode=control-group`,
   so the restart also ends a drain in progress. Not measured separately.

Why `Type=notify` with `ExecReload=`, and not `Type=notify-reload`:
`notify-reload` only sends a signal to the old main process (**read**,
`systemd.service(5)`). That process holds the old unit's command line and
environment, so it cannot know the new store path. `ExecReload=` runs from
the new unit file and knows both.

Both places to fork the new binary work: from the reload process
(`--spawn-by control`), or from the old main on request (`--spawn-by
old`). The second inherits the old process's environment, so it must be
given the new one. A trap found on the way: the inherited listener is often
fd 3 already, `dup2(3, 3)` is a no-op that keeps `O_CLOEXEC`, and the child
got `EBADF` (run 4).

What pynixd needs (**read**):

- **Listeners.** The daemon socket comes from `pynixd.socket`; it passes
  over as the toy's did. `inherited_listener` checks `LISTEN_PID`, so the
  spawner sets it in the child. pynixd binds the others itself: the reverse
  acceptor (TCP 2235 on dynhetz), HTTP (8080), SSH and metrics. The new
  process cannot bind them while the old one holds them. They pass over too,
  or bind with `SO_REUSEPORT`.
- **A drain mode in `Server`.** Today `close` errors every session and
  cancels every build. Drain is: close the listeners, stop the GC loop and
  any other periodic writer (`gc.py`; dynhetz has `gc_allow_execute`), keep
  sessions and the scheduler running until no session and no build is left,
  then `close`. With a deadline, because a session can live for hours.
- **Two schedulers for a while.** Each one counts only its own builds
  against a store's `build_limit` (`scheduler.py`, `_has_build_room`). For
  the overlap a store can get twice its limit. The new process can start
  with the old one's counts, or the old one can stop starting queued builds
  and hand them over (that is approach C, for the queue only).
- **The same derivation in both.** Locally, nix-daemon's output path locks
  make the second build wait and then find the output valid. On two
  different remote builders it can build twice.
- **Reverse builders.** Their SSH sessions stay with the old process. It
  should close each one when no build of its own runs on it; the builder then
  reconnects with backoff and registers with the new process.
- **Temporary roots.** Each process holds its own sessions' roots in its own
  flock'd files. No gap.
- **The database.** Both write `db.sqlite` in WAL mode, as several Nix
  processes already do.
- **The unit.** `NotifyAccess=all` (a child sends `MAINPID=`),
  `reloadIfChanged = true`, `ExecReload=`, and the config file still in
  `restartTriggers`: with `reloadIfChanged` a config change also reloads.

Failure modes: a restart or stop during the drain (point 6); a crash of the
new process while the old one drains (point 7: the unit comes back, the
drain ends); two schedulers overloading one builder. None loses data; each loses in-flight
work, which is today's behaviour.

## Approach C: persist the queue and resume

On SIGTERM pynixd writes the queue to disk; the next pynixd queues it again.

- The client's command fails anyway (`server is shutting down`), and a
  `nix build` does not retry. So the client gains nothing. **measured**,
  `restart` phase.
- A running build dies with its connection, unless approach A keeps the fd.
  **measured**, `hangup` phase.
- `/run/pynixd` is emptied on restart (**measured**). The file goes under
  `/var/lib/pynixd`, or `RuntimeDirectoryPreserve=restart`.
- CLAUDE.md section 5 says builds already survive a client disconnect. C
  adds survival of a pynixd restart for *queued* builds: the work completes
  and a retried `nix build` finds it done.

Cost: low (serialise `QueuedBuild` requests and options). Gain: small.

## Approach D: drain on stop

pynixd treats SIGTERM as drain, with a long `TimeoutStopSec=`.
`stopIfChanged = false` keeps the socket bound, so new clients wait in the
backlog until the new process starts (0 failed probes, **measured** above).
But the restart job, and with it `nixos-rebuild switch`, waits for the
longest build: hours, on dynhetz. And every new client waits as long.

## Comparison

| | Today | `stopIfChanged=false` alone | A: fd store | B: reload hand-over | C: persisted queue | D: drain on stop |
| --- | --- | --- | --- | --- | --- | --- |
| Client sessions in flight | lost | lost | kept, if every op resumes | kept | lost | kept |
| New clients during the switch | fail for the whole switch | wait about 2 s | wait | served by the new process | wait | wait for the drain |
| Queued builds | lost | lost | kept | kept (in the old process) | kept | kept |
| Running local builds | lost | lost | kept | kept | lost | kept |
| Running remote (SSH) builds | lost | lost | lost | kept | lost | kept |
| Reverse builder registrations | reconnect | reconnect | reconnect | stay with the old process, then move | reconnect | stay until exit |
| Switch blocks for | seconds | seconds | seconds | seconds | seconds | the longest build |
| Code in pynixd | — | none (module line) | high: per-session and per-connection state, frame-boundary hand-off | medium: drain mode, listener passing, overlap rule | low | low |
| A `systemctl restart` by hand | loses all | loses all | keeps (fd store survives restart) | loses the draining process | as C | blocks as D |
| Evidence | measured | measured | measured (toy) | measured (toy) | measured (premises) | measured (backlog only) |

## Open questions at the time

- How long may a drain run on dynhetz before the old process is killed?
  Builds there run for hours.
- Is twice the build limit on a store acceptable for the length of a drain,
  or must the new scheduler count the old one's builds?
- B makes a config change a reload too. Is there a setting whose change must
  restart pynixd at once (for example `mode`, which moves sockets)? Such a
  setting would go into `X-Restart-Triggers` alone, outside the reload path.

## Implementation (B), from 2026-11-18

The maintainer chose B on 2026-11-18 (nixidae/nixidae#1519).

Mechanics, as measured above:

- `ExecReload=<new>/bin/pynixd handover` runs from the new unit, with its `PYNIXD_CONFIG` and `PATH`. It asks the old
  main for its listeners over a control socket (`SCM_RIGHTS`), starts `pynixd daemon` with them (`pass_fds` and a
  name-to-fd variable, not `LISTEN_PID`), and waits until the successor reports ready. The successor sends
  `MAINPID=` and `READY=1` itself (`NotifyAccess=all`) and binds the control socket in turn. On failure the old
  main keeps everything and the reload fails.
- The old main then drains. It closes its listeners without unlinking a path, and stops its singleton loops: GC,
  the cold tier and liveness. It serves its live sessions in full, new operations included. A build that has not
  started runs in the successor, when it can take it ([](handover-queue.md)). The old main closes when no session and no build is left, or at the drain limit. It gives each idle Unix client
  to the successor ("Idle sessions" below), so an idle client (`nix repl`) does not keep it: a stock client does
  not reconnect.
- A running pynixd that cannot overlap (the rules below, or one that predates the control socket) refuses. Then
  `pynixd handover --unit %n` starts `systemctl --no-block restart`: the new configuration applies as it does
  without the hand-over. A successor that fails to start fails the reload instead, and the old main serves on.

GC and the cold tier across a hand-over:

- A drain stops a singleton loop between two passes, never inside one. A GC pass cut short leaves its deletes
  half recorded. A pass in flight runs to its end. A drive to the target is many runs of the collector: it ends
  after the run in progress, which can have many passes. Its wait for the cold tier ends at once.
- A drain cancels the cold tier's uploader at once, inside an upload too; with a pass in flight, when that ends. A cut upload leaves a NAR without its
  narinfo, which no client sees, and no `PynixdHeldBy` row, so the successor queues the path again.
- A collector runs only in a pynixd that manages its store. A draining process starts no pass, but its pass in
  flight can meet the successor's first one. The GC lock orders the two.
- A successor's uploader starts at once and may upload a path
  the old process is uploading: the bucket keys a NAR by its NAR hash, so a second upload writes the same
  objects.
- The old process's sessions keep their temporary roots: flock'd files under `temproots`. The successor's veto
  reads them fresh before each pass (`volatile_roots`), so it spares what the old process's clients hold.
- A build that outlives its client has no temporary root, in either process. That is so without a hand-over too.
- `PynixdHeldBy` and the access times are rows of the one database; both processes write it in WAL mode.

What assumes the previous instance is dead, and the rule for each:

| Site | Rule |
| --- | --- |
| `UnixServer.aclose` unlinks a path it bound | a drain closes without unlinking |
| a store pynixd manages | overlap; see "Two processes on a store pynixd manages" below |
| provisioner `reconcile` ends machines of a previous run; its shutdown ends every live machine | refuse while a provisioned machine is live; with none, the old process launches none from the offer on, and the successor's provisioner takes over. Adopting live machines comes later |
| reverse initiator: the builder would register twice with its controller | refuse (step 1) |
| GC, cold-tier and liveness loops | stop between passes (above) |
| `http_server.cleanup()` cuts NAR transfers | stop accepting, then wait for the transfers |
| a schema migration under a running old process | refuse the overlap, unless the step is additive (`db_migrations.Migration`): the old process can ignore it |
| per-build cgroups (`build-<pid>-<n>`, shared leaf) | safe as is |

### Two processes on a store pynixd manages

From 2026-12-10 dynhetz runs `managed = true`: pynixd serves the store with no daemon. Until 2026-12-22 the old
process refused every such hand-over ("pynixd manages the local store"; 9 of the 13 refusals on dynhetz from
2026-12-14 to 2026-12-21), so each switch restarted pynixd and cancelled its builds. The refusal guarded a managed
nix-daemon, which the store-architecture change removed. What remains is each piece of the owned store that
assumes one process, with its rule. The last column says whether the rule rests on `flock`, which no lock crosses
between pods: the input for HA on Kubernetes (nixidae/nixidae#1407).

| Piece | Two processes | Rule | `flock` |
| --- | --- | --- | --- |
| Database big lock (`create_store.open_local_store`) | both hold it shared | as Nix: only a schema change takes it exclusive, and a schema change refuses the overlap | yes |
| GC lock (`collect.try_gc_lock_exclusive`) | orders two collectors | as Nix | yes |
| Temporary roots (`temproots/<pid>`, the roots socket) | each process its own file; a collector reads every live file; a moved session's file goes to the successor with its lock | as Nix; `tests.upgrade` `owned-idle` | yes |
| Path locks of a disk store (`add.PathLock`) | one writer per path | as Nix | yes |
| Path locks of a bucket store (`PathLocks`) | each lock in the process, then one the store database gives both (`SharedLocks`: an advisory lock on PostgreSQL, an OFD lock on `db/bucket.locks` beside SQLite) | `bucket-path-locks.md`; an old main that says no `shared_locks` gets a restart instead | OFD lock |
| Build users (`builder/users.py`) | one build per user | as Nix | yes |
| Build cgroups (`build-<pid>-<n>`) | names hold the pid | safe; `owned-handover` checks the successor's builds stay out of `.control` | — |
| The lock that says a pynixd runs (`unclean.RunLock`) | with one file for both, the successor took the old process for a crash, and the old process's clean stop removed the file under the running successor | a file per process, locked for the process's life: a start beside a live one checks nothing, and a clean stop removes its own (nixidae/nixidae#2311) | `flock` |
| SQLite (`db.sqlite`, WAL) | two writers | `BEGIN IMMEDIATE` serialises them, as with Nix's CLI beside a daemon | yes (SQLite's locks) |

`tests.upgrade` runs these as the `owned` guest's phases. Each check failed once with its fix taken out, 2026-12-22:

| Check (phase) | With the fix taken out |
| --- | --- |
| A managed store hands over (`owned-handover`) | "pynixd manages the local store; restarting pynixd.service instead" |
| The successor builds under the unit, not `.control` (`owned-handover`) | the build ran in `pynixd.service/.control/build-603-12` |
| The marker stays, and the successor checks nothing (`owned-handover`) | both checks failed |
| An idle client's temporary root holds against a collection through the successor (`owned-stay`, before 2026-12-22 `owned-idle`) | the same collection after the client left deleted the path |
| pynixd's own pass in the successor spares a running build's input (`owned-policy`) | the same pass after the build deleted the input |
| A store setting that moves nothing hands over (`owned-policy`, `gc_max_age`) | "the local store's settings change; restarting pynixd.service instead" |

### Idle sessions

Nix's client does not reconnect, so before 2026-12-22 an idle `nix repl` kept the old process for up to the drain
limit. Now the drain gives each idle Unix session to the successor, once a second, until none is left.

- **When a session moves.** It is a Unix session with no grant and no open delta, and `op_loop` waits for an op
  with no byte of the client in this process: not in the read-ahead, not in the transport's queue, and none read
  since the wait began. The check and the pause of the transport's reads are one synchronous step, so what the
  client sends next stays in the socket and travels with it. Three bytes of an op number cannot travel, so that
  session stays (`tests/unit/test_session_move.py`).
- **What moves.** The socket and the session's roots file, both over `SCM_RIGHTS` on the control socket that the
  successor inherited, and the state of the handshake and `SetOptions` (`SessionState`). The successor asks
  `SO_PEERCRED` for the client's role again. The roots file keeps its name with the old pid: Nix's collector and
  pynixd's judge a file by its lock (`findTempRoots`), and the lock belongs to the open file, which both
  descriptors share. So no instant passes with the roots unheld.
- **The order.** The old process has stopped its reads (above) and sends `Adopt`; the successor holds the
  descriptors, reads nothing, and answers `Adopted`. The old process cancels its session, so it reads no more
  and writes nothing to the client, and sends `Commit`; only then does the successor read. The old session's
  cleanup then lets go of the roots file without unlinking it and closes its copy of the socket with no
  `shutdown` (anyio's `aclose` sends one, which would end the connection). A refusal, a closed connection or no
  `Adopted` in 5 s leaves the session where it was: the successor serves nothing before `Commit`, so the client
  never has two readers. A refused session is offered again after 1 s, doubling up to 60 s.
- **What stays.** SSH, reverse and recursive-Nix sessions, a build pod's session, a session whose roots went to
  the daemon, and every session while it runs an op. A successor that predates this reads `Adopt` as a bad
  `Offer` and closes, and the session stays. `drain_moves_sessions = false` turns it off.
- **Names.** An adopted roots file keeps the name of a pid that is gone, and the pid may come back. A new roots
  file skips a name whose file a process holds locked, where it unlinked any file of its name as stale.

`tests.upgrade` checks it on both guests (`idle` on the relay, Nix's collector; `owned-idle`, pynixd's): an idle
client and a busy one move, the old process ends while both stay connected on the same socket, the successor
holds the idle client's roots file, a collection keeps its path, every op the busy client sent across the switch
gets its answer, the clients move a second time with the roots file named after the first pid, and once the
clients leave the same collection deletes the path. `stay` and `owned-stay` keep the case where a session stays:
with `drain_moves_sessions = false`, the old process keeps its client and its roots against the successor's
collection, and ends once the client leaves. Each check failed once with its part taken out, 2026-12-22:

| Taken out | What failed |
| --- | --- |
| The move (`drain_moves_sessions = false`) | "the old process still runs 30 s after the switch", "the successor holds no roots file", both guests |
| The successor's adoption of the roots file | "the successor holds no roots file", "the collection deleted a path the moved client holds", both guests |
| The close with no `shutdown` (`aclose` instead) | the idle client saw an error, both guests |
| The check that no byte was read since the wait began | `test_a_partly_read_op_keeps_the_session` |

`builtins.storePath` of a valid path roots nothing in Nix (`ensurePath` returns at `entry-points.cc:27`; only a
substitution adds a root), so the test holds its path with `builtins.toFile`. pynixd's own `ensure_path` on an
owned store holds even a valid path.

Owner's answers, 2026-11-18:

- Drain limit: a setting, default 24 h. At the limit the old process closes as today, and what it still holds dies.
- Build limit: accepted for now. **Shortcoming:** during a drain each process counts only its own builds against a
  store's limit, so a builder can get up to twice its jobs. The old process takes no new client, and the
  successor counts the builds that it takes from it, so only the builds that ran at the switch are extra. Shared counting in the database comes with HA (nixidae/nixidae#1407).
- Every config change hands over; no setting forces a restart.

Done when `tests.upgrade` shows each of these on a switch from configuration A to B:

1. A local build in flight completes, and it is the same run: one builder start.
2. A remote build on a reverse builder completes.
3. A new client is served by the new main PID during the drain.
4. An idle client connection works after the switch.
5. The old process exits once its work ends.
6. Control: without the handover, the build fails with `server is shutting down`.
7. A successor that fails to start: the reload fails and the old main keeps serving.
8. A second switch while the first drains.
9. An upgrade with a schema migration that is not additive refuses the overlap.

Where each stands, 2026-11-18: `tests.upgrade` phases `handover` (1, 3, 5), `remote` (2), `idle` (4), `again`
(8), `broken` (7) and `control` (6). Item 9 is `tests/unit/test_handover.py`; the `refused` phase shows what any
refusal does in a guest: a builder with a reverse initiator restarts, and registers again.

Found while testing, and the rule for each:

- A switch that moves the daemon socket or the local store (a `mode` change) restarts. The
  reload starts the successor before switch-to-configuration starts the new socket units, so it found no daemon
  (`tests.switch`, beside to replace). The offer carries both, and the old process refuses when they differ.
  Where the store is means the fields of `LOCATION_FIELDS` (`pynixd/handover.py`), `managed` and the PostgreSQL
  connection. Every other setting applies in the successor.
- Settings with `handover_path = null` turn the hand-over off: a reload restarts.
- During a drain each HTTP response closes its connection, so a keep-alive client (a metrics scraper) reconnects
  to the successor. `RequestHandler.close` does not do it in aiohttp 3.14. An idle connection ends at aiohttp's
  keep-alive timeout, 75 s.
- A GC or cold-tier pass in flight is work: the drain waits for it, and starts no new one.

Limits:

- A session that stays (SSH, a build pod's) keeps the old process, and the old process releases its reverse
  builders once none of its builds wait. A build that client asks for later, on a feature only a reverse builder
  has, waits until a builder registers there again, which may be never. The successor has the builders by then.
- The hand-over keeps builds across a change of pynixd. A switch that changes `nix-daemon-upstream.service`
  (a new Nix) restarts that unit, and its local builds die whatever pynixd does.

Rollout: the first switch from a pynixd without the control socket finds nobody on it and restarts, as before.
Every switch after that hands over. A `systemctl restart pynixd` by hand still ends a drain in progress
(point 6 above).

## Phase 2: HA on Kubernetes, a bucket store on PostgreSQL

Target (User, 2026-12-22): pynixd in Kubernetes, as on sg1. The store is a bucket store (NARs in S3) whose
database is on PostgreSQL. Every build runs on an external builder, so pynixd keeps no store files and runs no
build. nixidae/nixidae#1407 holds the outline of 2026-11-16: the active instance holds a PostgreSQL session
advisory lock, and a standby waits on it. A schema migration stops the other instances (nixidae/nixidae#1402).

Phase 1 does not carry over: its rules rest on `flock`, and two pods share no file. Two instances can only meet in
PostgreSQL and in the bucket.

What assumes one instance today (read, not run):

| Piece | Today | With two instances |
| --- | --- | --- |
| Bucket path and object locks (`bucket_content.py`, `PathLocks`) | in the process: "one writer per bucket" | the standby writes nothing, or each lock becomes a row lock or an advisory lock in PostgreSQL |
| Build queue and scheduler (`BuildQueue`, `QueuedBuild.holders`) | in memory | lost at a takeover; see question 3 |
| Builder registrations (reverse acceptor, provisioned machines) | in memory and in `InstanceState` rows | builders dial the active instance only |
| Singleton loops: GC, cold tier, liveness | one per process | run only while the instance holds the lock |
| Path-info cache | per process | an entry can outlive a delete by the other instance |
| Client sessions (ssh-ng, the daemon wire) | per TCP connection | lost with the pod; a stock Nix client does not reconnect |

### Fencing

A session advisory lock ends when PostgreSQL sees its connection end. A killed pod's kernel closes the socket at
once. A lost node or a network partition closes nothing: PostgreSQL holds the lock until TCP keepalive gives up
(`tcp_keepalives_idle`, the kernel's 2 h by default). An instance that loses its lock connection can also still
write over its pool. So the lock alone does not fence.

Recommended: a lease row with an epoch. The active instance renews `(holder, epoch, expires)` every few seconds.
Each write transaction checks the epoch in the same transaction (`SELECT ... FOR SHARE` on the lease row), so an
instance whose lease another one took fails its next write. A standby takes over when the lease expires. The
advisory lock can stay as the fast path while both ends are alive.

### Decided (User, 2026-12-22)

- Question 1: A. A standby serves nothing. Taken as recommended: one writer keeps the bucket store's locks valid with
  no read/write split.
- Question 2: A, a readiness probe that passes only with the lease.
- Fencing: a lease row with an epoch.
- Question 3: a build that the old instance dispatched may run again, as long as the client survives the
  switchover. That holds where the client is a pynixd that uses this one as a remote store (dynhetz, a nixkube
  node): it reconnects to the Service and asks again. It does not hold for a stock Nix client connected straight to
  the pod, whose session dies with it and which does not reconnect. Option B stays the way to save the builder's
  time, later.

### The lease (2026-12-23)

**The row.** `PynixdLease (name, holder, epoch, expires)` in the store's own PostgreSQL database, one row. The lease
code creates the table, not a migration: a standby must not migrate, and it needs the table before it can wait. The
server's clock judges expiry (`clock_timestamp()`), so the clocks of the pods do not matter.

- Take: `UPDATE ... SET holder = me, epoch = epoch + 1, expires = now + ttl WHERE holder IS NULL OR expires + grace <
  now`. Each take raises the epoch, also for the same pod after a restart: `holder` is the pod name plus a random
  id per process.
- Renew, every `renew` seconds: `UPDATE ... SET expires = now + ttl WHERE epoch = mine`. No row means the lease is
  lost.
- Release, at a clean stop, after the last write: `holder = NULL WHERE epoch = mine`. A standby then takes it at
  once, with no `grace`.

**The local deadline.** The holder keeps `sent + ttl`, where `sent` is the monotonic time at which it sent its last
renew that succeeded. The server set `expires` after `sent`, so the local deadline comes first. Past it the
instance holds no lease, whatever the server says.

**The fence in the database.** The write transaction (`PostgresSession.transaction`, `PostgresSyncSession.transaction`)
reads the lease row once, right after `BEGIN`, in the same round trip: `SELECT set_config('pynixd.epoch', epoch,
true) ... WHERE epoch = mine FOR KEY SHARE`. No row raises `LeaseLost` and rolls back. A statement trigger on each
pynixd table only asserts that `pynixd.epoch` is set in this transaction, and raises SQLSTATE `PX001` when it is not
(empty string or NULL: a pooled connection reads `''` after an earlier `SET LOCAL`). So:

- a write of an instance whose lease another one took fails, and the transaction rolls back;
- a write outside a transaction (autocommit) fails too, so no write path escapes the check unnoticed;
- the lock orders a take after each write transaction that read the old epoch: a write commits before the take,
  or fails after it;
- with no lease table (one instance, as today) the trigger allows the write. A database with a lease table refuses
  an instance that has no lease configured.

The locks: `epoch` carries a unique index, so a take (it changes `epoch`) takes `FOR UPDATE` and waits for the
writers' `FOR KEY SHARE`. A renew changes `expires` only, takes `FOR NO KEY UPDATE`, and waits for no writer. The
renew has a connection of its own, outside the pool. A loop stall longer than the time to the local deadline loses
the lease, as a pause does.

A holder that froze inside a write transaction (SIGSTOP, a cut link) keeps its `FOR KEY SHARE` for as long as
PostgreSQL keeps its connection, and TCP can keep it for minutes. So the fence read also names the transaction:
`set_config('application_name', 'pynixd epoch N', true)`, for that transaction only. Past `expires` plus `grace` a
take ends the backends of the expired epoch with `pg_terminate_backend`, which a role may do to its own backends.
The take runs with `lock_timeout` = `renew`, so a lock under another name holds it back only that long per try.
The ended transaction rolls back, as a write after a take must.

A SIGTERM that cancels a take after the server applied it, and before its answer came, leaves the row held by a
process that exits without a release. The others then wait `ttl` plus `grace`, as after a crash.

A migration runs in a write transaction, so the same read fences its DDL. Two pods that create the lease table at
once take a transaction advisory lock first. A meta test checks that every table of `postgres_schema` carries the
trigger. Temporary tables carry none.

**The fence in the bucket.** A bucket write has no transaction. A delete of a NAR object that runs after a take can
remove an object the new holder just put under the same hash: the delete checks its sharers, the new holder adds a
row and puts the object, then the delete arrives. The new holder's valid row then names an object that is gone: a
wrong read. A stale narinfo delete or put does the same to a client that reads the bucket as a cache.

Two time rules narrow it and do not close it:

- the holder starts a bucket delete or a narinfo put only while its local deadline is more than `bucket_seconds`
  away, and each such request has that timeout with no retry;
- a take waits `grace` past `expires`, and `grace` is more than `bucket_seconds`.

A pause between the check and the send, or a request that a timeout does not recall (a send buffer, a proxy), still
lands after the take. So each NAR object that a holder puts carries its epoch in its key (decided, User,
2026-12-23; the other route was the gap stated as a residual, with a repair that finds rows whose object is gone). A
stale delete then names only a key of its own epoch, which no row of a later epoch names. An add shares an object
only within its epoch: it looks the object up by its key, as today, and the key holds the epoch. Sharing an older
epoch's object would open the race again, as the old holder's sharer check comes before its delete. Paths added in
different epochs may hold two objects with the same bytes.

The narinfo stays keyed by the path's hash part, as a binary cache needs. A stale narinfo delete or put can still
reach a client that reads the bucket as a plain cache: a miss, or a narinfo whose object is gone, which that
client's fetch reports. pynixd reads its rows, not the narinfos, so its own reads stay right.

**A late delete of this process.** A delete that ends with no answer (an error, a limit, a cancelled caller, a
connection that aiohttp replaces to send it again) can still arrive, and the epoch is the same (nixidae/nixidae#2500). A second delete that the bucket answers proves nothing
about the first, so a lock held until then does not close the gap. The process remembers the key instead, and its next
add of these bytes uses another one: `nar/r<random>-<NAR hash>.nar`. It remembers the key until it ends. The object of
the old key goes with the row that names it, as before.

Accepted: a process does not know the deletes of another one. Without a lease, the next process can use the key of a
delete that the last one sent just before its end. With a lease its epoch is another. Also, a repair after a restart
puts the plain key again, and when its registration fails, the object under the other key stays with no row.

A NAR put that lands late writes bytes its key already names, or leaves an object no row names: a leak, not a
wrong read.

**Lease lost.** A refused write (`PX001`), or a renew that does not succeed by the local deadline, stops the
instance. Readiness fails at once, and the process exits with code 75. Kubernetes starts the container again, and
it comes back as a standby. Its in-memory build queue goes with it, as Question 3 allows.

**Start.** A standby connects to PostgreSQL and waits to take the lease. It serves `/healthz` (200) and `/readyz`
(503) on the HTTP port, and nothing else. When it holds the lease, it opens the stores (migration and `recover`
included), starts the listeners, the scheduler and the singleton loops (`_spawn_singleton`), and `/readyz` answers
200. The reverse acceptor is a listener, so builders dial the active instance only.

The standby's probes stay up through the store open, and stop just before the HTTP server binds the port. A
migration can take minutes there, and a liveness probe that found the port closed would restart the pod mid-open.
A `startupProbe` cannot cover that gap: it ends at its first success, which a standby gives at once. `/healthz`
says `lease: held, opening the store` meanwhile. The `opening` phase of `tests.ha-lease` holds the migration's lock
and checks both probes.

**Defaults.** `ttl` 15 s, `renew` 5 s, `grace` 10 s, `bucket_seconds` 5 s. A takeover after a hard failure then takes
up to 25 s plus the store open plus the readiness period. After a clean stop it takes the store open plus the
readiness period.

**The ordering, in the postgres lane.** Two connections on one database, no pynixd: a write with a stale epoch fails;
a take ends a write transaction of the expired epoch that stays open, and a lock under another name holds the take
back; an autocommit write fails; a long write transaction does not delay a renew. Each with a control that turns
the fence off.

**The test, in vivarium.** `tests.ha-lease`: PostgreSQL and RustFS on one guest, two pynixd guests with the same
configuration. The lease runs with `ttl` 6 s, `renew` 2 s, `grace` 4 s, `bucket_seconds` 2 s. Two knobs, for tests
only, turn a fence off: `local_deadline = false` (the instance writes past its deadline, and a refused renew does not
stop it) and `fence_database = false` (a transaction reads no lease). `tests.ha-lease-control` turns the fence under
test off, and its phases assert the outcome the fence prevents. Measured 2026-12-23 on the last commit, UML guests,
both runs passed (an earlier run under host load took 12.7 s for `kill` and 7.0 s for `release`):

| Phase | Failure | `tests.ha-lease` | `tests.ha-lease-control` |
| --- | --- | --- | --- |
| `standby` | none; then SIGTERM of the standby | one instance ready; the other answers `/readyz` 503 and opens no store; stopped, it exits 0 in 0.3 s | same |
| `kill` | SIGKILL of the holder, which stays down | the other takes over in 10.2 s and serves the first one's path from the bucket | same |
| `release` | stop of the holder | the other takes over in 3.1 s | same |
| `pause` | SIGSTOP past `ttl` + `grace`, a client add queued, then SIGCONT; local deadline off | the add fails, its path is not valid, `lease_write_refused`, exit 75 | database fence off too: the stale add lands |
| `partition` | the holder cut off from PostgreSQL | it stops serving 6.3 s after the cut, exits 75; the other takes over | local deadline off: two instances are ready at once |
| `frozen-writer` | a table lock holds the holder's add inside its transaction, then SIGSTOP | the take ends that backend (`lease_writers_ended`), takes the lease 3 ms later, the frozen holder exits 75 | not run as a control: `test_postgres_lease.py` holds it |

The unit tests (`test_postgres_lease.py`) hold each ordering on two connections, each with a control.

**Every write path under the fence.** `PYNIXD_STORE_DATABASE=postgres-lease` runs the unit and functional suites
with a lease on each store's database, so each write meets the trigger. A write outside a fenced transaction would
log `lease_write_refused` and stop its instance. Measured 2026-12-23 against the plain `postgres` lane on the same
tree: the same functional failures (55, all also in the plain lane; `test_temp_root_waits_for_collector` hangs in
both and was left out), the same unit failures less one flaky test each way, and no `lease_write_refused`, no
`PX001`, no `lease_lost`. The lane turns the local deadline off: anyio's pytest plugin runs a session server's loop
only inside a call, and with the deadline on, 18 servers lost their lease between tests.

The claim holds only for the paths of tests that pass. The default lane passes every functional test; the plain
`postgres` lane fails 45, 38 of them because a store that Nix's CLI made gets an empty PostgreSQL database
(nixidae/nixidae#2093). The delta transfer and the local binary cache writes are among those, so the fence has not
met their writes yet.

Found by the runs:

- A standby under systemd says READY=1 only when it takes the lease. With a start timeout it is killed, and as part
  of the boot it holds the boot back: the test's unit has `TimeoutStartSec = infinity` and no `wantedBy`. Kubernetes
  waits for no such thing.
- A standby that starts before PostgreSQL answers waits for it (`take` tries again each `renew`): it exited at first.
- `pause` passed once for the wrong reason: the woken instance's refused renew stopped it before its write reached
  the database. The `local_deadline` knob now leaves the renew alone too, and the phase checks `lease_write_refused`.
- The unit tests run PostgreSQL 18, the HA guests 16. PostgreSQL 16 refuses `'-infinity' - now()`, which the
  first take computed from the seed row: no instance took the lease. The guests' version caught it.
- `keep` started after the store open, so an open longer than `ttl` lost the lease at the first renew. It starts at
  the take. The `postgres-lease` lane showed it.
- `pg_stat_activity` lists every database of the server: a take ended the writers of the same epoch in other
  stores' databases. The take now names its own database. The `postgres-lease` lane showed it.
- A killed holder that systemd starts again competes for the lease and may win it back: correct, as a restarted pod
  does the same, but no takeover. `kill` keeps it down until the other one holds the lease.

Open: `tests.builder-takeover` against the pair, with the client's store on the two addresses.

### A pynixd client across a takeover

tests.builder-takeover measures it: a client pynixd whose only store for a feature is another pynixd, reached over
pynixd's own SSH listener as sg1's clients reach it. Each phase ends the builder in the middle of a build.

| Phase | Failure | Without the wait (`unreachable_wait = 0`) | With it (60 s in the test) |
| --- | --- | --- | --- |
| `crash` | SIGKILL, systemd starts it 5 s later | fails in 2 s: three refused connects used the build's three attempts | passes, 42 s |
| `gone` | SIGKILL, never started again | | the build fails with the store's error 63 s after |
| `outage`, after `gone` | gone 45 s, as long as a lease change | fails at the first refused connect | passes, 144 s |
| `vanish` | its address silent 75 s, then a new process | passes: the store is in cooldown, so no connect is tried | passes, 108 s |

A connection that fails before a request reaches the store is the store's failure, not the build's
(`StoreUnreachable`, the glossary's "Unreachable store"). The build waits for the store up to `unreachable_wait`
(600 s by default, per store), then fails it with the store's last error. The build of `crash` and `outage`
started on the builder a second time and returned its output to the client. nixidae/nixidae#1901.

Three parts make the wait end, each found by a run without it:

- The wait is measured in placement, from the first pass that finds the store unhealthy, and the scheduler runs a
  pass when it ends. A failed reconnect renews the store's cooldown, so the build got no attempt and its wait never
  ended: `gone` waited 540 s, until the test's own timeout.
- At the end of the wait the store reconnects at once, and only a reconnect that started after the end may fail
  the store. After `gone` the reconnect delay stood at minutes, and `outage` failed while the builder answered.
- That reconnect skips the SSH connect backoff. A connect that failed at the same time set it again, and `gone`
  took 123 s.

### Question 1: what a standby serves

| Option | Cost | Gain |
| --- | --- | --- |
| **A. Nothing: not ready until it holds the lease** (recommended) | a standby is idle capacity | one writer, so the bucket locks stay in the process; no second code path |
| B. Reads: path info and NARs from the bucket; writes refused or forwarded | every op needs a read/write split, and a forward path | spreads read load |

### Question 2: how a client finds the active instance

| Option | Cost | Gain |
| --- | --- | --- |
| **A. One Service, and a readiness probe that passes only with the lease** (recommended) | a takeover waits for the probe period plus endpoint propagation, a few seconds | no RBAC; works with every client and builder |
| B. The active pod labels itself, and the Service selects the label | RBAC to patch pods; a stale label after a hard kill | a faster switch |

### Question 3: what a takeover does with builds

The external builders run the builds, so a build can outlive the active instance. The question is whether its
result can.

| Option | Cost | Gain |
| --- | --- | --- |
| A. A build dies with the instance; the client asks again | a lost build costs its whole time; a stock client fails and does not retry | nothing to build |
| **B. The builder uploads each output's NAR and narinfo to the bucket; the active instance registers the rows** (recommended first step) | builders need write credentials for the bucket; the builder protocol carries an "uploaded" step; a new active instance registers what a builder uploaded for its predecessor | a finished build survives a takeover: the client's retry finds the output. The active instance stays the one writer of rows, so Question 1's A holds. It writes an intent row per output path before it dispatches the build, as an add writes its row first today (`bucket_content.py`, step 1). The NAR's key is its hash, which nobody knows before the build, but the narinfo's key is the output path's hash part: a new active instance reads the narinfo of each open intent row and registers it. The add order already writes the narinfo before the rows (steps 4 and 5). No bucket listing. Not for content-addressed outputs, whose paths are known only after the build |
| C. Durable builds and re-attach: a build table in PostgreSQL, and builder links that resume (pyterm's `tether`: sessions that resend unacked messages, and `SessionServer.hand_over()`) | a new builder protocol in place of ssh-ng; tether has no repository of its own yet | a running build survives a takeover too, and its log stream resumes |

B does not exclude C: C can come later on the same build table.

Not covered by any option: a client's own session dies with the pod, because the Nix wire protocol does not
resume. The client sees an error and must retry.

### Builders across a takeover (investigation, 2026-12-23)

`tests.ha-builder-takeover` runs a build across a takeover. It has the HA pair, haproxy on `db` in the place of
the Service (it routes each new connection to the instance whose `/readyz` answers 200), one reverse builder that
dials the acceptor through haproxy, and a client pynixd whose only store for the feature is the pair. Run hatk4,
measured:

| Phase | Failure | New holder ready after | Client's build back after that | Build ran |
| --- | --- | --- | --- | --- |
| `kill` | SIGKILL of the holder | 13.5 s | 29.0 s | twice |
| `release` | clean stop of the holder | 5.6 s | 28.6 s | twice |
| `defaults` | SIGKILL, at pynixd's own lease periods | 28.6 s | 32.2 s | twice |
| `down` | both instances stop | | fails after 67.2 s (`unreachable_wait` 60) | |
| `cold-start` | the client starts while both are down | | 41.8 s after the build was sent | |

The new holder runs the build again on the builder: Question 3's A, as decided.

pynixd has three kinds of external builder, and a takeover treats each differently. Read from the code:

| Kind | Used by | What central holds of it | At a takeover today |
| --- | --- | --- | --- |
| A builder that dials in on its own: `reverse_initiator`, its key in `authorized_builder_keys` | a MacBook; the test's builder | its systems and features, in `PynixdBuilderPlatform`, for `remember_platforms` | it dials the new holder after its reconnect delay, 1 s to 60 s. A build that comes first waits for it ([](builder-platforms.md)) |
| A pool machine: `provisioning.pools` (vivarium, EC2, GitHub Actions, Kubernetes) | not sg1 | a row per machine in `PynixdProvisionedInstance`, in the shared database, with its join token's hash | the new holder's `Provisioner.reconcile` ends every live row as an orphan, and a clean stop ends every row (`Provisioner.run`). `join` refuses a row that registered once (`set_registered`: `registeredAtMs IS NULL`). The owner tag is the host name unless `provisioning.owner` is set, so the two instances tag machines differently |
| A build pod: `BuildPodStore`, `nixkube.buildPods` | sg1 | for one attempt of one build: a token and a claim in memory (`pod_tokens.py`), a `run` label new in each process, an owner reference to central's pod (`build_pods.py`) | Kubernetes deletes the old holder's pods with its pod, and the new holder's `BuildPodStore.sweep` deletes every pod of another run. The build runs again in a new pod: Question 3's A |

So on sg1 a takeover already does what was decided: each running build starts again, and costs the time it had
run. The other two kinds lose more than that, and each fix is a change to what central keeps across processes:

1. **A builder that dials in on its own.** The fix chosen on 2026-12-23: central writes what each such builder
   offered to the store database, with the time it last saw it, and a new holder holds a build for those
   platforms until the builder dials, or until an expiry. Built: [](builder-platforms.md).
2. **A pool machine.** The fix chosen on 2026-12-23, on the wrong premise that sg1 runs pool machines: a clean stop
   leaves the machines, a new holder adopts the live rows, and a machine that does not register again within a set
   time is ended. It changes the provisioner's ownership model: one owner tag for the pair, a join that accepts a
   registered row once after adoption, `left()` and the shutdown that leave rows under a lease, and the `restart`
   phase of `tests.provisioning`, which asserts the opposite. Not designed in detail yet.
3. **A build pod.** Keeping a running build across a takeover is Question 3's C: the attempt, its token and its
   claim in the database, the pod owned by something that outlives one central pod, and a way to match the
   client's retried request to the running pod. Not proposed.

nixkube's central runs the pair with `nixkube.pynixd.replicas = 2`. All its probes read `/healthz`, so both pods are
Ready and a rollout goes past its first pod. The holder steers the Services itself: [](kubernetes-ha-routing.md).

One change from this work stays inside the present design: a configured store whose start failed to connect (the
client of `cold-start`) holds a build up to its `unreachable_wait`, by the rules that already hold for an unhealthy
store (`Placer._start_waits`).

## What to expect where

Each cell says how it is known: **measured** (a run, with its date), **read** (code or documentation), or
**not run**.

### The hand-over, by how pynixd runs

| Where pynixd runs | What a change does | How known |
| --- | --- | --- |
| NixOS, `services.pynixd` (systemd) | Hands over: builds, sessions and reverse builders stay with the old process until they end. | measured, `tests.upgrade` and `tests.switch`, 2026-11-18 |
| NixOS, a change that moves the daemon socket or the local store (`mode`) | Restarts, as before. | measured, `tests.switch` beside to replace, 2026-11-18 |
| NixOS, `systemctl restart pynixd` or `systemctl stop` | Ends the old process and its drain. | measured, `tests.handover` `overlap-restart` (toy) |
| NixOS, `systemctl reload pynixd` by hand | Hands over to the same binary and settings. | read: the same `ExecReload=`; not run |
| Other systemd Linux, a unit written by hand | Hands over if the unit has `Type=notify`, `NotifyAccess=all`, `ExecReload=pynixd handover --unit %n -- pynixd daemon` and the settings name `handover_path`. | read; not run |
| macOS, nix-darwin (launchd) | Restarts, as before: launchd has no reload, and the module names no `handover_path`. | read, `nix/darwin/default.nix`; not run on a Mac |
| Kubernetes (nixkube) | Replaces the pod, as before: nothing names `handover_path`. A successor-and-drain there is a rolling update within `terminationGracePeriodSeconds` (nixidae/nixidae#1519). | read |
| `Server(...)` in a program or a test | No control socket: `handover_path` defaults to none. | read, `config.py` |

The running process refuses to overlap, and the unit restarts instead, when any of these holds: a provisioned
machine is live, the reverse initiator is on, the database schema changes, the daemon socket or the local store
moves, the store database has a lease, the old process of a bucket store does not share its path locks, or the new settings turn `handover_path` off. A pynixd from before the hand-over has no control socket, which also restarts.

A lease refuses because a successor says ready only once it holds the lease, and its predecessor gives the lease up
only when it exits, after the drain that the ready starts. Without the refusal the successor also failed to bind
the HTTP port for its standby probes, and the reload failed (measured, `tests.ha-lease` `handover`, 2026-12-24). The
restart releases the lease; the restarted process or the other instance takes it. A node with no lease, PostgreSQL
or not, hands over as before. Decided (the maintainer, 2026-12-24): refuse, not a successor that says ready before
it holds the lease.

### `tests.upgrade`, by how it runs

| Run | Linux (x86_64) | macOS |
| --- | --- | --- |
| By hand: `nix run --file . internal.tests.upgrade.driver -- --out <dir>` | measured 2026-11-18: 9 of 9 phases pass on UML guests (dynhetz) | not run. vivarium runs krun guests on a Mac behind a router guest, with a Linux builder in `/etc/nix/machines` (`vivarium/docs/guides/run-a-test.md`); this test's `.krun` variant is untried |
| In a build: `nix build --file . internal.tests.upgrade` | measured 2026-11-18: 9 of 9 pass, 174 s, sandbox `relaxed` with `uid-range`, no `/dev/net` in the sandbox paths | not run; vivarium documents no sandboxed run on darwin |
| Other backends on Linux (`.qemu`, `.krun`, `.container`) | not run | — |

`tests.switch` and `tests.handover` passed by hand on Linux on 2026-11-18, not in a build. The unit tests
(`tests/unit/test_handover.py`) run in the `unit` guest suite, on Linux only, as every pynixd suite does.

## Found on the way

- pynixd added `https://cache.nixos.org/` as a store whatever `nix.conf`
  said. In a guest with no network its query delayed every build. pynixd now
  takes the substituters of `nix.conf` (`instance.py`,
  `_configured_substituters`).
- A build whose stores the ranking drops (score under `min_schedule_score`,
  or free disk under `min_free_bytes`, 2 GiB) stayed pending with
  `waiting_slot`, and nothing triggered a new pass. On the one-CPU guest with
  a 512 MiB root, every local build waited past 90 s. The session raises the
  disk so its builds run. `min_schedule_score` has no default, so a low score
  drops no store.
