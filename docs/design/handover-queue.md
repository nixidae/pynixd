# A hand-over passes unstarted builds to the successor

Status: option A is implemented, steps 1 to 3 below (nixidae/nixidae#2253). Step 4 and the options B and C are not.
"The problem", and "today" everywhere on this page, are pynixd before that. `tests.upgrade` checks the hand-off in the
phase `owned-queued`. Unit tests check the fallback of step 3 (`tests/unit/test_handover_queue.py`), and no phase does.

## The problem

During a hand-over ([](upgrade-handover.md)) the draining process keeps its queue. It runs every build that has not
started yet itself, with the code and the settings that the switch replaced. The successor gets only new clients
and idle sessions.

- **Twice the build limit.** Each process counts only its own builds against a store's `build_limit`, so a builder
  can get up to twice its jobs while the drain lasts. [](upgrade-handover.md) names this as an accepted shortcoming.
- **Old code for new work.** A queued build that starts ten minutes after the switch still runs on the replaced
  pynixd, with its bugs and its settings.
- **Reverse builders stay late.** The old process releases its reverse builders only when its queue is empty.

Measured on dynhetz, 2026-12-24 to 2026-12-26: six hand-overs drained in 29 s to 30 min.

## What cannot move, and why

A client waits inside an operation (`BuildPathsWithResults`, `BuildDerivation`) in the old process. The Nix wire
protocol has no resume, so that session stays where it is until the operation answers
([](upgrade-handover.md), "Idle sessions": only a session between operations moves). A build that runs stays too:
its builder connection, its sandbox and its cgroup belong to the old process.

What can move is the *execution* of a build that has not started. The old process keeps the waiting session, the
goals and the `QueuedBuild`; the successor runs the build.

## Options

| Option | Cost | Gain |
| --- | --- | --- |
| **A. The successor is a builder of the draining process** (recommended) | a builder kind, a drain rule in placement, a fallback | one scheduler places every new build; queued builds run on the new code; reuses placement, the executor, log streaming and retries |
| B. Move a waiting session in the middle of its operation | the successor repeats the operation from the decoded request; activity ids, partly sent stderr frames and the client's progress state must match; a new kind of session move | the old process ends when its last *running* build ends, not when the last *waited-for* build ends |
| C. A shared build queue in the store database | a build table, claims, and a protocol for a build that one process runs for a session of the other | also works across an HA takeover (Question 3, option C, in [](upgrade-handover.md)) |

A is a step towards B and C, not a detour: B still needs the successor to run what the old process queued, and C
replaces only the way a build reaches the successor.

## Design of A

**The successor builder.** At drain the old process adds one builder, `successor`. Its store is a daemon client of
the daemon socket (`unix_path`): the old process closed its listener, so the path reaches the successor. pynixd runs
as root, so the successor's `SO_PEERCRED` check gives the connection `Role.ADMIN`, which may send `BuildDerivation`
(op 36). Its `builds_into` is the served store, as for the local builder of relay mode: both processes serve the same
store, so an output the successor builds is valid for the old process at once.

**The successor's systems.** The successor names its feature matrix in the handshake, as every pynixd does
(`feature_matrix:` entries, `feature_matrix-proven`). The old process takes that matrix, on each new connection.
A successor that names nothing yet takes no build, and the drain is what it is today.

**Placement during a drain.** A build that the successor's matrix covers goes to the successor, and to no other
builder. A check or repair build (`here_only`) may go there too: both processes build into one store. A build that
the matrix does not cover stays with the old process's own builders, as today: a system that only a reverse builder
of the old process has is the example. The successor builder has no `build_limit` of the old process's: the
successor's scheduler places the build on its own stores, under its own limits. Only the old process's connection
pool bounds how many builds wait in the successor at once. So from the drain on, one scheduler counts every new
build that the successor can take.

The successor builder is the scheduler's, not a store of `ctx.stores`: no client of the old process reads from it,
no collector or substitution uses it, and nothing advertises it.

**The executor.** The old process runs the build through `Executor._build_remote` on the successor builder. The
input check (`query_valid_paths` on the successor) finds every input valid, and the pull of the outputs finds every
output valid in the served store, so neither copies a byte. The successor streams the build's log over op 36, and
the old process relays it to its subscribers as it relays any remote build's log.

The successor already did what a build into the served store does: it ran the post-build hook, wrote the log, signed
the outputs and recorded the build. So the executor treats a builder that builds into the served store
(`Builder.builds_into`) as it treats the local builder: no second hook, log, signature, observation or output
location, and no outputs left "on the builder".

**Options.** The build carries its client's `SetOptions` (`QueuedBuild.options`); the builder connection sends them
unchanged, as to the local builder. A builder gets `max-jobs = 1` in place of the client's value, and for the
successor that would turn a client's `--max-jobs 0` into a local build. The successor applies its own settings,
which is the point.

**No delegation.** The old process's connection does not name `pynixd-delegation`. If the successor already runs
the same derivation for a client of its own, op 36 joins that build. As a delegation it fails with
`DelegationLoopError`, and the build runs twice.

**Fallback.** If the successor closes the connection or is unreachable, the build fails retryable on the successor
builder (`reset_for_retry`), and the successor's id goes into `build.store_failures`. `hands_off` then answers no for
that build, and placement ranks the old process's own stores, as it does without a hand-over. A hand-over never
loses a build that it would not lose without this change.

A successor that answers op 36 with `InputRejected` found no store of its own for the build: its builders have not
come up yet, or its matrix named a system that it then lost. The successor store says `places_builds`, so
`found_no_place` (`execution.py`) counts that answer as a fault of the store, not of the derivation, and the build
falls back the same way. A machine fault (`machine_fault`) falls back as it does from any builder. Any other failed
result from the successor is the build's own, and the client gets it.

**Reverse builders.** The old process releases a reverse builder once no build runs there and no waiting build
needs the old process's own builders. A waiting build that the successor takes holds none.

**Recursion.** The successor never sends a build back: the old process has no listener, so no store of the
successor reaches it. op 36's delegation-loop check stays as it is.

## A hand-off that does not work

nixidae/nixidae#2379. On 2026-12-28 three old processes on dynhetz drained for 45, 78 and 146 minutes with builds that
never started. Their clients waited in silence. The cause was not the successor: the hand-off had its target within a
second. The old process's scheduler ran no pass, because its loop waited for a Mac builder to start.

Measured, the 27 drains of 2026-12-24 to 2026-12-28 on dynhetz: without those three, a drain took 15 s to 44 min, and
it ended when its last build ended, or up to 12 min later, while a client still used its session. So nothing is gained
from ending sessions, and a plain Nix client whose session ends fails its whole command. pynixd ends none.

Four rules, each for one way in which a build waits in an old process:

1. **A draining process does not wait for its own stores to start.** `drain` sets `stores_opened`: the target takes
   what those stores would have taken. Without a drain the event comes after 30 s at most (`STORES_OPEN_LIMIT`).
2. **Opening the hand-off is tried again while the drain lasts.** Before this, one failed first connection to the
   successor ended the hand-off for good, and every waiting build stayed with the old code. The wait between two tries
   doubles from 1 s to 30 s. Until one works, placement ranks the old process's own stores, as without a hand-over. A
   successor that dies later needs no rule: systemd ends the old process with it (`KillMode=control-group`).
3. **The old process asks for the successor's systems again.** It learns them from each new connection. A store of the
   successor that starts late, as a Mac does, adds a system that no connection has named yet. So while a build waits
   that the target does not take, the old process opens one connection every 10 s (`HAND_OFF_CHECK`). A build that
   failed on the successor does not count: it is not offered there again. And a drain stops the restart loops, so a
   build does not wait for a store here whose start failed beyond the store's `unreachable_wait` (600 s for a builder).
4. **A client hears that the old process is stuck.** While builds wait, the old process asks its scheduler for a pass.
   When none ends in 60 s (`HAND_OFF_LIMIT`), it logs `drain_scheduler_stuck`, and each waiting client reads that a new
   pynixd runs and that the command can be stopped and run again. The builds stay: a pass over many builds waits up to
   5 s for each silent store, and one took 75 s on 2026-12-28 (nixidae/nixidae#2337), so a limit that failed the builds
   would fail good ones.

## What A does not change

- **The drain ends when the last waited-for build ends**, as today: the session that waits for it is in the old
  process. A does not shorten the drain; option B would.
- **Running builds are still counted twice.** A build that ran at the switch counts in the old process only, and the
  successor may place another build on the same store. To fix it, the offer could carry the old process's running
  builds per store, and the successor could count them until the old process reports their end on the control
  socket. That is a separate step (step 4).
- **A takeover on Kubernetes** (two pods, one lease) is not a hand-over: the old pod is gone. That needs option C.

## Steps

1. A `tests.upgrade` phase, `queued`: build limit 1 on the local store; a long build runs and a second one waits;
   the switch; the waiting build starts in the successor (its cgroup, one builder start), its client gets the
   result, and the old process exits after the long build. It fails today: the waiting build starts in the old process.
2. The successor builder and the placement rule. Verify that no copy runs.
3. The fallback, with a phase where the successor refuses op 36.
4. Optional: the successor counts the old process's running builds.

## Decided (User, 2026-12-27)

1. A first. B or C later, if drains stay long in practice or for an HA takeover.
2. Step 4 waits until A has run on dynhetz.
3. Successor first: a build the successor's matrix covers goes there, a check or repair build included; any other
   build stays with the old process's own builders. Marking every own builder draining would lose check builds and
   builds for a system that only the old process's reverse builders have.
4. Two properties, not one successor case. **Builds into the served store** (`Builder.builds_here`) is the
   executor's: no second hook, log, signature, observation or output location, options unchanged, and the build
   starts at the builder's first build activity, not when op 36 is sent. The relay-mode local builder has it too.
   **Hand-off target** (`Scheduler.hand_off_to`, `stop_hand_off`) is placement's: a healthy target whose matrix
   covers a build, and which has not failed it, takes it before any ranking; any other build takes today's path.
   That is the fallback, so no "clear draining" step exists. A peer pynixd in a Kubernetes drain would have the
   second property alone; option C changes only the target's transport. A build that holds a slot but has not
   started yet (waits for a connection or sends inputs) goes back to the queue and to the target. A reverse builder
   is released once no build runs on it, nothing is held on it, and no waiting build needs it alone.
5. No cancel and reissue of running builds now. Under A the session stays in the old process, so a reissued build
   always answers later than the rest of its run. Each drain logs, for each running build, its elapsed and its
   expected seconds, and the actual seconds at its end. The decision waits for option B and those numbers.
