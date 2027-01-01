# Liveness: telling a dead builder from a slow build

Status: proposed 2026-12-15 (nixidae/nixidae#1901). Checked against the
code and the outage of 2026-12-28, and revised: nixidae/nixidae#2379. The
section [The check of 2026-12-28](#the-check-of-2026-12-28) says what
changed and in which order the parts ship. Built: the silence check of
nixidae/nixidae#1063, part C, part J's drain, and parts F, D, A, B, L, E, K, H and G. Nix 2.35.6 is the reference; Nix paths are
under `src/libstore/`.

## The problem

On shitbox, three attempts of one build went to dynhetz. The third hung for
37 minutes on SSH channels while the SSH connection itself stayed up: the
asyncssh keepalive (15 s × 4) kept passing, and six dirty connections were
thrown away when the client finally cancelled. Nothing in pynixd noticed
earlier, for three reasons:

- A build is unbounded on purpose. It can be silent for hours and still be
  right, so `read_timeout` covers only `_BOUNDED_READS` (`store/daemon.py`).
- The keepalive proves the connection, not the channel or the daemon behind
  it.
- The dynhetz store on shitbox has `monitor = false` and `probe = false`,
  so no other signal reached the scheduler.

A fixed timeout would kill long builds that are fine. pynixd needs a signal
that tells "the builder is gone" apart from "the build is long".

## What exists

- **Build history.** `build_observation` keeps one row per finished build:
  name, system, shape, store, `buildMs`, `cores` and the resource figures.
  `expected_build_ms_on(identity, store)` (`pynixd_store/instance_state.py`)
  takes the median of the newest `OBSERVATIONS_KEPT` rows, falling back from
  shape on that store, to shape on any store, to name and system. Placement
  already reads it.
- **Capability probes.** `store/probe.py` sends a random-hash
  `BasicDerivation` per system and feature, at registration. They prove what
  a store builds, once, not that it is still alive.
- **Circuit breaker.** `ScheduledStore.record_failure` / `cooldown_until`
  (`store/scheduled.py`): after `_CB_THRESHOLD` failures in a row the store
  cools down with exponential backoff, at most `_CB_MAX_COOLDOWN`.
- **Retry elsewhere.** `execution.run` catches retryable failures;
  `BuilderGone` and `StoreRefuses` set `elsewhere=True`.

## What queues a probe build

The probe has to measure the builder, not the builder's backlog.

**A plain nix-daemon.** The daemon forks once per connection
(`daemon.cc`). `ClientSettings::apply` (`daemon.cc:221`) assigns the
client's `maxBuildJobs` in that fork, and `Worker::getNrLocalBuilds` and
`waitForBuildSlot` (`build/worker.cc:185,254`) count only that fork's own
builds. A fresh connection therefore never waits for a slot, however busy
the machine is. What it can wait on:

- a free build user (`unix/build/derivation-builder.cc:372`);
- output path locks, which a probe with a random output path never shares;
- the SQLite write lock, which registering the output takes briefly.

`builtin:` derivations are exempt from the platform check
(`build/derivation-building-goal.cc:421`), not from the slot check (`:903`).
Making the probe `builtin:` would buy nothing.

**A pynixd remote.** pynixd's scheduler queues every build request it
receives, and may forward one to a store of its own. A probe sent there
measures the remote's queue, and possibly a third machine. dynhetz runs
pynixd, so this is the case in nixidae/nixidae#1901.

**SSH.** Each probe takes a channel, and `sshd` allows ten sessions by
default. `PROBE_CONCURRENCY` already holds back for this.

## The proposal

Parts 1 to 3 are not built. [The replay](#deadlines-from-history-the-replay-of-2027-01-01) of the
build history says why. Part 4 is built, as parts B and K below have it.

Four parts. Each produces facts and leaves decisions to a policy, so the
scheduler plugins planned later (decision models, work stealing) read the
same facts instead of replacing this code.

### 1. The liveness probe, recognised by its hash

A liveness probe is the system probe that `store/probe.py` already builds
(`PROBE_SYSTEM_SCRIPT`): no inputs, one `echo`, a random nonce in its
output path. It exercises everything a build needs: a new connection or
channel, the daemon, a build user, the sandbox, a store write.

**Identity is the derivation's content, not a flag.** A pynixd remote
recognises a probe by hashing the incoming derivation with the nonce and
the output path blanked out, then comparing that hash with the probe
template's. A name prefix or an environment marker would let any client
jump the queue with a real build. A content match cannot be abused that
way: whoever sends a matching derivation gets a one-line `echo`, which is
what makes skipping the queue safe in the first place.

On a pynixd remote, a recognised probe:

- skips admission, the queue and slot accounting;
- runs on the remote's own builder, or is answered by its own store write
  when it has no builder;
- is never forwarded: a probe of A must not depend on C.

**Negotiated in the handshake.** A pynixd remote advertises
`liveness-probe:<template hash>` beside its `feature_matrix:` entries. A
client sends liveness probes only to a store that advertised the matching
hash, or to a plain nix-daemon, which needs no bypass (above). Any other
store, such as an older pynixd or a template mismatch, gets the fallback:
open a new connection, complete the handshake, and do one bounded read
(`IsValidPath` of the probe output last built there). That proves the
daemon serves, though not that it builds.

**When probes run.** Only for a store with an attempt outstanding and no
completed operation in the last `liveness.interval` (default 120 s). Every
completed operation is already proof of life, so a busy store is never
probed, and an idle store is left to the resource monitor and the
registration probes. A probe gets `liveness.probe_timeout` (default 60 s).

The `probe` store option keeps its current meaning, capability probes at
registration. Liveness gets its own `liveness.enable`, on by default for
every store that builds. The shitbox case shows why the two must not share
a switch.

### 2. Build deadlines from history

The maintainer's formula, `avg_history_time × N × (cores on running builder / cores
on history builders)`, made concrete:

```
deadline = max(floor, N × p_high(history) × core_factor)
core_factor = max(1, history_cores / running_cores)
```

- **Grouping.** The existing fallback chain: shape on this store, shape on
  any store, name and system. Each row already carries `cores`, so rows are
  normalised per row before the quantile, not by an average of cores.
- **High quantile, not the mean.** A deadline is an upper bound. The
  largest of the kept rows (`OBSERVATIONS_KEPT`) is a better base than the
  median placement uses. A failed or OOM-killed attempt does not count as
  history.
- **Core ratio, one direction only.** The formula as written stretches the
  deadline when the running builder has *more* cores. Time scales with
  history cores divided by running cores, so the ratio is inverted here. It
  is also clamped at 1: fewer cores stretch the deadline, but more cores
  never shrink it, because builds rarely scale linearly and a deadline that
  is too short kills good work.
- **N** defaults to 3. `floor` defaults to 10 minutes, so short builds do
  not get deadlines inside connection jitter. Both are per-store settings
  (`liveness.deadline_factor`, `liveness.deadline_floor`).
- **No history: no deadline.** The periodic probe of part 1 still covers
  the store. Inventing a number for a build never seen is how long builds
  get killed.

The deadline covers the whole attempt on the remote: input transfer, build
and output fetch. Each phase gets its own term from the phase columns that
exist (`inputsMs`, `buildMs`, `pullMs`).

### 3. What a missed deadline does: check, then act

A missed deadline is a question, not a verdict.

1. **Probe the store** (part 1), at once.
2. **Probe fails** (timeout, refusal, connection failure): the store is
   gone. Cancel every attempt outstanding on it, call `record_failure`, and
   retry the builds elsewhere as `BuilderGone`.
3. **Probe passes**: the store is alive, so check this attempt.
   - Ask over a *new* connection whether the outputs are valid there
     (`QueryValidPaths`, a bounded read). If they are, the build finished
     and the attempt's own channel is wedged, the nixidae/nixidae#1901 shape. Cancel the
     channel, fetch the outputs, and count the build as a success.
   - On a pynixd remote, ask what it knows about the derivation: building,
     queued, or unknown, and when it last wrote log output (a small new
     operation). Unknown means the remote lost the build: cancel and retry.
   - Otherwise, extend the deadline once by the same amount, and log
     `attempt_overdue` with expected, elapsed and the store. A second miss
     cancels the attempt and retries elsewhere. The store is penalised for
     this identity only, not put into cooldown.

**Mechanics.** `execution.run` wraps each remote attempt in an anyio
`CancelScope` registered on the `ScheduledStore`. Cancelling the scope
raises `BuilderGone` on the attempt and discards its connection as dirty,
as cancellation already does. No new path for the retry is needed.

### 4. Deadlines on operations that are not builds

Requests are classified once, in a table beside `_BOUNDED_READS`. Each row
holds a request, its bound, and the reason for it.

| class | bound | requests |
| --- | --- | --- |
| lock-free read | `read_timeout` (300 s) | the current `_BOUNDED_READS`, plus `QueryRealisation` and `QueryValidDerivers` |
| stream the remote sends | silence (`_until_silent`) | today only `QueryValidPaths` with `substitute` (nixidae/nixidae#1074); add `NarFromPath`, whose remote writes the NAR as it reads it |
| write or lock holder | unbounded (nixidae/nixidae#768) | `BuildDerivation`, `BuildPaths*`, `AddToStoreNar`, `AddMultipleToStore`, `AddTempRoot`, `CollectGarbage`, `RegisterDrvOutput`, `AddSignatures` |

A write can rightly wait in silence behind the GC lock for as long as a
collection takes. What protects a write is part 3: the deadline of the
attempt that sent it, plus a probe of the store. Each request named above
is checked against the Nix source while this is implemented: a request
that can take a lock moves to the unbounded row.

## The facts this produces

Each event is a structured log record, and the same object goes to the
scheduler:

- `liveness_probe`: store, kind (`build` / `fallback`), outcome, latency;
- `attempt_overdue`: build, store, expected, elapsed, the history source;
- `attempt_verdict`: `store_gone` / `channel_wedged` / `lost` /
  `extended` / `cancelled`.

The default policy is part 3. A later policy (a typed decision model, an
LLM planner, work stealing) gets the same inputs and may decide otherwise:
for example, start a second copy of an overdue build on an idle store and
keep whichever finishes first, instead of waiting out the extension. The
liveness code does not change for that. Only the policy that reads its
facts does.

## Verification

- **Unit:** the deadline function, from rows to seconds or none, covering
  the core ratio, the floor, no history, and failed rows excluded. Also the
  probe template hash: stable across nonces, different for any other
  derivation.
- **vivarium, a plain-Nix remote:** fill every slot with `sleep` builds,
  then measure the probe's latency. It must not wait for a slot.
- **vivarium, a pynixd remote:** the same with its queue full. The probe
  skips the queue, and a near-probe derivation (one extra attribute) does
  not.
- **vivarium, a frozen remote:** SIGSTOP the remote daemon, or `cut` its
  segment, while an attempt with history runs. The build is retried
  elsewhere within deadline plus probe timeout, and the store cools down.
- **vivarium, a wedged channel:** stall one channel while the connection
  lives, the nixidae/nixidae#1901 shape. The outputs are fetched over a new connection,
  and the attempt counts as a success.

## Decided (the maintainer, 2026-12-22)

1. The core ratio is inverted and clamped at 1, as above.
2. The defaults stand: N = 3, floor 10 min, `liveness.interval` 120 s,
   probe timeout 60 s.
3. The "what do you know about this derivation" operation comes later. The
   first version relies on the output check over a new connection.

The replay of 2027-01-01 below changed this: parts 1 to 3 are not built. A store that refuses connections is a separate case,
done: a build waits for it up to the store's `unreachable_wait`, and does
not count the refusals as attempts (nixidae/nixidae#1901,
`tests.builder-takeover`).

## The check of 2026-12-28

nixidae/nixidae#2379. This section changes the proposal above where they
disagree. It was reviewed twice, for faults and for a simpler way; the
findings and what became of them are on the issue. Decision 3 above, "the
question about a derivation comes later", is replaced by part A: the remote
proves on the build's own session that it still holds the build.

### What happened

A GitHub runner's pynixd sent builds to dynhetz over `ssh-ng`, to pynixd's
own SSH listener. The evidence is the runner's journal (job 161797909591 of
run 52314908718) and dynhetz's journal.

1. 15:34:15 UTC: three `QueryValidPaths` requests to dynhetz end at the
   300 s silence limit (`builder_substitution_failed` at 15.12, 15.60 and
   16.31 s), and a fourth at 24.53 s.
2. 15:34:16.2 to 15:34:26.5: the runner sends four `BuildDerivation`
   requests to the same store (the start times follow from `op_s` in
   step 3).
3. 15:45:15: `upstream_silent` for all four, at 650 to 660 s. It only logs.
4. 15:48:17: dynhetz hands over to a new process. The old one drains, with
   a limit of 86,400 s. Its scheduler loop waits for `stores_opened`
   (`scheduler.py:810`), which never comes (nixidae/nixidae#2377). So its
   hand-off to the new process never runs, and the four builds stay queued
   in the old process.
5. Until 17:17, when GitHub ends the job: no `builder_gone`. The silence
   check of `_while_the_builder_answers` (`builders.py:663`) runs every
   600 s, about ten times. A check that fails, or does not end in 60 s,
   logs `builder_gone`. So each of the ten handshakes passed.
6. The old process answered all of them, also after 15:48. The runner keeps
   one SSH transport (`ensure_ssh`), and a check opens a new channel on it
   (`answer_handshake`, `store/daemon.py:336`). `drain` closes only the SSH
   acceptor (`instance.py:938`), and `ssh_server.py` takes new channels on
   an established connection while it drains.

So the proof that this proposal asked for is in the logs: **a fresh
handshake passes for a pynixd that hangs**, also while it drains. A
handshake proves that a process serves new sessions. It says nothing about
the build on the old session.

A new session can also reach a newer process than the one that holds the
build: after a new SSH dial, through `SSHSocketStore`, which tunnels to the
remote's Unix socket (`ssh.py:755-770`), or over a Unix socket. Several old
processes can drain at once (three on dynhetz on 2026-12-28). So the design
asks nothing over a new session. The session that carries the build is the
one that reaches the process that holds it.

### What the check found

| | Finding | Part |
| --- | --- | --- |
| 1 | The fresh handshake cannot see a build that the remote lost or that waits for ever there | A, J |
| 2 | A new session can reach a newer process than the one that holds the build | A |
| 3 | A draining process keeps the builds it did not hand off, up to 86,400 s; the hand-off needs a scheduler loop that may never start | J |
| 4 | Most steps of a new connection have no limit | C |
| 5 | A read that ends at its silence limit does not count against the store | D |
| 6 | `OutputHolds` holds one lock for every store over calls to a builder (gc, `output_holds.py:74`) | E |
| 7 | A probe that raises or is cancelled never sets its event (nixidae/nixidae#2388); it takes a place in the pool before it reads `probe = false`; a reconnect resets the store's failures after a probe that may be only a handshake | F |
| 8 | A health sample sent again at a new session looks like proof of life (n-1544) | G |
| 9 | `QueryActiveBuilds` (op 48) lists build processes, not queued, forwarded or finished builds. It does not serve | A |
| 10 | Writes to a remote store have no limit, and they hold a place in the pool (`daemon.py:451`) | K |
| 11 | Extra sessions outside the pool count against `sshd`'s `MaxSessions` (10); a refused channel closes the whole transport (`ssh.py:580-626`) | A, L |
| 12 | The last-resort rule holds only for stores with their own pods (`own_pods`, n-1544) | H: it stays so |

### Part A: the remote beats on the build's session

**existed:** `_OutputClock.send` (`builders.py`) sets `last_output_at` for
every log message from the builder, and the silence check read it. The
pynixd operations advertise their class names as features in the handshake
(`get_extension_features`, `proxy.py:578`). `QueryActiveBuilds` and
`PynixdState` (op 111, `state.py:143`) answer questions over a new
session, which finding 2 rules out.

**The beat.** Every pynixd names the feature `pynixd-build-beat-1` in the
handshake, as it names its other features. A client that named it gets, on
each `BuildDerivation` and `BuildWithTerms`, a beat at once and then one
every `BEAT_INTERVAL` (60 s), until the handler of that request has its
answer. A client that did not name it, such as Nix, gets none.

A beat is a log message: a result on the activity `BEAT_ACTIVITY`, which no
daemon ever starts. The decoder of the log stream (`WireLogs.from_reader`)
drops it, and the connection keeps its time (`Connection.beat_at`). So a
beat never reaches a log sink, and never a Nix client behind a pynixd that
passes a daemon's log on: such a client aborts on a result of an activity
that it never saw start.

A beat is not output of the build. `QueuedBuild.last_output_at` does not
move: a holder's `max-silent-time` reads it (`limit_reached`), and a beat
that moved it would turn that limit off. The silence check reads the time of
the last byte on the build's connection (`NixReader.last_read_at`).

**The rule.** The beat runs in a task group around the handler's work, never
on a timer of the session. So it stops when the handler ends, the process
dies or its loop stalls. It does not stop when the build waits for ever
inside the remote; the remote's own placement ends most of those waits
([](builder-platforms.md), "Wait bound", names the others). The handler writes an
error of the session only after the beat has ended: nothing may follow it in
the log stream. A test holds the rule: a session whose handler has ended
goes silent.

The beat goes to the session's own client, without a wait for that client
(`ClientConn.post`). It never goes into the build's log, which other clients
read.

The beat proves that the handler that waits for the build lives, not that the
build moves. A queued build that beats for ever is the remote's own to end; a running one
is parts 1 to 3's (deadlines from history).

**What the client does.** The limit of 180 s holds for a request once its
first beat has come. Before it, and for a builder that names no beat, the
silence check waits 600 s, as before.

| silence on the build's connection | the client |
| --- | --- |
| less than `3 × BEAT_INTERVAL` (180 s) after a first beat, or 600 s with none | waits |
| that long | the output check of part B |
| all outputs are there | takes them |
| the store opens no new session in time (`SILENT_BUILD_ANSWER`) | `BuilderGone`: the build goes to another store. The new connection counted the failure (part D) |
| the store opens one, and does not name every output, or does not say in time; it named the beat | `BuildLost`: one failed attempt. An untried store comes first, and this one may get the build again: it can be the only one that builds it |
| the same, and it named no beat | waits again: silence proves nothing about such a build, and a question can wait for a collection there |

A lost build counts nothing against the store. The new session that the
check opened proved that the store works, and it cleared the count of
failed connections, so a count here would never add up.

**One question at a time.** Builds that started together fall silent
together, and `sshd` allows ten sessions. So one build at a time asks a store. A
store that takes no session answers with that for every build that waits its
turn.

**The client's own stall.** When this process stands still, its beats wait
unread, and that looks like silence. So a check that wakes more than 5 s
late starts the count again, and after the output check the time of the last
byte is read once more: when a byte came meanwhile, the build stays.

**The builder's own stall.** A builder that wakes from one can answer the new
session before its beat leaves. So a lost build waits 2 s more (`_GRACE`) for
a byte.

This adds no session to the remote while the build runs, so finding 11
does not grow; the output check is one session, in place of the handshake.
A build from a plain Nix client gets no beat, and nothing changes for it.
`upstream_silent` and `silent_s` of `pynixd state` stay below 60 s on a
connection with the beat, so they no longer show a build that waits for ever
inside the remote. The remote's own `pynixd state` does.

**What ends each wait of part A.**

| wait | ends when the other side answers | is cancelled, dies or raises | never answers | restarts |
| --- | --- | --- | --- | --- |
| the client's wait for the build | the answer | the session's error | 180 s of silence (600 s before the first beat), then the output check: at most 130 s for the session and 60 s for the questions, after those of the builds before it. The close of the old session waits 10 s at most | the session ends with the process: an error, as today |
| the remote's beat | the build's answer | ends with the handler; the client then hears silence | - (it waits for no client) | - |

### Part B: the output check

One new connection outside the pools, under part C's limit, and then at most
`OUTPUT_CHECK_ANSWER` (60 s) for all its questions:

1. The output paths: the derivation's own, and for a floating
   content-addressed output the one that `QueryRealisation` names. An output
   with neither path ends the check: not all there.
2. A temporary root on each. Before the question, so no collection takes a
   path between the two (`has_the_result` has the same order).
3. `QueryValidPaths`. All valid: the build ended there and its answer never
   came (nixidae/nixidae#1901).

Then the client ends the old session and goes on as after an answer. The new
connection stays open until the pull has ended, because its roots go with
it. The result names each output with its path. It is `ALREADY_VALID` and not `BUILT`: nothing says who made the
outputs, how long it took, or what it used. So no estimate learns from it,
and an output that pynixd does not answer for stays so
(`Executor._made_again`).

The outputs prove nothing, and are not asked for, with:

- a build mode other than normal: a `--check` build has valid outputs from
  the start;
- an impure derivation: its outputs have no name to ask for;
- a post-build hook that runs on the builder now (an activity
  `POST_BUILD_HOOK` is open): the outputs are valid while it uploads them,
  and the end of the session would end the hook. After `HOOK_PATIENCE`
  (3600 s) of silence they count all the same: the end of the hook can be what
  got lost.

The rest of the table holds for these builds too: a stopped beat loses them.

Outputs that were found come here at once. They never stay on the builder
([](deferred-outputs.md)), whose session lost an answer. A pull of them that
fails is `BuildLost`. After a real answer it fails the build (issue #12).
The pull takes its connection before the build's own goes back, as after an
answer: later it would wait for a place in the pool, which hung requests can
hold for ever. Part K ends a pull that falls silent.

Nix registers the outputs before the post-build hook, so a build whose hook
failed, and whose answer got lost, is taken for a success. A second request
for it would get the same answer.

### Part C: one limit for a new connection

The table is the code on 2026-12-28. Paths are under `pynixd/`. "Place" is
the place in the store's pool (`store/pool.py:379`, `_take_slot`).

| step | limit today | starts | with this page |
| --- | --- | --- | --- |
| wait for a place | none (`pool.py:448`); a bounded read's 300 s covers it | - | bounded by what the holders do: part K |
| queue for the SSH dial (`ssh_lock`, backoff up to 60 s, `ssh.py:453-464`) | none | after the place | outside the limit |
| SSH dial and login | `connect_timeout`, 60 s for a builder, 10 s for a substituter, or `ConnectTimeout` from `ssh_config` | after the place | unchanged |
| Unix socket connect (`unix_socket.py:115`) | none | after the place | inside the limit |
| SSH channel open, exec (`ssh.py:698`, `:763`, `reverse.py:137`) | none; SSH keepalive 15 s × 4 ends a dead transport | after the place | inside the limit; the channel is closed |
| Nix handshake and its `STDERR_LAST` (`connection.py:485-537`) | none | after the place | inside the limit |
| `setOptions` (`connection.py:356`) | none | after the place | the limit of the request it comes with |
| a bounded read (`_BOUNDED_READS`, `daemon.py:78`) | 300 s in all (`read_timeout`) | before the place | unchanged; part D |
| `QueryValidPaths` that substitutes | 300 s of silence | after the place | unchanged; part D |
| `BuildDerivation` | silence: 180 s after a first beat, 600 s with none; then the output check, 130 s for its session (`SILENT_BUILD_ANSWER`, `builders.py`) and 60 s for its questions | after the build connection | parts A, B |
| writes, NAR streams, `add_temp_roots` (`daemon.py:451`, `execution.py:676`) | none | after the place | 300 s of silence, then the cut or a question: part K |
| `OutputHolds.hold` (`output_holds.py`) | `HOLD_LIMIT`, 300 s in all | outside the pools | part E |
| `DaemonStore.probe` (`daemon.py:530-587`) | none | it takes a place first | part F |
| health stream connect (`monitor.py:259`) | none | outside the pools | inside the limit |
| the agent's launch (`_run_agent`, `ssh.py`) | none | outside the pools | `LAUNCH_LIMIT`, 120 s (`agent.py`): 60 s for the probe that names the system, 60 s for the upload and the command. Then the builder is polled over SFTP, whose first sample has 60 s (`monitor.py`); without one the builder is unmonitored and ranks last |
| health stream samples | 3 intervals of silence (6 s) | - | part G |
| `upstream_silent` (`instance.py:1408`) | logs at 600 s, nothing else | - | unchanged: a log line |

**The limit.** `HANDSHAKE_TIMEOUT`, 60 s, counted from the end of the login
(SSH) or from the start of the connect (a socket), to the end of the Nix
handshake. The dial and login keep their own limit as today. The queue for
the dial and its backoff stay outside, so a caller that waited in line
still gets its full 60 s. This is the same 60 s as gc's row in waits.md, "a new
connection, 60 s". A store's start, limited to `STORE_START_LIMIT` (120 s),
always holds one dial and one handshake: when `connect_timeout` is above
60 s, the start's limit grows by the difference (`start_limit`,
`store_start.py`).

The limit is a cancel, not `anyio.fail_after`: its `TimeoutError` is an
`OSError`, and an SSH store closes the whole transport, with every build on
it, for an `OSError` on a channel (`_open_once`). So only the channel
closes. The clock starts in `_open_once`, after `ensure_ssh` returns.

A connection that misses the limit is closed with its SSH channel, also when
the channel opens later (part L). A remote that confirms the channel and
then never answers the `exec` request keeps that one channel until the
transport ends: asyncssh gives pynixd nothing to close before the answer.
The failure is `StoreUnreachable`: a build waits for the store up to
`unreachable_wait`, and the start's restart loop tries again. This lets the
community Mac builder back on: it logs in, and then each command hangs.

Part D counts a missed handshake against the store.

### Part D: a silent read counts against the store

A bounded read that ends at its limit calls `record_silence`, under three
conditions. Its request had a connection, so a wait for a place in a full
pool does not count. Nothing was read from the store after the request
started. And at most one such failure counts per store in each read-limit
window, so one stall of this process's loop, which ends several reads at
once, counts once.

A failure from silence is cleared only by a bounded read that completes
(`record_answer`), not by a reconnect or a handshake (part F). So a store has
two counts and two cooldowns, and is healthy when neither runs. With
`_CB_THRESHOLD` (3) in a row the store cools down, first for 30 s. Its value on
2026-12-28 was small: part D is a fault fix, not the cure of that case.

A build waits for a store in cooldown up to `unreachable_wait`, and then only a
reconnect that failed ends its wait. A reconnect that leaves the store in the
cooldown for silence counts as such (`reach_failed_at`).

Each failure of a connection counts once. `DaemonStore._create_conn_with_counter`
counts whether a new connection finished its handshake, for every path that
opens one:

| what fails | a build | a transfer request | a hold, the silence check, a reconnect |
| --- | --- | --- | --- |
| the SSH dial or login, or a refused socket | 1 | 1 | 1 |
| the handshake, at its limit too (part C) | 1 | 1 | 1 |
| the connection, during a request | none: a failed attempt of the build | 1 (`DaemonStore.call`) | - |
| a bounded read, with nothing from the store | - | 1 silence in each read-limit window | - |
| a cut (part K) | none: a failed attempt | 1 for a `DaemonStore.call`, as any connection that breaks; for a download 1 silence in each read-limit window; none for an upload | - |
| the question before a cut (part K) | 1, as any new connection that fails | the same | the same |

The successor of a hand-over has no cooldown (`SuccessorStore.is_healthy`): the
builds that only it can do would fail, and each build that cannot reach it passes
it by.

A finished handshake clears the count of connections. The login alone does not:
a builder that logs in and then answers no command never works. The health
stream opens its own connection (`monitor.py`) and counts nothing; its silence
is part G's.

### Part E: holding outputs on a builder

gc's finding. A build whose outputs stay on its builder asks the builder to
root them (`OutputHolds.hold`), and the end of each request takes that
request out of the holds of every store (`release`). On 2026-12-28 one lock
covered both, and `hold` waited for the builder under it with no limit. One
builder that stopped answering stopped the end of every request that had a
build, on every store, also with no output on that builder.

**The locks.** Each store has its own lock, and only `hold` takes it: two
builds that end on one store at once share its one connection. `release`
takes no lock. It changes the records in one step of the event loop, and then
closes what no request needs.

**The limit.** A build has 300 s in all to leave its outputs on its builder
(`HOLD_LIMIT`, `builders.py`): the question what their closure is, its turn at
the store's connection, a new connection when there is none, and the roots. A
root on a builder may wait for a collection there, and that is right, but this
wait has another way out: the run pulls the outputs, as it does without a
hold. One number for all of it, because a build that waits its turn behind a
silent one must not add its own 300 s to that one's, and because the question
about the closure has no limit of its own from a builder that runs pynixd.

The build keeps its place on the builder during that time, and during the
start of the pull after it. So a builder whose collection takes longer than
300 s takes fewer new builds until it ends.

**A failure costs only what it must.** There are three kinds:

| what happened to the connection | its roots | what `hold` does |
| --- | --- | --- |
| the daemon refused the roots with an error | all still hold | keeps the connection; this hold fails |
| it broke, as an idle channel whose builder restarted | all are gone, for every request | opens another one, roots the paths of every request there, and asks which of them are still valid; this hold goes on when its own are |
| the limit or a cancel cut the request | they hold while the builder's worker lives, but the connection takes no other request | keeps it open and sends nothing more there; this hold fails. The next hold opens another one, does the same there, and then closes this one |

Nothing watches an idle connection, so only the next hold on that store sees
that it broke. Until then the outputs have no root, and a collection on the
builder may take them, or the builder may power itself off
(`nix/installer/idle_guard.py` counts the sessions that hold roots). The build
that needs them then fails with `TRANSIENT_FAILURE`, as in
[](deferred-outputs.md), step 4.

Each new connection asks which of the outputs are still valid: a root on a path
that is gone succeeds.

A second connection next to one that was cut takes one more of `sshd`'s
sessions. When there is none, it opens on another SSH connection (part L).

A new connection that fails is closed, and the store's records stay as they
are: the requests of earlier holds still need the machine, so the provisioner
must not end it (`holding`).

**A release during a hold.** Nothing releases a request again after its end, so
one that `hold` records after its release would stay for ever, and the
provisioner would never end the machine. `hold` therefore reads who holds the
build after its last wait (`QueuedBuild.holders`, which the queue changes
before it calls `release`), not at its start. And a release that leaves a
store with no request closes nothing while a hold runs there: that hold closes
the connection when it ends and no request needs it.

**A client that comes during the hold.** The build reads whether a goal needs
the outputs here when it ends, and then it waits, now for up to 300 s. So it
reads that again after the hold, and pulls when a client came that does, or
when no request is left that the hold would be for. The requests stay in the hold
then, because other builds of theirs may need it. So a rented machine can stay
until they end, for outputs that are here already.

One can also come after that and before the build's answer. A request of the
goals joins the hold (`join`), or the end of the first request would drop the
output that this one is about to be given. A `BuildDerivation` of a client has
no goal that pulls, so its handler does it (`_brought_here`), with a claim of
its own on the hold until it has them (`claim_held`). Before, it answered
"built" for an output that the client could not read.

**The close** gets 1 s for all stores of one release together
(`CLOSE_LIMIT`). A hold's connection has nothing to say at its end: the wait is
only for bytes that a silent builder does not read, and the close is asked for
in either case. The builder drops the roots when it sees that close. An SSH
channel to a builder that reads nothing stays until its transport ends.

**The question before the hold.** `_leave_on_builder` asks the builder for the
closure of the outputs first. A failure of that question ended a build that had
succeeded. Now it costs the pull, as a failed hold does.

| wait of part E | ends when the builder answers | is cancelled, dies or raises | never answers | restarts |
| --- | --- | --- | --- | --- |
| the end of a request | it waits for no answer | - | 1 s for the closes | - |
| a build, for its hold | rooted, or refused: the pull | the pull | 300 s, then the pull | another connection, with every path of the store |
| a build, for its turn | the turn before it ends | the same | its own 300 s, which run at the same time | the same |

The pull after a failed hold roots the outputs again (`_hold_outputs`), in the
build's place on the builder. Part K watches it.

### Part F: a probe always ends, and a reconnect proves the store

nixidae/nixidae#2388, with the fault review's findings S1, S2 and M6.

- Each probe is a `ProbeAttempt` (`store/scheduled.py`) with its own state,
  end event and failure, and it always ends. A waiter reads the attempt it
  waited for, not the store's current one: `_do_reconnect` puts a new one in
  its place. When the store failed the attempt, each waiter raises
  `StoreUnreachable` instead of going on with no feature matrix, and the next
  caller starts a new attempt.
- An attempt whose asker was cancelled says nothing about the store, so its
  waiters try themselves. A reconnect ends the attempt that runs, and its
  asker and its waiters go on to the reconnect's attempt.
- Each probe starts with `answer_handshake`, outside the pools and under part
  C's limit: calls that hang can hold every place in a pool, and the reconnect
  then never ended. A store with `probe = false` is `PROBED` after that
  handshake. A store with no matrix in the settings takes the one that the
  handshake names, and needs no probe builds then. A reconnect takes what the
  store names then, because a build for a system that a peer lost fails there.
  Any other handshake only adds: a pynixd that has just started names less
  until its own stores are up.
- The probe builds of a reconnect run under `STORE_START_LIMIT`, as at the
  start (nixidae/nixidae#2377).
- A reconnect does not clear a failure from silence (part D).

### Part G: a sample proves life only when it is new

On a new health stream, a builder sent the last sample of its monitor at
once, whatever its age. When that monitor hangs, central finds the stream silent after
three intervals and opens a new one. The old sample then counted as a sign of
life: the store took builds again, and the clock of part H started again. A rented
builder under load fell silent again within 13 to 49 s (2026-12-24). That
fits this cause, and does not prove it.

Now the builder sends its last sample only when it is younger than the interval
that central asked for. Else central waits for the next one, which a
builder that lives takes within an interval.

Refused: a boot id and a sequence number in each sample, for central to compare.
A stream keeps its order, so the last sample at the start of a stream
is the one way for an old sample to come. An old builder still sends it.

### Part H: why no builder takes a build, and since when

**The faults.**

- A build whose only builders are silent, or have no connection, waits, and its
  client reads nothing. `pynixd state` says `no_store`, and not which builder or
  since when.
- Nothing can tell "nobody has been able to take this build for 10 minutes" from
  "the queue is long".
- The clock that lets a build pod take a build (`last_resort_from`) runs on when a
  builder has memory again and is only full. After 10 minutes the whole queue of
  a busy node goes to pods, and those take the memory of the node's other pods.
- That clock runs for memory alone. A build whose node builders are all silent or
  short of disk waits for ever beside pods that could take it.
- Nothing wakes the scheduler when that clock ends.

**exists:** `pending_reason` (`state.py`), one word per build; `ExcludedStore`
(`allocator.py`), the reason of each store that the ranking left out;
`unreachable_since` (`build_queue.py`), whose end *fails* a store for a build. It
stays apart: the clocks here never fail a store.

**Measured** in the placement trace of dynhetz, 24 to 31 December: 232,033 builds
placed. The longest waits, by the reason the pass gave:

| the build waited because | builds over 60 s | over 600 s |
| --- | --- | --- |
| each candidate was full | 1,176 | 55, the longest 2,364 s |
| no store could take it | 76 | 17, the longest 1,910 s |

- The 55 were right to wait. So a full builder never starts a clock.
- The 17 could run on a machine of a pool alone. Five got one, after up to 1,910 s;
  the trace shows no end for the other 12. So a long wait for a rented machine is no
  sign that something is wrong, and it starts no clock here.
- One builder fell silent in the seven days while a build waited, and none was
  short of disk. The rules for those two are small for that reason.

**The answer for one builder.** `blocked_by` (`blocked.py`) says it in each pass for
each *capable* builder: one that the build may use, that has its system and features,
that did not fail it too often, and that is not leaving. The local store counts when
the client allows it, and alone for a check or a repair. (Those start on a short disk too:
they have no other place.) The first row that holds
counts.

| the builder | word |
| --- | --- |
| is in cooldown | `unreachable` |
| its first start still runs, or its last start failed. Said only when no other builder has the build in its ranking | `starting` |
| is on a node that takes no pods | `cordoned` |
| dialled in, and sent no health sample in time | `silent` |
| has too little disk | `disk` |
| has under 256 MiB for all its builds (`leaves_builds_nothing`) | `memory` |
| anything else: it can start the build, is full, is under `min_schedule_score`, is claimed or kept by another build | none |

- A limit that pynixd lowered because its *own* builds use the memory is "full": the
  end of a build raises it. Only the memory that others took is `memory`.
- A builder that pynixd dials is never `silent`: its monitor logs a failed sample and
  keeps the last figures. When it stops answering, its connections fail and it goes
  into cooldown.

**Two clocks, one place that writes them.** Both live on the build. The pass that
looks at the build writes them, before the ranking reads one of them.

| | `no_candidate_since` | `last_resort_from` |
| --- | --- | --- |
| asks | would the ranking give the build to any builder, once it has room? | the same, of the builders that are no last resort |
| starts | the first pass in which the answer is no | the same; the clock names the time 600 s later (`ROOM_WAIT`) |
| a builder changes from one reason to another | runs on | runs on |
| a builder is full, or could start the build | cleared | cleared |
| a build pod takes the build | cleared | runs on: a build that outgrew its pod gets a larger one at once |
| a hand-off takes the build, or is full | cleared | cleared |
| a pool may rent a machine for the build | cleared | runs on |
| read by | the client's text, `pynixd state` | the ranking: a build pod may then take the build |

An idle last resort that the ranking holds back is no answer "yes".

**When a build pod may take the build.**

- At once, when each builder that is no last resort is `unreachable`, `cordoned`, `starting`, or
  has a disk that no build fits. The ranking counts those as absent. The last one is new:
  such a build failed, beside a pod that could take it.
- After 600 s, when each of the others is `silent`, `disk` or `memory`, in any mix.
- **One limit, also for silence.** The first design had 60 s for it. But a builder that
  dies closes its link after about 70 s (`macbook` on dynhetz, five times on 31
  December) and then leaves. One that is silent for longer holds its link, and is most
  likely busy: after 60 s its queue would go to pods.
- One limit also covers a stall of central's own loop. After a stall all builders look
  silent, for some seconds. Only a build that no builder could take for 10 minutes
  before it goes to a pod then.
- While the time lies ahead, it sets `next_wake`. In the past it sets none, so the
  loop does not spin. The wait after a kill for memory (`takes_after_kill`) sets it
  too. Nothing did, and with no sample from any builder no pass ran at its end.
- **Only build pods.** A borrowed machine (`last_resort` with no `own_pods`) takes
  only what no other store can build (nixidae/nixidae#1018): load and disk do not
  count, and neither does silence. This replaces finding 12's "borrowed ones too".

**What the client reads.** The texts for disk, for a start and for a node stay. With
none of those, and no pool to rent from, a build with a silent or unreachable builder
reads `waits for store 'macbook', which does not answer`: one text for both reasons, so a
builder that goes from one to the other prints one line. `pynixd state` gets two
fields for each build that waits: `blocked_by`, the word of each blocked builder,
and `no_candidate_s`.

**What ends each wait.**

| wait | ends when the builder is well | leaves | never comes back | central restarts |
| --- | --- | --- | --- | --- |
| a build beside blocked builders and a build pod | the next pass, which the builder's sample triggers | the pod takes it at once | 600 s: the pod takes it | the client sends it again. Until a builder dials in, pods take it at once |
| the same with no pod | as above | fails when none is declared or seen lately, as now | `unreachable_wait` for a lost connection, when no other builder may still register and no pool may rent one. Else no limit, as now: the client reads why. The same for a client that is a pynixd (part J) | as above |

**Known limits.**

- A builder that has left is not capable, so pods take its queue at once, and
  `blocked_by` does not name it. The same after a restart of central. That is as before
  this part. A word for "away" would need the list of the builders that central
  remembers (`ComingBuilders`), and a wait for them.
- With `max-jobs 0`, a local store that could do the build still holds back a last
  resort beside it, as `rank_stores` does not read the client's `max-jobs`. A build pod
  takes the build after the 600 s. Before, it never did. A borrowed machine never does.
- A builder under `min_schedule_score` counts as full, so while one is there, no pod takes
  the build. The setting is off by default.

**Not in this part.** What happens after a builder is lost is the table "When a
builder is lost" in [](builder-jobs-to-node-builders.md). This page names the row: part
A's silence with no valid outputs is "the builder no longer has this build".

### Part I: a cache question while a cache starts (not built)

nixidae/nixidae#2377 answers a cache question without the caches that
still start, after 30 s. Over HTTP, a `.narinfo` of a path that nobody has
gets 404 even when a starting cache could have it (`handle_upstream_narinfo`).
A Nix client keeps that 404 for `narinfo-cache-negative-ttl`, 3600 s.

The plan was a longer wait for such a question, with one limit for all of them. That case did
not occur: dynhetz started pynixd 27 times from the evening of 28 December
to 31 December, and every store was open after 0.6 to 5.6 s. The outage of
28 December came from an SSH builder, and those no longer hold a cache question.

Build it when `stores_opened_without` names a cache. The limit can then be 120 s: Nix
gives a silent answer 300 s (`stalled-download-timeout`, as
`CURLOPT_LOW_SPEED_TIME` in `filetransfer.cc`), and asks up to 5 times.

### Part J: the remote ends the waits it cannot end otherwise

A build that waits for ever inside the remote keeps beating (part A).

- **The drain.** A build that has not started goes to the successor, and what
  can keep it from there has a limit or is told to the client.
  [](handover-queue.md), "A hand-off that does not work", has the design and
  the measurement. A running build keeps the 86,400 s drain limit: it has a
  build process, or a store with part A's beat. A draining process that takes
  a new build over a kept SSH transport hands it on the same way.
- **No place for too long: not built.** The plan was that a remote gives a queued build
  back after 600 s with no candidate (`remote_queue_limit`), and the client pynixd
  places it on another store. That case did not occur. From 24 to 31 December, dynhetz
  sent 20,302 builds to sg1. 13 of them waited there for more than 60 s with no
  candidate, 6 of those for more than 600 s, and the longest for 15,658 s. Every one had already
  failed on the builders that sg1 had then. The 6 had failed on dynhetz before, so no store
  was left to try. The 2 that dynhetz had not tried waited less than 240 s. So the limit
  would have helped none.

  The 13 waited for a builder that might still come. nixidae/nixidae#2343 ended most such waits on
  28 December. [](builder-platforms.md), "Wait bound", ends more, and names those that are left. The other
  long times of a build on sg1 are copies of inputs and outputs, and builders that are full.

  Build it when a build waits on a remote for more than 600 s with no candidate
  while a store of the client that did not try it has room. The `wait` spans of the remote
  show it (`pynixd.reason` "no store is a candidate now"). A wait that never ended has no
  span. Then let the client decide, not the remote: the beat (part A), which has no
  content today, tells it `no_candidate_s`, and only a client with such a store takes its request back. So a
  build with no other store waits on, and a build that a plain Nix client shares does not
  fail.

**What ends each wait of part J.**

| wait | ends when the other side answers | is cancelled, dies or raises | never answers | restarts |
| --- | --- | --- | --- | --- |
| the hand-off of queued builds | the successor takes them | opening it is tried again, after 1 s to 30 s, while the drain lasts; this process's own stores take builds until then | each step of a new connection has part C's limit; then as "dies" | the next try reaches the new process |
| a store of a draining process whose start failed | - | no restart | the store's `unreachable_wait`: the build fails with the store's error | - |
| the placement of a waiting build in a draining process | the pass ends | the next question, 10 s later, runs another | after 60 s the log and the client say so; the build stays | - |
| a running build in a draining process | the build ends | the session ends with it | 86,400 s, the drain limit | - |
| a build with no place on the remote | a place | - | no limit: `remote_queue_limit` is not built | the client sends it again |

### Part K: a silent connection ends, or its store is asked

A copy, a write or a root on another store waits for that store with no limit.
It holds a place in the store's pool. A store that stops answering, on a
connection that stays open, so takes the places one by one, and then every
request to that store waits.

**Silence does not say the same for each.** Nix takes the root and the path's
lock before it reads the first byte of an upload (`LocalStore::addToStore`,
`local-store.cc:1088-1092`), and `AddMultipleToStore` does that again for each
path in the middle of its stream. So an upload whose store reads nothing can
wait for a build or a collection there, and that is right. A download waits for
no lock once its answer began.

| the exchange | after 300 s with no progress |
| --- | --- |
| a download: a NAR, a manifest or the files of a delta | the connection is cut |
| everything else: an upload, a root, a collection, a build that a request sends on, a read that `_BOUNDED_READS` leaves out | the store is asked for a new session (`answer_handshake`). It answers: the wait goes on, and it is asked again after 300 s more. It does not, in 130 s: the connection is cut |

**One place.** Each store has one watch (`SilenceWatch`, `store/silence.py`),
which looks at the connections of its pools ten times in each 300 s. A
connection that is cut looks to its user like one that broke, and each user has
that case already. So no caller has a new case, and none can be forgotten. A
limit in each caller was the other way: ten places in six files, some of them
generators, which can hold no cancel scope.

**What is silence.** pynixd waits for the store, and since the last look

- it read no byte from the store,
- the transport passed on none of the bytes that pynixd gave it, and
- what waits in the SSH connection for the network did not change. All
  sessions of a store share it. While it moves, nobody knows whether the store
  has the bytes, and the question would wait behind them too. So a store that
  hangs is found late while its uplink is full.

pynixd waits for the store when the transport still has bytes for it, or when a
read waits for it. A read beside an upload whose body has not ended is no wait
for the store: the source of the body can be a client that thinks, and a
source has its own watch. A store whose bytes nobody reads now is not silent
either: the other end of the copy is slow. The looks are counted, not the
seconds, so a loop that stood still for ten minutes adds one look. After a
question that failed, a connection that moved meanwhile stays.

**The cut** (`Connection.cut`) wakes the read and the write that wait, with a
`ConnectionResetError` that names the store and the time. It does not wait for
the store. An SSH channel is closed and its transport stays: the builds on it
go on. A cut download counts as one silence against the store (part D):
the store still answers handshakes, so nothing else would keep the next build
from it. The close of a connection gets 10 s in all cases now. It had no limit,
and it waited for a peer that reads nothing.

**exists:** `_until_silent` (`store/daemon.py`) bounds one `call` and sees only
reads; `_while_the_builder_answers` (`builders.py`) knows builds;
`upstream_silent` (`instance.py`) logs at 600 s and stays.

**Not watched:**

- a build of the queue: parts A and B. The roots and copies before and after it
  are watched.
- the store that pynixd serves, when a Nix daemon runs it (`LocalStore`), and
  the process that takes over (`SuccessorStore`): a host too busy for a
  handshake must not cut a client's collection.
- a connection outside the pools (`open_hold`): part E's and part B's limits.
- a bounded read: `read_timeout`, which is the same number, ends it first.

**Limits of this.** A store that answers new sessions while the one that
serves an upload hangs keeps that upload, and its place, for ever. Silence
cannot tell it from a lock. The log names it (`silent_store_answers`) at one,
two, four times the limit and so on. The way out is a beat for every long
operation, as part A has for builds; that is a change of the protocol and waits
for a case. A pull tries three times (`_PULL_ATTEMPTS`). When its builder
falls silent in each, the build fails after 15 minutes though it had succeeded,
as after any three pulls that break. The question opens a session as any
new connection does, with what that can cost: a store at its limit of sessions
gets another login (part L), and one that refuses a tunnel loses the transport.
A client that reads its download no more keeps the place of the store that
sends it: change 7 of [](waits.md).

| wait of part K | ends when the store answers | is cancelled, dies or raises | never answers | restarts |
| --- | --- | --- | --- | --- |
| a download, for its next bytes | they come | the connection breaks | 300 s to 330 s, and up to 130 s more while a question runs, then the cut | the connection breaks |
| an upload, a root or another long operation | the answer | the same | a question at 300 s to 330 s; at most 130 s later the cut | the same. After a hand-over over a kept tunnel the new process answers for the old one: no limit |
| the same, on a store that answers new sessions | the answer | the same | no limit | the same |
| the watch, for its question | the session opens | logged by the new connection; the cut | 130 s in all (`NEW_SESSION_LIMIT`), the wait for the dial included; meanwhile the other connections of this store are not looked at | the new session opens; the old connection broke by itself |
| a close | the store reads what is left | - | 10 s | - |

### Part L: a refused channel keeps the transport

`sshd` refuses each session past its `MaxSessions` (10) and keeps the
connection. pynixd closed the whole transport for that, with every build on
it, and dialled again. A store over session channels (`SSHSubprocessStore`) has
room for 8 pool connections, the monitor, and one more. A hold, an output
check, and a copy inside a build each take a session outside the pool's limit.

`MaxSessions` is a limit for each connection. So pynixd still dials again, and
does not close the old connection (`retire_ssh`, `ssh.py`). Every new session
opens on the new one. The sessions on the old one go on, and it closes when the
last of them ends. The caller that was refused gets its session on the new
connection, or on the one after it when others filled that one first. So no
other part has a new case: nothing waits for a place, and nothing counts as a
failure.

A refusal on a connection that carries no other session is no question of
room: the remote refuses every session, or takes the channel and refuses the
command. That connection closes at once. After an old one pynixd dials once
more. After a new one the caller gets the error, and it counts as any failed
connection (part D). A remote that limits the logins of a user refuses the new dial. That
counts too, and the builds on the old connection go on.

A tunnel to a daemon's socket (`SSHSocketStore`) is no session and has no such
limit. A refusal there says that the socket is gone, and closes the connection
as before.

asyncssh says that a connection ended under a channel with the class that it
uses for a refusal. The two differ in the reason (`refused_the_channel`).

A channel whose open part C cuts before the remote confirms it was opened by
the late confirmation in asyncssh 2.24, and for an SFTP client it still is in
2.26.0. It would count against `MaxSessions` until the transport ends. So the open runs to its end in the background, and what comes too late
is closed (`opened_whole`, `ssh.py`). Two short commands over `conn.run` are
outside this: the upload of the agent where SFTP is refused.

### Deadlines from history: the replay of 2027-01-01

Parts 1 to 3 are not built. Parts A to K end the cases that they were for: a builder that is gone, a build
that the remote lost, and a session that hangs. A deadline adds only one case: a builder that
answers, beats, and gets nowhere with the build.

Part 2's rule was run over the 219,832 builds that dynhetz recorded from 21 October 2026 to 1 January 2027,
each against the builds before it:

| factor, floor | builds over their deadline | of these ended well |
| --- | --- | --- |
| 3, 600 s (as decided) | 110 | 110 |
| 10, 600 s | 57 | 57 |
| 3, 1,800 s | 21 | 21 |
| 5, 3,600 s | 3 | 3 |

So each question would have been about a good build, most often one with a long copy or a newer source.
An attempt that did not end well leaves no row, so the traces of the last ten days were read too: 88 such
attempts ran for more than 600 s. In most, the build itself failed or its client cancelled it. The long ones waited on the
remote for a builder that might still come (up to 6,821 s), or for a copy of outputs that stood still (2,799 s). Part J
names what ended the first, and part K ends the second. One was different: `webkitgtk` ran for 25,881 s on a builder that was short of
memory, was killed, and then took 1,622 s on another. It had no history on any store, and the
rule gives such a build no deadline.

Build them when a build with a history runs on a store that answers, and gets nowhere. For the shortage of memory,
what the build waits for is the better sign, and it needs no history.

### Order

Each part ships alone, reviewed, with its fault test seen failing first.

1. Part C. It is what nixidae/nixidae#2379 was filed for.
2. Part J's drain. It closes the case of 2026-12-28 on the remote's side.
3. Part F, then part D.
4. Part A with part B. The first test: a builder whose handshake answers
   and whose build never ends; the build moves. The upgrade job runs a new
   client with an old remote, and the reverse.
5. Part L, part E, part K. L comes first: E may need a second session for a
   hold whose first one was cut, and that can be the one that `sshd` refuses.
6. Part H, with n-1544's and large-drv's callers. Part J's `remote_queue_limit` came after it, and is
   not built.
7. Part I, after its measurement: not built, the case did not occur.
8. Part G.
9. Parts 1 to 3 above (probe build, deadlines from history): not built, after the replay.

### Decided (the coordinator, 2026-12-28)

1. The drain limit stays 86,400 s for running builds. For queued builds the
   measurement of the 27 drains on dynhetz changed the decision: no session
   is ended ([](handover-queue.md), "A hand-off that does not work").
2. `remote_queue_limit` is 600 s; a build moves only to a store with room. Not built: the case did not
   occur (part J).
3. Any session may receive the beat: `QueryActiveBuilds` has no role check
   either (`proxy.py:823`).
4. The new feature is protocol between versions: the upgrade job tests
   both directions.
