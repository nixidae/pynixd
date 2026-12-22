# Liveness: telling a dead builder from a slow build

Status: proposed, 2026-12-15, not built. nixidae/nixidae#1901.
Nix 2.35.6 is the reference; Nix paths are under `src/libstore/`.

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

Not implemented yet. A store that refuses connections is a separate case,
done: a build waits for it up to the store's `unreachable_wait`, and does
not count the refusals as attempts (nixidae/nixidae#1901,
`tests.builder-takeover`).
