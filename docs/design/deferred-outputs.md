# Deferred outputs

Status: built, and on for every store, except across requests (section 5).
`--fallback` turns it off for a request.
[Send builds to other machines](../guides/remote-builders.md) has the short version.

pynixd pulls the outputs of a remote build into the local store when the
build ends. An output that only feeds another build on the same builder
would cross the link for nothing. Such an output stays where it
was built, as `deferred-inputs.md` lets an input stay at its substituter.
It changes no placement rule. Issue nixidae/nixidae#2043.

## Why

Measured on `aws-arm-big`, 2026-12-22 (`research/impure-cache.md`):

- A Domicile edit pulls three outputs, 508 MB on the wire with zstd. One of
  them, the cached engine build's `engine.tar.zst` (about 290 MB, already
  compressed), is in no runtime closure: only `domicile-engine-native`, built
  on the same builder, reads it.
- A Chromium pin bump builds `chromium-prepared`, 23.5 GiB in 1.2 M files,
  which only the engine build reads, on the same builder. pynixd pulls it to
  dynhetz: more than 11 minutes of registration on the builder and 24 GB on
  the link, per bump.

## Without deferral

| step | what it does |
| --- | --- |
| input goal (`goals/ensure.py`) | asks for the input's outputs; a built one is valid here when its build goal ends |
| remote run (`builders.py`, `_build_remote`) | holds the outputs on the builder (`_hold_outputs`), then pulls them (`_pull_with_retries`) before the build's answer |
| `Executor.keep_outputs` | signs the pulled outputs and records `output_locations[path] = source` |

The pull sits inside the run, so the build goal's answer means "valid here".

## Design

### 1. A built output can be available on the store that built it

`DeferredPath` gains a second source: `HeldBy(store_id)`, beside the
substituters it has today. The info is the builder's `ValidPathInfo` for the
path, read once after the build.

A remote run pulls its outputs, as today, unless **every** goal that waits on
the build is a deferrable input goal (`EnsureDerivedPathGoal.deferrable`, the
policy of `deferred-inputs.md`: a parent the local store can never build).
Then it skips the pull, keeps the hold, and answers the build with the
outputs as `DeferredPath(held_by=store)`, in `QueuedBuild.held_outputs` and
the build goal's `GoalResult.absent`.

`QueuedBuild.wants_here` carries the wanters. It is `True` by default, so a
standalone `BuildDerivation`, a check and a repair pull. A build goal sets it
`False` only when every ensure goal that waits on it is deferrable
(`BuildDerivationGoal.wanted`). A second asker of the same queued build, or a
goal that joins after the build reached the queue, can only set it `True`. The
run reads it when the build ends.

A root goal, or any goal that asks for valid, makes the run pull: a build
anyone needs here comes here, as today.

A run defers only when all of these hold; otherwise it pulls as today:

- a request holds the build (`QueuedBuild.holders`): the hold ends with it;
- the derivation names every output path, so no realisation in the local
  store points at a path it lacks;
- the builder is not the local builder, not a build pod, and not a client's
  own (`session_only`) builder, whose outputs pynixd does not sign;
- the local store lacks part of the outputs' closure;
- the local store runs no post-build hook for the client: the hook runs for
  each built output once it is here (`PostBuildHook.configured`);
- the hold roots the outputs. A hold that fails (a reverse builder that came
  back on a new connection) logs `outputs_hold_failed`, and the run pulls.
  So does a builder that does not say what the closure of the outputs is.

### 2. A later valid-wanter pulls

A client's `BuildDerivation` that joined the build too late to make it pull does
so when the build ends (`_brought_here`, `handlers/build_derivation.py`).

A goal that asks for valid after the build ended deferred (a root request for
the same output, a sandbox build of a parent) pulls it then
(`EnsureDerivedPathGoal._bring_here`, `Scheduler.bring_here`): the stager's
`into_local` under a root session, which pulls held paths through
`Executor.pull_held` and `RemoteBuild.pull_held`, the same
`_pull_with_retries` as a build's. `Executor.pull_held` signs and locates the
outputs among the pulled paths, as `keep_outputs` does, and records their
build trace (nixidae/nixidae#1719). The goal roots the outputs for its
client before the pull, so no collection takes them between the staging's
roots and the answer.

### 3. The parent's run

The parent carries `HeldBy` paths in `QueuedBuild.absent_inputs`, as
substituter paths today.

- **Placement**: no change. `TransferEstimator` asks each store which input
  paths it holds. S holds the held paths, so they cost nothing there; any
  other store pays their NAR size. The ranking rule is unchanged; the price
  makes S win.
- **Staging on S**: `prepare_build` asks S, which holds the path: nothing
  moves.
- **Staging elsewhere**: pynixd reads the path from S and sends it to the
  other store at once (`RemoteBuild._send_held`). The bytes cross pynixd's
  process, not its disk, and nothing becomes valid here. What the local store
  holds of the closure goes from there first, with the push.

  The other store gets only paths that the local store lacks, each with the
  NAR hash and the references that S named when its build ended. When S names
  another one, when the copy fails, or when the other store does not hold the
  path after it, the old way follows: the stager pulls the path from S into the
  local store, and a push sends it on. An output that S lost is then built
  again, as in section 4.

  Two cases always take the old way. A path of 64 MiB or more, where the other
  store takes deltas: then only changed files cross. And a target that builds
  into the local store, as the successor of a hand-over does.

  The local store takes a path only with its whole closure, also the part
  that the other store holds. So the way through it costs far more than the
  path. On dynhetz a script of 0.1 MB, built on sg1, refers to a source tree
  of 719 MB that the rented machine holds. With no tree here, the script's way
  through the local store took 40 s (nixidae/nixidae#2493).

  The path reaches the other store without pynixd's signature, which a pull
  adds. A store that does not trust pynixd refuses it, and the old way follows.
  When the path comes here later, with an output that refers to it, pynixd
  signs it then (`QueuedBuild.sent_on`).
  The bytes from S are not in `inputsBytes`, and their time is in `importMs`:
  neither says how fast the link to the other store is.
- **Before the parent's pull**: `Staged.before_pull` pulls the `HeldBy` paths
  that the parent's outputs refer to from S, as it imports substituter paths
  now. `domicile` refers to `domicile-engine-native`, so that one comes;
  `engine.tar.zst` is referred to by nothing pulled, so it stays.

### 4. What keeps it alive

| thing | held by | until |
| --- | --- | --- |
| the output on S | `OutputHolds` (`output_holds.py`): one connection to S, outside its pools, with temporary roots | the last request that holds a build there ends (`BuildQueue.release_request`) |
| S, for the controller | the provisioner counts a store with a held output as busy | the hold ends |
| S, for itself | the idle guard counts a session that holds temporary roots (`ClientRow.holds_roots`) as serving | the hold connection closes |

The hold is not the build's pooled transfer connection. A pool slot held for
a whole request starves the pulls and pushes that share the pool, and a
pooled connection's context ends in the task that opened it. The hold
connection is rooted while the build connection still roots the outputs, so
no collection runs between the two.

A connection that broke, or that a limit cut, is replaced by the next hold on
its store, which roots every output held there again
([](liveness.md), part E).

Temporary roots end only with their connection, so a released output stays
rooted until every hold on its store ends. A request lives minutes, so that
costs disk on a builder that stays up anyway.

A hold on a store that ends (spot notice, crash) loses the output. Staging
then raises `InputsUnavailable`, and the goals of the same request build the
output again and then the parent, three times at most
([](end-notice.md)). On a remembered store (`remembered-store.md`) the
builder answers `ALREADY_VALID` and nothing builds.

### 5. Across requests

Not in this step. A later request for the same output finds it neither here
nor at a substituter, so it queues the build; the builder that still holds it
answers `ALREADY_VALID` in seconds, and the result defers again. A query of
remote stores before the build would save the queue round trip; it waits for
a measurement that says it matters.

## A build the local store needs pays nothing

User, 2026-12-22: no handicap on the usual paths.

- A build with a non-deferrable wanter pulls inside the run, exactly as
  today, with one extra check of its wanters' flags.
- A local or sandbox build has nothing to defer: its outputs are local.
- Each of these has a test.

## What does not change

- Placement ranking, the provisioner's launch rules, the pull code.
- The answer of a root request: its outputs are valid here when it returns.
- GC on the local store: a deferred output was never local.

## Tests, each red first

1. A two-stage build on one remote builder, the client asks for stage B
   only: stage A's output never reaches the local store; stage B's does,
   and so does each stage A path that stage B's output refers to.
2. The same build, the client asks for stage A too: stage A is pulled.
3. Stage B is placed on another store: stage A goes from S straight to it,
   the local store never holds it, and the build succeeds.
4. S ends between the two stages: the request builds stage A again on another
   store, and stage B passes.
5. A single remote build that a client asks for: pulled as today, and no
   hold outlives the run.
6. The provisioner does not end S while it holds a deferred output, and the
   idle guard on S counts the holding session as serving.

## Measure

On `aws-arm-big`: the wire bytes of a Domicile edit's pull (508 MB before)
and of a pin bump (24 GB of `chromium-prepared` before). `pynixd_outputs_deferred_total`
counts deferred outputs, so a live run shows it deferred anything.
