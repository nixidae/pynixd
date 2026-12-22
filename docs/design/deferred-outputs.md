# Deferred outputs

pynixd pulls every output of a remote build into the local store when the
build ends. An output that only feeds another build on the same builder
crosses the link for nothing. This page lets such an output stay where it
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

## Today

| step | today |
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
outputs as `DeferredPath(HeldBy(store))`. The wanters are read when the build
ends, not when it is queued.

A root goal, or any goal that asks for valid, makes the run pull: a build
anyone needs here comes here, as today.

### 2. A later valid-wanter pulls

A goal that asks for valid after the build ended deferred (a root request for
the same output, a sandbox build of a parent) pulls it then, through the same
`_pull_with_retries` from the holding store, under a root session as the
stager's imports. One code path pulls in both cases.

### 3. The parent's run

The parent carries `HeldBy` paths in `QueuedBuild.absent_inputs`, as
substituter paths today.

- **Placement**: `transfer_seconds` prices a `HeldBy(S)` input at zero for S
  and at its NAR size for any other store (a pull to here, then a push).
  The ranking rule is unchanged; the price makes S win.
- **Staging on S**: `prepare_build` asks S, which holds the path: nothing
  moves.
- **Staging elsewhere**: the stager pulls the path from S into the local
  store first, then the push sends it on.
- **Before the parent's pull**: `Staged.before_pull` pulls the `HeldBy` paths
  that the parent's outputs refer to from S, as it imports substituter paths
  now. `domicile` refers to `domicile-engine-native`, so that one comes;
  `engine.tar.zst` is referred to by nothing pulled, so it stays.

### 4. What keeps it alive

| thing | held by | until |
| --- | --- | --- |
| the output on S | the run's hold session on S (`_hold_outputs`), handed to the deferred result | the request that built it ends |
| S itself | the provisioner counts a store with a held deferred output as busy | the hold ends |

A hold on a store that ends (spot notice, crash) loses the output. Staging
then raises `InputsUnavailable` and the parent fails `TRANSIENT_FAILURE`, as
a vanished substitute does today. A new request builds the output again; on
a remembered store (`remembered-store.md`) the builder answers
`ALREADY_VALID` and nothing builds.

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
3. Stage B is placed on another store: stage A goes from S through the local
   store to it, and the build succeeds.
4. S ends between the two stages: stage B fails `TRANSIENT_FAILURE` with the
   lost path named; a second request builds stage A again.
5. A single remote build that a client asks for: pulled as today, and no
   hold outlives the run.
6. The provisioner does not end S while it holds a deferred output.

## Measure

On `aws-arm-big`: the wire bytes of a Domicile edit's pull (508 MB before)
and of a pin bump (24 GB of `chromium-prepared` before). `pynixd_outputs_deferred_total`
counts deferred outputs, so a live run shows it deferred anything.
