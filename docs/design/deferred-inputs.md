# Deferred inputs

Status: built, and on for every store. `--fallback` turns it off for a request.
[Send builds to other machines](../guides/remote-builders.md) has the short version.

pynixd realises a derivation's inputs in the local store before it queues the
build. For a build that runs on another machine, that local copy is often
waste: the builder holds the input already, or gets it without the local
store. So for a derivation that the local store can never build, the step that
knows where the build runs asks "is the input present?", not the goal. This
changes no placement rule. Issue nixidae/nixidae#2022.

## Why

A Domicile edit on `aws-arm-big`, 2026-12-22 (`research/impure-cache.md`, "The
remembered store, live"): 347 s passed from the request to the engine build's
queue entry. In that time dynhetz substituted 34 inputs from R2 and
`cache.nixos.org`. Then `RemoteBuild.prepare_build` asked the builder, which
held all 34, and no byte crossed. The pool launches only for a queued build,
so the launch waited too.

## Without deferral

Three layers each answer a part of "inputs". For a build that defers nothing:

| layer | what it does |
| --- | --- |
| goal (`goals/ensure.py`) | realises every input output **in the local store**, then queues |
| placement (`placement.py`) | sizes the input closure from the local store (`_input_closure`), prices transfer per store |
| execution (`execution.py`, `builders.py`) | remote: the builder substitutes, fixed-input fetch, push from the local store. Local, sandbox, pod: assumes the inputs are local |

The goal decides *where* inputs live without knowing where the build runs.
That is the fault. The other two layers already reason per target.

## Design

### 1. Goals: available, not imported

An input goal asks for an output to be **available**, not valid here. A root
goal, which the client asked for, still asks for valid.

- An output that the local store holds is available.
- An output that a substituter serves is available, as `ProbePathGoal`
  decides it: the same signed candidate and the same references that make
  `SubstitutePathGoal` find it, without the import. The goal keeps a
  `DeferredPath` for each path of the closure the local store lacks: the
  narinfo, and the substituter ids and keys that found it.
- Anything else is built, as today. Its outputs come back to the local store
  as today.

`EnsureDerivedPathGoal.deferrable` marks an input goal that may answer so, and
the goal key carries it, so a deferring goal and an importing goal for one
path never share a result. The parent sets it from one policy,
`_lets_inputs_wait`: a normal build of a derivation the local store could never
build (`Scheduler.can_build_here`, a capability, not a placement), that does
not resolve, whose client did not ask for `--fallback`. The defer step also
needs `substitutes_allowed`.

A derivation that resolves (`Derivation.should_resolve`) asks its inputs for
valid, as today: resolving writes a `.drv` whose references must be valid
here. That keeps content-addressed builds on the old path.

### 2. The build carries its deferred inputs

The parent merges its children's deferred paths into
`QueuedBuild.absent_inputs`, through the build goal and
`Scheduler.build_derivation`. `InputView` answers a closure as if they were
imported: the local part from the store, the deferred part from the narinfos.
With nothing deferred it is the store's own single query.

- Placement sizes the input closure through the view when a build has
  deferred inputs, and through the store as before when it has none.
- `input_fetch` reads candidates and their infos through the view. Derivers
  still come from the local store, where the `.drv` files are.

### 3. Staging: the run imports what its target needs

`Stager.staging(drv, absent)` opens the staging of one run in `Executor.run`,
around every branch.

- **Remote target**: what `prepare_build` does today, in the same order. The
  builder substitutes from its own substituters, fixed-input fetch runs, and
  then the push. Before the push, the local store imports only the deferred
  paths in the push set. A builder that holds everything costs no import.
- **Build pod**: a remote build (`_build_remote(..., confined=True)`), so
  as above. A pod whose `/nix` is a farm (`farm` of the store) reads its
  inputs from the local store: `PodBuilder.pod_for` imports every deferred
  one before it writes the farm's root, whose references they are.
- **Local target** (a sandbox, the local daemon): the local store imports
  every deferred input before the build starts. The policy makes this rare:
  only when placement disagrees with the capability check.

Staging happens inside the build's run, as the push does today, so placement
already prices it as transfer for that store.

**The import.** The scheduler gives the executor a `Stager`, as it gives
`RemoteBuild`. For each run it opens one root session on the local store
(`root_writer.session`, as a client session does) and closes it when the run
ends, so an imported path outlives the push and the pull. It imports through
`GoalEngine.substitute_paths`, the primitive build pods already use
(`valid_substituting`).

**The client's trust travels with the path.** A probe decided "available"
under the client's substituters and trusted keys. An import under the
daemon's would accept a signature the client refused, or refuse one it
accepted. So each deferred path carries the substituter ids and key
overrides its probe used, and the stager imports each group under its own.

### 4. A failure ends the build

A deferred path can stop being available between the probe and the staging:
the substituter lost it, the network failed, or the import refused it. Staging
then raises `InputsUnavailable(paths)`, and the executor fails the build with
`TRANSIENT_FAILURE` and the words Nix gives a failed substitute. It is not
retryable: another store would stage the same path.

There is no retry in the goal: several ensure goals share one build goal, so
no single owner could take it back. A client with `--fallback` never defers,
so its meaning holds. A new request probes again: an input that is gone then
takes the usual path and builds. **Known gap:** the eager path builds an input
whose substitute vanished during the import (`gone`); a deferred build fails
that request instead.

### 5. The output pull

An output may refer to a deferred input that the local store lacks. Before
the pull, `Staged.before_pull` asks the builder for the outputs' closure, once
and only for a build with deferred inputs, and imports the deferred paths it
names. A confined pull (a build pod) refuses a path the local store lacks
that is no output, so there it is required; elsewhere it saves the builder
link. A path no import gives is left to the pull.

## A build the local store can take pays nothing

User, 2026-12-22: deferral must not slow the usual paths. So:

- The policy runs for each derivation with inputs. For one the local store
  builds it is one synchronous platform and feature check; only a
  derivation the local store cannot build reads the external builders.
- A goal that is not deferrable runs exactly as before: no probe, the same key.
- A build with no deferred inputs stages nothing: no root session, no query.
- Each of these has a test.

## What does not change

- The scheduler, placement ranking and the provisioner.
- `Ahead` (#1740). With deferral, the build reaches the queue sooner, so a
  pool launches sooner without it.
- GC: a deferred path was never local, so nothing holds it here. On the
  builder, `hold_inputs_on` holds the closure during the run, as today.

## Not done

- **The builder substitutes from dynhetz's substituters.** A builder's join
  ticket carries no substituter credentials, so R2 stays dynhetz's.
- **Deferring a resolved derivation's inputs.** See section 1.

## Questions of the review, answered (2026-12-22)

1. **Scope.** "Available" for every input of every build moves local builds'
   downloads into their build slot, where today they run before the queue.
   Make "available or valid" one named policy function, and ship it as a
   store capability: available only when the local store cannot build the
   derivation (`supports_derivation` / `builds_externally`).
   *Answered:* `Placer.transfer_seconds` prices only remote stores; the
   local store is assumed to hold its inputs. The capability rule keeps that
   true: a build that defers is one the local store cannot take.
2. **Section 4 has no single owner.** `get_build_derivation_goal` keys on the
   derivation, its fingerprint and the mode, so several ensure goals share one
   build. Prefer: an input goal asks for valid when a watcher has
   `try_fallback`, and a staging failure is terminal with the
   `_substitutes_failed` message. Verify that `can_substitute(...).available`
   is the same test as `SubstitutePathGoal`'s `found`.
   *Answered: it is not.* `found` needs a candidate that passes
   `_first_signed` (trusted keys) and every reference found, recursively;
   `can_substitute` checks neither. So "available" is `SubstitutePathGoal`
   itself, run in a probe mode that stops before `queue.substitute` and
   answers the closure's `ValidPathInfo`s. One code path decides both, so they
   cannot drift. This also answers point 3.
3. **Available means the whole closure.** A reference that is neither local
   nor served makes the output valid-mode. Staging re-checks local validity:
   the closure's sources are a snapshot.
4. **A confined pull needs section 5.** A pod's pull fails on a referenced
   path the local store lacks. Read `build_in_pod`: a confined target imports
   locally before the pull.
   *Answered:* a pod build is `_build_remote(..., confined=True)`, so its
   inputs go through `prepare_build` like any remote build. Its pull stages
   the deferred paths that the outputs refer to into the local store first;
   for a confined pull that is required, for an open pull it saves the
   builder link. A sandbox build copies from the local store
   (`send_inputs`), so the local store imports its deferred paths first.
5. **Lazy local half.** Only the deferred infos exist before the queue; the
   local part stays lazy, as `_input_closure` is now. Check what the
   substituted branch writes in `_say_what_it_produced`: a deferred result
   records nothing that implies local validity.
   *Answered:* it writes realisations only when `needs_realisations`. A
   deferred result skips the step: its parent reads `resolved_outputs`, and
   only an output whose path the derivation names is deferred, so no floating
   content-addressed output ever is.

## Tests, each red first

1. A remote builder holds every deferred input: the build is queued, and the
   local store imports nothing.
2. The builder lacks one deferred input: only that one is imported and pushed.
3. A deferred build is placed on the local store: the inputs are imported
   before the build starts.
4. Staging fails: the build fails with `TRANSIENT_FAILURE` and names the paths
   (section 4). Under `--fallback` nothing defers.
5. A root goal for a path is not answered by an input goal's deferred result.

## Measure

From the request to the first `build` span (or `provisioning_launched`): 347 s
without deferral. The log line `build_inputs_deferred` (`INFO`) gives the paths
and the NAR bytes that a build deferred, and `staging_imported` the ones that the
local store then took. No metric counts them.
