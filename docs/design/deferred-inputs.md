# Deferred inputs

pynixd realises a derivation's inputs in the local store before it queues the
build. For a build that runs on another machine, that local copy is often
waste: the builder holds the input already, or gets it without the local
store. This page moves the question "is the input present?" from the goal,
which does not know where the build runs, to the step that does. It changes
no placement rule. Issue nixidae/nixidae#2022.

## Why

A Domicile edit on `aws-arm-big`, 2026-12-22 (`research/impure-cache.md`, "The
remembered store, live"): 347 s passed from the request to the engine build's
queue entry. In that time dynhetz substituted 34 inputs from R2 and
`cache.nixos.org`. Then `RemoteBuild.prepare_build` asked the builder, which
held all 34, and no byte crossed. The pool launches only for a queued build,
so the launch waited too.

## Today

Three layers each answer a part of "inputs":

| layer | today |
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
- An output that a substituter the client allows serves is available. The goal
  keeps the narinfo as a `ValidPathInfo` and imports nothing
  (`SubstitutionQueue.can_substitute` / query result).
- Anything else is built, as today. Its outputs come back to the local store
  as today.

The goal key carries the mode, so an available-goal and a valid-goal for one
path never share a result. The goal does not ask placement anything.

A derivation that resolves (`Derivation.should_resolve`) asks its inputs for
valid, as today: resolving writes a `.drv` whose references must be valid
here. That keeps content-addressed builds on the old path.

### 2. The build carries its input closure

`InputClosure` is a value: each path of the closure of the build's inputs with
its `ValidPathInfo`, and for each path its source, local or a substituter. The
goal builds it once, before the queue: the local part from the store, and the
deferred part by walking narinfo references, which may lead back into the
local store. `QueuedBuild.input_closure` (today `dict[StorePath, int]`)
becomes this value.

- Placement reads sizes from it, as before. Nothing in placement changes but
  the type it reads.
- `input_fetch` reads candidates and their infos from it, instead of from the
  local store. Derivers still come from the local store, where the `.drv`
  files are.

### 3. Staging: one step makes the closure present on the target

`Stager.stage(closure, target)` makes the closure valid on the target store.
Every branch of `Executor.run` calls it, and nothing else moves inputs.

- **Remote target**: what `prepare_build` does today, in the same order. The
  builder substitutes from its own substituters, fixed-input fetch runs, and
  then the push. Before the push, the local store imports only the deferred
  paths in the push set. A builder that holds everything costs no import.
- **Local target** (sandbox, the local daemon, a pod fed from the local
  store): the local store imports the deferred paths, through
  `SubstitutionQueue`, before the build starts.

Staging happens inside the build's run, as the push does today, so placement
already prices it as transfer for that store.

### 4. A failure goes back to the goal

A deferred path can stop being available: the substituter lost it, or the
network failed. Staging then ends the run with `InputsUnavailable(paths)`. It
is not a retryable build failure: a retry would stage the same path again.

The build goal hands that outcome to the `EnsureDerivationGoal` that queued
it. That goal asks the named inputs again in valid mode. They now take
today's path: substitute, or build under `--fallback`, or fail with
`_substitutes_failed`. Then it queues the build again. A second
`InputsUnavailable` for the same path fails the goal. So `--fallback` keeps its
meaning, and the loop lives in the goal, not in the scheduler.

### 5. The output pull

An output may refer to a deferred input that the local store lacks. The pull
then brings that path from the builder. `InputClosure` knows such a path is
substitutable, so the pull may stage it locally from the substituter instead.
This is measured before it is built: the Domicile pull moved 983 MB in 28 s,
and its outputs may refer to no deferred path at all.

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

## Open before code (review, 2026-12-22)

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
5. **Lazy local half.** Only the deferred infos exist before the queue; the
   local part stays lazy, as `_input_closure` is now. Check what the
   substituted branch writes in `_say_what_it_produced`: a deferred result
   records nothing that implies local validity.

## Tests, each red first

1. A remote builder holds every deferred input: the build is queued, and the
   local store imports nothing.
2. The builder lacks one deferred input: only that one is imported and pushed.
3. A deferred build is placed on the local store: the inputs are imported
   before the build starts.
4. Staging fails: the goal realises the input in valid mode and queues again,
   under `--fallback` it builds it, and a second failure fails the goal.
5. A root goal for a path is not answered by an input goal's deferred result.

## Measure

From the request to the first `build` span (or `provisioning_launched`): 347 s
before this change. The goal's deferred count is logged at debug and counted
in a metric, so a live run proves it deferred anything.
