# What a rule decides

Status (2026-12-29): proposed and reviewed twice, nixidae/nixidae#2410. [Steps 1 to 5](#steps) are built: the settings, the option, the plugin's class, the rules of the host, the facts and their [reference](../rules.md), the [places](#places) and the [limits](#limits).

A rule becomes the way to say how pynixd treats single builds: where they run, with which limits, and in which sandbox. The
host can have rules of its own, in files. A rule stays a function from facts to data. pynixd's core carries the data out, and the settings of
the host say which kinds of data it accepts. Decided by the maintainer: rules in the settings, settings for each plugin,
and all groups of answers below. The scheduler's weights are studied here and not built.

## Problem

**A client must remember its rule.** On dynhetz, a host with a pool of large machines, one client named the whole pool with
`--builders pynixd-pool://…` for small builds. Between 00:00 and 09:30 on 2026-12-29 the large machine started about 15
times. None of these machines built Chromium, for which the pool exists (measured: `provisioning_launched` and `build_observed` in the
journal). A rule for exactly this case existed for the last six of these hours. The client did not use it, out of habit.
With a rule on the host, no client has to name a pool or send a rule. A client that still names the pool gets it: that habit has to end too.

**A rule can do little.** It knows one place, a pool. It cannot say "rather there, but here is fine too", set a limit, or give
a build a cache directory without a change to the derivation, which moves its output path.

**The names are too narrow.** `provisioning.route_plugin` and `pynixd-route` speak of routes. A limit is no route, and
has nothing to do with provisioning.

**A plugin's options are not checked with the settings.** `route_plugin.options` is a free dictionary. `pynixd check-settings`
does not look at it, so a spelling mistake fails the start of pynixd and not the build of the host (read in `cli/check_settings.py`).
`allow_unknown_settings` does not reach it.

## What exists

| Part | Where | Why it is not enough |
| --- | --- | --- |
| One rule for each request, its limits, one answer for each derivation | `RequestRule`, `Route`, `DrvFacts`, `pynixd/routes.py` | text from a client only; one key |
| Loading a plugin by `module:callable` | `plugins.find_callable` | the options had no model before step 1 |
| Unknown settings | `unknown_settings.split_unknown` | walks pydantic models, and `options` is a `dict` |
| A class with typed options for each plugin | proposal, [](plugins.md) | not built. This page takes its form for the one plugin here, so that the two fit |
| Where one request lets a build run | `Reach`, `agreed`, `pynixd/reach.py` | has builders, pools and `not_here`; no order of pools |
| A factor and a penalty for each store | `Candidate.priority`, `score_penalty`, `system_score_penalty`, `allocator.score_store` | per store, not per build |
| Cores and time limits of a client | `SetOptions`: `cores`, `timeout`, `max-silent-time` | for a whole session. They reach a builder already |
| Environment and paths in the sandbox | nix.conf `impure-env` and `extra-sandbox-paths`; `SandboxAdditions` of a derivation plugin | for a whole host, or for a derivation that requires a feature |
| A tree that outlives the build | the plugin [`impure-cache`](impure-cache.md) | the derivation must require the feature and name the key |
| A check of who can write a file | `nar_cache.py` in `pynixd-fuse` (owner and mode of one directory), `runner_wait.py` (a regular file, no link) | neither looks at the directories above |

## Options

**Where a host's rule comes from**

| Option | | Gain, cost, risk |
| --- | --- | --- |
| Files, named in the settings | chosen | reviewed and deployed as the rest of the host. Read once, at the start. A file that somebody else can write is refused |
| Text in the settings | refused | no permission check needed, but Nix in JSON has no highlighting, no line numbers in errors, and no own file to test. A Nix user gets the same with `pkgs.writeText` |
| A directory, read again on change | refused | a new rule without a reload. But a half-written file then rules builds, and each read needs the check again |
| No rule on the host: pynix sends one from its own configuration | refused | simplest: no code in pynixd. Each client and each user has to have it, which is the fault above |

**Who carries out an answer**

| Option | | |
| --- | --- | --- |
| Core, from data | chosen | one place checks what is allowed, and a plugin for another language cannot go around it |
| The plugin | refused | each plugin repeats the checks |

**How a rule changes the scheduler**

| Option | | |
| --- | --- | --- |
| The answer holds factors for stores, and the pass multiplies | recommended | asked once, before the build is queued. A pass stays without a wait |
| The pass calls the rule for each pair of build and store | refused | 0.13 ms for each answer. 1,000 builds and 10 stores make 1.3 s in each pass, with an evaluator thread in a pass that may not wait |
| The rule replaces the ranking | refused | memory, disk and health are core's: a rule that forgets one overfills a machine |

## Design

### Names

- **The plugin stays `pynixd-nel`.** The name says what it is, Nix's language in pynixd, and nothing about routes. Each new hook point is one more
  question to a rule, so the name `rules` holds for them too.
- **The settings move to `rules`**, a top level key: `rules.plugin` (`factory`, `options`), `rules.files`.
- **The option is `pynixd-rule`.** `pynixd-route` stays as a second name, as clients use it. A request with both gets an error.
  What a session sends later replaces what it sent before, under either name.
- `provisioning.route_plugin` is refused with a sentence that names `rules.plugin`. This needs a validator before the model, as
  `REMOVED_STORE_KEYS` has. One settings file cannot serve a pynixd before and after this change.
- Metrics and log events keep their names. In the code, `Route` stays the word for the answer.

```nix
services.pynixd.settings.rules = {
  plugin.factory = "pynixd_nel:Nel";
  files = [ ./chromium-pool.nix ];
};
```

### The plugin and its settings

`factory` names a class. This is the form of [](plugins.md), without its hooks and tasks:

```python
class RulePlugin(Protocol):
    options_model: ClassVar[type[BaseModel]]

    def __init__(self, options: BaseModel) -> None: ...
    def open(self, text: str) -> AbstractAsyncContextManager[Ask]: ...


type Ask = Callable[[Facts], Awaitable[object]]  # Facts: `drv`, and later `client`
```

pynixd reads the settings in two stages. The first is the settings model, where `options` is JSON. The second imports the plugin and
gives `options` to `split_unknown` with `options_model`, under the name `rules.plugin.options`. So an unknown option fails exactly as an
unknown setting does, and `allow_unknown_settings` skips it with the same warning. The daemon, `pynixd handover` and
`pynixd check-settings` do the second stage.

**One open rule for each text.** A request opens each host's rule and the client's rule apart, each with its own evaluator and its own limits, as the client's rule
has today. So a client's rule that hangs does not touch the answers of the host's rules. Measured on 2026-12-29, 16 cores: 100 open rules take 0.17 s to open and
about 2.5 MiB each. The memory stays with the process for the next ones.

### Rules of the host

`rules.files` is a list. Each file holds one function, in the language of the plugin. pynixd reads each file once, at its start, and keeps the text.

**A broken file has to show before it can stop the daemon.** The same function reads the files, checks them and opens each rule once, in three places:

1. `pynixd check-settings`, in the build of the host. A Nix path in the settings is a store path in the closure of that build, so a syntax error fails
   the build. A file that the build cannot see is skipped, with a line about it. Owners are not checked there: a sandbox shows other ones.
2. `pynixd handover`, *before* it asks the old process for anything. The old process can refuse a hand-over, and then the unit restarts. After this check, a
   restart does not meet a bad file. When the check fails, the reload fails and the old process goes on.
3. The start. A file that changed since then stops the start, as a plugin that does not load does today.

**The permission check.** A rule runs in pynixd's process, as root. So whoever can write the file, or put another one in its place, is root.
pynixd accepts a file only when nobody but root, or the user that pynixd runs as, can do either:

1. pynixd walks the path from `/` with a descriptor for each directory, and follows no link by itself: it reads the link and walks on from there, at most 40 times.
2. Each directory belongs to one of the two users, and neither group nor others can write it. The one exception is the store directory (`/nix/store`): it has the sticky bit, and
   only the daemon makes entries there. Another sticky directory, such as `/tmp`, is refused. A name that is missing there after a restart belongs to whoever makes it first.
3. Each link and the file belong to one of the two users.
4. The file is regular, group and others cannot write it, and it has 128 KiB at most. Linux has this limit for one argument, so for a client's rule. pynixd asks the open
   descriptor and reads from the same one.

A POSIX ACL that lets somebody write shows in the group bits. An ACL of macOS does not, so on macOS only a file in the store is accepted. In a user namespace that does not map root,
root's files belong to `nobody`, and pynixd refuses them. The message says so. In the store, whoever owns pynixd's own code counts too: a guest that has the store of its host sees `nobody` there, for pynixd's
code and for the rule (found by the guest `tests.provisioning`). A process that opened the file for writing while it was still open to it can write
until pynixd has read it: the check is no proof about the past.

This is `StrictModes` of sshd, with links. Each option of the plugin that is a path, such as `lib`, gets the same check for itself, and a directory not for each file in it. The Python files of the setting `plugins` get it too. pynixd goes on without one that it refuses, and logs a warning: it filters the log and decides nothing.

**Whose builds.** pynixd asks the host's rules when a trusted client waits for the build. An answer can spend money or open the sandbox. pynixd's own work, such as a goal with
no client, asks none. Three kinds of builds never come to a rule, as today:

- a build that another Nix sends to this host as its builder (`BuildDerivation`). That Nix has decided already;
- a check or a repair that the store does itself. A client's `--rebuild` or `--repair` asks the rules, which can refuse it. It always builds here, so a pool of the host's rule does not count;
- `builtin:fetchurl` and its like.

**One answer from several rules.** pynixd asks the files in their order, and then the client's rule. The keys are in groups: the **place** (`pool` or `builders`), the
**limits**, the **sandbox**. For the place, the last rule that gives any key of the group decides the whole group, so a place never has halves of two rules. Each [limit](#limits) is decided for itself, and so are `sandbox.plugins`, as one list, and each key of [`sandbox.tree`](named-trees.md). `null` is the same as no key.
pynixd checks a pool after this: one that nobody gets does not fail a build. A rule that raises fails the build, wherever it stands in the order.

**Who wins about the place**: the client's rule, then the client's session (`builders`, `pynixd-pool`, `pynixd-pool-only`), then the host's rules, then pynixd. The nearer
one to the build wins.

**When the host's rule is broken.** An error in its answer fails the build that it is about, and a rule that is too slow fails the rest of the request: both as for a client's rule. The other
way, to go on without the rule, builds Chromium in the wrong place and says it in one line that nobody reads. The message names the file and both ways out:

- `--option pynixd-host-rules false`, for one command. Only a client that sends pynixd's options has it, such as pynix; a stock `nix` does not send it;
- for all: `rules.enabled = false`, and then `--option pynixd-host-rules true` for the command that wants them;
- for all, without a build of the host: `PYNIXD_RULES='{"files": []}'` in the unit's environment, and a restart. The environment goes over the file key by key, so the plugin stays. The step that builds this tries it.

**Each build comes to the host's rule, so it has to match narrowly.** Checked on 2026-12-29 against the 173,052 derivations in dynhetz' store: the first rule asked for
names alone, and matched domicile's five derivations and three small fakes of a test with the name `chromium-unwrapped`. The rule asks for features and attributes too now.

**Another client can still move the build.** When a client that no rule was asked for wants the same build, such as an untrusted one, the [route rests](build-routes.md#two-clients-want-the-same-build), and the build may run here. So a host's rule is
a preference of the host's trusted clients. It is no guard.

### What a rule can answer

| Group | Key | Meaning | Step | Allowed by default |
| --- | --- | --- | --- | --- |
| place | `pool.name`, `share`, `timeout` | [as today](build-routes.md) | built | yes |
| | `pool.only = false` | each store that pynixd has anyway may take it too. The pool starts a machine only when all are busy. See [Places](#places) | built | yes |
| | `pool.next = [ … ]` | the pools after `name`, for when it has no machine | built | yes |
| | `builders = [ … ]` | these stores only; `local` is this host | built | yes |
| limits | `limits.cores`, `timeout`, `maxSilent` | Nix's settings `cores`, `timeout` and `max-silent-time`, for this build. See [Limits](#limits) | built | yes |
| | `limits.memory` | never more than the build gets without the key. See [the terms of a build](build-terms.md) | built | yes |
| sandbox | `sandbox.plugins = [ … ]` | names of derivation plugins, for a derivation that does not require their feature. A plugin of the kind `extra` adds variables and paths of the builder's host | built | only those that `derivation_plugins` of the builder names |
| | `prefer = { sg1 = 2.0; }` | factors for stores | studied | |

A rule that refuses a build throws, as [today](../guides/build-routes.md#refuse-a-build).

An unknown key fails the build. So does a key that the host does not allow, with the name of the setting. The check is in core, after the plugin has answered.

**Keys that change what the builder sees.** The group `sandbox` can change an output and do not change its path. Nix has two settings
of this kind, `impure-env` and `extra-sandbox-paths`, for a whole host and for trusted users. The risk is the same: the output can go to a cache, and
other machines take it as the plain build. So a host has none by default, pynixd logs them for each build, and [`rules.sign_plugin_outputs`](build-terms.md#outputs) says whether it signs such an output.

**A limit is part of a request, and a build is shared.** For each key this page says what holds when two clients want one build and
only one has the key:

| Key | Two clients |
| --- | --- |
| a place | the wish that waits for nothing wins, as today |
| `throw` | only the client whose rule throws fails; the build goes on for the other |
| `cores` | the first client's, as with its option `cores` today |
| `timeout`, `maxSilent` | the first client's end the build. Each client with a longer one, or with none, then builds it again. A later client with a shorter one leaves alone. Both as with the options today |
| `memory` | the first client's, as `cores` |
| `sandbox.plugins` | the first client's. The other one reads that its own do not count. [Why no error](build-terms.md#two-clients) |

### Places

Step 4, built. One answer has one place: a pool, or builders.

```nix
{ pool = { name = "a"; only = false; }; }     # a machine of pool a, or a store that pynixd has anyway
{ pool = { name = "a"; next = [ "b" ]; }; }   # a machine of pool a, or one of b when a has no machine to give
{ builders = [ "x" "y" ]; }                   # these builders only
{ builders = [ "local" ]; }                   # this host only
```

| Answer | `Reach.builders` | `pools` | `not_here` |
| --- | --- | --- | --- |
| `pool.name = "a"` (built) | none | a | yes |
| with `next = [ "b" ]` | none | a, b, in this order | yes |
| with `only = false` | pynixd's own (`None`) | a, and those of `next` | no |
| `builders = [ "x" ]` | x | none | yes |
| `builders = [ "x" "local" ]` | x | none | no |
| `builders = [ "local" ]` | none | none | no. This is Nix's `--builders ''` |

Refused in the model: `pool` beside `builders`; an empty `builders`, as a filter that matches nothing must not mean "here"; `timeout` with `only = false`, as then the build does not wait for a machine alone.
Unlike in Nix, `builders = [ "x" ]` leaves this host out. The reference says so.

**`pool.only = false`.** The pool's `mandatory_features` are waived, as for each named pool. All stores that a build without a rule may use stay candidates. Everything that asks whose stores a build may use therefore reads
`builders is None` alone, and no longer `pools` too: `outside_the_session` (which still keeps the builders of another client out), `builder_may_come`, and who may be a guest. A session never makes this pair: `Scheduler.reach` gives an empty set of builders with a pool.
A machine starts as for any build that every store holds back: after the pool's `pressure_wait`. A pool with a `claim_weight` claims long builds, as it does without a rule.

**`builders`.** The names in the setting `stores`, and `local`. The build fails at once, before its inputs, for another name and for a store with `no_schedule`; the message lists the names that count. It also fails at once when none of the names can build the derivation.
A builder that dials in has no name here: most of them have a new one after each start, and a build that waits for one that left would fail. A store that is down is no error: the build waits for it up to its `unreachable_wait`, as today.

**`not_here` without a pool is new.** Today it says "not on the local store" and "waits for a machine that a pool starts" at once. `QueuedBuild.only_rented`, which is `not_here` with a pool, is now the second one. It counts for the clock of `waited` and for the end of that wait,
for the refusal of a hand-over, and in `_place` for a build that waits while pynixd is being replaced. Everything else asks about the local store and keeps `not_here`. A build with builders and no pool is no demand for a machine (`demand.reaching`), so no reader there changes.

**A hand-over.** A place does not travel to the successor.

- A build whose *rule* names builders stays with the old process, which still has its local store and its configured builders. A session's `--builders ''` travels today and loses its meaning there; that stays.
- A build with `only = false` travels when the successor can build it. When only a new machine can, it fails at once with the words "ask for it again": the old process starts no machine, and the build would wait until the end of the drain (`drain_limit`, a day). A session's `pynixd-pool` has this fault today, and so has a build that names no pool. The repair covers all three.
- A build that stays must not keep the builders that dial in from the successor. `_release_reverse_builders` asks for each builder whether a build that stays may use it, and no longer whether any build stays.

**The inputs.** A goal defers its inputs when its build cannot run here (`_lets_inputs_wait`). With a route it reads `not_here` alone. `only = false` and `local` have to ask `can_build_here` too, as without a route: an aarch64 build on an x86 host never runs here, whatever the rule allows.

**The next pool.** `Reach.pools`, `Want.pools` and `AheadKind.pools` become tuples. For a rule the order is `name`, then `next`. For a session that names several pools it stays the order of the settings, and it gets a second pool too: it named them all, and today it waits for the first one also when that has no capacity.
Each named pool must be able to build the derivation by its settings, or the build fails at once.

A machine that is up and has room takes the build, whichever of the pools it belongs to: placement ranks them all. The order decides *which pool starts a machine*, in this order of questions:

1. the first pool with room in a machine that is up or boots. So a second pool does not join one that boots already: a boot takes longer than the back-off of a refused launch, 30 s;
2. the first pool that may start a machine: it has room under `max_instances`, and is not in its back-off (`_cooldown`: no capacity, a failed launch, machines that ended early);
3. the first pool. The build waits there, and the client reads why.

One function in `decide.py` answers this for all waiting builds of a step, with the room that it gave away before. It counts as `decide` and `without_slot` do: only machines that last, not those that the build gave up on, all slots of one for `share = false`, and a guest's slot for a build
that has waited less than `pressure_wait`. Builds with one pool go first, as they have no choice. All places that say "the first pool that builds it" use it: `decide`, `_retire`, the lines for clients and `backlogs`. `claiming_pool` asks in a scheduling pass, for one build: a free machine of any of its pools, else the first pool that may start one. Without `backlogs`, a pool with a `claim_weight` would start a machine for a build that waits for another pool's.
Builds that are not in the queue yet count for their first pool. A build that names no pool keeps the first pool in the order of the settings.

A failed launch puts the pool in its back-off and runs a pass (`_cool`), which wakes the provisioner. So the next pool is asked at once. The back-off starts when the launch *ended*. Today it starts with the step, so after a launch that ran into its time limit (30 or 60 s) it is over already.

**Two clients.** `agreed` stays: a wish that lets the build run here counts before one that does not, and among equals the oldest. A rule whose place does not count says so to its client, also when the other one is a rule too.

**What a client reads.** `Reach.words` says the place, in the line about a build, in the plan and in each error: `pool 'a', else pool 'b'`; `builder 'x' or this host`; `pool 'a' or any other builder`. A client's rule that names nothing "names no place for any of 57 builds".

**Seen by the operator.** A build in `pynixd state` gets `builders`. `pynixd_routes_total` gets the result `builders`.

Limits that stay:

- Two clients with two rules, one for builders and one for a pool: when the older one's builders are gone, the build fails for both, though the pool could build it. The younger client asks again.
- A build that gave up on two machines starts no third one, in whatever pool (`worth_a_launch`). So two bad machines of the first pool end it before the next one is asked. The limit is there because each machine costs money.
- With three pools or more, a second machine can start for two builds that two machines would hold: one of the first two choices goes to the build that could also use the other. It needs two machines that boot at the same time, and it ends at its idle limit. With two pools it cannot happen.
- `next` with `only = false`: a pool with a shorter `pressure_wait` starts its machine first.
- `--max-jobs 0` with `builders = [ "local" ]` fails, as in Nix.

### Limits

Step 5, built.

```nix
{ limits.cores = 4; }                                # at most 4 cores
{ limits = { timeout = 6 * 3600; maxSilent = 0; }; } # six hours, and it may be silent all the time
```

**A limit is the client's option, for one build.** A build has two sets of options:

| Options | Who reads them |
| --- | --- |
| the **session's**, as the client sent them | where the build may run (`Scheduler.reach`), the external builders, and what counts for the whole request: `max-jobs` and `keep-going` (`BuildQueue.enqueue`) |
| the **build's**: the same with the rule's `cores`, `timeout` and `max-silent-time` in it (`limited`) | `QueuedBuild.options`, and this client's own wait (`_wait_within_my_limits`) |

`QueuedBuild.options` reaches all that needs a limit already: the choice of the cores by memory (`choose_cores`), the size of a pod (`size_pod`), pynixd's sandbox (`build_overrides`, also under `enforce_sandbox`),
each builder with `SetOptions` (`builder_options`), and a successor in a hand-over. So no protocol, no placement and no table changes. A connection is never used again for other options (`get_or_create_conn`), so the limit of one build does not stay for the next one.
The client's own wait must read the same set: with the session's, a client with `timeout = 3600` leaves a build after an hour for which its rule says six.

**The values are Nix's.** Whole numbers from 0 to 2³¹ − 1. The wire carries two of them as 32 bits without a sign, and a larger one would break the connection to a builder after the inputs are built. `cores = 0` is all cores of the machine; `timeout = 0` and `maxSilent = 0` are no limit. A name that the rule leaves out keeps what the client's options say.
`cores` is what the build reads as `NIX_BUILD_CORES`: a build that does not look at it takes more. Fewer than the rule says when the memory, the store's `build_cores` or an attempt that the OOM killer ended allow fewer. The memory counts only for a build that pynixd measured before: the first one gets the rule's number, also above the cores of the machine, as Nix gives the client's.
`timeout` counts from the start of each attempt, and `pool.timeout` is the wait for a machine. `maxSilent` has its name from nixpkgs' `meta.maxSilent`.

**A rule wins over the client's options, also a rule of the host.** This is another order than for a [place](#rules-of-the-host). The options of a session hold what the user's `nix.conf` says, and nothing marks what came from the command line. So pynixd cannot tell `--cores 1` from a default.
The rule is about this build, and the options are about all of them. A user who wants another value sends a rule, or `--option pynixd-host-rules false`. A stock `nix` can do neither, so a host's rule turns its `--timeout 60` into the rule's time.

| Option | | |
| --- | --- | --- |
| The rule replaces the option | chosen | can raise too: one build that is silent for two hours, on a host with `max-silent-time = 3600` |
| The smaller of both | refused | a rule could never raise a limit, and a host could not lift `max-silent-time` for one build |
| The larger value of all clients that wait | refused | needs a value for each client, and a choice again when one joins or leaves. Nobody has it for `--cores` today |

**Rules together.** For each limit, the last rule that sets it wins. Limits do not contradict each other as places do, so a client's `limits.cores` leaves the host's `limits.timeout` alone. The limits of a host's rule count also when the client
names a place, and for a check or a repair.

**A client that sends no options**, such as `ssh-ng://`: the build's options start from this host's `nix.conf` (`DaemonHeader`), as Nix's build hook sends those of its host. `max-jobs` is 1 and not the host's: a successor would read the host's 0 as "not here". Without a limit, such a build has no options, as today.
The host's `timeout` is not among them, so a builder keeps its own; Nix's hook does send it. The client's own wait gets only the times of the rules: it asked for no other.

**The answer has two parts.** `GoalEngine.planned_route` gives a `Ruling`: a place or none, and the limits, each with its rule. A `Reach` must not carry limits: it replaces the session's `--builders`, and a rule with a limit alone says nothing about the place.

**What a client reads.** The plan says `'FILE' sets cores = 4, timeout = 3600 for 2 of 57 builds: …`. No line before each build: a limit can be for all of them. A rule can compute a limit, so values that differ are one line with a range: `timeout = 60 to 900`. A build that ends at a limit fails with Nix's words, `timed out after 3600 seconds`, and then the rule that set *this* limit, also for a client that joined (`what_ended`).
A client's rule that names neither a place nor a limit "says nothing about any of 57 builds", in place of "names no place".

**Seen by the operator.** `route_taken` in the log has the limits too. `pynixd_routes_total` gets the result `limits`, for a rule that gives limits and no place that counts.

**Two faults of today that this step repairs**, as a rule makes them common. Both are there with `--cores`:

- `choose_cores` reserved memory for the cores of the store, and sent the client's larger number (64 on a machine with 16).
- After an OOM kill on a Nix daemon, `ran_with` answered the store's cores and not the client's smaller number, so the next attempts had the same cores.

Limits that stay:

- The first client's options run a shared build. A second client's rule changes only that client's own wait, and only when its time is shorter. So its plan can name a limit that does not count.
- When the first client's `timeout` or `max-silent-time` ends a shared build, each client with a longer one builds it again (`outlasts`, nixidae/nixidae#2427), and the time spent is lost. Nix does the same: the second client waits for the output lock, and then builds with its own options. The client reads that the build starts again, and a wait for a machine (`pool.timeout`) starts from zero. A time limit that the machine has in its own `nix.conf` ends the build for all but the clients that sent a longer one.
- When the first client leaves, its limits stay with the build.
- A build that another build starts (recursive Nix) has an untrusted client, so no rule limits it.

### What a rule can read

`drv` gets as much as pynixd knows before the inputs are built. New facts, with where they come from:

| Fact | From | Step |
| --- | --- | --- |
| `outputs`, `builder` | the derivation | built |
| `inputs`: `name` and `path` of each direct input derivation | the parsed `.drv`, which has no `pname` of an input. A true one needs a read of each input's file | built |
| `expectedMemory`: `base` and `perCore`, in bytes | the memory history, a line over the cores. The cores are chosen later | built |
| `mode`: `build`, `check`, `repair`; `null` in a dry run, which cannot know it | the goal. The answers are then kept by path *and* mode: one request can check a derivation and build it for another | built |
| `client`: how it is connected, its user on the Unix socket, and the fingerprint of its SSH key | the session. The user of the socket comes from the kernel. The user name over SSH is what the client says, so it is no fact | built |
| `labels`: what the rules before this one said about the derivation, for a rule of a command that builds on those of the host ([why](named-trees.md#labels)) | the answers, in the order of the rules | built |
| values of attributes, and not only names | needs a parse of `__json` that pynixd avoids today; its cost is not measured | later |

A rule gets no live state, such as free slots: the answer is kept for the request, and the build can start hours later.

`{ drv, lib, client }` are the arguments. A rule names the ones that it wants, as today, so a new argument breaks no rule.

### The reference

`docs/rules.md`, under Reference, comes from the code, as the settings do (`docs/settings_reference.py`): each fact and each key, with its type, its default and the string
after the field. `DrvFacts` becomes a pydantic model for it. A field without a string fails the build of the docs. So the text that an agent reads beside the field *is* the
reference, and cannot fall behind. The page adds one example for each group by hand. The guide keeps the tasks and links there.

### How memory and the sandbox reach a builder

`SetOptions` carries cores and times to each builder. It has no place for memory or plugins. They travel as [the terms of a build](build-terms.md), in an operation of their own: a builder that does not know it builds nothing.

### The scheduler's weights: what the study found

- The final score of a store is `prefer(load + cost, priority)`. `priority` is a factor above or below 1 that works on either side of zero.
  A rule's factor can multiply it. This is one argument more for `score_store`, and no new kind of term.
- The threshold `min_schedule_score` reads the load alone, before the factor. So a factor orders stores and never opens a full one.
- Three choices do not go through the score, and a factor would not touch them: `preferLocalBuild` (`pick_store`), a pool with
  `claim_weight` (`Placer.claim`), and the draw of `explore_store`. For exploration this is a fault: a store with the factor 0 must not be drawn.
- A pass prices builds in groups (nixidae/nixidae#2337). The factor belongs after the price, so the groups stay as they are.
- A factor for a machine that does not exist yet has no meaning. "Rather a pool" is `pool.only = false`, not a weight.

Not known: whether anybody needs more than `builders` and `pool.only`. Before code: one real case where these two do not do it, and a replay of
recorded passes with the factor, to see which builds move.

### Steps

1. **The plugin's class and options, and the names.** Built. Closes the gap in `check-settings`. A host changes its settings once, here.
2. **`rules.files`**. Built. With the check, the three places that do it, the order of the rules, and `pynixd-host-rules`. The answer was `pool` only. This is what a host waits for.
3. **Facts and the reference.** Built. The history of all builds of a plan is read in one go: 0.11 ms for each build, for time and memory. One read for each build and question took 0.66 ms (1,000 builds, 115,000 rows, a busy host).
4. **Places.** Built. [Above](#places). In two parts, each with its tests: first `only` and `builders`, then `next`, which alone changes the provisioner.
5. **Cores and times.** Built. [Above](#limits).
6. **Memory and the sandbox.** [A design of its own](build-terms.md), with its own steps. There is no `rules.allow`: `derivation_plugins` says what a host has.
7. **Weights**, if the case turns up.

A rule that sees the whole plan (`{ plan, lib }`) stays possible: it is another kind of file, and no key above stands in its way.

## Owners

| Thing | Made by | Changed by | Ended by |
| --- | --- | --- | --- |
| The texts of `rules.files` | the start of pynixd, before the lease | nobody | the end of the process |
| The plugin object | the start of pynixd | nobody | the end of the process |
| An open rule: one for each file and one for the client's text, for each request | the first goal of the request that must build | the first limit that passes marks it as ended | the request, after it released its builds, as today |
| The merged answer for a derivation | the first goal that asks | nobody | the request |

## Waits

| Who waits, for what | What ends it | The other side is cancelled | It raises or dies | It never answers | The one who waits is cancelled |
| --- | --- | --- | --- | --- | --- |
| The start, `handover` and `check-settings`, for the files | each file is read, in a thread | nobody cancels it but the end of the program | the program fails; in a hand-over the old process goes on | a file on a dead network mount: 10 s for all files, then it fails. The thread is a daemon thread, so the program ends without it. A path in the plugin's options has no such limit | nothing is held |
| The same three, for each rule to open once | the rule is open, and is closed again | as above | it fails with the words of the plugin | `RULE_LIMIT`, 5 s for each, then it fails | the rule closes |
| A goal, for the answer of each rule, one after the other | the last rule answers | a rule runs in a task of the request, and ends with it | the build of this derivation fails | 5 s for each rule; then that rule fails the rest of the request, as today | it holds the turn of one rule (`RequestRule._turn`), and leaves it |
| A build with `builders`, for a named store | the store has a free slot | the store is removed: no store is left, and the build fails | the build is tried on another named store, and fails after the last one | `unreachable_wait` of the store, 600 s; then the build fails | the build leaves the queue, unless another client wants it |
| A build with `pool.next`, for a machine | a machine of any of the pools joins | the machine ends: the next step of the provisioner asks again | the pool goes to its back-off, and the next pool is asked in the next step | `launch_timeout` of the pool, then as before; `pool.timeout` ends the wait of the client in all | as above. A machine that boots ends when it was idle for its time |

A request with N files waits N × 5 s at most, once. That is a cost of the host's own rules. The plan (`QueryMissing`) keeps its one limit of 5 s for all, and has 1 s when only the host has rules: each plan of a trusted client pays it (measured: about 1 s for 1000 builds).

## Harm to others

- **A host's rule that fails for each derivation** stops the builds of all trusted clients. Each rule is opened before it counts, so only a fault in an answer is left. Under Open.
- **Memory**: 2.5 MiB for each file and each request that builds. Fifty requests with two files take 250 MiB.
- **A client's rule** can do what it can do today. With `builders` it reaches the host's own builders only, which each trusted client reaches anyway.
- **A list of pools** can start a machine in a second pool while the first one is full, so it can cost more. `max_instances` of each pool is the limit, as today.

## Seen from outside

| Failure | Seen |
| --- | --- |
| A file that others can write | the start fails, with the path, the directory or link that is open, its owner and its mode. In a hand-over: the reload fails, and the old process goes on |
| An unknown option of the plugin | `pynixd check-settings` fails, so the host's build does |
| A rule raises | the client reads the file, the derivation and Nix's message; `route_failed`; `pynixd_routes_total{result="failed"}` |
| A build goes somewhere by a host's rule | the client reads which file sent it. `pynixd state` shows the source beside the pool. Without this, a user does not know why a machine starts |
| A dry run, and the plan before each build | says what a host's rule sends or why it fails, and nothing when it sends nothing: else each command prints a line for each file. A client's rule still says "none" |
| A host's rule never matches | the counter `pynixd_routes_total` has the label `source`, `host` or `client` |

## Upgrade

- A settings file with `provisioning.route_plugin` is refused, by `check-settings` when the host is built. The package and the settings change in one commit of the host.
- The way back is the old generation, with the old key. No table changes.
- `pynixd-route` works before and after. A hand-over back to an older pynixd drops the `pynixd-rule` of a session that is still open, and logs it: its next build runs without the rule.
- A pool in a host's rule makes builds that wait for a machine more frequent. While one waits, an upgrade restarts pynixd, as today.
- An older pynixd refuses a rule that uses the keys of step 4 (`builders`, `only`, `next`) or `limits`, with the name of the key. So the way back is with the old rule.
- An old pynix sends no `pynixd-host-rules`. A new option to an old pynixd gets the warning of today for unknown `pynixd-` options.

## Tests

| What | Test, and how it fails without the change |
| --- | --- |
| Each point of the permission check | a tree under `tmp_path` with one fault each: a file or directory that the group can write, a sticky directory, a foreign owner, a safe link in an open directory, a loop of links, a FIFO, a file that is too large; and the store directory, accepted. The users and the store directory are arguments, so no test needs root |
| A file that another one replaces after the walk | the text is the one of the checked descriptor |
| Unknown and wrong options | `check-settings` with the real plugin, also with `allow_unknown_settings` |
| A rule with a syntax error | `check-settings` fails, and so does `handover`, with the old process at work, also when that process would refuse the hand-over |
| The order of the rules | host and client: absent, `null`, a value; two files; a rule that raises first, in the middle and last; a pool that does not exist in a group that loses |
| A session with `builders` or a pool | the host's `pool` does not count, a `throw` does |
| Who is asked for | an untrusted client, no client, `BuildDerivation`: no rule opens |
| Limits | a rule that never opens and one that never answers, a client that leaves in each of both; the other rules still answer, and the next request works |
| Both ways out | the option, and `PYNIXD_RULES` in the environment |
| Each place | every contradiction of the model. Then `Placer` with stores that are free: a remote one that would win when the key is ignored, another client's builder, a machine of the pool and of another pool |
| A name that is no builder | unknown, `no_schedule`, a pool's machine, a client's builder: each fails before the inputs, and so does `local` alone on a host that cannot build it |
| `builders` and time | the store is down when the build comes, and comes back; stays down; is removed between the answer and the queue |
| `builders` in a hand-over | the build runs on its builder, the hand-over is not refused, the successor does not get it, and an idle builder that dials in goes to the successor meanwhile |
| `only = false` | all stores busy: no machine before `pressure_wait`, one after; a pool that cannot start one; `preferLocalBuild`; the inputs of an aarch64 build on x86; pynixd is being replaced and no store can build it |
| The next pool | `decide`: the first pool full, in back-off, at its limit with a machine that boots, with one that the build gave up on, that goes away, or that has a guest; `share = false`; two builds for one slot and for one launch; a build with no choice beside one that has it |
| The next pool, in the provisioner | the first provider has no capacity: the second pool starts one machine, and the first none when its back-off ends, also with a `claim_weight`. The launch fails after a minute: the same. Both refuse: both are asked again, and never without a pause |
| Any order of events | a random walk over launches, failures, joins, ends and builds, with a seed. The oracle counts machines and slots and does not call the function under test: no machine beyond the free builds, and no build that waits while one of its pools could start one |
| Two clients | the table of `test_pool_only.py`, with builders; the line of the one that rests; a `timeout` does not run while another rule's builders count |
| A session with two pools | the order of the settings |
| The guest `tests.provisioning` | a rule with two pools, where the first has no capacity |
| Limits: the values | a negative number, one above 2³¹ − 1, a fraction, a text and `true` fail the build; 0 lifts a limit of the options; Nix's old names (`build-cores`, …) do not win over the rule |
| Limits: the two sets of options | the goal gives the queue the build's options and keeps the session's for the request: a limited and an unlimited build in one request with no options, with `max-jobs` and `keep-going` read after each. A rule that raises the same client's limit: the client stays |
| Limits: the cores | a client with more cores than the store, with a memory model: the build gets what was reserved. An OOM kill with fewer cores than the store's: the next attempt has half of the client's |
| Limits: a client with no options | the build has the limits and this host's defaults, and `max-jobs` 1 on a host with 0 |
| Limits: rules together | host and client, each with a place, limits, both; a session with `--builders` and a rule with limits alone; a check |
| Limits: a real build | functional: a rule ends a silent build, and the client reads which one; a build reads `NIX_BUILD_CORES`; the next build of the same session has no limit |
| The guest `tests.provisioning` | with a file in the settings and *no* option, one of two derivations goes to the machine, and the client reads which file sent it |

`test_routes.py`, `nel.py` and `build-routes.md` change names. The guide gets the host's rule as its first way.

## Findings

Two reviews on 2026-12-29, one for faults and one for a simpler design. Each finding was compared with the code.

| Finding | Answer | Reason |
| --- | --- | --- |
| "The old process stays at work" is false when it refuses the hand-over: the unit restarts and meets the bad file | accepted | true (`hand_over`, `restart_instead`). The check runs before the offer now, and in the host's build |
| `pynixd-host-rules` does not reach pynixd from a stock `nix` | accepted | true. A second way out, for the host |
| One evaluator for all rules contradicts the interface, and one bad text stops all | accepted | one evaluator for each text; the measured cost is small |
| "That rule answers nothing more" does not say fail or skip | accepted | it fails the rest of the request |
| `BuildDerivation`, checks by the store and `builtin` never come to a rule | accepted | true. They are listed, not changed |
| Another client can bring the build here | accepted | true and wanted for clients. The page says that a rule is no guard |
| A host's rule does not stop a client that names the pool | accepted | true. The page claimed more |
| Let the host's rule win over the session | refused | then no command can choose its place, also not for a test or a repair |
| Merge key by key leaves a pool and builders side by side | accepted | groups |
| `null` that takes a key back changes a rule of today | accepted | `null` is no key |
| Leave out `refuse` | accepted | `throw` does it |
| Step 1 is five changes | accepted | three steps |
| `inputs.pname`, one number for the memory, `rebuild` in a plan and an SSH user name cannot be had | accepted | true (`input_drvs`, `memory_model`, `QueryMissingRequest`, `login_of`) |
| The answers are kept by path alone | accepted | path and mode, with the fact `mode` |
| Sticky directories, macOS ACLs, `O_NOFOLLOW` for the last part only, user namespaces | accepted | the walk with descriptors, and the store as the one exception |
| "A change between check and read has no effect" | accepted | too strong. One descriptor, one check |
| Generate the reference | accepted | better than a test that compares |
| A plan prints a line for each host's rule | accepted | silent when nothing is sent |
| `removed_settings` alone gives no sentence | accepted | a validator |
| Give the plugin a context, and use the key `plugins` now | refused | [](plugins.md) is not built, and `plugins` is the list of log filters today. The one plugin there is moves in one commit |
| Do not rename at all | refused | the maintainer asked for it, and the next key has nothing to do with provisioning |

Two reviews of [Places](#places) on 2026-12-29, one for faults and one for a simpler design:

| Finding | Answer | Reason |
| --- | --- | --- |
| Combining a pool with builders needs a third meaning of `not_here`, and no case asks for it | accepted | one place for one answer |
| `here` and `names` beside `builders` and `name` can contradict each other | accepted | `local` in `builders`, and `next` |
| A builder that dials in is a poor name | accepted | names of the settings only |
| While pynixd is being replaced, a build that only a new machine can take waits for up to a day | accepted | true for sessions today too |
| The back-off of a slow failed launch is over when it is set | accepted | true: `now` is the start of the step |
| `backlogs` starts a second machine | accepted | it uses the same function |
| `share = false`, planned launches and machines that go away were not counted | accepted | listed |
| One build that stays keeps each builder that dials in from the successor | accepted | asked for each builder |
| A choice for each build alone is enough | refused | two builds would both count on one launch, and the second waits for a boot before it moves on |
| Drop the line for a rule that another rule beats | refused | the client reads why its build is elsewhere; it is one condition |
| The review of the code: a fault of a machine during a hand-over no longer sent the build to the successor; two pools that both refuse filled the client's log in turns; builders that cannot build it failed after the inputs; a check of a pool's rule stayed with the old process | accepted | each has a test |
| A dead builder of one client fails the other's build; two bad machines end a build | stated | rare, and the second is there to limit the cost |

Two reviews of [Limits](#limits) on 2026-12-29, one for faults and one for a simpler design:

| Finding | Answer | Reason |
| --- | --- | --- |
| The page does not say who reads the session's options and who the build's. With the wrong one, a client leaves its own build at its old limit, or one build changes `max-jobs` and `keep-going` of the request | accepted | true for both; the table above |
| Decide each limit apart, and not the group | accepted | limits do not contradict each other |
| No line before each build | accepted | `limits.cores` can be for all of them. The plan and a build that ends at its limit name the rule |
| Defaults with `max-jobs = 0` lose the local builds after a hand-over | accepted | 1 |
| More cores than the store, and the wrong count after an OOM kill | accepted | true with `--cores` too; both repaired here |
| No largest number | accepted | 2³¹ − 1 |
| `build-cores` and `build-max-silent-time` win over the rule on a Nix daemon | accepted | the old names go when the rule sets the new one |
| "No way to say 'not set'" is false for some clients | accepted | the reason is `nix.conf`, which looks the same |
| Let the shorter `timeout` win when the client sent one | refused | it can come from `nix.conf` too, and then the host's rule could not raise it |
| Tell a client that joined that its limits do not count | refused | the plan is the only place that names them, and #2427 is the real repair |
| No event of its own | accepted | a field of `route_taken` |
| The review of the code: the error named a limit that had not passed; a rule for the cores gave a client without options this host's `max-silent-time` for its wait; a computed limit made a line for each build; a client that joined did not read whose rule ended the build | accepted | each has a test |
| Cap the cores of a build that was never measured too | refused | Nix gives the client's number, and nothing is reserved that it could overrun. The page and the reference say it |
| Test each reader of the options again | refused | each has its test; the new one is at the place where the options are chosen |

## Open

For the maintainer:

1. **A broken rule of the host stops builds**, until it is repaired or a client sends the option. Recommended: accept. The other way builds without the
   rule and says so in one line.
2. **Outputs of a build that a rule gave a plugin** (step 6): signed and pushed to caches or not. Recommended: not.

Left out on purpose: rules for untrusted clients; a check of each file below `lib`; a reload without a hand-over; live state as a fact.
