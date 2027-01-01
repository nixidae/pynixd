# A client's rule sends single builds to a pool

Status: built, all three [steps](#steps) (nixidae/nixidae#2410). A client can name a [pool](../guides/cloud-builders.md) for all
its builds, but not for one of them, and pynixd still builds here when it can. This page adds a **route**: the client
sends a small program with its request, pynixd asks it about each derivation that it must build, and a build with a route
runs on that pool only. pynixd's core knows routes and no language. The language is a **plugin** in pynixd's process, and only
trusted clients may send a rule. The first language is Nix.

[What a rule decides](rules.md) is the proposal for more than pools, and for rules of the host.

## Problem

Some builds need a big rented machine, and most do not. The person who builds knows which, and it changes from one day
to the next. Three ways exist today, and each fails:

1. **`requiredSystemFeatures` in the derivation**, with a pool's `mandatory_features`. It is part of the derivation, so to
   change it moves the output path and rebuilds everything that depends on it. (Measured 2026-12-28: every path moves.)
2. **`--builders pynixd-pool://big`, or the option `pynixd-pool`.** It counts for the whole session, each dependency
   included. And the local store stays a candidate: when it is free it takes the build at once, and no machine starts.
   (Measured 2026-12-28 with pynixd's own placer and stand-ins for the stores; read in `allocator.py`, `placement.py`.)
3. **The same with `--max-jobs 0`.** The build then waits for the pool. (Same measurement.) But so does every dependency
   that must be built, a check with `--rebuild` fails, and over `ssh-ng://` pynixd drops `max-jobs`.

Not known: how often a build that should have gone to a pool ran here. No record says what the client wanted.

## What exists

| Part | Does already | Not enough, because |
| --- | --- | --- |
| Option `pynixd-pool`, `command_options.py` | carries a `pynixd-` option from a trusted client, over the socket and SSH | one answer for a session |
| `QueuedBuild.pools` and `builders`, from `Scheduler.reach` | with one pool and no builders, every other remote store is out (`outside_the_session`), and the pool's `mandatory_features` are waived (`pool_asks`) | `reach` does not see the derivation, and the local store stays in |
| `client_forbids_local` | takes the local store out of `_place`, for `--max-jobs 0` | for a session, and it fails a check |
| `Placer.claim`, `claiming_pool` | keeps a long build off all stores outside a pool | gives up when the pool is full or cools down; `preferLocalBuild` puts the local store back |
| `Scheduler.ahead` | counts a build whose inputs are not there yet, for a pool with `claim_weight` | reads the pools from `reach` |
| `BuildDerivationGoal._wait_within_my_limits`, `BuildQueue.release_build` | let one client give up on a build that others still want | do not count the time in the queue |
| `SessionBuilders.named_pools`, `QueuedBuild.tell_wait` | refuse an unknown pool; tell the client why a build waits | says nothing of the place in the queue |
| [Plugins](plugins.md) | is a proposal, `PlacementFilter` included | not decided, and this page does not wait for it |

The provisioner is core code (`pynixd/provisioning/`), not a plugin. None found for a rule or match evaluator: cel, match,
rule, filter, fnmatch in `pynixd/`, where `filters/` is for logs. easykubenix has a use of CEL (`ekn.schemacel`).

## Options

### Where the wish comes from

| Option | Gain | Cost and risk | |
| --- | --- | --- | --- |
| **The client sends a rule** | no path moves; works for any derivation; changes with each call | an evaluator | chosen |
| A hint on a fixed-output input, such as `src` | no evaluator; Nix leaves the environment of a fixed output out of every output hash (measured) | `.drv` paths move; needs an override in each package; two hints are two builds of one output | refused: more work for each package |
| A Nix patch that leaves a field out of the hash | the wish is in the `.drv` | each store that registers the `.drv` needs the patch, and a stock one refuses it | refused |
| A rule in the settings of a pool | no transport; counts for stock clients | does not change with a call | later, with the same evaluator |
| A list of name patterns, `chromium-*=big` | no language, 1.4 us, cannot hang | no "and not", no build history, no arithmetic | refused: the maintainer wants any logic. It is the version to ship if that wish goes |
| **Simplest:** let `pynixd-pool` leave out the local store | little code | still the whole session, with every dependency | refused alone; it is step 1 |

### Which language

Measured 2026-12-28 on a host with 16 threads and a load of 5 to 8, one derivation at a time, on about 5,000 real `.drv`
files from its store.

| | Nix, through huggorm | CEL, through cel-python | A list of names |
| --- | --- | --- | --- |
| One derivation, median / 99th percentile | 169 / 575 us, the hop to its thread included | 96 / 170 us for a short rule, 264 / 393 us for a long one, in the same thread | 1.4 / 2.6 us |
| Start | about 230 ms with nixpkgs' `lib`, 74 MiB | about 60 ms for the import | none |
| New in the closure | about 63 MiB | about 20 MiB | none |
| Who knows it | everyone who uses pynixd | few | everyone |
| Says "and not", functions, `let`, a rule in a file with a library | yes | the first only | no |
| Reads a file, the environment, the network | refused by pure evaluation (tried: `readFile`, `getEnv`, `fetchurl` without a hash) | has no such function | no |
| A rule with no end | a cancel ends it at once | 128 characters took 404 ms, and each level more takes ten times that | cannot happen |
| Memory | one line reached 12 GiB, and a cancel took 8 s to act | not measured | none |
| Longest stop of the event loop | 1.8 ms with normal rules, 32 ms while a rule kept 1 GiB: Nix's garbage collector stops every thread | the whole evaluation, unless it runs on a thread | none |

These rows are the price of either language: a bad rule can use up the memory of the daemon, or keep a thread busy.
Under a limit of 512 MiB, a Nix rule that grew step by step ended its process with `std::bad_alloc`; in pynixd that ends
pynixd. The maintainer accepted this on 2026-12-28: only trusted clients send rules, and a trusted client can harm the
daemon in many ways already. [Open](#open) lists what is missing.

**Chosen by the maintainer: Nix first**, as a first-party plugin. It is the language that every user of pynixd already
writes, and its price beside a build is nothing. CEL is a second plugin behind the same interface, when someone wants it. A list of names is a
rule of one line in either.

### How the evaluator is joined to pynixd

| Option | | |
| --- | --- | --- |
| **A Python plugin in pynixd's process** | chosen by the maintainer | the least code: no process, no protocol, no second Python. pynixd itself does not depend on huggorm; the plugin does. Price: a crash or a full memory is pynixd's |
| A program that pynixd starts, with JSON lines on a pipe | refused for now | a kill limits time, and `setrlimit` limits memory, but it is a process to own, start and end, for a convenience of trusted users. The interface below allows it later, inside the plugin, with no change in core |
| pynix asks the rule itself, and sends a table from `.drv` path to pool | refused by the maintainer | `SetOptions` can go out again after evaluation, and pynixd keeps the last value. pynix has the evaluator already, and a bad rule then hurts only its author. Price: pynix only; no build history; not for a derivation that appears during evaluation or a build. Not tried |

## Design

### What a user writes

```sh
pynix build --file . --attr chromium --option pynixd-rule '
  { drv, lib }:
  let arch = { x86_64-linux = "x86"; aarch64-linux = "arm"; }.${drv.system} or null;
  in lib.optionalAttrs (drv.pname == "chromium-unwrapped" && arch != null) {
    pool = { name = "aws-${arch}-big"; timeout = 300; };
  }'
```

The answer has a fixed form, `Route` in a new module `pynixd/routes.py`. An unknown key or a wrong type fails the build,
so a spelling mistake does not build Chromium here without a word.

| Answer | Meaning |
| --- | --- |
| `{ }` | no route: pynixd places the build as today |
| `pool.name` | the build runs on a machine of this pool and nowhere else, unless [another client](#two-clients-want-the-same-build) wants it without this route |
| `pool.timeout` | seconds that this client waits for a machine, all waits for this build together; then the build fails for it. Left out: it waits until it leaves |
| `pool.share` | whether other builds may use the machine too. Left out: `true` |

The rule sees `drv`, with the facts that [the reference](../rules.md) lists. `attrs` holds the *names* of the attributes. pynixd keeps the values of
only ten structured attributes, and 45 % of the sampled `.drv` files use structured attributes. So a marker is
`lib.elem "iAmBig" drv.attrs`. A marker is part of the derivation and rebuilds it once; a name needs none.

Core gives facts and takes an answer. What is not in the table does nothing until core learns it.

**A rule can be tried with no machine.** Before each build, and for a dry run, a Nix client asks for the plan
(`QueryMissing`). pynixd asks the rule about each build of the plan, for 5 s at most, and the client reads which ones go to which pool, that
none does, or why the rule fails. Without this, a rule that names `chromium`, the wrapper, builds `chromium-unwrapped`
here for hours, and nobody hears of it. Price: each derivation is asked about twice, 0.13 ms each time.

### The plugin

`rules.plugin` has a `factory`, `module:class`, and `options`, which the class describes with a model
([](rules.md#the-plugin-and-its-settings)). pynixd loads
the plugin at its start, and does not start when that fails. Without a plugin, a session that sends `pynixd-rule` gets an
error for each build that it would have to do. The key is for this one plugin: when [](plugins.md) is built, it moves there.

```python
type Ask = Callable[[Facts], Awaitable[object]]  # JSON data; core turns it into a Route


class RulePlugin(Protocol):
    def open(self, text: str) -> AbstractAsyncContextManager[Ask]: ...
```

- **Core opens a rule for a request** when the first derivation of that request must be built. A request that builds nothing
  opens none.
- **Core sets the limit**: 5 seconds to open, and 5 for each answer, from the moment that the goal has its turn. A measured
  answer takes under a millisecond. The first limit that passes ends the rule for the request: each later goal fails at once
  with the same words. A plugin must stop when it is cancelled.
- **Core closes the rule** after the builds of the request are released (`let_go_of_every_build`), and waits 5 seconds for it.

The Nix plugin is called NEL, for Nix Expression Language. It is a project of its own beside pynixd's other ones,
`pynixd/pynixd-nel/`, as `pynixd-containerfile` is, and it alone depends on huggorm:

- **It is imported at the start of pynixd**, on the main thread: Nix's garbage collector needs a thread that never ends.
  This costs 150 ms and 68 MiB, and only a daemon that has the plugin pays it.
- **Each rule has its own `AsyncEvalState`**, which evaluates on a thread of its own. To open one takes about 10 ms, and an
  answer 0.13 ms (2026-12-29). Requests do not wait for each other. The first one starts the marker threads of the collector,
  and they stay.
- **Pure and restricted evaluation**, no builds during evaluation, the store `dummy://`, and one directory mounted: nixpkgs'
  `lib`. Pure evaluation alone still downloads a file that a rule names with its hash. These settings of Nix count for the
  whole process. Nothing else in pynixd evaluates Nix.
- **The rule names its arguments**, `{ drv, lib }` or fewer, and gets them as with Nix's `--arg`. A name that no rule gets is an
  error when the rule opens.
- **A cancel** acts at the next function call of Nix, but not inside a long builtin: 8 s in the worst case tried.
- **`startup.prepare` runs before the first evaluator**: it needs a process with one thread.

### How it is installed

pynixd and the plugin must be in one Python environment. huggorm brings compiled code for one interpreter, and that is the
one pynixd runs on. So the environment is pynixd's own (`nixvenv`), with the same packages, and the plugin and huggorm
beside them. huggorm's generated half depends on anyio, and takes pynixd's fork of it (`nix/nel.nix`). huggorm's
`pythonSetWith`, as for the development shell, would build every package of pynixd a second time.

- **`packages.pynixd` does not change**: no huggorm, no larger closure.
- **`packages.pynixd-nel` is a second pynixd**, with the plugin in its environment and the same wrapper (`PYNIXD_AGENTS`,
  `krunVariables`). A host takes it with `services.pynixd.package`, and sets
  `rules.plugin.factory = "pynixd_nel:Nel"`. With the ordinary package, that setting fails the build of
  the host (`pynixd check-settings`), and not the start of pynixd.
- **The machines of a pool keep the ordinary pynixd.** Only the controller asks rules.
- `lib` is the `lib` of the nixpkgs that built the package (`PYNIXD_NEL_LIB`, which the wrapper sets). The option `lib` of the
  plugin names another one.

### When pynixd asks

In `EnsureDerivedPathGoal`, just before `_hold_ahead`: valid outputs, caches and realisations did not have the outputs, and
the inputs are not built yet. pynixd remembers the answer for the `.drv` path in the request, as two outputs of one
derivation are two goals. It checks at once that the pool exists and has the system and the features. So a wrong rule or a
wrong pool fails before hours of inputs, not after. pynixd checks the pool again when the build enters the queue.

A `builtin` derivation, such as `builtin:fetchurl`, runs in the daemon that has it. No pool names that system, so pynixd asks
nothing about it.

A derivation with content-addressed inputs can still turn out to need no build, after its inputs are there. A rule that
raises for it fails it all the same.

The route goes to `Scheduler.expect` and to `Scheduler.build_derivation`, in place of the pools from `reach`. A check
(`--rebuild`) or a repair builds here as always, and prints that its route does not count. A client that sends the build
itself (`BuildDerivation`, as a Nix daemon does with a builder) has no route: that request does not pass the goal.

### Only this pool

A route sets `pools` to one name, `builders` to none, and a new flag `not_here`. The first two are enough for all remote
stores. `not_here` takes out the local one, in one function that `rank_stores`, `_stores_of`, `_has_compatible_store`,
`_compatible_and_used_up`, `_start_waits` and `retryable_elsewhere` all ask. With it:

- `local_can_build` is false, so a build whose pool goes away or loses a feature fails and says so. It does not wait.
- `preferLocalBuild` and the client's `max-jobs` do not apply. `claim` finds no other store to keep it off.
- The build counts as demand also with `preferLocalBuild`, and without `pressure_wait`: no other store will ever take it.
- In `_lets_inputs_wait` it replaces the last question only, `builds_elsewhere`. The reasons to refuse stay ([](deferred-inputs.md)).
  Where inputs may wait, pynixd does not download what only the machine needs. That took 347 s for one large build.
- A client that waits is told why in each case: no capacity, the pool is full, the machine did not join, the back-off. Today
  it hears of the first only.

### When the machine is bought

**When the build enters the queue.** At that moment nothing but a machine is missing. A build is known to be needed before
its inputs are built, and that can take hours. A machine joins in 23 to 41 s on average (nixidae/nixidae#2407), so that is
all that an early start can win. A pool that wants those seconds says how long its machine may wait: `launch_ahead_seconds`
([](rent-early.md)).

A pool with `claim_weight` is the other exception, as today: it starts a machine for a backlog of enough work, and a build with a
route counts in the backlog of its own pool only.

### Others on the machine

A machine that a route started is paid for, so other builds may use it (the maintainer, 2026-12-28). `share = false` keeps
them off, for a measurement or a build that needs all cores.

- **A shared build starts no machine**: it never counts as demand.
- **It may run there although it lacks the pool's `mandatory_features`**, except `unsandboxed`. `steered_features` waives them
  for a machine that shares now, as it does for a client that names the pool. The machine is then one more store in the
  ranking, so a short build stays where its inputs are.
- **It is a guest** (`QueuedBuild.guest`) only when the pool would refuse it otherwise. A build that has the pool's
  `mandatory_features`, or any build for a pool that requires none, uses and rents the machine as before.
- **It never waits for the machine.** The waiver counts only while the machine has room. A build that no other store takes
  then fails at once, as it does with no machine. The trace then says that the machine has no room.
- **Builds with a route go first.** A scheduling pass places them before the others, and while one still waits for a machine that it
  could use, nothing else starts there. The builds that this keeps off wait as for a full machine, and count as demand only
  after the pool's `pressure_wait`.
- **A guest that runs is not stopped**, so a build with a route can wait for its slot. It does so for `pressure_wait`, and
  only then counts as short of a slot (`Want.waited`). At once, each build of a chain would rent a machine, because guests
  take the slot between two of them. Without an end, a guest of four hours would hold the build that the client rented for.
- **It does not keep the machine.** The idle time counts from the last build that is no guest, and a guest starts only before
  its end. So the machine stays up for the length of one guest more at most, or of those that run at once. Its outputs come to the
  controller at once, as a deferred one would keep the machine.
- **A machine shares** by the answer of the last build with a route that started there. A `single_use` pool never shares, and
  neither does a machine that no route used.

With `share = false`, the build waits for a machine with no other build, and nothing starts beside it, also no other build with a
route. While it waits, no build starts on a machine that it could use, so the machine empties. It goes before the other
builds with a route, whatever its name, else they would fill each machine first. In `decide`, such a build
needs all slots of a machine (`Want.alone`), and a machine that has one is full (`Held.full`). When several clients
want the build, one `false` is enough.

`pynixd-pool-only` says nothing about sharing: a machine that it started takes no guest.

A guest that AWS interrupts goes back to the queue, as any build of a builder that leaves. `Sharing` (`pynixd/sharing.py`) keeps
the answer beside the machine, in memory: a restart ends the machines too.

### Two clients want the same build

The queue runs a derivation once for all. A route is the wish of one client, so the build keeps the wish of each request
that holds it. pynixd looks at them again when a request joins, when one leaves, and when the build comes back to the queue:

- **All have a route**: the build runs on that pool only. With routes to two pools, the oldest one decides.
- **Otherwise the route rests.** The build goes where the oldest request without a route lets it go. A client with a
  route reads one line about it. A machine on its way may come for nothing.
- **A build that runs** goes on where it is.

So a client never waits for a machine that it did not ask for, also after AWS took a machine back in the middle of a build.

`pool.timeout` belongs to a request too. When it is over, that request lets go of the build (`release_build`), and only if
the build still waits. The build ends when nobody holds it.

### A hand-over

A build with `not_here` that waits makes pynixd refuse the hand-over and restart, as a live machine does today
(`handover_refusal`). It cannot go to the successor: that one names the systems of the stores that are up, not of its
pools, and the option does not travel with the build. The old process starts no machine, so it would wait for up to 24 hours.
A goal of the old process that brings such a build to the queue *during* a hand-over fails it, with a transient failure
that says to ask again.

### Steps

1. **Not here**, for a session: the option `pynixd-pool-only`, beside `pynixd-pool`. `not_here` in queue, placement, demand,
   state and hand-over, the wishes of each request, and the messages of a wait. It needs the repair of a machine that its build
   cannot use (nixidae/nixidae#2411) first. It has a use alone: today `--max-jobs 0` does this, and not over `ssh-ng://`.
2. **Routes**: `pynixd-rule`, `routes.py`, the wait of inputs, NEL, and the package `pynixd-nel`.
3. **Share.** Before it, only builds with a route use the machine, and a rule that sets the key fails as for an unknown key.

Each step is safe alone: without the options, nothing changes. Step 3 is the default for routes from its landing on.

A step is done when all of this holds:

| Step | Proof, beside its rows under [Tests](#tests) |
| --- | --- |
| nixidae/nixidae#2411 | the fault seen in a test of placement joined with `decide`, then gone |
| 1 | `tests.provisioning`, with vivarium as the cloud: a build that the controller could do runs on the machine |
| 2 | the same, with the package `pynixd-nel`: the rule sends one derivation to the machine, and its dependency builds here; with the same rule again, no machine starts |
| 3 | the same: a build with no rule runs on the machine while it is up, and starts none |
| each | the pages that it changes, a review of the diff against this page, and one full run of the guest suites with the slow tests |

A proof on real EC2 comes last, once a host runs the package: one small build in a small pool.

## Owners

| Thing | Made by | Changed by | Ended by |
| --- | --- | --- | --- |
| The plugin | pynixd's start | nobody | the end of pynixd |
| An open rule, with its evaluator and thread | the first goal of a request that must build | the first limit that passes marks it as ended | the request (`GoalEngine`), after it released its builds |
| The collector's marker threads, and memory that it keeps | the first evaluator | the collector | the end of pynixd. The plugin calls `release_memory()` when a rule that used much closes |
| The wish of a request on a `QueuedBuild` | `BuildQueue.enqueue`, under the queue's lock | nobody | `release_build`, or the build's end |
| Whether a machine shares | `Sharing`, when a build with a route starts there | the next one that starts there | the machine's end |
| The time that a request has waited | the goal, in `_wait_within_my_limits` | the goal | the goal |

No table and no file.

## Waits

| Who waits, for what | What ends it | The other side is cancelled | It raises or dies | It never answers | The one who waits is cancelled |
| --- | --- | --- | --- | --- | --- |
| A goal, for the rule to open or to answer | the evaluation ends | the rule closes only after the goals of its request | the build fails with the evaluator's words, and the next goal asks as usual. A crash is a crash of pynixd | 5 s, then a cancel; this build and each later one of the request fail. A long builtin ends first: no hard limit, [accepted](#open) | the evaluation is cancelled in the same way |
| A goal, for its turn on the rule's thread (huggorm's) | the goals before it have their answers | its question is dropped | the next one gets its turn | 5 s, once: after the first limit all fail at once | it leaves the line |
| The request, for its rule to close | the evaluation has ended | a thread: it cannot be cancelled from outside | it is logged | 5 s, then a cancel, and log `route_rule_stuck`. Inside a long builtin the request waits until that ends: no hard limit, [accepted](#open) | shielded for these 5 s, and as long as a builtin runs. A stop of pynixd waits too, until systemd kills it |
| A request with a route, for a machine | a machine of the pool joins with room | the launch fails: the provisioner tries again after 30 s, or later by its back-off, and the client reads why | the same. A machine that AWS takes back puts the build in the queue again; `pool.timeout` counts on | `pool.timeout`. Without it no limit: the client reads the reason, and a person ends it | its wish goes. The last one to leave takes the build out of the queue, and a machine on its way ends as idle |
| The same, when its machine fails the build and stays up | the machine counts as no room for this build, so another one starts | a machine | the same | the build gives up on two machines of the pool (`QueuedBuild.worth_a_launch`), then it fails. A fault that the machine answers counts for each store, so it may fail after one | as above |
| A build with a route, for a slot that a shared build has | the shared build ends, or another machine joins: after `pressure_wait`, one is rented, if the pool may have one more | its slot is free at once | the same | the limits of the shared build, which may be none; `pool.timeout` of the one that waits | its wish goes, as above |
| A hand-over, for a build that only a pool takes | it does not wait: refused before it starts, and such a build fails during it | nothing to wait for | nothing to wait for | nothing to wait for | nothing to wait for |

A restart of pynixd ends the request, as today. The client asks again and sends its rule again.

## Harm to others

- **A rule with no end** holds its own request and one thread. Other clients go on. While the collector runs, all stop: 1.8 ms
  with normal rules, 32 ms with 1 GiB kept.
- **A rule that eats memory** can end pynixd, and every build with it. That is not nothing. The maintainer accepted it for
  trusted clients on 2026-12-28.
- **A rule that matches everything** fills the pool. `max_instances` and `max_lifetime` limit the money. Other clients of
  that pool wait behind it, with no limit of their own. That is not nothing: see [Open](#open).
- **A shared build** runs on a machine that AWS can take back, and then starts again elsewhere. It loses at most its own run.
- **A client that joins** never waits for a machine that it did not ask for.
- **A build that takes longer than AWS leaves a machine alone** starts again each time, and is paid for each time. As for every
  pool today; nixidae/nixidae#2140 has it.
- **An untrusted client** cannot send one: `TRUSTED_ONLY`, as for `pynixd-pool`. Its option is dropped with Nix's warning.

## Seen from outside

| Failure | Shown by |
| --- | --- |
| The rule fails, or gives a wrong answer | the build fails with the evaluator's words; log `route_failed` |
| A rule takes too long | the build fails: `'pynixd-rule': the rule took longer than 5 s`; log `route_failed` |
| A rule uses up the memory | pynixd dies, and systemd starts it again. The log line `route_rule_opened`, with the client, is the last one |
| No machine comes | the client reads `waits for a machine of pool 'big': ...`, as today; `pynixd state` shows the pool, `not_here`, and how long each request still waits (`leaves_in_s`) |
| A rule matches nothing | the client reads `'pynixd-rule' says nothing about any of 57 builds` before the build starts |
| `pool.timeout` is over | the build fails with the last reason; log `route_timeout` |
| A route rests, as another client wants the build | one line to the client; log `route_rests` |
| A build ran here although a client had a route | the placement trace has the reason. Today the same trace says only that the local store won |

A counter `pynixd_routes_total` has the label `result`: `none`, `pool`, `builders`, `limits`, `sandbox`, `rests`, `timeout` and `failed`. Its label `source` says whose
rule it was: `host` or `client`, and `session` for a build that rests with `pynixd-pool-only`. When several rules are asked, `pool` counts for the one that decides, and
`none` for the others.

## Upgrade

- **Data**: no schema step. Routes live in memory.
- **An older pynixd that gets an option** of step 1 or 2 drops it with a warning, and builds as today. A client that must know
  first has no way to ask. A new name in the handshake is not worth it: a session that agreed on a name which an older
  version does not know stays in the old process at a hand-over, up to 24 hours.
- **The way back**: a waiting build is no problem, as the hand-over is refused. An idle session with the option that moves to an
  older version is lost, because `DaemonProxy._resume` raises on an option that it does not know. The client connects again.
  Step 1 makes `_resume` skip such a name, for later options.

## Tests

| Covers | Test | Without the change |
| --- | --- | --- |
| Not here | unit, placer: the local store is free, and the build has `preferLocalBuild` | it builds here |
| The pool narrows or goes while the build waits | unit, placer | it waits |
| No question and no launch for a valid or substituted output | unit, goal with a counting plugin; planted fault: ask at the start of the goal | one question |
| One launch, on a match only | `tests/provisioning/`, stand-in for EC2: a match and its dependency, both possible here | none |
| A machine fails the build and stays up | unit, placement joined with `decide` | no second launch, and the first is never idle |
| A rule hangs, raises, gives a wrong type, an unknown key or an unknown pool | unit, with a plugin made for the test; the inputs are not built | the goal never ends, or the build runs here |
| Two outputs of one derivation | unit: one question | two |
| The plan: where each build goes, none, or a wrong rule | unit, goal; `tests/provisioning/nel.py`, a dry run | silence |
| Requests join, leave, reach their timeout, and the build comes back to the queue | unit, hypothesis with a seed: at each step the build is `not_here` exactly when all wish it; planted fault: no new look when it comes back | a client waits for a machine that it did not ask for |
| Shared builds: no launch, give way to a route, none after the idle time, `share = false`, `unsandboxed` and `single_use` never | unit, placement joined with `decide` | no build shares, or one keeps the machine up |
| `pool.timeout` against a machine that joins in the same moment | unit, both orders | the build fails while it runs |
| A hand-over with a waiting build, and a build that arrives during one | `tests.upgrade`, a new phase | the drain lasts 24 h |
| The Nix plugin under uvloop: pure, no file, `lib`; cancel and close at each step; a collection while helpers start; the longest stop of the loop | its own package | |

These change: `test_provisioning_demand.py`, `test_command_options.py`, the [cloud builders](../guides/cloud-builders.md) guide
and [the path of a build](../architecture/build-derivation.md).

## Findings

Two reviews on 2026-12-28, one for faults and one for a simpler design: 33 findings. Those that changed the design:

| Finding | Answer | Reason |
| --- | --- | --- |
| A routed build cannot move at a hand-over, and waits for 24 h | accepted | true: the successor names no system that only a pool has. Now the hand-over is refused |
| One timeout for all clients: a client with none makes the first wait for ever | accepted | the timeout belongs to a request |
| A client that joins a *running* build waits for a new machine when AWS takes the first | accepted | each request keeps its wish, looked at again when the build comes back |
| `required_pool` repeats `pools` | accepted | one flag, `not_here`, is what was missing |
| A machine that failed the build counts as free for it, so none starts and it is never idle | accepted | true today for every pool: nixidae/nixidae#2411 |
| A plugin that hangs takes 5 s for each of 1,000 derivations | accepted | the first limit ends the rule |
| `BuildDerivation` does not pass `BuildDerivationGoal` | accepted | such a client has no route |
| The pool was checked only after the inputs were built | accepted | checked at the question |
| Step 1 had no user | accepted | it is an option now |
| `share` and `early` solve nothing under Problem | accepted for `early`, refused for `share` | the maintainer wants a rented machine to be shared by default |
| Two protocols where two functions do | accepted | |
| "Options go out before evaluation" is false | accepted | the table above has the true reasons |
| The collector stops the event loop | accepted, with a measurement | too short to refuse the plugin |
| Give `limit_reached` and the deadline to the scheduler's pass | refused | with a timeout for each request, the goal that waits already has a clock |
| Ask in the `BuildDerivation` handler too | refused | no client that sends it sends rules |

## Open

For the maintainer:

1. **One delay to accept**: a rule that matches everything holds up the other clients of its pool. It needs a trusted client.

Decided by the maintainer on 2026-12-28: the rule runs in a plugin of pynixd, not in pynix; Nix is the first language; a machine is shared by default,
with the builds of every client and over the pool's `mandatory_features`; a route rests when another client wants the
build without it. A key of the route can change the last one later.

Left out on purpose, as only trusted clients send rules (the maintainer, 2026-12-28):

- **No limit on memory.** One line of Nix reached 12 GiB. nixidae/nixidae#2412 looks for a limit in huggorm, for time too. If there
  is none, the plugin can move its evaluator to a process of its own.
- **No hard limit on time**: the cancel after 5 s does not stop a long builtin, and neither does a client that leaves. Tried on
  2026-12-29: `builtins.match "(a|aa|a)*b"` on 22 letters `a` held its request for 25 s after a cancel, and two letters more
  for over a minute. The event loop went on. A way out is an evaluation that its request can leave behind, with its thread. For CEL: 128 characters took 404 ms, each
  nested loop more takes ten times that, and cel-python has no cost limit. A limit there belongs in that library.
- **No limit on the length of a rule**, but Linux's 128 KiB for one argument, and no list of allowed functions.
- **Rules for untrusted clients** need all three first.
- **A machine before the inputs are there** (`pool.early`), and **a rule in the settings of a pool**.
- **`--foption NAME FILE` in pynix**, which reads an option from a file, for rules that are long or used often. It gets an
  issue when this is built. Until then: `--option pynixd-rule "$(cat rule.nix)"`.
- **`NIX_CONFIG` and `nix.conf`** change a rule: `#` ends the line, and blanks become one. Use `--option`.
- **Builds inside a build** (recursive Nix) carry no client options, so no route.

Until it is built, `--option pynixd-pool big --option max-jobs 0` on the local socket sends a whole session to a pool.
It has not been tried on a real one.
