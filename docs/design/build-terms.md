# The terms of a build

Status (2026-12-29): reviewed twice, nixidae/nixidae#2410. All steps are built: `limits.memory`, `sandbox.plugins` and the kind `extra`. This is step 6 of [what a rule decides](rules.md).

The *terms* of a build are what it must get from its builder and what its derivation does not say: a memory limit, or a plugin that adds a path or a
variable. A rule sets them. A builder builds with the terms, or not at all.

## Problem

A rule can choose a place and Nix's three limits. It cannot limit the memory of a build. And a cache directory needs a derivation that requires the
feature `impure-cache`, which moves its output path.

`SetOptions`, which carries the three limits to a builder, does not fit. pynixd and Nix ignore a setting that they do not know, with a warning. A build that
must see a cache would build without it, for hours, and say so in one line.

## What exists

| Part | Where | Use here |
| --- | --- | --- |
| `BuildGrant`: which paths the SSH key of a build pod may add | `build_grant.py` | another thing with a similar name. So this page says *terms*, and [](plugins.md) means the same by "a grant sent with each build" |
| pynixd's own operations | `daemon_extensions/`, `WireRequest.is_extension` | the carrier |
| Features: placement, a pool's prediction, `PoolProof`, builders that dial in, a successor | `effective_required_features`, `supports_derivation` | which builder can hold a term |
| Plugins of a store, empty by default, sent to a pool's machines | `derivation_plugins`: settings, join ticket, installer | what the host allows |
| What a plugin adds: paths and variables | `SandboxAdditions` | the same |
| A mount that is a clone, with its own flags and owners | `clone_mount.mount_clone` | paths of the host |
| Outputs for which pynixd does not answer | `vouched_for`, `unvouched`, a row in `PynixdHeldBy` | outputs of a build that a rule gave a plugin, with `rules.sign_plugin_outputs = false` |
| One cgroup for each build, ended as a whole when memory ends | `cgroup.build_cgroup`, `memory.oom.group` | `memory.max` goes here. Today only all builds together have a limit (`memory_floor.py`) |
| The size of a build pod | `pod_size.py` | not in this step: a pod takes no terms |
| An allow-list of host paths that a derivation asks for | `allowed-impure-host-deps`, `__impureHostDeps` | the derivation has to ask, and it has no read-only mode |

## Options

**What carries the terms.** The question is what happens when a sender forgets a check, or a builder is old.

| Option | | An old pynixd or a Nix daemon | A sender that forgets |
| --- | --- | --- | --- |
| An operation of its own, `BuildWithTerms`: a `BuildDerivation` with one more field | chosen | does not know the operation: an error, no build | cannot forget. The queue holds the request with its terms, and the request knows its own operation |
| A `pynixd-` override in `SetOptions`, and a name in the handshake | refused | a warning, and it builds without the terms | builds without the terms |
| A required feature added to the derivation on the wire | refused | refuses, as a missing feature | builds without the terms. And the builder has to take it out again byte for byte, also from `__json`, or the build sees it |
| Nix's own `extra-sandbox-paths` and `impure-env` | refused | builds with the paths; `impure-env` reaches fixed-output builds only | no list of what is allowed, no read-only, signed outputs, nothing for memory |

**Who writes a path or a variable**

| Option | | |
| --- | --- | --- |
| The settings define it as a plugin with a name, and a rule gives the name | chosen | reviewed with the host. One list says what exists *and* what is allowed. A machine without it lacks a feature, so placement knows |
| The rule writes it, and `rules.allow` has lists of names and directories | refused | the first draft. It needs a second list for each machine, a field in the ticket that stops each older installer, a check of each path at each build, and a second kind of capability in 20 places. It gains a path or a value that a rule computes, and nobody has a case for that |

## Design

```nix
# the settings of a machine that builds, or of a pool
derivation_plugins = [
  { kind = "impure-cache"; }
  { kind = "extra"; name = "sccache"; env.SCCACHE_DIR = "/build/sccache";
    paths = [ { source = "/var/cache/sccache"; target = "/build/sccache"; write = true; } ]; }
];

# a rule
{ limits.memory = 16 * 1024 * 1024 * 1024; sandbox.plugins = [ "extra-sccache" ]; }
```

### Terms are features beside the derivation

A term needs features of the builder: `pynixd-memory-limit`, or the feature of the plugin (`impure-cache`) and `pynixd-rule-plugins`. The features of a build are those that its derivation requires and those of its terms.
`effective_required_features` takes the request in place of the derivation, so all that ask it get both. The derivation itself does not change, and the build does not see them.
`derivation_features` reads the derivation alone: for the facts of a rule, which come before the ruling.

- **Why a plugin needs two.** A derivation can require the feature of a plugin too. So a pynixd that does not read plugins from terms offers it as well: an older one in front of the
  builders, or one that knows only the memory limit. `pynixd-rule-plugins` says that the builder reads them.
- A pool predicts the features of its plugins as today, `pynixd-rule-plugins` when it has any, and `pynixd-memory-limit` for Linux machines. A machine that joins without a feature corrects this: after two of them `PoolProof` drops the feature, the machine ends, and the build fails with the reason.
  A template can pin an old installer, so this is no rare case.
- **Nobody declares such a feature.** A pool's ticket names the pool's features, and a machine repeats them as its own. An older installer would claim what it cannot do.
  So the ticket, the registration and `system-features` in nix.conf do not count for it. Only the sandbox itself offers it.
- A store with no feature matrix takes any feature today, except `kvm` and `apple-virt`. The features of terms join these two.
- Two readers run before there is a request: `Scheduler.expect`, and the goal that defers its inputs. Both get the terms of the ruling.

### The operation

`BuildWithTermsRequest` is a `BuildDerivationRequest` with the field `terms`: JSON text, read by a strict model. An unknown key fails the build, and the error has the message of the model without the input.

- `EnsureDerivedPathGoal` makes it once. Queue, placement, execution and wire handle one object.
- **Administrators only.** The handler refuses each other client before it does anything, as the delta operations do. A name that is missing in a handshake stops nobody. The operation is named to administrators only.
- A machine of a pool serves the instance in front with no scheduler of its own (`schedule_mode = proxy`). Its sandbox reads the terms itself, and refuses a build when it lacks one.
  A store whose builds go to a Nix daemon refuses each build with terms.
- Each pynixd that knows the operation names it, also one that builds nothing itself: it passes the terms on. The *features* say who can hold a term.
  An older instance in front of a builder repeats the builder's features and does not know the operation. So without the name, the sender drops the features of terms from what that instance offers (`advertised_matrix`).
- The terms are part of the key of a build goal. Two derivations of one request can resolve to the same build, and today the limits of the last one win there. With the key, both reach the queue, and it decides.
- A hand-over: a successor without the operation is no candidate, and the build stays with the old process.

### Memory

`limits.memory` is a whole number of bytes, from 64 MiB. The builder writes it to `memory.max` of the build's cgroup, and 0 to `memory.swap.max`: with swap, a build at its limit gets slow and does not end.

- **Never more than without the key.** The floor of the machine and the limit of all builds stay above it.
- **Cores.** `choose_cores` gets the smaller of the room and the limit, and reserves the smaller of the expected peak and the limit.
- **At its own limit** the kernel ends the whole build. pynixd builds again here with half of the cores, down to one, and then the build fails for good. No other machine and no wait for more room helps, as the limit is the same there.
  Today each OOM kill counts as a shortage of the machine (`out_of_room`, `killed_for_memory`), and one that is not halved here goes to another store. So the build needs to know *whose* limit it met: `oom` in `memory.events.local` of its cgroup says it. `oom_kill` does not: it counts a kill for the limit of a parent too (measured in seven cases, kernel 7.3).
  The message of such an end has no lines of the log: pynixd in front reads faults of a machine in the words of a message, and a log can say `Killed`.
- **A kill by the machine's floor** stays what it is today, and its error does not name the rule.
- **The history** keeps the kill: the build needs more than this at these cores, also without the rule.
- **No cgroup**, or builds in a VM: the machine lacks the feature. When the cgroup of one build cannot be made, or its limit not written, this build fails here, as a fault of the machine.
- **Two clients**: the first one's limit counts, as with `cores`.

### Plugins from a rule

`sandbox.plugins` is a list of names. A name is the feature that the plugin serves: that is what each pynixd sees of the others. One that the derivation requires itself is left out.

- **A plugin sees no difference.** `impure-cache` still reads its key from `impureCacheKey` in the derivation. So a recipe can name its cache, work without it, and get it by a rule on the machines that have one.
- **`extra`** is a built-in kind (`builder/extra.py`): `name`, `env`, `paths`. It adds and does nothing else, so a build can have several of them beside one other plugin. Two that give the same variable or path are an error in the settings.
- **The feature of an `extra` is `extra-` and its name**, and a rule writes it so. The prefix keeps a plugin with the name `kvm` from granting that feature. And it tells each pynixd the kind from the feature alone, also
  one that knows a plugin only from the features of a builder, and has to say before the inputs whether two plugins go together.
- **What no builder can do fails before the inputs** (`rule_plugins.added_plugins`): a name that neither this host, nor a store, nor a pool has; two plugins; no `impureCacheKey` for `impure-cache`. While a builder of
  the settings has not said what it has, a name can be its plugin, and the build fails later, for lack of a store. The builder checks again.
- **Only in pynixd's sandbox on the host.** A build without the sandbox (`__noChroot`, a fixed output with `sandbox = relaxed`), in a VM or by an external builder has no place to add a path. It fails for good, as nearly each such cause is in the derivation. A host with `sandbox = false` does not offer `pynixd-rule-plugins`.
- **With `rules.sign_plugin_outputs = false`, only outputs whose path is known before the build.** Others fail, as for the feature `unsandboxed`: the row that keeps them unsigned is written before the build.

**Variables.** A name that the build has already fails it: a name in its environment, an attribute, one in `passAsFile`, an output. The builder checks this, not the pynixd in front: only the builder has the settings of the plugin. A structured attribute counts too, as stdenv reads `.attrs.sh` over the environment. Values stay out of the log. They are no secret all the same: the settings are in the store, and the build can print them.

**Paths.** The settings check each target: absolute, without `..`, one name below `/build`, or outside each path that the sandbox makes itself (the store, `/build`, `/proc`, `/sys`, `/dev`, `/etc`, `/bin`, `/tmp`).
With another `sandbox-build-dir` in nix.conf a target below `/build` is outside the build directory, as the tree of `impure-cache` is.
The builder checks it again against what this build has there: a store path, a `sandbox-paths` entry of nix.conf, a path of the other plugin.
pynixd opens `source` with the walk of `trusted_file.py`, so nobody but root or pynixd's user can put another directory there. A source that is missing fails the build. Only `write` makes the directory, empty, as `impure-cache` does.
Such a failure of a source is final for a build that got the plugin from a rule: each machine of a pool has the same settings, and a second one would cost money and fail too.
The mount is a private clone with `nosuid`, `nodev` and, without `write`, read-only for the whole tree. The owners stay as they are then, so a file for root alone stays closed. With `write`, it shows root's files as the build user's, and those of no other user, also to a `uid-range` build. `nosuid` is on the clone alone, so nobody else may be able to open the directory itself: `write` needs mode 0700. A build user is another one each time, and with `auto-allocate-uids` there is no group for all of them. Two builds can write there at the same time; a tree for one build at a time is `impure-cache`.

### Outputs

A plugin from a rule can change an output, and not its path. The setting `rules.sign_plugin_outputs` decides who answers for such an output. The maintainer chose the default on 2026-12-29:

- **`true`, the default.** pynixd treats it as the output of any build of a trusted client: signature, post-build hook, caches, a store in a bucket. No row, and also a floating output. Only a trusted client's builds
  meet a rule, and such a client can put any content at any path already. The cost: when a plugin changes what a build writes, other machines take the changed output, and nothing on it says so.
- **`false`.** pynixd does not answer for it, as the table says. When the *derivation* requires the plugin, its path names the plugin, and pynixd signs it all the same.

The instance that asks the rule decides, not the builder. With `false` the terms say `unsigned`, so a builder, the request that joined and a successor all read the same answer. With `true` the terms have no
such key, and a builder signs and runs its hook as for each build.

A change of the setting changes no output that is there. One with a row keeps it until a build makes it again.

| Reader | With a plugin from a rule and `false` |
| --- | --- |
| the signature on a pulled output and on a realisation, the post-build hook, deferred outputs | as for `unsandboxed`, by the same test |
| the signature and the hook of a build on this host and on the builder | none. New: the settings of this build have no `secret_key_files` and no `post_build_hook` |
| the stores that take each built output (`_hand_on_built_outputs`, the cache of GitHub Actions) | nothing. New |
| the row `unvouched` | one for each output, written before the build, also here. Not for an output that is there already, and not for a check: these stay as they are |
| a plain build of a path with a row | takes the row away once the new output is here: without that, a path stays unsigned after the rule is gone. Only for an output that neither this host nor the builder had before the build. A builder that has the old one keeps it, and its answer does not say so |
| a build with such an old output beside a new one | signs, hooks and hands on the new one alone |
| a plain check of a path with a row | signs nothing, and the row stays: the old output is the one that is here |
| a request that joined the build of another one | asks the row before it signs a realisation, as its own request has no plugin |
| a store in a bucket, which signs each path | not together with such a plugin: `sandbox.plugins` fails there, as `allow_no_chroot` does in the settings, and a builder with such a store does not offer `pynixd-rule-plugins` |

An output is valid on this host, as each built path is. A build that uses it is signed.

**What stays open.** Two pynixd that share one builder know nothing of each other's rows. When one built a path with a plugin there, and the other one then asks the builder for the plain build, it
gets that output and signs it. This needs two controllers with different rules, one builder that lives longer than a build, and the same derivation.
A plain build takes the row away after its output is valid, so a cold tier can upload that output in between, without a signature. The other order is worse: a build that fails would lose the row, and the next one could
sign the old output of a builder. A path that was deleted and then comes from a cache keeps its row too: it has the signatures of the cache, and none of pynixd's.

### Two clients

The first request runs, and the others join, as for a place. A client whose own terms do not count reads a line that says so.

[](rules.md) wanted an error for a client that asks for other terms. But the error depends on who came first. A moment later this client would take the same output from the store, with no error at all.

## Waits

| Who waits, for what | What ends it | The other side is cancelled | It raises or dies | It never answers | The one who waits is cancelled |
| --- | --- | --- | --- | --- | --- |
| A build with terms, for a builder with the features | one has room | no builder and no pool has them: the build fails and names the term | tried on another one | `unreachable_wait`, `pool.timeout`; two machines without the feature | leaves the queue |
| A build, for the lock of its cache key | the other build of the key ends | the lock is free when its holder's process ends | the same | the other build's `timeout`. Without one, no end, as today | the thread that waits stays, gets the lock later and frees it (step 1) |
| The builder, for the mount of a path | the kernel | – | the build fails | a dead network mount: 10 s for the walk and the mount, then the build fails. The thread stays, and takes its own clone away when it gets one. A stop of pynixd waits for that thread, until systemd kills it | the clone is taken away in a shielded end |

## Harm to others

- **A small memory limit** costs up to log₂(cores) more builds before it fails.
- **A path with `write`** lets one build change what the next one reads. The settings say so.
- **Trust.** A trusted client can use each plugin of a store today, by a derivation that requires it. So a rule opens nothing new, also with `enforce_sandbox`, where the settings decide which plugins exist.

## Seen from outside

| | |
| --- | --- |
| A build with terms | the plan, `route_taken`, `pynixd state` and the builder's log (`build_terms`) name them: `a memory limit of 16 GiB` |
| Nobody can hold a term | the build fails and names the term, and for a plugin the setting `derivation_plugins` |
| A build that ends at its limit | `ended by the memory limit of 16 GiB, set by 'FILE'` |

## Upgrade

- No table and no ticket field changes. An older installer does not know the kind `extra`: its pynixd does not start with it, so a pool that gets the first `extra` needs a new installer. The guide says so.
- An older builder names neither the feature nor the operation, and gets no such build. One of step 2 names the operation and the feature `impure-cache`, and not `pynixd-rule-plugins`. It refuses each key of the terms
  that it does not know, so a term that is not set is not on the wire. When such a one stands *in front of* newer builders, it repeats their features, `pynixd-rule-plugins` too, and then refuses the build with an error that names
  the key. So update the instance in front first.
- A builder that was built between step 3 and the setting refuses the key `unsigned` by name, and never signs such an output itself. No release has that state.
- The way back: an older pynixd refuses `rules.sign_plugin_outputs`, the kind `extra`, `limits.memory` and `sandbox`, each by name. The old generation has none of them.

## Tests

| What | How it fails without the change |
| --- | --- |
| The carrier | a peer with an older handshake and a Nix daemon: the build does not run there. The operation is read on the wire. An untrusted client that sends it raw: refused |
| A pool whose machines lack the feature | two machines, then the build fails; no third launch, and no machine stays |
| The features | every caller of `effective_required_features`, by its type; a store with no matrix; `expect`; deferred inputs |
| Memory, on a real cgroup | 200 MiB with a limit of 100: two halvings from four cores, then the end with its words, with and without a memory floor and another build, and no other store is asked. The same build without the limit passes |
| No cgroup, or `memory.max` cannot be written | the build fails |
| Paths, on real mounts (suite `root`) | read-only also for a mount below; `nosuid`; two build users one after the other; a missing source; each refused target; the clone is gone after a build that passes, fails and is cancelled |
| No sandbox | `__noChroot`, a fixed output under `relaxed`, a VM: each fails |
| Variables | each way to have the name already, with and without structured attributes |
| Outputs | with `true`, the signature and the hook, no row, and a floating output. With `false`, each row of the table, here and on a builder; the row goes away after a plain build; a floating output |
| Two clients, and two derivations of one client that resolve to one | who runs, and who reads the line |
| A hand-over | a successor with and without the operation |

## Steps

1. The lock of `impure-cache`, by itself. Built: a build that was cancelled while it waited kept the key for ever.
2. The operation, the features, and `limits.memory`. Built.
3. `sandbox.plugins` for the plugins of today, with the outputs. Built. The page on [trust](../trust.md) changed in the same commit.
4. The kind `extra`. Built.

## Findings

Two reviews on 2026-12-29, one for faults and one for a simpler design. Each was compared with the code.

| Finding | Answer | Reason |
| --- | --- | --- |
| A machine without a named capability is no candidate and never ends; the build waits for ever, or machines start without end | accepted | true: `worth_a_launch` counts failures only. Features have `PoolProof` |
| Use features in place of a second kind of name | accepted | 20 places ask for features already |
| Use `derivation_plugins` in place of `rules.allow` | accepted | one list for each machine, which travels already |
| `rules.allow` in the ticket stops each older installer, also for builds with no terms | accepted | true. The field is gone |
| A refusal by the builder counts as the machine's fault and rents a second one | accepted | what the machine lacks is a feature now; what the rule does wrong fails before the inputs |
| A path that others can write fails pynixd's own check, and no group fits `auto-allocate-uids` | accepted | true. The mount maps the owner |
| The lock of a cache key is lost when the one who waits is cancelled | accepted | true today. Repaired first |
| A build without the sandbox loses the paths and says nothing | accepted | it fails |
| A kill at the build's own limit is taken for a shortage of the machine | accepted | `memory.events.local` |
| Two derivations of one request that resolve to one build: one loses its terms | accepted | the terms are in the key |
| Floating outputs, a bucket store, and a row that never goes away | accepted | each has its row above |
| Names in structured attributes; targets such as `/build` | accepted | listed |
| The operation must refuse untrusted clients itself; an instance that builds nothing has to name it | accepted | true |
| Options for a plugin from a rule, such as the key of a cache | dropped | the one real key is a hash of the sources and the tools. A rule cannot compute it, and a constant key gives a wrong cache |
| An error for a second client with other terms | dropped | it depends on who came first |
| Do the plugins before the memory | refused | Domicile keeps its cached build a derivation of its own on purpose, so the plugins have no user today either. The memory limit is smaller and proves the operation |
| Drop variables | refused | the maintainer asked for them. They are part of `extra` |

A review of the code of step 2, on the same day:

| Finding | Answer | Reason |
| --- | --- | --- |
| A rule's `timeout` is blamed for a failed build whose log says `timed out after 60 seconds` | accepted | the status decides now, and the words of the memory limit are read only where pynixd writes them |
| Nothing on the builder names the terms | accepted | `build_terms` in the log, and `terms` in `pynixd state` |
| A builder with `systems` in the settings never offers a term | accepted | its handshake decides about terms, whatever the settings say |
| A build that the machine killed asks for more room than its limit | accepted | capped, as in placement |
| A builder fetches a fixed-output input again without the limit | documented | no rule is asked for such a download, and each limit is lost there. The guide says so |

A review of the code of step 3, on the same day:

| Finding | Answer | Reason |
| --- | --- | --- |
| A plain build takes the row away before it runs. When it fails, the next one can sign the old output of a builder | accepted | the row goes after the output is here |
| With several outputs, one answer counts for all: an old output is signed beside a new one | accepted | each output counts for itself, and pynixd asks the builder which ones it has |
| A rule fails while a builder that dials in is away | accepted | what such a builder had counts |
| A derivation that requires the plugin itself fails when its only builder is an older one | accepted | such a name is left out before the check |
| A host with `sandbox = false` offers the plugins and then fails the build | accepted | it does not offer them |
| An instance of step 2 in front of newer builders | documented | above |
| A plain check of an output that a plugin changed signs the old one, and hands it to the hook and the caches | accepted | found by a planted fault that no test saw. A check asks the rows too |

Building step 4, on the same day:

| Finding | Answer | Reason |
| --- | --- | --- |
| On the mount of `impure-cache`, a build with an ordinary build user can change files and make none | repaired | the mount mapped root's group to the number of the *user*, and the kernel makes a file only when the group of the process has a mapping. With `auto-allocate-uids` both numbers are equal, so Domicile's builds never met it |
| Taking the clone away also unmounted what the host has below the source, for each program | repaired | a clone is a peer of its source, and `/` is shared under systemd. The clone is private now. `impure-cache` had it too, for a tree with a mount in it |
| The names of structured attributes were not all looked at | repaired | the builder keeps only those that Nix knows. The check reads the text again |

A review of the code of step 4, on the same day:

| Finding | Answer | Reason |
| --- | --- | --- |
| stdenv exports the names in the structured attribute `env` over the environment, and nobody looks at them | accepted | each of them counts |
| The shared pool of threads can be full. A deadline then ends the wait for a place: a clone stays, or the lock of a cache | accepted | each such call has a place of its own, in `impure-cache` too |
| An untrusted client can require an `extra` that only a builder or a pool has | accepted | the prefix says what it is, so the instance in front refuses it. For the other kinds see nixidae/nixidae#1953 |
| A `uid-range` build with `write` gets the files of each user of the machine, and a build without the syscall filter can leave a setuid file of root | accepted | the mount maps root alone, and `write` needs a directory with mode 0700 |
| A target with more than one name below `/build` leaves a directory of root above it | accepted | one name only |
| A builtin such as `builtin:fetchurl` runs no program and gets no variable | accepted | it fails before the inputs |
| No memory or no descriptor counts as final | accepted | only what the settings cause is final |
| A pynixd that was killed leaves its clones | accepted | the name of a clone holds the number of its process, and the next clone takes those of dead ones away |
| `PATH` and others in `env` fail each build | accepted | refused in the settings |
| A source above pynixd's own state holds the clones of all builds | accepted | the start refuses it |
| A target below another `sandbox-build-dir` than `/build` | documented | below |
| A source that never answers holds its thread, also at a stop | documented | below |

Found live, on 2026-12-30:

| Finding | Answer | Reason |
| --- | --- | --- |
| A host whose settings name `system_features` refuses `limits.memory` and `sandbox.plugins` | repaired | such a store proves nothing at its start, so nobody asked its sandbox which terms it holds. The same fault was repaired for remote stores in step 2, and the tests used a host without the setting |

## Open

Nothing. The maintainer decided on 2026-12-29 that pynixd signs and pushes an output of a build that a rule gave a plugin, with a setting to turn it off ([Outputs](#outputs)).
