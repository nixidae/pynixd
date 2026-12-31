# Customize where each build runs

pynixd normally picks the machine for a build. With a **rule**, you decide for single builds. A rule
is a small function in Nix. The host has it in a file, for every command, or you send it with one command. pynixd asks it
about each derivation that it must really build, and the answer can send that build to a [pool](cloud-builders.md) of rented machines, keep it
on [certain builders](#choose-the-place), [limit its cores and its time](#limit-a-build), or [refuse it](#refuse-a-build). Every other build goes where it always goes.

No output path changes, because the rule is not part of any derivation. The feature is called NEL, for
Nix Expression Language.

## Example: only Chromium rents a machine

[Domicile](https://github.com/domicile-os/domicile) is a desktop with its own build of Chromium. A phone
that runs it needs about a hundred `aarch64-linux` builds, and most take seconds. The Chromium build takes hours on a
small machine. So Chromium goes to a large rented machine, and the rest stays on the machines that are there anyway:

```{literalinclude} chromium-pool.nix
:language: nix
```

The host has the file in its [settings](#what-you-need), so no command has to name it:

```console
$ pynix build --file . --attr phone
'/nix/store/…-chromium-pool.nix' sends 'chromium-unwrapped-151.0' to pool 'arm-big'
```

What happens depends on what is missing:

| State | Effect |
| --- | --- |
| Chromium is in the store or in a cache | no machine starts, also when 50 other builds run |
| Chromium must be built | its dependencies build as usual. Then pynixd rents a machine, builds Chromium there, and copies the result back |
| Other builds wait while that machine is up | they [may use it](#who-else-uses-the-machine), but do not keep it up |

Without the rule, the command named the whole pool (`--builders pynixd-pool://arm-big`). Then each small
change to the phone rented the large machine, for builds of a few seconds.

## What you need

- **A pool that works.** [Start builders in a cloud](cloud-builders.md) makes one.
- **The package `pynixd-nel`.** It is pynixd with Nix's evaluator in it. Only the pynixd
  that you send builds to needs it; the rented machines do not. It is always built with
  nixidae's own nixpkgs, also when you pass yours: the evaluator is tested with that one.

  ```{literalinclude} build-routes.nix
  :language: nix
  ```

- **A client that Nix trusts**, on the socket or over [SSH](ssh-clients.md). pynixd asks no rule for
  the builds of an untrusted client, and takes none from it.

## The rules of the host

`rules.files` is a list, with one rule in each file. pynixd reads the files when it starts. A changed file counts after
the next reload of pynixd, which a NixOS switch does by itself. A rule with a syntax error fails the build of the
system, and the running pynixd stays.

**Who decides.** pynixd asks each file, in the order of the list. The last rule that names a place, a pool or builders, decides where the build runs.
What you say with a command goes before the files: first [a rule of your own](#a-rule-for-one-command), then `--builders`,
`pynixd-pool` and `pynixd-pool-only`. [Limits](#limit-a-build) have another order.

**To go on without them.** `--option pynixd-host-rules false` leaves the files out for one command. The client must send pynixd's
options, as `pynix` does. For the whole host, start pynixd with `PYNIXD_RULES='{"files": []}'` in its environment.

**Only when a command asks for them.** Set `rules.enabled = false`. Then the files count only for a command with
`--option pynixd-host-rules true`. Only a trusted client can use this option, in both directions.

**When one fails.** The command that builds prints Nix's message with the name of the file, and so does its dry run. The log of
pynixd has the same text: `route_failed` for a build, `route_plan_failed` for a dry run, and `host_rules_refused` when pynixd does not
start with a file.

**Who may write them.** ([What pynixd trusts](../trust.md) has the reasons.) A rule runs in pynixd's process, as root. So pynixd refuses a file that somebody else than root, or the user
that pynixd runs as, can change. The same is true for each directory and each link on the way to it. A file in the Nix store is
always good. A file in your home directory is not, and neither is one in a
ConfigMap or Secret that Kubernetes mounts as a directory, which is open to everybody: mount the single file (`subPath`). The error names the part that is open:

```text
rules.files: pynixd does not use '/srv/rules/pool.nix': group 100 can write '/srv/rules' (mode 0775)
```

**It is no lock.** When an untrusted client wants the same build at the same time, the build may run here.

## A rule for one command

Send the rule with the option `pynixd-rule`. The host needs the plugin for it, and no file:

```console
$ pynix build --option pynixd-rule "$(cat chromium-pool.nix)" --file . --attr phone
```

Only a [trusted client](../trust.md) can send one. Your shell reads the file and sends its text, so pynixd does not ask who
can change that file.

### Build on the rules of the host

A rule of the host can mark a derivation with **labels**. The rules that come after it get them as the argument `labels`, and the rule of your command is the last one. So the file on the host says
once how to find the engine:

```nix
{ drv, lib }:
lib.optionalAttrs (drv.pname == "chromium-unwrapped" && lib.elem "big-parallel" drv.features) {
  pool.name = "arm-big";
  labels.engine = true;
}
```

and a command adds only what it wants for the engine:

```console
$ pynix build --file . --attr phone --option pynixd-rule '{ labels, ... }: if labels ? engine then { limits.cores = 64; } else { }'
```

- A label is a name with any value. pynixd does nothing with it, and the build does not see it, so no output path changes.
- Write `labels ? engine`. Each derivation without the label comes to your rule too, and there `labels.engine` alone is an error.
- With `--option pynixd-host-rules false` there are no labels.
- Your rule can print them, so a file of the host puts no secret there.

### Which clients can send one

The client must send pynixd's options, as `pynix` does. A stock `nix` drops
options that it does not know. It can send the rule over SSH, see [below](#from-a-stock-nix).

## Write a rule

The rule is a function. It gets one derivation, and nixpkgs' `lib` if it asks for it. pynixd asks it once for each
derivation whose outputs are in no store and no cache, before the dependencies of that derivation are built. The rule
does not see the rest of the build, so it cannot say "all of this, if Chromium is in it".

It answers with an attribute set:

| Answer | Effect |
| --- | --- |
| `{ }` | pynixd places the build as usual |
| `pool.name` | the build runs on a machine of this pool and nowhere else |
| `pool.next` | more pools, for when that one has no machine to give |
| `pool.only` | `false` lets each other builder take the build too |
| `builders` | the build runs on these builders and nowhere else. `local` is this host |
| `pool.share` | `false` gives the build a machine with nothing else on it. Without it, [others may use the machine](#who-else-uses-the-machine) |
| `pool.timeout` | the seconds to wait for a machine; then the build fails. Without it, the build waits until you stop it |
| `limits.cores` | the cores that the build uses |
| `limits.timeout` | the seconds that the build may run |
| `limits.maxSilent` | the seconds that the build may print nothing |
| `limits.memory` | the bytes of memory that the build may use |
| `labels` | marks for the rules that come after, such as [the one of a command](#build-on-the-rules-of-the-host) |
| `sandbox.plugins` | plugins that the build gets in its sandbox, such as a cache directory. `rules.sign_plugin_outputs` says whether pynixd signs what it makes |
| `sandbox.tree` | [which saved tree](#name-the-saved-tree-of-a-build) the build starts from and saves, for the plugin `impure-cache` |

Any other key fails the build, so a spelling mistake does not build Chromium in the wrong
place. These are all the answers today, with [`throw`](#refuse-a-build). An answer has `pool` or `builders`, not both.
nixidae/nixidae#2410 collects ideas for more.

It decides from facts about the derivation (`drv`) and about who waits for it (`client`), and from the marks of the rules before it (`labels`): the name, the system, the inputs, the time
and memory of the builds before, and more. [What a rule gets and answers](../rules.md) lists them all.

**Look up the right name.** In nixpkgs, `chromium` is a small wrapper that builds in seconds. The
large build is its dependency `chromium-unwrapped`. The [dry run](#try-it-without-a-machine)
shows the names.

**Do not match on the name alone.** Every client's builds come to a rule of the host, and any derivation can have any name. A test
that is called `chromium-unwrapped` then rents the large machine for a second of work. So ask for something else that only the large
build has: a feature such as `big-parallel`, an attribute of its recipe, or an input.

## Try it without a machine

A dry run asks the rule about each build, and rents nothing:

```console
$ pynix build --dry-run --file . --attr chromium --option pynixd-rule "$(cat chromium-pool.nix)"
'pynixd-rule' sends 1 of 57 builds to pool 'arm-big': chromium-unwrapped-151.0
```

`says nothing about any of 57 builds` means that the rule matches nothing. A stock `nix` prints the line before each real build
too; `pynix` prints it for a dry run only. A rule of the host prints its line only when it sends or limits something.

Then leave out `--dry-run`. The client reads why the build waits, and
`sudo pynixd state` shows the machine under `provisioning`, and under `builds` the pool, the rule that named it (`rule`) and
the seconds that each request still waits (`leaves_in_s`).

## More rules

One rule for two systems, each with its own pool:

```nix
{ drv, lib }:
let
  pools = {
    x86_64-linux = "x86-big";
    aarch64-linux = "arm-big";
  };
in
lib.optionalAttrs (drv.pname == "chromium-unwrapped" && pools ? ${drv.system}) {
  pool.name = pools.${drv.system};
}
```

Every build that took more than an hour before:

```nix
{ drv, ... }: if drv.expectedSeconds != null && drv.expectedSeconds > 3600 then { pool.name = "big"; } else { }
```

`null > 3600` is an error in Nix, so ask for `null` first.

Three packages, and not for longer than ten minutes without a machine:

```nix
{ drv, lib }:
lib.optionalAttrs (lib.elem drv.pname [ "chromium-unwrapped" "webkitgtk" "llvm" ]) {
  pool = { name = "big"; timeout = 600; };
}
```

Each derivation of your own that has the attribute `iAmBig`. To add the attribute changes the derivation, so it is built
again once. A name costs nothing:

```nix
{ drv, lib }: lib.optionalAttrs (lib.elem "iAmBig" drv.attrs) { pool.name = "big"; }
```

### Choose the place

**A second pool.** Spot machines are not always there. Name the pools in the order in which pynixd tries them:

```nix
{ drv, lib }:
lib.optionalAttrs (drv.pname == "llvm") { pool = { name = "spot-large"; next = [ "spot-medium" "on-demand" ]; }; }
```

pynixd goes to the next pool when the provider has no machine, when a launch fails, or when all `max_instances` of the pool are at
work. So this list can cost more than its first pool: it does not wait until a busy machine is free. A machine of any of
the pools that is up already takes the build at once.

**A pool, or any other builder.** The build goes to whichever is free. When all are busy for the pool's `pressure_wait`
(60 seconds), pynixd rents. It does not rent for a derivation with `preferLocalBuild`, or while your own `max-jobs` holds the build:

```nix
{ drv, lib }: lib.optionalAttrs (drv.expectedSeconds != null && drv.expectedSeconds > 600) { pool = { name = "big"; only = false; }; }
```

**Certain builders.** Take the names from the setting `stores`. This host counts only when you name it, as `local`:

```nix
{ drv, lib }: lib.optionalAttrs (lib.elem "benchmark" drv.features) { builders = [ "quiet-box" ]; }
```

```nix
{ drv, lib }: lib.optionalAttrs (lib.hasPrefix "nixos-system-" drv.name) { builders = [ "local" ]; }
```

A builder that is down is waited for, for its `unreachable_wait` (10 minutes); then the build fails. A
[reverse builder](reverse-builder.md) has no name for a rule.

### Limit a build

`limits` has three of Nix's settings, for one build: `cores`, `timeout` and `max-silent-time`. The name of the last one is `maxSilent`. A fourth one, `memory`, is pynixd's own: [below](#limit-the-memory-of-a-build).

One build that uses too much of the machine:

```nix
{ drv, lib }: lib.optionalAttrs (drv.pname == "webkitgtk") { limits.cores = 4; }
```

One that prints nothing for hours, on a host that stops each build after an hour of silence:

```nix
{ drv, lib }: lib.optionalAttrs (lib.hasPrefix "nixos-disk-image" drv.name) { limits.maxSilent = 0; }
```

- **`0` is Nix's 0.** For `cores` it means all cores, for the two times no limit.
- **The rule wins over your options**, also over `--cores` and `--timeout`. pynixd cannot tell what you typed from what is in your
  `nix.conf`. For another value, send [a rule of your own](#a-rule-for-one-command), or leave the rules of the host out for
  one command.
- **Each limit counts apart.** A host's rule can set the time, and yours the cores. Each can stand beside a place.
- **`cores` is a request to the build.** The build reads it as `NIX_BUILD_CORES`. Most of nixpkgs obeys; a build that starts as many jobs as it likes does not.
- **When another client started the same build before**, the build keeps the limits of that client.

A dry run prints the limits. A build that runs into one fails, and names the rule:

```text
error: building '/nix/store/…-webkitgtk-2.50.drv' timed out after 3600 seconds
       '/nix/store/…-limits.nix' sets timeout = 3600
```

#### Limit the memory of a build

`limits.memory` is the number of bytes that all processes of the build have together, from 64 MiB. Nix has no such setting:

```nix
{ drv, lib }: lib.optionalAttrs (drv.pname == "webkitgtk") { limits.memory = 16 * 1024 * 1024 * 1024; }
```

- **At its limit, the build ends and starts again with half of the cores**, down to one core. Fewer compilers at once need less memory. When
  it needs more also on one core, it fails, and no other machine tries it:

  ```text
  error: Cannot build '/nix/store/…-webkitgtk-2.50.drv'.
         Reason: ended by the memory limit of 16 GiB, on 1 core.
         '/nix/store/…-limits.nix' sets memory = 16 GiB
  ```

- **It is a limit, and no reservation.** The build gets no more than without the key. When the machine itself runs out of memory, the build can end before its limit.
- **It counts for builds that you ask for.** A builder with `fetch_fixed_inputs_from` downloads some inputs again itself. No rule is asked for these downloads, so none of its
  limits counts there.
- **Only pynixd's own sandbox on Linux can hold a build to it**: not a Nix daemon, a build pod, a build VM or a Mac. The build runs on a builder that can, or fails. It never
  runs without the limit. A builder that can has the feature `pynixd-memory-limit`; it needs a pynixd that knows it, and a cgroup from systemd (`Delegate=`), as
  the NixOS module sets it.

### Give a build a plugin

A [derivation plugin](../design/plugins.md) changes the sandbox of a build: `impure-cache` gives it a directory that the next build finds again.
A recipe asks for one in `requiredSystemFeatures`, and that changes the path of its output. A rule gives it with no change of the path:

```nix
{ drv, lib }: lib.optionalAttrs (lib.elem "impureCacheKey" drv.attrs) { sandbox.plugins = [ "impure-cache" ]; }
```

The recipe here works with the directory and without it. It names its cache in the attribute `impureCacheKey`, and looks at `$PYNIXD_IMPURE_CACHE`, which is
not set on a machine without a cache. [The cache of a build](../design/impure-cache.md) says how to write such a recipe.

- **The machine decides what there is.** A rule can name only what `derivation_plugins` of this store, of a builder or of a pool has. For pools:
  `provisioning.pools[].derivation_plugins`. The name is the feature that the plugin serves. A name that nobody has fails the build before its inputs.
- **pynixd signs and pushes the outputs, as those of any build.** The plugin can change what the build writes, and the path does not say so. So use a plugin that helps the build
  and does not change its result, such as a compiler cache. Otherwise other machines take the changed output from your cache as the normal one.
- **To keep such outputs on this machine**, set `rules.sign_plugin_outputs = false`. They work here, but they get no signature, your `post-build-hook` does not run for them, and no cache
  of pynixd's own takes them as signed. Another machine that wants the path builds it itself. This stays so until the path is deleted here and built again without the rule, by a machine
  that does not have the old output. A build that uses such an output is signed as always.
- **The build runs with the plugin, or fails.** The plugin needs pynixd's own sandbox on the host: not a Nix daemon, a build pod or a build VM. A
  build with `__noChroot` outside the sandbox gets none. With `rules.sign_plugin_outputs = false`, nor does one whose output path is not known before the build.
- **One plugin for each build**, together with one that the derivation requires, and any number of the kind `extra` beside it (below). One that the derivation requires itself changes nothing, and its outputs are signed as before.
- **With `rules.sign_plugin_outputs = false`, not with a store in a bucket** on this machine: it signs each path.
- **When another client started the same build before**, without the rule, it goes on without the plugin, and you read a line about it. The other way round, the
  other client gets the output that the plugin may have changed.

### Name the saved tree of a build

With a [`bucket`](cloud-builders.md#keep-build-caches-in-a-bucket), `impure-cache` keeps the tree of a build between machines. All builds with one `impureCacheKey` share one
tree, `main`. Two people who work on two branches then compile the difference between them again and again. So a rule can give a branch a tree of its own:

```console
$ pynix build --file . --attr engine --option pynixd-rule '{ labels, ... }: if labels ? engine then { sandbox.tree.to = "phone"; } else { }'
```

The label `engine` comes from a rule of the host, [as above](#build-on-the-rules-of-the-host), and so does the plugin.

| `sandbox.tree` | The build starts from | and saves its tree as |
| --- | --- | --- |
| none | `main` | `main` |
| `{ to = "phone"; }` | `phone`; the first time, `main` | `phone` |
| `{ to = "phone"; seed = "laptop"; }` | `phone`; the first time, `laptop` | `phone` |
| `{ to = "clean"; empty = true; }` | nothing | `clean`, so `main` stays as it is |
| `{ empty = true; }` | nothing | `main`: this replaces a tree that you do not trust |

- **The path of the output stays the same.** An output that is there already is not built again, whatever the tree.
- **When no tree is there at all**, the first build saves its tree as `main`, also when it has a name. All names then start from it. A build with `empty` keeps its name.
- **A new version of the sources or the tools has a new key**, and starts with no tree.
- **Builds with different names run side by side** on one machine. Those with one name take turns there. On two machines the last save counts.
- **A name costs space**: two copies of the packed tree. The [bucket's own rule](cloud-builders.md#keep-build-caches-in-a-bucket) deletes a tree that nobody saved for 14 days.
- **Only machines with a `bucket` know names.** Where no builder and no pool has one, the build fails before its inputs, and no machine starts.
- **A name is no permission.** Each trusted client can start from each tree, and replace it.

### Give a build a directory or a variable

The kind `extra` puts directories of the machine, and variables, into the sandbox. The settings of the machine that builds say what there is, and a rule says which build gets it:

```nix
# the settings of this store, or of a pool
derivation_plugins = [
  {
    kind = "extra";
    name = "sccache";
    env.SCCACHE_DIR = "/build/sccache";
    paths = [ { source = "/var/cache/sccache"; target = "/build/sccache"; write = true; } ];
  }
];
```

```nix
# the rule
{ drv, ... }: if drv.pname == "my-app" then { sandbox.plugins = [ "extra-sccache" ]; } else { }
```

The rule writes `extra-` before the name. All that is above about plugins is true here too, also about signatures.

- **Use a target directly in `/build`**, such as `/build/sccache`. The compiler wrappers of nixpkgs refuse a file outside it. A target that the sandbox makes itself, such as `/etc` or `/nix`, is an error in the settings.
- **Without `write`** the directory is read-only, with all that is mounted below it, and each file keeps its owner. A file that only root can read stays closed to the build.
- **With `write`** the build works with root's files as if they were its own. Nobody else may be able to open the directory: give it mode 0700. pynixd makes one that is missing. Two builds can write there at the same time, and one build can change what the next
  one reads. pynixd deletes nothing there. For a tree that one build has for itself, use `impure-cache`.
- **Only root, or the user that pynixd runs as, may be able to change the source and each directory above it.** A directory that a group can write is refused, and the build fails.
- **The file system needs idmapped mounts for `write`**: ext4, xfs, btrfs and tmpfs have them, and NFS does not.
- **A variable that the build has already fails it**, also an attribute of the derivation with this name. Rename one of the two.
- **A builtin takes no plugin.** `builtin:fetchurl` and the others run no program, and a rule that gives them one fails the build. A rule for many builds can ask `lib.hasPrefix "builtin:" drv.builder`.
- **A variable is no place for a secret.** The build can print it.
- **A machine of a pool needs a new installer.** pynixd of before this kind does not start with it. The directory is on the rented machine, so it is empty there unless your template fills it.

### Refuse a build

A rule that throws stops the build of that derivation, before its dependencies are built. Use it when a
large build here means that something went wrong, such as a missing cache:

```nix
{ drv, lib }:
lib.throwIf (drv.pname == "llvm") "${drv.name} must come from a cache: do not build it here" { }
```

```text
error: Cannot build '/nix/store/bz6gc02w…-llvm-1.drv'.
       Reason: 'pynixd-rule': RuleError: error:
       …
              error: llvm-1 must come from a cache: do not build it here
```

## Who else uses the machine

You pay for the machine, so pynixd uses it. Until its idle time is over, it also takes ordinary builds of every client,
also when the pool has `mandatory_features` that they lack. They cost little:

- they never start a machine, and never wait for this one;
- a build with a rule goes before them. One that already runs keeps its slot, so when the machine is full, your next
  build waits for it. After the pool's `pressure_wait` (60 seconds), pynixd rents another machine, if `max_instances`
  lets it;
- they do not keep the machine up. It ends when it was idle for its time, counted from the last build
  that is not such a guest. A guest that still runs then may finish.

With `pool.share = false`, the build waits for an empty machine and has it alone. Use this for a
measurement, or for a build that needs all the memory.

`sudo pynixd state` shows a guest under `builds` (`guest`), and under `provisioning` whether a machine takes
them (`shares`).

## When a build does not go where the rule says

- **The output is there already**, or a cache has it. pynixd asks no rule and rents no machine.
- **Another client wants the same build without a rule.** It runs once for both, and the client
  without a rule must not wait for a machine. So the build may run anywhere, and the client with the
  rule reads a line about it. Of two rules that name different places, one that lets the build run on this host goes first,
  and else the one of the older request.
- **It is a check**, `--rebuild`. A check runs where the output is.
- **It is a download of Nix's own** (`builtin:fetchurl`). pynixd runs it itself, and asks no rule.

A rule that fails stops the build before its dependencies are built, with Nix's message:

```text
Reason: 'pynixd-rule': error: attribute 'nme' missing
       at «string»:1:15:
            1| { drv, lib }: drv.nme
             |               ^
       Did you mean one of name or pname?
```

`the rule ... took longer than 5 s` means that the rule does not end. It has 5 seconds for each
derivation, and normally needs less than a millisecond. `builtins.trace` writes to pynixd's log.

pynixd can stop a rule only between two function calls of Nix. One call that takes very long, such as
`builtins.match` with a pattern like `(a|aa)*b`, holds your command until it ends, also after Ctrl-C.
Other clients do not notice.

## What a rule can reach

Nothing but `lib`: no file, no environment, no network, no clock and no build. Its evaluation is
pure. But it runs in pynixd's process, so a rule that uses up the memory stops pynixd, and the builds
with it. That is why only trusted clients may send one, and why a file of the host has to be safe from others.

The option `lib` of the plugin takes another `lib` than the package's own:
`rules.plugin.options.lib = "${pkgs.path}/lib"`.

## From a stock nix

`nix` sends no option that starts with `pynixd-`, but the SSH server of pynixd reads them from the
command that `nix` names. The rule goes in the address, with each special character as `%XX`. Nix makes each
line break one blank, so write no `#` comment, and no `'`:

```bash
rule='{ drv, ... }: if drv.pname == "hello" then { pool.name = "big"; } else { }'
remote="nix-daemon --option pynixd-rule '$rule'"
store="ssh-ng://user@builder.example.org?remote-program=$(printf %s "$remote" | jq -sRr @uri)"
nix build --store "$store" --eval-store auto --file . hello
```

## How it works

pynixd's core knows no language. It gives a plugin the facts of one derivation, and reads the answer as data. NEL is the
plugin for Nix, and one for another language can take its place (`rules.plugin`). The design, with what was measured: [A client's rule sends single builds to a pool](../design/build-routes.md).
