# Customize where each build runs

pynixd normally picks the machine for a build. With a **rule**, you decide for single builds. A rule
is a small function in Nix that you send with your command. pynixd asks it about each derivation that
it must really build, and the answer can send that build to a [pool](cloud-builders.md) of rented machines, or
[refuse it](#refuse-a-build). Every other build goes where it always goes.

No output path changes, because the rule is not part of any derivation. The feature is called NEL, for
Nix Expression Language.

## Example: only Chromium rents a machine

[Domicile](https://github.com/domicile-os/domicile) is a desktop with its own build of Chromium. A phone
that runs it needs about a hundred `aarch64-linux` builds, and most take seconds. The Chromium build takes hours on a
small machine. So Chromium goes to a large rented machine, and the rest stays on the machines that are there anyway:

```nix
# chromium-pool.nix
{ drv, lib }:
let
  chromium = [
    "chromium-unwrapped" # nixpkgs' browser; `chromium` is a small wrapper around it
    "domicile-engine-build" # the same source with Domicile's patches
    "chromium-prepared" # its source tree: built elsewhere, all of it travels to the machine first
  ];
in
lib.optionalAttrs (drv.system == "aarch64-linux" && lib.elem drv.pname chromium) {
  pool.name = "arm-big";
}
```

```console
$ pynix build --option pynixd-route "$(cat chromium-pool.nix)" --file . --attr phone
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

- **A client that Nix trusts**, on the socket or over [SSH](ssh-clients.md). The function
  runs in pynixd's process, so an untrusted client cannot send one.
- **A client that sends pynixd's options**, such as `pynix`. A stock `nix` drops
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
| `pool.share` | `false` gives the build a machine with nothing else on it. Without it, [others may use the machine](#who-else-uses-the-machine) |
| `pool.timeout` | the seconds to wait for a machine; then the build fails. Without it, the build waits until you stop it |

Any other key fails the build, so a spelling mistake does not build Chromium in the wrong
place. These are all the answers today, with [`throw`](#refuse-a-build). nixidae/nixidae#2410 collects ideas for more.

It sees these facts of a derivation:

| `drv.` | |
| --- | --- |
| `name`, `pname` | `chromium-unwrapped-151.0` and `chromium-unwrapped`. When the derivation has no `pname`, it is the name without the version |
| `system` | such as `aarch64-linux` |
| `features` | its `requiredSystemFeatures` |
| `expectedSeconds` | how long the build ran before, or `null` when pynixd never saw it |
| `fixedOutput`, `preferLocal` | a download; `preferLocalBuild` |
| `attrs` | the *names* of its attributes, not the values |
| `path` | the `.drv` file |

**Look up the right name.** In nixpkgs, `chromium` is a small wrapper that builds in seconds. The
large build is its dependency `chromium-unwrapped`. The [dry run](#try-it-without-a-machine)
shows the names.

## Try it without a machine

A dry run asks the rule about each build, and rents nothing:

```console
$ pynix build --dry-run --file . --attr chromium --option pynixd-route "$(cat chromium-pool.nix)"
'pynixd-route' sends 1 of 57 builds to pool 'arm-big': chromium-unwrapped-151.0
```

A real build prints the same line before it starts. `sends none of 57 builds to a pool`
means that the rule matches nothing.

Then leave out `--dry-run`. The client reads why the build waits, and
`sudo pynixd state` shows the machine under `provisioning`, and under `builds` the pool and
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

### Refuse a build

A rule that throws stops the build of that derivation, before its dependencies are built. Use it when a
large build here means that something went wrong, such as a missing cache:

```nix
{ drv, lib }:
lib.throwIf (drv.pname == "llvm") "${drv.name} must come from a cache: do not build it here" { }
```

```text
error: Cannot build '/nix/store/bz6gc02w…-llvm-1.drv'.
       Reason: 'pynixd-route': RuleError: error:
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
  rule reads a line about it.
- **It is a check**, `--rebuild`. A check runs where the output is.
- **It is a download of Nix's own** (`builtin:fetchurl`). pynixd runs it itself, and asks no rule.

A rule that fails stops the build before its dependencies are built, with Nix's message:

```text
Reason: 'pynixd-route': error: attribute 'nme' missing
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
with it. That is why only trusted clients may send one.

The option `lib` of the plugin takes another `lib` than the package's own:
`route_plugin.options.lib = "${pkgs.path}/lib"`.

## From a stock nix

`nix` sends no option that starts with `pynixd-`, but the SSH server of pynixd reads them from the
command that `nix` names. The rule goes in the address, with each special character as `%XX`. Nix makes each
line break one blank, so write no `#` comment, and no `'`:

```bash
rule='{ drv, ... }: if drv.pname == "hello" then { pool.name = "big"; } else { }'
remote="nix-daemon --option pynixd-route '$rule'"
store="ssh-ng://user@builder.example.org?remote-program=$(printf %s "$remote" | jq -sRr @uri)"
nix build --store "$store" --eval-store auto --file . hello
```

## How it works

pynixd's core knows no language. It gives a plugin the facts of one derivation, and reads the answer as data. NEL is the
plugin for Nix, and one for another language can take its place (`provisioning.route_plugin`). The design, with what was measured: [A client's rule sends single builds to a pool](../design/build-routes.md).
