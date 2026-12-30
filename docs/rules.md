# What a rule gets and answers

A [rule](guides/build-routes.md) is a function that pynixd asks about each derivation that it must build. This page lists all that the
function gets and all that it can answer. pynixd's code makes it (`pynixd/routes.py`), so it is complete for this version. The
[guide](guides/build-routes.md) says how to give pynixd a rule and how to try it.

```nix
{ drv, client, lib }:
lib.optionalAttrs (drv.pname == "chromium-unwrapped") { pool.name = "big"; }
```

Name the arguments that you want. A rule that names others too, with `...`, also works.

## Arguments

`lib` is nixpkgs' `lib`. It comes from the plugin for Nix, and is the only file that a rule can read. The others are facts:

```{facts} pynixd.routes:Facts
```

A rule cannot ask for more. pynixd asks once for each derivation of a request, and the build can start much later. So there is
nothing here that changes with time, such as the load of a machine.

## The answer

An attribute set. `{ }` means that the rule has nothing to say about this derivation. An unknown key fails the build. `null` is the same as no
key.

```{answer} pynixd.routes:Route
```

To stop the build, call `throw`: the client reads the text.

[Labels](guides/build-routes.md#build-on-the-rules-of-the-host) are for the rules that come after this one.

When several rules answer, [the last one that names a place decides](guides/build-routes.md#the-rules-of-the-host) where the build runs. For
each limit, the last rule that sets it decides.

The [guide](guides/build-routes.md#choose-the-place) explains the places and the [limits](guides/build-routes.md#limit-a-build) with examples.

## Examples

By the name and by what else marks the derivation. Another derivation can have the same `pname`:

```nix
{ drv, lib }:
lib.optionalAttrs (drv.pname == "chromium-unwrapped" && lib.elem "big-parallel" drv.features) { pool.name = "big"; }
```

By an input: all that compiles against Qt's browser engine.

```nix
{ drv, lib }: lib.optionalAttrs (lib.any (input: lib.hasPrefix "qtwebengine-" input.name) drv.inputs) { pool.name = "big"; }
```

By the memory that 16 cores need, when pynixd saw the build before:

```nix
{ drv, lib }:
let
  memory = drv.expectedMemory;
in
lib.optionalAttrs (memory != null && memory.base + 16 * memory.perCore > 64 * 1024 * 1024 * 1024) { pool.name = "big"; }
```

For one user of this machine:

```nix
{ client, lib }: lib.optionalAttrs (client.user == "ci") { pool.name = "ci"; }
```

On this host, as the result is large and nobody else needs it:

```nix
{ drv, lib }: lib.optionalAttrs (lib.hasPrefix "nixos-disk-image" drv.name) { builders = [ "local" ]; }
```

On spot machines, or on a pool that always has one:

```nix
{ drv, lib }:
lib.optionalAttrs (lib.elem "big-parallel" drv.features) { pool = { name = "spot"; next = [ "on-demand" ]; }; }
```

For each build that a rule of the host marked with `labels.engine`:

```nix
{ labels, ... }: if labels ? engine then { limits.cores = 64; } else { }
```

Six hours, and no limit for silence, for a build that links for a long time without a word:

```nix
{ drv, lib }:
lib.optionalAttrs (drv.pname == "chromium-unwrapped") { limits = { timeout = 6 * 3600; maxSilent = 0; }; }
```

No check on this machine, as a check cannot run on a pool:

```nix
{ drv, lib }: lib.throwIf (drv.mode == "check" && drv.pname == "llvm") "do not check llvm here" { }
```
