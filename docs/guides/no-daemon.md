# Run without nix-daemon

In the default setup, nix-daemon does the work on the store, and pynixd passes
each write and each build to it. pynixd can also *manage* the store: it reads and
writes the store itself, and builds in a sandbox of its own.

This is an experiment. It changes who writes `/nix/store`, so read the page before
you start.

## What you get

- [Garbage collection by last use](garbage-collection.md), and the
  [cold tier](s3.md).
- Signatures on the outputs of remote builders, with `secret-key-files`.
- [Derivation plugins](../design/containerfile.md), builds in a virtual machine
  and the other [experiments](../architecture.md).

## What changes

- pynixd runs the builds, so the limits of `nix-daemon.service` no longer
  apply. Put memory limits on `pynixd.service`.
- A new configuration restarts pynixd, and the builds that run then die. With
  nix-daemon behind it, pynixd [hands over](upgrades.md) instead: two processes
  must not manage one store.
- A few operations of nix-daemon have no answer. They fail with the text `runs no
  Nix daemon`. [The inventory](../design/daemonless.md) lists them.
- `nix.conf` still counts. pynixd reads the sandbox, the build users, the
  substituters and the keys from there.

pynixd keeps the database as Nix keeps it. It adds tables of its own, and Nix does
not read them.

## Switch

```{literalinclude} no-daemon.nix
:language: nix
```

`fallback` adds a second system without pynixd to the closure. It is your way back.

After the switch, a build must work, and `pynixd state` must show the experiment:

```console
$ nix build --no-link nixpkgs#hello --rebuild
$ sudo pynixd state --section experiments
```

## Go back

The system without pynixd is there already, so this needs no build and no daemon:

```console
$ sudo /run/current-system/specialisation/nix-daemon/bin/switch-to-configuration test
```

nix-daemon then serves the same store. `test` does not change the boot entry: the
next boot runs pynixd again. The boot menu shows both.

To stay on nix-daemon, remove `stores.local.managed` from the configuration and
switch.
