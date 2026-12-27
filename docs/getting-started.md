# Getting started

pynixd runs as a NixOS service in the place of nix-daemon, or beside it. The module
is `nixosModules.default`, and the package is `packages.pynixd`.

## Enable the service

Import the module and give it the package. Pass your own `pkgs`, so that
pynixd uses your package set:

```{literalinclude} getting-started/configuration.nix
:language: nix
```

A flake configuration takes the same two values from
`inputs.pynixd.nixosModules.default` and
`inputs.pynixd.packages.${system}.pynixd`.

With `mode = "replace"`, pynixd takes the socket of nix-daemon, so the commands of
every user go to pynixd. pynixd manages the store and runs the builds, and no
nix-daemon runs. [Run without nix-daemon](guides/no-daemon.md) says what changes.
`fallback` keeps a system without pynixd ready, as your way back.

Root's commands open the store directly. Add `--store daemon` to send them to
pynixd too.

## Keep nix-daemon

With `mode = "beside"`, pynixd listens on its own socket, and nix-daemon keeps its
socket. This mode needs one more setting, and the build of the system fails without it:

- `settings.stores.local.managed = false`: pynixd passes each operation to nix-daemon,
  which runs the builds.
- `settings.stores.local.managed = true`: pynixd reads and writes the store itself, and
  runs the builds of its own clients.

A client selects pynixd with `--store`:

```console
$ nix store info --store unix:///run/pynixd/pynixd.sock
```

## Next steps

- {doc}`guides/remote-builders` sends builds to other machines.
- {doc}`guides/monitoring` shows what pynixd does.
- {doc}`options` lists every option of the module, and {doc}`settings` everything
  that goes in `services.pynixd.settings`.
- {doc}`daemon-protocol/index` describes the protocol that pynixd speaks.
