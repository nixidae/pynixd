# Upgrade without losing builds

A NixOS switch that changes pynixd does not stop your builds. systemd reloads the
unit, and the reload runs `pynixd handover`:

1. The new pynixd starts beside the old one and takes its sockets.
2. New clients reach the new process.
3. The old process finishes its builds and its open connections. Then it ends.

This also works when pynixd [manages the store](no-daemon.md). The two processes
then share the store, and Nix's lock files keep them apart.

The module sets this up. You see it in the log:

```console
$ journalctl --unit pynixd --grep handover
```

An open `nix repl` holds a connection, so the old process stays until you close it.
`drain_limit` is the longest time, 24 hours by default. After that the old process
ends, and so do its builds.

## When pynixd restarts instead

Some changes do not allow two processes at once. pynixd then restarts, and its
builds stop:

- this machine is a [reverse builder](reverse-builder.md);
- a machine that pynixd started itself is running;
- the switch moves the socket of pynixd, such as a new `mode`;
- the switch moves the local store: another directory, bucket or PostgreSQL
  server, or a change between `nix-daemon` and `managed`;
- the new version has another database schema.

Every other setting takes effect in the new process.

The log names the reason in the event `handover_refused`.

When a switch moves the socket, look if pynixd listens on the new one. The
restart can end with no listener there (nixidae/nixidae#2126).

`systemctl restart pynixd` always restarts. A build in nix-daemon stops when the
switch changes nix-daemon.

## Turn it off

```{literalinclude} upgrades.nix
:language: nix
```

Each change then restarts pynixd.

[The design](../design/upgrade-handover.md) holds the measurements.
