# Send builds to other machines

A builder is a store in the settings. pynixd gives it the inputs of a build,
builds there, and brings the outputs back.

## Prepare the builder

The builder needs Nix and an SSH login. It does not need pynixd.

1. Make a key without a passphrase on the machine that runs pynixd. pynixd runs
   as root, so root must be able to read the key.
2. Add the public key to the login user of the builder.
3. Add that user to `nix.settings.trusted-users` of the builder. An untrusted
   user cannot copy unsigned inputs to it.

## Add it to pynixd

```{literalinclude} remote-builders.nix
:language: nix
```

- `host_public_key` pins one key of the builder. `known_hosts` names a file
  instead. With neither, pynixd records the first key it sees and refuses any
  other key later.
- `systems` and `system_features` say what the builder can build. Without
  `systems`, pynixd finds out with small test builds when it starts.
- `last_resort` keeps a borrowed machine free: it gets only the builds that no
  other store can do.

{class}`SSHSubprocessStoreSpec <pynixd.config.SSHSubprocessStoreSpec>` has the
other fields, and the [settings](../settings.md) show them with their defaults.

Look at the result:

```console
$ sudo pynixd state --section stores
```

A builder that pynixd cannot reach shows `healthy` as false.

## How pynixd chooses

pynixd first drops each store that cannot take the build:

- it does not have the system or a required feature;
- its disk is nearly full (`ranking.min_free_bytes`);
- pynixd lost its connection three times in a row, and waits before it tries the
  store again;
- it failed this build three times;
- it is a `last_resort` store, and another store can do the build.

Then it gives each remaining store points. An idle CPU adds points. Pressure on
the CPU and the disk, builds that run there, and the time to send the inputs
take points away. `priority` multiplies the result. The build goes to the store
with the most points.

Each store also has a limit of builds at once. pynixd raises the limit while the
machine is quiet, and halves it when memory or I/O stalls. It reads the pressure
of a builder over the same SSH connection.

`settings.ranking` holds the weights, and `settings.pressure` the limits.

## When a build does not start

`pynixd state` shows each build that waits, and `waits_for` says why. On a
terminal it is a sentence. In JSON it is one of these words:

```console
$ sudo pynixd state --section builds --json
```

| `waits_for` | the build waits for |
| --- | --- |
| `scheduling` | the next round of the scheduler |
| `pressure` | room under the build limit of a store |
| `local_slot` | another build of the same client: it reached its `max-jobs` |
| `no_store` | a store that can take it: each one has too few points, too little disk, or no connection |
| `unwanted` | nothing: no client wants it now, and pynixd drops it |

A store with less than `ranking.min_schedule_score` points gets no build. The
default is 0. An idle machine has 100 points, and each build that runs there
costs 50, so a store is full after about two builds of any size. A machine that
is busy with other work can be under 0 all the time. Two settings change that:

```nix
services.pynixd.settings.ranking = {
  # A build costs one core's share of the points, not 50.
  per_core_load = true;
  # A busy store still gets builds. The build limit protects the machine.
  min_schedule_score = -1000000;
};
```

`placement_trace.enabled = true` records the points of each store for every
decision in the database of pynixd.

## Builders that a client names

A client that Nix trusts can name its own machines with the Nix setting
`builders`. pynixd then places the builds of that client on those machines and
the local store only.
