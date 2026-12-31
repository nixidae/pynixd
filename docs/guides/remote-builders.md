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
  other key later. With `StrictHostKeyChecking yes` in root's `~/.ssh/config`, pynixd
  records no key: it refuses a builder whose key it does not know yet.
- `systems` and `system_features` say what the builder can build. Without
  `systems`, pynixd finds out with small test builds when it starts. With it, name
  every feature: pynixd sends the builder no build that needs another one. Nix code
  that runs Nix in a build, such as a planner of pydd, needs `recursive-nix`. A
  content-addressed output needs `ca-derivations`, except a fixed one such as the
  result of `fetchurl`.
- `last_resort` keeps a borrowed machine free: it gets only the builds that no
  other store can do.

{class}`SSHSubprocessStoreSpec <pynixd.config.SSHSubprocessStoreSpec>` has the
other fields, and the [settings](../settings.md) show them with their defaults.

Look at the result:

```console
$ sudo pynixd state --section stores
```

A builder that pynixd cannot reach shows `healthy` as false. Two more fields show a
builder that is not ready yet:

- `starting_s`: pynixd connects to it now, for this many seconds.
- `start_error`: the last try failed, and this is why. pynixd tries again, first after
  a second and later about once a minute.

A builder over SSH has 60 seconds to take the connection and the login. Set
`connect_timeout` in its entry for one that needs longer. The whole start, with the
first answer of its Nix, has 120 seconds, and no setting changes that.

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
take points away. A `priority` over 1 then raises the result, and one under 1 lowers
it. The build goes to the store with the most points.

Each store also has a limit of builds at once. pynixd raises the limit while the
machine is quiet, and halves it when memory or I/O stalls. It reads the pressure
of a builder over the same SSH connection.

`settings.ranking` holds the weights, and `settings.pressure` the limits.

## What pynixd copies

A builder first downloads the inputs that it lacks from its own substituters.
pynixd then sends the rest, and brings the outputs back. Four features make these
copies smaller:

| feature | on by default | how to change it |
| --- | --- | --- |
| Inputs stay in a cache until a builder needs them | yes | `--fallback` turns it off for one command |
| Outputs that only the next build reads stay on the builder | yes | `--fallback` turns it off for one command |
| A large path crosses as the files that the other side lacks | no | `managed` and `auto-optimise-store` on both machines |
| The builder downloads large sources itself | no | `fetch_fixed_inputs_from` in the builder's entry of `stores` |

[Watch pynixd](monitoring.md) has the metrics and the log line that show each one at
work. Nix does not send `--fallback` over `ssh-ng://`, so there it changes nothing.

### Paths that stay where they are

This applies when pynixd's own machine can never do the build: it has another
system, or it lacks a feature.

- **Inputs.** pynixd does not download such a build's inputs before the build
  starts. It then gets only the ones that the builder lacks.
- **Outputs.** When only another such build needs an output, the output stays on
  the builder until the request ends. The result that you ask for always comes
  back. With a `post-build-hook`, every output comes back, because the hook needs it.

A content-addressed derivation has no output path before its build. Its inputs always
come to pynixd's machine first.

If the cache or the builder loses such a path, the build fails with `some
substitutes for the inputs of derivation … failed`. Run the command again: pynixd
then looks for the path again.

(send-only-the-files-that-changed)=

### Send only the files that changed

A small change to a large package gives a new store path, and Nix sends all of it.
Between two pynixd stores, a path of 64 MiB or more can cross as a *delta*: only
the files that the other store lacks. On both machines pynixd must
[manage the store](no-daemon.md), as it does with `mode = "replace"`, and both need this:

```nix
nix.settings.auto-optimise-store = true;
```

- pynixd must log in to the builder as a user that the builder trusts. A
  [reverse builder](reverse-builder.md) works too.
- Run `nix store optimise` once on each machine. It indexes the files that are in
  the store already. Without it, pynixd sends those files again.

pynixd compresses a delta with zstd. There is no setting for that or for the
64 MiB. When a delta fails, pynixd logs `delta_fell_back_to_nar` and sends the
whole path, so the build does not fail.

A builder with a plain `nix-daemon` gets whole paths. So does a store without
`auto-optimise-store`, and pynixd gives no warning (nixidae/nixidae#2159).

### Let the builder download large sources

A builder in a data centre can often download a source faster than pynixd can send
it. This setting gives the size, in bytes, from which it does so:

```nix
services.pynixd.settings.stores.big.fetch_fixed_inputs_from = 67108864; # 64 MiB
```

It applies to fixed-output inputs, such as the result of `fetchurl`. The builder
checks the hash. When a download fails, pynixd sends the path. The build log says
`fetched N fixed-output inputs`. For machines that pynixd starts itself, set the
same field on the pool. The [design](../design/fixed-input-fetch.md) has the limits.

## When a build does not start

`pynixd state` shows each build that waits, and `waits_for` says why. On a
terminal it is a sentence. In JSON it is one of these words:

```console
$ sudo pynixd state --section builds --json
```

| `waits_for` | the build waits for |
| --- | --- |
| `scheduling` | the next round of the scheduler |
| `pressure` | room under the build limit of a store, memory that other programs use, or more free memory after the build was killed for memory |
| `local_slot` | another build of the same client: it reached its `max-jobs` |
| `memory` | memory on the local store: a `preferLocalBuild` build of a client on this machine expects a peak over 1 GiB (`ranking.memory_headroom_bytes`), and the free memory less what the running builds may still grow by is smaller |
| `no_store` | a store that can take it: each one has too little disk, does not answer, is on a Kubernetes node that takes no pods, or has fewer points than `ranking.min_schedule_score` |
| `unwanted` | nothing: no client wants it now, and pynixd drops it |

For most of these waits, the client also reads the reason in the build log, in a line that
starts with `pynixd:`.

`blocked_by` names the stores that could do the build and take none now, each with one
word. `no_candidate_s` is how long that is true of all of them. It is empty while one
store is only full, or while a pool may rent a machine for the build.

| `blocked_by` | the store |
| --- | --- |
| `unreachable` | lost its connection, and pynixd waits before it tries again |
| `starting` | still starts, or its last start failed |
| `silent` | sends no figures about its machine |
| `cordoned` | is on a Kubernetes node that takes no pods |
| `disk` | has less free disk than a build needs (`ranking.min_free_bytes`) |
| `memory` | has under 256 MiB for all builds, because other programs use the rest |

What to do about each one:

- `scheduling`, `unwanted`: nothing. They end by themselves.
- `pressure`: look at `limit` of each store in `pynixd state --section stores`. Its
  `reason` says what sets the limit now, for example `memory_pressure` or `load`. The
  build starts when another build ends or the limit rises. To start it sooner, stop
  other work on the machine, or add a builder.
- `local_slot`: give the client a higher `max-jobs`, or add a builder. A build on a
  builder takes no local slot. `max-jobs` may be higher than the number of cores: the
  build limit protects the machine, and small builds then start beside large ones.
- `memory`: look at the rows with the state `building` and the store `local`. The build
  starts when enough of them end.
- `no_store`: `blocked_by` names the stores and the reasons. When it is empty,
  look at `ranking.min_schedule_score`, and at `kubectl get nodes` for a store on
  Kubernetes.

When the only store for a build does not answer, the build waits for it. pynixd logs
in again and again, and the build fails after `unreachable_wait` seconds, 600 by
default. Set it in the entry of the store. So a builder can restart without a failed
build. The same holds for a store that still starts. The client then reads
`waits for store 'big', which is starting since 18:01:02 UTC`.

pynixd gives each store points, and a build goes to the store with the most. An
idle machine has 100 points, and other work and each build there take some away.
The points choose between stores and keep no build back: a machine that is busy
with other work still gets the builds that only it can do. The build limit
protects the machine. It starts at the number of cores and falls when memory or
disk is under pressure.

A small build does not wait for large ones to end, and it does not go to a slower machine
because of them. When a store is at its build limit,
it still takes a few small builds: one for each 8 cores of the machine, and at least
one. A build is small when its history says so: under 5 seconds, and under 1 GiB of
memory. A build without a history is not small. The memory must be free, and the
`max-jobs` of the client still counts. A build that takes longer than expected counts
against the build limit after 25 seconds. No builder gets more builds than the maximum
that you set for it, such as `max_jobs` or `slots`: small builds then wait for a slot. A
build that has another machine to go to takes such a place only on a machine with more
points, or on the local store when it is a `preferLocalBuild`. It does not while the memory
or the disk there is short. In
`pynixd state --section builds`, `small` and `lane` show which builds these are.

Set `ranking.min_schedule_score` to keep builds off a busy machine. A store with
fewer points gets no build, and the build waits with `no_store`, also when no
other store can do it:

```nix
services.pynixd.settings.ranking = {
  # A build costs one core's share of the points, not 50.
  per_core_load = true;
  # No build for a machine with every core in use.
  min_schedule_score = 0;
};
```

`placement_trace.enabled = true` sends the points of each store for every
decision to your trace collector: [](monitoring.md#why-a-build-went-there).

## Builders that a client names

A client that Nix trusts can name its own machines with the Nix setting
`builders`. pynixd then places the builds of that client on those machines and
the local store only.

pynixd connects to such a machine as `ssh` does for Nix. It reads the SSH
configuration of its own user (`~/.ssh/config`) and of the host
(`/etc/ssh/ssh_config`), and the variable `NIX_SSHOPTS` of its service. It logs
`nix_sshopts_without_effect` for an option that it cannot follow. A machine has
60 seconds to answer; set `ConnectTimeout` for one that needs longer.

## Machines that pynixd starts

pynixd can also start machines when builds wait, and end them when they are idle:
[Start builders in a cloud](cloud-builders.md).
