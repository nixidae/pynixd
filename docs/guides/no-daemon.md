# Run without nix-daemon

pynixd can *manage* the store of the machine: it reads and writes the store itself,
and builds in a sandbox of its own. No nix-daemon runs. On NixOS, this is what
`mode = "replace"` does.

pynixd can also be a *relay*: nix-daemon does the work on the store, and pynixd passes
each write and each build to it. [Keep nix-daemon behind pynixd](#keep-nix-daemon-behind-pynixd)
shows how.

A managed store changes who writes `/nix/store`, so read the page before you start. When
you upgrade a pynixd from before 28 December 2026, read
[When pynixd starts to manage the store](upgrades.md#when-pynixd-starts-to-manage-the-store) too.

## What you get

- [Garbage collection by last use](garbage-collection.md), and the
  [cold tier](s3.md).
- Signatures on the outputs of remote builders, with `secret-key-files`.
- [Copies of only the files that changed](#send-only-the-files-that-changed), to
  and from other pynixd stores.
- [Derivation plugins](../design/containerfile.md), builds in a virtual machine
  and the other [experiments](../architecture.md).

## What changes

- pynixd runs the builds, so the limits and the environment of `nix-daemon.service` do
  not apply. Put memory limits on `pynixd.service`
  ([nixidae#2328](https://github.com/nixidae/nixidae/issues/2328)).
- pynixd does not read proxy variables such as `https_proxy`
  ([nixidae#2327](https://github.com/nixidae/nixidae/issues/2327)). If the machine reaches
  the internet only through a proxy, use the relay.
- A new configuration does not stop the builds: pynixd
  [hands over](upgrades.md) to a new process, as it does with nix-daemon. The
  switch between a relay and a managed store restarts pynixd.
- A few operations of nix-daemon have no answer. They fail with the text `runs no
  Nix daemon`. [The inventory](../design/daemonless.md) lists them.
- pynixd does not run a `pre-build-hook`, and gives no error
  ([nixidae#1370](https://github.com/nixidae/nixidae/issues/1370)). If your `nix.conf`
  sets one, use the relay.
- `nix.conf` still counts. pynixd reads the sandbox, the build users, the
  substituters and the keys from there.

pynixd keeps the database as Nix keeps it. It adds tables of its own, and Nix does
not read them.

## What stays compatible with Nix

- pynixd speaks the protocol of the Nix daemon, from version 1.35, over a unix socket
  and over SSH. A Nix client needs no change.
- pynixd writes its temporary roots as Nix does: a file for each client in
  `/nix/var/nix/temproots`, which pynixd holds locked. The garbage collector of a
  nix-daemon on the same store reads them, and keeps the paths that pynixd's clients use.
  pynixd also writes the paths that a client only asks about. So `nix-collect-garbage` as
  root, which does not ask pynixd, keeps them until that client disconnects.

More than one daemon on one store has known gaps
([nixidae#2317](https://github.com/nixidae/nixidae/issues/2317)). Until they are closed,
let one daemon manage the store.

## Keep the machine usable while it builds

pynixd can make its builds give way to the other programs of the machine. Add this to
the configuration under [Switch](#switch):

```nix
services.pynixd.settings.pressure = {
  memory_floor_mb = 2048;
  yield_cpu = true;
};
```

- `memory_floor_mb` is the memory, in MiB, that builds leave free. When builds need more,
  the kernel ends one build and no other program. pynixd then builds it again, with fewer
  cores or when more memory is free.
  Do not set `build_cgroup` with it: pynixd would then place builds by the limit of that
  cgroup, and it logs `memory_floor_not_read_by_placement`.
- `yield_cpu` gives builds only the processor time that nothing else wants.
- `builds_parent` is a cgroup of the machine for the builds, in place of pynixd's own. Give it a low
  `CPUWeight=` and `IOWeight=`, and builds come after everything else while pynixd does not. Do not go below
  `IOWeight=10`: with the kernel's `io.cost` controller, builds at 1 make the other programs wait longer.
- `yield_disk_ms` gives builds only the disk time that nothing else waits for. Set it only when builds alone write the
  file system of the store. On a store that others write too, give the builds a file system of
  their own with Nix's `build-dir`. The limit is then there, and what a build writes to its
  outputs has none. Leave it off where `io.cost` weighs the disk: the limit can make a sync of another program wait for
  seconds.
- `yield_cpu_least_cores`, `yield_disk_least_mb` and `yield_disk_least_ios` are what builds
  keep on a busy machine, and `yield_disk_slowdown` is how much longer a slow neighbour may wait.
- `swap_hold = { }` keeps the kernel from swapping out other programs while builds run. It
  changes kernel settings of the machine, and writes your values back after the builds.

All of these are off by default. So a machine that only builds, such as a cloud builder,
needs none of them, and its builds take all of it.

The [settings](../settings.md) have the details.
[The measurements](../design/kubernetes-builds.md) come from Kubernetes nodes.

## Switch

```{literalinclude} no-daemon.nix
:language: nix
```

`fallback` adds a second system without pynixd to the closure. It is your way back.

After the switch, a build must work, and the store `local` must have
`"managed": true` in this list:

```console
$ nix build --no-link nixpkgs#hello --rebuild
$ sudo pynixd state --section stores --json
```

With `mode = "beside"`, and in the nix-darwin module, `stores.local.managed` has no
default: set it, or the system does not build.

(keep-nix-daemon-behind-pynixd)=

## Keep nix-daemon behind pynixd

```nix
services.pynixd.settings.stores.local.managed = false;
```

pynixd still takes the commands of every user, plans the builds and chooses the machine
for each one. nix-daemon does the work on the store and the builds on this machine.

pynixd must be a trusted user of nix-daemon. It runs as root, and nix-daemon trusts root
unless `trusted-users` leaves it out. Without that trust, nix-daemon 2.36 does not record
which path a content-addressed build on another machine made. The client then fails with
`cannot operate on output 'out' of the unbuilt derivation`.

## Get paths from nixkube in a pod

pynixd in a pod can use nixkube's store-request socket as a substituter. nixkube
puts each path into the pod's `/nix/store`, and pynixd only registers it, so the pod
stores no second copy. It is off until `nix.conf` names the socket:

```
extra-substituters = nixkube-store-request:///run/nixkube-store/sock?trusted=1
```

- The store must be `managed`. With nix-daemon, pynixd refuses such a path.
- `?trusted=1` is necessary when `require-sigs` is on: the paths come without
  signatures.
- nixkube must give the container the socket. That needs an annotation, a volume for
  the store and a namespace that may ask. nixkube's
  [NRI guide](https://nixidae.org/nixkube/guides/nri.html) shows a whole pod.

## When pynixd fails

Nix's own daemon is installed beside pynixd, and nothing starts it. When pynixd is dead
or hangs and you must build, for example to repair the system, start its socket:

```console
$ sudo systemctl start nix-daemon-fallback.socket
$ NIX_REMOTE=unix:///nix/var/nix/daemon-socket/upstream nix build --no-link nixpkgs#hello
```

It serves the same store, and pynixd can run at the same time. It reads the
substituters of `nix.conf` and the HTTP caches in pynixd's `stores`, but none on
`localhost`, because that can be pynixd's own cache. `services.pynixd.fallbackSubstituters`
sets another list. A switch does not stop this daemon. Stop it when you are done:

```console
$ sudo systemctl stop nix-daemon-fallback.socket
```

A store on PostgreSQL has no such daemon, because Nix cannot open it.

## Go back

The system without pynixd is there already, so this needs no build and no daemon:

```console
$ sudo /run/current-system/specialisation/nix-daemon/bin/switch-to-configuration test
```

nix-daemon then serves the same store. `test` does not change the boot entry: the
next boot runs pynixd again. The boot menu shows both.

To stay on nix-daemon alone, remove pynixd from the configuration and switch. To keep
pynixd in front of it, [set `managed = false`](#keep-nix-daemon-behind-pynixd).
