# Containerfile builds

A Containerfile (or Dockerfile) builds into a store path, with the engine the
user already uses: buildah or BuildKit. The image is an OCI image layout in
`$out`. nixidae/nixidae#1944 holds the plan and the measurements; this page
says how it works and what it costs.

## Use

```nix
let
  pynixd = import sources.pynixd { inherit pkgs sources; };
in
pynixd.lib.containerfile.build {
  name = "app";
  context = ./.;                 # Containerfile and .dockerignore in it
  engine = "buildkit";           # or "buildah", the default
  buildArgs.VERSION = "1.2";
}
```

The output holds `oci-layout`, `blobs/` and an `index.json` with one manifest,
named with `tag` (default `latest`). `skopeo copy oci:$out:latest ...` pushes
it; `ociLayout` turns a dockerTools image into a layout that `bases` gives a
`FROM` line, with no registry. `buildAttrs` gives the derivation's attributes
from the same arguments, for a place where the `.drv` cannot go.

The store needs the `containerfile` plugin and `uid-range`:

```json
{"derivation_plugins": [{"kind": "containerfile"}]}
```

and in nix.conf `auto-allocate-uids = true`, the experimental features
`auto-allocate-uids` and `cgroups`, and `uid-range` in `system-features`.

## How it works

Three parts, each replaceable:

| part | where | knows |
| --- | --- | --- |
| derivation plugin interface | `pynixd_store/builder/plugin.py` | nothing of containers |
| `containerfile` plugin | `pynixd_store/builder/containerfile.py` | nothing of any engine |
| builder and engines | `pynixd-containerfile/` | the engines; nothing of pynixd |

**The derivation** requires the features `containerfile` and `uid-range`. Its
builder is `pynixd-containerfile`, and its structured attributes name the
engine, its programs, the context, the Containerfile and the build options.

**The plugin** owns the feature `containerfile`. For a build that requires
it, pynixd's sandbox changes in three ways:

- The builder shares the host's network, as a fixed-output build does.
- Nix's syscall filter is off. The filter refuses a setuid file, and both
  engines failed to unpack a base layer that held one. Debian and Ubuntu bases
  hold several.
- A cache directory is bound at `/containerfile-cache`, one per
  `auto-allocate-uids` slot. The files there belong to the slot's ids, so
  another slot's build cannot use them. The allocator takes the lowest free
  slot, so builds one after another share slot 0's cache.

The plugin refuses a build without `uid-range`, and one that does not run in
pynixd's namespace sandbox on the host (a build VM, a pod's runner).

**The builder** runs as root of the build's user namespace. Before the engine
starts, it mounts a tmpfs on `/run` and `/var`, a `/dev` of its own
namespace, and `cgroup2` (`sandbox.py` names the failure each one fixes).
With the network, pynixd's helper binds the host's `/sys`, because the kernel
mounts a `sysfs` only in a network namespace the build owns. Then the engine
builds:

- buildah: `vfs` storage and `chroot` isolation, in the cache. buildah
  records no last use of an image, so the builder keeps a ledger in the
  cache. It stamps each image the build made or reused (buildah's
  `--> Using cache` lines), and each image under one of those.
- BuildKit: `buildkitd` on the cache for the length of the build; runc runs
  each `RUN` step.

After the build, the builder prunes the cache to `cache_max_bytes`, least
recently used first. Unset, the cap is BuildKit's own default, for both
engines: 80 % of the disk, at most 100 GB.

One `buildkitd` per build, not one that stays up: the derivation names the
engine, so the hash says which BuildKit built the image, and the daemon runs
inside the build's namespaces, cgroup and timeout. A `buildkitd` that the host
runs does not meet it. BuildKit locks only its own state directory, and the
sandbox has its own `/run`, `/var`, `/etc` and cgroup namespace. The network
is the host's, so the builder turns off what could change it: no CNI or bridge
network, no containerd worker, and an empty configuration file.

A new engine is a class in `pynixd-containerfile` and an entry in
`engines` (`pynixd/nix/containerfile/default.nix`). pynixd needs no change.

**The collector** deletes a slot's cache whole, by the rules it deletes store
paths by (nixidae/nixidae#1946). Store paths go first. Without
`gc_target_usage`, a cache idle past `gc_max_age` goes. With it, the caches
on the store's file system go oldest first while the disk is over the
target, and a cache elsewhere goes by age. A build holds `uid-<uid>.lock`
beside its cache, so the collector skips a cache in use. The lock's
modification time is when a build last ended; it sits outside the bind,
where the build cannot change it. The next build of the slot starts with an
empty cache.

## What the impurity costs

A Containerfile build reads the network: base images by tag, package
managers, `curl`. Nix cannot pin any of that, and this design does not try.
The output path is input-addressed: it names the Containerfile, the context
and the options, never the image. These are the consequences.

- **Two builds of one derivation can give two images.** A base tag moves,
  a package mirror updates, a timestamp differs. `nix build --check` reports
  the derivation as not deterministic, and that is correct.
- **Nothing rebuilds when the network changes.** A new `ubuntu:24.04` does
  not change the derivation, so a store that has the output keeps it. To take
  the new base, change an input: a build argument, the Containerfile, or a
  digest in `FROM`. `noCache = true` also skips the engine's own cache.
- **A substituted output is the first builder's.** A binary cache serves
  whichever image was built first under that path, on whichever machine.
- **The engine's cache is state outside Nix.** A `RUN apt-get update` that
  the engine cached stays cached across derivations of the same slot. Two
  stores, or two slots, can give different images for one derivation.
- **Signatures are not checked.** The engine's signature policy accepts any
  image. A registry that is compromised gives a compromised base.
- **Any trusted client's derivation can ask for this sandbox.** The plugin
  checks the features a derivation requires, not its builder. Every
  derivation that requires `containerfile` and `uid-range`, whatever it runs,
  gets the host's network, no syscall filter and a writable directory that
  outlives the build. Only a trusted client (`trusted-users`, an admin key)
  may build one, directly or as the input of another derivation. An
  untrusted client gets `only trusted users may build with the features
  'containerfile'`, before the build is queued (nixidae/nixidae#1945). A
  store that already holds the output gives it to any client.
- **The cache is shared by every build of a slot.** A build can change the
  layers that a later build of another user's derivation reuses.
- **The sandbox is weaker.** The builder has the network and no syscall
  filter. The engine's own isolation runs each step, under the build's user
  namespace and cgroup.

If an image must be reproducible, build it with `dockerTools` or
`nix2container`. This feature brings an existing Containerfile in as it is.

## Open

- The trust check knows only the plugins of the instance's own store. A
  front instance without the plugin sends a `containerfile` build to a
  pynixd builder that has it, and the builder sees the front's trusted key,
  not the client. Until the front knows its builders' plugin features, keep
  untrusted clients off a front with such builders (nixidae/nixidae#1953).
- buildah's ledger reads the `--> Using cache` line, which is buildah's human
  output. If the line changes, a reused image goes sooner: a step builds
  again, and the image stays correct. buildah's `rmi` also deletes an
  untagged parent with no other child, even one a later build used
  (nixidae/nixidae#1946).
- One cache for all slots needs an idmapped mount; until then each slot has
  its own.
- nixkube's build pods run the build as one uid, with no `uid-range`
  (nixidae/nixidae#1947).
- The engine builds run in the extended set only: they took 306 s, past the
  standard set's budget. The test that pulls from Docker Hub
  (`test_an_engine_pulls_from_a_registry_and_fetches_in_a_run_step`) also
  needs a guest with an uplink, so it runs by hand only.
