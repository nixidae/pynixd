# Impure build caches in pynixd (research, 2026-12-20)

Not a decision. Input for an RFC: incremental Chromium builds for domicile, cached by pynixd, on local hosts and
on AWS spot builders.

## What domicile does today

`Lillecarl/domicile` (workspace `domicile-reapi`, `nix/local-build.nix`, `nix/build-runner/`):

- Derivations set `__noChroot`, so every host needs `sandbox = relaxed`.
- A NixOS service, `domicile-build-runner`, runs each job as the fixed user `domicile-build` in
  `/srv/domicile-engine`. The derivation streams the job's output and copies its stage directory to `$out`.
- The reason for the service: Nix picks a build user per build, and only a file's owner may set its mtime. The
  earlier `claim` step re-owned the tree with a reflink copy: 4 minutes, and once it filled the disk.
- `requiredSystemFeatures = [ "domicile-build-runner" ]` keeps the builds on the one host that has the tree.
- The cache's name is the path `/srv/domicile-engine`, hard-coded in Nix. One `flock` in the job serialises builds.

Faults:

1. `__noChroot` drops the whole sandbox, not only the part the build needs: the builder sees all of `/`.
2. A per-project root service, socket protocol and NixOS module, for one property: a stable owner.
3. The job's environment travels over a socket and runs outside Nix's process tree: no cgroup, no build
   timeout, and a cancelled build keeps running to its end (by design, to protect the tree).
4. Nothing reclaims the tree. The GC does not know it exists.
5. The tree cannot move between hosts.

## Local: the `impure-cache` derivation plugin

pynixd has derivation plugins (`pynixd-store/src/pynixd_store/builder/plugin.py`, nixidae#1918). A plugin
owns one system feature, may add writable binds and environment variables, and holds state for the build's
lifetime. The `containerfile` plugin already keeps a flock-held cache per build slot, which the GC reclaims.

Prototype: `pynixd-store/src/pynixd_store/builder/impure_cache.py`.

- The derivation sets `requiredSystemFeatures = [ "impure-cache" ]` and `impureCacheKey = "domicile-chromium-x64"`.
- `prepare` takes `<root>/<key>.lock` (`flock`, in a thread), then binds `<root>/<key>/tree` at `/impure-cache`.
  Builds of one key queue. Builds of other keys run side by side.
- **Ownership: an idmapped mount.** Files are root's on disk. `mount_setattr(MOUNT_ATTR_IDMAP)` shows disk ids
  `0..count` as the build user's ids, so every build user owns the tree, with no chown and no copy. A `uid-range`
  build gets its 65536 ids mapped. The mount is `nosuid,nodev`.
- The sandbox stays: chroot, namespaces, seccomp, no network. No `sandbox = relaxed`.
- The GC reclaims a key's tree whole (`ReclaimingPlugin`), never while a build holds its lock.
- Only trusted clients may require a plugin's feature (`pynixd.trust.plugin_refusal`).

Measured (`docs/research/plugin_probe.py`, Linux 7.3.8, tmpfs, unprivileged user namespace):

- Build user 1001 writes `obj-1.o`. Build user 1002, in a later build, sets its mtime. Both files are uid 0 on
  disk.
- The idmap survives `child.py`'s `MS_BIND | MS_REC` inside a new user namespace that maps sandbox uid 1000.
- Two builds of one key run one after the other. A build of another key runs while the first one holds its lock.
- No mount is left after the builds.

Not tested: a real pynixd build through the plugin (needs the root guest suite), ext4/xfs/btrfs (tmpfs only).

Open points:

- The output path names the derivation, not the bytes. Two builds of one derivation give different outputs.
  This is the containerfile plugin's cost too (`docs/design/containerfile.md`).
- The source checkout. Domicile keeps the git checkout in the tree and resets it per build. With the plugin the
  checkout lives under the key too, and the derivation's own source (the series) arrives as a store path.
- `.gclient sync` needs the network. Either a second key, filled by a fixed-output or network-shaped build, or
  the plugin gives `network = True` to some keys (configuration, not the derivation).
- The key is a derivation attribute, so changing it changes the hash. That is wanted: the key names the cache.

## Remote: where the tree lives when builders are ephemeral

The scheduler already prefers stores that hold the inputs (`placement.py`, `missing_input_bytes`). An impure
cache is one more input that is large, mutable, and exclusive.

AWS findings (prices pulled 2026-12-20, eu-north-1 unless noted; sources in the session report):

| Store for the tree | Fit | Lock | ~200 GB/month |
|---|---|---|---|
| EFS, S3 Files | bad: ~1-22 ms per metadata op, ninja does millions | none | $60+ |
| FSx Lustre | metadata-bound; minimum 1.2 TiB | none | ~$175 |
| FSx OpenZFS Single-AZ | NFS, sub-ms; clones from snapshot are instant | export to one IP | ~$36-62 |
| EBS gp3 from snapshot | local block device; ~1.3x instance store in one measurement | attach is exclusive | ~$17 + snapshots |
| Instance NVMe | best, lost on stop | the instance | included |

NFS has no idmapped mounts, so the plugin's ownership answer does not work on EFS/FSx. Another reason against.

The design that fits: **one EBS snapshot chain per key.**

1. A spot builder starts (pynixd's EC2 provisioner, `pynixd/provisioning/ec2.py`).
2. The builder creates a volume from the key's head snapshot, in its own AZ (snapshots are regional), with a
   provisioned initialisation rate (300 MiB/s: ~6 minutes and ~$0.38 per 100 GB, no Fast Snapshot Restore).
3. It attaches the volume (exclusive), mounts it as the plugin's `<root>/<key>`, builds.
4. After the build it snapshots the volume and moves the key's head pointer with a compare-and-swap (DynamoDB
   conditional write, or S3 `If-Match`). A builder that loses the race drops its snapshot.
5. The lease: holding the head pointer's version. Not needed for correctness when every build forks from a
   snapshot, only to avoid wasted work.

Optionally copy the volume to instance NVMe before the build and build there. Cost: one copy each way.

Spot (feed prices, check with `describe-spot-price-history`): c7a.48xlarge, 192 vCPU, $2.12/h in eu-north-1;
m7a.48xlarge $1.61/h. Chromium builds only on x86_64 hosts.

pynixd changes this needs: a provisioner field for "volume from snapshot of key K", a plugin option to find the
key's tree on a mounted volume, and a scheduler feature (`impure-cache:<key>`) that steers a build to a builder
that holds or can restore the key. The head pointer lives outside pynixd's store DB.

## REAPI: the other half

pynixd's REAPI server (`pynixd/reapi/`) makes every compile a derivation: a sandbox, a store registration and a
scheduler round trip per action. Recorded: about 61 ms per no-op action on a remote builder (87ffe9ea7), and
//base of the fork in 12.5 minutes on one host (domicile dd618bc18924). Chromium has ~60k actions.

Prior art (Electron, NativeLink, BuildBuddy) runs siso against an action cache with local execution
(`-re_exec_enable=false`), not remote execution. For pynixd that means: siso in the build, with an impure-cache
tree for `out/`, and pynixd's REAPI serving only the action cache and CAS, no per-action derivation. Both halves
compose: the tree gives incremental builds on one key, the action cache shares compiles between keys and hosts.

## Suggested order

1. The plugin, with a root-suite test that builds twice under two build users. Port domicile's `engineBuild`
   to it and drop the runner service. Measure against the 6-minute incremental figure.
2. A cache-only REAPI mode in pynixd: ActionCache + CAS, no Execution. Measure siso hit rates on a pin bump.
3. The EBS snapshot chain, only when spot builders are wanted.
