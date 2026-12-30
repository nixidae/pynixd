# Impure build caches in pynixd (research, 2026-12-20)

Not a decision. Input for an RFC: incremental Chromium builds for domicile, cached by pynixd, on local hosts and
on AWS spot builders.

What is built is in [Impure caches](../design/impure-cache.md): the plugin, the pool that gives it to its builders,
and the [store volume](../design/remembered-store.md) that keeps the trees between EC2 builders. No code follows the
sections on EFS, S3 packs, a volume or snapshot per key, the lease and the manifest sync. The sections with "live" or
a run's name measure what is built.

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

The plugin: `pynixd-store/src/pynixd_store/builder/impure_cache.py`.

- The derivation sets `requiredSystemFeatures = [ "impure-cache" ]` and `impureCacheKey = "domicile-chromium-x64"`.
- `prepare` takes `<root>/<key>.lock` (`flock`, in a thread), then binds `<root>/<key>/tree` at `/build/impure-cache`.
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

Not covered by the probe: a real pynixd build through the plugin, and a disk file system. Domicile's builds below use
both: the tree is on the builder's root disk first, and on XFS on a store volume from 2026-12-22.

Open points:

- The output path names the derivation, not the bytes. Two builds of one derivation give different outputs.
  This is the containerfile plugin's cost too (`docs/design/containerfile.md`).
- The source checkout. Domicile keeps the git checkout in the tree and resets it per build. With the plugin the
  checkout lives under the key too, and the derivation's own source (the series) arrives as a store path.
- `.gclient sync` needs the network. Either a second key, filled by a fixed-output or network-shaped build, or
  the plugin gives `network = True` to some keys (configuration, not the derivation).
- The key is a derivation attribute, so changing it changes the hash. That is wanted: the key names the cache.

## Remote: where the tree lives when builders are ephemeral

The scheduler already prefers stores that hold the inputs (`placement.py`, `missing_inputs`). An impure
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

## Design: impure caches on EFS (User's direction, 2026-12-20)

User chose EFS for both the impure caches and the store, with Postgres for the store DB.

### Measured facts this rests on

- EFS never updates atime on a read: same mount, a `noac` mount and a fresh mount all kept a 2020 atime
  after `cat` (`touch -a` does stick). Cleanup therefore uses `ninja -t cleandead` inside a tree and the lock's
  mtime between trees, never atime.

### Keys

A key names one tree that one build at a time mutates. The plugin builds the key, the derivation names a part:

    <name>/<system>/<variant>     domicile-chromium/aarch64-linux/release

- `name` and `variant` come from the derivation (`impureCache.name`, `impureCache.variant`). `variant` holds
  what makes two out directories incompatible on one system: gn args profile, target CPU of a cross build.
- `system` is the derivation's own `system`, added by the plugin. A derivation cannot leave it out, so an
  aarch64 and an x86_64 build never share a tree, and `cleandead` in one never sees the other's outputs.
- One tree per key holds both `src/` and `out/`. Separate keys per platform cost a second source copy (~30 GB,
  ~$9/month on EFS) and buy no cross-platform lock: aarch64 and x86_64 build at once.

### Source: manifest sync, not checksum sync

The source comes from the store, where every file has mtime 1. Copied as is, the build tool misses every edit;
copied fresh, it rebuilds everything. Domicile's answer (`rsync --checksum`) reads every byte of the tree: on EFS,
gigabytes per build.

Instead a derivation computes the source's manifest (path, mode, sha256) once; the store caches it. The tree
keeps the manifest it was last synced to. A build diffs the two manifests and writes only changed files,
deletes removed ones, and never reads the cached tree. Changed files get a fresh mtime, unchanged files keep
theirs: exactly what ninja needs. A missing or corrupt manifest falls back to a full copy (a full rebuild).

### Build tool: siso, offline

Read from source (ninja in nixpkgs; siso at chromium.googlesource.com/build, `siso/`; n2; samurai):

| Tool | Builds Chromium | Before the first command | Content change at mtime 1 noticed |
|---|---|---|---|
| ninja | yes, `use_siso = false` | serial stat of the target graph (`graph.cc` `RecomputeDirty`) | no |
| siso | yes, the default; `siso ninja --offline` without remote execution | parallel `os.Lstat` of the previous state, GOMAXPROCS workers (`hashfs/state.go` `updateFromDisk`), then a serial stat of files the state lacks | no: sources are exempt from digest reconcile (`state.go`, "user may want to trigger build by touch") |
| n2 | unclear: gn's `subninja` is partial | none; lazy per step | no |
| samurai | untested | serial, like ninja | no |

Consequences:

- siso, because its startup pass is parallel: on network storage its cost is latency divided by the core
  count, not latency times the file count.
- No tool sees a content change behind an unchanged mtime, so the tree needs its own source copy with real
  mtimes. The store path cannot be used in place.
- siso keys its state by absolute path, and resolves symlinks first. The tree must sit at one fixed path: a bind
  mount (the plugin's `/impure-cache`) works, a symlink to a store path does not.
- watchman (`SISO_FSMONITOR`) would skip the stat pass but needs inotify, which NFS lacks.

### Crash consistency

A spot interruption can leave a truncated `.o` with a fresh mtime, which ninja then trusts. So:

- At acquire the plugin writes `.lease` (holder, generation, start time) into the tree, and removes it after a
  build that exited 0.
- An acquire that finds a `.lease` from a dead holder deletes every file under `out/` newer than the last clean
  finish (`.clean`, written with the removal), then runs the build.
- After a clean build the derivation runs `ninja -t cleandead`, and `ninja -t recompact`.

### Locking and placement

The lock must sit in the scheduler, not only in the sandbox: two builds of one key placed on two 192-core
machines leave one machine paid for and blocked.

- A key is a scheduler resource of capacity 1. A build that needs a held key waits in the queue and launches
  nothing. With EFS every machine reaches every key, so placement needs no locality.
- The lease row lives in Postgres (`impure_cache_lease`: key, holder, generation, heartbeat), next to the
  store DB User wants there anyway. The generation is a fencing token: the plugin writes it into `.lease`, and
  a holder whose heartbeat lapsed finds a newer generation and fails its build.
- The NFS POSIX lock (`flock` maps to it on NFS) stays as the second guard inside one machine.

### EFS mount per lease

- One access point per key: root `/caches/<key>`, `PosixUser` forced to the cache owner. Every build user then
  owns the tree, so mtimes can be set with no idmap (NFS has none). With EFS IAM auth a builder reaches only
  the key it holds.
- The plugin mounts the access point at acquire and unmounts at release, through the efs-utils mount helper:
  it runs efs-proxy, which the EFS performance page gives 1,500 MiB/s per client against 500 MiB/s for a plain
  kernel mount, and it sets `read_ahead_kb` to 15 MB.
- Mount options are the ones AWS recommends and nothing else. `nocto,actimeo=3600,nconnect=16` together
  livelocked the NFS client on kernel 7.0.0-1021-aws: 24 million WRITE calls in an hour for 16 files, ~44 GB
  of metered I/O. `actimeo` alone is measured separately.
- The idmapped bind of the local prototype stays for local trees.

### GC

- The lease row's last release replaces the lock file's mtime as "last used" when the cache is shared.
- The collector deletes a whole key after N days unused, never while leased. EFS lifecycle moves a cold key's
  files to Infrequent Access first, which costs less and deletes nothing.

### Unpacked sources stay out of the store

A new store path on EFS costs one round trip per file, whatever moves over the wire: 1.2 M files at the
measured ~590 creates/s is ~35 minutes. The tree needs its own real-mtime copy anyway (above), so the store
keeps the source as one tarball plus its manifest, and the tree is updated from the tarball by manifest diff.
A Chromium version bump then writes only the files that changed.

### File-level dedup between stores (deltanar-like)

Builders that share the store on EFS never transfer between each other. At the edges (dynhetz to AWS, any other
builder) a copy can send the file list first: (path, mode, content hash). The receiver checks each hash against
`/nix/store/.links/<hash>`, the optimised store's content index, and asks for the missing files only; it then
assembles the path from hardlinks plus new files and checks the NAR hash. It saves bytes, not round trips: on
EFS each hardlink still costs about one create.

### What pynixd needs

1. The plugin with keys, manifest sync, `.lease`/`.clean` recovery and per-lease EFS mounts.
2. A resource-aware queue: builds that name a held key wait without launching.
3. Postgres: the lease table, and advisory locks for the store's path locks and build dedup (the multi-writer
   store DB).
4. The store on EFS, as a separate step, with its own benchmark.

## Storage options measured and priced (2026-12-20)

Measured on a c7gd.4xlarge in eu-north-1a, EFS Elastic, same-AZ mount target, Python stdlib, 200k files of 6 KB:

| | NVMe | gp3 | EFS |
|---|---|---|---|
| create tree, 16 threads | 12.9 s | 12.9 s | 708.7 s |
| serial stat walk, cold attributes (ninja startup) | 0.49 s, 2.4 µs/file | 0.47 s | 150.9 s, 755 µs/file |
| one create + 6 KB write + close | — | — | 8.5 ms median |
| one open + 6 KB read | — | — | 1.1 ms median |

Ninja stats in one thread, so `nconnect` cannot shorten its startup: about 6 minutes for 500k inputs on EFS.

Prices: AWS Price List, eu-north-1, pulled 2026-12-20. Model: two keys of 100 GB each (aarch64, x86_64), 60
incremental builds a month, each reading 20 GB and writing 5 GB of the tree.

| Option | Working-tree speed | ~Monthly | Cold tier | Verdict |
|---|---|---|---|---|
| EFS live tree | as measured above | storage $60 (Standard $0.30/GB) + reads $0.03/GB, writes $0.06/GB ≈ $54 → ~$115 | IA $0.016/GB + $0.01/GB access; Archive $0.008/GB | simplest, slowest |
| FSx OpenZFS Single-AZ | NFS, a few hundred µs (unmeasured) | $19 storage + ~$43 for 160 MB/s, always on → ~$62 | backups ~$0.05/GB | instant clones; never scales to zero |
| FSx Lustre | metadata-bound | minimum 1.2 TiB → ~$175 | S3 repository link | too big for this |
| S3 Files | EFS semantics, ~1 ms hot | EFS prices + S3 | S3 classes | EFS with extra steps |
| Mountpoint for S3 | — | S3 | S3 | no rename, symlinks or in-place writes: cannot hold a tree or a store |
| Storage Gateway (file) | NFS to an always-on appliance VM | the VM, ~$150+ | S3 | the appliance is the bottleneck |
| EBS snapshot chain | local gp3 | snapshots $0.0475/GB + $0.0038/GB per restore at 300 MiB/s → ~$35 | snapshot archive $0.0125/GB | block-level, slower restore |
| **S3 packs + local NVMe** | **local NVMe** | Standard $0.023/GB ≈ $5-7 with two generations; requests ≈ cents | Glacier IR $0.004/GB, Intelligent-Tiering | fastest and cheapest; needs code |

S3 packs: the tree as content-defined chunks (casync/desync style) in S3, plus a manifest per generation that
keeps paths, modes and nanosecond mtimes. A lease downloads the chunks it lacks onto instance NVMe with parallel
GETs, the build runs at local speed, and release uploads only new chunks and a new manifest. Restore time is
bounded by the NIC: 100 GB at 50 Gb/s is ~20 s of transfer, plus unpacking on 192 cores. A generation pointer with
compare-and-swap in Postgres replaces the exclusive lease: two builds of one key may fork, and the later one to
commit becomes the head. The scheduler still prefers to serialise, to reuse work.

Requirements it adds: builders with instance NVMe (c8gd, c7gd, i4g, not c8g.metal), or gp3 with provisioned
throughput, or tmpfs on 384 GB machines. S3 request prices above are the standard tier's (not verified for
eu-north-1).

## Measurements on the real tree (2026-12-20)

c7gd.4xlarge (16 vCPU, 950 GB NVMe, up to 15 Gb/s), eu-north-1a. Tree: chromium-159.0.8154.58, 1,200,118 files,
160,416 directories, 23.53 GiB; 805k files under 4 KB. "Cold" means caches dropped, and for network storage a
fresh mount. Serial stat is ninja's startup; the 64-thread stat is siso's. Logs: `scratch/impure-cache/steps-*.log`
in the solid-kubernetes checkout (not durable).

| | NVMe | gp3, 3000 IOPS | loopback XFS on EFS |
|---|---|---|---|
| fill from NVMe (tar pipe) | — | 298 s | 392 s |
| cold serial stat | 39 s, 33 µs/file | 88 s, 73 µs | 217 s, 180 µs |
| cold stat, 64 threads | — | — | 64 s, 53 µs |
| warm serial stat | 4 s, 3.3 µs | 4 s | 4.2 s, 3.5 µs |
| cold reads of 5% of files (1 GiB, 16 threads) | 260 MiB/s | 54 MiB/s (IOPS bound) | 80 MiB/s; 173 at 64 threads |

Native EFS, through efs-proxy, recommended options, 50k files of 6 KB:

| Threads | create | cold serial stat | cached serial stat |
|---|---|---|---|
| 16 | 272 files/s | 870 µs/file | 340 µs |
| 64 | 590 files/s | 876 µs | 358 µs |

Transfer and packing (same host):

| | Result |
|---|---|
| S3, 16 GiB in 256 MiB objects, s5cmd 64 workers | 20 s up, 21 s down (~800 MiB/s, the NIC) |
| tar, zstd -3 on 16 cores | 364 s, 6.8 GB in 102 parts of 64 MB |
| upload / download of those parts | 5.0 s / 4.6 s |
| unpack from local parts | 48 s |
| EBS attach, API call to attached | 1.8 s |

Native EFS with the real tree (efs-proxy, recommended options unless named):

| | Result |
|---|---|
| copy from NVMe, 64 threads | mkdir 682 s + files 3,241 s: 65 min, ~370 files/s |
| cold stat, 64 threads | 127 s, 105 µs/file; 256 threads 134 s, so ~9,500 stats/s is the ceiling |
| serial stat right after that prewalk | 1,120 s, 934 µs: the default attribute cache (60 s) has expired |
| cold serial stat | 1,575 s, 1,312 µs/file: 26 min of ninja startup |
| `actimeo=3600` alone: 64-thread prewalk, then serial stat | 124 s, then 5.5 s (4.6 µs/file) |
| `actimeo=3600` alone, 20k-file synthetic | 22,000 WRITE calls, one per file: no livelock |

`actimeo=3600` without `nocto` and `nconnect` is safe, and it makes the prewalk pay off: siso's parallel stat
then costs ~2 minutes cold on any build, ninja's serial one 5 s after it. It breaks AWS's "recommended options
only" advice, and another writer's change stays invisible for an hour, which the exclusive lease rules out.

Loopback XFS image on EFS, 200k-file synthetic: create 14 s (local speed), unmount flushes in 0.5 s, attach and
mount at a fresh lease take 0.24 s.

Moving the tree to and from NVMe (same host, 16 cores; tar of the tree is 26.6 GB and takes 371 s single-threaded,
which is the cost of reading 1.2 M files once):

| Codec on that tar | compress | size | decompress |
|---|---|---|---|
| zstd -1 -T16 | 19 s | 7.40 GB | 24 s |
| zstd -3 -T16 | 11 s | 6.81 GB | 25 s |
| zstd -9 -T16 | 36 s | 6.13 GB | 23 s |
| zstd -3 --long=27 -T16 | 30 s | 6.14 GB | 23 s |
| **pzstd -3 -p16** | 18 s | 6.84 GB | **2.2 s** |
| lz4 -1 | 55 s | 9.93 GB | 18 s |
| xz -1 -T16 | 155 s | 6.18 GB | 19 s |

zstd decompresses one frame in one thread, whatever `-T` says. pzstd writes independent frames and decompresses
them in parallel: ten times faster. Decompression is never the bottleneck once the frames are independent.

| Tree as one image | build | size | cold serial stat | cold stat, 64 threads |
|---|---|---|---|---|
| EROFS, no compression | 143 s | 25.4 GB | 38 s | 40 s |
| EROFS lz4 | 92 s (76 s from a tar) | 12.7 GB | 26 s, 22 µs | 33 s |
| EROFS lz4hc | 184 s | 11.6 GB | 26 s | 35 s |
| EROFS zstd-3 | 165 s | 9.9 GB | 27 s | 34 s |
| EROFS zstd-3, 64 KiB clusters | 186 s | 9.3 GB | 28 s | 34 s |
| XFS image on NVMe | 369 s fill | 29.3 GB allocated | 12 s, 10 µs | 31 s |

| Other transfer shapes | Result |
|---|---|
| 128 tar.zst packs by file list, 16 at a time | create 25 s, 7.19 GB; extract 46 s |
| XFS image NVMe → EFS, 8 dd streams | 48 s (~610 MiB/s) |
| XFS image EFS → NVMe, 8 dd streams | 42 s (~690 MiB/s); losetup + mount 8.8 s |
| xxh128 of the image in 4 MiB chunks, 16 processes | 21 s |

Dirty tracking with one incremental build's writes (`mutate.py`: append to 12k files, 2,000 new 1 MiB objects,
1,000 deletes; 10 s on plain XFS):

| Layer | write time | delta | delta packed | replay | cold stat after replay |
|---|---|---|---|---|---|
| dm-snapshot, 8 KiB chunks, under XFS | 9.0 s | 2.42 GB | zstd: 0.61 GB in 3.2 s | attach + mount 0.09 s | 31 s at 64 threads |
| qcow2 over a raw base, qemu-nbd | 9.4 s | 3.51 GB | — | — | 15.5 s serial, 12.9 µs/file |
| overlayfs upper over EROFS lz4 | 10.2 s | 2.33 GB, 30.5k entries | EROFS layer: 2.21 GB in 2.9 s | stacked mount 0.01 s | 34 s at 64 threads |

A block delta and a file delta are the same size here. The objects dominate both, and the 12k appended files cost
little. The overlay layer is easier to ship and to stack.

EBS key tree: gp3, 100 GiB, 16,000 IOPS, 1,000 MiB/s, XFS, same host (c7gd.4xlarge caps EBS at 20k IOPS):

| | Result |
|---|---|
| create volume / attach (API to attached) | ~15.5 s / 15.7 s |
| fill from NVMe (tar pipe) | 367 s: the same as NVMe, so the reading side is the limit |
| cold stat, 64 threads | 34 s (NVMe-class) |
| cold serial stat | 53 s, 44.5 µs/file |
| cold reads, 1 GiB, 64 threads | 248 MiB/s |
| full snapshot | 138 s |
| one incremental build's writes (`mutate.py`) | 30 s (10 s on NVMe) |
| incremental snapshot | 51 s; 7.9 GB of changed 512 KiB blocks (2.4 GB written: XFS spreads writes) |
| restore from snapshot, lazy | mount 0.05 s; 64-thread stat 34 s, serial 53 s: the same as the source volume |
| restore at 300 MiB/s initialization rate | 64-thread stat 70 s while blocks stream in; fully initialized after 201 s |

A restored volume works at once. Lazy loading did not slow metadata here, probably because XFS metadata sits in
few blocks that the first walk pulls in. The initialization rate is for steady read throughput later, and it
slowed the walk during the fill.

JuiceFS 1.4.2 with Aurora PostgreSQL 18.7 Serverless v2 (same AZ, 0.15 ms query round trip, 1.5 ms commit):
~110 creates/s at 64 threads, 8–12 ms per metadata transaction, Aurora CPU 25–45% at 9–15 ACU. Each create is
one transaction of several statements under a per-inode lock (`pkg/meta/sql.go` `txn`). Five times slower
than native EFS at creates; dropped, with ElastiCache (no persistence) and local Redis.

## Comparison: where a key tree lives on a spot builder

Startup cost of one build on the real tree, measured above:

| Key tree on | Getting it ready | cold 64-thread stat (siso) | cold serial stat (ninja) |
|---|---|---|---|
| native EFS | mount | 127 s | 26 min; 5.5 s after the prewalk with `actimeo=3600` |
| XFS image on EFS, copied to NVMe | 42 s copy + 9 s mount | 31 s | 12 s |
| EBS gp3 16k, restored from snapshot | ~31 s create + attach | 34 s | 53 s |
| EROFS lz4 base + overlay layers, from S3 or EFS | download 12.7 GB + layers | 33 s | 26 s |

### EBS and availability zones

- A gp3 volume lives in one AZ. Multi-AZ volumes exist but do not support Spot Instances (EBS user guide,
  "Multi-AZ volumes"), so they are out.
- Each key has one volume and the volume's AZ. The scheduler launches that key's builder in that AZ: one EC2
  template per AZ, through `template.subnet_id` (`provisioning/ec2.py`). The attach is the lock: EBS lets one
  instance attach a gp3 volume at a time.
- After each build: unmount, snapshot. Snapshots are incremental and regional, so they are the durable copy and
  the way out of an AZ. One build here added 7.9 GB of changed blocks.
- When the key's AZ has no spot capacity: create a volume from the latest snapshot in another AZ (usable at once,
  as measured), and move the key there. The old volume is deleted after the next snapshot.
- Lazy restore works for a fresh builder too, so the volume can be deleted between builds and recreated from the
  snapshot. Snapshot storage ($0.0475/GB) is then the only cost at rest.

### Recommendation

- The store on EFS: shared, regional, written once per path.
- Key trees on EBS: one gp3 volume per key, pinned to an AZ, snapshot after every build. Metadata runs at local
  speed, the attach gives exclusive access, and snapshots give change tracking and AZ moves for free. It needs no
  EFS tuning outside AWS's recommended options.
- Native EFS stays as the fallback for a tree that must be reachable from any AZ at once. It is fine for siso
  (2 minutes cold) and too slow for ninja.

## Domicile's engine on the plugin (2026-12-21)

`nix/native.nix --arg cached true` in Domicile, Chromium 161.0.8206.0 for aarch64-linux, on one c8g.metal-48xl
spot builder (192 cores) in eu-north-1. The tree is on the builder's root disk (gp3, 600 GiB). The edit changes
one constant in patch 0304 (`delay_based_time_source.cc`).

| | uncached, warm builder | cached, cold tree | cached, one-line edit |
| --- | --- | --- | --- |
| input upload from the controller | none | about 30 min | none |
| unpack | 39 s | 57 s | 44 s |
| patch | 2 min 45 s | 2 min 39 s | 2 min 44 s |
| configure (with the sync) | under 30 s | 2 min 22 s | 33 s |
| ninja | 59,998 steps, 14 min 35 s | 59,998 steps, 14 min 17 s | 10 steps |
| submit to output | about 20 min | 58 min | 8 min 25 s |

- The sync of an edit: 999,995 files skipped by size and mtime, 143,165 compared by content and equal, 2
  changed. A cold sync copies 1,247,130 entries inside configure.
- Ninja's 10 steps: the edited file, its archive, `libdomicile_engine.so`, the V8 snapshot generator, the
  snapshot, `chrome`, and two Node actions that run every time.
- Building in the tree costs nothing: 14 min 17 s against 14 min 35 s.
- About 4 minutes of an edit are unpack, patch and configure; the patch phase alone is 2 min 44 s. Most of it is
  extrapolated to be `patchShebangs .`: on dynhetz it took 7.6 s for the 413 rewrites in the `src` tarball's
  523k files, about 15 ms a rewrite, and the build rewrites 5,502. The 335 Domicile patches apply in 1.2 s.
- The rest, about 4 minutes, is the links, the V8 snapshot and packaging.
- A fresh builder's input upload from the controller ran at about 9 MB/s, more than 12 GB. It costs more than
  the compile it feeds.

## The builder fetches its fixed-output inputs (2026-12-21)

The same cold build, with `fetch_fixed_inputs_from = 8 MiB` on the pool
(`design/fixed-input-fetch.md`). A fresh c8g.metal-48xl, an empty tree, and a
patch 0304 value no earlier build used.

| | pushed from dynhetz | fetched by the builder |
| --- | --- | --- |
| builder boot | not recorded | 34 s |
| plan, roots, fetchers' own inputs | none | 2 min 40 s |
| fixed-output inputs | in the push | 57 paths, 10.9 GB, 10 min 41 s |
| push of the rest | about 30 min, more than 12 GB | about 3 min 25 s |
| engine phases (unpack to ninja) | 20 min 15 s | 19 min 41 s |
| submit to output | 58 min | 47 min 34 s |

- The fetches run at about 17 MB/s together. Each one is a single
  `BuildDerivation` on one of the builder's 16 transfer connections, and the
  largest (the 1.6 GB Chromium source) sets the end.
- 3 fetches failed with "platform mismatch": `queryValidDerivers` named an
  `x86_64-linux` `.drv` first. The push sent them. The plan now skips such a
  derivation.
- The packaging step fetched 2 more inputs, 1.1 GB.
- About 5 minutes before the launch are evaluation and local substitution on
  dynhetz. Both runs pay it.

## The remembered store, live (2026-12-22)

`store_volume` on `spot-arm-big`: 300 GiB gp3, 6,000 IOPS, 500 MiB/s
(`design/remembered-store.md`). A cold build (patch 0304 at 504) created the
volume; an edit (505) then ran on a second launch over the same volume.

| | cold, new volume | edit, second launch |
| --- | --- | --- |
| volume | created at the launch | found by its tag |
| attach after `RunInstances` | 5 s | 5 s |
| registered after `RunInstances` | 33 s | 31 s |
| fixed-output fetches | 60 planned, 11.1 GB; 3 failed | 0 planned |
| ninja steps | 59,998 | 10 |
| cache sync | 1,247,131 added | 999,995 unchanged, 2 changed |
| delta, dynhetz to builder (NAR / crossed) | 4.39 GB / 3.83 GB | 257 MB / 0 |
| delta, builder to dynhetz (NAR / crossed) | 1.71 GB / 1.10 GB | 1.71 GB / 977 MB |
| submit to output | 53 min 9 s | 18 min 10 s |

- The second launch is warm on the input side: no fetch, ninja's 10 steps,
  and none of the inputs crosses.
- The output side is not free. The edit pulls three new outputs back,
  1.71 GB of NAR: `domicile-engine-native` 983 MB, `domicile` 432 MB and
  the engine build output, about 290 MB. 977 MB of it crosses (57 %). The
  relinked binaries differ whole, and delta skips only unchanged files.
  pynixd does not log the split per path.
- Both builders ran on `c8g.48xlarge`, not `c8g.metal-48xl`: the metal type
  had no spot capacity in eu-north-1a (`ec2_no_capacity`, 11:21:44), and
  the volume pins the pool to that zone. The cold build is 5.5 min slower
  than the metal cold build of 2026-12-21 (47 min 34 s); the type is one
  difference, not a proven cause.
- 2 of the 3 failed fetches lost the builder's database lock
  (nixidae/nixidae#2012); the third failed upstream. The push covered them.
- The edit started at about 11:13:08 UTC and launched its builder at
  11:21:46: 8.6 min on dynhetz first. The request's spans in VictoriaTraces
  (trace `c6eb18bd…`, and the client's other requests by `client_pid`)
  split it:

  | UTC | what | time |
  | --- | --- | --- |
  | 11:13:09 | `EnsurePath` during evaluation: a 221 MB source, substituted | 67 s |
  | 11:14:25 | one `AddToStore` from the client | 65 s |
  | 11:15:32 | about 450 `.drv` adds, then `BuildPathsWithResults` at 11:15:56 | 24 s |
  | 11:15:56 | from the request to the engine build's queue entry: dynhetz substitutes its 34 inputs from R2 and cache.nixos.org | 347 s |
  | 11:21:43 | the build is queued; `wait` "no store is a candidate now"; launch 11:21:46, joined 11:22:17 | 35 s |
  | 11:22:18 | on the builder: inputs 7 s (nothing crossed), build 332 s, outputs 7 s | 346 s |

  The root goal is `domicile-0.0.0`, so its `pynixd.step.inputs` (783 s)
  holds the engine and native builds too; the 347 s is the request start to
  the first `build` span. The trace holds no build span before that one, so
  the 347 s is substitution and goal work, not building. No span covers an
  input goal (nixidae/nixidae#1713). The builder held all 34 paths.
  Evaluation (the first 2.6 min) is outside pynixd's scheduling. The cold
  build had the same shape, about 10 min (client connect 10:06:14,
  launch 10:16:25).
- The order is the cause. `EnsureDerivationGoal` realises every input in the
  local store (`goals/ensure.py`, step `inputs`) before it queues the build.
  The builder is asked which inputs it has only afterwards, in
  `RemoteBuild.prepare_build`. The pool launches on a queued build that has
  no candidate. `Ahead` would launch earlier, but only a pool with
  `claim_weight` turns it on, and `aws-arm-big` has none. Turned on, it hides
  the 35 s boot inside the 347 s; it does not remove the 347 s.
- dynhetz's GC pass at 11:15:09 deleted 130 paths (22 GB), among them
  `0xaf6xfq…-clang-24`. That was the cold build's copy: the edit's request
  came at 11:15:56, and the edit then substituted the same clang again. So
  GC on dynhetz deleted an input 47 s before a build needed it.
- On a builder that is already up, an edit took 8 min 25 s (2026-12-21).
  The time from a request to a running build on a fresh launch is now set
  on dynhetz, before the launch, not on the builder.

## Deferred inputs and zstd deltas, live (2026-12-22)

The same kind of edit (patch 0304 at 506, Domicile `komwyvsw`) on a fresh
launch over the same volume. dynhetz runs deferred inputs
(`design/deferred-inputs.md`, nixidae/nixidae#2022), and both ends
run the zstd delta codec (nixidae/nixidae#1976). Trace
`18534889802db566e2bcc299f6b5c915`; logs in solid-kubernetes
`scratch/impure-cache/cached-10-deferred-edit.*`.

| | edit, 2026-12-22 11:13 | this edit, 16:46 |
| --- | --- | --- |
| submit to output | 18 min 10 s | 20 min 1 s |
| client evaluation and adds, to `BuildPathsWithResults` | 2.8 min | 8.1 min |
| request to the engine build's queue entry | 347 s | 147 s |
| inputs the local store took before the launch | 34 paths | none: 719 paths, 20.0 GB deferred |
| launch wait | 35 s | 34 s |
| engine build attempt on the builder | 346 s | 349 s |
| ninja steps; cache sync | 10; 2 changed | 10; 2 changed |
| delta, dynhetz to builder (NAR / files / wire) | 257 MB / 0 / not counted | 257 MB / 0 / 372 KB |
| delta, builder to dynhetz (NAR / files / wire) | 1.71 GB / 977 MB / 977 MB | 1.71 GB / 977 MB / 508 MB |

- Deferral works as designed. `build_inputs_deferred` named 719 paths
  and 20.0 GB at 16:56:49, the builder launched 3 s later, and no
  `staging_imported` line followed: the builder held every deferred input.
  The wait from the request to the queue fell by 200 s.
- 147 s still pass before the engine build queues. No span covers an input
  goal (nixidae/nixidae#1713), so the split is unknown.
- The run was slower in total. dynhetz ran about 1,300 queued npm builds
  for another client at the time. A GC pass at 16:47:24, one minute into
  the evaluation, freed 30 GB (usage 75.5 %, target 70 %). The evaluation
  then fetched about 70 x86_64 toolchain paths again. No path was fetched
  twice and none vanished while in use, so this is load and GC policy,
  not a missing root.
- zstd level 1 halved the pull: 977 MB of files took 508 MB on the link,
  ratio 1.92. The same codec gave 3.2 on the 806 MB of changed files in
  `domicile-engine-native` alone (measured locally), so the other two
  outputs compress less. A patch against the previous output (zstd
  `--patch-from`) took `.chrome-unwrapped` from 659 MB to 260 KB
  (nixidae/nixidae#1976).
- On the builder, the engine build repeats unpack (66 s), patch (85 s)
  and configure (89 s) on every edit. The build phase with its 10 ninja
  steps took 48 s.

## Deferred outputs and a prepared tree, live (2026-12-23)

dynhetz runs deferred outputs (`design/deferred-outputs.md`,
nixidae/nixidae#2043) on top of deferred inputs and the zstd codec.
Domicile's engine build no longer unpacks or patches on the builder: a
store path holds Chromium as nixpkgs' recipe prepares it, and the build
syncs that tree plus Domicile's layer into the cached tree (Domicile
`nix/engine-prepared.nix`). The edit: patch 0304 at 507, Domicile
`vysursks`, on a fresh launch over the same volume, with no builder
running at submit. Trace `0450043ccdcfc0ec4c1740a0f9128bcf`; logs in
solid-kubernetes `scratch/impure-cache/cached-13-edit.*`.

| | edit, 2026-12-22 16:46 | this edit, 10:32 |
| --- | --- | --- |
| submit to output | 20 min 1 s | 6 min 52 s |
| client evaluation, to `BuildPathsWithResults` | 8.1 min | 40 s |
| launch wait | 34 s | 42 s |
| engine build attempt on the builder | 349 s | 181 s |
| engine phases: unpack, patch, configure, build | 66, 85, 89, 48 s | none, none, 68, 44 s |
| ninja steps; cache sync | 10; 2 changed | 10; 1 changed |
| `domicile-engine-native`, `domicile` builds | not split out | 27 s, 117 s |
| delta, builder to dynhetz (NAR / files / wire) | 1.71 GB / 977 MB / 508 MB | 1.42 GB / 686 MB / 217 MB |

- The engine build output (`engine.tar.zst`, about 290 MB) stayed on the
  builder: only the next build on that builder reads it. The pull carried
  `domicile` and its runtime closure, which holds `domicile-engine-native`
  (983 MB NAR).
- `before_pull` brings `domicile-engine-native` in as a deferred input of
  the output, through `staging_imported`. That is the same closure, not
  an extra transfer.
- The configure phase still costs 68 s: sync (1.2M paths) and `gn gen`.
  `updateAutotoolsGnuConfigScriptsPhase` adds 41 s. `domicile` itself
  builds for 88 s.
- The evaluation ran on a quieter host. It was 35.6 s alone and 40 s here.
- The first cold build of this tree failed in Dawn's tint generator. Go
  could not create its cache under `/homeless-shelter`, because the cached
  build skips `preConfigure`, and npmConfigHook there exports `HOME`. Fixed
  in Domicile `rorsxyzo`. Cold build with the fix: about 19 min 44 s, in
  two attempts (`cached-11-cold.*`, `cached-12-cold.*`).
- The layer check before it found the prepared tree (16.85 GB NAR) missing
  from the volume, and pushed it from dynhetz in 21 min, at about 13 MB/s.
  The launch for the timed edit found it on the volume. The earlier misses
  followed launches that had no spot capacity in the volume's zone, so a
  builder without the volume is the likely cause; not proven.

## Where a pin bump's time goes (2026-12-23)

A pin bump measured step by step, to find what is left to cut. A salt on
the prepared tree (an experiment commit, not in the Domicile PR) gives a
new `prepared`, so the engine builds from an empty tree as after a real
pin bump; the sources are already on the builder. Logs carry seconds
since submit (solid-kubernetes `scratch/impure-cache/*.log.t`).

### The breakdown

Salted run `cached-23-pin-salt`, trace `7b7c253d6c10cc8430472592280b92cb`:
41 min 21 s, submit to output.

| step | seconds |
| --- | --- |
| evaluation, builder launch | 76 |
| `prepared`: unpack, patch, configure (preConfigure), install | 97, 73, 5, 52 |
| `prepared`: output handling on the builder, after the build | 1133 |
| engine: sync and `gn gen`; ninja (60,371 steps) | 31; 828 |
| engine output handling | 24 |
| `domicile-engine-native` (autopatchelf) | 36 |
| `domicile`: configure 5, build 18, install 28, fixup 20 | 71 |
| pull and registration on dynhetz | 38 |

The output handling of `prepared` (16.7 GB, 1.08 M files) is pynixd's
own, serial, in one Python thread. Timed pass by pass with the builder's
interpreter on the real tree (`regbench`, aws-arm-big, old code):

| pass | seconds |
| --- | --- |
| reference scan | 654 |
| auto-optimise-store (the installer sets it for builders) | 72 |
| NAR hash | 32 |
| fsync (fsync-metadata) | 13 |
| canonicalise (once; `_place` runs it twice more) | 8 |
| delete of the build directory's copy of the tree | 24 |

The reference scan found nix32 runs with a `[nix32]{32,}` regex, which
restarts at every offset of a shorter run: 78 of its 96 s on Chromium's
4.7 GB `src` NAR on dynhetz. `bytes.translate` and `bytes.find` find the
same runs in 5.2 s (landed, `perf(pynixd-store): find reference-scan
runs with translate and find`).

That fix barely moved the builder. Run `cached-24-pin-fixed` (both
fixes, trace `cfcca1f72e4cca2e2cdbdd4f2bdee4b2`) took 39 min 35 s, and
its `prepared` output handling took 1000 s, not 1133. The bench again,
with the fixed scan and a plain read first:

| pass | seconds |
| --- | --- |
| read every file once (one thread, 1 MiB reads), cold | 691 |
| reference scan (fixed), right after, warm | 90 |

CloudWatch counted about 88k read ops a minute on the store volume
during the read: 1470 IOPS, a quarter of its 6000. One reader at queue
depth 1 waits out each EBS request. The builder had 340 GB free and
31 GB of page cache, so nothing evicted the tree: it never was in the
cache. `prepared`'s install ran `cp -a` into `$out`, and on XFS that
is a reflink (50 s for 16.7 GB). A reflinked file is a new inode with
no cached pages, so the 17 GB that unpack and patch had just written
was read again from EBS. Domicile now unpacks the tree in `$out`
(`nix/engine-prepared.nix`); pynixd reads a cold output one file at a
time (nixidae/nixidae#2145).

### Source fetches

The builder fetches each changed DEPS entry itself, from
chromium.googlesource.com (`+archive/<rev>.tar.gz`), not through dynhetz.
161 to 162 changed 85 of 164 entries. In the first 162 build (trace
`89f6f8fe8874340b8026949808ef3d9e`) the prepared tree's inputs step,
where the builder fetches them in parallel, took 239 s; pynixd sends no
span per fetch, so that time is not split by entry. `src` is the one on
the critical path, measured with an empty hash on the builder:

| step | seconds |
| --- | --- |
| download, 1.536 GB at 5.05 MB/s (first byte 0.4 s) | 305 |
| fetchzip's `unpackFile` (single-thread gzip) | 27 |
| fetchzip's move of the tree from `/build` into `$out` | 55 |
| the recipe's `tar --remove-files` of that copy, in `$out` | 344 |

The same tar takes 13 s in `$TMPDIR`, and the same unpack and tar in
`$out` on a freshly unpacked tree take the same time as in `/build`: the
cost follows the cross-mount copy. Domicile's recipe now unpacks and
recompresses in `$TMPDIR` (Domicile `xxrvyqly`): same hash and store
path, post-download work 38 s instead of 427 s. The download itself is
Google's rate.

### The link

dynhetz has a 1 Gbit/s NIC. 2 GiB of random data (no compression or
delta helps):

| | dynhetz to eu-north-1 | eu-north-1 to dynhetz |
| --- | --- | --- |
| S3, 10 to 64 connections | 114 MB/s | 104 to 112 MB/s |
| S3, 2 connections | 105 MB/s | 94 MB/s |
| S3, 1 connection | 87 MB/s | 64 MB/s |
| pynixd, to and from a builder | 77 MB/s (27.9 s) | 85 MB/s (25.2 s) |

Trace `6e7cae5dfe68f8dba09f5de245a780a7`. pynixd runs one TCP stream and
reaches about one stream's rate: 0.68 and 0.78 of the link. Parallel
streams would fill the NIC (nixidae/nixidae#2144). A pin bump's pull is
256 MB on the wire, about 3 s, so this is not where its time goes.

### Delta completeness

The pin bump's pull (1.42 GB NAR) against the previous pin's outputs on
dynhetz, with a floor from `zstd --patch-from` (solid-kubernetes
`scratch/impure-cache/delta_bound.py`):

| | bytes |
| --- | --- |
| files dynhetz already holds (26,095), linked | 605 MB, 0 sent |
| changed files (156) | 810 MB |
| sent: each changed file whole, zstd | 256 MB |
| floor: each changed file patched against its old copy | 322 KB |

`.chrome-unwrapped` (665 MB) patches to 282 KB. The delta sends exactly
the changed files, so the gap is the codec: a patch against the
receiver's old copy (nixidae/nixidae#2142). On this link it saves about
2 s; on a 50 Mbit/s link, about 41 s.

The edit build (`cached-26-edit`, a one-line change to patch 0304 on
the run-25 tree: 274 s, 10 ninja steps) against run 25's outputs:

| | bytes |
| --- | --- |
| files dynhetz already holds (26,100), linked | 726 MB, 0 sent |
| changed files (151; most only name the new store paths) | 688 MB |
| sent: each changed file whole, zstd | 218 MB |
| floor: each changed file patched against its old copy | 291 KB |

The same gap, for the same reason (nixidae/nixidae#2142).

### After the fixes

Run `cached-25-pin-unpack` (trace `8ee735337a67efeb6598bde376989b44`):
the reference-scan fix, Domicile's source recompressed in `$TMPDIR`,
and `prepared` unpacked in `$out`. 32 min 32 s, submit to output,
against 41 min 21 s for the same salted run before the fixes. (The
46 min 21 s pin bump also pulled 388 s of outputs with no delta base,
which a salted run does not.)

| step | run 23 | run 25 |
| --- | --- | --- |
| evaluation, builder launch | 76 | 142 |
| `prepared`: unpack, patch, configure, install | 227 | 117 |
| `prepared`: output handling on the builder | 1133 | 611 |
| engine: sync and `gn gen`; ninja | 859 | 893 |
| engine output handling, `domicile-engine-native` | 60 | 39 |
| `domicile` and the pull | 110 | 147 |
| total | 2481 | 1952 |

The output handling is still 611 s on a warm tree. The same passes,
timed one by one on that builder with the tree in the page cache, add
up to about 205 s (canonicalise three times 25, reference scan 52, NAR
hash 31, auto-optimise 75, fsync 13, delete 8). pynixd times nothing in
output handling, so the other 400 s are not placed yet
(nixidae/nixidae#2147). Evaluation took 125 s to the first build, not
about 70; the cause is not measured.

A builder also powered itself off 650 s into this output handling, in
a run between 24 and 25, and the build started again on a new builder
(nixidae/nixidae#2146). Its idle guard ends a machine after the 600 s
lease and a 60 s margin. Run 24's 1000 s of cold output handling
finished, but all three warm ones since ended near that edge: more
than 650 s (powered off), 642 s and 611 s. Until the guard is fixed, a
warm output handling this long risks the build.

### What is left, step by step

A pin bump on a warm volume, with the source already fetched:

| step | seconds | can it be cut |
| --- | --- | --- |
| `src` download from chromium.googlesource.com | 305 | Not by pynixd: Google serves 5 MB/s. GitHub's mirror (`codeload.github.com/chromium/chromium/tar.gz/<rev>`) answered the builder with HTTP 429 four times out of four. Only on a real pin bump. |
| `src` unpack and recompress | 38 | No: two fast passes in `$TMPDIR`. |
| evaluation and launch | 70 to 140 | Partly: a launched builder is already up (`idle_seconds`). |
| `prepared` unpack and patch | 117 | Little: single-thread gzip and `patch`. |
| `prepared` output handling | 611 | Yes, to about 200 s: nixidae/nixidae#2147. A cold output also needs #2145. |
| engine ninja (60,371 steps on 192 cores) | 840 | Not here: Chromium's own build. Only a change to the build (fewer targets) cuts it. |
| engine, `domicile-engine-native`, `domicile` | 190 | Little. |
| pull, 256 MB on the wire at 85 MB/s | 3 | To 322 KB: nixidae/nixidae#2142. |

With #2147 closed, a pin bump is about 25 min, and ninja is then a
third of it.

## The lost builder, and the output-handling fixes (2026-12-24)

### The idle guard did not end the builder

The builder lost in the middle of the prepared tree's output handling
(trace `f72966da0851b4ce2d975ffd408a25d0`) was not powered off by its
idle guard. dynhetz's own pynixd stalled:

- 21:00:33: a stall report names `Server._gc_tick`, in
  `gc_sql.referrer_first`, on a batch of 104,073 paths.
  `refs & rank.keys() - {path}` copies the whole batch for each path,
  because `-` binds before `&`: quadratic, on the event loop.
- 21:09:24: the builder's reverse session ends, and the controller
  terminates the instance. EC2 reports `Client.UserInitiatedShutdown`
  for a shutdown through its API.
- The attempt lost 770 s, then waited 42 s for a new builder.

The fix orders the same batch in 0.11 s (nixidae/nixidae#2146, closed).
Three runs on a builder cleared the guard:

| run | output handling | what it showed |
| --- | --- | --- |
| 6 GB of nix32 text, no build process | 883 s | the builder survived past the guard's 660 s |
| 1.1 M nix32 files | 1115 s | a fresh `pynixd state` starts in 0.86 to 0.88 s |
| 1.1 M files, 17 GB, warm | short | the daemon answers in at most 3.4 s |

Two leftovers are filed: the GC tick still blocks the loop for about
3 s at a time (nixidae/nixidae#2151), and a builder whose session drops
is ended with no grace for a reconnect (nixidae/nixidae#2152).

### Read-ahead of a cold output

The first pass now reads a cold output ahead with 32 threads of
`POSIX_FADV_WILLNEED`, when at least an eighth of its first 64 files
miss the page cache (nixidae/nixidae#2145). regbench on aws-arm-big,
reference scan of 550 k files, 8.25 GB of source-like text:

| tree | without | with |
| --- | --- | --- |
| cold, a reflink copy | 354.5 s | 97.8 s |
| warm | 16.6 s | 46.3 s with no cache check; skipped since |

Domicile's prepared tree is warm since it is unpacked in `$out`, so a
pin bump does not use the read-ahead.

### Output handling is timed

The builder sends each step's time to the controller
(`BuildResources.output_times`, feature `pynixd-output-times-1`), and
the controller puts it on the attempt span as `pynixd.outputs.*`
(nixidae/nixidae#2147). dynhetz runs it since 02:42 on 2026-12-24;
builders get it with the next installer.

### A pin bump with the fixes

Run 27 (trace `230c4fa94d19ec87737780b3f08b00ad`): salted prepared tree,
dynhetz and the builder on nixidae b0711a6a, no builder up at the
start. **1752 s submit to output (29 min 12 s)**, against 1952 s
(32 min 32 s) for run 25.

| step | run 25 | run 27 |
| --- | --- | --- |
| `prepared`, build and output handling | 729 s | 602 s |
| of which output handling | 611 s | 410 s |
| engine (`domicile-engine-build-cached`, ninja 843 s) | about 900 s | 901 s |
| `domicile-engine-native`, `domicile` | 190 s | 177 s |

The prepared tree's output handling, step by step, from its attempt
span (`pynixd.outputs.*`). The steps add up to the total, so no wait
between them is left untimed:

| step | seconds |
| --- | --- |
| auto-optimise | 174.3 |
| reference scan | 150.3 |
| NAR hash | 33.1 |
| canonicalise | 31.0 |
| sync | 12.9 |
| move into the store | 8.2 |
| total | 410.4 |

The 400 s that #2147 asked about is these steps, and auto-optimise is
the largest. It is filed with its cost and three options
(nixidae/nixidae#2153). The reference scan takes 150 s here against
52 s for the same tree in regbench: a profile of the real path is the
next step there.

## Output handling in Rust (2026-12-24)

The `pynixd-native` extension (pyo3) does each step of run 27's output
handling with the GIL released, on a thread pool bounded per call
(`native.threads()`: 32 at most). The pure-Python code stays as the
fallback, and tests run both backends against each other
(nixidae/nixidae#2153). What stays serial and why:

- Auto-optimise hashes in Rust in batches of 4096 files. The links and
  renames stay serial Python. A new file in `.links` takes that one
  directory's lock, so threads do not help there. A file already in
  `.links` is linked into its own directory, which threads per
  directory could do at once: not measured yet.
- Canonicalise first checks the ownership of every entry in one serial
  walk, then fixes them on threads. A refused tree is refused before
  pynixd changes anything.
- The reference scan and the NAR hash stay in Python with the case
  hack (darwin), which the Rust plan does not do.

The installer refuses a tarball that does not load the extension. The
build span names the backend in `pynixd.outputs.optimise_backend`.

nativebench on aws-arm-big (192 CPUs, XFS), Domicile's prepared tree:
1,084,939 files, warm. Each optimise and sync pass runs on a new copy
with no shared hard links, as a fresh build output has:

| step | Python | native |
| --- | --- | --- |
| reference scan, 2000 candidates | 53.7 s | 6.1 s |
| NAR hash | 33.0 s | 20.4 s |
| auto-optimise, empty `.links` | 88.3 s | 50.1 s |
| auto-optimise, every file already in `.links` | 128.4 s | 90.1 s |
| canonicalise | 11.9 s | 3.7 s |
| sync | 51.4 s | 42.8 s |

Both backends return the same references, hash and link counts.
`sha2` 0.10 used no SHA-256 instructions on aarch64 without its `asm`
feature: the native hash took 55.3 s, slower than Python. 0.11 picks
them at run time.

Sync is bound by the disk, not the CPU: it stays at 43 s with threads.
Auto-optimise is bound by the serial links: the rest is the step to
look at next.

### A pin bump with the extension

Run 28 (trace `e51ebfa95a2d5a3300295411be44d851`): salted prepared tree,
the builder on the installer from nixidae f9591d68, no builder up at the
start. **1572 s submit to output (26 min 12 s)**, against 1752 s
(29 min 12 s) for run 27. The prepared tree's attempt took 440 s, against
602 s.

| step | run 27 | run 28 |
| --- | --- | --- |
| auto-optimise | 174.3 s | 126.1 s |
| reference scan | 150.3 s | 68.8 s |
| canonicalise | 31.0 s | 29.2 s |
| NAR hash | 33.1 s | 20.0 s |
| move into the store | 8.2 s | 3.1 s |
| sync | 12.9 s | 1.5 s |
| total | 410.4 s | 249.0 s |

dynhetz still ran the controller from before the extension, so this
span has no `optimise_backend`. The installer refuses a tarball that
cannot load the extension, so the builder had it.

The real path is slower than nativebench for the same tree: reference
scan 68.8 s against 6.1 s, canonicalise 29.2 s against 3.7 s,
auto-optimise 126.1 s against 50.1 s. Two differences are known and
not measured: pynixd runs as root there, so canonicalise also changes
the owner of each file, and the read-ahead threads may run beside the
scan. A profile of the real path is filed (nixidae/nixidae#2186).

## The tree and the store from S3 (2026-12-30)

Can S3 replace the store volume? One m8g.metal-48xl (192 cores, 768 GB, 50 Gbit/s) in eu-north-1a took the live
Domicile tree and the engine build's inputs from the volume, and restored them from S3 into tmpfs. A script did
this, not pynixd. Each number is one run.

| | build tree (`src/` with `out/`) | the engine build's inputs, `prepared` included |
| --- | --- | --- |
| content | 1,302,307 files, 25.1 GB | 755 store paths, 38 GB in tmpfs |
| of it `out/` | 161,385 files, 7.6 GB | |
| packed, zstd -3 | 5.8 GB, 251 packs | 10.3 GB, 364 packs |
| pack, from RAM | 6.1 s | 9.5 s |
| upload | 1.7 s | 12.3 s |
| **download and unpack into tmpfs** | **4.3 s** | **17.7 s** |
| the same onto a gp3 root at its default 125 MB/s | 96 s, and 16 GB not yet on disk | |
| read whole from the store volume | 272 s, at its 6,000 IOPS | 217 s, two copies at once |

Both restores have the same bytes, modes and mtimes (to the nanosecond) as the original.

The same one-line edit of `delay_based_time_source.cc`, with the derivation's own builder in a chroot:

| tree | ninja steps | whole build |
| --- | --- | --- |
| copied from the volume (control) | 8 | 27.9 s |
| restored from S3 | 8 | 28.0 s |
| base and the first edit's layer from S3, then a second edit | 8 | 27.8 s |

- An edit's layer is 37 files, 1.3 GB, 0.31 GB packed: 6.1 s to scan and pack, 1.7 s to upload. The build does not
  have to wait for it. A restore of base and layer takes 8.8 s; about 2 s of each part is one JSON index, read by
  one thread.
- Earlier packs were slow because one thread read the files (364 s) and unpacked on NVMe with 16 cores (48 s). Here
  192 workers each take a pack of at most 128 MiB or 8,000 files. A file over 128 MiB has a pack of its own.
- pynixd's last two warm builds on the volume took 133 s and 197 s. Those times hold pynixd's own output handling,
  and their edits differ, so the 28 s does not say how much the volume costs.
- The volume held 236 GB, and 17 of its 18 trees belong to keys older than the current one.
- Packs for one pin are about 16 GB: $0.37 a month in S3 Standard, against about $55 for the volume.
- c8g.metal-48xl, c8g.48xlarge and m8g.48xlarge had no spot capacity in the volume's zone at this launch.

A second machine, c8g.metal-24xl (96 cores, 192 GB), took a synthetic tree: the names, sizes and modes of the prepared
source (1,086,750 files, 16.8 GB) with made-up content, 3.7 GB packed. Pack 4.6 s, upload 0.9 s. From S3 to a ready tree:

| target | time |
| --- | --- |
| tmpfs | 2.7 s |
| XFS on a default gp3 disk | 5.8 s |
| the same, write-back put off (`vm.dirty_ratio` 80, `vm.dirty_background_ratio` 70, no periodic write-back) | 4.5 s |
| ext4 on the root disk, the same settings | 68.6 s |

- An idmapped mount of a tree on tmpfs works (kernel 7.0): a build user creates files in it, and root owns them on disk.
- S3 honours `If-Match` and `If-None-Match` on a presigned PUT whose signature does not name them: the second of two
  writers gets 412. A link for one name fails with 403 on another.

Not measured: a cold build on such a disk, tree and inputs together on it, and an interruption before the save.

## Suggested order

1. The plugin, with a root-suite test that builds twice under two build users. Port domicile's `engineBuild`
   to it and drop the runner service. Measure against the 6-minute incremental figure.
2. A cache-only REAPI mode in pynixd: ActionCache + CAS, no Execution. Measure siso hit rates on a pin bump.
3. EBS key trees for spot builders: volume per key, AZ-pinned templates, snapshot after release, restore into
   another AZ when capacity moves.
