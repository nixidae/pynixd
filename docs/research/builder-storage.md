# Storage for AWS builders (research, 2026-12-25)

Not a decision. A study of the layout User proposed for the spot builders: a local store on the instance's own
disk with a SQLite catalog, and a shared "chroot store" on EFS with a PostgreSQL catalog that every builder uses as
an AWS-side cache. Five agents each reasoned through one part (media and cost, the shared layout, the catalog,
output handling, the end-to-end flow). Their claims that this page rests on were checked in the code.

## Where the time goes

Salted pin bump, run 29 (installer 16e80569, nixidae/nixidae#2186): 1434 s. The output handling of
`chromium-prepared` (1.18M files, 17.8 GB) took 219 s:

| step | wall | CPU | disk reads | warm page cache (probe k6) |
| --- | --- | --- | --- | --- |
| canonicalise | 29.0 s | 35.6 s | 2.6 GB | 4.9 s |
| refscan | 69.9 s | 106.4 s | 10.4 GB | 6.7 s |
| NAR hash | 20.8 s | 20.8 s | 0 | 21.3 s |
| optimise | 93.9 s | 99.2 s | 0 | 93.7 s |

- Stdenv's `unpackFile` copies a directory source with `cp --reflink=auto`. On XFS the clone shares extents but
  not page cache, so refscan reads those files from disk once. The store volume (gp3, 6000 IOPS) ran 6191 read
  operations a second in that minute.
- Optimise is one core of Python: about 8 system calls per file, a chmod and a utime of the parent directory among
  them. Almost every file was in `.links` already, which is the slower branch (90 s in the bench; 50 s with an
  empty `.links`).
- Ninja takes about 840 s, 59% of the pin bump. Storage cannot touch it. A pin bump always starts from an empty
  tree, because the engine's impure-cache key contains the prepared path (`domicile nix/native.nix`).

So a new layout wins at most the cold reads: about 88 s of canonicalise and refscan. Deferring optimise wins
94 s on any layout, the current volume included.

## What the proposal finds

### Local store on the instance's disk

- c8g, m8g, c8gn and r8g, first in the template, have no instance store. Local NVMe means i8g (12 x 3750 GB,
  $1.72/h spot, +$0.82/h over c8g.metal-48xl, 1.5 TiB of memory), i8ge, or c8gd/m8gd ($3.2-3.7/h).
- For types without NVMe, a gp3 root that lives only with the instance can have up to 80,000 IOPS and
  2,000 MiB/s (current gp3 limits). It costs about $0.2-0.7/h, and only while the instance runs.
- A store that dies with the instance needs no auto-optimise and no sync. It needs a per-file digest table, so a
  delta upload does not hash 17.8 GB again. Estimated output handling: about 30 s, against 219 s.
- Writes stay in the page cache (no reflink from a store on another device), so refscan reads memory.

### Shared store: packs, not trees

- EFS is limited by file creates: 370-590 a second, measured. A new 1.18M-file path takes 33-65 minutes to write
  as a tree. EFS also allows at most 177 hard links per file, and `_share` skips that error silently.
- One compressed NAR per store path takes about 7 s to write and 5 s to read on EFS. That is the existing
  `EngineStore(PostgresCatalog, BucketContent)`, with `file://` or S3 content (`LocalSocketStoreSpec.bucket`).
- Packs are one zstd frame on one thread today (`s3_upload.py`): 25 s to decompress this tree, against 2.2 s with
  independent frames. Packs need multi-frame compression.
- S3 is the better home for packs than EFS. It is about 13 times cheaper per GB, dynhetz can reach it (EFS is
  only reachable inside the VPC), and it has none of the NFS traps (a pack another builder just published looks
  missing; a reader gets ESTALE when another builder deletes). EFS wins only on per-path latency, which matters
  for very many tiny paths.
- The local store uses the shared store as a substituter, not as a lower store or a seed. A lower store is
  read-only and would make builds read inputs over the network. A seed imports on any read, so a placement query
  would copy 6.8 GB onto a builder that may never get the build.
- Per-file dedup between pins is worth little: two generations of prepared cost about $0.3 a month on S3.

### Catalog: PostgreSQL

- Postgres support today shares rows only, for one writer (nixidae/nixidae#1209). The store's files, its big lock
  and its temp roots stay in the local state directory.
- `BucketContent.recover()` removes every unfinished upload row at start: with two writers, one builder's start
  deletes another's upload in flight. The code and a recorded decision say "one pynixd writes a bucket".
- `register_valid_paths` has no `ON CONFLICT`: two builders that register one path get a unique violation, and
  the batch rolls back.
- Temp roots, `gc.lock` and the collector's socket are local to one machine. The cold-tier cursor assumes ids grow
  in commit order, which concurrent commits break. `PynixdLink` is keyed by inode.
- Two stores with a substitution edge keep User's GC rule cheap: a root on the shared store lasts as long as one
  copy, then the local store holds the path under its own roots. With the shared store mounted in place, every
  input closure becomes a cross-machine root for a whole build, and a spot death must not break it.
- Hosting: RDS PostgreSQL db.t4g.small, Single-AZ, eu-north-1, about $27 a month. Aurora Serverless v2 pauses
  only with no connections, and pynixd's pool keeps one. A database on dynhetz costs about 25 ms per round trip
  from eu-north-1 (assumed), and registration takes 3-4 per transaction.
- pgbouncer and RDS Proxy break the session locks and temporary tables pynixd uses.

### Optimise

- Defer the hashing and the links together. Names stored at the build go stale when a path is deleted and built
  again before the pass, and `_share` checks only the size, so the pass would link files to other content. The
  pass reads the files a second time, mostly from the page cache right after the build. The deferred pass needs a
  durable queue written in the registration's transaction, a temp root and the path lock while it runs
  (otherwise GC leaves `.links` entries that an automatic collection never sweeps), and recovery of directories
  left writable. Built as `deferred_optimise` (nixidae/nixidae#2203).
- Parallel linking keeps the serial result if files are grouped by digest, first in walk order. Every temporary
  link goes into the store root and each rename crosses directories, which the kernel may serialise (not
  measured). Serial Rust first (estimate 25-35 s), then threads.
- A table instead of `.links` gains little locally: a warm lookup costs microseconds, and the cost is the link,
  the rename and the directory toggles. A shared index must be keyed by digest, not inode.
- One fused read pass (references, NAR hash, link names) saves 7-21 s. SHA-256 of the NAR is one ordered stream
  and cannot run in parallel. Running refscan and the NAR hash at the same time gets most of it with no new Rust.

## The layout this points to

1. A local store per launch on local disk: i8g NVMe first, else the c8g/m8g list with an instance-only gp3 root at
   high IOPS, so a launch never fails for want of NVMe. SQLite, no auto-optimise, no sync, a per-file digest
   table.
2. A shared pack store in S3 with a PostgreSQL catalog on RDS in eu-north-1, used by every builder and by dynhetz
   as a substituter. Placement already counts substituter-held inputs as not sent: no scheduler change for store
   paths. Builder pools need a substituter field.
3. The impure-cache tree on local disk, restored from packs (a base plus one layer per edit), or kept on a
   per-key EBS volume (see Layers). The lease must fence the restore, and the key needs a capacity-1 resource in
   the scheduler (designed, not built).
4. No EBS store volume. It cannot shrink in place, and a small one has no role once the store is local: `.links`
   must share a file system with the store, and the catalog of a store that dies with the instance is useless.

Cost at about 25 instance-hours a month: today about $80; local NVMe plus S3 packs about $50; local NVMe plus EFS
about $260-300. S3 packs on i8g cost less than today's volume up to about 64 instance-hours a month.

What this costs in time: an edit on a fresh builder gets 1-2 minutes slower than today's warm volume, because the
inputs, prepared and the tree are restored first. What it buys: builders in any zone, more than one builder at a
time, no fixed volume cost, and about 190 s less output handling on a pin bump.

## Layers (User, 2026-12-25)

User's model separates what a build reads by what it costs to rebuild, one storage layer each:

| layer | holds | shared by | medium |
| --- | --- | --- | --- |
| working store | the build's inputs and outputs | one launch | local disk |
| per-derivation caches | expensive mutable state: the impure-cache tree (`src/`, `out/`) | one writer at a time, any builder in the zone | an EBS volume per cache key |
| full store cache | every store path the builders produced or fetched | every builder and dynhetz | EFS or S3, through one managed store |

**Per-derivation caches on EBS.** A volume per key, separate from the store, so it stays small and holds only
what is expensive to rebuild.

- Attach is exclusive. EBS itself fences two writers, which an image on EFS cannot do.
- A volume lives in one zone; its snapshots are regional. A builder in another zone restores a volume from the
  key's last snapshot (lazy restore, or about 6 min per 100 GB at a provisioned rate). The scheduler prefers the
  zone that holds the volume, through the key's capacity-1 resource.
- The key is ours to choose. Today the engine's key contains the prepared path, so every pin bump starts from an
  empty `out/` and ninja runs all ~60k steps (about 840 s, 59% of the pin bump). A key of name, system and
  variant, with the source updated by manifest diff (`research/impure-cache.md`, "Source: manifest sync"), lets
  a pin bump rebuild only what changed. This is the largest lever in this note, and it is a Domicile change.
- Cost: gp3 at about $0.08 per GB-month, about $12 a month for a 150 GiB tree at baseline IOPS.

**Full store cache through a managed remote store.** The pynixd HA work (`design/kubernetes-ha-routing.md`,
`design/store-architecture.md`) runs a leader and a follower on one PostgreSQL lease with an epoch fence, over a
bucket store. That keeps "one pynixd writes a bucket" and removes its weakness, a single machine:

- Builders read through it as a substituter and publish by copying NARs to the holder. Transferring NARs is
  acceptable (User), so no builder writes the bucket or the catalog itself, and none of the multi-writer work
  below is needed.
- The holder runs in eu-north-1 beside the builders and the RDS catalog, so NARs never cross the WAN to dynhetz.
- Its content can be S3 or a `file://` directory on EFS. Both are one pack per path. EFS reads a pack faster;
  S3 costs about 13 times less per GB and dynhetz can reach it directly.

## Pitfalls

- A tree only on local disk loses its ninja progress on a spot interruption (about 10 minutes at minute 10).
  Without a store volume there is also no spot-notice watcher.
- Two hosts that mount one tree image corrupt it: the lease must fence the mount, not only the build.
- `Substitutes` remembers an absent path for 600 s, which hides a pack another builder just published.
- A long publish can meet the provisioner's idle guard.
- Postgres down must fail closed for publish and GC, and leave builds that need no shared path running.
- Disk-pressure GC never fires on an object store, so only the age rule acts; "last used" must come from catalog
  marks, because EFS never updates atime and S3 has none.
- aarch64 and x86_64 builders share only fixed-output paths (the 305 s source download).

## Decisions (User, 2026-12-25)

1. **Deferred optimise first.** The links come after the build answers, off its critical path. No Rust linking:
   a deferred pass only has to keep up and not block other work.
2. **The cache key** is not an issue here: a custom Domicile build path is under way. What matters for it is
   right-sizing the per-key EBS volumes, and collecting a volume that no builder mounted for N days.
3. **The writer.** Each builder runs a member of the managed HA store, against S3 with a low-durability storage
   class (it is a cache: a lost object costs a fetch or a rebuild), with the lease and locks in a managed
   PostgreSQL. One builder at a time is the usual case today.
4. **S3, not EFS**, while nothing needs unpacked NARs.

Consequences to design for:

- Aurora Serverless v2 pauses only with no connections. With the HA members on the builders only, the database
  has no client while no builder runs, so it can pause; the first builder then waits about 15 s, or 30 s and more
  after a day paused. RDS db.t4g.small (about $27 a month) never pauses. Measure resume time against pynixd's
  30 s open timeout before choosing.
- With no builder running, the store has no holder. dynhetz then reads the bucket directly or joins as a
  member; the design has to say which.
- **EBS performance only while attached.** gp3 bills IOPS and throughput per provisioned hour, so a volume can be
  raised at attach and lowered at detach. Since January 2026 a volume takes up to four modifications in any
  rolling 24 hours, each after the last one completes
  ([AWS](https://aws.amazon.com/about-aws/whats-new/2026/01/amazon-ebs-up-to-four-volume-modifications)). Up and
  down per launch is two of them: at most two launches a day per volume, and a third must attach at the resting
  performance, not fail.
- **Small volumes that grow.** A volume grows online (`ModifyVolume`, then `xfs_growfs`) and never shrinks. A
  growth costs one of the four modifications, so grow by a large factor (1.5x or more), and fold growth into the
  modification at attach when the last build's free space says it will be needed. Shrinking is a new volume and a
  copy: right-size at creation from the key's last measured size.
- **Collect idle volumes.** A per-key volume not attached for N days is deleted (after a snapshot, if restoring
  is cheaper than rebuilding). "Last attached" comes from the provisioner's records, not from the volume.

Multi-writer work, only if many writers are ever needed: idempotent registration (`ON CONFLICT` with a NAR hash compare); intent rows and
heartbeated builder sessions tied to the provisioned-instance rows; shared root rows and one collector under an
advisory lock; a cold-tier cursor in commit order; `recover()` limited to the writer's own rows.

## Experiments before a decision

Experiment 1 ran on 2026-12-30, into RAM: `impure-cache.md`, "The tree and the store from S3".

1. Restore `chromium-prepared` from a multi-frame pack in S3 onto i8g NVMe and onto c8g with an 80k-IOPS root;
   time fetch, unpack and the output steps after it.
2. Replay run 29 on i8g with the store on NVMe.
3. Optimise microbench: today's loop, serial Rust and threaded Rust, on both `.links` branches, with lock
   profiling.
4. Registration of the Domicile closure against RDS in the same AZ and against Postgres on dynhetz.
5. Vivarium race tests that fail on today's code: one path registered by two writers, a root added during a GC
   pass, the cold-tier cursor skip.
6. Spot prices over a week for i8g, i8ge, c8gd, m8gd and r8gd in all three zones, and the real instance-hours
   from the provisioner's log.
7. Why canonicalise read 2.6 GB of metadata for a tree its build had just written.
