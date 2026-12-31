# Keep a pool's caches in a bucket

Status (2026-12-30): nixidae/nixidae#2072. Steps 1 to 3 are built ([Steps](#steps)), and no pool uses a bucket yet. A pool with a [store volume](remembered-store.md) keeps `/nix` on one disk in one
zone, and pays for it while no machine runs. This page keeps the same content in an S3 bucket. The plugin [`impure-cache`](impure-cache.md) restores its
tree before a build and saves it after. A machine puts each large result that it built into a binary cache in the same bucket, and a later machine takes it
from there in place of a build. Each machine then has a new disk, in any zone. The bucket and the role exist ([Open](#open)).

*Tree*: the directory that one `impureCacheKey` names. *Pack*: one object with a part of a tree, a tar compressed with zstd. *Prepared source*: the store
path `chromium-prepared`, 1.1 million files, which each engine build reads.

## Problem

Measured, or read from pynixd's log, 2026-12-20 to 2026-12-30, for the pool `aws-arm-big`:

- The volume ties each machine to one zone. On 2026-12-30, three of the first four machine types had no capacity there; on 2026-12-22 it was 4 of 5
  launches. A launch in another zone starts cold: 799 to 909 s for an engine build in place of 133 to 197 s, after it built the prepared source again.
- It costs about $55 a month, $30 of it for speed that it has only while a machine runs.
- It is slow for this content: 272 s to read Domicile's tree whole, at its 6,000 IOPS.
- One machine at a time can have it.

S3 on machines with 96 and 192 cores, each number one run, all packed from memory (`research/impure-cache.md`, "The tree and the store from S3"):

| | time |
| --- | --- |
| Domicile's tree, 1.3M files, 25.1 GB, 5.8 GB packed: from S3 to tmpfs | 4.3 s |
| the same tree: pack and upload | 7.8 s |
| a synthetic tree of 1.1M files, on XFS on a default gp3 disk / on ext4 | 5.8 s / 68.6 s |

An edit on the restored tree ran the same 8 ninja steps as on the original.

## What exists

| Part | Where | Use here |
| --- | --- | --- |
| The lock of a tree, held for the whole build | `ImpureCachePlugin.prepare` | restore and save happen under it |
| A plugin's settings, sent to each machine of a pool | `derivation_plugins`, the join ticket | the bucket's name goes the same way |
| Requests to S3 with the credentials of a role | `store/s3_bucket.py`, `S3Bucket` | small records. New: a signed link for the workers, and credentials that are asked for again when the first try at the boot failed |
| A binary cache in a bucket that pynixd can write | `store/s3_binary_cache.py`, `WritableS3BinaryCacheStore` | large results |
| Background uploads of a whole store | `gc_cold`, `cold_tier.py` | not this: it uploads every path of the machine, oldest first, and nothing holds the machine until it is done |
| A build whose result the builder has already | `ALREADY_VALID` | the answer when the result came from the bucket |
| A volume with XFS, its size and speed, and its mount | `Ec2StoreVolumeSettings`, `mount_store` | the new disk |

Tools: kopia 0.23.1 restored 100,000 files in 6.7 s where 16 tar packs took 0.65 s (16 threads, tmpfs, one run). s5cmd moves objects and does not pack.
casync, desync and restic were not measured.

## Options

| Option | | Gain | Cost and risk |
| --- | --- | --- | --- |
| The volume, as today | refused | works | the problem above |
| A new disk from a snapshot at each launch, a new snapshot after each run | the reserve | any zone, no packer, trees and paths together, about $5 a month for 100 GB | EC2 only. The first read of each block comes from S3, and that was not measured for the contents of files. The last machine's result counts for all trees together. No key that we have may make a snapshot |
| **The plugin restores and saves; the machine has a role for the bucket** | chosen | the least new code that serves more than EC2: any machine with a key for a bucket | the end of a build waits for the save. A machine that was taken over can write the whole prefix |
| The controller rules, the builder gets two new operations and signed links | refused | no key on the machine; the save is off the critical path | the first draft. The lock is free between the steps, so it needs a history of generations, a cancel before each build, a busy mark, a daily deletion and ten waits. It gains 8 s of about 200 |
| Only the changed files of an edit | refused for now | 0.3 GB of upload in place of 5.8 | the same 7.8 s on 192 cores, and layers to put together |
| A tree in RAM | refused | about 3 s | a build that needs the memory dies |
| Packs for store paths too | later, if step 4 asks for it | all inputs in 17.7 s | a second way into the store, without a NAR hash |
| A cache of compiler results | another page | could help a new Chromium version, where each of these starts empty | – |

The simplest change that makes the fault impossible is to keep nothing: each edit then takes 13 to 15 min, and the prepared source before it.

## Design

```nix
pools = [ {
  name = "aws-arm-big";
  derivation_plugins = [ { kind = "impure-cache"; bucket = { url = "s3://NAME/PREFIX?region=eu-north-1"; publish_from = 1000000000; }; } ];
} ];
ec2.templates.spot-arm-big = {
  instance_profile = "NAME";
  store_volume = { size_gib = 300; throughput = 500; keep = false; };
};
```

Without `publish_from`, a machine keeps trees there and no results.

`bucket` is an option of the plugin. So a pool, or a host with a key of its own, chooses for itself: a bucket, a volume, or nothing. That is the choice for
each project.

### Trees

```text
trees/<system>/<key>/head.json                 the generation that counts, and the one before it
trees/<system>/<key>/<generation>/0000         each directory of the tree, with its mode and time
trees/<system>/<key>/<generation>/0001 ...     the packs with the files; the generation is random, and each object is written once
results/                                       the binary cache for large results
```

A tree with a name has the same below `named/<name>/` ([names](named-trees.md)).

Beside each tree, `tree.json` says which generation it is, that it is `complete`, and whether a build passed in it that is not saved yet.

**Restore**, in `prepare`, after the plugin has the lock and before it makes an empty tree:

The code is `builder/tree_bucket.py` (what to do), `builder/tree_worker.py` (the process that moves the content) and `pynixd/tree_objects.py` (S3).

1. Read `head.json`. None, or older than 12 days: use the tree that is here, or start empty.
2. The tree here is `complete`, and it is this generation or has an unsaved pass: use it. A tree without the mark counts as none, so one failed restore does
   not keep the machine cold.
3. Else unpack into `.filling-<key>-<random>`, with one worker for each core. Compare the number of files and bytes with the head. On a disk that is kept,
   sync it. Then write `tree.json` beside it, move the old tree away, and rename the new one with its `tree.json` into place. So no tree has the mark of another one.
   A process deletes the old tree while the build runs.
4. Anything fails: use the tree that is here, or start empty, and say so in the build's log. When an object is gone, read the head again and try once more.

**Save**, only after a build that passed, once its outputs are registered, and with the lock still held:

1. Write into `tree.json` that a pass is unsaved, also when the bucket is left alone after a failure: no restore may replace this tree.
2. Pack the tree whole, upload, write `head.json`, then `tree.json`. Then delete the generation before the previous one.

A build that failed, ran out of time or memory, or was cancelled saves nothing. Its tree stays on the machine for the next try. So the bucket holds only trees
in which a build passed, and a tree that breaks each build cannot renew itself. The price: a first build that fails at its last step is not kept when the machine ends.

**A bad tree** in which builds still pass: end the pool's machines, then delete `head.json`. While a machine has the tree, it would write the head again.

**Two machines on one key.** Both start from a whole tree, and the last one that saves counts. A machine with an older tree takes the newer one at its next build. The other one's objects are built again. No lock spans
machines, and none is needed: ninja compares the tree with the sources in each case.

**What ends old content** is a rule of the bucket: it deletes each object 14 days after its write. A save writes the whole tree again, so a tree in use
stays. A head of more than 12 days counts as none, so no restore meets a tree that is half gone. The rule also takes packs that a crash or a cancelled save left.

**Packs** hold up to 8,000 files or 128 MiB, or a thousandth of the tree when that is more. A larger file has its own. A tree with a file over 5 GB is not
saved, and the log says so. Sockets and pipes are left out. Two names of one file can become two files.

**The workers** are `curl`, `zstd` and `tar`, as measured, under one process that starts them and ends with them. `curl` reads its link from standard input. They run in
namespaces that have the store read-only, the tree, a scratch directory, and nothing else: a pack from a bad machine cannot write outside. They keep only the rights to set
owners and modes, so a pack makes no device. A cgroup of their own has the weight of a build. `0000` is unpacked first and again at the end, as each new file changes the time of its directory.
A pack that fails is sent again as a whole, twice at most. `curl` does not repeat it: it would write the first part twice.

The plugin interface has two new parts. `PluginBuild.lasting` takes a context that ends after the outputs are registered and learns there whether the build passed, also when
the builder never ran. `PluginBuild.say` writes to the build's log: the client reads each line, and the stored log has those from before the builder ended. The three programs come from
`PATH`; the installer and the NixOS module bring them, and pynixd does not start without them. The namespace also gets `resolv.conf` and the certificates.

### Large results

A builder without the volume lacks the prepared source and the build's tools. The tools come from public caches, as today: 83 s for the engine's inputs on
`aws-x86-big`, 2026-12-29, without the prepared source.

The prepared source is a result of the pool itself. The controller often does not have it: such an output [stays on the builder](deferred-outputs.md). So it
sends the build of it to the new machine. Two small changes make that build a download:

1. **A machine publishes.** When a build passes and an output has at least `publish_from` bytes (1 GB), the builder writes it to its binary cache in the
   bucket, after it answered: [the housekeeping](shared-pool-store.md#housekeeping) keeps the machine until that is done. Under an older controller, or with `housekeeping_seconds = 0`, it writes before the answer. The other outputs of the same build go too, as a machine that lacks one of them has to build. So does each path of their closure that no other cache of the machine has: a machine takes a path only with all its
   references. The prepared source has 15 such references, 3.3 GB, compilers among them (2026-12-30). For the prepared source this is once for each Chromium version, about a minute.
   An engine build has an output of 0.3 GB, so an edit writes nothing here.
2. **The controller asks for the result first.** At the start of `prepare_build`, before any input moves, it asks a machine of a pool whether it has the outputs. No other builder is asked: a
   pynixd that gives its builds to other machines would lack the inputs for them. For a pool with a
   bucket for results, it asks also whether it can substitute them. Not for every builder: it would look in its caches for each build that comes, and the controller's own search found nothing.
   All there: the answer is `ALREADY_VALID`, and nothing is sent or built. This also saves the inputs of a build whose result a kept volume has.

Only the pool's machines use this cache, not the controller. So the controller believes what it believes today: that a builder's answer for a build is right.
The cache is in `trusted` mode, without a signing key, as a key on each machine would prove nothing about a bad one.

The code is `pynixd/large_results.py`. It runs for each build of the machine, not for those of the plugin alone: the build of the prepared source has no tree. It
starts after the lock of a tree is free. When a path is one that a plugin of a rule made without a signature, nothing is written: the other machines would take it.
An output whose path is not known before the build is not written, as nobody could ask for it.

On the machine the cache is one more substituter, and each question for a path waits for each of them. So this one has 10 s for an answer, and one failure closes it for a
minute, then for longer (`PoolResultsStore`). A machine that has just booted waits up to 20 s for its role.

It is slower than packs. pynixd's own code, one thread for each step, on a part of the prepared source in memory (221,000 files, 1.26 GB, 2026-12-30, on a busy dynhetz):
read 4.5 s, compress 3.5 s, hash 0.5 s, unpack 6.6 s. The upload reads, then compresses, one after the other; only its parts go at the same time. For the whole path that makes about
1.5 min up and 1 min down. These are sums, not runs.

### The disk

`store_volume.keep = false`: EC2 makes the volume with the instance and deletes it with it. It has no tag of a store volume and no zone, and the checks that allow one machine and one pool count only for a kept volume.
The bootstrap takes the one EBS disk that has no partition and no file system. It takes none of the `gc_` settings, as the store ends within a day. The machine does not power off at the spot notice, as nothing has to be unmounted. 300 GiB at 500 MiB/s cost about $0.06 an hour, and `root_gib` shrinks by as much.

The installer sets `fsync-metadata = false` there, and on a machine whose store is on its own disk (`instance_store`). A store that dies with its machine gains nothing from a flush, and with one each path waits for the disk:
38 GB of inputs take 5 min at 125 MB/s. Linux's own limits for unwritten data stay as they are.

### The role

Each process that reaches the metadata service at 169.254.169.254 can read a role's credentials. A build with network reaches it today. So the bootstrap
closes that address for every user but root, before the installer runs. A machine with a role that cannot close it powers off. A pool with `allow_no_chroot` may not have a role. With it goes the user data, which such a build can read now. The role may read, write,
list and delete under this one prefix, and nothing else. pynixd itself signs a `builtin:fetchurl` of an `s3://` address with the machine's credentials, so a
client who may build there could read the prefix. With `bucket`, the builder refuses such a download from this bucket. The name counts anywhere in the address that the request goes to,
as an `endpoint` in the URL can move it.

### Ownership

| State | Owner |
| --- | --- |
| `trees/<system>/<key>/` in the bucket | who saves last |
| the tree, `.filling-<key>`, `tree.json` | the plugin, under the key's lock. What is no longer needed gets the name `.deleting-`, which the collector takes. So does a `.filling-` that a killed pynixd left: the next build of the key renames it, and the collector takes it when nobody has the key's lock |
| the workers | the plugin: they end before the lock is free |
| large results in the bucket | the builder that wrote them; the bucket's rule deletes them after 30 days |

## What it should cost an edit

Sums of measured parts, not a run. Sources: pynixd's log of 2026-12-29 and the table above.

| An edit on a new machine | volume | bucket |
| --- | --- | --- |
| launch to registered | 31-46 s | the same, or 71 s as on `aws-x86-big` |
| inputs from public caches | under 4 s | about 80 s |
| the prepared source | there | 1 to 2 min, a guess |
| the tree | there | about 6 s |
| engine build | 133-197 s | expected not to be more |
| save | – | about 8 s |

So about 3 min more than a volume that is free and in the right zone, and more than 10 min less than a launch without it. Packs for store paths would take
most of the 3 min away.

## Waits

| Who waits, for what | What ends it | The other side is cancelled | It raises or dies | It never answers | The one who waits is cancelled |
| --- | --- | --- | --- | --- | --- |
| A build, for the restore | the tree is in place | another machine: as for a lost connection | starts empty | a worker ends after 15 s under 1 kB/s, with 2 retries; all of it after 120 s. Then empty | the workers are killed, `.filling-` goes, the lock is free |
| A build, for its save | `tree.json` is written | as above | the outputs are registered already: the build passes, and the log says that nothing was saved | the same limits. No limit of the build counts, as its builder has ended | the build stays built; the old head counts |
| A build, for the lock of its key | the other build ends, with its save | as today | as today | at most 240 s longer than today | as today |
| A build, for the publication of its output | it is written | as above | the build passes, and the log says so | 60 s without a byte read, 300 s in all. Then none for 10 min | the path stays on the machine |
| A build, for the question about its result | the builder's answer, with the download | connection lost: tried elsewhere, as today | the build goes on with its inputs | 300 s without a message. A download sends none until it ends, so a longer one counts as no answer; it goes on there | nothing is held |
| Each question for a path on a machine, for the bucket | its answer | – | the path counts as absent there | 10 s, then the bucket is closed for a minute or more | – |
| The end of a restore or save, for the workers and the clean-up | they are gone | – | – | 10 s for the workers, which get `SIGKILL`. The lock has its own shield, so it is free in each case. A big directory only gets another name | – |

## Harm to others

- **A dead bucket** costs a build with a tree at most 120 s before and 120 s after. After a failure the plugin leaves that step out for 10 min
  for that tree on that machine. A failed restore does not stop the save: the first request can come before the machine has its role.
- **A save when the tree is not in memory.** It reads 1.3 million files, and a gp3 disk does 3,000 reads a second: the save meets its limit and keeps
  nothing. Right after a build the tree is in memory. Step 4 measures it on the smallest machine of the pool.
- **A second build on the machine** gets less disk and processor during a save. The cgroup's weight bounds the processor.
- **Trust.** A machine that was taken over can put a bad tree or a bad path in the bucket, and later machines of the pool use it. That is so with the volume
  too, which holds all of `/nix`. No other pool and not the controller reads the bucket. Only trusted clients have trees. [Trust](../trust.md) says this in the same commit.

## Seen from outside

| What goes wrong | What says it |
| --- | --- |
| restored, empty, or failed | a line in the build's log: `restore of the tree 'KEY': from 14:03 UTC, 1300000 files, 25.1 GB, packed 5.8 GB (the seconds of each step, of the slowest pack, and how many packs were asked for again), in 6 s`, or why not |
| nothing saved | the same, with the reason; `tree_save_failed` in the builder's log. The stored log lacks this line, as it ends with the builder |
| how long and how much | `pynixd_tree_seconds{what,result}`, `pynixd_tree_bytes_total{what}` |
| a result taken from the bucket, or published | a line in the build's log, with bytes and seconds |

Today a launch without the volume says `store_volume_skipped`, and the client reads nothing.

## Upgrade

- An older installer refuses the option `bucket` by name and does not start, so the pool needs a new installer first. The guide says so. The cache for large
  results is a part of the same option, so the ticket has no new field.
- `head.json` has `format: 1`. Another number counts as no head.
- The way back is the old generation with its volume, which stays until step 6.
- No table and no operation changes.

## Tests

| What | How it fails without the change |
| --- | --- |
| A tree goes round: names with newlines and bytes that are no UTF-8, times in ns, modes, links, empty and read-only directories, a large file | a difference in names, sizes, modes or times |
| A build that fails, is killed, runs out of time or is cancelled, beside a whole tree in the bucket | the whole tree is gone |
| A restore that fails or is cancelled, then a build on the same machine | the machine stays cold |
| A build that ends before its builder starts | an empty tree is saved |
| Two machines take turns on one key | the older tree is used |
| A cancel during a save | the build is not registered |
| Two machines on one key, saves in each order | a tree that no build left |
| Cancel at each step of restore and save; kill each worker; stop pynixd | a lock that stays, a half tree with the name of a whole one, a process that stays |
| A collection during a restore | files of the tree are gone |
| A bucket that never answers, says 403, 404 or 503, or cuts a stream | the build waits past its limit, or fails |
| A pack with a link that leads out of the tree, and a file behind it | the file is outside |
| A build with network asks the metadata service | it gets an answer |
| A new machine, and a controller without the prepared source | it is built again, or its inputs are sent |
| Live: the numbers of [the table above](#what-it-should-cost-an-edit), in another zone than the volume; a cold build on the new disk; a save after a build that used the memory | – |

## Steps

1. Built: `keep = false`, `fsync-metadata`, the role and the closed address.
2. Built: the packer, and `bucket` in the plugin. Checked with S3 itself, from dynhetz: 100,000 files of 2 kB, save 1.1 s, restore 1.8 s.
3. Built: the question whether the builder has the result, by itself: it helps the volume too. Then the publication, and the download that goes with it.
4. Live runs in a second pool beside the volume. The research page gets the numbers.
5. If the inputs take more than a minute longer than on the volume: packs for the few large paths, as a substituter of the builder.
6. The maintainer decides about the volume. It can go only after step 3: a tree without the prepared source saves little.

## Findings

Two reviews of the first draft on 2026-12-30, one for faults and one for a simpler design. In that draft the controller sent two new operations, `TakePacks`
and `SavePacks`. Most faults of its protocol went with it.

| Finding | Answer | Reason |
| --- | --- | --- |
| Restore and save belong in the plugin, under its lock | accepted | it removes both operations, the history, the cancel and the daily deletion |
| The reasons against a role do not hold: it is not in the user data, and the draft had no lock either | accepted | the metadata address is closed for builds |
| A nearly empty tree of a cancelled build takes the place of a whole one | accepted | the mark `complete` |
| After a failed restore, a cold build of 13 min is thrown away, and the key stays cold | accepted | the last save counts |
| The daily deletion removes packs that a restore reads | accepted | the previous generation stays, and the bucket's rule goes by age |
| A half-unpacked tree has a name that the collector deletes without a lock | accepted | true: `caches()` in `impure_cache.py`. Another name |
| Each path is flushed before it is registered, so 38 GB take 5 min | accepted | true: `fsync-metadata` is on by default |
| Raising the kernel's limits for unwritten data can stall a build | accepted | dropped |
| Paths from packs have no hash, so a bad machine changes the inputs of later ones | accepted | no packs for paths; and only the pool reads the bucket |
| `ultimate`, roots and the order of references for paths from packs | gone | the substituter does these today |
| Many `tar` in one directory follow a link out of it | accepted | the mount namespace |
| The save took 7.8 s from memory only | accepted | said above the table, and a test |
| A disk of its own setting is a store volume that is not kept | accepted | `keep = false` |
| Use the cold tier for store paths first | refused after the third review | it uploads the whole store, and a machine ends before it is done |
| The volume can go only when the prepared source is kept too | accepted | step 6 |
| Two machines need no comparison of generations | in part | a save asks nothing. A restore reads the head, after the third review |
| A snapshot deserves a live test before the packer is written | open | it needs a right that no key has. See below |

A third review, of the second draft, on the same day:

| Finding | Answer | Reason |
| --- | --- | --- |
| The controller does not know what the bucket has, so the prepared source is built again | accepted | true. It asks the builder for the result first |
| A comparison of NAR hashes misses the prepared source, and stops honest builds that are not reproducible | accepted | dropped. The controller does not read the bucket |
| The plugin makes an empty tree first, so "a tree is here" is always true | accepted | true: `open_key`. The mark decides |
| The cold tier uploads the whole store, the new path last, and no machine waits for it | accepted | publication before the answer |
| A failed build with a bad tree saves it again and again | accepted | only a pass saves |
| The plugin interface needs three things, not one | accepted | listed |
| A signing key has no way to the machine | accepted | none is needed |
| A save before the outputs are registered can lose a build that passed | accepted | the save comes after |
| No signed link exists, and one failed try for credentials lasts for ever | accepted | true. Said in "What exists" |
| A crash can leave a half tree with the mark on a kept disk | accepted | a sync first |
| One limit for unmount, workers and lock can leave the lock taken | accepted | a shield for the lock alone |
| Settings of `store_volume` that must depend on `keep` | accepted | listed |
| A machine with an older tree keeps it | accepted | it reads the head each time, one request |
| The age rule can delete a reference before the path that needs it | accepted | a failed download, then the ways of today. No wrong data |
| `builtin:fetchurl` can read the prefix with the role | accepted | refused for this bucket |

The changes from the third review were not reviewed by a fourth one. The review of the code compares it with this page.

The review of the code of step 1 and the first question of step 3, on the same day:

| Finding | Answer | Reason |
| --- | --- | --- |
| A builder that gives builds to machines of its own has the result, gets no inputs, and its machine fails without them | accepted | true. Only a pool's machine is asked |
| No test proves the rule for the metadata address, the order of root and question, or a real builder without the inputs | accepted | three tests |
| `keep = false` with a `gc_` setting at its default is refused | kept | such a setting would do nothing, and the message names it |
| EC2 Instance Connect cannot read its keys any more | accepted | the guide says so. The machines have no login of ours |

What the code does in another way than the reviewed design, with the reason:

| Design | Code | Reason |
| --- | --- | --- |
| a worker ends below 1 MB/s | below 1 kB/s | 192 workers share one network card and one disk. A healthy one can be far below 1 MB/s, and the limit of 120 s bounds the whole |
| the mark is written after the rename | before it, into the new directory | the rename then gives the tree and its mark at once |
| the start of the plugin renames each `.filling-` | the next build of the key, or the collector | the plugin has no start, and a predecessor that still runs could be filling it. The key's lock tells |
| `trees/<key>/` | `trees/<system>/<key>/` | a key need not name the system. Two systems would take turns in one tree. On one machine they still share it, so a key should name the system |
| workers with the lowest weight | the weight of a build | it is the lowest that pynixd has |
| references of a large result are not written | those that no other cache of the machine has are | without them no machine can take the result. Found before the code, from the closure of the prepared source |
| a publication ends after 15 s without a byte | 60 s | the last parts and the join in the bucket read nothing |

The review of the code of step 2, on the same day. It ran the workers itself.

| Finding | Answer | Reason |
| --- | --- | --- |
| A full disk at the mark `unsaved` fails a build whose outputs are registered. So does a program that cannot start for the deletion | accepted | both only log now |
| A head with a negative size raises in a metric and fails each build of the key | accepted | the numbers are checked |
| The guide's example has the root disk, where the sync of a Chromium tree does not end in 120 s | accepted | the example has a disk of its own, and says why |
| One tree with a fault of its own closes the bucket for all, and a failed restore stops the save | accepted | a pause for each key and step |
| With `ca-derivations`, the save runs before the realisation is registered | accepted | it comes after |
| The limit does not hold while the credentials are fetched | accepted | the thread is left behind |
| A `.deleting-` tree stays where no collector runs | accepted | the next build deletes it |
| A bad object can fill the memory or the disk | in part | a tree larger than the free disk is refused. The rest is in [Trust](../trust.md) |
| A slow deletion makes a good save look failed | accepted | it has 15 s of its own |
| Without the option for a while, the mark says too little later | accepted | a build without a bucket removes it |
| The collector meets a directory that another process deletes | accepted | skipped |
| The worker can outlive a parent that dies between two system calls | accepted | it looks at a pipe that the parent held |
| Seven kinds of tests are missing | accepted | added; a kill of pynixd too |

The review of the code for large results, on the same day:

| Finding | Answer | Reason |
| --- | --- | --- |
| A read that ends after the time ran out hides that, and a build that passed fails | accepted | no result of the write now counts as a time that ran out. A test with such a read |
| A small output beside the large one is not written, so no machine takes the large one | accepted | all outputs of the build go |
| A bucket that stops answering costs 5 min for each question, for each build | accepted | a store of its own, with 10 s and a pause |
| A path that nobody may sign can go as a reference | accepted | nothing goes then |
| A role that comes late closes the cache for a minute, and the first question misses it | accepted | the start waits up to 20 s. No pause of 10 min for a closed cache |
| An error of the database there fails the build | accepted | inside the same guard |
| A download of more than 300 s is given up while it runs | open | the live run measures it. A message from the copy would repair it for each substitution |
| A cache with a signing key behaves differently without credentials | accepted | taken back |
| The rule of 14 days would delete the results too early | accepted | the guide names the prefix for each rule |
| `joins_every_client` does nothing here | accepted | removed. The machine asks its own caches, whatever the client named |

## Open

**The large results of step 3 are not what the maintainer chose on 2025-12-25** for results that builders share: a store that pynixd manages, with PostgreSQL
(`../research/builder-storage.md`). A plain cache in the bucket has no database and deletes by age. It is enough for one pool with a few large paths, and simpler to run. The managed store
is nixidae/nixidae#2444: [the shared store](shared-pool-store.md), which `bucket.catalog` turns on in the place of `results/`.

For the maintainer:

- **A bucket and a role**: done on 2026-12-30. A private bucket with its rule, a role for the machines of `aws-arm-big`, and the right of the controller's
  key to pass this one role to EC2.
- **Or first the snapshot**: the right to make and delete snapshots with our tag, and one live edit. If it is as fast as the volume, it replaces steps 2, 3
  and 5 for EC2. Not recommended as the first way: it serves only EC2, and gives no project a choice.

Left out on purpose: a save at the notice of a spot end; layers; machines of the settings that no pool rents, until one wants it; the time that the controller
waits for outputs (nixidae/nixidae#1075).
