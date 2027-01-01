# Where Nix builds run in Kubernetes

Status: measured on 2026-12-24, for nixidae/nixidae#1544. The recommended way is nixkube's option `nixkube.nodeBuilders`.

**With about four builds at once on each node, nixkube's builder Jobs are not needed.** That is from a replay of one day on a cluster
with three x86 nodes ([the numbers](builder-jobs-to-node-builders.md)). Build pods stay, for a build that outgrows its node. On most
clusters the node builders need no privilege. Those that build into the store of the host do.

## The question

A build pod costs seconds before its build starts, but Kubernetes schedules it.
A DaemonSet is on each node already, but the scheduler does not see what builds in it use.
This page compares the ways, on the same workloads.

## The memory of a build

One builder without a limit took 52 GB in 90 s on a production-like cluster. The node stood still for 20 to 30 s.
No OOM kill happened. The memory was anonymous, not tmpfs. The node had 32 GiB of swap, and the kubelet gave
pods none (`NoSwap`), so the node's own services were swapped out. The kubelet evicts at 100 MiB free by default
and looks every 10 s: it cannot win.

`internal.tests.memory-floor` runs seven bounds in one 6 GiB QEMU guest. A build takes 600 MiB/s; the floor is 1024 MiB.
One run, 2026-12-24. The host was loaded (33 to 392), so read the order, not the digits.

| bound | swap | build gone after | lowest free memory | under the floor | longest stall of other work |
| --- | --- | --- | --- | --- | --- |
| none | no | 11.8 s | 41 MiB | 1.6 s | 0.69 s |
| none | yes | 34.7 s | 0 MiB | 26.8 s | 1.93 s, 4.1 GB swapped out |
| `memory.max` on the build (a pod's limit) | no / yes | 9.1 / 4.1 s | 2732 / 2775 MiB | 0 s | 0.16 / 0.11 s |
| `memory.max` on all builds, fixed at RAM less the floor | no / yes | 18.9 / 9.3 s | 21 / 205 MiB | 2.2 / 1.8 s | 0.88 / 0.69 s |
| **`memory.max` on all builds, moved** | no / yes | 10.1 / 7.7 s | 1019 / 1042 MiB | 0.2 / 0 s | 0.13 / 0.15 s |
| `memory.high` on all builds, moved | no / yes | never (60 s) | 888 / 901 MiB | 52 s | 0.22 / 0.31 s |
| kill when free memory is under the floor | no / yes | 7.2 / 7.6 s | 966 / 979 MiB | 0.2 s | 0.11 / 0.15 s |
| kill on a PSI trigger | no / yes | 13.6 / 7.4 s | 805 / 875 MiB | 0.9 / 0.4 s | 0.34 / 0.13 s |

When the node's other work grows beside a steady 2.4 GiB build, the lowest free memory is:

| bound | no swap | swap |
| --- | --- | --- |
| none | 2 MiB | 790 MiB, 2.4 GB swapped out, a stall of 0.76 s |
| `memory.max` on the build | 1125 MiB | 1157 MiB |
| `memory.max` on all builds, fixed | 7 MiB | 606 MiB, 2.4 GB swapped out |
| **`memory.max` on all builds, moved** | 1002 MiB | 955 MiB, the build gone after 3.0 s |
| `memory.high` on all builds, moved | 0 MiB | 458 MiB, a stall of 1.31 s |
| kill when free memory is under the floor | 1004 MiB | 1031 MiB |
| kill on a PSI trigger | 943 MiB | 942 MiB |

- A moved `memory.max` needs no fast sampler: as a build grows, free memory falls by as much, and the limit stays.
- `memory.high`, as nixidae/nixidae#1544 proposed, throttles a build that has nothing to reclaim for ever.
- A fixed limit does not know what the node's other pods use.

pynixd has it as `pressure.memory_floor_mb` (`pynixd_store/builder/memory_floor.py`).

## The options

`internal.tests.kubernetes-builders` runs them side by side on one kubeadm node, a QEMU guest of 7 GiB. Central is a
pynixd on that node. Each kind takes the same workloads from the same client.

The test's DaemonSet pods are privileged, and their store is a `hostPath` that holds the inputs before the test. nixkube's pods are
unprivileged, and their store starts empty. nixkube's phase `nodebuilders` measures that form.

| | Option | In the test | Verdict |
| --- | --- | --- | --- |
| A | One pod for each build | `pod`; `podhost` is the same without CNI | Keep, for builds that do not fit elsewhere |
| A | Pods that wait for a build | `warm` | No: single use, and each starts with an empty store |
| B | One long-lived pod that a pool starts | `pool` | No: as fast as D, but one place for all builds, and its size is a guess |
| C | Builds in nixkube's node pod | `node` | No: the kubelet evicts other pods for its builds |
| **D** | **A DaemonSet of its own** | `ds`; `dstmp` has `/build` on tmpfs | **Yes** |
| **E** | **D for all builds, A as the last resort** | `mix`, and nixkube's phase `nodebuilders` | **The recommendation** |
| E | D and A side by side, as central likes | `mix` without `last_resort` | No: builds that find D busy go to pods, and those hurt other pods |
| F | pynixd in a systemd unit of the node | `host` | No: as fast as D, but Kubernetes does not know it |
| G | A microVM for each build | `vm` | An addition to D, for builds that nobody trusts |

### All measured options in one table

The same workloads for each option, on one node of 7 GiB. The sections below have the details and the conditions. The eater is one build that takes
memory without end. "Shared" is 24 builds of 512 MiB beside an ordinary pod that grows and shrinks. "Hurt" means that another pod lost
a container.

| | `/build` is on | a small build begins after | 500 small builds | the eater ends after | lowest free memory then | hurt by the eater | shared: built, after | shared: lowest free memory | hurt by the shared builds |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **`mix`, D with A as the last resort (E)** | disk | **0.21 s** | **39 s** | **11.3 s** | **1061 MiB** | **no** | 24 of 24, 343 s | **895 MiB** | **no** |
| `ds` (D) | disk | 0.19 s | 56 s | 4.2 s | 1011 MiB | no | 24 of 24, 354 s | 976 MiB | no |
| `dstmp` (D) | tmpfs | 0.22 s | 52 s | 7.2 s | 1054 MiB | no | not measured | - | - |
| `host` (F) | disk | 0.28 s | 56 s | 6.5 s | 1017 MiB | no | not measured | - | - |
| `vm`, on D (G) | disk | not comparable; done after 7.1 s | not measured | 169 s | 1748 MiB | no | not measured | - | - |
| `node` (C) | disk | not measured, the same builder as `ds` | not measured | not measured, it has no floor | - | - | 24 of 24, 208 s | 491 MiB | no; with builds of 1 GiB yes |
| `pool`, no limit (B) | disk | 0.21 s | 33 s | never (180 s) | 17 MiB | yes | not measured | - | - |
| `podhost`, with a limit (A) | disk | 3.30 s | 400 s | 26.0 s | 1586 MiB | no | 24 of 24, 151 s | 4 MiB | yes |
| `pod`, no limit (A) | disk | 4.36 s | 453 s | 50.8 s | 34 MiB | yes | 24 of 24, 154 s | 0 MiB | yes |
| `warm` (A) | disk | 0.71 s | fails with many, nixidae/nixidae#2170 | not measured, a pod as `pod` | - | - | not measured | - | - |

### Speed

Seconds, medians of one run. "Begins" is from the client's request to the first instruction of the build. The other columns are from the
request to the last output in central's store. The host's load was 15 to 88, so differences below a second say nothing.

| | one small build begins (p95) | one small build, done | 50, all done | 500, all done | a large input (the first one) | GNU hello |
| --- | --- | --- | --- | --- | --- | --- |
| `host` (F) | 0.28 (0.35) | 0.37 | 9.5 | 56 | 0.50 (66) | 16.7 |
| **`ds` (D)** | **0.19 (0.22)** | **0.26** | **5.9** | **56** | 0.45 (filled before) | 16.8 |
| **`mix`, D with A as the last resort (E)** | **0.21 (0.27)** | **0.29** | **5.6** | **39** | 0.46 (filled before) | 14.4 |
| `dstmp`, `/build` on tmpfs | 0.22 (0.38) | 0.28 | 5.6 | 52 | 0.34 (filled before) | 14.7 |
| `pool` (B) | 0.21 (0.56) | 0.33 | 3.6 | 33 | 0.41 (12) | 14.4 |
| `warm` (A) | 0.71 (1.02) | 0.76 | fails, nixidae/nixidae#2170 | - | 10.2 each time | 19.6 |
| `podhost`, no CNI (A) | 3.30 (3.87) | 4.10 | 48 | 400 | 4.6 | 19.2 |
| `pod` (A) | 4.36 (7.07) | 4.98 | 68 | 453 | 5.0 | 17.5 |
| `vm`, on D (G) | not comparable | 7.13 | - | - | 7.2 | 30.0 |

- A build pod costs 3 to 4 s before each build. 50 builds at once take 8 to 12 times as long as in the DaemonSet, and 500 take 7 to 8
  times as long: one node starts about one pod each second. CNI is a small part of that. Two earlier runs gave 12 to 16 and 8 to 12 times.
- `ds` and `mix` build on the same DaemonSet. The 17 s between them for 500 builds are the spread of one round each.
- A microVM for each build costs more than a pod for each build, and almost twice the time for GNU hello. The guest ran the VM in a VM, so
  hardware is faster. When 50 of them met the memory floor of a 7 GiB node, 7 were killed.
- For a build of 20 s, all options but the VM are within the noise of each other.
- **`/build` does not need tmpfs.** It gained nothing in this run, and 0.1 to 0.2 s for a small build in the run before. The rounds of one kind differ by more.
- A builder with an empty store waits once for a large input: 7 and 12 s in `pool`, 19 and 66 s in `host`. The stores of `ds` and `dstmp` had the
  inputs before the test, so their first build does not show this. In nixkube, the first build on a new builder pod pays it.

### A build that eats memory

One build takes memory without end, on the same node of 7 GiB. The floor of `ds`, `dstmp`, `vm`, `host` is 1024 MiB. "Hurt" counts the
other pods that lost a container.

| | the build ends after | lowest free memory | under the floor | longest stall | slowest API answer | pods hurt | next small build |
| --- | --- | --- | --- | --- | --- | --- | --- |
| **`ds` (D)** | **4.2 s** | **1011 MiB** | **0.1 s** | **0.01 s** | **0.03 s** | **0** | 0.28 s |
| **`mix`, D with A as the last resort (E)** | **11.3 s** | **1061 MiB** | **0 s** | **0.02 s** | **0.06 s** | **0** | 0.69 s |
| `dstmp`, `/build` on tmpfs | 7.2 s | 1054 MiB | 0 s | 0.03 s | 0.06 s | 0 | 0.31 s |
| `host` (F) | 6.5 s | 1017 MiB | 0.1 s | 0.04 s | 0.09 s | 0 | 0.51 s |
| `vm`, on D (G) | 169 s | 1748 MiB | 0 s | 0.02 s | 0.03 s | 0 | 5.99 s |
| `podhost`, with a limit (A) | 26.0 s | 1586 MiB | 0 s | 0.02 s | 0.03 s | 0 | 3.58 s |
| `pod`, no limit (A) | 50.8 s | 34 MiB | 20.3 s | 0.83 s | 5.26 s | 1, 2 restarts | 15.6 s |
| `pool`, no limit (B) | never (180 s) | 17 MiB | 10.2 s | 1.38 s | 3.51 s | 1, 2 restarts | 68 s |

- A builder with a floor, and a pod with a limit, both hold. A pod without a limit does not, whether it holds one build or many.
- A virtual machine holds too. The guest's own kernel ends the build, 100 s after the guest started. Why it takes that long is not examined.

### The scheduler and the kubelet

| Question | Measured |
| --- | --- |
| The builder's pod asks for what its builds hold (resize of its own request) | An ordinary pod that needed the room preempted the builder, with all of its builds. |
| A placeholder pod asks for it instead | The ordinary pod took the placeholder's place, and ran after 1.3 s. No build ended. |
| How fast is a resize? | The API call takes 0.09 s, and the kubelet gives it after 0.13 s. |
| How fast does the placeholder follow? | 4.4 s up, 5.2 s down in this test. 1 to 2 s up in nixkube's. |
| A resize over what the node has | It stays `Deferred`, and the pod keeps its old request. It is given 0.05 s after the room is there. |

When the node crosses the kubelet's eviction threshold because of builds, the kubelet takes pods in this order. The test raises the
threshold above the floor, to 2560 MiB:

| Builds run in | Evicted, the first one first |
| --- | --- |
| a `system-node-critical` pod, as nixkube's node pod is (C) | the other builders, and in one of three runs an ordinary pod too. **Never the pod that holds the memory** |
| a DaemonSet of low priority (D) | the builder itself, at 2.2 GiB |

## Why the DaemonSet does not starve the node

The scheduler decides where pods go from what they ask for. Builds do not know what they need, so they cannot ask.
The design gives builds everything that is free, and takes it back without a delay that a pod can notice. Four parts do
this, from the slowest to the fastest:

| Part | Reacts in | What it does |
| --- | --- | --- |
| Placement | before the build | Central gives a build to a node whose free memory holds the package's last peak. |
| The build limit | 2 s | Under 2 GiB of room no new build starts, and under 1 GiB the limit falls. |
| The placeholder pod | 1 s | It asks the scheduler for what the builds hold. An ordinary pod that needs the room takes the placeholder's place. |
| The moved `memory.max` | at once | The kernel ends one build when the builds reach the floor. No other process is a candidate. |

What happens to that build depends on what it held:

- **Squeezed**: twice what it held is less than the node had for builds at its best. Other work took the memory, so the build waits for
  a store with twice what it held free. It does not go to a build pod: that pod would take the memory which the wait leaves
  to others. After 10 minutes any node builder may take it, and after 10 kills it may go to a build pod.
- **Outgrown**: it held more than that, with no other build beside it. No wait helps, so it goes to a build pod at once. With none, it fails.

A builder with less than 256 MiB for builds gets none. When that is so on every node for 10 minutes, the waiting builds may
go to build pods. A test found the need for the way out: a build had outgrown one node, the other node was full, and it waited for
ever. nixkube's test now covers a build that outgrew its node. The 10 minutes have unit tests only.
The same holds for a node that is short of disk, and for a builder that sends no health samples. A
builder that is only full ends the wait ([part H](liveness.md#part-h-why-no-builder-takes-a-build-and-since-when)).
Both ways out are for build pods. A borrowed machine that is a last resort still gets only what no other store can build.

- **As much as possible.** No number says how much memory builds get. An empty node gives them everything above the floor,
  and a full node nothing.
- **Other work first.** When another pod grows, free memory falls and so does the limit. The builds give up their page
  cache first, then one build ends.
- **Free means free or page cache.** Builds can push the page cache of other pods out. The maintainer accepts this.
- **CPU.** Builds get what is idle. By weight they would count as the builder pod's request, 250m, which is more than a pod
  without a request has. So pynixd moves `cpu.max` of all builds (`pressure.yield_cpu`). A privileged builder can put its
  builds below a cgroup of the node, which has the lowest weight itself (`pressure.builds_parent`, nixidae/nixidae#2324).
- **Swap.** `MemAvailable` counts page cache, and to use it the kernel swaps out idle work too. So pynixd drops page cache
  ahead of the builds, with `memory.reclaim` and `swappiness=0`: that of the builds, then its own, then that of all pods
  (`pressure.others_cgroup`). It also has the kernel swap only as its last resort while builds run (`pressure.swap_hold`).
- **Not the root's `memory.reclaim`.** The kubelet can give `kubepods.slice` a `memory.min` as large as all requests
  (`memoryReservationPolicy: TieredReservation`). A request at the root then takes from the node's services alone, and
  containerd and the kubelet read their programs from the disk again and again (nixidae/nixidae#2276). A request that
  frees too little, or whose pages come back at once, is followed by a longer and longer pause.
- **Page cache in use is not free.** So other work gives way only while a build runs and 30 s longer
  (nixidae/nixidae#2408, measured below).
- **Disk.** pynixd moves `io.max` of all builds by how long other volumes on the same disk wait (`pressure.yield_disk_ms`).
  It needs a file system of its own for the store, or for the build directories (`build-dir`).
- **Room in the build directories.** Give the build directories a volume (`nodeBuilders.volume`), and all builds of a
  node share it. When it is full, each new build there fails at once, and the store beside it still has room. So the
  builder reports the tighter one of the two file systems
  (`build_volume` in `monitor.py`), and a node with less than `ranking.min_free_bytes` gets no build. All builds of one pass
  see the same free space. So 512 MiB for each running build count as taken. That is a guess between two numbers from
  a production-like cluster on 2026-12-28: a build wrote 78 MB in the mean, and the largest directory held 4.2 GiB. Builds that write more can still
  fill the volume together. They fail with "no space", which is a fault of the machine, and run again on another node.
  A record of what each build used would be better than the guess (nixidae/nixidae#1577). A `build-dir` below 8 GiB is left out:
  somebody who builds in a small tmpfs knows its size. So is one on the store's own file system. Without a volume the
  directories are in an `emptyDir`: there the kubelet evicts the pod at the `sizeLimit`, and pynixd sees the node's
  disk alone.

`internal.tests.best-effort` measures the three in a guest of four cores and 4 GiB, against work outside the pod's cgroup:

| | without | with |
| --- | --- | --- |
| cores: builds / a pod that wants all | 1.77 / 1.92 | 0.10 / 3.56 |
| cores: builds / a service that wants all | 1.00 / 2.87 | 0.05 / 3.83 |
| cores: a build alone, of 4 | not measured | 3.72 |
| an idle service, swapped out by a build that eats memory | 151 to 669 MiB | 0 MiB |
| the same by a build that fills a tmpfs | 711 to 723 MiB | 0 MiB |
| the same by a build that writes files, free memory in pieces | 0 to 743 MiB | 0 MiB |
| `fdatasync` beside a build that writes, median (p99) | 60 ms (74 ms) | 0.4 ms (15 ms) |
| the same on LVM on LUKS | 398 ms (740 ms) | 0.5 ms (19 ms) |
| a build alone on the disk | 199 MB/s | 199 MB/s |

The disk is simulated: 200 MB/s and no I/O scheduler. With no build, the `fdatasync` took 0.4 ms (2.1 ms).
The test's host was busy: in the row of the pod it took 0.4 of the 4 cores for itself.
The kernel counts a large file as one write of about 100 MB. On a partition, a limit on the number of I/Os spreads it
(`riops`, `wiops`). An LVM volume does not split it, so on LUKS a build at its least, 5 MB/s, still held up 8 of 4290
`fdatasync` for more than 0.1 s in 90 s, for up to 0.5 s.
That is the time in which this disk writes such a file.

Other work gets its cores one or two seconds after it wants them.

Pods that use all of their page cache read back what a request took. The guest has a floor of 1 GiB and about 420 MiB free, and most of
its page cache is outside the pods. What the pods read from the disk:

| the pods' page cache, all in use, for 60 s | before | now |
| --- | --- | --- |
| 150 MiB, no build | 900 MiB | 0 |
| 1000 MiB, no build, multi-generational LRU | 17,235 MiB | 0 |
| 1000 MiB, no build, classic LRU | 11,551 MiB | not measured: nothing is asked for |
| 150 MiB, a build that eats memory | 751 MiB | 750 MiB |
| 1000 MiB, a build that eats memory | 7,225 MiB | 2,642 to 3,559 MiB |

- **No build, nothing asked.** A build that starts then finds less free memory. Where the pods have page cache enough for the
  floor, an idle service lost no more to swap: 0 MiB in each of four runs, against 0 to 25 MiB before. **It costs something where
  the floor is out of reach.** With 150 MiB in the pods, a build had more than 50 MiB of an idle service swapped out in 20 of 28
  runs, against 5 of 19 before, and 225 MiB in the mean against 130. The pods no longer read gigabytes for it on a node with
  no build. To reverse this: a node where that swap hurts more. The first run of each guest is left out of all these figures.
- **The pause remembers.** The pods of the last row read their files every 3 s. A pause that ends after one quiet second
  never finds them. So a request after a pause is watched for as long as the pause was. In a simulation of half an hour, pods
  that read 1000 MiB every 1 to 60 s then read back about 10 GiB, 6 MB/s. Before, those of 3 s read back 336 GiB.
- **Too little is asked for too.** A rule against it was tried: when all the page cache of the pods is less than what is
  missing, ask for nothing. In the rows of 150 MiB that saved the pods theirs. But when the pods do not use their page cache and a
  service uses its own, the kernel then swapped out an idle service in place of it: 40, 234 and 240 MiB in three runs with the
  swap hold, and up to 777 MiB without. With no such rule: 0 in each of nine runs.
- **It needs the classic LRU.** The kernel says in `workingset_refault_file` what came back, and with the multi-generational LRU
  it counted 6 of 300 MiB. The swap hold turns that LRU off while builds run. Without the hold, or with `vm.swappiness`
  at 0, a build beside pods that use their page cache can still make them read it again and again (nixidae/nixidae#2418).
- **Build pods.** A build in a pod of its own runs outside the builder, so nothing makes room for it in advance.

Files that a build writes have the kernel swap for another reason. A build that writes 1 MiB at a time wants one block of
that size for the page cache. When free memory is in pieces, the kernel frees pages until it has such a block, and takes idle
memory of other work too, with 2.4 GiB available. The test puts free memory in pieces: it keeps one page of each 64 KiB where the
kernel may not move it. A guest left as it is lost 0 to 40 MiB. No cgroup file stops this for work outside the cgroup. Two
settings of the node do, together (`pynixd_store/builder/swap_hold.py`): `vm.swappiness` at 1, and the multi-generational LRU
off (`/sys/kernel/mm/lru_gen/enabled`). Each alone is wrong:

| while a build writes files | swapped out by the build | a service that needs more than its own `memory.max` |
| --- | --- | --- |
| `vm.swappiness` at 60 | 0 to 743 MiB | swaps, and lives |
| at 1 | 0 to 654 MiB | swaps, and lives |
| at 0 | 0 MiB | **is killed**, while the node has memory free |
| at 60, the multi-generational LRU off | 0 to 6 MiB | swaps, and lives |
| **at 1, the multi-generational LRU off** | **0 MiB** | **swaps, and lives** |

pynixd holds the two while a build runs, or while pynixd itself copies much into its store, and for 30 s after. Then it writes the
node's own values back. A `vm.swappiness` that is 0 already stays, and then pynixd changes neither. A pynixd that is killed cannot
write them back, so they are in a file (`swap_hold.saved`), and the next pynixd does it. The change takes the kernel about 35 ms.
Work that needs more memory than the node has still swaps: beside a service that grew past it, the build ended, and no other process.

**pynixd's own memory stays out of swap** (nixidae/nixidae#2169). Python's own memory collection reads the whole heap, except what the
start made, and nothing else of pynixd runs meanwhile. What the kernel has swapped out comes back in small pieces:

| | one full collection |
| --- | --- |
| 340 MB of objects, in memory | 0.12 s |
| the same, swapped out before it, on a quiet disk | 2.2 s |
| a busy build machine, 15 collections of 7,078 | 2 to 7.9 s |

So pynixd writes 0 to `memory.swap.max` of the cgroup `pynixd`, which it makes for its own processes beside that of the builds
(`pynixd_store/builder/cgroup.py`, `_never_swap`). There is no setting. Other work loses the memory that pynixd would have given up, and
pynixd had 1.1 to 1.5 GB on that machine. The swap hold does not replace it: the machine also swaps while no build runs, and the hold is off by
default.

- **Below a limit of memory, pynixd may swap.** The limit can be on its unit or on any cgroup above it that it sees. In a
  container, the limit of the pod or the service is out of sight, so there pynixd may always swap. Without swap, a
  pynixd that outgrows `memory.max` while no build runs is killed. Just under a `memory.high` of 100 MB, a program without swap took 9.5 s for what takes
  0.2 s with swap. While builds run, the kernel takes a build first at `memory.max`, and on a machine that has no memory left: each builder raises
  its own `oom_score_adj`.
- **The start makes the cgroup**, because memory stays charged to the cgroup where a process got it. What pynixd had before that can still be swapped out: its
  modules and its settings.
- **Hooks and the helpers of builds** are in the same cgroup, and do not swap either.
- With `pressure.builds_parent`, or without a delegated cgroup, pynixd makes no cgroup for itself, and may swap.

Two facts about the kernel cost a wrong result each. A write to `cpu.max` or `io.max` is no harmless repeat: ten each second
gave builds with 0.05 of a core a whole one, and held some I/Os back for ever. So pynixd writes a limit only when it changes.
And a partition's `stat` counts no flushes, which are most of an `fdatasync` on a disk with a write cache. pynixd reads those
of the whole disk.

Three limits have to hold together. Each was missing in a run, and the node paid for it:

- **The node's memory.** Builds keep `memory_floor_mb` of it free.
- **The limit of all pods.** The kubelet gives pods the node's memory less what it reserves for the system. A container without
  privilege does not see that limit. On a node that reserves 10 GiB, the host still has memory free when the pods meet their limit, and
  there the kernel takes the builder's whole container. nixkube's NRI plugin shows the builder three files with these numbers
  (`pressure.others_cgroup`), and the floor stays free below this limit too.
- **The build pods.** Central gives a build that the DaemonSet ended to a build pod. Without a limit, that pod did what the DaemonSet
  had prevented: the limit of all pods killed containers of other pods, and the kubelet evicted one. With `limit_memory` a
  build pod's request is its limit, so it holds what the scheduler gave it. A killed build gets a pod of twice the size, and at the
  largest size it fails.

### Sharing a node, measured

An ordinary pod asks for 64 MiB and uses up to 2 GiB in waves. Beside it, 24 builds want 512 MiB each for 15 s, on the node
of 7 GiB. With the pod at its largest, the floor leaves builds about 1060 MiB. Good is: every build passes, and the pod notices
nothing. Alone, each growth takes the pod 8.7 s (median). A run with builds of 640 MiB gave the same picture: 24 of 24 in 394 s for `ds`
and in 468 s for `mix`, with 944 and 891 MiB as the lowest free memory, and no pod hurt.

| | built | after | lowest free memory | longest stall | a growth of the pod | pods hurt |
| --- | --- | --- | --- | --- | --- | --- |
| **`ds` (D)** | **24 of 24** | 354 s | **976 MiB** | **0.03 s** | **7.1 s** | **0** |
| **`mix`, A as the last resort (E)** | **24 of 24** | 343 s | **895 MiB** | **0.07 s** | **8.5 s** | **0** |
| `podhost`, with a limit (A) | 24 of 24 | 151 s | 4 MiB | 1.58 s, and the API server gave no answer | killed | 1, 3 restarts |
| `pod`, no limit (A) | 24 of 24 | 154 s | 0 MiB | 8.52 s | killed | 1, 4 restarts |
| `node` (C) | 24 of 24 | 208 s | 491 MiB | 0.02 s | 8.1 s | 0 |

The hard case is a build that does not fit beside the node's pods. The builds want 1 GiB each. A second ordinary pod holds 300 MiB, so
the floor leaves builds 764 MiB when the first pod is at its largest. They run while that pod is small, or they wait. The test ends
each row after 30 minutes.

| | built | after | lowest free memory | longest stall | a growth of the pod | pods hurt |
| --- | --- | --- | --- | --- | --- | --- |
| **`ds` (D)** | 24 of 24 | 1322 s | **900 MiB** | **0.06 s** | **7.9 s** | **0** |
| **`mix`, A as the last resort (E)** | 20 of 24, the others not yet | 1806 s | **860 MiB** | **0.13 s** | **7.0 s** | **0** |
| `podhost`, with a limit (A) | 24 of 24 | 199 s | 1 MiB | 1.88 s | killed | 2, 7 restarts |
| `pod`, no limit (A) | 22 of 24 | 211 s | 0 MiB | 4.30 s, and the API server gave no answer | killed | 2, 7 restarts |
| `node` (C) | 24 of 24 | 282 s | 0 MiB | 1.04 s | killed | 2, 5 restarts |
| `mix` without `last_resort`, an earlier run | stopped | - | - | - | killed | 2, the pod 4 restarts; 13 builds had gone to pods |

- **Only a builder with the floor leaves the pod alone in both cases.** The scheduler counts requests, so it puts build pods beside a pod
  that uses thirty times what it asked for. Their limits hold each of them, and nothing holds all of them. The node pod (C) has no
  floor: it hurt nobody while the builds were small, with 491 MiB left, and two pods when they were large.
- **It costs time.** Beside the pod at its largest, the node has room for one build. The others finish faster because they take the pod's memory.
- **A build that does not fit beside the node's pods can wait long.** That is the price of the rule that other work comes first. Without
  the second pod the same 24 builds just fit, and took 709 s. More nodes should help, because central gives
  the build to a node with the room. That is not measured. A cluster where builds must not wait needs nodes for builds, or pods that ask for what they use.
- **A kill is work that is lost.** With builds of 640 MiB, the kernel ended 14 of 62 attempts, and each ran again. pynixd does not know what a build needs before it has run once.

## How many builds a builder Job runs

nixkube's builder Jobs are option A without the floor: one pod, many builds, no cgroup of its own for them. They go when
each node has a node builder (`builder-min` and `builder-max` 0). Until then a Job needs two bounds.

**Why now.** A Job ran mostly one build at a time by accident: central sends `max-jobs = 1` with each build, and the Job
compared all of its builds with that 1 (nixidae/nixidae#2376). On sg1 this held builds back for 266 build-minutes in
17.5 hours of 2026-12-28. With the fix, central's 6 connections for each Job are the only bound, as the Job's own is 48.

**What builds need.** 2,370 builds ran in sg1's Jobs that day. A Job reports only its largest process, so the numbers come
from a build of the same name with the nearest time that ran in a cgroup elsewhere. The others at once are those that
central had given to the same Job when the build started, the largest first.

| builds at once | p99 of their sum | highest sum | starts over 8 GiB | starts over 16 GiB |
| --- | --- | --- | --- | --- |
| 1 | 7.4 GiB | 38.7 GiB | 21 | 8 |
| 2 | 11.3 GiB | 39.6 GiB | 32 | 12 |
| 3 to 6 | 13.3 GiB | 39.7 GiB | 36 | 12 |

The highest value is one build, `nix-store` with 32 cores. The Jobs themselves peaked at 12 to 17 GiB in 24 hours.

**The setting on sg1.**

- **2 builds.** `nixkube.pynixd.builder.settings.stores.local` gets `max_connections = 4` and `transfer_connections = 2`: the
  rest, 2, is the ceiling of the Job's build limit. The lane for small builds stays under the ceiling too. A small build
  then waits behind two long ones, not behind each one. Central still gives a Job up to 6; the others wait in the Job.
- **A memory request of 4 GiB.** The scheduler then counts what most builds hold, and not the peaks. More does not fit beside
  other pods: the fullest x86 node has 8.7 GiB that no pod requests. A higher request also makes the kernel and the kubelet less
  likely to choose the Job when the node is full, and builds must go first.
- **A memory limit of 40 GiB.** It is a last bound for the node, whose lowest free memory in 24 hours was 55 GiB on x86. It
  is no bound for one build: the kernel ends the whole container at the limit (`memory.oom.group`), so both builds and the
  Job's pynixd go. Central then loses the connection and places the builds again. A lower limit makes that more frequent.
  Two Jobs on one node can still hold 80 GiB: the rule that keeps them apart is a preference.

**Open: a build over the limit can end Job after Job.** Central sees a lost connection and not a memory kill, so it learns no
peak. It counts failures for each store, and each new Job is a new store. A build that a build pod can take ends there. One that
only a Job takes goes round until its client gives up, and ends its neighbour each time. The next Job starts after 30 s, and the
delay does not grow, as each Job that becomes Ready clears it. Without a limit the same happens later, when the node is full. In 30 days
no build on sg1 took over 37.8 GiB, of 24,803. On rented machines with 96 to 384 cores, 32 builds took more than 40 GiB, up to 430.
Until central counts these losses for the build, an operator cancels such a build.

**What it does not hold, and what does.** On sg1 one ARM node also serves a language model, and had 18 GiB free at its
lowest: a limit of 40 GiB is no bound there. So Jobs stay off that node. The pod template gets a required node affinity,
`kubernetes.io/hostname` `NotIn` that node. The other ARM node had 108 GiB free at its lowest. Jobs run there beside its node
builder, which central prefers: a Job reports no health and loses 1,000 points for it (`unmonitored_penalty`). On x86, Jobs
stay off the node that has a node builder, as a Job does not give way to other work. ARM has no third node for that.

- The cost: ARM Jobs have one node. When it is away, plain ARM builds go to build pods. Those that only a Job takes wait until it
  is back: floating content-addressed ones, and those that ask for `big-parallel`, `nixos-test`, `benchmark` or `recursive-nix`.
  sg1's build pods offer no feature. 122 of 242 ARM builds that day ran in Jobs, 46 minutes in all.
- It holds while one ARM node alone serves a model.
- A Job that replaces an aged one starts beside it, so the node needs room for both requests.
- The probe Jobs still reach the node. Their own node terms replace those of the template (`_probe_node`).
- Not chosen: one build and a smaller limit for ARM Jobs. All Jobs share one template and one configuration.

**When it takes effect.** Central replaces a Job when a store path in the pod template changed, so with a new pynixd. A
change of these settings alone reaches only Jobs that start later, at the latest after `builder-max-age`. Each new Job must
show `pynixd_store_build_limit` 2.

**The way back** is to remove the four values and the affinity. With the fix of nixidae/nixidae#2376, that gives 6 builds at once and no bound.
The behaviour of before is `max_connections = 2`: one build at a time.

## What an escape reaches

A build is code that nobody read. The sandbox is the first wall. This table is about the second one.

| Option | The build's process runs in | Behind the sandbox |
| --- | --- | --- |
| A | an unprivileged pod of its own | one build. No service account, no network |
| D as nixkube has it | an unprivileged pod, shared with the node's other builds | those builds, the pod's store, and the key that the pod uses at central |
| B, D with `privileged` | a privileged pod | the node |
| C | nixkube's node pod: privileged, with the host's store | the node, and the store of every pod on it |
| F | a root service of the node | the node |
| G | a virtual machine | the VM monitor, then what is around it |

- D shares one pod between builds, and A does not. So D's builds must be allowed to harm each other's work. A cluster
  where builds of two tenants must not meet uses build pods for them, or G inside D.
- D needs no privilege because nixkube's NRI plugin mounts the container's own cgroup writable
  (`nixkube.nixidae.org/delegate-cgroup`). A container without that annotation gets a read-only one.
- The builder's service account can list pods and resize them in its namespace. It cannot read a Secret or make a pod.

### With the store of the host

With `nixkube.nodeBuilders.hostStore.enable` the builder is privileged, and [the sandbox is the only wall around a
build](https://nixidae.org/nixkube/architecture/trust.html). A build that gets out is root on the node:

- On a control-plane node, that is the whole cluster: etcd's data, with each Secret in it, and the keys that sign certificates and
  service account tokens.
- On each node: the store of the host, so also the programs that the host runs next, the disks, the other pods, and the key with which
  the builder reaches central.

| wall | what it does |
| --- | --- |
| user namespace, with ids of its own for each build | root in the sandbox is nobody on the node, and no other build that uses the host's pool has the same ids |
| mount namespace with a new root | the build sees its inputs, its work directory and a few devices |
| process, IPC and host name namespaces, a `/proc` of its own (`require_own_proc`) | the build does not see the builder, which holds the key |
| network namespace | no network. A fixed-output build has the network of the builder's pod |
| `no_new_privs` | no program gives the build more rights |

The filter on system calls is no wall. It refuses a few calls that Nix refuses, and lets all others through. A privileged container has no
filter of the container runtime either. So a fault in the kernel that a process in a user namespace can use is a way out. The kernel is not the whole
risk: pynixd prepares the sandbox and takes the outputs as root, in directories that a build could write, so a fault there is a way out too.

**No build runs outside the sandbox.** Central and each builder start with `enforce_sandbox` on. Central refuses a derivation with `__noChroot`
before it chooses a builder, and a client's `sandbox = false` has no effect. nixkube refuses to render a manifest that turns it off beside such a builder.

**Less than privileged would gain little.** The builder writes the host's store as root, and the host runs what is in that store. That is so with any
set of capabilities. What does help:

- A builder with a store of its own, nixkube's default: no privilege, and each path twice on the node's disk.
- A virtual machine for each build that nobody trusts (`build_vm`).
- Builds of strangers on other machines than the control plane. **Nothing in nixkube keeps this rule**: it does not know whose code a build is. An operator who
  builds such code keeps the node builders off the control plane, or sends those builds to another cluster.
- No `kvm` on control-plane nodes. The device opens more of the kernel to a build that asks for it. `hostStore.kvm` is one switch for all nodes now.

## What the builder gets of the node

The rule: the builder gets a right on the node only where builds would harm other work without it, and a test shows the harm.

| It gets | Without it |
| --- | --- |
| its own cgroup, writable | builds have no common limit |
| the memory limit and use of all pods, to read | the pods reach their common limit while the node has memory free, and the kernel can end the whole builder |
| `memory.reclaim` of all pods, to write | builds that take memory had 24 to 475 MiB of an idle service swapped out, in each of eight runs. With it, nothing |
| `vm.swappiness` and `lru_gen/enabled`, to write | a build that writes files has up to 743 MiB of other work swapped out |

It does not get these:

- **The node's cgroup tree, to read.** It would let pynixd walk down from the root and choose where to ask for page cache. The
  walk is no better than the fixed choice, `kubepods.slice`:
    - A request there does not count the protection of that cgroup itself, keeps to the protection of each pod, and takes
      nothing from the node's services. That is so whatever the kubelet sets.
    - The walk follows `memory.min`. With `memory.low`, or a `memory.min` that covers nine tenths, it stays at the root, and the
      node's services still lose the most (measured with two cgroups).
    - The kubelet's `memory.min` is a sum of requests, so the answer changes as pods come and go.
    - The writable file has to be mounted besides, and the builder would see the use of every pod.

  To reverse this: a limit on the builder's own pod that pynixd must see. Then mount the three files of that pod, as for all pods.
- **The node's cgroup tree, to write.** Root in the container could then freeze or end each pod and the kubelet. The delegation of a
  cgroup does not protect the cgroups outside it. The builder on the host's store is privileged for other reasons and sees
  the tree, so there pynixd uses it for one thing: the cgroup of its builds in a unit that the node's administrator delegates.
- **`privileged`.** It does not help on each node that refuses user namespaces: pynixd's sandbox makes one as root too, and with
  `user.max_user_namespaces` at 0 the kernel refuses root as well. It needs a sandbox without a user namespace, a second DaemonSet
  and tests of its own, and a build that escapes would be root on the node. On such nodes, a build pod whose sandbox the
  container runtime makes needs no privilege (`nixkube.buildPods.runner`, experimental). To reverse this: nodes for builds alone, that refuse user namespaces,
  with builds that such a pod cannot run.
- **`hostUsers: false`.** The builder does not need it. It needs that a process in the container can make a user namespace, which is
  another thing.

On a machine without Kubernetes, pynixd asks at the root of the cgroups. An administrator who protects a slice with `MemoryMin=` or
`MemoryLow=` names that slice in `pressure.others_cgroup`. pynixd does not search for it, for the reasons above.

## The questions of the brief

- **Where is `/build`?** On the pod's own volume on disk. Kubernetes counts an `emptyDir` as ephemeral storage, by a scan
  each minute, and never counts a `hostPath` or a CSI volume. nixkube's builder has its store and `/build` in a CSI volume. tmpfs is memory of the build's cgroup and cannot be reclaimed without
  swap: it takes from the same room as the build. The table has both. pynixd deletes the directory after a kill,
  because it, and not the build, owns it.
- **A hard limit on disk.** None of the options has one per build. The kubelet evicts a pod that passes its limit, with
  all of its builds. pynixd stops placement on a store that is nearly full. A project quota on XFS or ext4 could bound one
  build, and nobody has built that.
- **Sandbox and features.** D's sandbox is pynixd's own, the same as in a build pod. A fixed-output build has network in D, and
  not in a build pod without a runner. `kvm` needs a device in the pod. `uid-range`, `recursive-nix` and the like are
  settings of the builder, so a long-lived builder can offer them and a runner pod cannot.
- **Architectures.** The DaemonSet runs on each node, so each node's architecture is there. Build pods select it.
- **An update with a build running** (nixidae/nixidae#1519). The new pod starts beside the old one. The old builder says that it
  leaves, gets no new build, and ends when central has its last output. Until then the new pod asks the scheduler for what both hold. The kernel kills what is below a pod's cgroup when the pod
  ends, so no build can outlive its pod without this.
- **A build that is interrupted** goes back to central's queue. A lost pod counts as no failure of the build.
- **What an operator sees.** `kubectl top pod` shows the memory of a node's builds, and the placeholder's request shows it to the
  scheduler. One build is not an object in Kubernetes. Central's `pynixd state` and its metrics name each one.
- **Quotas and priorities.** A ResourceQuota on the namespace counts the placeholder pods. Kueue can queue build pods, and sees
  nothing inside a DaemonSet.
- **Clusters that forbid privileged DaemonSets.** nixkube itself needs one, for CSI and NRI. The builder does not.

## Ruled out without a run

| Way | Why |
| --- | --- |
| Dynamic Resource Allocation, a "build slot" device | A claim is used through a pod, so it serves build pods, not builds in a DaemonSet. It does not take memory from what the scheduler offers other pods: the feature for that (`DRANodeAllocatableResources`) is alpha and off in 1.37. |
| NodeResourceTopology | It is for NUMA placement. It needs a scheduler plugin and a CRD on each cluster, and stock schedulers do not read it. |
| A custom resource for each build | It is a second queue beside central's, with an API write per build. Half of the builds on a production-like cluster take less than 4 s. |
| Pod-level resources for each build | They bound a pod. A build in a DaemonSet needs a bound inside one. For a build pod they change nothing: it has one container that builds. |
| The builder resizes its own pod | Measured, and it lost: an ordinary pod preempted the builder, with all of its builds. |
| `memory.high` | Measured above: a build with nothing to reclaim hangs. |
| systemd-oomd | It is the host's, so a pod cannot rely on it. It did nothing in the incident: by default it waits for 60 % pressure over 30 s. |
| The node's `nix-daemon` | Nix sets no memory limit on a build. pynixd in the same place is option F. |
| Kata, Firecracker | A pod in a virtual machine costs a pod's start and a VM's start. The microVM for each build (G) costs only the second. |

What others do is in [prior art](../research/kubernetes-builds-prior-art.md). Systems with builds of minutes use a pod for each
one. Systems with builds of seconds use long-lived workers. Nobody we read uses a DaemonSet.

## Recommendation

**One unprivileged builder on every node, as a DaemonSet of its own, with a moved memory limit and a placeholder pod. Build
pods stay as the last resort, for a build that outgrew its node or that no node builder can build.** nixkube has it as
`nixkube.nodeBuilders`.

Why it wins:

- **Speed.** A small build begins after 0.2 to 0.3 s, against 3 to 4 s in a build pod. 500 of them take 39 to 58 s, against 400 to 528 s. On a production-like
  cluster half of all builds take less than 4 s, so for them a pod costs as much as the build.
- **Memory.** Builds use what the node has free, no operator guesses a number, and other pods do not notice. A build that eats memory ends alone.
- **The inputs stay.** The second build with a large input starts at once on that node.
- **No privilege** with a store of its own, nixkube's default, and an update that waits for running builds.

Why the others lose:

- **Build pods for everything (A)** cost 3 to 4 s for each build, and a node starts about one each second. Without a limit, one of them starves the
  node. With a limit, somebody has to guess it. A guess that is too low does not end the build at once: GNU hello in a pod of
  160 MiB read its compiler from disk for 160 s before the kernel ended it. In 320 MiB it took 20 s.
- **Waiting pods (`warm`)** save most of the 3 s, once. Then the pool is empty, and it fills at the same one pod each second.
- **One long-lived pod (B)** is D without the nodes: one place for all builds, a size that somebody guesses, and an empty store after each start.
- **Builds in the node pod (C)** share a pod with the CSI driver and NRI. The kubelet does not evict that pod, so other pods pay for its builds. An
  update of nixkube waits for builds, or ends them.
- **The eviction order** speaks against C too: with builds in a critical pod, the kubelet evicts other pods and never that one (the table above).
- **The host (F)** measures the same as D. It needs a service on each node, and Kubernetes neither updates it nor sees what it uses.
- **A virtual machine for each build (G)** costs 5 to 9 s. It is worth that only for a build that nobody trusts.

## The way there

Each step works alone, and each can be the last one. The next begins when the one before was read live. The last column is how sg1 does it.

| | step | on sg1 |
| --- | --- | --- |
| 1 | The fix of nixidae/nixidae#2376 in central and in each builder, and bounds for the Jobs ([above](#how-many-builds-a-builder-job-runs)) | two builds in a Job, 4 GiB requested, 40 GiB limit. Then measure one day again |
| 2 | `nixkube.nodeBuilders` on some nodes, with `lastResort` and `limitMemory` of `nixkube.buildPods` `false` and the Jobs on | now, on one node |
| 3 | `limitMemory` on, with `memoryBytes` at the largest request that a node can take. Then one list for the features of a pod, and central's rules for lost builders and for waits | read first how much memory each node has unrequested. Then `systemFeatures`: `ca-derivations`, `big-parallel`, `benchmark`, `nixos-test` |
| 4 | Node builders on all nodes, first with one build at a time (the node's label `max-builds`), then up to the node's cores | first ARM, because only a Job takes its fixed outputs. Then the other x86 nodes, one at a time. Each needs a cgroup for builds and the priority of the disk first, and ids for builds that the host's Nix does not use (nixidae/nixidae#2387) |
| 5 | `lastResort` at its default (`true`) | - |
| 6 | No Jobs: `builder-min` and `builder-max` 0, their default with node builders | after one day of step 5 with no more waiting than before |
| 7 | `BuilderManager` goes from nixkube, when no cluster sets `builder-max` | - |

Before step 6, compare in `pynixd state` what the Jobs offer with what the node builders offer, for each system: every feature and every
other system, such as `i686-linux`. A build that nobody offers for fails at once after the step.

`limitMemory` comes before the new features: a pod without a limit that takes a large build starves its node ([measured](#sharing-a-node-measured)).
With it, the limit is also the request. A pod that no node has room for waits 1,800 s, and the build then gets a pod of the template's size and fails there.

The PodTemplate `nixkube-builder` stays after step 7: the DaemonSet is made from it, with its memory limit, its CPU request and the Jobs' build settings. What
was meant for a Job, such as sg1's 40 GiB and two builds, must not reach the node builder.

Two more steps are for clusters that want them:

- **Offer big features on build pods alone**, with `nixkube.buildPods.mandatoryFeatures`, for example `big-parallel`.
- **Give untrusted builds a VM** (`build_vm`) on the nodes that have `/dev/kvm`.

To go back from a step, set its options back. Central then starts Jobs or build pods, as before. Central's rules of step 3 have no option, and step 7 removes code:
there the way back is the older release.

## The paths of the templates

A pod template names store paths: pynixd, its configuration, the sandbox's Python. Each build gives them to the pod in its farm, so central
needs them for as long as it runs. Only some are in the closure of central's own environment. The configuration file is not, and a
collection deleted it. Each build pod then failed until a restart (nixidae/nixidae#2514).

At its start central fetches what its templates name, and refuses to start without one of them. From that moment it also holds
them, as an open session holds the paths that its client named (`pynixd_store/asked.py`). Every collection keeps those: of a client, of
`min-free`, by age, and for a full disk. The hold ends with the process. The next start fetches what went in between.

exists: `AskedPaths.note`, which `PynixdGCRoot` uses too. Not a link under `gcroots`: a path of an old template would stay until somebody removes its link.

## Unknowns

- **More than one node.** The tests have one or two nodes. How central spreads 500 builds over ten builders is not measured.
- **The kubelet's threshold.** The floor must be above `evictionHard`'s `memory.available`, or the kubelet evicts the builder before the floor ends
  a build. The default is 100 MiB. The kubelet also counts active page cache as used, so leave a gap.
- **A build just under its pod's limit.** It reads its own files from disk again and again, and the kernel does not end it for minutes. The
  headroom of 25 % avoids that for builds with a history. pynixd does not watch for it.
- **Large nodes.** The floor is a fixed amount. 2 GiB covers a pod that grows by 4 GiB/s between two samples. A node with
  faster work needs more.
- **How much of the free memory builds reach.** Beside the pod that grows and shrinks, they held 36 to 42 % of it. No second build starts with less than
  2 GiB to spare (twice `pressure.min_available_memory_mb`), and on a small node that is most of it. On a large node it is little.
- **Build pods beside pods that use more than they asked for.** A build pod that Kubernetes admits can still take memory that another pod
  uses. That is so for every pod, and the reason why few builds should go there.
- **Which build ends.** The kernel takes the largest one, and that can be the one that ran for an hour. pynixd could end the
  youngest one first.
- **A new pod starts with an empty store.** After an update, the first build on each node waits for its inputs. A store that
  stays on the node would avoid this, and would need a `hostPath`.
- **A build that grows during an update.** The new builder asks for what the old one asked when it took over. When a build on the old one
  grows after that, the request misses the growth until the old pod is gone. The memory floor still holds.
- **The API server.** The placeholder costs one write per 512 MiB step on each node. That is not measured on a large cluster.
- **Disk.** No option bounds the disk of one build.

## Run it again

```sh
cd pynixd
nix run --file . internal.tests.memory-floor.driver -- --out "$PWD/out-floor"
for phases in latency reserve memory,share,evict; do
  PYNIXD_K8S_BUILDERS_PHASES=$phases \
    nix run --impure --file . internal.tests.kubernetes-builders.driver -- --out "$PWD/out-$phases" --offline
done
cd ../nixkube
NIXKUBE_UML_PHASES=cluster,deploy,nodebuilders \
  nix run --impure --file . internal.umlMatrix.qemu-containerd-nodebuilders.driver -- --out "$PWD/out-nixkube"
```

Each phase writes its rows to `artifacts/` below the `--out` directory, and prints them as `[test] {...}`.

Without `PYNIXD_K8S_BUILDERS_PHASES` one run has all phases. The numbers here are from runs of a part. `PYNIXD_K8S_BUILDERS_BUILD_MB=1024`
gives the hard case of `share`, where the phase can fail because builds still wait.

| Table | Phase | Measured on |
| --- | --- | --- |
| The memory of a build | `internal.tests.memory-floor` | bb770379 |
| Speed | `latency` | 4012d358 |
| Scheduler | `reserve` | bd33a148 |
| A build that eats memory | `memory` | cee7614b; the row `vm` with the longer time limit of 9336a6a4 |
| Sharing a node | `share` | cee7614b; the hard case on bd33a148 |
| Whom the kubelet evicts | `evict` | cee7614b |
| nixkube's form of D and E | `nodebuilders` | 17f0401a |

Three runs of `nodebuilders`, on 3a6fdfca, cee7614b and 17f0401a, passed (verdict 0). A small build took 0.4 to 1.5 s from the request to central's
store. The build that eats memory ended after 42 to 74 s, first on the node builder, then in one build pod at its limit. The lowest free memory
was 900 to 926 MiB, and no pod was hurt. A build whose builder was replaced under it began once and passed, and the placeholder asked for its
memory all the time (513 MiB). Before 17f0401a that request fell to 1 MiB when the new builder started.
