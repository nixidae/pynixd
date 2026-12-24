# Where Nix builds run in Kubernetes

Status: DRAFT, 2026-12-24. nixidae/nixidae#1544. Numbers marked TODO are not measured yet.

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

| | Option | In the test | Verdict |
| --- | --- | --- | --- |
| A | One pod for each build | `pod`; `podhost` is the same without CNI | Keep, for builds that do not fit elsewhere |
| A | Pods that wait for a build | `warm` | No: single use, and each starts with an empty store |
| B | One long-lived pod that a pool starts | `pool` | No: as fast as D, but one place for all builds, and its size is a guess |
| C | Builds in nixkube's node pod | `node` | No: the kubelet evicts other pods for its builds |
| **D** | **A DaemonSet of its own** | `ds`; `dstmp` has `/build` on tmpfs | **Yes** |
| **E** | **D for all builds, A for those that D cannot hold** | nixkube's phase `nodebuilders` | **The recommendation** |
| F | pynixd in a systemd unit of the node | `host` | No: as fast as D, but Kubernetes does not know it |
| G | A microVM for each build | `vm` | An addition to D, for builds that nobody trusts |

### Speed

Seconds, medians. "Begins" is from the client's request to the first instruction of the build. The other columns are from the
request to the last output in central's store. The host's load was 18 to 353, so differences below a second say nothing.

| | one small build begins (p95) | 50 small builds, all done | 500 small builds, all done | a build with a large input (the first one) | GNU hello |
| --- | --- | --- | --- | --- | --- |
| `host` (F) | 0.19 (0.21) | 4.1 | 71.3 | 0.57 (25.1) | 18.3 |
| **`ds` (D)** | **0.18 (0.21)** | **3.5** | **41.2** | 0.34 (filled before) | 20.1 |
| `dstmp`, `/build` on tmpfs | 0.15 (0.52) | 3.9 | 35.9 | 0.38 (filled before) | 18.2 |
| `pool` (B) | 0.14 (0.20) | 5.1 | 38.8 | 0.47 (12.2) | 20.1 |
| `warm` (A) | 0.54 (0.94) | fails, nixidae/nixidae#2170 | - | 11.0 each time | 24.8 |
| `vm`, on D (G) | not comparable | - | - | TODO | TODO |
| `podhost`, no CNI (A) | 3.11 (3.75) | 48.0 | 449 | 3.7 | 22.6 |
| `pod` (A) | 3.20 (4.43) | 55.7 | 511 | 3.8 | 24.5 |

- A build pod costs 3 s before each build. 50 builds at once take 16 times as long as in the DaemonSet, and 500 take 12 times
  as long: one node starts about one pod each second. CNI is a small part of that.
- A microVM for each build costs more than a pod for each build: 5.5 s from the request to the output of one small build, against
  3.6 s in a pod and 0.2 s in the DaemonSet. The guest ran the VM in a VM, so hardware is faster. When 50 of them met the memory floor of a 7 GiB node, 7 were killed.
- For a build of 20 s, all options are within the noise of each other.
- **`/build` does not need tmpfs.** It gains nothing for small builds, and 2 s of 20 for a compile, which is inside the spread of the
  rounds (17.4 to 20.2 against 16.9 to 21.2).
- A builder with an empty store waits once for a large input: 12 s in `pool`, 25 s in `host`. The stores of `ds` and `dstmp` had the
  inputs before the test, so their first build does not show this. In nixkube, the first build on a new builder pod pays it.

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

- **As much as possible.** No number says how much memory builds get. An empty node gives them everything above the floor,
  and a full node nothing.
- **Other work first.** When another pod grows, free memory falls and so does the limit. The builds give up their page
  cache first, then one build ends.
- **Free means free or page cache.** Builds can push the page cache of other pods out. The maintainer accepts this.
- **CPU.** Builds use every idle core. When cores are short, the kernel shares them by CPU request, and all builds of a node
  together count as the builder pod's one request, 250m.

Three limits have to hold together. Each was missing in a run, and the node paid for it:

- **The node's memory.** Builds keep `memory_floor_mb` of it free.
- **The limit of all pods.** The kubelet gives pods the node's memory less what it reserves for the system. A container without
  privilege does not see that limit. On a node that reserves 10 GiB, the host still has memory free when the pods meet their limit, and
  there the kernel takes the builder's whole container. nixkube's NRI plugin shows the builder three files with these numbers
  (`shared_cgroup`), and the floor stays free below this limit too.
- **The build pods.** Central gives a build that the DaemonSet ended to a build pod. Without a limit, that pod did what the DaemonSet
  had prevented: the limit of all pods killed containers of other pods, and the kubelet evicted one. With `limit_memory` a
  build pod's request is its limit, so it holds what the scheduler gave it. A killed build gets a pod of twice the size, and at the
  largest size it fails.

TODO: the numbers of phase `share`.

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

## The questions of the brief

- **Where is `/build`?** On the pod's own volume on disk. Kubernetes counts an `emptyDir` as ephemeral storage, by a scan
  each minute, and never counts a `hostPath`. tmpfs is memory of the build's cgroup and cannot be reclaimed without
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
  leaves, gets no new build, and ends when central has its last output. The kernel kills what is below a pod's cgroup when the pod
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
pods stay for what does not fit.** nixkube has it as `nixkube.nodeBuilders`.

TODO: reasons with numbers.

## The way there

Each step works alone, and each can be the last one.

1. **Set `pressure.memory_floor_mb` where builds run today**: a node's pynixd, or the builder Jobs. One build then ends in
   place of the node. It needs a delegated cgroup.
2. **Turn on `nixkube.nodeBuilders` for some nodes.** Build pods stay on. Central prefers the store where a build costs less, so
   small builds move by themselves.
3. **Turn it on for all nodes.** The builder Jobs go away (`builder-max` is 0).
4. **Offer big features on build pods alone**, with `nixkube.buildPods.mandatoryFeatures`, for example `big-parallel`.
5. **Give untrusted builds a VM** (`build_vm`) on the nodes that have `/dev/kvm`.

To go back, turn the option off. Central then starts build pods, as before.

## Unknowns

- **More than one node.** The tests have one or two nodes. How central spreads 500 builds over ten builders is not measured.
- **Large nodes.** The floor is a fixed amount. 2 GiB covers a pod that grows by 4 GiB/s between two samples. A node with
  faster work needs more.
- **Which build ends.** The kernel takes the largest one, and that can be the one that ran for an hour. pynixd could end the
  youngest one first.
- **A new pod starts with an empty store.** After an update, the first build on each node waits for its inputs. A store that
  stays on the node would avoid this, and would need a `hostPath`.
- **The API server.** The placeholder costs one write per 512 MiB step on each node. That is not measured on a large cluster.
- **Disk.** No option bounds the disk of one build.

## Run it again

```sh
cd pynixd
nix run --file . internal.tests.memory-floor.driver -- --out "$PWD/out-floor"
nix run --file . internal.tests.kubernetes-builders.driver -- --out "$PWD/out-builders" --offline
cd ../nixkube
NIXKUBE_UML_PHASES=cluster,deploy,nodebuilders \
  nix run --impure --file . internal.umlMatrix.qemu-containerd-nodebuilders.driver -- --out "$PWD/out-nixkube"
```

Each phase writes its rows to `artifacts/` below the `--out` directory, and prints them as `[test] {...}`.

| Table | Phase |
| --- | --- |
| The memory of a build | `internal.tests.memory-floor` |
| Speed | `latency` |
| Scheduler | `reserve` |
| A build that eats memory | `memory` |
| Sharing a node | `share` |
| Whom the kubelet evicts | `evict` |
