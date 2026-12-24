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

TODO: the table of `internal.tests.kubernetes-builders`.
