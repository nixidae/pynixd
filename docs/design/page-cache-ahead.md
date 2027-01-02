# Page cache gives way in time

Status: built. nixidae/nixidae#2522.

pynixd keeps `memory_floor_mb` of a machine free of page cache while builds run, so that the kernel need not make room by
itself ([Kubernetes builds](kubernetes-builds.md), "Swap" and "Page cache in use is not free"). When the pages that it took are
read back, it pauses for 1 to 64 s. In such a pause the floor was lost: a build went on growing, and free memory ended
although gigabytes of page cache were there that nobody used.

exists: `Cache` and `Ahead` in `pynixd_store/builder/memory_floor.py`, `Server` in `pynixd_store/builder/machine_memory.py`. This
changes `Cache` and adds no second mechanism.

## Measured before

`internal.tests.free-ahead`: a guest of 10 GiB, a floor of 2500 MiB, and a build that grows by 200 MiB/s for 26 to 30 s beside up to 7 GB
of page cache that nobody reads again. One run of each case, two of the services alone.

| beside the build | lowest free memory | lowest `MemAvailable` | pauses |
| --- | --- | --- | --- |
| nothing | 2406 MiB | 3083 MiB | none |
| a pod that reads 1.5 GB again and again | 1622 | 2655 | 1, 2 s |
| 30 pods that read a program of 50 MiB every 3 s | 1530 and 1154 | 2444 and 2501 | 1 s; 1, 2 s |
| the same, and a pod that reads new data | 841 | 2505 | 1, 2 s |
| a pod that reads 1.5 GB again and again below its own limit of 512 MiB | 120 | 3192 | 1, 2, 4, 8 s |
| the same, and a pod that reads new data | 114 | 3163 | 1 to 16 s |

Three things went wrong:

1. **A pause stopped everything.** What a build took meanwhile came out of the floor.
2. **After a pause came one request, and then the same time again** to watch what comes back. That is at most 512 MiB for two
   pauses: 64 MiB/s at 4 s.
3. **Pages came back that pynixd did not take.** `workingset_refault_file` of all pods counts each page that any of them
   reads again. A pod at its own `memory.max` loses pages and reads them all the time.

And one that this does not change: the kernel takes from all pods in proportion. The 30 pods read back 1.1 to 2.1 GB, while 7 GB
lay unused in another pod.

## The change: in a pause, what other memory grew by still goes

`MemAvailable` counts page cache as free. Pages that are read back do not lower it, and memory that a build takes does.

At the start of a pause, and of the watch after it, `Cache` notes `MemAvailable` and `MemFree`. Until the next start it takes at
most the smallest of these, and `BITE` in one request:

- what is missing of the floor;
- what `MemAvailable` is below the noted one, less what it took since;
- what `MemFree` is below the noted one. A build that has memory in place of its own page cache lowers `MemAvailable` alone,
  and takes nothing from the floor. That part is then off for good. Else a later loss of free memory to page cache in use would be
  paid with it.

What it takes counts for the next look at what comes back. A request that failed takes nothing off, and the next one comes a second later.

**What it costs.** Each pause begins a new count. So builds that grow and shrink all the time make pods read back more than before. In a
simulation with all page cache in use, read every 3 s, and builds that go up and down by 2 GiB every 30 s, that was 71 GB in an hour
instead of 16 GB, 20 MB/s. That simulation had no limit by `MemFree`. Before the pause existed it was 1.5 GB/s (nixidae/nixidae#2276).

It also takes page cache before the kernel would: the kernel acts near the end of free memory, and this acts at the floor. That is
what the floor is for.

## Left open: pages that come back and that pynixd did not take

A pod at its own limit still starts pauses. The change above makes up for the build in them, and not for a pod that reads new data meanwhile:
beside the two of them, the floor is still lost.

Tried, and taken out again: since Linux 6.15 a cgroup's `memory.stat` tells what a process had to free before it got memory, as at a limit
(`pgsteal_direct`), from what was taken on request. Less that number, what came back caused no pause beside such a pod, and the floor held
(2126 and 2334 MiB, two runs). But the numbers are of all pods together. On a real node, one database at its limit read so much new data that it lost far more
than it read again. That surplus was larger than all that the pods without a limit ever read back. So the difference would have hidden every other
pod, with no pause at all, and the hour of reads of nixidae/nixidae#2276 could come back.

What could do it: the same difference for each pod by itself, and never below zero. It needs the `memory.stat` of each pod, to read.

## Visible

`memory_floor_missed`, a warning, at most once a minute, when half of the floor is gone for 5 s: what is missing, what is available, what
was taken, and the pause. At the start of a build it is often gone for a moment, as nothing is asked without builds. Before, a pause went to the developer's trace alone, and the log of a machine did not tell whether anything was asked.

## Refused

- **Learn how much comes back while nothing is asked, and take it off.** That quiet time does not come on a machine that
  builds all day, and a rate from before hides real harm.
- **Ask pod by pod, the one with the most unused page cache first.** It would also spare the 30 pods. It needs the cgroup tree of the
  pods, writable: pods come and go, and a container gets its mounts once. The program that frees runs no builds, so the reason of
  "What the builder gets of the node" does not hold for it as it stands. But it has one file of the node for this now, and with the tree
  an error in it could freeze or end any pod. It is the next step if services still lose their programs.
- **No pause below half of the floor.** On a machine where all page cache is in use, free memory then stays at that half, and pages go
  to and fro all the time.
- **Shorter pauses.** The pods of nixidae/nixidae#2408 read every few seconds, and only a long pause finds them.
- **Free the expected peak of a build before it starts.** It meets the same pause, and expectations are often far off.

## Checked by

- `internal.tests.free-ahead`: beside each kind of work 1000 MiB of the 2500 stay free, and the build is not ended. Half of the
  floor would be too near to what one case reaches. Not held to it: a pod at
  its own limit beside one that reads new data (see "Left open").
- `internal.tests.best-effort`, phase `memory`: pods that use 1000 MiB of page cache beside a build that grows read back less than 5000 MiB
  in 25 s.
- `tests/unit/test_memory_floor.py`, with a clock: growth is paid once, growth that comes and goes too, page cache that goes to and fro gives
  nothing, growth that took nothing from the floor, growth while a request is watched, and a request that fails.

## Measured with the change

Here the pause was already at 8 s when the build began to grow, as on a node that builds all day, and the first pages that came back made it
16 s. Two runs of each.

| beside the build | lowest free memory before | with the change |
| --- | --- | --- |
| 30 pods that read a program of 50 MiB every 3 s | 1184 and 1287 MiB | 1674 and 1568 MiB |
| the same, and a pod that reads new data | 683 and 624 | 1187 and 1209 |

The services read back 1.2 to 1.5 GB instead of 0.8 to 1.0 GB in the first row. So it is a part of the repair: the floor is not held, and they
still lose programs.

With short pauses, as in the first table, the 30 pods gain little or nothing: 1708 MiB alone, and 1256 MiB beside new data. A pod at its own limit
goes from 120 to 1862 MiB, and beside new data it stays at 120. One run of each.

## Not known

- How much a pod that reads new data costs in a long pause. Its pages lower free memory and not `MemAvailable`, so they still come out
  of the floor.
- How it does on a node with some hundred pods.
