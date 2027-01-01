# What a running build reserves

Status: built 2027-01-01 (nixidae/nixidae#2516), after two reviews of the design. What it wins is measured next.

## The problem

Placement gives a build the most cores whose expected peak fits the room of the store (`choose_cores`), and the build keeps
them until it ends. The room is the memory that the store reports as available, less what its running builds reserve.

Three things made that room too small, or its effect too large:

1. **A running build counted twice.** What it holds is missing from the available memory already, and its whole peak
   went off too.
2. **A finished build still counted.** While its outputs are on their way here its worker lives, so its peak stayed reserved.
3. **With no room, a build got 1 core, also when that saved nothing.** `domicile-binaries` is expected at 7.49 GiB on 1 core and at
   7.50 on 16. It ran on 1, for 2,928 s in place of 474.

| measured | |
| --- | --- |
| a rented machine, 768 GB and 384 threads, 2027-01-01 | a build of Chromium got 17 cores. Of the 766 GB reserved, 534 were for a build that only sent its outputs |
| dynhetz, 62 GiB and 16 cores, 14 days to 2027-01-01 | 650 builds with fewer than 16 cores took at least 5 s longer than the median of the same build at 16: 16.4 hours in all, 14.7 of them at 1 core |
| a replay of 405 of them with the memory that was free | the room was below zero for 253. Without any reservation, none would have had fewer than 5 cores |

The 16.4 hours are not all lost to this. The history keeps 20 rows for each build and store, some medians rest on one build, and load makes
a build slower too: of those with all 16 cores, 7 % were 5 s over their median.

## The rules

> A running build reserves what it may still grow by: its expected peak less what it holds now, and never less than nothing.
> A build that only sends its outputs reserves nothing.

> A build gets each core that raises its expected peak by no more than 256 MiB in all over its peak on 1 core, whatever the room.

- **The two figures come from one sample.** What each build holds travels with the available memory, in the same
  `SystemHealth`.
- **A build that the sample does not name reserves its whole peak.** That is a build that started after the sample, one on an
  older pynixd, one on a Nix daemon, and one without a cgroup.
- **What a build holds** is its cgroup's memory less what the kernel takes back without swap: page cache and a part of the slab
  (`reclaimable_bytes`). `cgroup_memory` counts the same way, and the available memory counts that part as free. For a build in a VM it is the
  memory of the host, and so is the peak in its history.
- **The builds have the name of their derivation with its hash** there (`QueuedBuild.sample_name`).
- **The second rule stays inside the other limits**: the cores of the store and of the client, those after a kill, and the memory limit that a
  rule gives the build.

Of 282 slow builds in the replay, with 70 % of what a build holds counted as no page cache:

| | still at 1 core | won, at best | most memory in use over today's |
| --- | --- | --- | --- |
| the first rule | 168 | 2.2 of 4.2 h | 11.5 GiB |
| **both** | **3** | **3.7** | **11.1 GiB** |
| both, with 1 GiB in place of 256 MiB | 1 | 3.8 | 20.2 GiB, and 8 GiB more than the host has in one burst |

## The design

`read_watch.used_by` reads what each running build holds, every two seconds, on the machine that builds. `SystemHealth.held` carries it.
`sample_builds` answers both, `held` and `stuck`, from one read.

`reserved_memory(builds, stores)` is the first rule. All that reads its answer follows: `fit_memory`, `choose_cores`, `prefer_room`, `takes_after_kill` and
`has_roomier_store`. A build that the pass itself places reserves its whole peak. The lane for small builds and the small builds in
`fit_memory` read no reservations.

`FREE_CORES_BYTES` in `choose_cores` is the second.

## Each case

| | What happens |
| --- | --- |
| a neighbour that just started | nearly its whole peak is reserved |
| a neighbour at its peak | what is left reserved is its page cache: the peak in the history has that in it, and what it holds has not. The error is on the safe side |
| a neighbour past its peak | what it gave back is reserved again until it ends. 31 of 61 large builds on rented machines fell under half of their peak and came back to 90 % of it |
| a neighbour over its expected peak | it reserves nothing. What it holds is missing from the available memory, and nothing says how much more it needs |
| a neighbour sends its outputs | nothing is reserved |
| a neighbour's builder has ended, and its outputs are scanned and registered | the sample does not name it, so its whole peak is reserved. See below |
| a neighbour ended less than two seconds ago | the sample still misses its memory, so the room is too small. 17 of the 650 builds started within 3 s of the end of one over 4 GiB |
| a build is tried again after a kill, or has no history | `has_roomier_store` and `prefer_room` add what they want for it on top, for some minutes at most. That counts it twice, on the safe side |
| a build that others squeezed out waits for room | it finds it sooner than before, as the room is larger. Each kill beside others doubles what it asks for |
| the monitor fails | the last sample counts, both figures of it. A builder whose stream is silent takes no build |
| two pynixd use one builder | each counts its own builds. What the other's hold is missing from the available memory, and what they may grow by is not known |
| a page is in swap | it is missing from what the build holds, so it is reserved again |
| a build grows between the two reads of a sample | the room is too large by that growth. The reads are milliseconds apart while the disk answers |

## The risk

The double count was a margin that nobody chose. More memory is in use without it, and a median peak is too low for half of the
builds. On dynhetz one build in ten over 2 GiB passed its median by 26 %, one in a hundred by 135 %.

**What holds depends on the host.**

| | with `memory_floor_mb` | without it: dynhetz, and the machines that the installer sets up |
| --- | --- | --- |
| too many builds grow together | the kernel ends a build, and it starts again with more room | the host swaps. Without swap the whole machine runs out |
| which one ends | the one that holds most, so maybe an old large one and not the newcomer | as the kernel chooses, and the build fails or tries again on half the cores |

So "no build ended for memory in 14 days" says nothing for dynhetz: it has 96 GiB of swap, and swaps out 50 to 100 MiB/s when less than 16 GiB are
available. The replay went under 4 GiB for three and a half minutes in 5.8 days, and the host itself never did.

**What is looked at after the switch:** the swap-out and the least available memory of the host, the memory stall of the builds (`memoryStallUs`), and the
kills. If they rise more than the time saved is worth, `ranking.memory_headroom_bytes` is the setting for it.

## Upgrade

`held` has an empty default, as `stuck` has. With an older pynixd on either side a build reserves its whole peak. No table, setting or operation changes.

## Later, or refused

| | why |
| --- | --- |
| A build waits for a neighbour that ends soon, in place of a start with few cores | **later, with a case.** With these rules the second of two builds of Chromium gets about 170 of 384 cores, and after the end of the first all of them |
| The history of a build with a saved tree apart from one from nothing | **later.** An edit holds 7 GB and is expected at 232. Beside it a build of Chromium still gets all cores of the machine above. To know at placement whether the tree exists needs a design of its own |
| A build whose builder has ended reserves nothing | **later.** The sample has to say that it ended. For builds over 4 GiB the time outside the samples is 0.7 s in the median and 33 s for one in ten, and the history does not say whether it is before or after the builder |
| The peak without page cache in the history | **later.** It would take the last part of the double count away |
| A build that reached its peak reserves nothing more | refused: half of the large ones come back to it |
| A sample at each end of a build | refused: 5 % of the lost time at most |
| At least N cores, whatever the room | refused: with a large cost for each core it ignores what was measured. The second rule does not |
| More cores for a build that runs | `NIX_BUILD_CORES` is in its environment since its start |
| The sum of what all builds hold, in place of each | refused: one build over its peak would hide what another may still grow by |

## Tests

`tests/unit/test_reserved_memory.py` holds both rules, and plays two builds on a virtual clock: beside one that has its memory, and beside one that
still grows. `test_read_watch.py` and `test_peer_health_stream.py` hold the way of the figure, and `tests/functional/test_stuck_builds_here.py` that
a build that really runs is named as the scheduler names it. Each condition has a planted fault that one of them finds.
