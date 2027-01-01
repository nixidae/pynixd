# A build that gets nowhere for lack of memory

Status: built 2027-01-01 (nixidae/nixidae#2502, the second question), after a review of the design.

## The problem

`webkitgtk` ran for 25,881 s on a builder that gave all its builds a few GiB. It needed more. The kernel dropped the files of the build to make
room, and the build read them again at once. So it neither ended nor got on, for seven hours, until it met the limit with memory that
cannot be dropped. The next builder took 1,622 s, and it had been there from the start.

[](unseen-builds.md) makes this choice rarer: a build with no history goes to a store with more room, when one is free. This page is for the
build that is in this state already.

## The sign

**What the build read from the disk, against what the builds of its store could hold.** In each of three parts of ten minutes in a row, more than a third
of 50 times that memory, and more than a third of 100 GiB.

| | read in its worst 30 minutes |
| --- | --- |
| the 34 good builds on dynhetz of 30 minutes or longer with samples | at most 70 GiB |
| a build that does not fit | hundreds of times the limit in an hour |

- **Three parts, each of them.** A kernel build read 3,251 GiB in ten minutes and was done after 17.5. On a slower machine such a burst would
  fill one window of 30 minutes. And the newest part counts, so a build that gets on again is left alone.
- **At least 100 GiB.** With the 50 times alone, 1 GiB of memory would have ended 3 of the 34.
- **Pressure is refuted.** The disk answers fast, so each wait is short. Reproduced with a limit of 2 GiB: 30 times slower, and it waited for
  memory 1.4 % of the time.
- **What the builds could hold** is what they keep now and the kernel cannot drop, plus what they may still use (`SystemHealth.room`). It is the measure that
  placement uses for the other store. The limit of a cgroup is not: the tightest level can be one that other work fills, and without a limit it would
  be the whole memory of a host that other work uses. The mean over the part counts, as the memory floor moves it ten times a second.

34 builds are few. So a wrong answer has to cost little, and the next section makes it so.

## Who decides

| | |
| --- | --- |
| The builder ends the build, as the kernel does at the limit | **Refused.** It does not know of a better place. With none, the build would lose 30 minutes, wait ten, and come back to the same store, up to ten times (`MAX_SQUEEZES`). Or it would fail, where today it ends late |
| **The scheduler that placed it takes it back** | **Chosen.** It knows the other stores. It does so only while one of them has the room |

So the hard question has a short answer: **with no better store, the build runs on, as today.** It never waits for a machine that does not
exist, and no build fails by this rule. It is looked at again with each sample, so a store that gets free later takes it then.

## The design

**The builder watches** (`read_watch.py`). It has the cgroups, and a new attempt on fewer cores has a new one. Each sample of its health names the builds that show the sign now, with what they
read and what the builds could hold (`SystemHealth.stuck`). It goes to the scheduler every two seconds, as today. The local store makes its own in the same way.

**The scheduler takes one build back** (`Scheduler.look_at_the_stuck`), the one that read most, when all of this holds:

1. Another store would take it now (`Placer.has_roomier_store`). This asks the ranking itself, so reach, system, features, disk, silence and last resorts count as for a
   new build. The store has a free place, has not failed this build, and the client's own limits allow it.
   A pool that claims the build is asked too, as the pass that follows gives it to no other store then.
2. That store has twice what the builds could hold here free, or twice what the build held when memory ended it before, if that is more. It counts less what its running builds are expected to need. Beside other builds it is twice as much again for each time that this
   build was squeezed out, as placement asks.
3. No other build waits for memory now. It may take the same place.
4. The build did not leave this store for this reason before.
5. It is a normal build that does not prefer the local store, and no rule gives it a memory limit as small. Another machine would have that limit too.
6. No new process takes over. It takes each queued build before any ranking, and could put it back on this machine.

Then the build is queued again as after a kill for memory: placement wants that room for it, for ten minutes at most
(`takes_after_kill`). The store that it left ranks last from then on, as one that failed it does. Its clients read why:

```
pynixd: sg1-n2 has too little memory for this build: it read 412 GiB from the disk in 30 minutes, and builds can hold 4096 MiB there; building again on a store with more
```

**For 20 minutes no further build leaves that store.** Under one limit all of them read much, and what stays may fit now. After that time at least one whole part is from after the
first one left.

The metric `pynixd_builds_got_nowhere_total` counts these ends by store, and the log has them as `build_got_nowhere`. **Nothing is counted as a failure**, of the build or of the store.

## What exists

- `Scheduler.take_back`: ends the workers of a store and queues their builds again. This does the same for one build.
- `SystemHealth`, its stream to the scheduler, and `sample_listeners`.
- `ActiveBuilds`: the running builds of a store with their cgroups and derivations.
- `memory_floor.held`, `takes_after_kill`, `memory_room`, `most_growth`, `room_wanted_since`.
- `Cache` in `memory_floor.py` reads `workingset_refault_file`, for the page cache of other work. See under Refused.
- For a build that was not killed, nothing acts on its memory. Searched: refault, thrash, stall, `io_read`, `max-silent-time`.

## Each case

| The build | What happens |
| --- | --- |
| alone, and another store has the room | it moves |
| beside others under the same limit | the one that read most moves. The others are looked at after 20 minutes |
| no store has the room, or all are full | it runs on. Looked at with each sample |
| the store with room is taken by another build in the moment between | it waits for ten minutes at most, then any store may take it, the first one last. It does not leave that one again |
| the next store is too small as well | the same rule there. Each store at most once, so it ends |
| a pool could rent a machine with the room, or claims the build and has none | it runs on. Possible later |
| the store with room is a rented machine | only when no build runs there. Who shares one is settled only as a build is placed |
| it is done, and only its outputs are on their way | nothing: the builder does not name it, and a late sample meets `only_sends` |
| the builder is silent | its sample is empty, so nothing happens. The builder itself watches on |
| nobody looked for 20 minutes | the parts begin again |
| it was wrong: the build reads that much and gets on | it loses its time so far, once for each store, and goes to a machine with at least twice the memory |

A build that ends in the two seconds before its last sample can be ended by this, when the builder is local or the answer is late. It is built again then.

## Not covered

- **A slow disk.** With 16 GiB for builds the sign is 455 MiB/s for 30 minutes. A cloud disk does not reach that, and neither does a store whose builds give way to other
  work (`yield_disk_ms`). Such a build hangs as today. A lower number would take good builds for stuck ones.
- **Builds in a VM.** The guest drops and reads files below its own limit, and it has the same one on another store. They are left out (`ActiveBuild.in_vm`), and only what they hold counts for the others.
- **Build pods.** Each has its own limit, and no health sample of its own.
- **A store on ZFS, or a host with no `io` controller.** The kernel counts no reads for the cgroup there.
- **A Nix daemon** as builder. It names no builds.

In each of them it is as today.

## Upgrade

No table, setting or operation changes. `stuck` has an empty default. An older scheduler ignores the field, and from an older builder a newer
scheduler gets none. Both are as today. The fields `leaving` and `ends_in` came in the same way.

## Refused

| | why |
| --- | --- |
| Pages that the kernel read again after it dropped them (`workingset_refault_file`) | the most direct sign, but it counts too few with the multi-generational LRU: 164 MiB/s in the reproduction, where the disk gave 800 |
| The scheduler keeps the window | it would lose it with each gap in the samples, and a host that thrashes has gaps |
| Fewer cores on the same store | `webkitgtk` links one large library in the end, and one linker alone does not fit |
| A setting for 50, 100 GiB and ten minutes | nobody has a second case. A setting comes with one |
| Only a log line for the first days | the cost of a wrong end is small, and the sign is rare. The log and the metric tell of each one |

## Tests

`tests/unit/test_read_watch.py` holds the sign, `tests/unit/test_build_leaves_for_memory.py` the decision, with a real `Scheduler`, and
`tests/functional/test_stuck_builds_here.py` that a store asks about its own builds. Each condition above has a planted fault that one of them finds.
