# A build that gets nowhere for lack of memory

Status: proposed 2027-01-01 (nixidae/nixidae#2502, the second question). Not built.

## The problem

`webkitgtk` ran for 25,881 s on a builder that gave all its builds a few GiB. It needed more. The kernel dropped the files of the build to make
room, and the build read them again at once. So it neither ended nor got on, for seven hours, until it met the limit with memory that
cannot be dropped. The next builder took 1,622 s, and it had been there from the start.

[](unseen-builds.md) makes this choice rarer: a build with no history goes to a store with more room, when one is free. This page is for the
build that is in this state already.

## The sign

**What the build read from the disk in 30 minutes, against what the builds of that store may hold.** More than 50 times that limit, and at least
100 GiB.

| | read in its worst 30 minutes |
| --- | --- |
| the 34 good builds on dynhetz of 30 minutes or longer with samples | at most 70 GiB |
| a build that does not fit | hundreds of times the limit in an hour |

- **30 minutes, no less.** A kernel build read 3,251 GiB in ten minutes and was done after 17.5. In a window of 10 minutes the rule ends it.
- **At least 100 GiB.** With the 50 times alone, a limit of 1 GiB would have ended 3 of the 34.
- **Pressure is refuted.** The disk answers fast, so each wait is short. Reproduced with a limit of 2 GiB: 30 times slower, and it waited for
  memory 1.4 % of the time.
- The limit is `SystemHealth.room.mem_total`: the tightest limit over the cgroup of the builds and its ancestors, or the memory of the host. It moves
  with the memory floor, so the largest one of the window counts.

34 builds are few. So a wrong answer has to cost little, and the next section makes it so.

## Who decides

| | |
| --- | --- |
| The builder ends the build, as the kernel does at the limit | **Refused.** It does not know of a better place. With none, the build would lose 30 minutes, wait ten, and come back to the same store, up to ten times (`MAX_SQUEEZES`). Or it would fail, where today it ends late |
| **The scheduler that placed it takes it back** | **Chosen.** It knows the other stores. It does so only while one of them has the room |

So the hard question has a short answer: **with no better store, the build runs on, as today.** It never waits for a machine that does not
exist, and no build fails by this rule. It is looked at again with each sample, so a store that gets free later takes it then.

## The design

**The builder reports.** `SystemHealth` gets one field, `reads`: for each running build that has read more than the limit of the
builds so far, the name of its derivation and the bytes (`io.stat` of its cgroup). Few builds are in it, so a sample stays small. The sample
goes to the scheduler every two seconds today. The local store makes its own in the same way.

**The scheduler watches.** For each build that runs on the store of the sample, it keeps the start of a window, the bytes at that time and
the largest limit since. After 30 minutes it compares, notes whether the sign is there, and begins the next window. A build that
starts to read in the middle of a window is found in the next one, so after an hour at most.

**It takes the build back** when all of this holds:

1. The sign was there in the last whole window, and the newest sample still names the build. Once the builder is done, it does not.
2. Another store may take the build: in its reach, with its system and features, not blocked, with no failure of this build. It has a free place now.
3. That store has twice the limit of the first one free, less what its running builds are expected to need (`memory_room`, `most_growth`).
4. The build did not leave this store for this reason before.
5. It is a normal build, not a check or a repair, and no rule gives it a memory limit as small as the store's. Another machine would have that limit too.

Then the build is queued again as after a kill for memory: placement wants twice the limit free for it, for ten minutes at most
(`takes_after_kill`). Its clients read why:

```
pynixd: sg1-n2 has too little memory for this build: it read 412 GiB from the disk in 30 minutes, 103 times what builds may hold there; building again on a store with more
```

A metric counts these ends by store, and the log has the bytes, the limit and the store that had room.

**Nothing is counted as a failure**, of the build or of the store.

## What exists

- `Scheduler.take_back`: ends the worker of a build and queues it again. Today for all builds of a store. It gets the one build as an argument.
- `SystemHealth`, its stream to the scheduler, and `sample_listeners`.
- `ActiveBuilds`: the running builds of a store with their cgroups and derivations.
- `retryable_elsewhere`: which other store may try a build. Its list of stores becomes a function that both use.
- `takes_after_kill`, `memory_room`, `most_growth`, `room_wanted_since`.
- None found for the sign itself: no code acts on a build that was not killed. Searched: refault, thrash, stall, `io_read`, `max-silent-time`.

## Each case

| The build | What happens |
| --- | --- |
| alone, and another store has the room | it moves |
| beside others under the same limit | each one that reads that much moves, one for each sample. What is left may then fit |
| no store has the room, or all are full | it runs on. Looked at with each sample |
| the store with room is taken by another build before it starts there | it waits for ten minutes at most, then any store may take it, the first one too. It does not leave that one again |
| the next store is too small as well | the same rule there. Each store at most once, so it ends |
| a pool could rent a machine with the room | it runs on. The rule rents nothing. Possible later |
| its client has left, or it ended in the last two seconds | nothing: it is done, or the sample does not name it |
| it is at the pull of its outputs | nothing: the builder does not name it |
| the scheduler restarts | the window begins again |
| the samples stop | nothing is judged. The bytes are a total since the start of the build, so a gap does no harm |
| it was wrong: the build reads that much and gets on | it loses its time so far, once for each store, and goes to a machine with at least twice the memory |

## Not covered

- **Builds in a VM.** The guest drops and reads files below its own limit. Its reads reach the host, but the limit of the host is not what binds.
- **Build pods.** Each has its own limit, and no health sample of its own.
- **A store on ZFS, or a host with no `io` controller.** The kernel counts no reads for the cgroup there.
- **A Nix daemon** as builder. It names no reads.

In each of them it is as today.

## Upgrade

No table, setting or operation changes. `reads` has an empty default. An older scheduler ignores the field, and from an older builder a newer
scheduler gets none. Both are as today. The fields `leaving` and `ends_in` came in the same way.

## Refused

| | why |
| --- | --- |
| A window that moves with each sample | 900 samples kept for each build, to find it at most 30 minutes earlier |
| Fewer cores on the same store | `webkitgtk` links one large library in the end, and one linker alone does not fit |
| A setting for 50, 100 GiB and 30 minutes | nobody has a second case. A setting comes with one |
| Only a log line for the first days | the cost of a wrong end is small, and the sign is rare. The log and the metric tell of each one |

## Tests

| test | planted fault |
| --- | --- |
| A build that read 51 times the limit in 30 minutes moves to the store with room | the rule left out |
| 49 times; 60 times a limit of 1 GiB; 51 times in 29 minutes: it stays | each number left out |
| The limit grew in the window: the largest counts | the last one counts |
| No other store; one that is full, too small by one byte, blocked, out of reach, lacks a feature, or failed it: it runs on, and its worker is not ended | each check left out |
| The store gets free an hour later: it moves then | only looked at when the window ends |
| It came back to the first store: it stays | not remembered |
| The newest sample does not name it: it stays | the check left out |
| Its rule gives it a limit as small as the store's; a check build: it stays | each check left out |
| No failure is counted, and placement wants twice the limit | `reset_for_retry` in its place |
| A sample names only builds over the limit, and survives a cgroup that goes while it is read | the error ends the monitor |
| A sample of today without the field, and one with an unknown field, are read | |
| One real run: a build in a cgroup with a small limit reads a file again and again, with the numbers set low, and ends on the second store | |
