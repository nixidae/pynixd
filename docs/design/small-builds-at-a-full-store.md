# Small builds at a full store

A part of nixidae/nixidae#2337. It extends the lane for small builds of nixidae/nixidae#2336 (`pynixd/small_lane.py`)
and adds no new mechanism.

## The problem

A store at its build limit still has a lane: one slot for each 8 cores, for builds that the history expects under
5 s and under 1 GiB. Placement offered it only to a build for which **every** store was full. Most small builds never
got the offer:

| build | what happened | measured on dynhetz, 28 December |
| --- | --- | --- |
| `preferLocalBuild` | the local store is full and another one has room, so it waits for a normal local slot | 2,451 small builds in 14 hours before the lane was live: median 3.5 s, one in ten over 41 s, 594 minutes in all. Of 440 since then, 7 took the lane |
| any other | the local store ranks first and is full, so the build goes to the next store with room | 1,994 small builds went to sg1. They expected 1.7 s here in the median and took 10.4 s there |

In all 1,994 cases the local store ranked before sg1. The filter for room removed it before that counted.

## The rules

1. **Each build that a build limit holds joins the round of the lane** (`Placer.wants_lane`), with the full stores it
   may use. `_fill_the_lanes` runs after the pass, in order of arrival. New in this round are a `preferLocalBuild` build
   that waits for the full local store beside one with room, and a build whose client has no local slot left, for the
   full stores that are not local. `held_by_pressure` keeps its meaning: each candidate is full. `pynixd state` says
   `pressure` for them, and `local_slot` where the client has no local slot left.
2. **A build takes the lane of a better store before a normal slot of a worse one** (`Placer._better_lane`). After the
   pass picked a store with room, it looks at the full stores that rank before it. For a `preferLocalBuild` build
   that would go away, it looks at the local store, whatever its rank.

A build of rule 2 has another place to go, and one of rule 1 has none. So rule 2 takes less than the lane gives:

- It leaves the lane of a store alone while a small build of rule 1 waits for that lane since the last pass. New builds
  of rule 1 can lose the lane to rule 2 within one pass, once.
- It keeps off a store whose limit is held down by its memory or its disk (`BuildLimit.strained`). The score hardly
  shows a stalled disk, and the fewer builds run there, the better the store looks.
- It leaves one more slot below the maximum of the store and of its node. A build that takes longer than expected frees
  the lane after 25 s, and still counts against that maximum.
- It does not go to a store that failed the build.

What holds for the lane holds here too: the client's `max-jobs`, the memory that is free, the label of the node, and the
maximum of the store. `min_schedule_score` holds too, except for a `preferLocalBuild` build: the local store stays its
candidate under that score, in the lane as in a normal slot.

No timer runs a pass when a lane gets free after 25 s. The next health sample does while a build waits, 2 s later at
the most by default.

## What it gains

Two slots on dynhetz. In a replay that takes each build at its expected time, rule 2 alone puts 515 of 1,988 builds in
the lane. They end 80 minutes sooner, summed. The others go to sg1, as before. Rule 1 has the larger gain, and it takes
slots from rule 2. 65 builds that ran in the lane took 0.7 times their expected time in the median, and none stayed
for 25 s.

A build in a lane does not explore, so a store that wins less often is also measured less often.

## What stays as it is

**A long build does not wait for a full store that would end it sooner.** The issue asks for this comparison. It is
not built, for these reasons:

- Builds expected at 5 s or more were 353 of 2,347, and lost at most 57 minutes in all. Above 30 s they gained from sg1.
- Nothing says how long the wait is. `slot_wait` gives the soonest end of one running build, for one waiting build. Its
  median was 0, because the builds that ran were past their expected time.
- With 100 builds waiting, each would see the same free slot and stay. The wait needs a list of the slots that the
  other waiting builds take first.

It is worth another look when these counts grow for builds over 5 s.

Also left on the issue: a pass prices each new build in turn, and one silent store costs 5 s for each build.
Exploration has no bound on the cost of one build, only on how often it runs: `exploration-by-age.md`.

## Tests

`tests/unit/test_scheduling_simulation.py` plays both rules with a full local store and an idle builder beside it.
