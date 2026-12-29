# Exploration refreshes only old estimates

nixidae/nixidae#2337, nixidae/nixidae#2433.

## The problem

`explore_share` sends a part of the builds to a random store that is not the best one. The purpose is to refresh an
estimate: a store's estimate for a shape changes only when the store builds that shape.

The draw does not look at the age of the estimate. On dynhetz, half of 6,902 explored builds went to a store that had
built the same shape less than 6 minutes before.

## The rule

An estimate is the median of the store's newest 20 `BUILT` rows of the shape. Its age is the age of the middle one of
those rows. A store is a candidate for exploration only when that age is over 24 hours, or when it has no such row.

The newest row is the wrong measure. One new row of 20 does not move the median, but it would make the estimate look
new. A store that became faster would then get one build a day, and its estimate would be wrong for ten days or more.
With the middle row, exploration goes on until half of the rows are new, and then the median is new too.

## What it gains

A replay of the explored builds to sg1 in the trace, in time order. A build that a rule drops also leaves the history
that later decisions read.

| rule | explored | since 29 Dec 00:09, against dynhetz | estimate over 50 % off |
| --- | --- | --- | --- |
| today | 3,609 | 144 builds, 1,363 s longer | 100 of 823 |
| newest row | 1,700 | 28 builds, 262 s | 139 |
| **middle row** | 2,706 | 52 builds, 635 s | 120 |
| goes on while new rows disagree with the median | 2,085 | 34 builds, 495 s | 123 |

Limits: the cost is from one night of 8 hours. The database keeps 20 rows for a shape and store, so older explored
builds are not in the replay. The last column compares with the store's last five builds, dropped ones included.

What the rule does not do:

- A shape that a store builds less than 11 times a day always has an old estimate, once the store has 20 rows of it.
  It is explored as with no rule.
- With one row, that row is the middle one. So one slow first build closes a store for a day.
- A build that waits keeps the age that it read first. In a burst, waiting builds can still explore a store after its
  estimate is new, one at a time. A second read for each draw would cost a query, and nobody measured the gain.

The last rule saves a little more, and needs two more numbers that nobody measured. The middle row needs none.

## A store that cannot be faster is not explored

Exploration is there to measure how long a store builds a shape. The time to send the inputs and to pull the
outputs is known before. On dynhetz, `dinix-options.json` went to sg1 for exploration with 1.3 s expected at home. Its
inputs alone took 169 s, and the whole build 251 s.

The rule: a store is not explored for a build when its setup and its transfers alone take as long as the whole build
on the chosen store. Such a store is not faster for this build, also when it builds in no time.

A replay of 3,420 explored builds to sg1 in the trace, in time order, against the estimate of the local store:

| rule | explored | longer than at home | builds it drops that were faster on sg1 |
| --- | --- | --- | --- |
| age alone | 2,410 | 23,944 s | |
| **age, and cannot be faster** | 1,034 | 5,006 s | 39, by 60 s in all |
| age, and expected loss over 5 s | 1,636 | 7,661 s | 28, by 927 s |
| age, and expected loss over 20 s | 2,213 | 13,919 s | 5, by 377 s |

A limit on the expected loss reads the old build estimate, the number that exploration is there to correct. So a store
whose estimate is wrong and high stays closed. This rule does not read it.

Limits of the replay: the link speeds and the other estimates come from a history that holds the dropped builds too.
The database keeps about 20 rows for a shape and store, so 2,932 other explored builds are not in it. One remote store
only.

What the rule does not do:

- An old estimate still costs builds when the store can be faster, until its middle row is new. The dearest build left
  in the replay lost 328 s.
- It depends on the setup time: `remote_setup_seconds`, 1 s and a guess, or what a pod builder learned from its pods.
  A build that takes less than that at home is never explored on a remote store. That is most of the dropped builds, and they lost 3 s each at the median.
- The score of a store also counts its load. So a store that is slower for a build can still be chosen for it. That is
  no exploration, and it measures the store as well.
- The link speed comes from the newest transfers, whatever their age. After a time of bad network, a store with little
  traffic keeps a slow speed for long, and short builds with inputs to send do not explore it. A build that takes
  longer at home than its transfers does, and measures the link again. Forgetting old transfers would change the
  ranking of every build, so it is not a part of this rule.
- The dispatch time is not in the sum. It is a median of few answers, and one answer that waited 17 minutes would close
  the store for hours. The total of the chosen store has it. A long one there turns the rule off, so pynixd explores.
- The build time of the chosen store can come from the shape on another store, or from the name alone. The rule reads
  it as the ranking does.

exists: `StoreEstimate` holds each part. `StoreEstimate.least_seconds` sums the setup and the transfers, where an
unknown part counts as nothing. `Placer._to_measure` compares it with `total_seconds` of the chosen store, only when
that store's inputs, build and outputs are all known: the total of a local store is 0 s when no history gives a build time.

## How

exists: `build_ms_of_shape_on_store` (`sql/observations.py`). It returns `finishedAt` too: the same rows, the same
index, no new query, no schema step.

- `StoreEstimate` gets `measured_at`: the end of the middle row. Only for `SHAPE_ON_STORE`; else `None`.
- `Placer._to_measure` leaves out each store whose estimate is younger than `EXPLORE_AFTER_SECONDS`. No estimate counts as old. A
  time in the future counts as old.
- A store of a pool (`provisioned-*`) is not explored. Its id is new for each machine, so it always looks unmeasured,
  and what the build teaches ends with the machine.
- A store that runs a build of the shape now is not explored for that shape: its answer is on the way. So a burst
  explores one build at a time on each store.
- `_wants_estimates` stays as it is. When nothing reads the estimates, no age is known, and every store counts as
  old. The text of `explore_share` says so.

## Tests

- 20 old rows at 1.1 s, then explored builds at 0.45 s: the estimate becomes 0.45 s, in a bounded number of builds.
- Middle row young: not explored. Newest young and middle old: explored. No row: explored. Future: explored.
- Three stores, two young and one old: the share of explored builds, and that each goes to the old one.
- Two builds of one shape in one pass: one explores.
- A failed build does not make an estimate new.
- A store of a pool is not explored.
- Setup, inputs or outputs as long as the chosen store's whole build: not explored. Just below: explored, also with a
  build estimate of an hour. A long dispatch: explored. A part of the chosen store's cost unknown: explored.
- The query on SQLite and on PostgreSQL.
