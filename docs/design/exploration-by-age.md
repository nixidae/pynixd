# Exploration refreshes only old estimates

nixidae/nixidae#2337.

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

- It puts no bound on the cost of one explored build. A store with an old estimate of an hour is still explored.
- A shape that a store builds less than 11 times a day always has an old estimate, once the store has 20 rows of it.
  It is explored as with no rule.
- With one row, that row is the middle one. So one slow first build closes a store for a day.
- A build that waits keeps the age that it read first. In a burst, waiting builds can still explore a store after its
  estimate is new, one at a time. A second read for each draw would cost a query, and nobody measured the gain.

The last rule saves a little more, and needs two more numbers that nobody measured. The middle row needs none.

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
- The query on SQLite and on PostgreSQL.
