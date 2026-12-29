# A pass prices new builds in groups

nixidae/nixidae#2337.

A scheduling pass decides where each waiting build goes. For a new build it
reads the price of each store first: what the inputs, the build and the outputs
are expected to cost there.

## The problem

A pass that prices one build, places it, and then prices the next, waits for
each read of each build. dynhetz, from 2026-12-28 00:15 to 2026-12-29 09:57:

| the pass sees the build | builds | median | mean | sum |
| --- | --- | --- | --- | --- |
| for the first time | 27,783 | 71 ms | 118 ms | 3,277 s |
| again, priced | 7,961 | 0 ms | 11 ms | 85 s |
| after a store that did not answer | 47 | 5 s | 5 s | 237 s |

The longest passes took 79 s for 22 builds (one silent store) and 54 s for 657
builds (no silent store). A build that arrives during a pass waits for its end.

64,105 builds got a store at their first look. From the queue to that moment
they took 0.12 s at the median, 5.6 s at the 95th percentile and 31 s at the
99th: 91,980 s in all. This is the figure to improve, and not the length of a
pass.

Where the time of one build goes:

- With no remote store to price, a build takes 48 ms, and with sg1 75 ms. So
  the round trip to sg1 is the smaller part.
- Each read waits 5 to 6 ms for the event loop, and takes about 2 ms in SQLite.
  At each wait the loop runs the other work of pynixd, such as the builds that
  this pass has started.
- A store that does not answer takes the limit of 5 s, for each build again.

## The rule

A pass takes the waiting builds in its order, 64 at a time. For each group it
does two things:

1. It prices the builds of the group that lack a price, all together.
2. It places the builds of the group one after the other. That reads memory
   alone.

To price a group:

1. It reads the input closures and the histories of the builds, 6 reads at once.
2. It asks each store which paths of all these closures it holds, all stores at
   once. One question holds the closures of several builds, up to 4,000 paths,
   and a store gets one question at a time. A builder over SSH has two
   connections for reads, so one question for each build would make a queue
   there.
3. It writes the prices on the builds.

A build whose reads raise an error gets no price in the group. Its placement
reads the price again, alone, and the error fails that build and no other.

On a copy of dynhetz's database, with 120 builds and one store 50 ms away:

| | one build at a time | groups |
| --- | --- | --- |
| nothing else runs | 55 ms a build | 5 ms |
| three other tasks hold the event loop for 4 ms each | 281 ms | 34 ms |

The order of the builds, the prices and the ranking stay as they are. No build
waits for a price outside a pass, so there is no new wait, and no wake-up to
lose.

## A store that does not answer

A store that does not answer within 5 s is **silent**: for 30 s nothing asks it
for a price. After each further silence that time doubles, up to 2 minutes. An
answer ends it. A store that joins again is a new store, and starts afresh.

A store whose link breaks is not silent: its circuit breaker counts the error,
and the next pass asks again.

In both cases the price is unknown for the builds that met it. An unknown price counts as no cost for the inputs, so it can be the lowest: 5 of
46 such builds went to sg1. With the silence remembered, many builds can meet
it in a moment. So for these builds:

- the store ranks after each store that answered and that the build has
  not failed on;
- it is never explored;
- the next pass that sees the build asks again, when the silence is over.

The store stays a candidate. A build that no other store with room can take
goes there, as it does with no silence remembered. To keep such a build waiting
would need a bound on that wait, and a wake-up.

A store that says it cannot tell, as that of a farm pod does, keeps its rank: its
price leaves the inputs out for good.

So one silent store costs 5 s for each silence, and not for each build.

## Not chosen: prices in a background task

The pass would only read memory, and builds without a price would be held. The
review of that design found four ways to stall a build or to change the order:
a held build that nothing wakes, an error that starts pass after pass, a priced
build that overtakes a held one, and a held build that no longer keeps its
rented machine. Groups in the pass have none of them. The cost is that free
slots wait while a group is priced.

Build it when the time from the queue to the first store is still long on
dynhetz with groups, and the pricing is the reason.

## Limits

- A slow store that answers in 4 s makes each group take 4 s.
- The 5 s include the wait for a connection. So a builder whose two connections
  for reads both carry a large transfer counts as silent. It gets the builds that
  no other store has room for, until the silence is over.
- The first build of a group waits until the whole group is priced.
- A store that joins makes the next pass price all waiting builds for it, a
  group at a time.
- A machine of a pool that takes a build as a guest (`sharing.py`) is known only
  when the build is placed. Its price is read there, for that build alone.
