# The speed to a builder comes from the sending alone

nixidae/nixidae#2492. Two reviews are taken in.

Before pynixd gives a build to a machine, it calculates what that costs there. One part is the time to send the
inputs that the machine lacks. Two errors made that part far too large.

## The problem

On 2026-12-31 a rented machine had just built Chromium's engine. The next build packs that engine. The machine held the
large input already, but the build went to sg1, and took 3 minutes longer than it had to.

| candidate | speed to it | to send | expected total |
| --- | --- | --- | --- |
| sg1 (chosen) | 11.7 MB/s | 295 MB | 154 s |
| the rented machine | 0.43 MB/s | 2,254 MB | 5,298 s |

**The speed was wrong.** pynixd learned it from the bytes that it sent and the time until all inputs were there. The one
earlier build on that machine:

| part | time |
| --- | --- |
| roots, questions, and the machine's downloads from its own caches | about 21 s |
| the local store gets 0.4 MB that it must send | up to 44 s (nixidae/nixidae#2493) |
| pynixd sends 26.75 MB | about 1.2 s |

So the speed was about 22 MB/s, and pynixd learned 0.43.

**The bytes were wrong too.** The machine had started 2 minutes before. pynixd asks a builder in the background which
paths its caches hold (nixidae/nixidae#1808). It had no answer yet, and counted each such path as sent. Of the inputs that
are in the store now, cache.nixos.org signed 1,657 MB. pynixd knew a cache for 851 MB that was not in the store. Only the
engine, 295 MB, came from us, and the machine had it.

The score takes 50 points for each second. With the same load, the machine wins when its total is under 177 s. Without
the inputs its total was 67 s. So a right speed of 20 MB/s with the wrong 2,254 MB still loses. Both errors must go.

## What pynixd measures

One build's inputs have these parts. Each one gets its own clock:

| part | what it is | clock |
| --- | --- | --- |
| fetch | the machine substitutes | the two questions with `substitute`: in `prepare_build` and in the copy |
| import | the local store gets what it must send, or an output that another builder holds goes [straight to the machine](deferred-outputs.md) | `_send_held` and `Staged.into_local` |
| wait | another copy sends the same path to this machine | `Flights.others_land` |
| send | the bytes cross the link | `_stream_checked` |

The rest has no clock: the roots, the check for a result that is there already, and the inputs with a fixed hash.

- `PynixdBuildObservation` gets the columns `sendMs`, `receiveMs`, `fetchMs`, `importMs` and `waitMs`. Each may be
  empty. The span `attempt` gets the same numbers.
- `inputsMs`, `inputsBytes`, `pullMs` and `pullBytes` keep their meaning, and so does `pynixd.inputs_ms`.
- `receiveMs` is `sendMs` for the way back. `pullMs` also holds an import before the pull and the pauses between
  attempts.
- **A copy that used a delta has no send time.** Its time is the walk and the hash of the tree, and its bytes are the
  changed files. Neither says how fast the link is.
- A round that fails gives no time. The round that worked gives its bytes and its time.

The migration only adds columns, so the version of the tables stays, on SQLite and on PostgreSQL. An older pynixd names
its columns when it reads and writes. So it can run beside the new one, and its rows have no `sendMs`.

## The speed

`measured_speed` stays as it is, and reads `sendMs` in place of `inputsMs`. New and old rows never go into one call.

An old row's time is too long. So its bytes divided by its whole time are a **floor** of the speed. No start is taken off:
in an old row the start has downloads in it too.

- With 20 new rows of 1 MB or more, the new rows give the speed.
- With fewer, the speed is the larger of the two: the floor of the old rows, and the speed of the new ones.

One small row is a bad teacher: single sends of 1 to 3 MB to sg1 never showed more than 5.8 MB/s. And no speed at all
counts as free, which once sent 9.3 GB in 648 s for a build of 0.3 s.

## A machine of a pool learns from its pool

A rented machine is new for nearly each build: 57 of 140 were never sent 1 MB. The bytes leave through the same uplink of
the same host, and the machines of a pool have one image and one configuration.

- **The speed.** `store_link` of a pool's machine reads the newest rows of the newest 50 machines of the pool.
  `PynixdProvisionedInstance` has the pool of each machine, also of ended ones. The estimator keeps the answer for the
  pool, so a pass reads it once.
- **What the caches hold.** `Substitutes` keeps the answers for the pool. What belongs to one ask stays with the
  machine: whom to ask, what to ask, and when an ask failed. So a machine that ends in the middle of an ask does not take
  the questions of the next one with it.
- "A cache holds it" lasted for ever, because the answer ended with the machine. Now pynixd asks again after a day. The old
  answer counts until the new one is there.

## A path nobody has asked about yet

After a restart nobody knows what the caches of a builder hold. The first price is a guess, and the build can start on
it. Over three days the guess "sent" was wrong for 162 of 183 GB.

The new guess: a path with a signature of `cache.nixos.org-1` is fetched, and each other path is sent. For a deferred
input the signatures of its narinfo count.

- No other key. Our own cold tier and sg1's cache sign too: 8,082 paths, 78.5 GB, that a rented machine cannot download.
- The guess holds until the first answer. **An ask that fails ends it**: the store's paths count as sent, however long
  ago the ask failed, until one works. The builds that wait are priced again. A build pod's store refuses each ask.
- The signatures are read for the unknown paths alone.

A builder without cache.nixos.org gets one price that is too low, and its answer corrects the next one.

## The case again

| what pynixd knows | price of the rented machine | goes to |
| --- | --- | --- |
| the pool answered before | 67 s, next to nothing to send | the rented machine |
| nobody asked yet | the same, by the guess | the rented machine |
| the machine's first row is 1.5 MB | the same | the rented machine |
| the caches refuse to answer | 67 s + 2,254 MB at 20 MB/s = 180 s | sg1, and that is right |

## What has no price

- **The fetch**, on purpose. A machine that must download first looks free for that part. 893 of 1,007 builds fetched for
  less than 2 s, and 15 for more than 30 s. Most of those 15 were builds of 40 minutes, or one burst on a new machine. Only 13 builds
  had a fetch that was longer than the lead over the next machine, and they lost 16 s together at the most.
- **The import.** It was hidden in the learned speed. It has a clock now and no price.

Without them the speed to sg1 goes from about 11 to perhaps 15 MB/s, which makes 295 MB there 6 s cheaper.

## Tests

- A store that substitutes for a minute and is sent 27 MB in one second gets 27 MB/s. So does one with a slow import.
- The send raises halfway: no speed. The copy is refused and sent again: the last round alone counts. A delta: no speed.
- Another copy carries all bytes: nothing sent, no speed, and the wait has a time.
- Old rows alone, new rows alone, both in any order, 19 and 20 new ones. On SQLite and on PostgreSQL.
- An older pynixd's INSERT works on the new tables.
- A new machine of a pool has the speed and the answers of its pool. `aws-arm-big` does not read `aws-arm-big-s3`.
- Machine A ends during an ask while a build waits for the answer of machine B: B is asked and the build is priced again.
- An unknown path signed by cache.nixos.org, by the cold tier, by us, by nobody; and on a store whose ask failed.
- The case above, with its real numbers, goes to the rented machine.
- The database cannot be read: the speed is unknown, and the pass goes on.

## After it runs

Measured on dynhetz, 2026-12-31 17:08 to 2027-01-02 03:00, 1,007 builds with a send and a price:

| sends of 50 MB or more, with the bytes known | builds | predicted | measured | within a factor of 2 |
| --- | --- | --- | --- | --- |
| to sg1 | 38 | 1,814 s | 1,939 s | 32 |
| to a rented machine | 25 | 131 s | 145 s | 22 |

- **A price that is far too high** remains for Chromium's own build: about 6 GB, and 4 to 44 MB are sent, as a cache of the
  machine holds the rest. It changes no choice, because only the pool can take that build.
- **The numbers come from the spans** `placement` (`shipMs`) and `attempt` (`send_ms`, `fetch_ms`). The tables hold no decision of
  this time.

The price of the pull changes in a commit of its own, so that it can be taken back alone: it was 58 of the 154 s of sg1.
