# A build that pynixd has never seen, and a store with little memory

Status: built 2027-01-01 (nixidae/nixidae#2502), after a review of the design.

## The problem

`webkitgtk` ran for 25,881 s on a builder whose limit for all builds was a few GiB. It read its own files from
the disk again and again, until the kernel killed it at that limit. The next builder took 1,622 s. That one had been up, with far
more memory and no build, when placement chose the first. The room of the first was as small then as at the end.

Placement compares a build's expected peak with the room of each store (`fit_memory`, `allocator.py`). The peak comes
from the build history. A build with no history has no expected peak, and then every store fits, whatever its room.

## What exists

- `fit_memory`: leaves out a store whose room is below the expected peak, unless no store has it. "A build never waits on an
  estimate" is the rule there, and it stays.
- `memory_room`: what the builds of a store may still use, under the limit of their cgroup, less what the running
  builds are expected to need. The pressure limiter reads the same figure. It was right in this case.
- `leaves_builds_nothing` (`blocked.py`): a store that leaves its builds under 256 MiB takes none.
- `choose_cores`: fewer cores for a build whose expected peak does not fit. It needs a history too.
- `retry_with_room`: another store after a kill. It took 7 hours to come to that.
- nixidae/nixidae#2336 wants one rule for the size of a build, also for one with no history. This page is the part of it that
  concerns memory.

## The rule

A build is *unseen* when the history has neither a time nor a peak for it, by shape or by name (`QueuedBuild.is_unseen`). For an
unseen build:

> When the store that the build would go to is known to have less than 8 GiB of room, the best one that has as much and can
> start the build now takes its place.

- **Only an order** (`prefer_room`, `allocator.py`). With no such store the ranking stays as it is today. The build does not wait where it did
  not wait before. Another build can: this one may now take the last place on the store that the other needs, as with each change
  of the ranking.
- **A store that can start the build now** has a free place. The local store also has a free slot for this client
  (`max-jobs`): `pick_store` looks at that slot only later, so without this the build would wait beside a free builder. The store
  has not failed this build, or the build would come back to it before it tried the others.
- **The copy of the inputs counts.** The price of a remote store is known, and at most 60 s above that of the store whose place it takes.
  A store that did not say what it holds, or a link that was never measured, has no such price.
- **A store with no memory figure** keeps its place, as in `fit_memory` today, and takes no other's.
- **A burst spreads.** An unseen build counts as 8 GiB on its store for its first 60 s. Nothing else is reserved for it, and the
  store's own figure shows what it holds only after a while.
- **A rule that limits the memory of the build** (`build-terms.md`) lowers the 8 GiB to that limit: it never holds more.
- **`preferLocalBuild` is left alone.** Such a build goes to the local store, and waits there when that one is left out. Most of
  them are tiny.
- **The choice to explore** another store (`explore_store`) does not take a store that is known to have less, unless all stay.

`prefer_room` stands beside `fit_memory`, and takes its place for an unseen build. To give `fit_memory` a peak of 8 GiB
would be less code, but a store with no figure would then push others out, and with no store at 8 GiB the room would come before the
ranking. No new setting, no new column, nothing on the wire.

## Why 8 GiB

On dynhetz, from 21 October 2026 to 1 January 2027, 470 builds were the first of their name and have a recorded peak. Half peaked under
189 MiB, a tenth over 5.3 GiB and 30 over 8 GiB. So 8 GiB serves more than nine of ten.

A wrong guess costs little in the other direction: a small build goes to the second-best store, and copies for at most a minute longer. After
one success, the name has a history. A build that always fails has none, and keeps the rule.

## How often it acts

1,476 of 219,832 attempts there were of unseen builds, fewer than one in a hundred. 77,593 more had a history with a time and no peak. Most
of those are too short for a sample of their memory. The rule leaves them alone.

A pynixd that keeps no history finds every build unseen. It knows no price of a remote store either, so there only the local store can take
the place of another. One whose history cannot be read for a while does the same.

The rule launches no rented machine: it chooses only for a build that some store can take now. It can move a build from
a busy workstation to a machine that is rented already.

## What it does not do

- **When the store with room is full**, the build goes to the small one, as today, and can hang there. To wait in its place
  would make a build wait for a guess.
- **A build that already gets nowhere** is not ended. nixidae/nixidae#2502 stays open for that.

## Refused

| | why |
| --- | --- |
| Sort the candidates by room | it would put room before the cost of the transfer and the load, for builds that are small most of the time |
| Every build with no expected peak | a third of all attempts, nearly all of them short |
| 1 GiB for each core of the store | a store with 192 cores would have to have 192 GiB free for a build that most often needs 200 MiB |
| Fewer cores on a store with little room | it helps only where no other store is, and makes each small unseen build there slower. Possible later |

## Tests

| test | planted fault |
| --- | --- |
| An unseen build goes to the store with room, though another ranks higher, the local store too | the rule left out |
| With no store at 8 GiB the ranking stays, with the least room first | the low stores left out always |
| The client's local slot is full, and only the local store has room: the build starts on the other | the slot not read |
| A store that failed the build, did not answer, has no price, or costs 61 s more pushes nobody out | each check left out |
| A store with 9 GiB that is cheap enough comes before one that costs more, and before one with no figure | the first that is left takes the build |
| A burst: the fourth build leaves a store with 30 GiB, and after 60 s the next one goes there again | not counted; counted for ever; counted only until the start |
| Four running builds with a limit of 1 GiB count as 4 GiB | each as 8 |
| A store with no figure stays, and pushes nobody out | counted as room; left out |
| A build with a time and no peak is placed as before | the time not read |
| `preferLocalBuild` with a local store short of room builds there and does not wait | the rule for it too |
| A memory limit from a rule of 2 GiB: a store with 3 GiB stays | the limit not read |
| Exploration does not choose the store that was left out | explored from the full list |
