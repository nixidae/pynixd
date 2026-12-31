# Rent a machine as soon as the build is certain

Status (2026-12-31): reviewed once. Step 1 is built. nixidae/nixidae#2458, nixidae/nixidae#2465.

A rule or a client sends a build to a pool. pynixd knows this before the inputs of the build exist, but it rents the machine only when all of them are there.
A pool with `launch_ahead_seconds` starts the machine at the moment when pynixd decides that it must build.

## Wanted

By the maintainer, 2026-12-30:

- As soon as it is certain that a build needs the pool, the pool starts a machine. Never before: not for a plan, and not at an evaluation.
- Once the machine is up, other builds may use it before the large one, the inputs of the large one first.

## Measured

Domicile's engine, 2026-12-30: the request came at 15:11:07. pynixd put the first input into its queue at 15:11:19, and asked for the machine at 15:15:58, after two inputs were built elsewhere.
The machine took builds 50 s later. Those 50 s are what step 1 can win. The other four minutes need the inputs on the machine, which is step 2.

## Design

```nix
pools = [ { name = "aws-arm-big"; launch_ahead_seconds = 900; } ];   # the default is 0: as before
```

A goal that must build says so before its inputs are built (`EnsureDerivedPathGoal._hold_ahead`, `Scheduler.expect`). When only a pool may take the build (`Reach.only_a_pool`), it is an `Early` in `Ahead.early`, until it reaches the queue or its goal ends.

**The provisioner reads it as a build that waits** (`early_wants`), beside those in the queue. So the choice of the pool, the slots, the back-off, the limits, and "keep the idle machine that somebody waits for" are those of today.

- **One build for each pool counts, the oldest.** The builds of one request often need each other. Side by side they would rent machines that wait in turn.
- **A build that the queue holds counts there** and not a second time.
- **A build that a store at hand could take, or a builder that a rule names, gives no machine early.** It is not certain that it needs one.
- The provisioner wakes when a build is announced, and not at its next heartbeat.

### How long a machine waits

An input can take an hour, and the machine costs money while it waits. `launch_ahead_seconds` counts from the moment when pynixd decided to build. After it, the build gives no reason for a machine until its inputs are there.
The machine then ends at once if its idle time is over, and a new one starts when the build is in the queue.

So a build costs at most that time of a machine for nothing. At about 1.10 dollars an hour (`c8gd.metal-48xl`, spot, 2026-12-30) 900 s cost 0.28 dollars.

The machine has a guard of its own that ends it when it is quiet. Its limit, which it learns when it joins, is the larger of the idle time and `launch_ahead_seconds`.

### What the client reads

`pynixd: asks pool 'aws-arm-big' for a machine for 'domicile-engine' now, while its inputs come`. It comes when no machine of the build's pools is up. When AWS has none, the client reads that when the build is in the queue, as before.

### Two faults that this met

- A build that has just reached the queue has no answer of a scheduling pass yet, and was no demand in that moment. A machine that waited for it could end just then. Now such a build counts at once when only a pool may take it (`is_between_passes`).
- A machine that is past its idle time and stays, for a build ahead or for `min_instances`, made the provisioner take a step every 50 ms. A time that is past gives no deadline now.

## Failures

| What happens | What pynixd does |
| --- | --- |
| an input fails, or the client goes away | the goal ends and its `Early` with it. The machine ends after its idle time |
| AWS has no machine | the pool backs off as before, and tries again while the build is ahead |
| the output turns up in a cache in the meantime, or the resolved derivation is built already | the goal does not build. The machine ends after its idle time |
| another client lets the same build run here | the build runs here. The machine ends after its idle time |
| pynixd restarts | it ends all machines, as before. The client asks again |

## Step 2: other builds on the early machine

Today a machine takes guests only after a build with a rule started there, and only within its idle time. So the inputs of the large build do not run on a machine that waits for it.
For that, the machine needs the answer `pool.share` of the build that it waits for, and guests must be welcome while it waits. A guest must not hold a slot that the large build needs: today that build waits `pressure_wait` for it.

Measure first what step 1 gives, and how long the inputs take there.

## Refused

- Renting for a plan or at an evaluation, by the maintainer: pynixd does not know then that it must build. A dry run sends the same request.
- `paid`, the number of machines that a backlog pays for, as the way in (the first version of this page). It counts busy machines too, so with `max_instances = 2` and one machine at work nothing would start early.
- On for every pool. A pool of single-use machines or of CI jobs gains little and pays more.

## Review

One fresh review, 2026-12-31, of the first version. Its findings are above: the guard of the machine, the guests, the gap before the first pass, `paid`, builds that need each other, the wake-up, the clock, and the line for the client. All were right.

## Steps

1. The early start, its limit, and the line for the client. Built.
2. Measure an engine build whose inputs are missing. Then guests on the early machine.
