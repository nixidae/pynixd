# From builder Jobs to node builders

Status: proposed, seventh version, 2026-12-28. Nothing of it is built. For nixidae/nixidae#2383 and stages 4 to 6 of nixidae/nixidae#1726.

**Decided by the maintainer:** node builders on all nodes of sg1 take the place of the pool that nixidae/nixidae#1726 planned, also on the
control-plane nodes, where they are privileged.

**The problem, measured.** On 2026-12-28, 00:00 to 17:28, sg1 did 5,714 builds. They waited 635 build-minutes for a slot:

| where | minutes | why |
| --- | --- | --- |
| in central, for a Job | 333 | floating content-addressed builds, which only a Job took |
| in central, for a node builder | 20 | one builder with one slot |
| in the Jobs | 282 | one build at a time (nixidae/nixidae#2376) |

The first and the last row have one cause. Of 1,392 builds that waited for a Job, 1,377 ran for less than a second: they waited because
each Job did one build at a time. The fix of nixidae/nixidae#2376 removes most of both. So this design is not the cure for those
minutes. It removes a kind of builder that nothing holds back when the node is full.

**What exists.** Three kinds of builder: Jobs, node builders and build pods. The end is node builders for all builds, build pods as the
last resort, and no Jobs. A better Job, with a monitor and a floor, would be a second node builder without its rights on the node.

**How many slots that needs.** The x86 builds of that day, replayed on three node builders alone, first come, first served, each with
the time it ran:

| builds at once on each node | waited in all | p99 |
| --- | --- | --- |
| 1 (now) | 12,247 min | 642 s |
| 2 | 313 min | 67 s |
| 4 | 13 min | 3 s |
| 8 | 2 min | 1 s |

Builds side by side slow each other down, and the replay does not know that. With each build twice as long, four on each node wait
100 minutes in all. It also ignores memory. On ARM, one build on each of two nodes is enough, and one build in all waits 57 minutes.

**The ceiling is the node's cores.** The maintainer wants all spare capacity used, so no smaller number is set for all nodes. What holds builds back is what the node has: a node with less
than 2 GiB of room above the memory floor starts no build, and pynixd lowers its limit when the processor, the memory or the disk is short. The node's label `max-builds` sets a lower ceiling for one node, such as one that serves
a language model, or a control-plane node in its first days. The replay says that four slots already remove the waiting of that day. A builder that ends takes all its builds along, so more of them start again.

**Which build goes where.**

| build | node builder | build pod |
| --- | --- | --- |
| ordinary, also floating content-addressed | first | last resort |
| fixed output (needs a network) | first | only a pod with a runner |
| `big-parallel`, `benchmark`, `nixos-test` | first | when the list names it |
| `recursive-nix` | first | when the list names it, and not with a runner |
| `kvm`, `uid-range` | where the builder proved it | no |
| another system, such as `i686-linux` | where the builder proved it | no, a pod offers the node's own system |
| outgrew its node | no | yes |

Long ARM builds also go to sg1's pool of rented ARM machines. This design does not change the pool. Its machines follow the rule for lost
builders below.

**One list for the features of a pod.** `nixkube.buildPods.systemFeatures` writes the store's features. It must also turn on the
features of the same name in the Nix of the pod (`ca-derivations`, `recursive-nix`). Now nixkube sets `nix-command` alone there, and such a pod
refuses a floating output. The default of the list stays empty.

**A pod that refuses does not fail the build.** Now its refusal is the build's result. A pod of an older release would so fail builds
that a node builder can do. Central tries another store first, as it does for a successor that found no place (`found_no_place`), and
gives the pod's words when no other store is left.

## When a builder is lost, or a build is too large

Two questions follow each failure. Did the build cause it? And where may the build go now? The rule: **proof limits where a build may go, and a loss that
somebody else explains never counts.**

| what central learns | whose fault | what the build does next |
| --- | --- | --- |
| The kernel ended it at a memory limit, alone on the builder, and it held more than half of the most that the node ever had for builds | the build's | only where twice that is free, or in a larger pod. It fails when the largest pod was too small. As now |
| The same, and it held less, or it had company | others took the memory | waits for room, then runs alone. At most 10 minutes for one wait, and 10 times. As now |
| The kubelet evicted its pod (the pod's own reason is `Evicted`) | mostly others: such a pod has a low priority | **new:** counts as the row above. After 10 it fails. Now nothing counts it, and it goes round for ever |
| Preempted, drained, a cordoned node, central's own restart, a machine that the cloud took back, a node that shuts down in order | nobody's | again, not counted |
| The builder answers, and says that it no longer has this build (nixidae/nixidae#2379) | its program started again | as the row "nobody says why" below |
| The builder's disk is full | the machine's | again on another builder, as now. The builder takes no build for a while |
| Somebody deleted its pod | nobody's | again, not counted. **New:** now it counts as a failure of the pod store |
| The builder is gone, and none of the rows above says why. Also when the kernel ended the whole container of a node builder, when it said that it leaves, and when a program on the node ended it | unknown | **new:** the rule below |
| The builder went after the build ended, and before its outputs were here | nobody's | **new:** again elsewhere, three times at most. Now the build fails after about 6 s |

This is the one table for what follows a failure. The checks of [liveness](liveness.md) only find out, and name a row of it: an attempt that they end, because the builder is gone or does not answer, is the row "nobody says why".

A build that fills each disk fails when each builder was full, as now. A bound on what one build writes is nixidae/nixidae#2396, which the maintainer put off on 2026-12-28.

**Lost builders with no known cause.** Now central counts a loss for each store id, up to three. A node builder whose container starts again keeps its id, so there the count
holds. A new pod or a new machine is a new id. So a build that ends its builder's pod each time goes round until its client gives up. A build with `kvm` that stops the
kernel would do that to each node in turn.

1. Each build counts the losses with no known cause that ended it, on any builder. **At five it fails**, and the error names the builders. These losses no longer count for the store id.
2. Each new try goes to a builder that lost the build least often, before any other order. A builder that just died has the fewest builds, so it would get the build again. A node builder
   counts by its node, which central knows from its registration: a new pod on a bad node is not a new builder. Each build pod is a builder of its own.
3. **From three losses on, a build is a suspect, and a builder takes one suspect at a time.** A suspect keeps its place in the queue. To each other build the slots stay open.
4. **A build that failed so starts as a suspect when it comes again within a day**, with three losses, so it gets two more tries. A good end removes this. Else a client that sends one bad build again and again would fail each long build beside it.

So one bad build ends at most five builders by losses, and two more each time that a client sends it again on that day. A long build beside it becomes a suspect too. From then on the two are apart, and only the bad one goes on losing. Central
needs no notes of who ran beside whom, and keeps no machine free.

In a simulation with one, two and three bad builds beside two long and twenty short ones, on one builder and on three, 100 seeds each, 1 of 13,200 good builds failed:

| rule | good builds that failed beside bad ones |
| --- | --- |
| five losses, nothing else | 1,112 of 13,200 |
| **and one suspect on a builder** | 1 of 13,200 |

With no bad build and a loss on each builder every 10 hours, none of 2,300 failed. Where one of three builders dies every 15, 5 or 2 minutes, 17, 136 and 299 of 3,000 failed. Such a builder is a fault that an operator has to mend.

Bad builds that come one after another, 40 minutes apart, beside two builds of one to two hours (400 long builds for each number):

| bad builds | long builds that failed, one builder | three builders |
| --- | --- | --- |
| one, sent three times, without point 4 | 400 | 78 |
| **one, sent three times** | 0 | 0 |
| two different ones | 0 | 4 |
| three different ones | 400 | 78 |

The last row is a limit of the rule: a new bad build has no losses yet, so it may run beside a suspect. Three different builds that each end a machine, within two hours, are such a fault too.

- **When all builders are lost within the same minute, and there is more than one, no loss counts.** That is central's network, and no build did it.
- **A build's own family may share a builder**: a suspect that waits for its nested build, or for the actions that use its slot (`nested_in`, `slot_of`). When both reach five at the same loss, only the outer one fails, and the
  nested one gets one more try: another client may want it. The last review found no case where central sees both on one node builder. The test decides: if it cannot make one, this exception is not built.
- **A suspect that hangs** holds back only the other suspects for that builder. They wait as for a full builder, and the client reads for which build.
- **Only for builders that are one machine**: node builders, build pods and rented machines. A pynixd that places builds on builders of its own can lose its connection while 100
  builds run, and says nothing about one of them. It keeps the count of today.
- **A node that is not Ready is no explanation**, and neither is a builder that says it leaves: a build can starve pynixd until its probe fails, and the kubelet then ends it in order. A cordon, a drain, a deleted pod, a preemption or a taint
  that somebody set is one. For a node builder central needs a watch of its pods for this. Now it watches build pods alone, so a node builder's pod that somebody deleted would count.
- **An eviction is known by the pod's own reason** (`status.reason`), read before the `DisruptionTarget` condition. The condition gives the same reason for a node that shuts down in order. `pod_end` now reads the condition first.
- **A loss counts only when the build had started, and while central's own loop is well.** When central stalls, every builder is lost at once, and no build did that.
- Central waits up to 10 s for a cause, as it does for a build pod now. For a rented machine it asks the cloud once why the machine ended, before it ends the machine itself.
- Two build pods on one node are not kept apart. A bad build that ends whole nodes can so take a good one in a pod along, when both land on one node five times.

**The limit of this rule.** The counts live in memory. A build that stops the node on which central itself runs erases them, and its client may send it again. So the node of central should offer
no `kvm` to builds.

**The error that the client gets** after the fifth loss is a permanent failure. A pynixd that sent the build here would try a transient or an unnamed one on its own machines, and lose those. The text
quotes no message of the builder, because pynixd also reads words such as `Killed` in it. A build that is too large, or was evicted 10 times, stays a transient failure: another cluster may have
the room.

## When no node builder can start a build, and pods could

With `lastResort`, a pod takes nothing while a node builder is able in principle. The way out exists for memory only: when other work leaves builds none on any node for 10 minutes, a pod may take the
build (`last_resort_from`, `ROOM_WAIT`). The design uses the same clock for more:

| a node builder that could take the build is | a pod may take the build after |
| --- | --- |
| without memory for builds | 10 min, as now |
| short of disk | 10 min |
| silent | 10 min. The first text said 60 s: [part H](liveness.md#part-h-why-no-builder-takes-a-build-and-since-when) has the reason |

- **One function in placement answers for a build: which builders could take it, why each one cannot now, and since when.** The wait for a builder that starts, the wait for a cordoned node, these rules, the text for the client and
  `pynixd state` all read it. It belongs to the work on the start of the stores.
- So a build has one clock here. It starts when every node builder that could take the build has one of these reasons, in any mix. A builder that
  changes between two reasons does not clear it.
- **A builder that could take the build and is only full clears it**, like one that could start it now. Full means that its slots are used. A builder is short of memory only when others left its builds under 256 MiB. Else a builder that was short of memory for one moment, and is full since, would send its whole
  queue to pods after 10 minutes. Today's code has this fault for memory.
- When all builders fall silent at once, central is the likely cause. The 10 minutes are longer than such a stall, so the builds do not go to pods.
- The clock sets the next pass of the scheduler. Now none runs when it ends, unless something else happens.

**A builder that is full is not on the list.** Builds wait for it, as for a Job now. Pods in its place would take memory that other pods use, and that hurt them even with a limit
([measured](kubernetes-builds.md#sharing-a-node-measured)). A long queue is also normal: one client can bring 50,000 short builds. The danger is builds that hang: twelve of them hold up a system. The wait says so to the client
and in `pynixd state`: `waits for a node builder: 12 builds run, the oldest for 3 h`. A client ends its own with `max-silent-time`.

**Some builds have no pod to go to**: with `kvm` or `uid-range`, for `i686-linux`, and those with a fixed output. When every builder for them is silent or short of disk or memory, they wait with no limit, as
now, because the builder may come back. The client reads which builder it waits for, why, and since when.

## Waits

"As a lost connection" means: noticed at once when it closes, else after 60 s without an answer (15 s, four times).

| Who waits, for what | What ends it | The other side is cancelled | It raises or dies | It never answers | The one who waits is cancelled |
| --- | --- | --- | --- | --- | --- |
| A build in central, for a slot | a slot. For a pod: the clock above | - | another builder's slot, or the clock. With no builder for the system, and none declared or seen lately, it fails at once | a builder that is full of hung builds: no limit, and the client reads why | the build goes when no other client wants it |
| The same, a suspect, for a builder with no other suspect | the other one ends, or another builder has room | the other one's client left: it ends | it ended | as for a full builder: no limit, and the client reads why | it goes |
| The same, when it has no pod to go to and its builders are silent or short | a builder is well again | the builder is gone: at once a failure when none is declared or seen lately | - | no limit, and the client reads why | it goes |
| The same, after an eviction or a kill for memory | room, or 10 min. **New:** the clock sets the next pass itself. Now only a sample of some builder's health does | - | - | the 10 min | it goes |
| Central, for a build that runs on a builder | its result | the builder's pynixd ends the build and says so | as a lost connection, then the table of losses | 600 s without output: central asks for a new session. No answer: a loss. A pynixd that hangs, or a new one in its place, answers that and does not have the build, so central has to ask for the build itself (nixidae/nixidae#2379) | central stops the build |
| Central, for the cause of a loss | the pod's status or the cloud's answer | - | no cause known | 10 s, then no cause known | nobody needs it |
| Central, for a pod: to be placed, to register | the scheduler, the pod's call | the pod was deleted: again, not counted | a failure of the pod store, three at most | 1,800 s, then 300 s, then the same | the pod is deleted, within 30 s |
| Central, for a build in a pod | its result | the table of losses | the same | `deadlineSeconds`, 6 h. It counts as a failure of the pod store, three at most: 18 h in all | the pod is deleted, within 30 s |
| Central, for the health of a builder | a sample | - | silent. It tries again, at most 60 s later | **new:** a limit for the connection of the health stream. Now it has none, so it can hang and never try again | - |
| A pod or builder, for central | its connection | - | the pod ends. A node builder dials again | 60 s, as a lost connection | - |
| An update, for the builds of the old builder | they end | - | as a lost connection | `drainSeconds`, 1 h, or 600 s when the node goes. **New for the update:** the build then starts again and it does not count | - |

The longest build of the day took 16 minutes.

## Owners

| thing | who makes it | who changes it | who ends it |
| --- | --- | --- | --- |
| the count of a build's losses | central's scheduler, when a builder goes with no known cause | nobody | goes with the build |
| the note that a build failed by losses | the fifth loss | nobody | a good end of that build, a day, or room |
| the clock of a build | the pass that finds no builder for it | nobody | a pass in which a node builder could start it, or its end |
| the list of a pod's features | the operator | - | - |
| a build pod, a node builder's pod | central, the DaemonSet | - | as now |

## Harm to others

- **One build** can end at most five builders that nobody explains. The other rows have their own limits: 10 for memory and evictions together, and 3 between the result and the end of the pull. When its client sends it again on that day, it ends two more. It can stop a
  whole node only with `kvm` or through a fault of the kernel. Without the rule it is each node, again and again.
- **One build that hangs** holds one slot until its client gives up. Four of them hold a node. That is as now.
- **One client** with many builds fills the queue. Central shares the slots as now.
- **A builder that reports a wrong number**: too much room gets it a build that it cannot hold, and its own floor ends that build alone, from the kernel's numbers. Too little room, or "I leave", gets it none.
- **An upstream pynixd** never makes a build fail here: its lost connection is a client that left.

## Seen from outside

`pynixd state` shows what a build waits for, since when, and its losses with their builders and causes. Metrics count lost builders by cause. The log of the build has each loss, as now. Today an operator sees
only that a build starts again and again.

## What changes, and what it builds on

| change | exists |
| --- | --- |
| one list for the store and the pod's Nix | `nixkube.buildPods.systemFeatures` writes the store's features and the pod's `system-features`, and not its `experimental-features` (`build-pods.nix`) |
| a pod's refusal tries another store | `found_no_place`, for a store that places builds |
| the clock for silent and short of disk | `last_resort_from`, `ROOM_WAIT` in `placement.py`; `next_wake` for its end |
| an eviction counts as a squeeze | `squeezes`, `MAX_SQUEEZES`. `DISRUPTIONS` in `provisioning/kubernetes.py` puts it with the preemptions |
| the count of losses, and one suspect on a builder | `store_failures` counts for each store and puts a failed store last, `machine_faults` counts answers. The slots of a builder |
| the next try goes where the build was lost least | three places choose otherwise now: `BuilderGone` closes a store to the build after one loss (`execution.py`), a build that fits nowhere goes to the store with the most room (`fit_memory` in `allocator.py`), and an exploration skips only the stores in `store_failures` (`placement.py`). So the rule limits the candidates themselves, after the step for memory, and not their order |
| a failed build starts as a suspect for a day | `Memo` (`memo.py`): bounded, by the path of the `.drv` |
| the cause of a lost node builder and a lost machine | the watch of build pods (`BuildPodWatch`), to which the pods of the node builders come, the watch of nodes (`NodeCache`), `StateReason` in `ec2.py` |
| a build whose builder went before the pull | `reset_for_retry`, for a loss during the build |

**Upgrade.** No table and no message changes. An older builder works with a newer central, and the other way round. A pod of an older release refuses a floating output, and the build goes to another store.

## Tests

Each fails first, without its change, unless the row says that it holds a rule.

- nixkube's own template: a floating build in a pod is right at central. Its pod is deleted, and its processes killed, in the middle: the build ends right. Run by hand on 2026-12-28 on x86: 24 s each. It becomes a phase.
- A pod whose Nix has the feature off, with a store that offers it: the build goes to a node builder.
- The rendered manifests: both lists agree for each feature, and nothing that was set for a Job reaches the node builder.
- A build that ends each builder fails after five, and a second pynixd does not try it again. Its three neighbours finish.
- Two and three bad builds beside a long good one, on one builder and on three: the good one finishes. The same when the bad one's client leaves first.
- A nested build and its outer one, both suspects, and a build that waits for its own actions, on the only builder: no deadlock.
- A builder that dies every few minutes beside two good ones: the next try goes to a good one. The same when its pod is a new one each time, when the build fits nowhere, when each choice explores, and when the builder fell silent for 600 s.
- One bad build that is sent three times, 40 minutes apart, beside a long one: the long one finishes. After a good end the build starts with no losses.
- A suspect on a full builder, with new short builds each minute: it still ends.
- All of three builders are lost in one minute, six times: no build has a loss.
- A node builder's pod that somebody deletes ten times: the build still finishes.
- Central's loop stalls until each connection is lost, ten times: no build has a loss.
- A pod that is deleted ten times: the build still finishes.
- Short of memory for one pass, then full for longer than 10 minutes: no build goes to a pod.
- 100 builds of an upstream pynixd whose connection drops three times: none fails. (Holds the rule.)
- A randomised order of losses, with a seed: no build fails that did not end a builder, and no bad build ends more than it may.
- A builder dies between the result and the end of the pull, once and each time.
- A pod that the kubelet evicts each time. A pod that is preempted 20 times still builds. (The second holds the rule.)
- A rented machine that is taken back with a notice, and one without.
- All node builders silent; one silent and one short of disk; one that changes between the two; all busy, with health that comes 70 s late. The test moves the clock.
- An update with a build that is longer than `drainSeconds`.

## Refused ways

- **Only `OOMKilled` counts, and each other loss tries again for ever.** Simpler, but a build that stops the kernel would take one control-plane node after the other.
- **Five losses, then fail, and nothing else.** It fails the neighbours too: see the table above.
- **To compare which builds were at the same three losses, and to keep those apart** (the third version). In a simulation one bad build ended 48 builders in 50 hours, and two bad ones beside a long good one failed
  the good one in 214 of 2,200 cases. A build that runs alone needs no such comparison.
- **After three losses a build runs alone on its node, and fails when it is lost alone** (the fourth version). Central has to keep a machine free, with a limit for builds that hang there. It does not know the node of a build pod. And the build that runs
  alone went to the builder that had just died, as that one was empty.
- **Suspects never share a builder from the first loss on** (the second version of this page). One lost connection would make a hundred builds run one after the other, and a nested build could wait for its outer one for ever.
- **After an hour, a pod may take a build that waits for a full builder** (also the second version). See above.
- **A fixed ceiling of four builds on each node** (up to the fifth version). It would leave cores unused.
- **A limit on how much all builds of a node write.** Only when a higher `maxJobs` shows that the total grows. In most 5-minute windows with much writing on one node, builds wrote the smaller part.

## Findings

Six fresh reviews: two of the first version, and one each of the second, the third, the fourth and the sixth. The table of findings is on nixidae/nixidae#2383.
