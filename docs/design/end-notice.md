# A rented machine learns that it ends

Status (2026-12-31): reviewed twice, and all three steps are built. No real notice of AWS has reached it yet. nixidae/nixidae#2499, nixidae/nixidae#1423, nixidae/nixidae#2140, nixidae/nixidae#2465.

AWS takes a spot machine back when it wants to, and says so two minutes before. This page says what the machine and its controller do in these two minutes,
and what happens when nobody said anything.

## Wanted

By the maintainer, 2026-12-31:

- The pynixd on the machine gets the notice as early as possible.
- Everything takes it into account: placement, builds, uploads, the end.
- It blocks as little as possible. A build and its uploads take a minute or two now, so most work can end in time.
- Tests fake the notice.

## What AWS says

| Fact | Source |
| --- | --- |
| The notice comes two minutes before the end, "on a best effort basis". So a machine can also go without one | AWS, "Spot Instance interruption notices" |
| On the machine it is `spot/instance-action` in the metadata service: `{"action": "terminate", "time": "2017-09-18T08:22:00Z"}`, and 404 before. AWS names no way to wait for it, and advises a look every 5 s | the same page |
| AWS can fail to end the machine. The page names no way in which a notice is taken back | the same page |
| **A Linux machine that AWS takes back in its first hour costs nothing. One that we end costs its seconds** | AWS, "Billing for interrupted Spot Instances" |

59 machines of dynhetz ended from 2026-12-29 to 2026-12-31, and none had a notice. So this is rare. What it does must be simple, and it must cost the other builds nothing.

## What happens today

| Part | Today | Fault |
| --- | --- | --- |
| An output that only this machine holds (`OutputHolds`) goes with it | the build that needs it fails with `InputsUnavailable`, and so does the client's build | **the worst one, and it comes with no notice too: a crash or a cut line does the same** |
| The controller reads the spot requests at each step of the provisioner (`Ec2Provider._notices`) | the step can be 30 s away (`heartbeat`) | a quarter of the time is gone |
| The machine does not look. `nix/installer/spot_notice.py` does, only for a kept volume, and powers off | – | the machine knows nothing |
| No new build goes there (`Provisioner._drain`) | right | – |
| 10 s before the end, each build that has a worker is taken back (`drain_store`) | right for a build that runs | a finished build that only sends its outputs is built again |
| Uploads after the build wait 5 s, and go aside for other builds ([](shared-pool-store.md)) | – | an upload may not start in time |
| The end counts as an early end (`EndReason.GONE`): the pool pauses | right when it happens again and again | the next build waits for one event that says nothing about the pool |

## Design

### 1. An output that is lost is built again

This needs no notice. A build that fails for a client because pynixd left an output on a machine is a fault of pynixd, so pynixd repairs it in the same request.

`EnsureDerivedPathGoal` meets the loss in two places, after its build goal has ended:

- **It needs the outputs here, and the pull brings nothing** (`_bring_here`). It forgets the build goal and builds the derivation again. This time the outputs come here, as somebody wants them here.
- **Its build failed because a held input is lost.** It realises its inputs again, and this time none may stay away (`deferrable=False`). Each input that is lost meets the first place, and is built again. Then it runs its own build again.

So a chain of lost outputs repairs itself from the bottom, and what is still there is not built again.

- **Only for a path that a machine held** (`DeferredPath.held_by`). A path that a cache no longer serves fails as today.
- **Three times at most** for each goal. Then it fails as today, with the reason.
- **The client reads why**: `pynixd: aws-arm-big-s3-1a2b went away with outputs of 'engine'; building them again`.
- The second build does not join the first one: `BuildQueue.enqueue` joins no build that has ended.
- No goal waits for a build slot while it repairs: the failed build has given its slot back.
- The failure of the first try does not stop the request. The queue ends a request without `keep-going` at its first failed build, and would cancel the repair.

### 2. The controller, at the notice

`Held.notice` is the end of a machine as somebody said it: AWS or Kubernetes as today, and the machine itself from step 3 on. **The earliest end counts**, and the drain reads it again when it changes. A sample
without an end does not clear it.

1. **No new build**, as today, and not a short one either. The store is marked as draining in the moment that the word comes, and not at the next step.
2. **The held outputs come here**, in the background (`Scheduler.bring_held`):
   - The smallest build first, one after the other.
   - Not those of a build with an output that the bucket gets: one of `publish_from` or more, in a pool with a bucket. The machine uploads it at the same time, and the next machine takes it from there.
   - Each pull keeps a root on what it brought until the last request that held it ends. Without it a collection could take the output before the build that needs it runs.
   - A pull that fails is one line in the log. Section 1 repairs what is missing.
3. **A build that ends there from now on is no exception.** It leaves its outputs there as on each other day, and the same task brings them. So its request goes on at once, and does not wait for the pull.
4. **A build that runs there stays**, until 10 s before the end, as today. Then it goes back to the queue. One that only sends its outputs is left alone (`QueuedBuild.only_sends`), as the end of the machine bounds it.
   When the machine then goes before they are here, the build goes back to the queue too. Without a notice as well: today that build fails.

**The next machine** needs no new rule. A build that goes back waits as each other one does, and a machine with a notice has no place in `max_instances`.

**The end.** On EC2 the controller does not end a machine that has a notice: AWS does it, and its first hour is then free. This is a property of the provider (`Machine.free_when_interrupted`), as elsewhere nothing is free. It concerns the ends
`USED` and `LACKING` in `decide`, and a line that is lost before the machine is. An idle machine with a notice is left alone already. When the machine is still there 60 s after its time, the controller ends it.

**The pause.** The first end after a notice gives the pool no pause. When a machine that was launched after that notice, as the replacement is, is taken back too, that counts as an early end, as today. So a place that takes each machine back does not get
a new one every minute. On Kubernetes a pod that somebody deletes has a notice as well, and in 2026 one was replaced eleven times in five minutes (nixidae/nixidae#1445).

### 3. The machine looks, and says so

A small task on the machine, `EndNotice` (`pynixd/end_notice.py`), reads the metadata service every 2 s and keeps when the machine ends.

- **The lease turns it on**: `Lease.end_notice = "ec2"`, for a spot machine without a kept volume. An older builder ignores the field. A machine that nobody leased does not look.
- It keeps the first notice. AWS says a wall-clock time, and the task turns it into the seconds that are left. When the time is not readable, it counts as 120 s from now.
- When the metadata service does not answer, it logs that once and goes on. The controller still asks AWS, as today.
- pynixd runs as root there, and only root reaches the metadata service.
- The address is a setting of the builder, `end_notice_url`, so a test can give another one. A builder with the setting looks without a lease.
- A notice never says more than 120 s, as AWS gives no more: the clock of the machine may be wrong.

**Each health sample gets `ends_in`**: the seconds that are left, or nothing. A sample goes every 2 s, so the controller knows after about 4 s. Seconds and not a time, so the two clocks need not agree.

**The uploads start at once.** `Housekeeping.turn` waits for nothing once there is a notice: not for the 5 s, and not for a build. Under a notice the outputs of all builds go before the inputs of any: inputs that are on their way stop for them, and start again after. An upload that the end cuts
leaves nothing that counts: a multipart upload that did not end is no object, and the bucket deletes its parts after a day. A collection or a listing, which step 2 of [](shared-pool-store.md) brings, does not start.

**A pool with a kept volume** stays as it is: its watcher powers off within 5 s, so that `/nix` is clean at the next start. It gets section 1, and what the controller can do in that time.

## Waits

| Who waits, for what | What ends it | It raises or dies | It never answers | The one who waits is cancelled |
| --- | --- | --- | --- | --- |
| A goal, for the second build of a lost output | the build ends | as each build | the limits of each build | the request ends, as today |
| `EndNotice`, for the metadata service | its answer | logged once, next look after 2 s | 2 s | the daemon stops |
| The drain, for the builds that run | the last one ends | as today | 10 s before the end of the machine | as today |
| The pull of a held output | it is here | logged, and the next one starts | the end of the machine cuts it | the provisioner ends |
| The roots of a pulled output, for the requests that held it | the last one ends | – | a request that never ends holds its other roots too | the daemon stops |
| An upload | as today | as today | its stall of 60 s, or the end | the machine ends |

Nothing waits for the notice: no build, no launch and no client.

## Old and new together

- An older machine sends no `ends_in`. The controller learns the notice from AWS, as today, and does all of section 2.
- An older controller sends no `Lease.end_notice`, so the machine does not look, as today.
- Section 1 is in the controller alone.

## Rejected

| Idea | Why not |
| --- | --- |
| A build that cannot end in time goes to the next machine at once | It saves 110 s at most. The expected time is a median, so half of all builds are "late", and the engine takes 45 s or 15 min under one name. The first draft would have thrown away builds that were almost done |
| The tree of a build that is cut goes to the bucket, and the next machine goes on in it | It saves up to 14 minutes of an event that has not come yet. It needs a save on the way out of a cancelled build, a second kind of tree with a rank of its own, and a place that serves once. Look at it again when there were some real notices |
| A short build may still go to the machine | It gains the seconds of one build, and the placement would have to know both times |
| Only the controller looks, every 5 s | About as early, without a task on the machine. But the machine must know too, for its uploads, and it hears it first |
| A notice that is taken back | AWS names no such case. The machine is lost for the pool at worst |
| The rebalance recommendation, AWS's earlier hint | It does not always lead to an end, and our builds take minutes |
| The machine powers off once it is done | It would cost the first hour, which is free |
| EventBridge | It needs a queue and more rights, and is no earlier |
| The next machine in another zone | When a zone has no machine left, EC2 refuses the launch, and the next zone gets it already |

## Tests

| What | How it fails without the change |
| --- | --- |
| A machine holds an output and is gone, with no notice; then the build that needs it runs | the client's build fails |
| The same with a chain of two held outputs; with two builds that need one lost output; with a goal that wants the output here | the same, or a build that runs twice |
| The machine of the second and the third try goes too, and of the fourth | no end, or no reason |
| A path that a cache no longer serves | it is built, and today it fails |
| A new request for a finished build whose machine is gone | it gets the lost output |
| The notice, then a build that ends and leaves its output there | the output goes with the machine |
| The machine goes while it sends the outputs of a build | the client's build fails |
| Held outputs of 1 MB and 20 GB, with and without a bucket | the large one takes the time of the small one |
| A pulled output, then a collection, then the build that needs it | the output is gone |
| A build that sends its outputs 10 s before the end | it is built again |
| Two notices with two times, in each order; a sample without an end after one with an end | a drain that ends too late |
| A placement in the moment between the sample and the next step | a build goes there |
| `USED` and `LACKING` with a notice, on EC2 and elsewhere; a machine that is there 60 s after its time | we pay the first hour; a machine that stays for ever |
| One end after a notice, then a build; a second machine that gets a notice too | the pool pauses; the pool launches again and again |
| A fake metadata service: 404, then a notice; an expired token; no answer; a time that is not readable; a time in the past | no notice, or the task ends |
| Two builds with outputs and inputs to upload, then the notice, also beside a build | nothing is uploaded, or inputs first |

In the guest: the provisioning test, with a machine whose metadata service is a fake. The notice comes in the middle of a build and with a held output.

**A real notice.** The AWS Fault Injection Service sends one to a machine that we choose (`aws:ec2:send-spot-instance-interruptions`). It needs a role and rights that we do not have, so the maintainer decides first. It also
closes nixidae/nixidae#1423.

## Steps

Each step is of use alone.

1. A lost output is built again.
2. The controller at the notice, with the word of AWS as today.
3. The machine looks and says so, and its uploads start at once.

## Findings

Two reviews of the design on 2026-12-31, both with evidence from the code: one by a reader who was new to it, one by the session that works on the scheduler. A third one read the code of steps 2 and 3.

| Finding | Answer |
| --- | --- |
| The worst fault comes without a notice too, and the first draft did not help there | step 1 |
| "Longer than expected" is half of all builds. A finished build that sends its outputs counts as one that runs | the rule is gone, and the cut leaves such a build alone |
| `Scheduler.take_back` takes all builds of a store | not used |
| An output of 23 GiB takes the time of all others, and the bucket is the better place for it | the order, and the exception |
| An output that comes early has no root here | a root until the requests end |
| An output can be held after the list was made | the task waits for the next one. The draft let the build pull it, and its request would have waited for that |
| No pause at all brings back the launches in a loop | the first end alone is free |
| A step of the provisioner can take 20 s, so a build could still go there | draining at once |
| A kept volume powers off within 5 s, so the draft promised it too much | left as it is |
| Inputs of one build go before the outputs of the next | all outputs first |
| Kubernetes and NoMac have notices, and there nothing is free | a property of the provider |
| The estimate from AWS can be later than the real end | the earliest counts |
| The unfinished tree costs more than it gives | left out |
| Code: a lost pull ruled out all build pods for the build; a small output of a large library stayed behind; a single-use machine that was only draining counted as used, so its pool had no pause; a machine that joined with a notice got builds; one list that failed made pynixd end a free machine; a step waited for a machine that was gone | fixed, each with a test |
| Code: a machine whose clock runs ahead ends its builds early | accepted. It costs a build that runs again, and AWS gives its machines the time |
| AWS can refuse the next machine while the old one counts against the account's limit | open: read the limit for the large types. Nothing here depends on it |
