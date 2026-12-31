# The place of a rented machine's store

Status (2026-12-31): reviewed once. Step 1 is built. nixidae/nixidae#2462, nixidae/nixidae#2465.

An EC2 template lists machine types, and pynixd takes the first one with capacity. All types of a template must have the same place for `/nix` today.
This page lets pynixd choose the place for each type: the machine's own disk when it has one, else a new volume. A store in memory comes later, and only if a measurement asks for it.

## Wanted

By the maintainer, 2026-12-30:

- "If store and build fits in memory on the machine, store in memory; if store and build fits on local disk, store on local disk; else store on EBS."
- That last volume is the fastest one that is reasonable. It lives only as long as the machine.
- The kept volume stays possible.

One condition was written down with it: if memory and own disk are within about 10 s of each other for an edit, own disk goes first, because a full memory ends a build.

## Measured

A one-line edit of Domicile's engine on 192 cores, 2026-12-30:

| `/nix` on | restore of the tree | when |
| --- | --- | --- |
| a new gp3 volume, 6,000 IOPS, 500 MiB/s | 92 s | before the repair of `tar` |
| memory | 4.3 s | before the repair of `tar` |
| own disk (`c8gd`) | 5.7 s | after it |

`tar` took most of the time on every disk, so the volume is better than its row says. Own disk and memory are 1.4 s apart. So **own disk goes before memory**.

The gain of this page is more machines (`DescribeInstanceTypes`, eu-north-1, 2026-12-31, all with 192 cores):

| types | memory | own disks |
| --- | --- | --- |
| `c8gd` | 384 GiB | 6 of 1,900 GB |
| `m8gd`, `r8gd` | 768, 1,536 GiB | 6 of 1,900 GB |
| `c8g`, `c8gn`, `c7a` | 384 GiB | none |
| `m8g`, `m8a`, `r8g` | 768, 768, 1,536 GiB | none |

The trial pool has only the `d` types. With this design it can name the others too, so AWS refuses fewer launches.

## Design

`instance_store = true` and a `store_volume` with `keep = false` may stand together. Today pynixd refuses that. There is no new setting:

```nix
templates.spot-arm-big-s3 = {
  instance_types = [ "c8gd.metal-48xl" "c8gd.48xlarge" "c8g.metal-48xl" "m8g.48xlarge" ];
  instance_store = true;                                    # where the machine has a disk of its own
  store_volume = { size_gib = 300; iops = 16000; throughput = 1000; keep = false; };   # else
};
```

- **For each type:** own disk if its largest one has `size_gib`, else the new volume. The choice is made in the loop over the types (`Ec2Provider._run`), and so is the user data.
- **The order of the types stays first.** pynixd does not look for a better place in a later type: the list is the choice of price and speed.
- Each setting alone means what it means today. `instance_store` with a kept volume stays refused.
- One type gives one place, so the token that stops a second launch (`client_token`) stays right.

### What pynixd asks AWS

`DescribeInstanceTypes` with the filter `instance-type`, once for each start of pynixd, at the first launch of a template that has both settings. No other template asks.

A new volume works with every type. So when pynixd does not know a type's disks, it takes the volume and says so in the log (`ec2_machine_types_unknown`): the right `ec2:DescribeInstanceTypes` is missing, AWS did not answer, or AWS left the type out. No launch fails for the question. Only a full answer is kept, so the next launch asks again.

### The volume's own limits

- gp3 allows at most 500 IOPS for each GiB, and 0.25 MiB/s for each IOPS. The settings check both, so AWS does not refuse a launch for them.
- An account has a limit on volumes. AWS refuses the launch then with `VolumeLimitExceeded` or `MaxIOPSLimitExceeded`. pynixd goes on to the next type, because that one may have a disk of its own.

### A trace for people

The log line `ec2_store_place` names the type and the place, `disk` or `volume`, at each launch.

## Failures

| What happens | What pynixd does |
| --- | --- |
| pynixd cannot read what a type has | the new volume, and a line in the log |
| the type has a disk by AWS's words, and the machine shows none | the bootstrap waits, and the machine ends at `bootstrap_deadline`, as today |
| no volume is left in the account | the next type |

## Later: a store in memory

It is not built now, for two reasons. No measurement shows a gain over own disk, and a store of 120 to 190 GiB breaks things that 1,900 GB hide:

- **It fills up.** Each build leaves its inputs, outputs and trees, and the installer collects garbage only on a kept volume. With no room, a restore is skipped, and below 2 GiB the machine gets no builds and still counts as free.
- **The memory needs a limit.** Without `memory_floor_mb`, which the installer does not set, the whole machine runs out. pynixd then repeats the build with fewer and fewer cores and tries no other machine.
- **`slots` is fixed before the type is known.** `/nix` needs about 175 to 190 GiB (estimate, old recipe) and one compile 122 to 126 GiB (measured). Two at once do not fit in 384 GiB.
- **A rule's `limits.memory` changes its meaning:** the kernel counts the files that a build writes to a tmpfs as the build's memory.

It comes back when an edit on a new volume is more than about 10 s slower than on own disk, and we often get machines without a disk.

## Tests

- Pure: the place for a type with a large enough disk, a too small one, none, and an unknown type.
- With the false EC2: one question for the types and not again; a refused type gives way to one with the other place, and its request and its user data agree; a missing right gives the volume, and the next launch asks again; a volume limit gives way to the next type; the old settings ask nothing.
- The settings: both together, with a kept volume, and the two limits of gp3.
- On a real machine: the edit of the engine on `c8g` with a new volume, beside the same edit on `c8gd`.

## Not in this design

- All six disks as one. A restore already takes 5.7 s from S3 on one disk, and a compile waits for no disk.
- A choice by price. pynixd takes the types in the order of the list.
- Other providers than EC2.

## Review

One fresh review, 2026-12-31, of a first version with three places and a setting of its own (`store_by_machine`):

| Finding | Answer |
| --- | --- |
| a store in memory fills up, has no memory limit, and its numbers contradict nixidae/nixidae#2462 | accepted: memory is a later step, with these as its conditions |
| ship own disk or volume first | accepted, and the new setting is gone |
| a wrong setting makes builds wait without end | gone: a volume always works |
| volume limits stop types that need no volume | accepted |
| ask with a filter, not by name | accepted |
| no tag for the place: pynixd ends all machines when it starts | accepted: a log line |

## Steps

1. The two settings together, the question, the choice, and the guide.
2. The trial pool names the types without a disk, and one edit runs on a new volume. Its time decides about memory.
