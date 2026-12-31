# The zone of a rented machine, by price

Status (2026-12-31): reviewed once. Not built. nixidae/nixidae#2482, nixidae/nixidae#2465.

A launch on EC2 names a machine type and no zone. EC2 then picks a zone, and it does not pick the cheapest one.
This page lets pynixd ask for today's spot prices and try the cheapest zones first.

## Wanted

By the maintainer, 2026-12-31: a pool that keeps no volume always takes the cheapest zone. A rented volume is temporary, for a type with no disk of its own.

Nothing ties such a pool to a zone. Its trees and inputs are in a bucket, which belongs to the region.

## Measured

Spot, $ an hour, `eu-north-1`, 14 days to 2026-12-31, each machine with 192 cores:

| type | zone a | zone b | zone c |
| --- | --- | --- | --- |
| `c8gd.metal-48xl` | 3.02 to 4.15 | 1.02 | not offered |
| `c8gd.48xlarge` | 2.63 to 3.64 | 1.03 to 1.19 | not offered |
| `m8gd.metal-48xl` | 3.41 to 4.82 | not offered | 1.18 |

- EC2 gave zone a at both launches of `c8gd` that day.
- A refused type costs 0.8 s: at 05:17:39 a launch asked for five types, one after the other, and had its machine 4.5 s later.

Not known: whether zone b has the machines. A low, flat price is a hint of free capacity, not a proof.

## Design

### The order: rounds

A place is a type and a zone. A launch goes in rounds:

1. Each type in the order of the list, in its cheapest zone.
2. Each type again, in its second cheapest zone. And so on.

So the list still decides between types, and a dear zone comes after the cheap zone of every type. With the ARM pool today: `c8gd.metal-48xl` in b ($1.02), `c8gd.48xlarge` in b ($1.04), `c8g.metal-48xl` in a ($0.82 and a volume), and `c8gd.metal-48xl` in a ($3.03) only in the second round.

There is no setting. The price of a new volume does not matter here: it is the same in each zone.

A type with no known price keeps its position in the first round, without a zone, as today.

### What pynixd asks AWS

`DescribeSpotPriceHistory` for the template's types, `Linux/UNIX`, with now as the start and the end. A start time also gives the last change before it, so this is the price now. pynixd reads all pages and keeps the newest row for each type and zone.

- It runs at the same time as the question about the disks. That one is asked once for each process, so a later launch waits for the prices alone, unless they are fresh.
- pynixd keeps the prices of a type for 10 minutes. An answer with a failed page is no answer.
- The launch waits at most 5 s. Credentials are read before the limit starts, as that runs in a thread.
- With no answer (the right `ec2:DescribeSpotPriceHistory` is missing, or AWS is slow), the launch goes on as today: the types in order, no zone. The log says so, as `ec2_prices_unknown`.

### Who does not ask

- A launch onto a kept volume: the volume decides the zone. When that zone has no capacity, the launch goes on without the volume, and then it asks for prices as any other.
- A template with a `subnet_id`: the subnet decides the zone.

### Refused places

| EC2 answers | pynixd |
| --- | --- |
| a code of `NO_CAPACITY` | the next place |
| `InsufficientVolumeCapacity`, new | the next place: it is about the zone |
| the default VPC has no subnet in the zone | the next place |
| `MaxSpotInstanceCountExceeded`, `VcpuLimitExceeded` | skips the other zones of that type: the limit belongs to the account |
| `VolumeLimitExceeded`, `MaxIOPSLimitExceeded` | skips each place that needs a new volume: the limit belongs to the account |
| any other code, or no answer | ends the launch with an error, as today |

- **No subnet.** AWS's documentation names no code for it. One report has `InvalidInput` with the words "No default subnet for availability zone". pynixd matches the code and the words together, as `InvalidInput` alone also means a wrong setting. When every place ends this way, the launch tries the types once more with no zone.
- **Only `Unsupported`.** The price list names only zones that offer the type. So when each answer is `Unsupported`, a setting is wrong, and the launch fails with that error in place of "none free now".
- **A limit in time.** The big x86_64 templates have 16 types, so up to 48 places and 38 s. The provisioner waits for a launch before it does anything else for any pool. So a launch begins no new call after 20 s, and never ends one that runs.

### No second machine

A call with no answer may have started a machine. So a launch never goes to the next place after it: it ends with an error, and the machine is found by its tags later. That is so today, and it is now a rule, because there are more places to go on to.

`client_token` becomes one per type and zone. EC2 refuses a token that comes again with other parameters, and a token is valid in one zone alone when the call names a zone.

### A trace for people

A log line at each launch names the type, the zone that EC2 gave, and the price that pynixd expected.

## Tests

- Pure: the rounds; a type with no price; one zone; no prices at all; the newest row wins.
- With the false EC2: a refused place gives way to the next type, not to the next zone; each row of the table above; a timeout and a 500 at the first place end the launch with one call; two places have two tokens; no right gives today's requests; a kept volume and a subnet ask nothing, and the launch after `store_volume_skipped` asks; the second launch within 10 minutes does not ask; the limit of 20 s.
- On a real machine: two engine edits. The log and EC2 must name the same zone.

## Refused ideas

- **All places in one list by price, with a setting.** The price would then choose the type too, and needs the price of the volume and lists of equally fast types. No launch so far would have been cheaper than with the rounds. It comes back when a log shows one.
- **EC2 Fleet of type `instant`.** One call chooses the type and the zone by price and free capacity. It needs launch templates, which outlive the launch, a user data for each place of the store, and more rights. It comes back when many launches run into the limit of 20 s.
- **Zones written in the settings.** Prices move: zone a was the cheap one for `c8g` on the same day.
- **To remember refused places.** It would save some seconds for each launch. Not before the log shows how often zone b refuses.

## Review

One fresh review, 2026-12-31, of a version that finished all zones of a type first and had the setting `cheapest_first`:

| Finding | Answer |
| --- | --- |
| a zone with no default subnet stops the pool | accepted: the next place |
| a type's dear zone comes before the next type's cheap one | accepted: rounds |
| the setting, the 5 % for an own disk and the volume's price can wait | accepted: gone |
| up to 48 calls block the provisioner | accepted: 20 s |
| a wrong setting hides behind "none free" | accepted: only `Unsupported` is an error |
| volume limits belong to the account | accepted |
| a token per zone does not stop a second machine | accepted: the rule about calls with no answer |

## Steps

1. The rounds, the question, the log, and the guide with the new right.
2. Two engine edits on a real machine, and the zones of the next days in the log.
