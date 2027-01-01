# The traces of rented machines

Status: built, off by default. Reviewed once as a design. No rented machine has used it yet. nixidae/nixidae#2494, nixidae/nixidae#1570.

The pynixd of a rented machine makes no spans today. A slow download or a slow import there is a gap in the build's trace. This page says how its spans
reach the collector.

## Wanted

By the maintainer, 2026-12-31: rented builders send their traces to the same collector as the pynixd that rented them.

What must hold:

- **No secret on the machine.** The token of our collector can also read, and a build that breaks out reads what is on the machine.
- **Nothing that the machine says is trusted**: not its name, not its amount.
- **A collector that is slow or gone never slows a build**, and never keeps a machine.
- 100 machines that live an hour are not 100 services in the collector.

## Design

**The controller fetches the spans, and sends them on.** The machine keeps them in memory. Its controller asks for them every 5 s over the connection that it has, writes on them where they are from, and
sends them to `tracing.endpoint` with its own token.

exists: `PeerHealthMonitor` (`pynixd/monitor.py`) asks a machine for its health in the same way. `OtelTracing` (`pynixd/tracing_otel.py`) makes the spans and has a bounded queue. The attempt's
`traceparent` went to the machine with the request for the build alone. None found: a store of ended spans, a sender of spans that another process made.

### Each request carries its span

The transfers of a build named no trace, so a slow download on the machine was a trace of its own. Now the open phase of a build or an operation has its `traceparent` in its `Parts` (`pynixd/operation_parts.py`),
and `Connection.send_request` sends that one when the caller names none. A task that outlives its phase sends none. This helps each builder that runs pynixd, rented or not.

### On the machine

- `KeptSpans` (new, `pynixd/kept_spans.py`) is a `SpanExporter`. The thread of the batch processor gives it the ended spans, it encodes them as OTLP and keeps the bytes. Past `KEPT_BYTES`, 4 MiB or about 14,000 spans, the oldest batch goes.
- pynixd uses it when `tracing.endpoint` is not set and the settings name one controller, with a join ticket (`reverse_initiators`). Of two controllers, the first to ask would get the spans of both. So the spans from before the registration are there too.
- With `tracing.endpoint` set, the machine sends its own spans, as today, and keeps none.
- A build pod (`serve_once`) keeps none: it lives for one build, and the SDK takes 0.14 s to load.
- `PynixdTakeSpans` (operation 121) flushes the processor and answers the oldest batches, up to the `max_bytes` that the request names, and how many spans were dropped. They are gone from the machine then. It is for administrators alone, and is no activity of a client (`WATCHING_OPS`).

A machine whose controller never asks keeps at most 4 MiB, and drops the rest with no line in the log.

### In the controller

`BuilderSpans` (new, `pynixd/builder_spans.py`) runs one loop for each machine of a pool, from its registration to its end. It runs only with `tracing.builders = true` and an endpoint.

1. Every 5 s it sends `PynixdTakeSpans` with `max_bytes` of 256 KiB, over a connection of its own, as the health samples. It refuses an answer that is longer before it reads it, and one with more than that in log lines. After an answer that is no OTLP, the next question comes after 60 s. A machine that does not name the operation gets no loop.
2. One task takes the answers of all machines, one at a time. A thread decodes and rewrites it:
   - The resource is made anew: `service.name` is that of the controller with `-builders` after it, and `pynixd.pool` and `pynixd.machine` say where the spans are from. Nothing of the machine's own resource stays.
   - A span that ends before it starts, ends more than 5 min ahead, or starts more than a day back, goes. The collector keeps its data by day, and a wrong clock would open days.
   - A machine has 200 different span names and 200 different attributes. The next name is `other`, and the next attribute goes. The collector indexes both.
   - A machine with a queue of its own names a span after each build. All are `nested build` here, and `pynixd.drv_path` says which.
   - Each field is copied by name, so a field that this pynixd does not know goes. An event outside the time of its span goes.
   - An answer has 2,000 spans at most, a span 64 attributes and 16 events, and a value 2,000 characters. An empty span takes 2 bytes, so the bytes alone would allow 130,000.
3. It sends the result to the endpoint, with the limit `tracing.export_timeout`. When that fails, the batch is dropped and counted (`pynixd_tracing_builder_spans_dropped_total`, with what the machines dropped), and nobody sends it again. The
   next one goes after 60 s.

So one machine sends 50 KiB/s at most, about 170 spans each second. Four answers wait for the collector at most. Then the loops wait too, so a slow collector leaves the spans on the machines, which drop what is too old.

All machines together may send 100 MB at once, and 500 MB more on each day, 30 times what a busy day is expected to make. Past it their spans are dropped and counted, and the log says so once (`builder_spans_over_the_limit`). The limit for each machine alone would allow 170 GB with 38 machines. A restart of the controller gives 100 MB again and not a new day: dynhetz started pynixd 27 times in three days of December 2026.

**The last spans.** When the controller removes a machine, it asks after the last build has ended and before the connection closes, until the machine has no more, for 2 s at most. While the collector does not answer, it does not ask.
The provisioner ends one machine after the other, so 20 machines that all fall silent hold it for 40 s, and so does a hand-over, which lets each builder go in turn. A machine with a notice is asked every 5 s until it goes, so it loses the last 5 s. A machine that is lost loses the same. After a
restart of the controller, the machines it finds are ended with nothing asked.

### Settings

| setting | default | |
| --- | --- | --- |
| `tracing.builders` | `false` | fetch the spans of rented machines, and send them with this pynixd's own. It needs `tracing.endpoint` |

The other numbers are constants. A machine needs no setting.

## How much this is

dynhetz rented 1 to 38 machines on a day from 20 to 31 December 2026, 147 in all, and each lived 9 to 68 min on average. A span takes 295 bytes encoded. A build there makes about 30 spans with its transfers (a guess, to measure before this goes live), so 38 machines
with 50 builds each are 57,000 spans or 17 MB on a day. **Before `tracing.builders` is turned on for a host, the owner of its collector hears the expected number of machines.**

No sampling. A sampled attempt makes sampled children on the machine by itself, as the `traceparent` carries that bit, so a sampler in the controller would hold there too.

## Waits

| Who waits, for what | What ends it | It raises or dies | It never answers | The one who waits is cancelled |
| --- | --- | --- | --- | --- |
| The loop, for the answer of the machine | the answer | one line in the log, next round after 60 s | 10 s, then as an error | the store closes: the loop ends |
| The loop, for a place before the collector | an answer goes out | – | the collector's limits, and 60 s after each failure | as above |
| The one task, for the collector | its answer | dropped and counted, next after 60 s | `tracing.export_timeout` | the daemon stops, and what waits is lost |
| The end of a machine, for the last spans | the machine has no more | logged, the end goes on | 2 s | the provisioner stops |
| The machine's operation, for its processor | the flush, which only encodes into memory | the batch counts as dropped | – | the session ends |

No build, no client and no launch waits for a span.

## Old and new together

- An older machine does not name `PynixdTakeSpans`. It gives no spans, as today.
- An older controller never asks. The machine keeps 4 MiB.

## What a hostile machine can do

It can invent spans, also in a trace that it knows the id of, up to 50 KiB/s and the limit of all machines. Then the other machines lose spans too. Each carries its pool and its machine, which it cannot change, and a `service.name` that the queries of the guide leave out. It reaches the collector with nothing else, and reads nothing from it.

## Refused

| | why |
| --- | --- |
| A token for the collector in the join ticket | the collector must be open to each address, has no limit on amount, and cannot take one token back alone |
| The machine sends to a port of its controller | one more thing that listens, with its own proof of who sends. The connection has that already |
| The spans in the stream of health samples | a stream has no way to say how much the controller takes, and a sample must not wait behind 256 KiB |
| A line for each machine as `service.name` | the collector makes a stream of each |
| A list of the names that a machine may send | a newer machine has names that this pynixd does not know. The number bounds the index as well |
| Send a failed batch again | it needs a queue in the controller. The machine's memory is the queue |

## Tests

| test | planted fault |
| --- | --- |
| The build and its transfers on a rented machine are in the build's trace, with pool and machine, over a real reverse connection | the resource of the machine stays. A request without its phase |
| Spans from before the registration arrive | |
| The machine keeps 4 MiB and drops the oldest | no limit |
| An answer over `max_bytes`, a broken answer, a time far ahead, a long name | each check left out |
| A collector that never answers: a build goes on, the machine ends in time, the batch is counted | no time limit |
| Two machines share one limit, and time gives more, up to a top | no limit. No growth. No top. What is dropped is not counted |
| The last spans come before the end | the last question left out |
| The idle guard of the machine sees no client | the operation left out of `WATCHING_OPS` |
| A machine without the operation, and one with its own endpoint, are not asked | |

## Steps

1. The machine: `KeptSpans`, the operation. Built.
2. Each request carries its span. Built.
3. The controller: `BuilderSpans`, `tracing.builders`, the last question. Built.
4. Measure the spans of a day on one pool of dynhetz, say the number to the owner of the collector, then turn it on.
