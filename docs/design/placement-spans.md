# Placement decisions as spans (design)

Status: decided by the maintainer on 2026-12-31, built. The tables are still there (below). It replaces the placement
trace in the store database (nixidae/nixidae#1070).

## The problem

With `placement_trace.enabled`, pynixd writes each decision of the scheduler to two tables of the store
database: `PynixdPlacementDecision`, and `PynixdPlacementCandidate` with one row for each store that it looked at.
pynixd never reads them. People do, and `loadtest/loadtest.py`.

SQLite takes one writer at a time. So these rows wait in one queue with the registration of paths, which each build
needs. On dynhetz they were 2.7 million rows of 394 MB for 7 days.

The spans of a build (`pynixd/tracing_otel.py`) already hold a part of it: `wait` with its reason, and `attempt`
with its store. They have no list of the stores, and no scores.

## What stays in the database

- `PynixdBuildObservation` and its tables: the scheduler reads them for each estimate.
- `PynixdHeldBy`: the collector reads it.

## The span

One span `placement` for each decision, a child of the build's span. It starts and ends at the time of the decision. Its
attributes, each with the prefix `pynixd.`:

| attribute | from |
| --- | --- |
| `build.id`, `drv_path`, `name`, `system`, `shape` | the build. So a query needs no join with the build's span |
| `attempt`, `pass` | the attempt, and the pass of the scheduler |
| `outcome` | `assigned`, `waiting`, `failed` or `cancelled` |
| `reason`, `store` | why, and the chosen store |
| `queued_ms`, `expected_build_ms` | how long the build waited, and what the history expects |
| `prefer_local`, `local_can_build`, `local_slot_full`, `local_wait_ms` | what the scheduler knew of the local store |
| `weights` | the settings of the ranking, as JSON |
| `candidates` | the stores, as one JSON list |

Each item of `candidates` has the fields of today's `PynixdPlacementCandidate` with the same names, and leaves out the
ones with no value.

**When.** By the rule of today (`PlacementTrace.due`), which stays: each decision that is not `waiting`, a `waiting` one whose
outcome, reason or store changed, and the same one again after `repeat_interval`, 30 s. The repeats show how scores and
room change during a long wait, and a `wait` span comes only at its end. They were 7,999 of 150,000 decisions in 3.4 days.

A score of minus infinity (a store with priority 0) becomes `null`: JSON has no such number.

A decision `failed` or `cancelled` can come after the build's span ended. It is sent all the same: a trace may get a late child.

`weights` is the same in each span of a process. It stays there, because a process can live longer than its first span. The collector
stores a column with one value once per block.

**Refused: one span for each store.** It is 4.5 times the number of spans on dynhetz, and each needs the build's fields again.
VictoriaTraces takes the list apart in a query (below).

**Refused: events on the build's span.** They arrive only when the build ends, and a build that waits for hours is
the one to look at.

## What a build cost

The table joins a decision to `PynixdBuildObservation` by `observationId`. In a trace, `attempt` is beside `placement`
under the same build. One trace holds every build of a client's request, so `trace_id` alone does not join them. Their
`parent_span_id` and `pynixd.attempt` do. Both also name the build and the derivation.

The executor puts the figures on the running attempt when the builder answers (`note_cost`), so an attempt that
the kernel killed has them too: today only the last attempt gets some. `_record_observation` adds the row. New are `pynixd.build_ms`, `inputs_ms`, `pull_ms`,
`cpu_user_ms`, `cpu_system_ms`, `io_read_bytes`,
`io_write_bytes`, `cpu_stall_ms`, `memory_stall_ms`, `io_stall_ms`, and `observation`, the id of the row. The row has no
derivation path, so the id is the one way to its samples. The attribute `pynixd.placement_decision` goes.

## Settings

- `placement_trace.enabled` keeps its name and its default, off: a decision costs work on the event loop, and
  the scheduler then prices each store for each build. It needs `tracing.endpoint`. With none, pynixd logs one
  warning at its start.
- `placement_trace.max_age`, `sweep_interval` and `sweep_chunk` stay until the tables are empty (below).
- `flush_interval` and `buffer_limit` go. A configuration that names one fails its check, as with each setting that goes
  ([](../guides/upgrades.md)).
- `tracing.queue_size` gets the default 8,192 (below).
- With no collector, `developer.trace = [ "scheduling" ]` writes each decision to the log, as today.

## Limits

- **A full queue.** The exporter holds `tracing.queue_size` spans, 2,048 today, and a full queue drops spans with no word. In
  3 days, dynhetz sent up to 6,072 spans in 5 s, and more than 2,048 in 2,096 of 37,242 such times. So a collector that is slow for
  2 s at such a time costs spans already now. The default becomes 8,192: 7 s at the peak. A counter,
  `pynixd_tracing_spans_dropped_total`, and one log line a minute say when it is not enough. The counter has the spans that
  the collector did not take too. Decisions are 0.8 % of the spans.
- **A client that says "not sampled".** Its `traceparent` counts for the build that it asks for, so that build sends no span.
  The tables had its decisions. On dynhetz that is rare or absent: about 232,000 placements
  in the tables for a week, and as many `attempt` spans in the collector.
- **Size.** A list has 1.6 kB of JSON (the largest: 2.7 kB), and `weights` 0.6 kB: about 100 MB a day before
  compression. The collector takes 2 MiB for a span, and the SDK sends 512 spans at a time.
- **No collector, no trace.** When it is down, the exporter tries for `export_timeout`, and then the spans
  are lost. The build history does not depend on it.
- **How long.** The collector decides. sg1 keeps 7 days, as the tables did.
- **The event loop** makes the JSON. That took 56 µs for a decision, on a busy host.

## How to ask

VictoriaTraces answers LogsQL at `/select/logsql/query`. Checked on sg1 with a list made in the query: a week of
40 million spans is counted in 0.4 s.

Why each decision for one derivation went where it did:

```
_time:7d name:="placement" "span_attr:pynixd.drv_path":="/nix/store/…-hello.drv"
| unroll by ("span_attr:pynixd.candidates") | unpack_json from "span_attr:pynixd.candidates"
| fields _time, "span_attr:pynixd.outcome", storeId, rank, reason, finalScore, totalMs
```

How often each store was left out, and why:

```
_time:1d name:="placement"
| unroll by ("span_attr:pynixd.candidates") | unpack_json from "span_attr:pynixd.candidates"
| filter -rank:* | stats by (storeId, reason) count() n | sort by (n desc)
```

[](../guides/monitoring.md) gets both. A comparison of the expected with the real time needs two spans of one trace: a
script asks for both and joins them by `parent_span_id` and `pynixd.attempt` (`loadtest/traces.py`).

## The load test

`loadtest.py` writes `trace.jsonl` from a copy of the store database. It gets `--traces-url` and `--traces-token-file`, and
asks the collector for the `placement` and `attempt` spans of the derivations of the run, 50 at a time: a query may have 16 KiB. Spans arrive late, so it asks again until each build that pynixd built or failed has its `attempt`, at
most 30 s. Without a URL it writes no `trace.jsonl` and says so; the
check `off_declared` then has no peak memory, as today without a database.

## How the tables go

A drop of the tables is a schema step that an older pynixd cannot read. A hand-over refuses such a step, so the
switch is a restart, which ends the running builds. And no older pynixd starts on that database again. That is too much for two tables that
nobody reads. So:

1. **This version writes no row.** A loop of its own, every `sweep_interval`, deletes the rows older than `max_age` in chunks of 500
   decisions, also when `placement_trace` is off. It reads first, so an empty table costs one read. It never stops for good: an older
   pynixd, as the other process of a hand-over or after a rollback, still writes rows. The rows that are there stay readable for their 7 days.
2. **The next schema step that is not additive** drops both. An issue names it. A host that skips this version comes there with full
   tables, and 394 MB in one statement would hold the write lock. So that step empties them in chunks first.

A move to another database (`database_move.py`) copies both until then. A relay's records are swept while it runs as a relay.

The pages of the free rows stay in the file, and later rows use them.

## What ends each wait

Nothing here waits. The scheduler hands a span to the exporter's queue, which drops when it is full. The sweep waits for the
write queue as today.

## Tests

- Unit: a decision gives one span with the fields of the table; the JSON has each candidate, and `null` for minus infinity; off, or
  no endpoint, gives none and costs no estimate; `failed` and `cancelled` give one after the build's span ended.
- Unit: with `developer.trace = [ "builds" ]` the span is still sent. `LoggedBuildTrace` and `LoggedTracing` override each method
  of their bases (today `LoggedTracing` loses `span`).
- Unit: a killed attempt has its figures. A full queue counts what it drops.
- Unit, both engines: the sweep empties the tables with `placement_trace` off, and takes rows that come later.
- Functional, against a real VictoriaTraces (`tests/_conftest/victoriatraces.py`): both queries of this page answer.
- Not done: an old pynixd that still writes rows, beside this one. The unit test of the sweep writes such rows itself.
- Before and after on dynhetz: the lock time of the trace in `db_crossings`, and the loop time of a pass.
