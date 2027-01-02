# Watch pynixd

Three views: `pynixd state` for now, metrics for the trend, and traces for one slow
build.

## What it does now

```console
$ sudo pynixd state
```

On a terminal this prints tables. In a pipe it prints JSON, so `jq` works. Pick a
part with `--section`, which you can repeat:

| section | shows |
| --- | --- |
| `queue`, `builds` | the builds that run or wait, and what a waiting one waits for |
| `stores` | each store: healthy or not, if it still starts or why its start failed, the build limit and the reason for it, and the pass of `deferred_optimise` if it is on |
| `clients`, `sessions` | who is connected, and the operation that each one runs |
| `upstream` | operations that wait for a store, and for how long it is silent |
| `transfers`, `totals` | bytes and counts since the start |
| `experiments` | the experiments that are on |
| `provisioning` | the machines that pynixd started |
| `gc` | the collector: how full the store is, its limits, and its last pass |
| `loop` | the longest time that pynixd answered nobody: lately, and since the start |
| `database` | who has a connection of the store database now, or the turn to write (`kind` is `write`), and how many wait |
| `benchmark` | the memory of the pynixd process |

`--federated` also asks the other pynixd instances. Only a user that Nix trusts
gets an answer.

When pynixd starts, it opens its builders and caches at the same time. Builds and questions to
the caches wait until each of these stores is open or has failed, but at most 30 seconds. After that,
pynixd works without the slow ones and uses each one when it is ready. These lines in
[the log](#the-log) name them:

| log line | level | says |
| --- | --- | --- |
| `stores_opened` | `INFO` | every store is open or has failed |
| `stores_opened_without` | `WARNING` | 30 seconds passed, and `stores` still start |
| `store_start_failed` | `WARNING` | one store failed to start, with its `error` |
| `store_start_recovered` | `INFO` | a store that failed before is open now |

## Metrics and traces

```{literalinclude} monitoring.nix
:language: nix
```

`metrics.enable` serves Prometheus metrics on the loopback, and leaves the
[binary cache](binary-cache.md) off. Anyone who reaches the port can read them.

Start with these:

| metric | tells you |
| --- | --- |
| `pynixd_build_queue_size` | how many builds wait and run |
| `pynixd_builds_waiting` | why builds wait |
| `pynixd_drv_hash_rows_total` | the hashes of derivations that pynixd keeps over a restart. After a restart, `result="read"` rises and `missing` stays low. If `failed` rises, look for `drv_hash_table_failed` and `drv_hash_rows_not_written` in the log: pynixd works, but the first evaluation after a start is slow |
| `pynixd_unsynced_paths` | the new paths that are not on the disk yet. It falls each minute. If it only rises, the disk is too slow. If it stays at one number above 0, a sync failed: look for `background_sync_failed` in the log |
| `pynixd_builds_completed_total` | builds that worked and failed |
| `pynixd_builds_got_nowhere_total` | builds that pynixd took from a store with too little memory for them: they read their own files from its disk again and again ([how](../design/builds-that-get-nowhere.md)) |
| `pynixd_store_healthy` | 0 for a store that pynixd cannot use |
| `pynixd_store_build_limit` | the build limit of each store |
| `pynixd_store_build_memory_available_bytes` | the memory that the builds of each store may still use. `pynixd_store_build_memory_bytes` is the most they may use. Compare it with `pynixd_store_memory_available_bytes`, the free memory of the whole machine: if that is much higher, the limit of the builds' cgroup holds the builds back |
| `pynixd_gc_last_success_timestamp_seconds` | when the collector last finished |
| `pynixd_server_plugin_runs` | 0 for a plugin of `server_plugins` that failed or did not load. `pynixd_ssh_source_keys` and `pynixd_ssh_source_replaced_timestamp_seconds` say how many SSH keys it names, and since when |
| `pynixd_gc_roots_waiting` | 1 for a plugin whose GC roots pynixd does not know yet. No collection deletes meanwhile, so the disk can fill up. `pynixd_gc_roots_paths` and `pynixd_gc_roots_replaced_timestamp_seconds` say how many store paths it names, and since when |
| `pynixd_event_loop_lag_seconds` | how late pynixd answers |
| `pynixd_tracing_spans_dropped_total` | trace spans lost because the collector is slow, down or refuses them |
| `pynixd_tracing_builder_spans_dropped_total` | the same for the spans of rented machines, with those that a machine dropped and those that pynixd refused |
| `pynixd_worker_thread_wait_seconds_total` | if file work waits because all worker threads are taken |
| `pynixd_worker_thread_seconds_total` | what the worker threads do, by `use`. The database has its own threads |
| `pynixd_db_use_seconds_total` | where the time of the store database goes, by `use` and `kind`. [Slow operations](#why-an-operation-was-slow) explains the kinds |
| `pynixd_db_uses_total` | how many uses of the database were `ok`, `failed` or `cancelled` |
| `pynixd_python_gc_duration_seconds` | how long Python's memory collector stopped pynixd |

`/healthz` on the same port answers 200 while pynixd works, and names the part that
fails. `/readyz` says if pynixd can take clients. It gives the same answer, except while
pynixd waits for another one, and then it answers 503. It waits when the other one
[holds the lease](postgres.md#two-pynixd-on-one-store) of the database, or when
[its tables are too old](upgrades.md#two-pynixd-on-one-store) and `migrate = false`.

These metrics show [what pynixd copies](remote-builders.md) to and from its builders.
Each has the label `store_id`, except `pynixd_outputs_deferred_total`:

| metric | tells you |
| --- | --- |
| `pynixd_store_transfer_nar_bytes_total` | the size of the paths that moved, in each `direction` |
| `pynixd_store_delta_nar_bytes_total` | the part of that size that went as deltas |
| `pynixd_store_delta_wire_bytes_total` | the bytes that the link carried for those deltas |
| `pynixd_store_delta_fallbacks_total` | deltas that failed, so pynixd sent the whole path |
| `pynixd_outputs_deferred_total` | outputs that stayed on their builder |
| `pynixd_fixed_input_fetches_total` | large sources that builders tried to download themselves; `result` is `fetched`, `failed` or `dropped` |

No metric counts the inputs that stay in a cache. The log has a line
`build_inputs_deferred` for each such build, at the level `INFO`.

With [the whole store in a bucket](s3.md#the-whole-store-in-a-bucket),
`pynixd_bucket_lost_total` counts the paths whose object disappeared from the bucket.
Its label `result` says what pynixd did: `dropped`, `restored` or `kept`. Make an
alert for `kept`: each read of such a path fails until you repair it. The log event
`bucket_object_lost` names the path.

`tracing.endpoint` takes the address of an OpenTelemetry collector that speaks
OTLP over HTTP. Each build becomes a trace, with a span for the wait, the inputs,
the build and the outputs. `tracing.bearer_token_file` holds a token.

A machine that pynixd [rents](cloud-builders.md) has no collector. With `tracing.builders = true`, pynixd fetches its
spans every 5 seconds and sends them too. They show what the machine did in each part of a build: the downloads, the
import, the build. Their `service.name` has `-builders` after your `tracing.service_name`, and `pynixd.pool` and
`pynixd.machine` name the machine. A build on such a machine can invent spans, so do not make an alert from them.
All these machines together may send 100 MB at once and 500 MB a day. pynixd drops what is over that, and logs
`builder_spans_over_the_limit`.

(why-a-build-went-there)=
### Why a build went there

With `placement_trace.enabled = true`, each decision of the scheduler is a span `placement` beside the
build's `attempt`. It needs `tracing.endpoint`. The span has:

- `pynixd.outcome`: `assigned`, `waiting`, `failed` or `cancelled`;
- `pynixd.reason` and `pynixd.store`: why, and the chosen store;
- `pynixd.candidates`: a list in JSON of each store that pynixd looked at, with each part of its score. A store
  that was left out has a `reason` and no `rank`.

A build that waits sends a decision when its reason changes, and every 30 seconds. So you see a build that waits now,
and not only when it ends.

VictoriaTraces can take the list apart. In these queries, `pynixd` is your `tracing.service_name`. This LogsQL query, for `/select/logsql/query`, answers why one build
went where it did:

```
_time:7d "resource_attr:service.name":="pynixd" name:="placement"
"span_attr:pynixd.drv_path":="/nix/store/…-hello.drv"
| unroll by ("span_attr:pynixd.candidates") | unpack_json from "span_attr:pynixd.candidates"
| fields _time, "span_attr:pynixd.outcome", storeId, rank, reason, finalScore, totalMs
```

And this one counts how often each store was left out, and why:

```
_time:1d "resource_attr:service.name":="pynixd" name:="placement"
| unroll by ("span_attr:pynixd.candidates") | unpack_json from "span_attr:pynixd.candidates"
| filter storeId:* -rank:* | stats by (storeId, reason) count() n | sort by (n desc)
```

`totalMs` is what pynixd expected of the store. What the build cost is on `attempt`: `pynixd.build_ms`,
`pynixd.inputs_ms`, `pynixd.pull_ms`, `pynixd.peak_memory_bytes`, the processor time, the bytes read and written, and
how long it waited for processor, memory and disk (`pynixd.cpu_stall_ms`, `pynixd.memory_stall_ms`,
`pynixd.io_stall_ms`). `inputs_ms` has parts: the machine downloads from its own caches (`pynixd.fetch_ms`), this
store gets what it must send, or an output goes from one builder to another (`pynixd.import_ms`), another build sends the same path (`pynixd.wait_ms`), and the bytes
cross the network (`pynixd.send_ms`). `pynixd.receive_ms` is that last part of `pull_ms`. An attempt that failed or ran out of memory has what its builder measured. A build pod that ran out
of memory has none.

`attempt` and `placement` belong together when their parent span and their `pynixd.attempt` are the same. The trace alone does
not say it: one trace has every build of a request.

A client that sends a `traceparent` with the flag "not sampled" gets no spans for its builds.

(why-an-operation-was-slow)=
### Why an operation was slow

An operation that is not a build or a transfer gets a trace when it takes
`tracing.slow_op_seconds` (1 second) or fails. Its span, each build phase and each slow
`root goal` have attributes that say what the time went to:

| attribute | is high when |
| --- | --- |
| `pynixd.parts.write_queue_ms` | other writes of pynixd were in front |
| `pynixd.parts.write_lock_ms` | another process, such as a Nix command, had the database locked |
| `pynixd.parts.connection_ms` | all connections that read the database were taken |
| `pynixd.parts.sqlite_ms` | SQLite itself was slow, or the disk |
| `pynixd.parts.loop_ms` | the event loop was busy |
| `pynixd.parts.caller_ms` | pynixd did other work while it had a connection |
| `pynixd.parts.shared_read_ms` | another request did the same read, and this one waited for it |
| `pynixd.parts.worker_thread_ms` | all worker threads were taken |
| `pynixd.parts.in_thread_ms` | the files, the hashes or a lock of a path took the time |
| `pynixd.parts.import_slot_ms` | too many downloads ran at once |
| `pynixd.parts.shared_import_ms` | another request downloaded the same path |
| `pynixd.parts.store_connection_ms` | all connections to a builder or a cache were taken |
| `pynixd.parts.store_answer_ms` | a builder was slow to say which inputs it has, or loaded them from its caches first |
| `pynixd.parts.cache_answer_ms` | a cache was slow to say whether it has a path |
| `pynixd.parts.cache_download_ms` | the download from a cache was slow |

`pynixd.parts.db_uses` counts the uses of the database. Work runs in parallel, so a sum can
be longer than the operation. The 20 longest parts of 25 ms or more are child spans.
`pynixd.parts.behind` on one names the write that was in front. A slow part of no operation, such
as one of a background task, is a trace of its own.

### Python's memory collector

Python's memory collector stops the whole process while it runs. Each full collection,
and each other one of 10 ms or more, is a trace of its own: `python memory collection`.
Compare its time with a slow operation or build. Its attributes start with
`pynixd.python_gc.`:

- `generation`: 2 for a full collection.
- `collected` and `uncollectable`: how many objects.
- `rss_bytes`: the memory of pynixd when the span was sent, usually less than a second
  later. macOS has no such number.
- `count0` to `count2`: Python's own counters at that time (`gc.get_count`).

`stall_traceback_seconds = 0` turns off these traces and the metric
`pynixd_python_gc_duration_seconds`.

### When pynixd stands still

When its event loop does not run for some seconds, pynixd writes the stack of each
thread to its log, or to `stall_traceback_path`. The second line says where the time went:

```
In the last 3.1s the loop's thread ran for 0.1s, waited 2.6s for a free CPU and 0.3s for the disk, and read 212 pages of memory back from the disk
```

- It ran: the stack names what computes.
- It waited for a CPU: the machine has more to do than it can, and the builds take the time.
- It waited for the disk, or read pages back: the machine is short of memory, and a part of pynixd was swapped out or dropped.
- None of these: another thread held Python's lock, or the call in the stack waits.

Look for a line `garbage collection of generation 2 took` with the same time. Python's own memory collection then was the
stall, and the stack only names the line where the thread went on after it. A collection takes seconds when a part of
pynixd's memory is in swap.

The time for the disk is unknown unless the kernel counts it (`kernel.task_delayacct = 1`).

## Time after the build

A builder still has work when the build program ends: it scans the outputs for
references, hashes them and registers them. For a large output this can take
minutes. The time of each step is in two places:

- the trace: attributes of the `attempt` span, such as
  `pynixd.outputs.refscan_ms`. `pynixd.outputs.total_ms` is the whole time;
- the log: a line `output_times` for each build, at the level `INFO`.

{class}`OutputTimes <nix_daemon_protocol.build_resources.OutputTimes>` lists the
steps. There is no setting. The times come only from a machine where pynixd
[manages the store](no-daemon.md): a `nix-daemon` does not report them.

The trace also has the processor time of some steps, such as
`pynixd.outputs.refscan_cpu.user_ms`. It counts the whole pynixd process, so other builds
count too.

`optimise_ms` is the time that `auto-optimise-store` takes. For an output with very many
files it can be more than a minute. Set `stores.local.deferred_optimise = true` on a
builder that manages its store, or `deferred_optimise = true` in a
[pool](cloud-builders.md), and pynixd links the files after the build answers. Until then
they take their full size on the disk. The pass waits while a build runs, so on a busy
builder the files stay unlinked for longer. This is an experiment.
`pynixd state --federated --section stores` shows the pass of each builder.

## The log

```console
$ journalctl --unit pynixd
```

Each line is one event with its fields. The default level is `WARNING`. `INFO`
shows each build and each connection. To drop some of the events, name a filter in
Python with [`plugins`](../settings.md).

### When the store database is locked

One writer at a time can change the SQLite database of the store. Two events, both at
the level `WARNING`, say who keeps the others out:

| event | means |
| --- | --- |
| `db_write_lock_held` | a transaction of pynixd held the lock for more than a second. `holder` names it, and `held_s` is the time |
| `db_write_lock_timeout` | `writer` has waited `waited_s` seconds for the lock. `holder` names the transaction of pynixd that has it, or the process ID and the command of a program outside pynixd |

The writers of pynixd wait in one queue. To register a path, pynixd waits for up to five
minutes, and the event comes every 30 seconds in that time. So one line does not mean that
a build failed. After five minutes the write fails, and its error names the holder too. All
other writes wait for 30 seconds.

### When the write-ahead log grows

SQLite writes each change to `db.sqlite-wal` first. pynixd copies that file into the
database when it holds about 160 MB, and SQLite then uses it from its start again. Two events, both at the
level `WARNING` and at most every ten minutes, say that this does not work:

| event | means |
| --- | --- |
| `db_wal_grows` | the file is over about 480 MB, because a program reads or writes the database and does not end. `pages` is its size, in pages of 4 KiB |
| `db_checkpoint_loop_failed` | the copy failed. pynixd tries again. Until it works, the writers copy the file themselves, and a client can wait for that |

For `db_wal_grows`, look for a program outside pynixd that has the database open, such as a
`sqlite3` shell: `sudo fuser --verbose /nix/var/nix/db/db.sqlite`.

### When reads of the store database wait

All reads of pynixd share eight connections to that database, and the writes have one more. When the eight are all in
use, the next read waits, a client's request too. The event `db_slots_waited_for`, at the level
`WARNING`, comes when a caller waited for more than a second, or when many short waits come to more
than ten seconds together. It covers the time until
nobody waited, or the last ten seconds when `over` is `false`:

| field | means |
| --- | --- |
| `longest_wait_s`, `longest_waiter` | the longest wait, and who waited |
| `waits`, `waited_s`, `most_waiting` | how many callers waited, for how many seconds together, and how many at once |
| `episode_s` | the seconds that the line covers, up to the time of the line |
| `users` | who had the connections: the query and who asked for it, how often, and for how many seconds together. The eight largest, the largest first |
| `held_s` | the seconds of all users together |

A few `checkouts` with a large `held_s` are long holders. Thousands of `checkouts` are a
burst of short reads. When the `held_s` of the line is much smaller than `slots` times
`episode_s`, connections were free and pynixd was late to hand them over: its event loop
was busy.

The event `db_slots_held`, at the same level, comes when somebody has a connection, or the turn to
write, for more than ten seconds, and again at least every ten seconds. `holders` names each of them, with `held_s` in seconds, and `waiting` says how many
callers wait. With `waiting` 0, a pass of pynixd reads much and harms nobody. A disk that
answers nothing looks the same, but `held_s` never ends, and `waiting` rises.

The metrics `pynixd_store_db_slots_in_use`, `pynixd_store_db_slot_waiters` and
`pynixd_store_db_slot_wait_seconds_total` show the same with no names. Their label `kind` is `pool` for the
connections that read, and `write` for the turn to write: SQLite lets one write at a time.

pynixd writes the time of last use of a path behind all other writes. `pynixd_store_db_soon_waiting` says how
many such statements wait. `pynixd_store_db_soon_dropped_total` counts those that the database refused. The
event `db_soon_dropped` has the error, at most once in a minute. pynixd writes these times again later.

### Change the connections and their memory

A store that pynixd manages, with its database in SQLite, takes these settings:

```json
{ "stores": { "local": { "sqlite": { "readers": 16, "writer_cache_mib": 16 } } } }
```

- `readers` is how many connections read. Add some when `db_slots_waited_for` names many short reads. When it names one long
  holder, more readers hide it for a while and do not repair it. Each reader is a thread.
- `writer_cache_mib` is how much of the database the writing connection keeps in memory. It helps when the
  event `db_crossings`, which the log has once a minute at the level `INFO`, shows a large first number of `read_kib` for `register_valid_paths`: that is what the writes read from the disk before their
  COMMIT. The second number is what COMMIT reads, and no cache changes it.
- `reader_cache_mib` is the same for **each** reader. Each write empties it, so it helps inside one long read alone.

The caches take up to `readers` times `reader_cache_mib`, plus `writer_cache_mib`. pynixd keeps that memory when it does
nothing, and an update has two processes for a while. On a machine whose builds use all the memory, the kernel can
swap a large cache out, and the slowest writes then get slower. So compare the 95th percentile of `locked_ms` before and
after, and not the median alone.

Without the block, each connection keeps 2 MB, which is SQLite's own size. A store on [PostgreSQL](postgres.md) refuses the
block: `postgres.max_conns` is its number of connections, and the server has the cache.
