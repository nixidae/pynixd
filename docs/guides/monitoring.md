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
| `stores` | each store: healthy or not, the build limit and the reason for it |
| `clients`, `sessions` | who is connected, and the operation that each one runs |
| `upstream` | operations that wait for a store, and for how long it is silent |
| `transfers`, `totals` | bytes and counts since the start |
| `experiments` | the experiments that are on |
| `provisioning` | the machines that pynixd started |
| `gc` | the collector: how full the store is, its limits, and its last pass |
| `benchmark` | the memory of the pynixd process |

`--federated` also asks the other pynixd instances. Only a user that Nix trusts
gets an answer.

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
| `pynixd_builds_completed_total` | builds that worked and failed |
| `pynixd_store_healthy` | 0 for a store that pynixd cannot use |
| `pynixd_store_build_limit` | the build limit of each store |
| `pynixd_gc_last_success_timestamp_seconds` | when the collector last finished |
| `pynixd_event_loop_lag_seconds` | how late pynixd answers |

`/healthz` on the same port answers 200 while pynixd works, and names the part that
fails.

`tracing.endpoint` takes the address of an OpenTelemetry collector that speaks
OTLP over HTTP. Each build becomes a trace, with a span for the wait, the inputs,
the build and the outputs. `tracing.bearer_token_file` holds a token.

## The log

```console
$ journalctl --unit pynixd
```

Each line is one event with its fields. The default level is `WARNING`. `INFO`
shows each build and each connection.
