# Developer options

The settings in `developer` are for a person who works on pynixd, or who looks for a fault in it.
No deployment needs them. An option here can change or go away in any version, without a note.

## See what pynixd decides

`developer.trace` names parts of pynixd. Each writes its decisions to the log, whatever
`log_level` is:

```json
{ "developer": { "trace": ["yielding"] } }
```

| Name | One line for each |
| --- | --- |
| `builds` | step of a build: queued, waits, assigned, each phase, ended |
| `scheduling` | placement decision, with the stores, their scores, and why a store was left out |
| `yielding` | move of a limit that keeps the machine's other work fast, with its cause |
| `all` | all of these |

In the environment, it is `PYNIXD_DEVELOPER='{"trace": ["all"]}'`. pynixd reads it at start. Each line has
the name in `trace`, so a filter finds it.

## Why builds are slow beside other work

`yielding` tells why pynixd lowered a limit on builds. Here, etcd's volume waited longer than pynixd
allows, so builds got half of their I/Os per second:

```json
{"trace": "yielding", "ios": 60, "ios_before": 120, "builds_ios": 118, "waited": {"vg0-etcd": {"ms": 6.1, "allowed_ms": 2.0}}, "event": "disk_limit"}
```

- `disk_limit`: a line for each cut. `ios` is `null` when there is no limit.
- `cpu_limit`: the cores that builds may use, what they used, and what was idle.
- `memory_limit`: the most memory that builds may keep, and what the machine has available.

Limits move up to ten times per second. A rise of the disk's limit, and a move of the other two, has a line only
when the limit is twice or half that of the last line.

## Other records

These are not developer options, because a deployment can depend on them:

- `tracing.endpoint` sends the life of each build to an OpenTelemetry collector. See [](guides/monitoring.md).
- `placement_trace.enabled` sends each placement decision to the same collector, with each term of each score.
