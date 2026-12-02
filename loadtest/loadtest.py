"""Run a load test scenario against a live Nix daemon and record what happened. nixidae/nixidae#1813.

The daemon is any store huggorm opens: pynixd with or without a Nix daemon
behind it, or `nix-daemon` itself. The scenario comes from `scenarios.nix`,
its derivations from `workloads.nix`, evaluated through the same store.

The run directory holds:

- `plan.json`: the scenario resolved to derivations, with each one's declared cost.
- `builds.jsonl`: one line per target, as it ends.
- `samples.jsonl`: this host's PSI, memory and load, and pynixd's gauges, at an interval.
- `trace.jsonl`: pynixd's placement decision and observation for each derivation of the run, when the store database is readable.
- `summary.json`: per phase, the outcomes, the latencies, and each build far from its declared cost.

stdout is `summary.json`. stderr is quiet unless `--verbose`.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import shutil
import sqlite3
import statistics
import sys
import time
import urllib.error
import urllib.request
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, TextIO

import anyio
import huggorm  # type: ignore[import-not-found]  # the type gate has no huggorm; see pynixd/default.nix

if TYPE_CHECKING:
    from collections.abc import Sequence

HERE: Final = Path(__file__).resolve().parent
LOCAL_STORES: Final = ("daemon", "auto", "unix://")
PSI_RESOURCES: Final = ("cpu", "memory", "io")
PYNIXD_GAUGES: Final = (
    "pynixd_store_build_limit",
    "pynixd_store_build_limit_reason",
    "pynixd_build_queue_size",
)
STORE_DB: Final = Path("/nix/var/nix/db/db.sqlite")
SHORT_OF_DECLARED: Final = 0.5
"""A build that ran under half its declared wall time did not do the declared work."""


@dataclass(frozen=True, slots=True)
class Build:
    phase: str
    kind: str
    name: str
    drv_path: str
    declared: dict[str, Any]  # the workload's own fields, passed through to the summary


@dataclass(slots=True)
class Outcome:
    build: Build
    status: str = "not-run"
    """`built`, `failed`, `error` (the store refused the request), or `not-run`."""
    submitted: float | None = None
    finished: float | None = None
    began: float | None = None
    """When the daemon said the build started: its `Build` activity, else its `BuildResult` second."""
    ended: float | None = None
    machine: str | None = None
    """The `Build` activity's machine: empty for the daemon's own host."""
    times_built: int | None = None
    error: str | None = None

    @property
    def latency(self) -> float | None:
        """Seconds from the request to its answer."""
        if self.submitted is None or self.finished is None:
            return None
        return self.finished - self.submitted

    @property
    def waited(self) -> float | None:
        """Seconds from the request to the daemon starting the build."""
        if self.submitted is None or self.began is None:
            return None
        return max(0.0, self.began - self.submitted)

    @property
    def build_seconds(self) -> float | None:
        if self.began is None or self.ended is None:
            return None
        return self.ended - self.began

    def record(self) -> dict[str, Any]:
        return {
            **asdict(self.build),
            "status": self.status,
            "submitted": self.submitted,
            "finished": self.finished,
            "began": self.began,
            "ended": self.ended,
            "machine": self.machine,
            "times_built": self.times_built,
            "latency": self.latency,
            "waited": self.waited,
            "build_seconds": self.build_seconds,
            "error": self.error,
        }


@dataclass(slots=True)
class Run:
    out: Path
    verbose: bool
    outcomes: dict[str, Outcome] = field(default_factory=dict)
    """By derivation path: a result is matched by its target, never by position."""
    _log: TextIO | None = None
    _messages: TextIO | None = None
    _activities: dict[int, str] = field(default_factory=dict)
    """Each open `Build` activity's derivation, by activity id."""

    def on_record(self, record: Any) -> None:  # huggorm.LogRecord  # noqa: ANN401
        """Nix's records for the builds: each build's start, stop and machine, and the warnings to `nix.log`.

        Claimed here, they stay off stderr: an unclaimed record goes to Nix's own logger.
        """
        action = record.action()
        if action == "start" and record.type() == huggorm.ActivityType.BUILD:
            fields = record.fields()
            outcome = self.outcomes.get(fields[0].text() if fields else "")
            if outcome is not None:
                self._activities[record.id()] = outcome.build.drv_path
                outcome.began = time.time()
                outcome.machine = fields[1].text() if len(fields) > 1 else ""
        elif action == "stop":
            drv = self._activities.pop(record.id(), None)
            if drv is not None:
                self.outcomes[drv].ended = time.time()
        elif action == "msg" and record.level() <= 1:
            if self._messages is None:
                self._messages = (self.out / "nix.log").open("a")
            self._messages.write(f"{time.time():.1f} {record.text()}\n")
            self._messages.flush()

    def say(self, message: str) -> None:
        if self.verbose:
            print(f"loadtest: {message}", file=sys.stderr, flush=True)

    def write(self, outcome: Outcome) -> None:
        if self._log is None:
            self._log = (self.out / "builds.jsonl").open("a")
        self._log.write(json.dumps(outcome.record()) + "\n")
        self._log.flush()

    def close(self) -> None:
        for log in (self._log, self._messages):
            if log is not None:
                log.close()


def with_connections(uri: str, connections: int) -> str:
    """Nix opens one connection per store unless told more: concurrent requests would queue on it."""
    if "max-connections=" in uri:
        return uri
    return f"{uri}{'&' if '?' in uri else '?'}max-connections={connections}"


def nix_string(text: str) -> str:
    return json.dumps(text).replace("${", "\\${")


def plan_expression(nix_dir: Path, args: argparse.Namespace) -> str:
    return (
        f"import {nix_string(str(nix_dir / 'plan.nix'))} {{"
        f" scenario = {nix_string(args.scenario)};"
        f" salt = {nix_string(args.salt)};"
        f" scale = {float(args.scale)};"
        f" fresh = {'true' if args.fresh else 'false'};"
        f" memoryMiB = {int(args.memory_mib)};"
        " }"
    )


def builds_of(plan: dict[str, Any]) -> dict[str, list[Build]]:
    return {
        phase["name"]: [
            Build(phase["name"], build["kind"], build["name"], build["drvPath"], build["declared"])
            for build in phase["builds"]
        ]
        for phase in plan["phases"]
    }


async def run_phase(
    store: Any,  # huggorm.AsyncStore; the type gate has no huggorm  # noqa: ANN401
    phase: dict[str, Any],
    builds: Sequence[Build],
    run: Run,
    t0: float,
) -> None:
    await anyio.sleep(max(0.0, t0 + float(phase["at"]) - time.monotonic()))
    run.say(f"phase {phase['name']}: {len(builds)} {phase['workload']} as {phase['shape']}")
    if phase["shape"] == "request":
        await request(store, builds, run)
        return
    limit = anyio.Semaphore(int(phase["concurrency"]))

    async def one(build: Build) -> None:
        async with limit:
            await request(store, [build], run)

    async with anyio.create_task_group() as tg:
        for build in builds:
            tg.start_soon(one, build)


async def request(
    store: Any,  # huggorm.AsyncStore  # noqa: ANN401
    builds: Sequence[Build],
    run: Run,
) -> None:
    """One `BuildPathsWithResults` for *builds*; each outcome is matched by its target."""
    targets = [await store.parse_derived_path(f"{build.drv_path}^*") for build in builds]
    submitted = time.time()
    for build in builds:
        run.outcomes[build.drv_path].submitted = submitted
    try:
        results = await store.build_paths_with_results(targets)
    except huggorm.errors.NixError as e:
        finished = time.time()
        for build in builds:
            outcome = run.outcomes[build.drv_path]
            outcome.status, outcome.finished, outcome.error = "error", finished, str(e)
            run.write(outcome)
        return
    finished = time.time()
    for result in results:
        drv = (await store.print_derived_path(result.path())).removesuffix("^*")
        matched = run.outcomes.get(drv)
        if matched is None:
            run.say(f"a result for a target not asked for: {drv}")
            continue
        error = result.error()
        matched.status = "built" if error is None else "failed"
        matched.error = None if error is None else str(error)
        matched.finished = finished
        if matched.began is None and result.start_time():
            matched.began = float(result.start_time())
        if matched.ended is None and result.stop_time():
            matched.ended = float(result.stop_time())
        matched.times_built = result.times_built()
    for build in builds:
        outcome = run.outcomes[build.drv_path]
        if outcome.finished is None:
            outcome.finished = finished
            outcome.error = "no result: the daemon stopped before this target"
        run.write(outcome)


def parse_psi(text: str) -> dict[str, float]:
    out: dict[str, float] = {}
    for line in text.splitlines():
        kind, *fields = line.split()
        for item in fields:
            key, value = item.split("=")
            if key.startswith("avg"):
                out[f"{kind}_{key}"] = float(value)
    return out


async def read_psi(directory: anyio.Path, suffix: str) -> dict[str, dict[str, float]]:
    """`/proc/pressure/cpu` has no suffix; a cgroup's is `cpu.pressure`."""
    out: dict[str, dict[str, float]] = {}
    for resource in PSI_RESOURCES:
        path = directory / f"{resource}{suffix}"
        with contextlib.suppress(OSError):  # a host or cgroup without PSI has no file
            out[resource] = parse_psi(await path.read_text())
    return out


async def read_meminfo() -> dict[str, int]:
    wanted = {"MemTotal", "MemAvailable", "SwapTotal", "SwapFree"}
    out: dict[str, int] = {}
    for line in (await anyio.Path("/proc/meminfo").read_text()).splitlines():
        key, rest = line.split(":", 1)
        if key in wanted:
            out[key] = int(rest.split()[0]) // 1024
    return out


def read_gauges(url: str) -> dict[str, float] | None:
    try:
        with urllib.request.urlopen(url, timeout=3) as response:  # noqa: S310 -- an operator-given URL
            text = response.read().decode()
    except (urllib.error.URLError, OSError):
        return None
    out: dict[str, float] = {}
    for line in text.splitlines():
        if line.startswith(PYNIXD_GAUGES):
            name, _, value = line.rpartition(" ")
            out[name] = float(value)
    return out


async def sample(args: argparse.Namespace, run: Run, stop: anyio.Event) -> None:
    """The host's view at each interval. Only for a store on this host: a remote one feels none of it."""
    with (run.out / "samples.jsonl").open("a") as log:
        while not stop.is_set():
            record: dict[str, Any] = {
                "t": round(time.time(), 1),
                "load": [float(x) for x in (await anyio.Path("/proc/loadavg").read_text()).split()[:3]],
                "host_psi": await read_psi(anyio.Path("/proc/pressure"), ""),
                "mem_mib": await read_meminfo(),
            }
            if args.cgroup is not None:
                record["cgroup_psi"] = await read_psi(anyio.Path(args.cgroup), ".pressure")
            if args.metrics_url:
                record["pynixd"] = await anyio.to_thread.run_sync(read_gauges, args.metrics_url)
            log.write(json.dumps(record) + "\n")
            log.flush()
            with anyio.move_on_after(args.interval):
                await stop.wait()


def read_trace(db: Path, out: Path, drv_paths: list[str]) -> list[dict[str, Any]]:
    """pynixd's decision and observation for each derivation of the run, from a copy of the database and its WAL."""
    copy = out / "storedb"
    copy.mkdir(exist_ok=True)
    for suffix in ("", "-wal"):
        source = db.with_name(db.name + suffix)
        if source.exists():
            shutil.copyfile(source, copy / source.name)
    connection = sqlite3.connect(copy / db.name)
    connection.row_factory = sqlite3.Row
    try:
        tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        if "PynixdPlacementDecision" not in tables:
            return []
        rows: list[dict[str, Any]] = []
        for start in range(0, len(drv_paths), 500):
            chunk = drv_paths[start : start + 500]
            marks = ",".join("?" * len(chunk))
            rows += [
                dict(row)
                for row in connection.execute(
                    "SELECT d.drvPath, d.attempt, d.outcome, d.reason, d.chosenStoreId, d.queuedMs,"
                    " d.expectedBuildMs, d.decidedAtMs, o.buildMs, o.inputsMs, o.inputsBytes,"
                    " o.peakMemoryBytes, o.ioWriteBytes, o.memoryStallUs, o.ioStallUs, o.cpuStallUs"
                    " FROM PynixdPlacementDecision d"
                    " LEFT JOIN PynixdBuildObservation o ON o.id = d.observationId"
                    f" WHERE d.drvPath IN ({marks})",  # noqa: S608 -- placeholders only
                    chunk,
                )
            ]
        return rows
    finally:
        connection.close()
        shutil.rmtree(copy)


def quantiles(values: list[float]) -> dict[str, float] | None:
    if not values:
        return None
    ordered = sorted(values)
    return {
        "p50": round(statistics.median(ordered), 2),
        "p90": round(ordered[min(len(ordered) - 1, int(len(ordered) * 0.9))], 2),
        "max": round(ordered[-1], 2),
    }


def off_declared(outcome: Outcome, trace: dict[str, dict[str, Any]]) -> str | None:
    """Why this build is not the build its workload declares, or `None`."""
    declared = outcome.build.declared
    if declared.get("fails"):
        return None if outcome.status == "failed" else f"declared to fail, was {outcome.status}"
    if outcome.status != "built":
        return f"{outcome.status}: {outcome.error}"
    wall = declared.get("wallSeconds", 0)
    ran = outcome.build_seconds
    if wall >= 2 and ran is not None and ran < wall * SHORT_OF_DECLARED:
        return f"built in {ran:.1f} s, declared {wall} s"
    peak_mib = declared.get("peakMiB")
    observed = trace.get(outcome.build.drv_path, {}).get("peakMemoryBytes")
    if peak_mib and observed and observed < peak_mib * 2**20 * SHORT_OF_DECLARED:
        return f"peak {observed // 2**20} MiB, declared {peak_mib} MiB"
    return None


def summarize(
    plan: dict[str, Any], run: Run, trace: list[dict[str, Any]], started: float, ended: float, store_uri: str
) -> dict[str, Any]:
    last = {row["drvPath"]: row for row in sorted(trace, key=lambda row: row["attempt"])}
    phases: dict[str, Any] = {}
    for phase in plan["phases"]:
        outcomes = [run.outcomes[build["drvPath"]] for build in phase["builds"]]
        statuses: dict[str, int] = {}
        for outcome in outcomes:
            statuses[outcome.status] = statuses.get(outcome.status, 0) + 1
        stores: dict[str, int] = {}
        machines: dict[str, int] = {}
        for outcome in outcomes:
            store = last.get(outcome.build.drv_path, {}).get("chosenStoreId")
            if store is not None:
                stores[store] = stores.get(store, 0) + 1
            if outcome.machine is not None:
                machine = outcome.machine or "daemon host"
                machines[machine] = machines.get(machine, 0) + 1
        mine = {d: row for d, row in last.items() if run.outcomes[d].build.phase == phase["name"]}
        flagged = {
            outcome.build.drv_path: reason
            for outcome in outcomes
            if (reason := off_declared(outcome, last)) is not None
        }
        phases[phase["name"]] = {
            "workload": phase["workload"],
            "shape": phase["shape"],
            "count": len(outcomes),
            "statuses": statuses,
            "latency": quantiles([o.latency for o in outcomes if o.latency is not None]),
            "waited": quantiles([o.waited for o in outcomes if o.waited is not None]),
            "build_seconds": quantiles([o.build_seconds for o in outcomes if o.build_seconds is not None]),
            "pynixd_queued_seconds": quantiles([row["queuedMs"] / 1000 for row in mine.values()]),
            "machines": machines,
            "stores": stores,
            "off_declared": dict(list(flagged.items())[:20]),
            "off_declared_count": len(flagged),
        }
    return {
        "scenario": plan["scenario"],
        "salt": plan["salt"],
        "scale": plan["scale"],
        "fresh": plan["fresh"],
        "nixpkgs": plan["nixpkgs"],
        "store": store_uri,
        "started": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(started)),
        "ended": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ended)),
        "seconds": round(ended - started, 1),
        "traced": len(last),
        "phases": phases,
    }


async def main(args: argparse.Namespace) -> int:
    out: Path = args.out
    out.mkdir(parents=True, exist_ok=True)
    run = Run(out=out, verbose=args.verbose)
    concurrency = args.connections
    huggorm.set_pool_size(concurrency + 4)
    huggorm.set_setting("max-jobs", str(args.max_jobs))
    store_uri = with_connections(args.store, concurrency)
    local = args.store.startswith(LOCAL_STORES)

    session = huggorm.AsyncSession()
    try:
        store = session.store(store_uri)
        state = session.eval(store)
        t = time.monotonic()
        value = await state.eval_expr(plan_expression(args.nix_dir, args))
        plan = json.loads(await value.string_value())
        run.say(f"evaluated {sum(len(p['builds']) for p in plan['phases'])} targets in {time.monotonic() - t:.1f} s")
        (out / "plan.json").write_text(json.dumps(plan, indent=2))
        phases = builds_of(plan)
        for builds in phases.values():
            for build in builds:
                run.outcomes[build.drv_path] = Outcome(build)

        stop = anyio.Event()
        started = time.time()
        async with session.forward_process(run.on_record), anyio.create_task_group() as samplers:
            if local and not args.no_samples:
                samplers.start_soon(sample, args, run, stop)
            with anyio.move_on_after(args.deadline) as deadline:
                t0 = time.monotonic()
                async with anyio.create_task_group() as tg:
                    for phase in plan["phases"]:
                        tg.start_soon(run_phase, store, phase, phases[phase["name"]], run, t0)
            if deadline.cancelled_caught:
                run.say(f"deadline of {args.deadline} s: the builds still running are cancelled")
            stop.set()
        ended = time.time()
    finally:
        run.close()
        with anyio.CancelScope(shield=True), anyio.move_on_after(30):
            await session.aclose()

    for outcome in run.outcomes.values():
        if outcome.status == "not-run" and outcome.finished is None:
            run.write(outcome)
    trace: list[dict[str, Any]] = []
    if local and args.trace_db is not None and args.trace_db.exists():
        trace = await anyio.to_thread.run_sync(read_trace, args.trace_db, out, list(run.outcomes))
        with (out / "trace.jsonl").open("w") as log:
            for row in trace:
                log.write(json.dumps(row) + "\n")
    summary = summarize(plan, run, trace, started, ended, store_uri)
    (out / "summary.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary, indent=2))
    return 0


def arguments(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("scenario", help="a name in scenarios.nix: smoke, small-behind-heavy, fan-out, ...")
    parser.add_argument("--out", type=Path, required=True, help="the run directory")
    parser.add_argument("--store", default="daemon", help="the store to load (default: daemon)")
    parser.add_argument("--salt", default=f"r{int(time.time())}", help="makes the derivations new; default: the time")
    parser.add_argument("--scale", type=float, default=1.0, help="multiplies every phase's count")
    parser.add_argument("--fresh", action="store_true", help="a pname of its own per run: no build history applies")
    parser.add_argument("--memory-mib", type=int, default=2048, help="the MiB a memory workload of a scenario holds")
    parser.add_argument("--max-jobs", type=int, default=64, help="the max-jobs the client sends")
    parser.add_argument("--connections", type=int, default=64, help="daemon connections, and so requests at once")
    parser.add_argument("--deadline", type=float, default=3600.0, help="seconds before running builds are cancelled")
    parser.add_argument("--interval", type=float, default=2.0, help="seconds between samples")
    parser.add_argument("--no-samples", action="store_true", help="take no samples of this host")
    parser.add_argument("--cgroup", type=Path, help="a cgroup to sample beside the host, such as the builds' one")
    parser.add_argument("--metrics-url", help="pynixd's /metrics, for its limit and queue gauges")
    parser.add_argument("--trace-db", type=Path, default=STORE_DB, help="the store database with pynixd's trace")
    parser.add_argument(
        "--nix-dir", type=Path, default=HERE, help="where plan.nix, scenarios.nix and workloads.nix are"
    )
    parser.add_argument("--verbose", "-v", action="store_true", help="progress on stderr")
    return parser.parse_args(argv)


if __name__ == "__main__":
    sys.exit(anyio.run(main, arguments()))
