"""Prometheus metrics for pynixd, served from the ``/metrics`` route.

**Every label here is bounded.** A store path, a client address or a
derivation name would give one series per value, and a cache that serves a
cluster sees millions of them. ``op`` comes from :data:`WIRE_REGISTRY`, ``store_id``
from the configuration, and ``result``, ``route`` and ``transport`` are written out
in this file.

:mod:`prometheus_client` registers :class:`ProcessCollector`, :class:`PlatformCollector` and
:class:`GCCollector` on the default registry by itself, so ``process_cpu_seconds_total``,
``process_resident_memory_bytes``, ``process_open_fds`` and ``python_gc_*`` are
already served. Do not add a gauge for any of them.
"""

from __future__ import annotations

import json
import math
import os
import time
from bisect import bisect_left
from collections.abc import Callable, Iterable, Mapping
from importlib.metadata import PackageNotFoundError, version
from itertools import accumulate
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal, NamedTuple, get_args
from weakref import WeakKeyDictionary, WeakSet

import structlog
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    REGISTRY,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily, HistogramMetricFamily

from nix_daemon_protocol.store_dir import real_store_dir
from pynixd_store import drv_hash, drv_hash_table, drv_parser
from pynixd_store.liveness import TEMP_ROOTS_REAPED

from .state_models import WaitReason

if TYPE_CHECKING:
    from collections.abc import Callable

    from prometheus_client.metrics_core import Metric

    from pynixd_store.local_store_db import LocalStoreDB
    from pynixd_store.memo import MemoStats
    from pynixd_store.parts import Part

    from .build_queue import BuildQueue
    from .store.pool import ConnectionPool

log = structlog.get_logger(__name__)

# --- Queue Metrics ---

QUEUE_SIZE = Gauge(
    "pynixd_build_queue_size",
    "Number of builds currently in the queue",
    ["status"],  # pending, building, done
)


UPSTREAM_READ_TIMEOUTS = Counter(
    "pynixd_upstream_read_timeouts_total",
    "Database reads a store left unanswered past read_timeout (#93)",
    ["store_id"],
)

OP_FALLTHROUGH = Counter(
    "pynixd_op_fallthrough_total",
    "Operations a store pynixd manages could not answer, which it then refused (nixidae/nixidae#1155)",
    ["store_id", "op"],
)

UPSTREAM_OPS = Counter(
    "pynixd_upstream_ops_total",
    "Operations pynixd sent to a store, its own daemon included (nixidae/nixidae#1155)",
    ["store_id", "op"],
)

POOL_SLOT_WAIT = Counter(
    "pynixd_store_pool_slot_wait_seconds_total",
    "Time operations spent waiting for a free connection slot, per pool lane (#97)",
    ["store_id", "lane"],
)

BUILDS_WAITING = Gauge(
    "pynixd_builds_waiting",
    "Pending builds by what they wait for: the waits_for of pynixd state (#92)",
    ["reason"],
)

UNSYNCED_PATHS = Gauge(
    "pynixd_unsynced_paths",
    "Paths whose files may not be on the disk yet, after the last sync step: the next start checks them",
    ["store_id"],
)

CLIENT_OPS = Gauge(
    "pynixd_client_ops_in_progress",
    "Client operations pynixd is answering now",
)

CLIENT_OP_SECONDS_MAX = Gauge(
    "pynixd_client_op_seconds_max",
    "How long the oldest client operation in progress has run",
)


def watch_waiting(reasons: Callable[[], Mapping[WaitReason, int]]) -> None:
    """Answer ``pynixd_builds_waiting`` from *reasons* at each scrape."""
    for reason in get_args(WaitReason):
        BUILDS_WAITING.labels(reason=reason).set_function(lambda reason=reason: reasons().get(reason, 0))


def watch_client_ops(ops: Callable[[], list[float]]) -> None:
    """Answer the client operation gauges from *ops*, the start of each one in progress."""
    CLIENT_OPS.set_function(lambda: len(ops()))
    CLIENT_OP_SECONDS_MAX.set_function(lambda: max((time.monotonic() - t for t in ops()), default=0.0))


def watch_queue(queue: BuildQueue) -> None:
    """Answer the queue gauge from *queue* itself at each scrape.

    A walk of a few hundred builds per scrape, and it cannot drift the way
    the increments did (#89). The last queue bound wins, which is the
    scheduler's own: there is one per server.
    """
    QUEUE_SIZE.labels(status="pending").set_function(lambda: queue.counts().pending)
    QUEUE_SIZE.labels(status="building").set_function(lambda: queue.counts().building)
    QUEUE_SIZE.labels(status="done").set_function(lambda: queue.counts().done)


BUILD_DURATION = Histogram(
    "pynixd_build_duration_seconds",
    "Time spent actively building (excluding queue wait time)",
    buckets=(1, 5, 15, 30, 60, 120, 300, 600, 1200, 3600),
)

QUEUE_WAIT_DURATION = Histogram(
    "pynixd_build_queue_wait_duration_seconds",
    "Time spent in the queue before a build task starts",
    buckets=(1, 5, 10, 30, 60, 120, 300),
)

TRACING_SPANS_DROPPED = Counter(
    "pynixd_tracing_spans_dropped_total",
    "Trace spans that never reached the collector: the queue to it was full, or it did not take them",
)

BUILDER_SPANS_DROPPED = Counter(
    "pynixd_tracing_builder_spans_dropped_total",
    "Trace spans of rented machines that never reached the collector: the machine kept too many, or one was refused",
)

BUILDS_COMPLETED = Counter(
    "pynixd_builds_completed_total",
    "Total number of builds completed",
    ["status"],  # success, failure
)

BUILDS_GOT_NOWHERE = Counter(
    "pynixd_builds_got_nowhere_total",
    "Builds taken from a store with too little memory for them, by what they read from its disk",
    ["store_id"],
)

ROUTES = Counter(
    "pynixd_routes_total",
    "Answers of rules for single builds, by whose rule it was, and what became of them (docs/design/build-routes.md)",
    ["result", "source"],
)

BUILT_OUTPUTS = Counter(
    "pynixd_built_outputs_total",
    "Derivations with no output path of their own, by where a request found that they are built: under the resolved"
    " derivation, under the original one, or not (docs/design/answers-of-a-built-closure.md)",
    ["result"],
)

OUTPUTS_DEFERRED = Counter(
    "pynixd_outputs_deferred_total",
    "Outputs of remote builds left on the builder because no goal needed them here (docs/design/deferred-outputs.md)",
)
OUTPUTS_LOST = Counter(
    "pynixd_builds_for_lost_outputs_total",
    "Times that a request built again because a builder was gone with outputs it held (docs/design/end-notice.md)",
)

# --- Store Metrics ---

STORE_CPU_UTILIZATION = Gauge(
    "pynixd_store_cpu_utilization_percent",
    "Reported CPU utilization of a backend store",
    ["store_id"],
)


STORE_HEALTHY = Gauge(
    "pynixd_store_healthy",
    "Health status of a backend store (1 = healthy, 0 = unhealthy)",
    ["store_id"],
)

# --- Server plugins ---

SERVER_PLUGIN_RUNS = Gauge(
    "pynixd_server_plugin_runs",
    "Whether a plugin of server_plugins runs (1), or failed and waits or did not load (0)",
    ["plugin"],
)
SSH_SOURCE_KEYS = Gauge(
    "pynixd_ssh_source_keys",
    "SSH keys that a plugin names now",
    ["plugin"],
)
SSH_SOURCE_REPLACED = Gauge(
    "pynixd_ssh_source_replaced_timestamp_seconds",
    "Unix time at which a plugin last gave its complete list of SSH keys",
    ["plugin"],
)
GC_ROOTS_WAITING = Gauge(
    "pynixd_gc_roots_waiting",
    "1 while no collection deletes, because a plugin has not given its GC roots since pynixd started",
    ["plugin"],
)
GC_ROOTS_PATHS = Gauge(
    "pynixd_gc_roots_paths",
    "Store paths that a plugin names as GC roots now",
    ["plugin"],
)
GC_ROOTS_REPLACED = Gauge(
    "pynixd_gc_roots_replaced_timestamp_seconds",
    "Unix time at which a plugin last gave its complete list of GC roots",
    ["plugin"],
)

# --- Event loop metrics ---

# How long the loop goes between running ready callbacks. Everything pynixd
# serves is answered by the loop, so this is the one number that says whether
# it can answer at all -- a transfer that does not yield stalls the loop, and a
# stalled loop accepts no connection and runs no probe handler.
#
# A TCP probe cannot see this. `connect()` is completed by the kernel from the
# listen backlog whether or not the application ever accepts, so it passes
# against a wedged process and fails only on a timeout. That is nixidae/nixidae#487.
EVENT_LOOP_LAG = Gauge(
    "pynixd_event_loop_lag_seconds",
    "Seconds the event loop went without running a ready callback, over the last window",
)

EVENT_LOOP_LAG_MAX = Gauge(
    "pynixd_event_loop_lag_max_seconds",
    "Largest event loop stall seen since the process started",
)

# **A maximum carries no time, so it cannot be tied to an event.** A cluster
# reported a lifetime maximum of 7.912 s against a 0.802 s window, and nothing
# in the scrape said whether that stall landed during a push, during a pull or
# at rest. These two answer that without a scrape at the right moment.
#
# The histogram is the one to graph: `rate(..._bucket[5m])` shows when the
# stalls happened, and its `_count` divided by the scrape interval says the
# monitor is still sampling, which a gauge stuck at its maximum does not.
EVENT_LOOP_LAG_SAMPLES = Histogram(
    "pynixd_event_loop_lag_sample_seconds",
    "Every event loop lag sample, so a stall can be located in time",
    # One small fetch takes about 100 turns of the loop, so turns of 2 ms count. uvloop's timers are in whole milliseconds.
    buckets=(0.001, 0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30),
)

# Wall clock, not monotonic: the point is to line the peak up against a pod
# event or a push in somebody else's log.
EVENT_LOOP_LAG_MAX_AT = Gauge(
    "pynixd_event_loop_lag_max_timestamp_seconds",
    "Unix time at which the largest event loop stall was observed",
)

# --- Worker threads ---
#
# `pynixd.worker_threads` samples these. The seconds tell a full pool from one kind of work that is slow, also between two
# scrapes, where a gauge misses a peak.

WORKER_THREADS = Gauge(
    "pynixd_worker_threads",
    "Worker threads in use now, by what they do. The database has threads of its own",
    ["limiter", "use"],
)

WORKER_THREAD_WAITERS = Gauge(
    "pynixd_worker_thread_waiters",
    "Calls that wait for a worker thread now. One can be the probe of /healthz",
    ["limiter"],
)

WORKER_THREAD_SECONDS = Counter(
    "pynixd_worker_thread_seconds_total",
    "Seconds that worker threads were in use, by what they did, from samples",
    ["limiter", "use"],
)

WORKER_THREAD_WAIT_SECONDS = Counter(
    "pynixd_worker_thread_wait_seconds_total",
    "Seconds that calls waited for a worker thread, from samples",
    ["limiter"],
)

# --- The store database ---
#
# Counters and no histograms: about 100 functions use the database, and each bucket is a series for each of them. The log
# line `db_crossings` has the spread.

DB_USE_SECONDS = Counter(
    "pynixd_db_use_seconds_total",
    "Where the time of the uses of a store database went",
    ["db", "use", "kind"],
)

DB_USES = Counter(
    "pynixd_db_uses_total",
    "Uses of a store database: ok, failed or cancelled",
    ["db", "use", "result"],
)


_DB_USE_SERIES: Final[dict[tuple[str, str, str], Counter]] = {}
"""By database, function and kind: `labels` takes a lock at each call."""


def count_db_use(part: Part, db: str) -> None:
    for kind, seconds in part.spent.items():
        if seconds:
            key = (db, part.name, kind)
            series = _DB_USE_SERIES.get(key)
            if series is None:
                series = _DB_USE_SERIES[key] = DB_USE_SECONDS.labels(db=db, use=part.name, kind=kind)
            series.inc(seconds)
    result = "ok" if part.error is None else "cancelled" if part.error == "CancelledError" else "failed"
    DB_USES.labels(db=db, use=part.name, result=result).inc()


# --- Daemon protocol ---
#
# `DaemonProxy.op_loop` already times every operation and prints the total when
# the session ends. A number that exists only in a closing log line answers
# nothing while the transfer is running, which is when somebody looks.

DAEMON_OPS = Counter(
    "pynixd_daemon_ops_total",
    "Daemon protocol operations this process has finished",
    ["op", "result"],  # result: ok, error
)

# The top bucket is 600 s on purpose. A `BuildPaths` waits for the build, so
# this histogram carries a request that runs for minutes beside one that
# answers from SQLite in microseconds.
DAEMON_OP_DURATION = Histogram(
    "pynixd_daemon_op_duration_seconds",
    "Time one daemon protocol operation took, from reading its number to its response",
    ["op"],
    buckets=(0.001, 0.005, 0.025, 0.1, 0.5, 2.5, 10, 60, 300, 600),
)


class OpSeries(NamedTuple):
    """The Prometheus children for one (operation, result) series.

    :meth:`.labels` takes a lock and a lookup per call, and an operation pays
    two of them. The series are bounded (one op name each, two results), so
    a session resolves each series once and holds the children.
    """

    ops: Counter
    duration: Histogram

    def observe(self, elapsed: float) -> None:
        self.ops.inc()
        self.duration.observe(elapsed)


def op_series(op: str, result: str) -> OpSeries:
    """Resolve the children for (op, result)."""
    return OpSeries(DAEMON_OPS.labels(op=op, result=result), DAEMON_OP_DURATION.labels(op=op))


class TransferMeter:
    """Count the bytes, paths and duration of one NAR transfer.

    Off when the session disabled metrics: :attr:`on_bytes` is then None, so the
    transfer loop pays no call per chunk, and :meth:`finish` records nothing.
    """

    def __init__(self, *, enabled: bool, byte_counter: Counter, path_counter: Counter, duration: Histogram) -> None:
        self._enabled = enabled
        self._byte_counter = byte_counter
        self._path_counter = path_counter
        self._duration = duration
        self._started = time.monotonic()

    @property
    def on_bytes(self) -> Callable[[int], None] | None:
        """The chunk callback for the transfer loop, or None when disabled."""
        return self._byte_counter.inc if self._enabled else None

    def finish(self) -> None:
        """Count the path and its duration, unless disabled."""
        if self._enabled:
            self._path_counter.inc()
            self._duration.observe(time.monotonic() - self._started)


DAEMON_SESSIONS = Gauge(
    "pynixd_daemon_sessions",
    "Client sessions being served now",
    ["transport"],  # ssh, unix, reverse
)

# Not `pynixd_daemon_sessions_total`: `prometheus_client` strips the `_total`
# to get a counter's base name, and that base would collide with the gauge
# above. The registry rejects the collision at import, so this is a build
# failure and not a silent one.
DAEMON_SESSIONS_TOTAL = Counter(
    "pynixd_daemon_sessions_accepted_total",
    "Client sessions this process has accepted",
    ["transport"],
)

# --- NAR transfer ---
#
# **Three families, because a NAR takes one of three loops and they fail
# differently.** A dashboard that reads only one of them sees a pod that moved
# gigabytes as idle.
#
#     bytes received = pynixd_nar_forward_bytes_total   (op 44)
#                    + pynixd_nar_add_bytes_total       (op 7, op 39)
#     bytes served   = pynixd_nar_serve_bytes_total     (op 38)
#
# Which op a client sends, `remote-store.cc`: `nix copy` at protocol 1.32 and
# above is AddMultipleToStore, line 508. A single-path add -- `nix store
# add-path`, `nix-store --import` -- is AddToStoreNar,
# line 451. A pull is NarFromPath.
#
# **So the split is also the discriminator.** Given a push whose op nobody
# recorded, whichever of the two receive counters moved names the loop it
# took. Keep them separate for that reason, and do not fold them into one
# series with a label: an alert on the whole would fire per label.

# The server side of `AddMultipleToStore`: what a `nix copy` into pynixd
# spends its time and its memory on. This is the path that peaked at 0.979 of
# the payload in RAM and 3.074 s of CPU per 128 MiB before the backpressure and
# the SSH read-ahead landed, so a dashboard needs to see it directly.

NAR_FORWARD_BYTES = Counter(
    "pynixd_nar_forward_bytes_total",
    "NAR bytes received from a client for AddMultipleToStore (op 44)",
)

NAR_FORWARD_PATHS = Counter(
    "pynixd_nar_forward_paths_total",
    "Store paths received from a client for AddMultipleToStore (op 44)",
)

NAR_FORWARD_DURATION = Histogram(
    "pynixd_nar_forward_duration_seconds",
    "Time one AddMultipleToStore payload took to forward",
    buckets=(0.1, 0.5, 1, 5, 15, 60, 300, 600, 1800),
)

# A transfer that finished but whose source never reached EOF. The client is
# still holding the connection, and the handler gave up waiting after 10 s.
NAR_FORWARD_EOF_TIMEOUTS = Counter(
    "pynixd_nar_forward_source_eof_timeouts_total",
    "AddMultipleToStore payloads whose source did not reach EOF in time",
)

# The other receiving direction: one path per request, through
# `wire.forward_framed`. It held the whole payload in the transport and never
# suspended until 2026-09-21, so a push of a large closure was resident in
# full: measured 206.9 MiB of a 256 MiB path.

NAR_ADD_BYTES = Counter(
    "pynixd_nar_add_bytes_total",
    "NAR bytes received from a client for AddToStore or AddToStoreNar (op 7, op 39)",
)

NAR_ADD_PATHS = Counter(
    "pynixd_nar_add_paths_total",
    "Store paths received one at a time (op 7, op 39)",
)

NAR_ADD_DURATION = Histogram(
    "pynixd_nar_add_duration_seconds",
    "Time one AddToStore or AddToStoreNar payload took to forward",
    buckets=(0.1, 0.5, 1, 5, 15, 60, 300, 600, 1800),
)

# The serving direction, which nothing measured before. A node reads its
# closure this way when a pod starts, so `nar_serve_duration_seconds` is the
# series that says a pod is waiting on this process rather than on the
# scheduler.

NAR_SERVE_BYTES = Counter(
    "pynixd_nar_serve_bytes_total",
    "NAR bytes served to a client for NarFromPath (op 38)",
)

NAR_SERVE_PATHS = Counter(
    "pynixd_nar_serve_paths_total",
    "Store paths served to a client for NarFromPath (op 38)",
)

NAR_SERVE_DURATION = Histogram(
    "pynixd_nar_serve_duration_seconds",
    "Time one NarFromPath response took to stream",
    buckets=(0.1, 0.5, 1, 5, 15, 60, 300, 600, 1800),
)

# --- Store-to-store NAR volume ---
#
# The client edge above meters wire bytes per chunk behind
# `metrics_enabled`. These two series answer a different question: how
# much data each backend store moved, and in which direction. They
# answer it from the NAR sizes of the infos the transfer already
# walks: one `.inc()` per path, never per chunk, recorded
# unconditionally like `SUBSTITUTED_BYTES`. A direction that surprises
# is the point, so in and out stay separate: "in" is into the local
# store from the peer, "out" is out of it to the peer.

STORE_TRANSFER_NAR_BYTES = Counter(
    "pynixd_store_transfer_nar_bytes_total",
    "NAR bytes moved store to store, summed from path infos (not wire bytes)",
    ["store_id", "direction"],  # direction: in, out — relative to the local store
)

STORE_TRANSFER_PATHS = Counter(
    "pynixd_store_transfer_paths_total",
    "Store paths moved store to store",
    ["store_id", "direction"],
)

FIXED_INPUT_FETCHES = Counter(
    "pynixd_fixed_input_fetches_total",
    "Fixed-output inputs a builder built from their derivation instead of a push (`input_fetch`)",
    ["store_id", "result"],  # fetched, failed, dropped (an input of the fetcher was nowhere)
)

FIXED_INPUT_FETCHED_BYTES = Counter(
    "pynixd_fixed_input_fetched_nar_bytes_total",
    "NAR bytes of the fixed-output inputs a builder fetched itself, which no push sent",
    ["store_id"],
)


_STORE_TRANSFER_SERIES: dict[tuple[str, str], tuple[Counter, Counter]] = {}
"""Resolved children per (store id, direction), after :class:`OpSeries`.

:meth:`.labels` takes a lock and a lookup per call, so a transfer resolves
each pair once and holds the children. Stores come from the
configuration plus registered builders, and directions are two, so the
dict stays small.
"""


def _store_transfer_series(store_id: str, direction: str) -> tuple[Counter, Counter]:
    """The byte and path children for one (store, direction) pair."""
    key = (store_id, direction)
    hit = _STORE_TRANSFER_SERIES.get(key)
    if hit is None:
        hit = (
            STORE_TRANSFER_NAR_BYTES.labels(store_id=store_id, direction=direction),
            STORE_TRANSFER_PATHS.labels(store_id=store_id, direction=direction),
        )
        _STORE_TRANSFER_SERIES[key] = hit
    return hit


def record_store_transfer(
    store_id: str,
    direction: Literal["in", "out"],
    nar_bytes: int,
    paths: int = 1,
) -> None:
    """Count one store-to-store movement, unconditionally.

    Callers pass the NAR sizes of the infos they already hold; nothing
    here touches a byte loop, so recording stays off the hot path. The
    existing global meters keep their :attr:`metrics_enabled` switch.
    """
    byte_child, path_child = _store_transfer_series(store_id, direction)
    byte_child.inc(nar_bytes)
    path_child.inc(paths)


# The paths of a store-to-store copy that went as a delta (`docs/design/delta-transfer.md`). Their NAR bytes count in
# `pynixd_store_transfer_nar_bytes_total` as well; the files that crossed are what the link carried. One `.inc()` per
# path, like the series above.

STORE_DELTA_NAR_BYTES = Counter(
    "pynixd_store_delta_nar_bytes_total",
    "NAR bytes of the paths a copy sent as a delta",
    ["store_id", "direction"],
)

STORE_DELTA_CROSSED_BYTES = Counter(
    "pynixd_store_delta_crossed_bytes_total",
    "File bytes that crossed for the paths a copy sent as a delta",
    ["store_id", "direction"],
)

STORE_DELTA_WIRE_BYTES = Counter(
    "pynixd_store_delta_wire_bytes_total",
    "Payload bytes the link carried for the paths a copy sent as a delta: the manifest and the files, after the codec",
    ["store_id", "direction"],
)

STORE_DELTA_FALLBACKS = Counter(
    "pynixd_store_delta_fallbacks_total",
    "Paths whose delta failed, so the copy sent the NAR",
    ["store_id", "direction"],
)


def record_delta(store_id: str, direction: Literal["in", "out"], nar_bytes: int, crossed: int, wire: int) -> None:
    """Count one path that a copy sent as a delta: its NAR size, the bytes of the files that crossed, and the bytes
    the link carried for it."""
    STORE_DELTA_NAR_BYTES.labels(store_id=store_id, direction=direction).inc(nar_bytes)
    STORE_DELTA_CROSSED_BYTES.labels(store_id=store_id, direction=direction).inc(crossed)
    STORE_DELTA_WIRE_BYTES.labels(store_id=store_id, direction=direction).inc(wire)


def record_delta_fallback(store_id: str, direction: Literal["in", "out"]) -> None:
    """Count one path whose delta failed, so the copy sent its NAR."""
    STORE_DELTA_FALLBACKS.labels(store_id=store_id, direction=direction).inc()


# --- Connection pools ---

POOL_CONNECTIONS_CREATED = Counter(
    "pynixd_store_pool_connections_created_total",
    "Daemon connections a store pool has opened",
    ["store_id"],
)

POOL_IDLE_EXPIRED = Counter(
    "pynixd_store_pool_idle_expired_total",
    "Pooled connections closed because they went idle or reached their lifetime",
    ["store_id"],
)

POOL_EMPTIED = Counter(
    "pynixd_store_pool_emptied_total",
    "Times a store pool dropped to no connection at all",
    ["store_id"],
)

# --- Substitution ---
#
# What a build waits on before it decides to build anything. A substituter
# that answers slowly and a substituter that answers "no" cost a client the
# same wall clock and are a different fault, and nothing here said which.

SUBSTITUTER_QUERIES = Counter(
    "pynixd_substituter_queries_total",
    "QueryPathInfo calls made to a substituter while choosing one",
    ["store_id", "result"],  # hit, miss, timeout, error, unsupported
)

SUBSTITUTER_QUERY_DURATION = Histogram(
    "pynixd_substituter_query_duration_seconds",
    "Time one substituter took to answer whether it has a path",
    ["store_id"],
    buckets=(0.01, 0.05, 0.25, 1, 5, 15, 60),
)

SUBSTITUTIONS = Counter(
    "pynixd_substitutions_total",
    "Paths pynixd tried to fetch from a substituter",
    ["result"],  # ok, error, no_candidate
)

SUBSTITUTION_DURATION = Histogram(
    "pynixd_substitution_duration_seconds",
    "Time spent importing one substituted path, the query for a candidate included",
    buckets=(0.05, 0.25, 1, 5, 15, 60, 300, 900),
)

SUBSTITUTED_BYTES = Counter(
    "pynixd_substituted_bytes_total",
    "NAR bytes imported from substituters",
)

# The queue's own health record, and not `STORE_HEALTHY`. That one is about a
# build store the scheduler dispatches to; this is about a substituter the
# queue decides whether to wait for, and a store can be both.
SUBSTITUTER_WAITED_FOR = Gauge(
    "pynixd_substituter_waited_for",
    "Whether the queue still blocks a selection on this substituter (1 = yes)",
    ["store_id"],
)

# --- HTTP binary cache clients ---

GHA_CACHE_UPLOADS = Counter(
    "pynixd_gha_cache_uploads_total",
    "Built outputs pynixd queued for the GitHub Actions cache, by how the upload ended",
    ["store_id", "result"],  # uploaded, present, failed
)

BINARY_CACHE_NARINFO = Counter(
    "pynixd_binary_cache_narinfo_total",
    "`.narinfo` requests pynixd made to an upstream HTTP binary cache",
    ["store_id", "result"],  # hit, miss, error
)

HTTP_CACHE_UPSTREAM = Counter(
    "pynixd_http_cache_upstream_total",
    "Local HTTP cache misses answered from the upstream race",
    ["result"],  # stream
)

# --- Garbage collection ---
#
# Same shape as nixkube's GC series, so one dashboard reads both.

GC_CYCLES = Counter(
    "pynixd_gc_cycles_total",
    "Garbage collection passes this process has finished",
    ["result"],  # ok, error
)

GC_CYCLE_DURATION = Histogram(
    "pynixd_gc_cycle_duration_seconds",
    "Time one garbage collection pass took, planning included",
    buckets=(1, 5, 15, 30, 60, 120, 300, 600),
)

TREE_SECONDS = Histogram(
    "pynixd_tree_seconds",
    "Time to restore a tree of impure-cache from its bucket, or to save it there (docs/design/cache-in-a-bucket.md)",
    ["what", "result"],
    buckets=(0.5, 1, 2, 5, 10, 20, 40, 80, 120),
)

TREE_BYTES = Counter(
    "pynixd_tree_bytes_total",
    "Compressed bytes of trees of impure-cache that came from their bucket or went to it",
    ["what"],
)


def observe_tree(what: str, result: str, seconds: float, moved: int) -> None:
    TREE_SECONDS.labels(what=what, result=result).observe(seconds)
    TREE_BYTES.labels(what=what).inc(moved)


GC_PATHS_DELETED = Counter(
    "pynixd_gc_paths_deleted_total",
    "Store paths the collector has deleted",
)

GC_BYTES_FREED = Counter(
    "pynixd_gc_bytes_freed_total",
    "Bytes the collector reports it freed",
)

GC_STOPPED_SHORT = Counter(
    "pynixd_gc_stopped_short_total",
    "Collector passes that ended over their target: the dead paths left are in use, used within gc_min_life, or not in the cold tier",
)

GC_TRIGGER_SKIPPED = Counter(
    "pynixd_gc_trigger_skipped_total",
    "Collections that the watch of the disk did not start: the store is unchanged since a drive freed nothing, or its "
    "roots are not all known yet",
    ["reason"],  # unchanged, roots
)

# --- The cold tier's upload queue (nixidae/nixidae#1600) ---

COLD_QUEUE_PATHS = Gauge(
    "pynixd_cold_queue_paths",
    "Uncovered local paths in the cold tier's upload queue, by state",
    ["state"],  # urgent, background, busy, gated, publishable, parked
)

COLD_UPLOADED = Counter(
    "pynixd_cold_uploaded_total",
    "Paths the cold tier covered: a narinfo it put, or a stable store's answer",
    ["by"],  # bucket, stable
)

COLD_UPLOADED_BYTES = Counter(
    "pynixd_cold_uploaded_bytes_total",
    "Compressed NAR bytes the cold tier put in the bucket",
)

COLD_UPLOAD_FAULTS = Counter(
    "pynixd_cold_upload_faults_total",
    "Bucket refusals and transport faults while uploading",
    ["kind"],  # transient, permanent
)

BUCKET_LOST = Counter(
    "pynixd_bucket_lost_total",
    "Paths whose object the store's own bucket lost, found by a read: dropped from the database, restored from a "
    "substituter, or kept unreadable because other paths refer to them",
    ["result"],
)

COLD_LOST = Counter(
    "pynixd_cold_lost_total",
    "Paths the record said the cold tier held and its bucket did not have",
)

# One while the tier has stopped uploading: refusals across many paths, so the bucket or its credentials
# are wrong. The collector then deletes only what is already covered.
COLD_STOPPED = Gauge(
    "pynixd_cold_stopped",
    "Whether the cold tier stopped uploading after permanent refusals",
)

# Zero until the first pass finishes, so an alert reads it as
# `== 0 or time() - it > N`. A timestamp that stops advancing is what says the
# collector is stuck; no size gauge says that on its own.
GC_LAST_SUCCESS = Gauge(
    "pynixd_gc_last_success_timestamp_seconds",
    "When a garbage collection pass last finished, in unix seconds",
)

GC_STORE_USED_BYTES = Gauge(
    "pynixd_gc_store_used_bytes",
    "What the high watermark reads: bytes used on the store's file system, or in its bucket",
)

GC_STORE_CAPACITY_BYTES = Gauge(
    "pynixd_gc_store_capacity_bytes",
    "The size of the store's file system, or its bucket_capacity",
)

GC_BUCKET_STRAY_BYTES = Gauge(
    "pynixd_gc_bucket_stray_bytes",
    "Bytes in the store's bucket that no path names, such as build logs",
)

GC_BUCKET_LOG_BYTES = Gauge(
    "pynixd_gc_bucket_log_bytes",
    "Bytes of build logs in the store's bucket, a part of pynixd_gc_bucket_stray_bytes",
)

GC_BUCKET_LOGS_DELETED = Counter(
    "pynixd_gc_bucket_logs_deleted_total",
    "Build logs deleted from the store's bucket after their derivation and all it built left the store",
)


# Stale temporary-roots files the mirror unlinked. Nix removes these on
# its own traces (`gc.cc:193`); the mirror does the same on every wake, so
# a dead owner's file stops seeding within minutes instead of lingering.
class TempRootsReapedCollector:
    """The store counts the reaps in :data:`liveness.TEMP_ROOTS_REAPED`; this exports the count."""

    def collect(self) -> Iterable[Metric]:
        """Yield the one counter."""
        yield CounterMetricFamily(
            "pynixd_gc_temproots_reaped",
            "Stale temporary roots files the mirror has unlinked",
            value=TEMP_ROOTS_REAPED.value,
        )


REGISTRY.register(TempRootsReapedCollector())


class DrvHashMemoCollector:
    """The memos of :mod:`pynixd_store.drv_hash`, and the large derivations kept parsed, count in plain integers; this
    exports them. nixidae/nixidae#1761."""

    def collect(self) -> Iterable[Metric]:
        """Yield each count, labelled by memo."""
        memos = (("hashes", drv_hash.HASHES), ("deferred", drv_hash.DEFERRED), ("parsed", drv_parser.PARSED))
        for name, help_text, read in _MEMO_COUNTERS:
            family = CounterMetricFamily(f"pynixd_drv_hash_memo_{name}", help_text, labels=["memo"])
            for memo_name, memo in memos:
                family.add_metric([memo_name], read(memo.stats))
            yield family
        for name, help_text, read in _MEMO_GAUGES:
            gauge = GaugeMetricFamily(f"pynixd_drv_hash_memo_{name}", help_text, labels=["memo"])
            for memo_name, memo in memos:
                gauge.add_metric([memo_name], read(memo.stats))
            yield gauge

        rows = CounterMetricFamily(
            "pynixd_drv_hash_rows",
            "Rows of the hashes of derivations in the store database: read, missing for a derivation that was asked for,"
            " and written. failed counts the questions and rounds of writes that the database refused",
            labels=["result"],
        )
        for result in ("read", "missing", "written", "failed"):
            rows.add_metric([result], getattr(drv_hash_table.STATS, result))
        yield rows


type _MemoSeries = tuple[str, str, Callable[[MemoStats], int]]
_MEMO_COUNTERS: Final[tuple[_MemoSeries, ...]] = (
    ("hits", "Lookups the memo answered", lambda s: s.hits),
    ("misses", "Lookups the memo did not answer", lambda s: s.misses),
    ("filled", "Entries from a walk of the inputs on a worker thread, one file read each", lambda s: s.filled),
    ("joined", "Misses that waited for another caller's computation", lambda s: s.joined),
    ("evictions", "Entries removed for room", lambda s: s.evictions),
    (
        "young_evictions",
        "Entries removed for room younger than 10 minutes: the bound is below the working set",
        lambda s: s.young_evictions,
    ),
    ("expirations", "Entries removed after their idle lifetime", lambda s: s.expirations),
)
_MEMO_GAUGES: Final[tuple[_MemoSeries, ...]] = (
    ("entries", "Entries the memo holds", lambda s: s.entries),
    ("bytes", "Bytes the memo's entries are estimated to hold", lambda s: s.bytes),
)

REGISTRY.register(DrvHashMemoCollector())


class MemoryCollectionTimes:
    """How long each run of Python's memory collector took. Meanwhile no other thread runs, the event loop's neither,
    unless a finalizer that it calls releases the interpreter lock.

    :class:`StallWatchdog <pynixd.health.StallWatchdog>` times them. Plain numbers and not a :class:`Histogram`: a
    collection starts in whatever code allocates, also in code that holds a metric's lock, and that lock is not
    reentrant. ``python_gc_collections_total`` has the counts without the time. nixidae/nixidae#2169.
    """

    BOUNDS: Final = (0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 10.0, math.inf)

    def __init__(self) -> None:
        self._counts: dict[int, list[int]] = {}
        self._seconds: dict[int, float] = {}

    def record(self, generation: int, seconds: float) -> None:
        """Count one collection of *generation*."""
        # The sum first: a scrape on another thread reads it for each generation that has counts.
        self._seconds[generation] = self._seconds.get(generation, 0.0) + seconds
        counts = self._counts.setdefault(generation, [0] * len(self.BOUNDS))
        counts[bisect_left(self.BOUNDS, seconds)] += 1

    def collect(self) -> Iterable[Metric]:
        """Yield one histogram per generation, and no samples while nothing times the collections."""
        family = HistogramMetricFamily(
            "pynixd_python_gc_duration_seconds",
            "Time one run of Python's memory collector took; the process does nothing else meanwhile",
            labels=["generation"],
        )
        for generation, counts in sorted(self._counts.items()):
            bounds = ("+Inf" if bound == math.inf else str(bound) for bound in self.BOUNDS)
            family.add_metric(
                [str(generation)], list(zip(bounds, accumulate(counts), strict=True)), self._seconds[generation]
            )
        yield family


MEMORY_COLLECTIONS: Final = MemoryCollectionTimes()
REGISTRY.register(MEMORY_COLLECTIONS)

# --- HTTP binary cache ---

# `route` is the pattern aiohttp matched, not the path the client asked for.
# `/{hash}.narinfo` is one series; the path itself would be one series per
# store path.
HTTP_REQUESTS = Counter(
    "pynixd_http_requests_total",
    "Requests served on the HTTP interface",
    ["route", "method", "status"],
)

HTTP_REQUEST_DURATION = Histogram(
    "pynixd_http_request_duration_seconds",
    "Time one HTTP request took, including streaming its body",
    ["route", "method"],
    buckets=(0.001, 0.01, 0.1, 0.5, 2.5, 10, 60, 300),
)

HTTP_NAR_BYTES_SENT = Counter(
    "pynixd_http_nar_bytes_sent_total",
    "Bytes of NARs written to binary cache clients: the compressed ones under /zstd",
)

HTTP_NAR_BYTES_RECEIVED = Counter(
    "pynixd_http_nar_bytes_received_total",
    "NAR bytes accepted from binary cache uploads",
)

# --- Build info ---

BUILD_INFO = Gauge(
    "pynixd_build_info",
    "Always 1. The version rides on the label, which is how a dashboard joins on it",
    ["version"],
)

try:
    BUILD_INFO.labels(version=version("pynixd")).set(1)
except PackageNotFoundError:
    # Running from a source tree with no installed distribution. The series is
    # absent, which is a truthful answer, and not a reason to fail an import.
    log.debug("build_info_version_unavailable")


class StorePoolCollector:
    """Pool depth per store, read when a scrape asks for it.

    A collector and not three gauges, because the pool changes these counts on
    every acquire and release. A gauge kept in step costs an update per
    operation for a number nobody reads between scrapes, and it goes wrong the
    first time a path returns a connection by another route.

    The set holds weak references. A pool belongs to its store, and a store
    that goes away must not be held alive by the metrics registry.
    """

    def __init__(self) -> None:
        self._pools: WeakSet[ConnectionPool] = WeakSet()

    def register(self, pool: ConnectionPool) -> None:
        self._pools.add(pool)

    def collect(self) -> Iterable[Metric]:
        """Yield in-flight, idle and total connections for every live pool."""
        in_flight = GaugeMetricFamily(
            "pynixd_store_pool_in_flight_connections",
            "Pooled connections handed out and not yet returned",
            labels=["store_id"],
        )
        idle = GaugeMetricFamily(
            "pynixd_store_pool_idle_connections",
            "Pooled connections open and available",
            labels=["store_id"],
        )
        total = GaugeMetricFamily(
            "pynixd_store_pool_connections",
            "Connections the pool holds, in flight and idle",
            labels=["store_id"],
        )
        # Summed per `store_id`, and not one sample per pool. A store that is
        # removed and added again leaves the old pool in this set until the
        # collector runs, and two samples carrying the same labels make
        # Prometheus reject the **whole scrape** -- every series of this
        # process goes dark, not only these three.
        waiting = GaugeMetricFamily(
            "pynixd_upstream_ops_waiting",
            "Operations sent to the store and not yet answered",
            labels=["store_id"],
        )
        silence = GaugeMetricFamily(
            "pynixd_upstream_silence_seconds_max",
            "Longest time a waiting operation has heard nothing from the store (#93)",
            labels=["store_id"],
        )
        slots = GaugeMetricFamily(
            "pynixd_store_pool_slots",
            "Connection slots of each pool lane (#97)",
            labels=["store_id", "lane"],
        )
        slot_waiters = GaugeMetricFamily(
            "pynixd_store_pool_slot_waiters",
            "Operations waiting for a free slot of a pool lane now (#97)",
            labels=["store_id", "lane"],
        )
        slot_wait_max = GaugeMetricFamily(
            "pynixd_store_pool_slot_wait_seconds_max",
            "Longest current wait for a slot of a pool lane (#97)",
            labels=["store_id", "lane"],
        )
        counts: dict[str, tuple[int, int, int]] = {}
        quiet: dict[str, tuple[int, float]] = {}
        lanes: dict[tuple[str, str], tuple[int, int, float]] = {}
        now = time.monotonic()
        for pool in self._pools:
            size, waiters, longest_wait = lanes.get((pool.store_id, pool.lane), (0, 0, 0.0))
            lanes[pool.store_id, pool.lane] = (
                # A removed store's pool may linger here; its size is no extra slot.
                max(size, pool.max_connections),
                waiters + len(pool.slot_waiters),
                max([longest_wait, *(now - since for since in pool.slot_waiters)]),
            )
            was = counts.get(pool.store_id, (0, 0, 0))
            counts[pool.store_id] = (
                was[0] + pool.active_connections,
                was[1] + len(pool.idle_conns),
                was[2] + len(pool.all_conns),
            )
            ops, longest = quiet.get(pool.store_id, (0, 0.0))
            for conn in pool.waiting_on_upstream():
                op = conn.current_op
                if op is None:
                    continue
                ops += 1
                longest = max(longest, now - max(op[1], conn.r.last_read_at))
            quiet[pool.store_id] = (ops, longest)
        for store_id, (busy, free, held) in counts.items():
            in_flight.add_metric([store_id], busy)
            idle.add_metric([store_id], free)
            total.add_metric([store_id], held)
        for store_id, (ops, longest) in quiet.items():
            waiting.add_metric([store_id], ops)
            silence.add_metric([store_id], longest)
        for (store_id, lane), (size, waiters, longest_wait) in lanes.items():
            slots.add_metric([store_id, lane], size)
            slot_waiters.add_metric([store_id, lane], waiters)
            slot_wait_max.add_metric([store_id, lane], longest_wait)
        yield slots
        yield slot_waiters
        yield slot_wait_max
        yield in_flight
        yield idle
        yield total
        yield waiting
        yield silence


STORE_POOLS = StorePoolCollector()
REGISTRY.register(STORE_POOLS)


class StoreDatabaseCollector:
    """The connection slots of each store's SQLite database, its one turn to write, and the statements behind the other
    writes, read at a scrape (nixidae/nixidae#2281, nixidae/nixidae#2497).

    The label ``kind`` tells them apart (:attr:`LocalStoreDB.queues`): ``pool`` and ``write``. A store whose database is a server has no series of them, and one with no database has none at all.
    """

    def __init__(self) -> None:
        self._databases: WeakKeyDictionary[LocalStoreDB, str] = WeakKeyDictionary()

    def register(self, store_id: object, db: LocalStoreDB) -> None:
        self._databases[db] = str(store_id)

    def collect(self) -> Iterable[Metric]:
        """Yield the slots, their use and the waits of each live database."""
        labels = ["store_id", "kind"]
        size = GaugeMetricFamily("pynixd_store_db_slots", "Connection slots of the store's database", labels=labels)
        in_use = GaugeMetricFamily("pynixd_store_db_slots_in_use", "Connection slots taken now", labels=labels)
        waiting = GaugeMetricFamily("pynixd_store_db_slot_waiters", "Callers that wait for a slot now", labels=labels)
        longest = GaugeMetricFamily(
            "pynixd_store_db_slot_wait_seconds_max", "Longest current wait for a slot", labels=labels
        )
        waits = CounterMetricFamily("pynixd_store_db_slot_waits", "Checkouts that found no free slot", labels=labels)
        waited = CounterMetricFamily("pynixd_store_db_slot_wait_seconds", "Time those checkouts waited", labels=labels)
        # One sample per store: a store that opens its database again leaves the old one here until it is collected,
        # and two samples with the same labels make Prometheus reject the whole scrape.
        dbs = {store_id: db for db, store_id in list(self._databases.items()) if db.active}
        soon = GaugeMetricFamily(
            "pynixd_store_db_soon_waiting", "Statements that let the other writes go first", labels=["store_id"]
        )
        dropped = CounterMetricFamily(
            "pynixd_store_db_soon_dropped",
            "Such statements that were lost to an error or a full queue",
            labels=["store_id"],
        )
        for store_id, db in dbs.items():
            soon.add_metric([store_id], db.soon.waiting)
            dropped.add_metric([store_id], db.soon.dropped)
        latest = {(store_id, kind): slots for store_id, db in dbs.items() for kind, slots in db.queues.items()}
        for (store_id, kind), slots in latest.items():
            size.add_metric([store_id, kind], slots.size)
            in_use.add_metric([store_id, kind], slots.in_use)
            waiting.add_metric([store_id, kind], slots.waiting)
            longest.add_metric([store_id, kind], slots.longest_wait_s())
            waits.add_metric([store_id, kind], slots.waits)
            waited.add_metric([store_id, kind], slots.waited_s)
        yield from (size, in_use, waiting, longest, waits, waited, soon, dropped)


STORE_DATABASES = StoreDatabaseCollector()
REGISTRY.register(STORE_DATABASES)

BUILD_LIMIT_CHANGES = Counter(
    "pynixd_store_build_limit_changes_total",
    "Changes of a store's build limit, by direction and reason (#98)",
    ["store_id", "direction", "reason"],
)


class StorePressureCollector:
    """Each store's build limit and the host sample behind it. Issue #98.

    Reads :attr:`store.build_limit` and :attr:`store.monitor.health` at scrape, by
    attribute, because importing the store classes here is a cycle.
    """

    def __init__(self) -> None:
        self._stores: WeakSet[Any] = WeakSet()

    def register(self, store: object) -> None:
        self._stores.add(store)

    def collect(self) -> Iterable[Metric]:
        """Yield the limit, its reason, and the sample of each live store."""
        limit = GaugeMetricFamily("pynixd_store_build_limit", "Builds the store may run now (#98)", labels=["store_id"])
        reason = GaugeMetricFamily(
            "pynixd_store_build_limit_reason",
            "1 for the reason of the current build limit",
            labels=["store_id", "reason"],
        )
        pressure = GaugeMetricFamily(
            "pynixd_store_pressure_percent",
            "PSI avg10 of the store's host, machine-wide",
            labels=["store_id", "resource", "kind"],
        )
        available = GaugeMetricFamily(
            "pynixd_store_memory_available_bytes", "MemAvailable of the store's host", labels=["store_id"]
        )
        room = GaugeMetricFamily(
            "pynixd_store_build_memory_available_bytes",
            "Memory the store's builds may still use: the host's, bounded by the limit of their cgroup",
            labels=["store_id"],
        )
        most_room = GaugeMetricFamily(
            "pynixd_store_build_memory_bytes",
            "Memory the store's builds may use in all: the host's, bounded by the limit of their cgroup",
            labels=["store_id"],
        )
        load = GaugeMetricFamily("pynixd_store_load1", "1-minute load average of the store's host", labels=["store_id"])
        age = GaugeMetricFamily(
            "pynixd_store_sample_age_seconds", "Seconds since the last host sample of the store", labels=["store_id"]
        )
        # One sample per store_id: a removed and re-added store can linger
        # here, and duplicate labels make Prometheus reject the whole scrape.
        latest: dict[str, Any] = {str(store.store_id): store for store in self._stores}
        now = time.monotonic()
        for store_id, store in latest.items():
            build_limit = store.build_limit
            limit.add_metric([store_id], store.build_slots)
            reason.add_metric([store_id, str(build_limit.reason)], 1)
            if build_limit.sampled_at is None or store.monitor is None:
                continue
            age.add_metric([store_id], now - build_limit.sampled_at)
            health = store.monitor.health
            if health.psi is not None:
                for resource in ("cpu", "memory", "io"):
                    metric = getattr(health.psi, resource)
                    pressure.add_metric([store_id, resource, "some"], metric.some_avg10)
                    pressure.add_metric([store_id, resource, "full"], metric.full_avg10)
            if health.meminfo is not None and health.meminfo.mem_total:
                available.add_metric([store_id], health.meminfo.mem_available * 1024)
            if (memory := health.room) is not None:
                room.add_metric([store_id], memory.mem_available * 1024)
                most_room.add_metric([store_id], memory.mem_total * 1024)
            if health.load1 is not None:
                load.add_metric([store_id], health.load1)
        yield limit
        yield reason
        yield pressure
        yield available
        yield room
        yield most_room
        yield load
        yield age


STORE_PRESSURE = StorePressureCollector()
REGISTRY.register(STORE_PRESSURE)


class StoreTrafficCollector:
    """Wire bytes per store, read when a scrape asks for it.

    A collector and not a counter, for the same reason as
    :class:`StorePoolCollector`: nothing here updates a series per operation.
    The readers and writers count their own transport bytes with one
    int-add per transport read and flush, each pool folds its retired
    connections into two accumulators, and this sums live plus retired
    per ``store_id`` when asked. Directions match the NAR volume series:
    "in" is read from the peer, "out" is written to it.

    The third layer is the sticky below: the highest total reported per
    store, kept across pool replacement. A builder that re-registers is
    a new store object with a new pool whose counters start at zero;
    without this its lifetime numbers would reset on every reconnect,
    and no removal hook has to exist for that. Only stores with a live
    pool are emitted, so a store that is gone reads absent rather than
    frozen. The keys are store ids ever seen, which stays bounded like
    every other label in this file.
    """

    def __init__(self) -> None:
        self._pools: WeakSet[ConnectionPool] = WeakSet()
        self._sticky: dict[str, list[int]] = {}

    def register(self, pool: ConnectionPool) -> None:
        self._pools.add(pool)

    def collect(self) -> Iterable[Metric]:
        """Yield read and written wire bytes for every live pool's store."""
        # Summed per `store_id`, and not one sample per pool: the comment
        # on `StorePoolCollector.collect` says why duplicates are fatal.
        totals: dict[str, list[int]] = {}
        for pool in self._pools:
            read, written = pool.traffic_totals()
            was = totals.get(pool.store_id, [0, 0])
            totals[pool.store_id] = [was[0] + read, was[1] + written]
        family = CounterMetricFamily(
            "pynixd_store_wire_bytes",
            "Wire bytes moved with backend stores, all traffic on the connection",
            labels=["store_id", "direction"],
        )
        for store_id, (read, written) in totals.items():
            was = self._sticky.get(store_id, [0, 0])
            held = [max(was[0], read), max(was[1], written)]
            self._sticky[store_id] = held
            family.add_metric([store_id, "in"], held[0])
            family.add_metric([store_id, "out"], held[1])
        yield family


STORE_TRAFFIC = StoreTrafficCollector()
REGISTRY.register(STORE_TRAFFIC)


class StoreSpaceCollector:
    """How much room the store has, read when a scrape asks for it.

    A collector, and not a :class:`Gauge` that something keeps up to date. The answer
    costs one :func:`statvfs` and nothing else in pynixd needs it, so reading it on
    the scrape is both cheaper and fresher than a periodic write.

    **This is the file system that holds the store, and not the size of the
    store.** The two are not the same number and the difference is large:
    measured on this machine, ``sum(narSize)`` over ``ValidPaths`` answers 952 GB
    for a file system of 268 GB. NAR sizes add up without the deduplication
    and the hard links that the store on disk has, so that sum answers a
    question nobody asked.

    It is also too slow to serve. ``select count(*), sum(narSize)`` took 584 ms
    over 141,749 paths, against 0.010 ms for the :func:`statvfs` here. A scrape
    every 15 s cannot pay half a second.

    :meth:`read` makes the :func:`statvfs` and :meth:`collect` serves its answer: a hung mount
    blocks a :func:`statvfs` for good, so :meth:`read` runs in a thread (:func:`read_file_facts`)
    and :meth:`collect` runs on the event loop.
    """

    def __init__(self) -> None:
        self._stat: os.statvfs_result | None = None

    def read(self) -> None:
        path = real_store_dir()
        try:
            self._stat = os.statvfs(path)
        except OSError:
            # A store directory that is gone or unreadable is not a reason to
            # fail a scrape: every other metric in the registry is still an
            # answer. Absent series read as absent on a dashboard, which is
            # what this is.
            log.warning("store_space_unreadable", path=path, exc_info=True)
            self._stat = None

    def collect(self) -> Iterable[Metric]:
        """Yield the two numbers of the last :meth:`read`, or nothing when it found the store unreachable."""
        stat = self._stat
        if stat is None:
            return
        yield GaugeMetricFamily(
            "pynixd_store_filesystem_size_bytes",
            "Total size of the file system that holds the store directory",
            value=stat.f_blocks * stat.f_frsize,
        )
        # `f_bavail` and not `f_bfree`: the reserved blocks are not available
        # to pynixd, and a dashboard that reads `f_bfree` says there is room
        # where a build would fail.
        yield GaugeMetricFamily(
            "pynixd_store_filesystem_available_bytes",
            "Space on that file system available to this user",
            value=stat.f_bavail * stat.f_frsize,
        )


STORE_SPACE = StoreSpaceCollector()
REGISTRY.register(STORE_SPACE)


# --- appstarter ---

APPSTARTER_STATE = Path("var/appstarter/state.json")
"""Where ``appstarter init`` records what it put in the store, relative to the
store root. See :class:`AppstarterCollector`."""


class AppstarterCollector:
    """Whether this pod runs what its deployment asks for, or the image's copy.

    ``appstarter init`` fetches the environment the deployment names, and when
    that fetch fails it seeds the store from the copy baked into the image
    instead. That is deliberate -- a pod that starts behind beats a pod that
    does not start -- and it is invisible from outside: the pod is Running and
    every probe passes either way. The two store paths in ``state.json`` are the
    only thing that says which happened.

    **Read from the file and on the scrape, not from the environment at
    import.** ``appstarter run`` puts both paths in the environment of the
    container it execs, and only some of these containers are started that way
    -- the builder runs its program directly. The store they share answers for
    all of them.

    **Absent rather than zero when the file cannot be read.** A process that
    cannot tell must not report "not degraded", which is the one answer that
    would hide exactly what this exists to show. Alert on ``== 1``, and on
    ``absent()`` separately if the silence itself matters.

    **1 is a state, not an event: it cannot clear while the pod lives.**
    ``appstarter init`` is an ``initContainer``, and a container restart does not
    re-run one -- a pod killed by its liveness probe comes back onto the same
    store and reports the same bit. Only a new pod, or a sandbox the kubelet
    recreates after a node restart, decides it again. So an alert on ``== 1``
    needs no ``for:`` beyond a scrape or two, will not flap, and stays firing
    until somebody replaces the pod.

    The paths are deliberately not labels: this module's rule against store
    paths holds, the bit is what an alert needs, and the paths are in the
    pod's log and in ``APPSTARTER_RUNNING_STORE_PATH``.

    The store root is the parent of the *real* store directory, so a chroot
    store finds its own state file rather than the host's.

    :meth:`read` reads the file in a thread (:func:`read_file_facts`); :meth:`collect` serves its answer on the event loop.
    """

    def __init__(self) -> None:
        self._degraded: bool | None = None

    def read(self) -> None:
        path = Path(real_store_dir()).parent / APPSTARTER_STATE
        self._degraded = None
        try:
            recorded = json.loads(path.read_text())
            wanted, running = recorded["wanted"], recorded["running"]
        except (OSError, ValueError, KeyError, TypeError):
            # Deliberately silent. `REGISTRY.register` calls `collect()` once
            # to check for a duplicate metric name, so anything written here
            # lands on stdout during import -- which broke the JSON a probe in
            # this suite reads out of a bare interpreter. A scrape every 15
            # seconds would then repeat it for ever. The absent series is the
            # signal.
            return
        self._degraded = wanted != running

    def collect(self) -> Iterable[Metric]:
        """Yield the one bit of the last :meth:`read`, or nothing when it found no state."""
        if self._degraded is None:
            return
        yield GaugeMetricFamily(
            "pynixd_appstarter_degraded",
            "1 when this pod runs the environment baked into its image instead of the one the deployment asks for",
            value=float(self._degraded),
        )


APPSTARTER = AppstarterCollector()
REGISTRY.register(APPSTARTER)


def read_file_facts() -> None:
    """The file reads behind the scrape. Blocking: the scrape runs it in a thread first."""
    STORE_SPACE.read()
    APPSTARTER.read()


def get_metrics_response() -> tuple[bytes, str]:
    """Generate a Prometheus-formatted metrics response."""
    return generate_latest(REGISTRY), CONTENT_TYPE_LATEST


# --- Public readers ---
#
# Cumulative counters exist only here: no other structure remembers lifetime
# totals, so these functions are the one way to read them in-process (the
# `pynixd state` collector uses them). Point-in-time state (queue depth,
# sessions, store health) reads its own sources instead: it costs no
# recording, cannot drift, and stays answered when `metrics_enabled` is
# false. These readers follow that switch -- a deployment that records
# nothing reports zeros here.


def _sample(name: str, labels: dict[str, str] | None = None) -> float:
    """One sample from the default registry, or 0 when never recorded."""
    value = REGISTRY.get_sample_value(name, labels or {})
    return value if value is not None else 0.0


def nar_bytes_received_total() -> int:
    """NAR bytes taken from clients, both multi-path and single-path loops."""
    return int(
        _sample("pynixd_nar_forward_bytes_total") + _sample("pynixd_nar_add_bytes_total"),
    )


def nar_paths_received_total() -> int:
    """Store paths taken from clients, both multi-path and single-path loops."""
    return int(
        _sample("pynixd_nar_forward_paths_total") + _sample("pynixd_nar_add_paths_total"),
    )


def nar_bytes_served_total() -> int:
    """NAR bytes served to clients from ``NarFromPath``."""
    return int(_sample("pynixd_nar_serve_bytes_total"))


def nar_paths_served_total() -> int:
    """Store paths served to clients from ``NarFromPath``."""
    return int(_sample("pynixd_nar_serve_paths_total"))


def builds_completed_by_status() -> dict[str, int]:
    """Finished builds by outcome. Keys come from the metric's labels."""
    return {
        status: int(_sample("pynixd_builds_completed_total", {"status": status})) for status in ("success", "failure")
    }


def sessions_accepted_by_transport() -> dict[str, int]:
    """Accepted client sessions by transport. Keys come from the metric's labels."""
    return {
        transport: int(_sample("pynixd_daemon_sessions_accepted_total", {"transport": transport}))
        for transport in ("ssh", "unix", "reverse")
    }


def store_wire_bytes(store_ids: Iterable[str]) -> dict[str, dict[str, int]]:
    """Per-store wire bytes by direction, for the stores named.

    A store with no traffic reads zeros, like every other reader here.
    """
    wired = {}
    for store_id in store_ids:
        wired[store_id] = {
            "wire_bytes_in": int(_sample("pynixd_store_wire_bytes_total", {"store_id": store_id, "direction": "in"})),
            "wire_bytes_out": int(_sample("pynixd_store_wire_bytes_total", {"store_id": store_id, "direction": "out"})),
        }
    return wired


def store_transfers(store_ids: Iterable[str]) -> dict[str, dict[str, int]]:
    """Per-store NAR movement by direction, for the stores named.

    A store with no traffic reads zeros, like every other reader here.
    """
    transfers = {}
    for store_id in store_ids:
        transfers[store_id] = {
            "bytes_in": int(
                _sample("pynixd_store_transfer_nar_bytes_total", {"store_id": store_id, "direction": "in"})
            ),
            "bytes_out": int(
                _sample("pynixd_store_transfer_nar_bytes_total", {"store_id": store_id, "direction": "out"})
            ),
            "paths_in": int(_sample("pynixd_store_transfer_paths_total", {"store_id": store_id, "direction": "in"})),
            "paths_out": int(_sample("pynixd_store_transfer_paths_total", {"store_id": store_id, "direction": "out"})),
        }
    return transfers
