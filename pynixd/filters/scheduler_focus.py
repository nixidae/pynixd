"""Drop noisy debug/trace logs for scheduler-focused benchmarking.

Keeps: build lifecycle, scheduler, decomposition, resolution events,
errors, warnings, and all non-debug level messages.
Drops: SSH channel lifecycle, per-operation trace, SQL queries.
"""

from typing import Any

KEEP_EVENTS = frozenset(
    {
        "build_enqueued",
        "build_derivation_enqueued",
        "build_completed",
        "build_failed",
        "build_fasttracked_local",
        "build_assigned_to_store",
        "build_sending_inputs",
        "build_executing",
        "build_executed",
        "build_observed",
        "pulling_paths",
        "held_outputs_sent_on",
        "pulled_paths_into_local_store",
        "scheduler_started",
        "scheduler_request_resolved",
        "scheduler_request_resolved_with_failure",
        "store_added_to_scheduler",
        "store_probed",
        "store_reconnected",
        "systems_probed",
        "features_probed",
        "resolved_derivation",
        "registering_dep_realisation_on_builder",
        "register_dep_realisation_failed",
        "trampoline_detected",
        "trampoline_build_enqueued",
        "trampoline_drv_not_found",
        "dynamic_dep_linked",
        "unix_client_connected",
        "client_protocol_negotiated",
        "client_handshake_complete",
        "local_store_db_connected",
        "local_store_db_disabled",
        "no_servers_started",
        "reverse_server_listening",
        "reverse_builder_registration",
        "reverse_store_added",
        "reverse_builder_disconnected",
        "http_cache_narinfo_upstream_hit",
        "http_cache_nar_redirect",
        # The only record of which key logged in, and with which role.
        "ssh_key_auth",
    },
)

KEEP_LOGGERS = frozenset(
    {
        "pynixd.scheduler",
        "pynixd.trampoline",
        "pynixd.build_queue",
        "pynixd.proxy",
        "pynixd.unix_server",
        "pynixd.store.base",
        "pynixd.instance",
        "pynixd.reverse_server",
        "pynixd.reverse_client",
        # Collection runs rarely and its lines are the operator's whole
        # window into a pass: the plan counts, the weight ranking, the
        # delete report. Filtering them blinds `pynixd gc`, which is how a
        # dry-run went green with an empty plan and nothing said why.
        "pynixd.gc",
        # The store package's own: the database's open mode and its WAL
        # checkpoints, and GC seeds and stale roots. Rare lines, and without
        # them a checkpoint looked as if it never ran (nixidae/nixidae#1136).
        "pynixd_store.local_store_db",
        "pynixd_store.sqlite_db",
        # `db_crossings`: one line a minute for each database, where the time of its calls goes (nixidae/nixidae#2364).
        "pynixd_store.crossings",
        "pynixd_store.gc",
        "pynixd_store.liveness",
        # A launch, an end and its reason: the only record of what a cloud
        # builder cost, and dynhetz dropped every line (nixidae/nixidae#1198).
        "pynixd.provisioning.provisioner",
        "pynixd.provisioning.ec2",
        # The fetch plan and each fetched input: one line per input of a
        # build. Without them a plan of no fetches looked like a slow push.
        "pynixd.input_fetch",
        # `build_limit_changed`: at most one line per settle (10 s). Without it a
        # stall at a build limit of 1 left no trace of when or why (nixidae/nixidae#1808).
        "pynixd.pressure",
        # `staging_imported`: at most one line per build with deferred inputs, the only record of which ones the
        # local store downloaded after all (nixidae/nixidae#2022).
        "pynixd.staging",
        # `outputs_held` and `outputs_released`: a rented machine that keeps an output for a later build ran for six
        # minutes with no build, and no line said why (nixidae/nixidae#2461).
        "pynixd.output_holds",
        # What a machine puts into the bucket of its pool, and when: a few lines per large build.
        "pynixd.large_results",
        "pynixd.housekeeping",
        # The background sync's start, its failure, and the start check after a crash: rare lines, and the only
        # record of whether new paths skipped their own sync (nixidae/nixidae#1080).
        "pynixd.store.engine_store",
    },
)

KEEP_LOGGERS_DEBUG = frozenset(
    {
        "pynixd.scheduler",
        "pynixd.build_queue",
    },
)

DROP_LOGGERS = frozenset({"pynixd.serde.AddMultipleToStoreRequest"})

ALWAYS_KEEP_LEVELS = frozenset({"error", "critical"})


def filter(logger: object, method_name: str, event_dict: dict[str, Any]) -> dict[str, Any] | None:  # noqa: A001 — plugin convention
    level = event_dict.get("level", "").lower()
    logger_name = getattr(logger, "name", "")
    if level in ALWAYS_KEEP_LEVELS or method_name in ALWAYS_KEEP_LEVELS:
        return event_dict

    if logger_name in DROP_LOGGERS:
        return None

    if level not in ("debug", "info", "trace"):
        return event_dict

    if event_dict.get("event") in KEEP_EVENTS:
        return event_dict

    if logger_name in KEEP_LOGGERS_DEBUG:
        return event_dict
    if logger_name in KEEP_LOGGERS and method_name != "debug":
        return event_dict

    return None
