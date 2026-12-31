"""The waiting builds a provisioner may launch a builder for. nixidae/nixidae#1198.

A build counts when the last scheduling pass left it with no store
(:attr:`Placer.no_candidate`) or with every candidate at its build limit
(:attr:`Placer.held_by_pressure`). A build that waits for a local slot, or for
machines its client named, does not: a new machine would not take it. A
build whose client named a pool does: that pool's new machine takes it. A
``preferLocalBuild`` build counts only with no store: nixpkgs sets it on every
``fetchurl``, and one that needs a pool's feature has no local store to prefer. A build that gave up on
enough machines (:attr:`QueuedBuild.worth_a_launch`) counts for none.

A build that only a pool may take (:attr:`QueuedBuild.not_here`) counts at once and always: no other store will ever
free a slot for it, and ``preferLocalBuild`` has no local store to prefer. While a guest has the slot of a machine that is
up, :func:`~pynixd.provisioning.decide.without_slot` lets it wait a while.

A pool's backlog (:func:`backlogs`) counts by the same rule, over every queued
build and every build a goal will run once its inputs exist
(:attr:`Scheduler.ahead`). nixidae/nixidae#1740.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from ..serde import BuildMode
from ..system_features import effective_required_features
from .decide import Backlog, Pool, Want, choices

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence, Set

    from nix_daemon_protocol.ids import BuildId, StoreId

    from ..ahead import AheadKind, Early, Tally
    from ..build_queue import QueuedBuild


def reaching(builders: frozenset[StoreId] | None, pools: tuple[str, ...]) -> bool:
    """Whether a build may run on a pool's machine: its client named no builders, or named a pool."""
    return builders is None or bool(pools)


def reaches_pools(build: QueuedBuild) -> bool:
    return reaching(build.builders, build.pools)


def counting(builders: frozenset[StoreId] | None, pools: tuple[str, ...], mode: int, build_local: bool) -> bool:
    """Whether a build is a reason to launch a machine."""
    return reaching(builders, pools) and mode == BuildMode.NORMAL and not build_local


def counts(build: QueuedBuild) -> bool:
    return build.worth_a_launch and counting(
        build.builders,
        build.pools,
        build.request.build_mode,
        build.request.derivation.build_local and not build.not_here,
    )


def counts_without_store(build: QueuedBuild) -> bool:
    """:func:`counts` for a build no store takes, the local one included. nixidae/nixidae#2149."""
    return build.worth_a_launch and counting(build.builders, build.pools, build.request.build_mode, build_local=False)


def want_of(build: QueuedBuild, held_for: float | None = None, waited: float | None = None) -> Want:
    return Want(
        build.request.derivation.platform,
        frozenset(effective_required_features(build.request)),
        held_for=held_for,
        pools=build.pools,
        alone=build.share is False,
        waited=waited,
        gave_up=frozenset(store_id for store_id in build.store_failures if build.is_blacklisted(store_id)),
        build_id=build.build_id,
    )


def wants(builds: Iterable[QueuedBuild], held: Set[BuildId] = frozenset(), now: float = 0.0) -> list[Want]:
    """Each build as demand (:func:`demand_of`); a build that is none is left out."""
    return [want for build in builds if (want := demand_of(build, build.build_id in held, now)) is not None]


def demand_of(build: QueuedBuild, held: bool, now: float) -> Want | None:
    """*build* as demand, or None. One that is *held* waits for a busy store; *now* is :func:`time.monotonic`."""
    if not build.is_pending or not (counts(build) if held else counts_without_store(build)):
        return None
    waited = now - build.enqueued_at
    return want_of(
        build,
        held_for=waited if held and not build.not_here else None,
        waited=waited if build.not_here else None,
    )


def is_between_passes(build: QueuedBuild) -> bool:
    """Whether *build* waits for a machine although no pass said so yet: only a pool's machine may take it. Its goal
    has let go of what it held in :attr:`Scheduler.ahead`, and a machine that waits for it must not end now."""
    return build.not_here and bool(build.pools) and not build.builders and build.assigned_store_id is None


def early_wants(pools: Iterable[Pool], ahead: Iterable[Early], queued: Set[str], now: float) -> list[Want]:
    """Builds ahead of the queue as demand, for the pools that start a machine that early. *ahead*: the oldest first.
    *queued*: the derivations that the queue holds, which count there.

    One for each pool: the builds of one request often need each other, so side by side they would rent machines that wait
    in turn.
    """
    limits = {pool.name: pool.launch_ahead_seconds for pool in pools}
    found: dict[str, Want] = {}
    for one in ahead:
        names = tuple(name for name in one.pools if now - one.since < limits.get(name, 0.0))
        if names and names[0] not in found and one.drv_path not in queued:
            found[names[0]] = Want(one.platform, one.features, pools=names, alone=one.alone, waited=0.0)
    return list(found.values())


def backlogs(
    pools: Sequence[Pool],
    queued: Iterable[QueuedBuild],
    ahead: Mapping[AheadKind, Tally],
    slots: Mapping[str, int],
    counts_for: Mapping[BuildId, str] | None = None,
) -> dict[str, Backlog]:
    """Each pool's backlog: the queued builds no store took yet and the builds ahead, by the first pool that builds
    each. *slots*: by pool, the build slots of the stores outside it that take its builds. *counts_for*: the pool of
    each build that waits for a machine (:func:`~pynixd.provisioning.decide.assigned`), so that no second pool starts one
    for it."""
    by_name = {pool.name: pool for pool in pools}
    counts_for = counts_for or {}
    known: dict[str, float] = {}
    unknown: dict[str, int] = {}

    def add(want: Want, seconds: float, without: int) -> None:
        name = counts_for.get(want.build_id) if want.build_id is not None else None
        found = [by_name[name]] if name is not None else choices(pools, want)
        for pool in found[:1]:
            known[pool.name] = known.get(pool.name, 0.0) + seconds
            unknown[pool.name] = unknown.get(pool.name, 0) + without

    for build in queued:
        if build.is_pending and build.assigned_store_id is None and counts(build):
            ms = build.expected_duration
            add(want_of(build), 0.0 if ms is None else ms / 1000, int(ms is None))
    for kind, tally in ahead.items():
        if counting(kind.builders, kind.pools, kind.build_mode, kind.build_local and not kind.not_here):
            want = Want(kind.platform, kind.features, pools=kind.pools)
            add(want, tally.known_seconds, tally.unknown)
    return {
        pool.name: Backlog(
            known_seconds=known.get(pool.name, 0.0), unknown=unknown.get(pool.name, 0), slots=slots.get(pool.name, 0)
        )
        for pool in pools
    }


def launchable(pools: Iterable[Pool], build: QueuedBuild) -> bool:
    """Whether a pool's machine may take *build*: placement waits for one instead of failing the build.

    Not :func:`counts`: a check build launches no machine, but takes one another build launched.
    """
    return build.worth_a_launch and reaches_pools(build) and any(pool.builds(want_of(build)) for pool in pools)
