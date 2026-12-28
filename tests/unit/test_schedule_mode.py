"""Where ``schedule_mode`` sends a client's ``BuildDerivation``: the queue, or op 36 on the local store."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from pynixd.config import ScheduleMode
from pynixd.proxy import DaemonProxy


def _queues(
    mode: ScheduleMode, *, stores: dict[str, object], local_builds: bool, away: dict[str, object] | None = None
) -> bool:
    proxy = SimpleNamespace(
        schedule_mode=mode,
        scheduler=SimpleNamespace(stores=stores, placer=SimpleNamespace(start_failures=lambda: away or {})),
        local_store=SimpleNamespace(builds_itself=local_builds),
    )
    rule = DaemonProxy.use_scheduler_for_builds.fget
    assert rule is not None
    return bool(rule(proxy))  # type: ignore[arg-type]  # a stand-in with the three attributes the rule reads


@pytest.mark.parametrize(
    ("stores", "local_builds", "queues"),
    [
        ({}, True, False),
        ({"remote": object()}, True, True),
        ({"remote": object()}, False, True),
        # A bucket store with no builder yet: op 36 refuses for good, and the queue waits for a reverse builder.
        ({}, False, True),
    ],
)
def test_auto_queues_unless_only_the_local_store_builds(
    stores: dict[str, object], local_builds: bool, queues: bool
) -> None:
    assert _queues(ScheduleMode.auto, stores=stores, local_builds=local_builds) is queues


def test_a_builder_that_starts_or_failed_its_start_takes_the_build_to_the_queue() -> None:
    """With no other builder, the build fell to the local daemon, which said "no builder for this system" for a
    builder on its way. In the queue the build waits for it, or fails naming it. nixidae/nixidae#2377."""
    assert _queues(ScheduleMode.auto, stores={}, local_builds=True, away={"remote": object()})


def test_proxy_and_scheduler_ignore_the_stores() -> None:
    assert not _queues(ScheduleMode.proxy, stores={}, local_builds=False)
    assert _queues(ScheduleMode.scheduler, stores={}, local_builds=True)
