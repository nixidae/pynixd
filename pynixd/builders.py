"""Builders: what the scheduler places a build on (`docs/design/store-architecture.md`, "Builders").

A builder has one identity for its whole life. A reverse builder that dials
in again comes back as a new store object under the same id
(`instance.py`, `_host_store`); its builder stays, and only the store it
talks to changes.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from nix_daemon_protocol.ids import StoreId

    from .monitor import ResourceMonitor
    from .pressure import BuildLimit
    from .psi import CpuUtil
    from .store.base import Store
    from .store.scheduled import ScheduledStore

__all__ = ["Builder"]


class Builder:
    """A machine the scheduler places builds on, and the store it talks to there.

    *builds_into* is where the outputs of a build here appear: the store
    itself for a remote daemon, the served store for the local builder.
    """

    def __init__(self, store: ScheduledStore, builds_into: Store) -> None:
        self.store_id: StoreId = store.store_id
        self.store = store
        """The store this builder talks to now; a reconnect replaces it."""
        self.builds_into = builds_into

    def __repr__(self) -> str:
        return f"Builder({self.store_id!r})"

    # ── Placement: read from the store until each family moves here ─────

    @property
    def session_only(self) -> bool:
        return self.store.session_only

    @property
    def pool(self) -> str | None:
        return self.store.pool

    @property
    def mandatory_features(self) -> frozenset[str]:
        return self.store.mandatory_features

    @property
    def runs_daemon(self) -> bool:
        return self.store.runs_daemon

    @property
    def cores(self) -> int | None:
        return self.store.cores

    @property
    def build_cores(self) -> int | None:
        return self.store.build_cores

    @property
    def cpu_util(self) -> CpuUtil | None:
        return self.store.cpu_util

    @property
    def monitor(self) -> ResourceMonitor | None:
        return self.store.monitor

    @property
    def score_penalty(self) -> float:
        return self.store.score_penalty

    @property
    def priority(self) -> float:
        return self.store.priority

    @property
    def is_healthy(self) -> bool:
        return self.store.is_healthy

    @property
    def no_schedule(self) -> bool:
        return self.store.no_schedule

    @property
    def last_resort(self) -> bool:
        return self.store.last_resort

    @property
    def build_limit(self) -> BuildLimit:
        return self.store.build_limit

    @property
    def feature_matrix(self) -> dict[str, set[str]]:
        return self.store.feature_matrix

    @property
    def setup_seconds(self) -> float | None:
        return self.store.setup_seconds

    @property
    def in_flight(self) -> int:
        return self.store.in_flight

    @property
    def draining(self) -> bool:
        return self.store.draining

    @draining.setter
    def draining(self, value: bool) -> None:
        self.store.draining = value

    @property
    def disk_full_until(self) -> float:
        return self.store.disk_full_until

    @disk_full_until.setter
    def disk_full_until(self, value: float) -> None:
        self.store.disk_full_until = value

    def supports_derivation(self, system: str, features: set[str] | None = None) -> bool:
        return self.store.supports_derivation(system, features)

    async def until_idle(self) -> None:
        await self.store.until_idle()
