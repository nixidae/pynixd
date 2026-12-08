"""The host daemon as a substituter (`docs/design/store-architecture.md`, "Substituters").

`DaemonSubstitution` sends EnsurePath to the daemon and reads validity in the served store. The goals ask it only
for a path no backend reaches, so neither call is a client's use of the path: neither marks it.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from nix_daemon_protocol.ids import StoreId
from pynixd.config import LocalBinaryCacheSpec, LocalSocketStoreSpec
from pynixd.store import local_store_for
from pynixd.store.base import marking
from pynixd.store.local_daemon import LocalStore
from pynixd.substituters import DaemonSubstitution
from pynixd_store.store_path import StorePath

if TYPE_CHECKING:
    from collections.abc import Iterable

PATH = StorePath("/nix/store/00000000000000000000000000000001-fetched")


class _Daemon:
    """Records each call and whether it would mark the paths it names."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, object, bool]] = []
        self.valid: set[StorePath] = set()

    async def ensure_path(self, path: StorePath) -> None:
        self.calls.append(("ensure_path", path, marking()))
        self.valid.add(path)

    async def query_missing(self, targets: Iterable[object]) -> str:
        self.calls.append(("query_missing", list(targets), marking()))
        return "plan"

    async def is_valid_path(self, path: StorePath) -> bool:
        self.calls.append(("is_valid_path", path, marking()))
        return path in self.valid


def _route() -> tuple[DaemonSubstitution, _Daemon, _Daemon]:
    daemon, served = _Daemon(), _Daemon()
    return DaemonSubstitution(cast("Any", daemon), cast("Any", served)), daemon, served


async def test_the_daemon_fetches_and_the_served_store_answers_validity() -> None:
    route, daemon, served = _route()
    served.valid.add(PATH)

    await route.ensure_path(PATH)

    assert await route.holds(PATH)
    assert daemon.calls == [("ensure_path", PATH, False)]
    assert served.calls == [("is_valid_path", PATH, False)]


async def test_a_path_the_served_store_lacks_is_not_held() -> None:
    route, _daemon, served = _route()

    assert not await route.holds(PATH)
    assert served.calls == [("is_valid_path", PATH, False)]


async def test_the_plan_is_the_daemons_and_marks_nothing() -> None:
    route, daemon, _served = _route()

    assert await route.plan(["target"]) == "plan"  # type: ignore[list-item, comparison-overlap]  # a fake target and answer
    assert daemon.calls == [("query_missing", ["target"], False)]


def _spec(**update: Any) -> LocalSocketStoreSpec:
    fields = {"store_id": StoreId("local"), "store_path": Path("/s"), "daemon": False, "pynixd_writes": True}
    return LocalSocketStoreSpec(**{**fields, **update})


def test_the_daemon_of_a_store_that_runs_one_substitutes_and_no_other() -> None:
    """A routed store's daemon client, never the routed store: its routes would send EnsurePath to the engine."""
    routed = local_store_for(_spec(daemon=True))
    substitution = DaemonSubstitution.of(routed)
    assert substitution is not None
    assert substitution.daemon is routed.daemon_client
    assert isinstance(substitution.daemon, LocalStore)
    assert substitution.served is routed
    assert DaemonSubstitution.of(local_store_for(_spec())) is None
    bucket = LocalBinaryCacheSpec(path=Path("/cache"), secret_key=Path("/cache.sec"))
    assert DaemonSubstitution.of(local_store_for(_spec(bucket=bucket))) is None
