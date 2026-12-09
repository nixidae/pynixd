"""Which builders pynixd's own sandbox builds for: the local store's, and another local store's that runs no daemon.

The local store's sandbox takes every build on op 36's `pynixd` route, and refuses what it cannot build
(`Executor.run`); on the `daemon` route the daemon builds. A store pynixd relays to a daemon takes every build there,
so the scheduler gives it no sandbox.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd.config import LocalBinaryCacheSpec, LocalSocketStoreSpec, PynixdSettings
from pynixd.context import PynixdContext
from pynixd.op_routes import OpRoute
from pynixd.scheduler import Scheduler
from pynixd.store import local_store_for
from pynixd.store.bucket_store import BucketStore
from pynixd.store.served import ServedLocalStore
from tests.conftest import make_test_spec

if TYPE_CHECKING:
    from pathlib import Path

NO_DAEMON = StoreId("no-daemon")
DAEMON = StoreId("daemon")


def _store(store_id: StoreId, path: Path, *, daemon: bool, build_route: OpRoute | None = None) -> ServedLocalStore:
    routes = {} if build_route is None else {"BuildDerivation": build_route}
    spec = make_test_spec(store_id=store_id, store_path=path / store_id, no_probe=True, daemon=daemon, op_routes=routes)
    return local_store_for(spec)


async def test_the_scheduler_gives_a_sandbox_to_the_local_store_and_to_one_with_no_daemon(tmp_path: Path) -> None:
    local = _store(LOCAL_STORE_ID, tmp_path, daemon=False)
    no_daemon = _store(NO_DAEMON, tmp_path, daemon=False)
    relay = make_test_spec(store_id=DAEMON, store_path=tmp_path / DAEMON, no_probe=True, managed=False, use_db=False)
    daemon = relay.to_store(DAEMON)
    ctx = PynixdContext(
        settings=PynixdSettings(), _stores={LOCAL_STORE_ID: local, NO_DAEMON: no_daemon, DAEMON: daemon}
    )
    scheduler = Scheduler(ctx)
    assert scheduler.local_builder is not None
    assert scheduler._sandbox_of(scheduler.local_builder) is local.sandbox_builder
    assert scheduler._sandbox_of(scheduler.stores[NO_DAEMON]) is no_daemon.sandbox_builder
    assert scheduler._sandbox_of(scheduler.stores[DAEMON]) is None


async def test_on_the_daemon_route_the_local_store_has_no_sandbox(tmp_path: Path) -> None:
    """The route of op 36 is the daemon's, so the daemon builds every build into the local store."""
    local = _store(LOCAL_STORE_ID, tmp_path, daemon=True, build_route=OpRoute.daemon)
    scheduler = Scheduler(PynixdContext(settings=PynixdSettings(), _stores={LOCAL_STORE_ID: local}))
    assert scheduler.local_builder is not None
    assert local.sandbox_builder is not None
    assert scheduler._sandbox_of(scheduler.local_builder) is None


async def test_a_bucket_local_store_builds_nothing_and_runs_the_post_build_hook(tmp_path: Path) -> None:
    """A bucket keeps no files here, so nothing builds into it; a build elsewhere still runs the local hook."""
    spec = LocalSocketStoreSpec(
        store_id=LOCAL_STORE_ID,
        store_path=tmp_path / "bucket",
        daemon=False,
        pynixd_writes=True,
        bucket=LocalBinaryCacheSpec(path=tmp_path / "cache", secret_key=tmp_path / "cache.sec"),
    )
    store = BucketStore(spec)
    ctx = PynixdContext(settings=PynixdSettings(), _stores={LOCAL_STORE_ID: store})
    scheduler = Scheduler(ctx)
    assert scheduler.local_builder is None
    assert store.sandbox_builder is None
    assert scheduler.executor.post_build_hook is store.post_build_hook
