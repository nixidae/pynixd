"""A store spec with `daemon = false`: pynixd answers every operation, and starts and reaches no daemon."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from nix_daemon_protocol.constants import FEATURE_DELETE_DEAD_SPECIFIC_REFERRERS, FEATURE_REALISATION_WITH_PATH
from nix_daemon_protocol.ids import StoreId
from pynixd.config import LocalSocketStoreSpec
from pynixd.exceptions import NoDaemonError
from pynixd.op_routes import OpRoute
from pynixd.serde import IsValidPathRequest, StorePath
from pynixd.store import local_store_for
from pynixd.store.abilities import LocalBuildStore, LocalFSStore, LogStore, OptimiseStore, VerifyStore
from pynixd.store.daemon import DaemonStore
from pynixd.store.local_daemon import LocalStore
from pynixd.store.no_daemon import NoDaemonStore

_NIX_2_35 = {FEATURE_REALISATION_WITH_PATH, FEATURE_DELETE_DEAD_SPECIFIC_REFERRERS}


def _spec(**update: Any) -> LocalSocketStoreSpec:
    return LocalSocketStoreSpec(
        **{"store_id": StoreId("local"), "store_path": Path("/s"), "daemon": False, "pynixd_writes": True, **update}
    )


@pytest.mark.parametrize(
    ("update", "message"),
    [
        ({"use_db": False}, "daemon = false needs use_db"),
        ({"pynixd_writes": False}, "daemon = false needs pynixd_writes"),
        ({"managed": False}, "daemon = false needs a store pynixd manages"),
        ({"op_routes": {"NarFromPath": "shadow"}}, "every route is pynixd, not for NarFromPath"),
    ],
)
def test_a_store_with_no_daemon_refuses_what_needs_one(update: dict[str, Any], message: str) -> None:
    with pytest.raises(ValidationError, match=message):
        _spec(**update)


def test_the_mode_picks_the_daemon_side_of_the_store() -> None:
    assert type(local_store_for(_spec()).engine_store.host) is NoDaemonStore
    assert type(local_store_for(_spec(daemon=True)).engine_store.host) is LocalStore


def test_each_daemon_side_refuses_the_other_mode() -> None:
    with pytest.raises(ValueError, match="LocalStore cannot serve a store whose mode is daemonless"):
        LocalStore(_spec())
    with pytest.raises(ValueError, match="NoDaemonStore cannot serve a store whose mode is shared"):
        NoDaemonStore(_spec(daemon=True))


def test_every_answer_takes_the_pynixd_route() -> None:
    store = local_store_for(_spec())
    assert set(store.routes.values()) == {OpRoute.pynixd}


async def test_the_daemon_client_refuses_by_name_and_starts_nothing() -> None:
    store = local_store_for(_spec())
    await store.engine_store.host.ensure_daemon()
    assert not isinstance(store.engine_store.host, DaemonStore)
    with pytest.raises(NoDaemonError, match="no answer of its own to IsValidPathRequest"):
        await store.call(IsValidPathRequest(path=StorePath(path="/nix/store/" + "a" * 32 + "-x")))
    with pytest.raises(NoDaemonError, match="a connection to the daemon"):
        await store.create_conn()


async def test_a_disk_store_with_no_daemon_answers_for_its_host_its_spec_and_its_sandbox(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """What the store reads from its spec, asks its host, and builds with, where `Store` has a default that would
    answer in its place with no error. Step 9b serves it as `LocalEngineStore`; each answer holds on both."""
    spec = _spec(gc_max_age=3600, gc_target_usage=0.8, gc_allow_execute=True)
    store = local_store_for(spec)
    host = store.engine_store.host
    assert isinstance(host, NoDaemonStore)
    for ability in (LogStore, VerifyStore, OptimiseStore, LocalBuildStore, LocalFSStore):
        assert isinstance(store, ability), ability
    assert store.settings is host.settings
    assert store.layout is host.layout
    assert store.nar_route is OpRoute.pynixd
    assert (store.nix_config, store.gc_max_age, store.gc_target_usage, store.gc_allow_execute) == (
        spec.nix_config,
        3600,
        0.8,
        True,
    )
    assert store.daemon_client is host
    assert store.local_builder is host
    sandbox = store.sandbox_builder
    assert sandbox is not None
    assert sandbox.target is store
    assert store.engine_store.sandbox_builder is sandbox
    assert store.post_build_hook is not None
    assert store.post_build_hook.target is store
    path = StorePath(path="/nix/store/" + "a" * 32 + "-x")
    assert isinstance(store, LocalFSStore)
    assert store.files_of(path) == store.engine.files_of(path)
    assert store.features == host.features
    host.feature_matrix = {"x86_64-linux": {"kvm"}}
    host.version = 1234
    assert (store.feature_matrix, store.version) == ({"x86_64-linux": {"kvm"}}, 1234)
    monkeypatch.setattr(host, "_probe", True)
    assert store.proven_feature_matrix == {"x86_64-linux": {"kvm"}}
    monkeypatch.setattr(host, "_probe", False)
    assert store.proven_feature_matrix is None
    monkeypatch.setattr(type(host), "is_healthy", property(lambda _: False))
    monkeypatch.setattr(type(host), "in_flight", property(lambda _: 7))
    assert (store.is_healthy, store.in_flight) == (False, 7)
    with pytest.raises(NoDaemonError):
        async with store.transfer_conn():
            pass


def test_the_store_offers_what_nix_2_35_offers() -> None:
    """pynixd reads realisations from `BuildTraceV3`, the table of the schema `open_local_store` creates."""
    assert local_store_for(_spec()).features == _NIX_2_35


@pytest.mark.parametrize(("postgres", "offered"), [(None, set()), ({"conninfo": "dbname=nix"}, _NIX_2_35)])
async def test_a_nix_2_34_keeps_the_schema_of_2_35_on_postgres_alone(
    monkeypatch: pytest.MonkeyPatch, postgres: dict[str, str] | None, offered: set[str]
) -> None:
    """A store of Nix 2.34 on SQLite has its `Realisations` table; one on PostgreSQL has `BuildTraceV3` alone."""

    async def nix_2_34(*_args: object) -> str:
        return "2.34.0"

    monkeypatch.setattr("pynixd.store.no_daemon.read_nix_version", nix_2_34)
    store = NoDaemonStore(_spec(postgres=postgres))
    await store._prepare()
    assert store.features == offered
