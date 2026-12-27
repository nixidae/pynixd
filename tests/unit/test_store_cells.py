"""A local store spec names one of two cells: a store pynixd manages, with no daemon, or a relay to a daemon.

Every other combination refuses, and its message says what to change. nixidae/nixidae#1855.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from pynixd.config import LocalSocketStoreSpec
from pynixd.store_mode import Storage

ROOT = Path("/tmp/pynixd-stores/cells")
SOCKET = Path("/run/nix/daemon.sock")
RELOCATED = {"store_dir": Path("/srv/nix/store"), "state_dir": Path("/srv/nix/var"), "log_dir": Path("/srv/nix/log")}


def _spec(**fields: Any) -> LocalSocketStoreSpec:
    return LocalSocketStoreSpec.model_validate({"store_id": "cell", **fields})


@pytest.mark.parametrize(
    "fields",
    [
        pytest.param({"store_path": ROOT}, id="a-root-pynixd-owns"),
        # `nix/functional-tests/make-shim.sh`: a test store of the nixft shim.
        pytest.param({**RELOCATED}, id="a-relocated-store"),
        # croshome's switched hosts, and nixkube's daemonless node, controller and builder.
        pytest.param({"managed": True}, id="managed-at-root"),
    ],
)
def test_a_store_pynixd_manages_runs_no_daemon(fields: dict[str, Any]) -> None:
    spec = _spec(**fields)
    assert spec.owned
    assert spec.storage is Storage.LIVE
    assert type(spec.to_store("cell")).__name__ == "LocalEngineStore"


@pytest.mark.parametrize(
    ("fields", "reason"),
    [({"gc_min_life": 60}, "needs gc_max_age"), ({"gc_min_life": 61, "gc_max_age": 60}, "must not be over gc_max_age")],
)
def test_a_minimum_life_that_protects_nothing_is_refused(fields: dict[str, Any], reason: str) -> None:
    with pytest.raises(ValidationError, match=reason):
        _spec(managed=True, **fields)


@pytest.mark.parametrize("fields", [{"gc_max_age": -1}, {"gc_target_usage": 0}, {"gc_target_usage": -0.5}])
def test_a_limit_that_would_empty_the_store_is_refused(fields: dict[str, Any]) -> None:
    """A negative age makes every dead path old, and no usage is under a target of zero."""
    with pytest.raises(ValidationError, match="greater than"):
        _spec(managed=True, **fields)
    assert _spec(managed=True, gc_max_age=0).gc_max_age == 0


def test_a_read_only_store_is_one_pynixd_manages() -> None:
    spec = _spec(store_path=ROOT, read_only=True)
    assert spec.owned
    assert spec.storage is Storage.READ_ONLY


def test_immutable_storage_needs_read_only() -> None:
    with pytest.raises(ValidationError, match="immutable needs read_only"):
        _spec(store_path=ROOT, immutable=True)
    assert _spec(store_path=ROOT, read_only=True, immutable=True).storage is Storage.IMMUTABLE


@pytest.mark.parametrize(
    "fields",
    [
        pytest.param({}, id="the-machine-s-store"),
        pytest.param({"managed": False}, id="unmanaged-at-root"),
        pytest.param({"store_path": ROOT, "managed": False, "socket_path": SOCKET}, id="another-root-with-its-socket"),
    ],
)
def test_any_other_store_relays_to_its_daemon(fields: dict[str, Any]) -> None:
    spec = _spec(**fields)
    assert not spec.owned
    assert type(spec.to_store("cell")).__name__ == "LocalStore"


@pytest.mark.parametrize(
    ("fields", "message"),
    [
        ({"managed": False, "read_only": True}, "read_only needs a store pynixd serves"),
        ({"store_path": ROOT, "managed": False}, "needs its daemon's socket_path"),
        ({"gc_target_usage": 0.8}, "gc_target_usage needs a store pynixd serves"),
        ({"roots_host_root": Path("/host")}, "roots_host_root needs a store pynixd serves"),
        ({"store_path": ROOT, "op_routes": {"QueryReferrers": "daemon"}}, "op_routes is gone"),
        ({"managed": False, "op_routes": {}}, "op_routes is gone"),
        # croshome's switched hosts before the change: each one drops both keys.
        ({"managed": True, "daemon": False, "pynixd_writes": True}, "daemon is gone"),
        # nixkube's daemonless node before the change: `daemon = false` at `/`, and nothing else.
        ({"daemon": False}, "daemon is gone"),
        ({"daemon": True}, "daemon is gone"),
        ({"store_path": ROOT, "use_db": True}, "use_db is gone"),
        ({"managed": False, "use_db": False}, "use_db is gone"),
        ({"pynixd_writes": True}, "pynixd_writes is gone"),
    ],
)
def test_every_other_cell_refuses_and_names_the_fix(fields: dict[str, Any], message: str) -> None:
    with pytest.raises(ValidationError, match=message) as refusal:
        _spec(**fields)
    assert "manage" in str(refusal.value)
