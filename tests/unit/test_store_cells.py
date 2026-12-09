"""A local store spec names one of two cells: a store pynixd manages, with no daemon, or a relay to a daemon.

Every other combination of the flags refuses, and its message says what to change. nixidae/nixidae#1855.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from pynixd.config import LocalSocketStoreSpec
from pynixd.store_mode import Answers, Storage, StoreMode

ROOT = Path("/tmp/pynixd-stores/cells")
SOCKET = Path("/run/nix/daemon.sock")
RELOCATED = {"store_dir": Path("/srv/nix/store"), "state_dir": Path("/srv/nix/var"), "log_dir": Path("/srv/nix/log")}


def _spec(**fields: Any) -> LocalSocketStoreSpec:
    return LocalSocketStoreSpec.model_validate({"store_id": "cell", **fields})


@pytest.mark.parametrize(
    "fields",
    [
        pytest.param({"store_path": ROOT}, id="a-root-pynixd-owns"),
        pytest.param({**RELOCATED}, id="a-relocated-store"),
        pytest.param({"managed": True}, id="managed-at-root"),
        # croshome's dynhetz, hetztop and shitbox.
        pytest.param({"managed": True, "daemon": False, "pynixd_writes": True}, id="the-switched-hosts"),
        # nixkube's daemonless node, controller and builder.
        pytest.param({"daemon": False, "pynixd_writes": True}, id="nixkube-daemonless"),
        pytest.param({"store_path": ROOT, "use_db": True}, id="use-db-said-aloud"),
        # `nix/functional-tests/make-shim.sh`: a test store, and a chroot store of `build-remote.sh`.
        pytest.param({**RELOCATED, "daemon": False}, id="the-nixft-shim"),
        pytest.param({"store_path": ROOT, "daemon": False}, id="the-nixft-shim-chroot"),
    ],
)
def test_a_store_pynixd_manages_runs_no_daemon(fields: dict[str, Any]) -> None:
    assert _spec(**fields).mode == StoreMode(Answers.DAEMONLESS)


def test_a_read_only_store_is_one_pynixd_manages() -> None:
    assert _spec(store_path=ROOT, read_only=True).mode == StoreMode(Answers.DAEMONLESS, Storage.READ_ONLY)


@pytest.mark.parametrize(
    "fields",
    [
        pytest.param({}, id="the-machine-s-store"),
        pytest.param({"managed": False}, id="unmanaged-at-root"),
        pytest.param({"managed": False, "use_db": False}, id="use-db-off-said-aloud"),
        pytest.param({"store_path": ROOT, "managed": False, "socket_path": SOCKET}, id="another-root-with-its-socket"),
        pytest.param({"daemon": True}, id="daemon-said-aloud"),
    ],
)
def test_any_other_store_relays_to_its_daemon(fields: dict[str, Any]) -> None:
    spec = _spec(**fields)
    assert spec.mode == StoreMode(Answers.PROXY)
    assert type(spec.to_store("cell")).__name__ == "LocalStore"


@pytest.mark.parametrize(
    ("fields", "message"),
    [
        ({"store_path": ROOT, "daemon": True}, "pynixd runs no Nix daemon for a store it manages"),
        ({"store_path": ROOT, "pynixd_writes": False}, "pynixd writes a store it manages"),
        ({"store_path": ROOT, "use_db": False}, "pynixd reads the database of a store it manages"),
        ({"managed": False, "read_only": True}, "read_only needs a store pynixd serves"),
        ({"managed": True, "daemon": True}, "pynixd runs no Nix daemon for a store it manages"),
        ({"use_db": True}, "a relay reads no database"),
        ({"pynixd_writes": True}, "a relay writes nothing"),
        ({"store_path": ROOT, "managed": False}, "needs its daemon's socket_path"),
        ({"managed": False, "daemon": False}, "daemon = false needs a store pynixd manages"),
        ({"gc_target_usage": 0.8}, "gc_target_usage needs a store pynixd serves"),
        ({"roots_host_root": Path("/host")}, "roots_host_root needs a store pynixd serves"),
        ({"store_path": ROOT, "op_routes": {"QueryReferrers": "daemon"}}, "op_routes is gone"),
        ({"daemon": False, "op_routes": {"NarFromPath": "daemon"}}, "op_routes is gone"),
        ({"managed": False, "op_routes": {}}, "op_routes is gone"),
    ],
)
def test_every_other_cell_refuses_and_names_the_fix(fields: dict[str, Any], message: str) -> None:
    with pytest.raises(ValidationError, match=message) as refusal:
        _spec(**fields)
    assert "manage" in str(refusal.value)
