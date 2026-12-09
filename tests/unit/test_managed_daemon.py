"""`LocalSocketStoreSpec.managed` says whether pynixd serves a store, when the path cannot.

The path alone reads a store at `/` as the store of the machine, whose daemon
pynixd relays to, and any other root as a store pynixd serves.

A container breaks that premise. nixkube's builder Pods each mount a
copy-on-write volume seeded from the node store, so the store sits at `/` with
the same prefix and the same path hashes as everyone else's, with its own
`db/db.sqlite`, root in its own namespace, and no system daemon. Relocating the
store would change the store prefix and therefore every path hash. So
`managed = true` says that pynixd serves the store at `/` itself, with no daemon.

See nixkube issue #19.
"""

from __future__ import annotations

from pathlib import Path

from nix_daemon_protocol.ids import StoreId
from pynixd.config import LocalSocketStoreSpec
from pynixd.store import local_store_for
from pynixd.store.local_daemon import LocalStore
from pynixd.store.no_daemon import NoDaemonStore

SYSTEM_SOCKET = Path("/nix/var/nix/daemon-socket/socket")


def _relay(**kwargs: object) -> LocalStore:
    return LocalStore(LocalSocketStoreSpec(store_id=StoreId("local"), managed=False, **kwargs))  # type: ignore[arg-type]


def test_a_root_store_relays_to_the_system_daemon_by_default() -> None:
    store = LocalStore(LocalSocketStoreSpec(store_id=StoreId("local"), store_path=Path("/")))
    assert store.managed is False
    assert store.socket_path == SYSTEM_SOCKET


def test_managed_true_serves_a_root_store_with_no_daemon() -> None:
    """The builder Pod case: a store at `/` with no system daemon."""
    store = local_store_for(LocalSocketStoreSpec(store_id=StoreId("local"), store_path=Path("/"), managed=True))
    assert type(store.engine_store.host) is NoDaemonStore


def test_an_absolute_socket_path_names_the_relay_s_daemon() -> None:
    chosen = Path("/run/nix/sock")
    assert _relay(store_path=Path("/"), socket_path=chosen).socket_path == chosen
    assert _relay(store_path=Path("/var/lib/builder"), socket_path=chosen).socket_path == chosen
