"""A daemon's error reply ends a call cleanly; the pool still closes the connection after it."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from structlog.testing import capture_logs

from nix_daemon_protocol.ensure_path import EnsurePathRequest
from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.exceptions import BackendError
from pynixd.serde import StorePath
from pynixd.store import LocalSocketStore
from pynixd.store.pool import CLOSING_AFTER_ERROR, DISCARDING_DIRTY_RETURNED
from tests.conftest import make_test_spec

if TYPE_CHECKING:
    from pathlib import Path

MISSING = "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-never-built"


async def test_an_error_reply_closes_the_connection_without_calling_it_dirty(tmp_path: Path) -> None:
    """The dirty-connection invariant means a wire left mid-message. An error reply is a whole message, but
    the daemon closes the connection after one it raised before `startWork` (`daemon.cc:1125`), and the
    wire does not say which kind came. So the pool closes it, and says why."""
    store_path = tmp_path / "store"
    store_path.mkdir()
    store = LocalSocketStore(make_test_spec(daemon=True, store_id="local", store_path=store_path, no_probe=True))
    async with Server(
        stores={StoreId("local"): store}, unix_path=tmp_path / "pynixd.sock", ssh_port=None, http_port=None
    ):
        with capture_logs() as logs, pytest.raises(BackendError):
            await store.call(EnsurePathRequest(path=StorePath(path=MISSING)), raise_on_error=True)
    events = [entry["event"] for entry in logs]
    assert DISCARDING_DIRTY_RETURNED not in events
    assert CLOSING_AFTER_ERROR in events
