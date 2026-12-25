"""One client's request cannot fill the memory that every client shares (nixidae/security#76).

Nix has no limit on a string or a list of a request, and runs a process for each client. pynixd serves them all
from one, so an untrusted client's request has a budget.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.query_valid_paths import QueryValidPathsRequest
from nix_daemon_protocol.store_path import StorePath
from pynixd import Server
from pynixd.exceptions import PynixdError
from pynixd.store import local_store_for
from tests._conftest.nix_config import for_test_store
from tests.conftest import NIX_BIN, make_test_spec, run_subproc
from tests.functional._delta import client

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

BUDGET = 1024 * 1024
TOO_MANY = 10_000


@asynccontextmanager
async def _pynixd(tmp_path: Path, *, trusted: bool) -> AsyncIterator[tuple[Path, Path]]:
    root, socket = tmp_path / "store", tmp_path / "pynixd.sock"
    config = for_test_store(substituters=()).model_copy(update={"trusted_users": ["*"] if trusted else ["root"]})
    spec = make_test_spec(store_id="local", store_path=root, no_probe=True, nix_config=config)
    async with Server(
        stores={StoreId("local"): local_store_for(spec)},
        unix_path=socket,
        ssh_port=None,
        http_port=None,
        untrusted_request_bytes=BUDGET,
    ):
        yield root, socket


def _names(count: int) -> QueryValidPathsRequest:
    return QueryValidPathsRequest(paths={StorePath(f"/nix/store/{n:032d}-absent") for n in range(count)}, substitute=0)


async def test_an_untrusted_client_s_request_past_the_budget_ends_its_session_alone(tmp_path: Path) -> None:
    async with _pynixd(tmp_path, trusted=False) as (root, socket), client(socket, root) as other:
        async with client(socket, root) as peer:
            with pytest.raises(PynixdError, match="larger than this server takes"):
                await peer.call(_names(TOO_MANY))
        # The budget is each request's: a session's requests together may pass it.
        for _ in range(20):
            assert not (await other.call(_names(1000))).paths


async def test_a_trusted_client_has_no_budget(tmp_path: Path) -> None:
    async with _pynixd(tmp_path, trusted=True) as (root, socket), client(socket, root) as peer:
        assert not (await peer.call(_names(TOO_MANY))).paths


async def test_a_nar_past_the_budget_is_added(tmp_path: Path) -> None:
    big = tmp_path / "big"
    big.write_bytes(b"b" * (4 * BUDGET))
    async with _pynixd(tmp_path, trusted=False) as (root, socket):
        rc, _out, _err, both = await run_subproc(
            [str(NIX_BIN), "store", "add", "--store", f"unix://{socket}?root={root}", str(big)]
        )
    assert rc == 0, both
