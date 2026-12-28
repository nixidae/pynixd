"""One address does not keep others from the login places of an SSH listener. nixidae/security#98.

`test_ssh_startups.py` and `test_reverse_startups.py` hold the limit itself.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import anyio
import asyncssh
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd.config import PynixdSettings
from pynixd.context import PynixdContext
from pynixd.ssh_server import start_ssh_server
from pynixd.ssh_startups import Startups, StartupSlot, source_of
from tests._conftest.ssh_keys import make_ssh_test_keys
from tests.functional.mock_store import MockStore
from tests.unit.test_reverse_startups import _acceptor, _banner, _closed_within, _settings

if TYPE_CHECKING:
    from pathlib import Path


class _Peers:
    """Connections to a listener of *limit* places; `closed` names those it closed again."""

    def __init__(self, limit: int) -> None:
        self.startups = Startups(limit)
        self.closed: list[str] = []

    def dial(self, name: str, address: str) -> StartupSlot | None:
        slot = StartupSlot(self.startups)
        return slot if slot.take(address, lambda: self.closed.append(name)) else None


def test_a_newcomer_takes_the_oldest_place_of_the_address_with_the_most() -> None:
    peers = _Peers(4)
    for n in range(4):
        assert peers.dial(f"flood-{n}", "192.0.2.1") is not None
    assert peers.dial("flood-4", "192.0.2.1") is None
    assert not peers.closed

    assert peers.dial("other-0", "192.0.2.2") is not None
    assert peers.closed == ["flood-0"]
    assert peers.dial("other-1", "192.0.2.2") is not None
    assert peers.closed == ["flood-0", "flood-1"]
    # Two and two: neither address may take from the other now.
    assert peers.dial("other-2", "192.0.2.2") is None
    assert peers.dial("flood-5", "192.0.2.1") is None
    assert peers.startups.waiting == 4


def test_a_place_is_given_back_once() -> None:
    """The closed connection reports its end later, and its place is another's by then."""
    peers = _Peers(1)
    first = peers.dial("first", "192.0.2.1")
    assert first is not None
    first.release()
    first.release()
    assert peers.startups.waiting == 0

    peers = _Peers(2)
    slots = [peers.dial(f"flood-{n}", "192.0.2.1") for n in range(2)]
    assert peers.dial("other", "192.0.2.2") is not None
    assert slots[0] is not None
    slots[0].release()
    assert peers.startups.waiting == 2


@pytest.mark.parametrize(
    ("address", "source"),
    [
        ("192.0.2.1", "192.0.2.1"),
        ("::ffff:192.0.2.1", "192.0.2.1"),
        ("2001:db8:1:2:3:4:5:6", "2001:db8:1:2::"),
        ("fe80::1%eth0", "fe80::"),
        ("", ""),
        ("not an address", "not an address"),
    ],
)
def test_an_ipv6_peer_counts_by_its_network(address: str, source: str) -> None:
    """One machine picks its own address in a /64, as often as it likes."""
    assert source_of(address) == source


async def test_a_client_logs_in_while_another_address_holds_every_place(tmp_path: Path) -> None:
    keys = make_ssh_test_keys(tmp_path)
    ctx = PynixdContext(
        settings=PynixdSettings(),
        _stores={StoreId("local"): MockStore("local", feature_matrix={"x86_64-linux": set()})},
    )
    server = await start_ssh_server(ctx, port=0, user_keys=[keys.user_keys], max_startups=3)
    port = server.get_port()
    try:
        silent = [await anyio.connect_tcp("127.0.0.1", port, local_host="127.0.0.2") for _ in range(3)]
        for stream in silent:
            assert (await _banner(stream)).startswith(b"SSH-2.0-")
        async with await asyncssh.connect(
            "127.0.0.1",
            port,
            username="u",
            client_keys=[keys.user],
            known_hosts=None,
            agent_path=None,
            login_timeout=10,
        ):
            assert await _closed_within(silent[0], 10)
        for stream in silent[1:]:
            assert not await _closed_within(stream, 0.5)
            await stream.aclose()
    finally:
        server.close()
        await server.wait_closed()


@pytest.mark.parametrize("flood", [False, True], ids=["alone", "beside-a-flood"])
async def test_a_burst_of_good_logins_from_one_address_passes(tmp_path: Path, *, flood: bool) -> None:
    """The nodes behind one egress, or a machine's own clients, log in at once from one address.

    With the default limit, and beside another address that holds every place. A client that finds no place tries
    again, as Nix's does: what counts is that each one gets in while the flood stays.
    """
    keys = make_ssh_test_keys(tmp_path)
    ctx = PynixdContext(
        settings=PynixdSettings(),
        _stores={StoreId("local"): MockStore("local", feature_matrix={"x86_64-linux": set()})},
    )
    server = await start_ssh_server(ctx, port=0, user_keys=[keys.user_keys])
    port = server.get_port()
    refused = 0

    async def log_in() -> None:
        nonlocal refused
        with anyio.fail_after(60):
            while True:
                try:
                    connection = await asyncssh.connect(
                        "127.0.0.1", port, username="u", client_keys=[keys.user], known_hosts=None, agent_path=None
                    )
                except (asyncssh.Error, OSError):
                    refused += 1
                    await anyio.sleep(0.2)
                    continue
                async with connection:
                    return

    try:
        silent = [await anyio.connect_tcp("127.0.0.1", port, local_host="127.0.0.2") for _ in range(100 * flood)]
        async with anyio.create_task_group() as tg:
            for _ in range(64):
                tg.start_soon(log_in)
        assert flood or refused == 0, f"{refused} good logins found no place"
        for stream in silent:
            await stream.aclose()
    finally:
        server.close()
        await server.wait_closed()


async def test_a_builder_dials_in_while_another_address_holds_every_place() -> None:
    async with anyio.create_task_group() as tg:
        acceptor = await _acceptor(tg, _settings(max_startups=2))
        port = acceptor.get_port()
        try:
            silent = [await anyio.connect_tcp("127.0.0.1", port, local_host="127.0.0.2") for _ in range(2)]
            for stream in silent:
                assert (await _banner(stream)).startswith(b"SSH-2.0-")
            builder = await anyio.connect_tcp("127.0.0.1", port)
            assert await _closed_within(silent[0], 10)
            assert not await _closed_within(builder, 0.5)
            await builder.aclose()
            await silent[1].aclose()
        finally:
            acceptor.close()
            await acceptor.wait_closed()
            tg.cancel_scope.cancel()
