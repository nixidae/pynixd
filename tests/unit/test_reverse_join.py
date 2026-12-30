"""A provisioned builder registers by its join token. nixidae/nixidae#1198."""

from __future__ import annotations

import socket
from types import SimpleNamespace
from typing import Any, cast

import asyncssh
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd.reverse_client import _ReverseSSHServer
from pynixd.reverse_server import Admitted, _local_peer, admit, reverse_spec
from pynixd.store.reverse import ReverseStore


def _key() -> asyncssh.SSHKey:
    return asyncssh.import_public_key(asyncssh.generate_private_key("ssh-ed25519").export_public_key())


class _Joiner:
    def __init__(self, tokens: dict[str, str]) -> None:
        self.tokens = tokens
        self.asked: list[str] = []

    async def join(self, token: str) -> Admitted | None:
        self.asked.append(token)
        store_id = self.tokens.pop(token, None)
        return None if store_id is None else Admitted(StoreId(store_id), frozenset({"aws"}))

    async def left(self, store_id: StoreId) -> None:
        del store_id


async def test_a_live_token_admits_the_builder_under_its_instance_id() -> None:
    joiner = _Joiner({"good": "provisioned-p1"})
    reg: dict[str, object] = {"store_id": "the-local-store", "join_token": "good"}

    assert await admit(reg, _key(), [_key()], joiner, "fallback", local=False) == Admitted(
        StoreId("provisioned-p1"), frozenset({"aws"})
    )
    assert await admit(reg, _key(), [], joiner, "fallback", local=False) is None, "a token admitted twice"


async def test_a_wrong_token_is_refused_even_from_a_pinned_key() -> None:
    pinned = _key()
    joiner = _Joiner({"good": "provisioned-p1"})

    assert (
        await admit({"store_id": "b", "join_token": "bad"}, pinned, [pinned], joiner, "fallback", local=False) is None
    )
    assert joiner.asked == ["bad"]


async def test_a_token_at_an_acceptor_that_provisions_nothing_is_refused() -> None:
    assert await admit({"join_token": "good"}, None, [], None, "fallback", local=False) is None


async def test_without_a_token_the_key_must_be_pinned() -> None:
    pinned = _key()
    joiner = _Joiner({})

    assert await admit({"store_id": "b"}, _key(), [pinned], joiner, "fallback", local=False) is None
    assert await admit({"store_id": "b"}, pinned, [pinned], joiner, "fallback", local=False) == Admitted(StoreId("b"))
    assert await admit({}, _key(), None, None, "fallback", local=True) == Admitted(StoreId("fallback"))


async def test_an_unpinned_acceptor_admits_a_local_builder_only() -> None:
    """`None` pins no key, so the peer's address is what keeps a network out (nixidae/security#6)."""
    assert await admit({"store_id": "b"}, _key(), None, None, "fallback", local=True) == Admitted(StoreId("b"))
    assert await admit({"store_id": "b"}, _key(), None, None, "fallback", local=False) is None


@pytest.mark.parametrize(
    ("peer", "local"),
    [
        (("127.0.0.1", 40000), True),
        (("127.8.9.10", 40000), True),
        (("::1", 40000, 0, 0), True),
        (("::ffff:127.0.0.1", 40000, 0, 0), True),
        (("10.0.0.5", 40000), False),
        (("::ffff:10.0.0.5", 40000, 0, 0), False),
        (("fe80::1%eth0", 40000, 0, 2), False),
        # A TCP peer whose address is unknown.
        ("", False),
        (None, False),
    ],
)
def test_a_peer_is_local_by_its_address(peer: object, local: bool) -> None:
    class _Conn:
        def get_extra_info(self, name: str) -> object:
            return {"peername": peer, "socket": SimpleNamespace(family=socket.AF_INET)}[name]

    assert _local_peer(_Conn()) is local  # type: ignore[arg-type]  # the one method `_local_peer` reads


async def test_an_empty_pin_list_admits_join_tokens_only() -> None:
    """A provisioning acceptor on a public port, with no builder of its own to pin."""
    joiner = _Joiner({"good": "i-1"})

    assert await admit({"store_id": "b"}, _key(), [], joiner, "fallback", local=False) is None
    assert await admit({}, None, [], None, "fallback", local=False) is None
    assert await admit({"join_token": "good"}, _key(), [], joiner, "fallback", local=False) == Admitted(
        StoreId("i-1"), frozenset({"aws"})
    )


def test_a_ticketed_builder_serves_only_the_controller_it_names() -> None:
    controller = _key()
    named = _ReverseSSHServer([controller])

    assert named.validate_public_key("controller", controller)
    assert not named.validate_public_key("controller", _key())


def test_a_provisioned_store_carries_its_pools_mandatory_features() -> None:
    spec = reverse_spec({"systems": ["x86_64-linux"], "system_features": ["aws"]}, "provisioned-p1", frozenset({"aws"}))
    assert spec.mandatory_features == {"aws"}
    assert reverse_spec({}, "b").mandatory_features == set()


def test_a_provisioned_store_fetches_fixed_inputs_as_its_pool_says() -> None:
    reg: dict[str, object] = {"systems": ["aarch64-linux"]}
    store = ReverseStore(reverse_spec(reg, "provisioned-p1", fetch_fixed_inputs_from=1 << 20), cast("Any", object()))
    assert store.fetch_fixed_inputs_from == 1 << 20
    assert reverse_spec(reg, "b").fetch_fixed_inputs_from is None


@pytest.mark.parametrize("downloads", [True, False])
def test_a_provisioned_store_downloads_results_as_its_pool_says(downloads: bool) -> None:
    spec = reverse_spec({"systems": ["aarch64-linux"]}, "provisioned-p1", downloads_results=downloads)
    assert ReverseStore(spec, cast("Any", object())).downloads_results is downloads
