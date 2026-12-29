"""Under the controller's `enforce_sandbox`, a machine of a provisioning pool gets a build only when it says that its own
store has the setting. nixidae/nixidae#2314.

The acceptor and the builder's side are pynixd's own, over a real SSH session on loopback.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import anyio
import asyncssh
import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd.config import PynixdSettings, ReverseAcceptorSettings, ReverseInitiatorSettings
from pynixd.context import PynixdContext
from pynixd.provisioning.ticket import JoinTicket
from pynixd.reverse_client import ReverseInitiator
from pynixd.reverse_server import Admitted, start_reverse_acceptor
from tests.functional.mock_store import MockStore

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

MACHINE = StoreId("provisioned-p1")


class _Joiner:
    def __init__(self, pool: str | None, mandatory: frozenset[str] = frozenset()) -> None:
        self.pool = pool
        self.mandatory = mandatory
        self.gone = anyio.Event()

    async def join(self, token: str) -> Admitted | None:
        return Admitted(MACHINE, self.mandatory, pool=self.pool) if token == "good" else None

    async def left(self, store_id: StoreId) -> None:
        assert store_id == MACHINE
        self.gone.set()


class _Controller:
    """The three attributes of a server that the acceptor reads. It notes a builder, and then refuses it, so that the
    connection ends in every case."""

    def __init__(self, *, enforce: bool) -> None:
        self.ctx = SimpleNamespace(local_store=SimpleNamespace(enforce_sandbox=enforce))
        self.node_cache = None
        self.added: list[StoreId] = []

    async def add_store(self, store: Any, **_options: object) -> bool:
        self.added.append(store.store_id)
        return False


class _OlderBuilder(ReverseInitiator):
    """A builder whose pynixd does not know the setting: its registration does not name it."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        del self._registration_info["enforce_sandbox"]


@pytest.mark.parametrize(
    ("controller_enforces", "builder", "builder_enforces", "pool", "served"),
    [
        (True, ReverseInitiator, True, "spot", True),
        (True, ReverseInitiator, False, "spot", False),
        (True, _OlderBuilder, False, "spot", False),
        (False, ReverseInitiator, False, "spot", True),
        (False, _OlderBuilder, False, "spot", True),
        # The administrator named this one, as each builder of the settings file.
        (True, ReverseInitiator, False, None, True),
    ],
    ids=["confirmed", "denied", "silent", "no-rule", "no-rule-silent", "no-pool"],
)
async def test_a_machine_of_a_pool_confirms_the_rule_or_gets_no_build(
    controller_enforces: bool, builder: type[ReverseInitiator], builder_enforces: bool, pool: str | None, served: bool
) -> None:
    controller, joiner = _Controller(enforce=controller_enforces), _Joiner(pool)
    local = MockStore("local", feature_matrix={"x86_64-linux": set()})
    local.enforce_sandbox = builder_enforces
    await _register(controller, joiner, local, builder)
    assert controller.added == ([MACHINE] if served else [])


@pytest.mark.parametrize("pool_allows", [True, False], ids=["open-pool", "other-pool"])
@pytest.mark.parametrize("says", [True, False], ids=["outside", "sandboxed"])
async def test_a_machine_outside_the_sandbox_and_its_pool_name_each_other(*, pool_allows: bool, says: bool) -> None:
    """A pool with `allow_no_chroot` takes no machine that would build anything else, and no other pool, nor a builder
    of the settings file, takes one that builds outside the sandbox. nixidae/nixidae#2360."""
    mandatory = frozenset({"unsandboxed"}) if pool_allows else frozenset[str]()
    for pool in ("spot", None):
        controller, joiner = _Controller(enforce=False), _Joiner(pool, mandatory)
        local = MockStore("local", feature_matrix={"x86_64-linux": set()})
        local.sandbox_builder = cast(
            "Any", SimpleNamespace(only_no_chroot=says, plugin_features=frozenset(), term_features=frozenset())
        )
        await _register(controller, joiner, local, ReverseInitiator)
        assert controller.added == ([MACHINE] if pool_allows is says else [])


async def _register(
    controller: _Controller, joiner: _Joiner, local: MockStore, builder: type[ReverseInitiator]
) -> None:
    """Dial *controller* once from a machine whose store is *local*, until the connection ends."""
    context = PynixdContext(settings=PynixdSettings(), _stores={LOCAL_STORE_ID: local})
    host_key = asyncssh.generate_private_key("ssh-ed25519")

    async with anyio.create_task_group() as tg:

        def spawn(fn: Callable[[], Awaitable[None]]) -> None:
            async def run() -> None:
                await fn()

            tg.start_soon(run)

        acceptor = await start_reverse_acceptor(
            cast("Any", controller),
            ReverseAcceptorSettings(enabled=True, host="127.0.0.1", port=0, authorized_builder_keys=[]),
            spawn,
            joiner=joiner,
            host_key=host_key,
        )
        assert acceptor is not None
        try:
            ticket = JoinTicket(
                token="good",
                acceptor_host="127.0.0.1",
                acceptor_port=acceptor.get_port(),
                controller_key=host_key.export_public_key().decode(),
            )
            dial = ReverseInitiatorSettings(enabled=True, systems=["x86_64-linux"], max_jobs=1)
            with anyio.fail_after(30):
                await builder(context, dial, ticket=ticket).serve_once()
                # The provisioner hears of it, and ends the machine.
                await joiner.gone.wait()
        finally:
            acceptor.close()
            await acceptor.wait_closed()
