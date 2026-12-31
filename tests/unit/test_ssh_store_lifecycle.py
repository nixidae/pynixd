"""An SSH store holds its connection, unless it is told not to.

Holding it is the default and is the point: the connection's state is the
health of the store. The reconnect loop, the backoff and the circuit breaker
all read it, and the monitor polls over it, so a builder that is up looks up
because the socket is there. That measurement is worth keeping.

`persistent_connection = false` gives it up for a builder that starts on
demand. Measured on a laptop whose `vz-builder` VM is started by a
socket-activated unit and stopped by a watchdog about 90 seconds after the
last connection closes: 25 minutes idle, no build ever submitted,
`vfkit --cpus 15 --memory 8192` still resident, and the one ESTABLISHED
socket was pynixd's. `probe = false` and `monitor = false` did not prevent
it, because both are read after the connect.

Deferring the connect is only half of that mode. The `asyncssh` connection
outlives every channel opened on it, so the first build would pin the builder
just as hard and half as visibly. `ConnectionPool` reports when it holds
nothing at all, and the store drops the transport there.

See issue nixidae/nixidae#203.
"""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING, NoReturn, cast

import anyio
import asyncssh
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd.config import SSHSubprocessStoreSpec
from pynixd.constants import SSH_KEEPALIVE_COUNT_MAX, SSH_KEEPALIVE_INTERVAL
from pynixd.store.pool import ConnectionPool
from pynixd.store.ssh import SSHStore, SSHSubprocessStore
from pynixd_store.background import Background

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path


class RecordingSSHStore(SSHStore):
    """An `SSHStore` that records the connect calls instead of making them."""

    def __init__(self, spec: SSHSubprocessStoreSpec) -> None:
        super().__init__(spec)
        self.host = spec.host
        self.port = spec.port
        self.username = spec.username
        self.init_ssh_state(
            monitor_enabled=spec.monitor,
            persistent_connection=spec.persistent_connection,
        )
        self.connects = 0
        self.disconnects = 0

    async def ensure_ssh(self) -> asyncssh.SSHClientConnection:
        self.connects += 1
        # Nothing here opens a channel, and the tests read the field for
        # `is None` alone. A bare object stands in for the transport.
        self.conn = cast("asyncssh.SSHClientConnection", object())
        return self.conn

    async def close_ssh(self) -> None:
        self.disconnects += 1
        self.conn = None

    async def create_conn(self) -> NoReturn:  # nothing to dial here
        raise AssertionError("this test opens no channel")


def _store(*, persistent: bool = True) -> RecordingSSHStore:
    return RecordingSSHStore(
        SSHSubprocessStoreSpec(
            store_id=StoreId("builder"),
            host="vz-builder",
            port=31122,
            monitor=False,
            persistent_connection=persistent,
            # The peer of this fixture is a local virtual machine, the case `accept-any` is for.
            known_hosts="accept-any",
        )
    )


@pytest.mark.anyio
async def test_the_default_store_connects_at_startup() -> None:
    """The default, and the reason it is the default.

    A remote builder's health is read from this connection. Deferring it for
    every store would trade a working measurement for an edge case.

    `DaemonStore.start` is not reached -- it needs a live daemon -- so the
    claim under test is narrowly that `SSHStore.start` dials first.
    """
    store = _store()
    with pytest.raises(Exception):  # noqa: B017 -- the parent needs a live daemon
        await store.start(sync_paths=False)
    assert store.connects == 1


@pytest.mark.anyio
async def test_an_on_demand_store_does_not_connect_before_it_is_used() -> None:
    """The edge case, stated at the method that carried the defect."""
    store = _store(persistent=False)
    assert store.connects == 0

    with pytest.raises(Exception):  # noqa: B017 -- the parent needs a live daemon
        await store.start(sync_paths=False)

    assert store.connects == 0, (
        "SSHStore.start opened a connection with persistent_connection off. "
        "A builder that starts on demand never stops again."
    )


@pytest.mark.parametrize(
    ("fields", "dials"),
    [
        ({"systems": ["aarch64-linux"]}, 0),
        ({"systems": ["aarch64-linux"], "probe": True}, 1),
        ({"probe": False}, 1),
        ({"systems": ["aarch64-linux"], "persistent_connection": True}, 1),
    ],
)
@pytest.mark.anyio
async def test_the_probe_of_an_on_demand_store_waits_for_its_first_use(
    monkeypatch: pytest.MonkeyPatch, fields: dict[str, object], dials: int
) -> None:
    """``start`` deferred the connect, and the probe behind it dialled: the builder started with pynixd."""
    asked: list[object] = []

    async def refused(**kwargs: object) -> NoReturn:
        asked.append(kwargs["host"])
        raise OSError("the builder is asleep")

    monkeypatch.setattr(asyncssh, "connect", refused)
    spec = SSHSubprocessStoreSpec.model_validate(
        {"store_id": "vz", "host": "vz", "monitor": False, "persistent_connection": False, "reconnect": False, **fields}
    )
    store = SSHSubprocessStore(spec)
    async with store._background.running():
        with contextlib.nullcontext() if not dials else pytest.raises(OSError):
            await store.start(sync_paths=False)
        assert len(asked) == dials

        with pytest.raises(OSError):
            await store.probe()
        assert len(asked) > dials, "the first use asks the builder"


@pytest.mark.anyio
async def test_an_on_demand_transport_is_dropped_once_the_pool_is_empty() -> None:
    """The other half. Without it the first build pins the builder for good."""
    store = _store(persistent=False)
    await store.ensure_ssh()
    assert store.conn is not None

    await store._on_pool_empty()

    assert store.disconnects == 1
    assert store.conn is None


@pytest.mark.anyio
async def test_a_persistent_transport_survives_an_empty_pool() -> None:
    """The default keeps its connection, which is what health is read from."""
    store = _store()
    await store.ensure_ssh()

    await store._on_pool_empty()

    assert store.disconnects == 0
    assert store.conn is not None


class _HoldConn:
    """Calls its close hook as :meth:`Connection.close` does."""

    def __init__(self) -> None:
        self.on_close: Callable[[_HoldConn], None] | None = None

    async def close(self) -> None:
        if self.on_close is not None:
            self.on_close(self)


@pytest.mark.anyio
async def test_an_on_demand_transport_stays_while_a_hold_is_open(monkeypatch: pytest.MonkeyPatch) -> None:
    """A hold of built outputs is a channel outside the pools (``docs/design/deferred-outputs.md``)."""
    store = _store(persistent=False)
    await store.ensure_ssh()
    conn = _HoldConn()

    async def dial() -> _HoldConn:
        return conn

    monkeypatch.setattr(store, "create_conn", dial)
    held = await store.open_hold()
    await store._on_a_pool_empty()
    assert store.disconnects == 0, "the empty pools dropped the transport under an open hold"

    await held.close()
    assert store.holds_open == 0
    await store._on_a_pool_empty()

    assert store.disconnects == 1, "the last user of the transport went"


@pytest.mark.anyio
async def test_dropping_a_transport_that_is_already_gone_is_quiet() -> None:
    """The sweep can reach an empty pool more than once."""
    store = _store(persistent=False)
    await store._on_pool_empty()
    assert store.disconnects == 0


class TestPoolEmptyNotification:
    """`ConnectionPool` tells its owner when the last connection goes."""

    def _pool(self, calls: list[int]) -> ConnectionPool:
        async def on_empty() -> None:
            calls.append(1)

        async def factory() -> NoReturn:
            raise AssertionError("this test creates no connection")

        return ConnectionPool(
            store_id="builder",
            factory=factory,
            background=Background("test"),
            idle_ttl=0.01,
            on_pool_empty=on_empty,
        )

    @pytest.mark.anyio
    async def test_an_empty_pool_notifies(self) -> None:
        calls: list[int] = []
        await self._pool(calls)._notify_if_empty()
        assert calls == [1]

    @pytest.mark.anyio
    async def test_a_pool_holding_an_active_connection_does_not(self) -> None:
        calls: list[int] = []
        pool = self._pool(calls)
        pool.active_connections = 1
        await pool._notify_if_empty()
        assert calls == []

    @pytest.mark.anyio
    async def test_a_failing_callback_does_not_escape_the_sweep(self) -> None:
        """A sweep that raises closes the whole store."""

        async def boom() -> None:
            raise RuntimeError("teardown failed")

        async def factory() -> NoReturn:
            raise AssertionError("this test creates no connection")

        pool = ConnectionPool(
            store_id="builder",
            factory=factory,
            background=Background("test"),
            on_pool_empty=boom,
        )
        with anyio.fail_after(1):
            await pool._notify_if_empty()


async def _connect_kwargs(monkeypatch: pytest.MonkeyPatch, **fields: object) -> dict[str, object]:
    """What `ensure_ssh` hands `asyncssh.connect` for a spec with *fields*."""
    seen: dict[str, object] = {}

    async def _capture(**kwargs: object) -> object:
        seen.update(kwargs)
        raise OSError("the probe stops here")

    monkeypatch.setattr(asyncssh, "connect", _capture)
    spec = SSHSubprocessStoreSpec.model_validate({"store_id": "builder", "host": "builder", "monitor": False, **fields})
    with contextlib.suppress(OSError):
        await SSHSubprocessStore(spec).ensure_ssh()
    return seen


@pytest.mark.anyio
async def test_the_host_key_file_of_the_spec_reaches_asyncssh(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """The field is the whole point, so assert where it lands.

    A store sees the content of every build pushed to it and returns the
    paths that the client registers as valid, so the host key is the check
    that makes the far side the machine the configuration named. A field that
    the spec holds and the connection ignores would read as that check being
    on. Issue nixidae/nixidae#204.
    """
    key = asyncssh.import_public_key(asyncssh.generate_private_key("ssh-ed25519").export_public_key())
    named = tmp_path / "builders.known_hosts"
    named.write_text(f"builder {key.export_public_key().decode()}")
    seen = await _connect_kwargs(monkeypatch, known_hosts=str(named))

    known = seen["known_hosts"]
    assert isinstance(known, asyncssh.SSHKnownHosts)
    assert known.match("builder", "", 22)[0] == [key]
    assert "client_factory" in seen, "a host no entry names is trusted on first use"


@pytest.mark.anyio
async def test_accepting_any_host_key_is_written_and_not_implied(monkeypatch: pytest.MonkeyPatch) -> None:
    """`accept-any` is `asyncssh`'s "accept any host key": a loopback VM whose key changes at each boot.

    Left out, `known_hosts` trusts the host on first use. nixidae/nixidae#1811.
    """
    seen = await _connect_kwargs(monkeypatch, known_hosts="accept-any")
    assert "known_hosts" in seen
    assert seen["known_hosts"] is None
    assert "client_factory" not in seen


@pytest.mark.anyio
async def test_a_pinned_host_key_turns_first_use_off(monkeypatch: pytest.MonkeyPatch) -> None:
    key = asyncssh.generate_private_key("ssh-ed25519").export_public_key().decode().strip()
    seen = await _connect_kwargs(monkeypatch, host_public_key=key)
    assert isinstance(seen["known_hosts"], tuple)
    assert "client_factory" not in seen


@pytest.mark.anyio
async def test_a_silent_builder_is_probed_with_keepalives(monkeypatch: pytest.MonkeyPatch) -> None:
    """A wedged peer sends no FIN, so only a keepalive closes the connection
    and frees the builds on it. nixidae/nixidae#1063."""
    seen: dict[str, object] = {}

    async def _capture(**kwargs: object) -> object:
        seen.update(kwargs)
        raise OSError("the probe stops here")

    monkeypatch.setattr(asyncssh, "connect", _capture)
    store = SSHSubprocessStore(
        SSHSubprocessStoreSpec(store_id=StoreId("builder"), host="builder", monitor=False, known_hosts="accept-any")
    )
    with contextlib.suppress(Exception):
        await store.ensure_ssh()

    assert seen["keepalive_interval"] == SSH_KEEPALIVE_INTERVAL
    assert seen["keepalive_count_max"] == SSH_KEEPALIVE_COUNT_MAX


class _Process:
    """The one method of `SSHClientProcess` that `track_process` reads."""

    def __init__(self) -> None:
        self.closed = False

    def is_closing(self) -> bool:
        return self.closed


def test_a_closed_process_is_not_kept() -> None:
    """A store kept every process it opened: 16,586 after a Chromium build, which a full collection walked."""
    store = SSHSubprocessStore(
        SSHSubprocessStoreSpec(store_id=StoreId("builder"), host="builder", monitor=False, known_hosts="accept-any")
    )
    first, second, third = _Process(), _Process(), _Process()
    store.track_process(cast("asyncssh.SSHClientProcess[bytes]", first))
    store.track_process(cast("asyncssh.SSHClientProcess[bytes]", second))
    first.closed = True

    store.track_process(cast("asyncssh.SSHClientProcess[bytes]", third))

    assert [id(kept) for kept in store.ssh_processes] == [id(second), id(third)]
