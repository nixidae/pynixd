"""A trusted client's `builders` become stores that only its builds use.

nix-daemon reads the client's `builders` in place of its own
(`daemon.cc:234`), and `build-remote.sh:20-25` names the three kinds of
machine Nix's suite builds on. nixidae/nixidae#1242.
"""

from __future__ import annotations

import time
from pathlib import Path
from typing import TYPE_CHECKING, Any

import anyio
import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd.allocator import BuildAllocator, TelemetryStoreRanker, outside_the_session
from pynixd.config import (
    LocalSocketStoreSpec,
    ProvisioningPoolSettings,
    ProvisioningSettings,
    PynixdSettings,
    SSHSubprocessStoreSpec,
    StoreRankingSettings,
)
from pynixd.machines import parse_config
from pynixd.psi import DiskSpace, SystemHealth
from pynixd.session_builders import SessionBuilderError, SessionBuilders, SessionTarget, builder_spec
from pynixd.store.local_daemon import LocalStore
from pynixd_store.background import Background
from tests._conftest.placement import FakeBuild, FakeMonitor, FakeStore

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

SYSTEM = "x86_64-linux"
GIB = 1024**3


def _spec(line: str, tmp_path: Path) -> Any:
    [machine] = parse_config({SYSTEM}, line)
    return builder_spec(machine, PynixdSettings(unix_path=tmp_path / "pynixd.sock"), "/bin/nix")


def test_a_local_path_is_a_store_pynixd_serves_with_no_daemon(tmp_path: Path) -> None:
    spec = _spec("/t/machine2 - - 1 1 bar", tmp_path)
    assert isinstance(spec, LocalSocketStoreSpec)
    assert spec.store_path == Path("/t/machine2")
    assert spec.owned
    assert spec.nix_bin == "/bin/nix"
    assert spec.systems == {SYSTEM}
    assert spec.system_features == {"bar"}
    assert spec.max_connections == 2
    assert spec.transfer_connections == 1


def test_the_machine_s_own_store_is_a_relay_to_its_daemon(tmp_path: Path) -> None:
    """Nix reaches `/` through the machine's daemon; pynixd writes nothing there."""
    spec = _spec("ssh-ng://localhost - - 1 1", tmp_path)
    assert isinstance(spec, LocalSocketStoreSpec)
    assert spec.store_path == Path("/")
    assert not spec.owned


def test_a_clients_ssh_builder_records_its_key_where_the_daemon_is_configured(tmp_path: Path) -> None:
    """`ssh_known_hosts_file` reaches a builder a client names, as it reaches a configured store (nixidae/nixidae#1811)."""
    [machine] = parse_config({SYSTEM}, "ssh-ng://builder - - 1 1")
    settings = PynixdSettings(unix_path=tmp_path / "pynixd.sock", ssh_known_hosts_file=tmp_path / "known_hosts")
    spec = builder_spec(machine, settings, "/bin/nix")
    assert spec.settings is settings


def test_ssh_ng_localhost_is_nix_fake_ssh(tmp_path: Path) -> None:
    """`ssh.cc:84`: Nix runs `remote-store`'s daemon on this host, with no SSH."""
    spec = _spec("ssh-ng://localhost?remote-store=/t/machine3?system-features=baz - - 1 1 baz", tmp_path)
    assert isinstance(spec, LocalSocketStoreSpec)
    assert spec.store_path == Path("/t/machine3")
    assert spec.system_features == {"baz"}


def test_a_build_needs_the_machine_s_features_and_its_store_s(tmp_path: Path) -> None:
    """Nix sends a build by the machine's column; the store URL's `system-features` decides whether it builds."""
    spec = _spec("ssh-ng://localhost?remote-store=/t/m?system-features=foo - - 1 1 foo,bar", tmp_path)
    assert isinstance(spec, LocalSocketStoreSpec)
    assert spec.system_features == {"foo"}


def test_ssh_ng_host_is_an_ssh_builder(tmp_path: Path) -> None:
    spec = _spec("ssh-ng://nix@builder.example aarch64-linux /k/id 4 1 kvm", tmp_path)
    assert isinstance(spec, SSHSubprocessStoreSpec)
    assert (spec.host, spec.username) == ("builder.example", "nix")
    assert [str(key) for key in spec.client_keys] == ["/k/id"]
    assert spec.systems == {"aarch64-linux"}
    assert spec.system_features == {"kvm"}
    assert not spec.no_schedule
    assert spec.max_connections == 5


@pytest.mark.parametrize("line", ["ssh://localhost?remote-store=/t/machine1 - - 1 1 foo", "builder.example"])
def test_the_legacy_protocol_is_refused(line: str, tmp_path: Path) -> None:
    """A bare host is `ssh://` (`machines.cc:21`), and pynixd speaks no serve protocol."""
    with pytest.raises(SessionBuilderError, match="ssh-ng:// only"):
        _spec(line, tmp_path)


def test_mandatory_features_hold_back_other_builds(tmp_path: Path) -> None:
    """`Machine::mandatoryMet`: a store with a mandatory feature takes only builds that require it."""
    store = LocalStore(
        LocalSocketStoreSpec(
            store_id=StoreId("s"),
            store_path=tmp_path,
            socket_path=tmp_path / "d.socket",
            managed=False,
            systems={SYSTEM},
            system_features={"benchmark"},
            mandatory_features={"benchmark"},
        )
    )
    assert not store.supports_derivation(SYSTEM, set())
    assert store.supports_derivation(SYSTEM, {"benchmark"})


def _store(store_id: StoreId, *, session_only: bool = False) -> FakeStore:
    disk = DiskSpace(free_bytes=100 * GIB, total_bytes=100 * GIB)
    return FakeStore(store_id, session_only=session_only, monitor=FakeMonitor(SystemHealth(disk=disk)))


FLEET = StoreId("fleet")
MINE = StoreId("session-mine")
THEIRS = StoreId("session-theirs")


def _rank(builders: frozenset[StoreId] | None) -> set[StoreId]:
    local = _store(LOCAL_STORE_ID)
    stores = {
        LOCAL_STORE_ID: local,
        FLEET: _store(FLEET),
        MINE: _store(MINE, session_only=True),
        THEIRS: _store(THEIRS, session_only=True),
    }
    ranker = TelemetryStoreRanker(StoreRankingSettings())
    allocator = BuildAllocator(stores, local, ranker)
    return {candidate.store_id for candidate in allocator.rank_stores(FakeBuild.on(SYSTEM, builders=builders), {})}


def test_a_client_with_builders_builds_on_them_and_locally() -> None:
    """Nix replaces its own machines with the client's, so pynixd's fleet takes none of these builds."""
    assert _rank(frozenset({MINE})) == {LOCAL_STORE_ID, MINE}


def test_another_client_never_builds_on_a_session_store() -> None:
    assert _rank(None) == {LOCAL_STORE_ID, FLEET}


def test_outside_the_session_names_why() -> None:
    build = FakeBuild(builders=frozenset({MINE}))
    assert outside_the_session(_store(FLEET), build) == "not one of the client's builders"
    assert outside_the_session(_store(THEIRS, session_only=True), FakeBuild()) == "another client's builder"


@pytest.fixture
async def background() -> AsyncIterator[Background]:
    """The server's own tasks: a start outlives the client that asked for it."""
    tasks = Background("test")
    async with tasks.running():
        yield tasks


class Server:
    """What `SessionBuilders` reads of the server: the stores it opened and closed, the sessions and the queue."""

    def __init__(
        self,
        background: Background,
        tmp_path: Path,
        *,
        linger: float = 60.0,
        pools: tuple[str, ...] = (),
        enforce_sandbox: bool = False,
    ) -> None:
        self.added: list[Any] = []
        self.removed: list[StoreId] = []
        self.values: list[str] = []
        self.pending: list[frozenset[StoreId] | None] = []
        provisioning = ProvisioningSettings(
            pools=[ProvisioningPoolSettings(name=name, template="t", systems=[SYSTEM]) for name in pools]
        )
        self.builders = SessionBuilders(
            PynixdSettings(
                unix_path=tmp_path / "pynixd.sock", session_builder_linger=linger, provisioning=provisioning
            ),
            "/bin/nix",
            self.add_store,
            self.remove_store,
            lambda: self.values,
            self.pending_builders,
            spawn=background.spawn,
            enforce_sandbox=enforce_sandbox,
        )

    async def add_store(self, store: Any) -> bool:
        self.added.append(store)
        return True

    async def remove_store(self, store_id: StoreId) -> None:
        self.removed.append(store_id)

    async def pending_builders(self) -> list[frozenset[StoreId] | None]:
        return self.pending


async def test_one_store_per_machine_for_every_session(background: Background, tmp_path: Path) -> None:
    server = Server(background, tmp_path)
    builders = server.builders
    line = f"{tmp_path}/m2 - - 1 1 bar"
    first = await builders.stores_for(line)
    again = await builders.stores_for(line)
    assert first == again
    assert first is not None
    assert len(first.stores) == 1
    assert len(server.added) == 1
    assert server.added[0].session_only
    # Another value that names the same machine reuses its store.
    await builders.stores_for(f"{line} ; ")
    assert len(server.added) == 1


async def test_a_value_with_no_machine_keeps_pynixds_placement(background: Background, tmp_path: Path) -> None:
    """A value that names no machine opens no store. `Scheduler.reach` then keeps the build on the local store."""
    server = Server(background, tmp_path)
    builders = server.builders
    assert await builders.stores_for(f"@{tmp_path}/no-such-file") is None
    assert await builders.stores_for("# only a comment") is None
    assert server.added == []


async def _opened(server: Server, line: str) -> StoreId:
    target = await server.builders.stores_for(line)
    assert target is not None
    [store_id] = target.stores
    return store_id


async def test_an_unneeded_store_closes_after_the_linger(background: Background, tmp_path: Path) -> None:
    """nixidae/nixidae#1243: a store no session names and no build needs closes, and the next build reopens it."""
    server = Server(background, tmp_path, linger=10.0)
    line = f"{tmp_path}/m - - 1 1"
    store_id = await _opened(server, line)
    assert await _opened(server, f"{line} ; ") == store_id
    now = time.monotonic()
    assert await server.builders.reap(now + 5) == []
    assert await server.builders.reap(now + 11) == [store_id]
    assert server.removed == [store_id]
    # Both values forget the closed store, so either one opens it again.
    assert await _opened(server, line) == store_id
    assert len(server.added) == 2
    assert await _opened(server, f"{line} ; ") == store_id
    assert len(server.added) == 2


async def test_an_open_session_keeps_its_store(background: Background, tmp_path: Path) -> None:
    server = Server(background, tmp_path, linger=10.0)
    line = f"{tmp_path}/m - - 1 1"
    store_id = await _opened(server, line)
    server.values = [line]
    now = time.monotonic()
    assert await server.builders.reap(now + 100) == []
    server.values = []
    assert await server.builders.reap(now + 105) == []
    assert await server.builders.reap(now + 111) == [store_id]


async def test_an_unfinished_build_keeps_its_store(background: Background, tmp_path: Path) -> None:
    """A build outlives the session that asked for it, and it may still be placed on the store."""
    server = Server(background, tmp_path, linger=10.0)
    store_id = await _opened(server, f"{tmp_path}/m - - 1 1")
    server.pending = [None, frozenset({store_id})]
    assert await server.builders.reap(time.monotonic() + 100) == []
    assert server.removed == []


SPOT = StoreId("provisioned-spot-1")
OTHER = StoreId("provisioned-other-1")


def _rank_pools(build: FakeBuild) -> set[StoreId]:
    local = _store(LOCAL_STORE_ID)
    disk = DiskSpace(free_bytes=100 * GIB, total_bytes=100 * GIB)
    spot = frozenset({"aws-spot"})
    stores = {
        LOCAL_STORE_ID: local,
        FLEET: _store(FLEET),
        SPOT: FakeStore(SPOT, pool="spot", mandatory_features=spot, monitor=FakeMonitor(SystemHealth(disk=disk))),
        OTHER: FakeStore(OTHER, pool="other", mandatory_features=spot, monitor=FakeMonitor(SystemHealth(disk=disk))),
    }
    allocator = BuildAllocator(stores, local, TelemetryStoreRanker(StoreRankingSettings()))
    return {candidate.store_id for candidate in allocator.rank_stores(build, {})}


def test_a_client_that_names_a_pool_builds_on_its_builders_and_locally() -> None:
    """The pool's `mandatory_features` yield to the name; another pool's and the fleet do not take the build."""
    assert _rank_pools(FakeBuild.on(SYSTEM, builders=frozenset(), pools=("spot",))) == {LOCAL_STORE_ID, SPOT}


def test_a_build_that_names_no_pool_stays_off_its_builders() -> None:
    """The control: a pool's builders take only what requires their mandatory features (#1425)."""
    assert _rank_pools(FakeBuild.on(SYSTEM)) == {LOCAL_STORE_ID, FLEET}


async def test_a_pool_line_opens_no_store(background: Background, tmp_path: Path) -> None:
    server = Server(background, tmp_path, pools=("spot",))
    target = await server.builders.stores_for("pynixd-pool://spot")
    assert target == SessionTarget(frozenset(), ("spot",))
    assert server.added == []
    mixed = await server.builders.stores_for(f"pynixd-pool://spot ; {tmp_path}/m2 - - 1 1")
    assert mixed is not None
    assert (len(mixed.stores), mixed.pools) == (1, ("spot",))


@pytest.mark.parametrize(
    "uri",
    [
        "/t/other",
        "local?root=/t/other",
        "ssh-ng://localhost",
        "ssh-ng://localhost?remote-store=/t/other",
        "ssh-ng://user@localhost",
        "ssh-ng://localhost:22",
        "ssh-ng://127.0.0.1?remote-program=/evil",
        "ssh-ng://[::1]",
        "ssh-ng://builder?ssh-key=/etc/ssh/ssh_host_ed25519_key",
        "ssh-ng://builder",
    ],
)
async def test_under_enforce_sandbox_a_client_names_no_machine(
    background: Background, uri: str, tmp_path: Path
) -> None:
    """No list of names tells which SSH address leads back to this machine, so a foreign builder is refused too."""
    server = Server(background, tmp_path, pools=("spot",), enforce_sandbox=True)
    for line in (f"{uri} - - 1 1", f"pynixd-pool://spot ; {uri} - - 1 1"):
        with pytest.raises(SessionBuilderError, match="enforce_sandbox"):
            await server.builders.stores_for(line)
    assert server.added == []
    # The control: without the setting pynixd opens a store for it.
    control = Server(background, tmp_path)
    assert await control.builders.stores_for(f"{uri} - - 1 1") is not None
    assert len(control.added) == 1


async def test_under_enforce_sandbox_a_client_still_names_a_pool(background: Background, tmp_path: Path) -> None:
    server = Server(background, tmp_path, pools=("spot",), enforce_sandbox=True)
    assert await server.builders.stores_for("pynixd-pool://spot") == SessionTarget(frozenset(), ("spot",))


async def test_an_unknown_pool_is_refused(background: Background, tmp_path: Path) -> None:
    """A misspelt pool fails the build at once; it would otherwise wait for a pool that never launches."""
    server = Server(background, tmp_path, pools=("spot",))
    with pytest.raises(SessionBuilderError, match="no provisioning pool 'spto'"):
        await server.builders.stores_for("pynixd-pool://spto")


def test_a_builder_takes_the_settings_that_only_tune_a_client(tmp_path: Path) -> None:
    """nixidae/nixidae#2306. pynixd pools and caches in its own way."""
    tuned = "ssh-ng://b?max-connections=4&max-connection-age=60&path-info-cache-size=1"
    spec = _spec(f"{tuned} - - 3 1", tmp_path)
    assert isinstance(spec, SSHSubprocessStoreSpec)
    assert (spec.host, spec.max_connections) == ("b", 4)
    with pytest.raises(SessionBuilderError, match="cannot open the builder"):
        _spec("ssh-ng://b?no-such-setting=1 - - 1 1", tmp_path)


class SilentMachines(Server):
    """A server on which the start of the machines in *silent* ends only when the test says so, and so does a close."""

    def __init__(self, background: Background, tmp_path: Path, *, linger: float = 60.0) -> None:
        super().__init__(background, tmp_path, linger=linger)
        self.silent: dict[str, anyio.Event] = {}
        self.refuses: set[str] = set()
        self.closing: dict[StoreId, anyio.Event] = {}
        self.reached = anyio.Event()

    async def add_store(self, store: Any) -> bool:
        name = store.spec.store_path.name
        self.added.append(store)
        if name in self.silent:
            self.reached.set()
            await self.silent[name].wait()
        return name not in self.refuses

    async def remove_store(self, store_id: StoreId) -> None:
        if store_id in self.closing:
            self.reached.set()
            await self.closing[store_id].wait()
        self.removed.append(store_id)


async def _asks(server: Server, line: str, into: list[object], scope: anyio.CancelScope | None = None) -> None:
    with scope or anyio.CancelScope():
        try:
            into.append(await server.builders.stores_for(line))
        except SessionBuilderError as e:
            into.append(e)


async def _until_waiting(server: Server, clients: int) -> None:
    """Return once *clients* clients wait for a start that runs. Not ``wait_all_tasks_blocked``: each client reads its
    line in a thread first, and a task that waits for a thread counts as blocked."""
    with anyio.fail_after(10):
        while (
            sum(start.done.statistics().tasks_waiting for start in server.builders._starts._running.values()) != clients
        ):
            await anyio.sleep(0.001)  # no event says that a client waits


async def test_a_silent_machine_holds_up_no_client_that_names_another(background: Background, tmp_path: Path) -> None:
    """nixidae/nixidae#2386: one lock covered every start, so each client with `builders` waited for it."""
    server = SilentMachines(background, tmp_path)
    good, silent = f"{tmp_path}/good - - 1 1", f"{tmp_path}/silent - - 1 1"
    open_already = await _opened(server, good)
    server.silent["silent"] = anyio.Event()
    async with anyio.create_task_group() as tg:
        tg.start_soon(_asks, server, silent, [])
        await server.reached.wait()
        with anyio.fail_after(5):
            assert await _opened(server, good) == open_already
            await _opened(server, f"{tmp_path}/other - - 1 1")
            await server.builders.reap(time.monotonic())
        tg.cancel_scope.cancel()


async def test_a_client_that_leaves_ends_its_own_wait_for_a_machine(background: Background, tmp_path: Path) -> None:
    server = SilentMachines(background, tmp_path)
    line = f"{tmp_path}/silent - - 1 1"
    speaks = server.silent["silent"] = anyio.Event()
    left: list[object] = []
    stayed: list[object] = []
    leaves = anyio.CancelScope()
    async with anyio.create_task_group() as tg:
        tg.start_soon(_asks, server, line, left, leaves)
        await server.reached.wait()
        tg.start_soon(_asks, server, line, stayed)
        await _until_waiting(server, 2)
        leaves.cancel()
        await _until_waiting(server, 1)
        speaks.set()
    assert left == []
    assert [type(answer) for answer in stayed] == [SessionTarget]
    assert len(server.added) == 1


async def test_clients_of_a_dead_machine_wait_for_one_start(background: Background, tmp_path: Path) -> None:
    server = SilentMachines(background, tmp_path)
    speaks = server.silent["dead"] = anyio.Event()
    server.refuses.add("dead")
    answers: list[object] = []
    async with anyio.create_task_group() as tg:
        for _ in range(5):
            tg.start_soon(_asks, server, f"{tmp_path}/dead - - 1 1", answers)
        await _until_waiting(server, 5)
        speaks.set()
    assert [type(answer) for answer in answers] == [SessionBuilderError] * 5
    assert len(server.added) == 1
    # A failure is not remembered: the next client tries again.
    with pytest.raises(SessionBuilderError):
        await server.builders.stores_for(f"{tmp_path}/dead - - 1 1")
    assert len(server.added) == 2


async def test_a_store_stays_while_its_client_waits_for_another_machine(background: Background, tmp_path: Path) -> None:
    """No session's value and no build names the first machine until the second one is open."""
    server = SilentMachines(background, tmp_path, linger=10.0)
    speaks = server.silent["silent"] = anyio.Event()
    answers: list[Any] = []
    async with anyio.create_task_group() as tg:
        tg.start_soon(_asks, server, f"{tmp_path}/good - - 1 1 ; {tmp_path}/silent - - 1 1", answers)
        await server.reached.wait()
        assert len(server.added) == 2
        assert await server.builders.reap(time.monotonic() + 100) == []
        speaks.set()
    [target] = answers
    assert target.stores == set(server.builders._open)
    assert server.builders._wanted == {}
    assert len(await server.builders.reap(time.monotonic() + 200)) == 2


async def test_a_machine_named_during_its_close_opens_after_it(background: Background, tmp_path: Path) -> None:
    """Its id is the same, so a store that opened during the close is the one that the close would remove. The close
    drains the store, which takes up to 300 s: it holds up no other client and no other close."""
    server = SilentMachines(background, tmp_path, linger=10.0)
    line = f"{tmp_path}/m - - 1 1"
    store_id, other = await _opened(server, line), await _opened(server, f"{tmp_path}/n - - 1 1")
    closed = server.closing[store_id] = anyio.Event()
    answers: list[object] = []
    async with anyio.create_task_group() as tg:
        tg.start_soon(server.builders.reap, time.monotonic() + 11)
        await server.reached.wait()
        tg.start_soon(_asks, server, line, answers)
        with anyio.fail_after(5):
            await _opened(server, f"{tmp_path}/k - - 1 1")
        await anyio.wait_all_tasks_blocked()
        assert server.removed == [other]
        assert (len(server.added), answers) == (3, []), "the machine opened during its own close"
        closed.set()
    assert server.removed == [other, store_id]
    assert [type(answer) for answer in answers] == [SessionTarget]
    assert store_id in server.builders._open
    assert len(server.added) == 4


async def test_a_refused_line_opens_no_machine_before_it(background: Background, tmp_path: Path) -> None:
    server = Server(background, tmp_path)
    with pytest.raises(SessionBuilderError, match="no provisioning pool"):
        await server.builders.stores_for(f"{tmp_path}/m - - 1 1 ; pynixd-pool://none")
    assert server.added == []
