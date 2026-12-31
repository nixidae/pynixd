"""The hand-over's decisions that need no second process. docs/design/upgrade-handover.md."""

from __future__ import annotations

import contextlib
import json
import os
import resource
import socket
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import anyio
import anyio.lowlevel
import pytest
from anyio.abc import SocketStream
from anyio.streams.buffered import BufferedByteReceiveStream

from pynixd.cold_tier import ColdUploader
from pynixd.config import LocalBinaryCacheSpec, LocalSocketStoreSpec, PynixdSettings, S3BinaryCacheSpec
from pynixd.handover import (
    BUCKET_LOCATION_FIELDS,
    LOCATION_FIELDS,
    Answer,
    Command,
    Drained,
    Inherited,
    ListenerName,
    Offer,
    _inherited,
    hand_over,
    local_store_key,
)
from pynixd.instance import Server
from pynixd.tcp_listen import adopt_tcp, bind_tcp
from pynixd_store.db_migrations import REQUIRED_VERSION
from pynixd_store.limits import STACK_AT_START, set_soft_stack


def _relay_server() -> Server:
    return Server(settings=PynixdSettings(unix_path=None, stores={"local": LocalSocketStoreSpec(managed=False)}))


async def test_a_schema_change_refuses_the_overlap() -> None:
    server = _relay_server()
    assert await server.handover_refusal(Offer.of(server.settings)) is None
    refusal = await server.handover_refusal(Offer(schema_version=REQUIRED_VERSION + 1))
    assert refusal is not None
    assert "schema" in refusal


async def test_a_moved_daemon_socket_refuses_the_overlap() -> None:
    server = _relay_server()
    offer = Offer.of(server.settings)
    offer.unix_path = "/run/elsewhere.sock"
    refusal = await server.handover_refusal(offer)
    assert refusal is not None
    assert "/run/elsewhere.sock" in refusal


async def test_a_changed_local_store_refuses_the_overlap() -> None:
    server = _relay_server()
    offer = Offer.of(server.settings)
    offer.local_store = '{"socket_path": "/nix/var/nix/daemon-socket/upstream"}'
    assert await server.handover_refusal(offer) == "the local store's settings change"


async def test_an_offer_from_an_older_handover_checks_the_schema_only() -> None:
    assert await _relay_server().handover_refusal(Offer(schema_version=REQUIRED_VERSION)) is None


async def test_a_store_pynixd_manages_overlaps(tmp_path: Path) -> None:
    """Two processes serve one store under Nix's file locks; tests.upgrade's `owned-*` phases run it."""
    settings = PynixdSettings.model_validate(
        {
            "unix_path": str(tmp_path / "socket"),
            "stores": {"local": {"type": "local-socket", "store_path": str(tmp_path / "root"), "managed": True}},
        }
    )
    server = Server(settings.to_stores(), settings)
    assert server.ctx.local_store.managed
    assert await server.handover_refusal(Offer.of(server.settings)) is None


def _postgres_settings(lease: dict[str, object] | None) -> PynixdSettings:
    postgres: dict[str, object] = {"conninfo": "host=/run/postgresql dbname=nix"}
    if lease is not None:
        postgres["lease"] = lease
    return PynixdSettings.model_validate(
        {"stores": {"local": {"type": "local-socket", "store_path": "/s", "postgres": postgres}}}
    )


@pytest.mark.parametrize(("lease", "refusal"), [({}, "the store database has a lease; restart instead"), (None, None)])
async def test_a_lease_refuses_the_overlap(lease: dict[str, object] | None, refusal: str | None) -> None:
    """The successor would wait for the lease before its ready, and the old process keeps it until its drain ends.
    A database with no lease hands over. tests.ha-lease ``handover`` runs it."""
    settings = _postgres_settings(lease)
    server = Server(settings.to_stores(), settings)
    assert await server.handover_refusal(Offer.of(settings)) == refusal


async def test_a_draining_process_refuses_a_second_hand_over() -> None:
    server = _relay_server()
    server.draining = True
    assert await server.handover_refusal(Offer.of(server.settings)) == "it is draining already"


@dataclass
class StubProvisioner:
    live: int
    launches_held: bool = False

    async def live_count(self) -> int:
        return self.live


@pytest.mark.parametrize("live", [0, 1])
async def test_live_provisioned_builders_refuse_and_none_hold_launches(live: int) -> None:
    server = _relay_server()
    provisioner = StubProvisioner(live)
    server.provisioner = provisioner  # type: ignore[assignment]  # the two members a refusal reads
    refusal = await server.handover_refusal(Offer.of(server.settings))
    if live:
        assert refusal is not None
        assert "provisioned builders are live" in refusal
        assert not provisioner.launches_held
    else:
        assert refusal is None
        assert provisioner.launches_held
        server.handover_abandoned()
        assert not provisioner.launches_held


def test_the_fds_keep_their_listener_in_order() -> None:
    answer = Answer(pid=1, listeners={"unix": 1, "ssh": 2, "handover": 1}, unix_owns_path=True)
    inherited = _inherited(answer, [3, 4, 5, 6])
    assert inherited.fds == {"unix": [3], "ssh": [4, 5], "handover": [6]}
    assert inherited.unix_owns_path
    assert Inherited.model_validate_json(inherited.model_dump_json()) == inherited


def test_an_unknown_field_from_another_version_is_ignored() -> None:
    answer = Answer.model_validate_json('{"protocol": 2, "pid": 7, "listeners": {}, "later": true}')
    assert answer.pid == 7


def test_a_socket_where_the_settings_say_is_adopted() -> None:
    sockets = bind_tcp("127.0.0.1", 0)
    port = sockets[0].getsockname()[1]
    try:
        assert adopt_tcp(sockets, "127.0.0.1", port) is sockets
    finally:
        for sock in sockets:
            sock.close()


def test_a_moved_port_binds_anew_and_closes_the_old_socket() -> None:
    old = bind_tcp("127.0.0.1", 0)
    new = adopt_tcp(old, "127.0.0.1", 0)
    try:
        assert old[0].fileno() == -1
        assert new[0].getsockname()[1] != 0
        assert new[0].family == socket.AF_INET
    finally:
        for sock in new:
            sock.close()


async def _drain_around_a_loop(drain_inside: bool) -> tuple[int, int]:
    """Drain a server whose one singleton loop runs passes; answers (passes started, passes finished)."""
    server = _relay_server()
    started = finished = 0
    inside = anyio.Event()
    release = anyio.Event()

    async def loop() -> None:
        nonlocal started, finished
        while True:
            async with server._singleton_pass():
                started += 1
                inside.set()
                await release.wait()
                finished += 1
            await anyio.lowlevel.checkpoint()

    # The two groups `Server._run` enters: the singleton loops have their own.
    async with server._background.running(), server._singleton_loops.running():
        if not drain_inside:
            release.set()
        server._spawn_singleton(loop)
        await inside.wait()
        await server.drain()
        await anyio.lowlevel.checkpoint()
        if drain_inside:
            # The pass running is work: the drain must not end under it.
            assert not server.drained.is_set()
        release.set()
        with anyio.fail_after(5):
            await server.drained.wait()
    return started, finished


async def test_a_drain_inside_a_pass_lets_it_finish_and_starts_no_other() -> None:
    assert await _drain_around_a_loop(drain_inside=True) == (1, 1)


async def test_a_drain_between_passes_starts_no_other() -> None:
    started, finished = await _drain_around_a_loop(drain_inside=False)
    assert started == finished


async def test_a_drain_wakes_a_drive_that_waits_for_the_cold_tier() -> None:
    server = _relay_server()
    uploader = server.cold_uploader = ColdUploader(cast("Any", None), workers=1, poll=3600)
    woken = anyio.Event()

    async def wait() -> None:
        await uploader.progress()
        assert server.draining
        woken.set()

    async with server._background.running(), server._singleton_loops.running(), anyio.create_task_group() as tg:
        tg.start_soon(wait)
        await anyio.wait_all_tasks_blocked()
        await server.drain()
        with anyio.fail_after(5):
            await woken.wait()
            await server.drained.wait()


def test_a_family_the_kernel_lacks_is_skipped(monkeypatch: pytest.MonkeyPatch) -> None:
    real = socket.socket

    def no_ipv6(family: socket.AddressFamily = socket.AF_INET, *args: object, **kwargs: object) -> socket.socket:
        if family == socket.AF_INET6:
            raise OSError(97, "Address family not supported by protocol")
        return real(family, *args, **kwargs)  # type: ignore[arg-type]  # pass-through of socket's own arguments

    monkeypatch.setattr(socket, "socket", no_ipv6)
    sockets = bind_tcp("", 0)
    try:
        assert {sock.family for sock in sockets} == {socket.AF_INET}
    finally:
        for sock in sockets:
            sock.close()


def test_the_local_store_key_is_the_same_in_every_process(tmp_path: Path) -> None:
    """A set dumps in hash order, and each process seeds its own hash: dynhetz refused its first hand-over so."""
    config = tmp_path / "pynixd.json"
    features = ["nixos-test", "benchmark", "big-parallel", "kvm", "uid-range", "recursive-nix"]
    config.write_text(json.dumps({"stores": {"local": {"type": "local-socket", "system_features": features}}}))
    program = (
        "from pynixd.cli.base import load_settings; from pynixd.handover import local_store_key; "
        "print(local_store_key(load_settings()))"
    )
    keys = {
        subprocess.run(
            [sys.executable, "-c", program],
            env={**os.environ, "PYNIXD_CONFIG": str(config), "PYTHONHASHSEED": str(seed)},
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        for seed in range(1, 9)
    }
    assert len(keys) == 1, keys


def _key(local: dict[str, object]) -> str:
    return local_store_key(PynixdSettings.model_validate({"stores": {"local": {"type": "local-socket", **local}}}))


@pytest.mark.parametrize(
    "changed",
    [
        {"gc_target_usage": 0.5},
        {"system_features": ["kvm"]},
        {"monitor": False},
        {"usage_sample_seconds": 1.0},
    ],
    ids=["gc", "features", "monitor", "a-default-a-release-moves"],
)
def test_a_setting_that_does_not_move_the_store_hands_over(changed: dict[str, object]) -> None:
    """dynhetz refused 4 of 13 hand-overs on "the local store's settings change": 3 with an unchanged `stores.local`."""
    base = {"socket_path": "/nix/var/nix/daemon-socket/upstream", "managed": True}
    assert _key(base) == _key({**base, **changed})


@pytest.mark.parametrize(
    "changed",
    [
        {"socket_path": "/nix/var/nix/daemon-socket/socket"},
        {"managed": False},
        {"store_path": "/srv/store"},
        {"read_only": True},
        {"postgres": {"conninfo": "host=elsewhere"}},
    ],
    ids=["socket", "ownership", "root", "read-only", "database"],
)
def test_a_setting_that_moves_the_store_refuses(changed: dict[str, object]) -> None:
    base: dict[str, object] = {
        "socket_path": "/nix/var/nix/daemon-socket/upstream",
        "managed": True,
        "postgres": {"conninfo": "host=here"},
    }
    if "postgres" not in changed:
        base.pop("postgres")
    assert _key(base) != _key({**base, **changed})


def test_each_location_field_is_a_field_of_the_local_store() -> None:
    """``model_dump(include=...)`` skips a name that is no field: a renamed field would stop being compared, silently."""
    assert set(LOCATION_FIELDS) - set(LocalSocketStoreSpec.model_fields) == set()


_S3 = {"type": "s3-binary-cache", "bucket": "nars", "endpoint": "http://rgw", "secret_key": "/k"}


@pytest.mark.parametrize(
    "changed",
    [
        {"compression": "xz"},
        {"parts_in_flight": 2},
        {"key_write_interval": 0.5},
        {"gc_cold": True},
        {"secret_key": "/other"},
    ],
    ids=["compression", "parts", "a-default-a-release-moves", "cold-tier", "signing-key"],
)
def test_a_bucket_setting_that_does_not_move_the_store_hands_over(changed: dict[str, object]) -> None:
    """nixidae/nixidae#2155: the whole bucket spec in the key refused an unchanged configuration after a release."""
    assert _key({"store_path": "/s", "bucket": _S3}) == _key({"store_path": "/s", "bucket": {**_S3, **changed}})


@pytest.mark.parametrize(
    "changed",
    [{"bucket": "other"}, {"key": "prefix"}, {"endpoint": "http://elsewhere"}, {"region": "eu-north-1"}],
    ids=["bucket", "prefix", "endpoint", "region"],
)
def test_a_bucket_setting_that_moves_the_store_refuses(changed: dict[str, object]) -> None:
    assert _key({"store_path": "/s", "bucket": _S3}) != _key({"store_path": "/s", "bucket": {**_S3, **changed}})


def test_a_directory_bucket_that_moves_refuses() -> None:
    cache = {"type": "local-binary-cache", "path": "/cache", "secret_key": "/k"}
    moved = {**cache, "path": "/elsewhere"}
    assert _key({"store_path": "/s", "bucket": cache}) != _key({"store_path": "/s", "bucket": moved})


def test_each_bucket_location_field_is_a_field_of_a_bucket() -> None:
    """``model_dump(include=...)`` skips a name that is no field, so a renamed one would stop being compared."""
    fields = set(S3BinaryCacheSpec.model_fields) | set(LocalBinaryCacheSpec.model_fields)
    assert set(BUCKET_LOCATION_FIELDS) - fields == set()


def test_listener_names_are_the_wire_names() -> None:
    assert {name.value for name in ListenerName} == {"unix", "ssh", "reverse", "http", "https", "handover"}


async def _hand_over_to(command: list[str], path: Path, *, shared_locks: bool = True) -> tuple[int, list[bool]]:
    """The exit status past an old main that accepts the offer, and whether each command to it was to drain."""
    commands: list[bool] = []
    answered = anyio.Event()
    listener = await anyio.create_unix_listener(path)

    async def old_main(stream: SocketStream) -> None:
        async with stream:
            reader = BufferedByteReceiveStream(stream)
            Offer.model_validate_json(await reader.receive_until(b"\n", 65536))
            answer = Answer(pid=os.getpid(), shared_locks=shared_locks)
            await stream.send(answer.model_dump_json().encode() + b"\n")
            with contextlib.suppress(anyio.EndOfStream, anyio.IncompleteRead):
                commands.append(Command.model_validate_json(await reader.receive_until(b"\n", 65536)).drain)
                if commands[-1]:
                    await stream.send(Drained(pid=os.getpid()).model_dump_json().encode() + b"\n")
        answered.set()

    async def serve() -> None:
        await listener.serve(old_main)

    async with anyio.create_task_group() as tg, listener:
        tg.start_soon(serve)
        status = await hand_over(path, command, Offer(schema_version=REQUIRED_VERSION), unit=None, bucket=True)
        await answered.wait()
        tg.cancel_scope.cancel()
    return status, commands


@pytest.mark.parametrize(
    ("shared_locks", "reason"),
    [(False, "locks bucket paths in its own process only"), (True, "the successor exited before it was ready")],
    ids=["old-release", "shares-locks"],
)
async def test_a_bucket_store_restarts_when_the_old_main_locks_in_its_process_only(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], *, shared_locks: bool, reason: str
) -> None:
    """nixidae/nixidae#2154: an old main whose :class:`Answer` lacks ``shared_locks`` overlaps with no shared lock.

    Control: past an old main that shares its locks the successor starts, and this one (``false``) exits. Either way
    the old main keeps serving.
    """
    status, commands = await _hand_over_to(["false"], tmp_path / "handover.sock", shared_locks=shared_locks)
    assert status == 1
    assert commands == [False]
    assert reason in capsys.readouterr().err


async def test_the_successor_does_not_get_the_stack_limit_of_an_evaluator(tmp_path: Path) -> None:
    """``pynixd handover`` opens the rules of the host first, and an evaluator raises the limit (nixidae/nixidae#2423). Each
    build then gets what the daemon started with."""
    seen = tmp_path / "limit"
    script = (
        "import os, resource, sys; open(sys.argv[1], 'w').write(str(resource.getrlimit(resource.RLIMIT_STACK)[0]));"
        " os.write(int(os.environ['PYNIXD_READY_FD']), b'ready\\n')"
    )
    soft, hard = resource.getrlimit(resource.RLIMIT_STACK)
    assert soft == STACK_AT_START
    set_soft_stack(soft // 2)
    try:
        status, commands = await _hand_over_to([sys.executable, "-c", script, str(seen)], tmp_path / "handover.sock")
    finally:
        resource.setrlimit(resource.RLIMIT_STACK, (soft, hard))
    assert (status, commands) == (0, [True])
    assert int(seen.read_text()) == STACK_AT_START
