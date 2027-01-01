"""Functional tests for reverse store (builder-initiated connections)."""

from __future__ import annotations

import contextlib
import math
import re
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any

import anyio
import asyncssh
import pytest
import structlog

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.builders import RemoteBuild
from pynixd.config import (
    LocalSocketStoreSpec,
    PynixdSettings,
    ReverseAcceptorSettings,
    ReverseInitiatorSettings,
    StoreRankingSettings,
)
from pynixd.scheduler import Scheduler
from pynixd.store import DaemonStore
from pynixd.store.local_engine_store import LocalEngineStore
from pynixd_store.store_path import StorePath
from tests._conftest import planner
from tests._conftest.invariants import Invariant
from tests._conftest.nix_config import for_test_store
from tests._conftest.shapes import Shape, expression, said
from tests.conftest import CLIENT_BIN, NIX_BIN, STORE_PREFIX, make_test_spec, rmtree_robust, run_subproc

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Collection

    from pynixd.staging import Hold

log = structlog.get_logger(__name__)


def _keypair(tmp_path: Path, name: str) -> tuple[Path, Path]:
    """A fresh ed25519 pair: `(private_path, public_path)`."""
    key = asyncssh.generate_private_key("ssh-ed25519")
    priv = tmp_path / name
    pub = tmp_path / f"{name}.pub"
    key.write_private_key(priv)
    key.write_public_key(pub)
    return priv, pub


def _controller_settings(tmp_path: Path, builder_pub: Path) -> PynixdSettings:
    return PynixdSettings(
        ssh_port=None,
        unix_path=tmp_path / "controller.sock",
        stores={"local": LocalSocketStoreSpec(managed=False)},
        reverse_acceptor=ReverseAcceptorSettings(
            enabled=True,
            host="127.0.0.1",
            port=0,
            host_key_path=_keypair(tmp_path, "controller")[0],
            authorized_builder_keys=[builder_pub],
        ),
        # The builder reports the guest's PSI, which is the host's: a busy host
        # put its score at -569 and the build waited for ever. These tests
        # prove routing, not the threshold. nixidae/nixidae#1013.
        ranking=StoreRankingSettings(min_schedule_score=-math.inf),
    )


def _builder_settings(
    tmp_path: Path,
    acceptor_port: int,
    builder_priv: Path,
    store_id: str,
    nix_bin: str = "nix",
) -> tuple[PynixdSettings, LocalEngineStore]:
    builder_path = STORE_PREFIX / store_id
    rmtree_robust(builder_path)
    builder_local = LocalEngineStore(
        make_test_spec(store_id="local", store_path=builder_path, no_probe=True),
    )
    settings = PynixdSettings(
        ssh_port=None,
        unix_path=tmp_path / "builder.sock",
        reverse_acceptor=ReverseAcceptorSettings(enabled=False, authorized_builder_keys=None),
        reverse_initiator=ReverseInitiatorSettings(
            enabled=True,
            acceptor_host="127.0.0.1",
            acceptor_port=acceptor_port,
            store_id=store_id,
            systems=["x86_64-linux"],
            nix_bin=nix_bin,
            server_host_key_paths=[builder_priv],
            reconnect_min_delay=0.1,
            reconnect_max_delay=1.0,
        ),
    )
    return settings, builder_local


async def test_reverse_store_registration(tmp_path: Path) -> None:
    """Builder connects to controller via reverse initiator, registers as a store.

    The acceptor pins the builder host key; the builder names no
    controller key. Registration with the expected properties proves
    the pinned handshake.
    """
    builder_store_id = "test-builder"
    builder_priv, builder_pub = _keypair(tmp_path, "builder")

    # Each server's socket in this test's own directory. The default is
    # /run/pynixd, which exists only where the NixOS module runs pynixd,
    # and there it is the live service's.
    ctrl_settings = _controller_settings(tmp_path, builder_pub)

    async with Server(settings=ctrl_settings) as controller:
        if controller.reverse_acceptor is None:
            pytest.fail("Reverse acceptor did not start")
        acceptor_port = controller.reverse_acceptor.get_port()
        log.info("controller_acceptor_listening", port=acceptor_port)

        builder_settings, builder_local = _builder_settings(tmp_path, acceptor_port, builder_priv, builder_store_id)

        builder = Server(
            stores={StoreId("local"): builder_local},
            settings=builder_settings,
        )
        try:
            async with builder:
                store_id = StoreId(builder_store_id)
                await _wait_for_builder(controller, builder_store_id)

                store = controller.stores[store_id]
                assert store.store_id == store_id
                assert isinstance(store, DaemonStore)
                assert store.systems == {"x86_64-linux"}

        finally:
            rmtree_robust(STORE_PREFIX / builder_store_id)


async def test_the_acceptor_reads_no_ssh_config_of_the_user(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A `Host` pattern in the service user's `~/.ssh/config` failed the acceptor's start."""
    home = tmp_path / "home"
    (home / ".ssh").mkdir(parents=True)
    (home / ".ssh" / "config").write_text("Host 192.0.2.1\n  UpdateHostKeys no\n\nHost *\n  TCPKeepAlive yes\n")
    monkeypatch.setenv("HOME", str(home))
    _builder_priv, builder_pub = _keypair(tmp_path, "builder")
    async with Server(settings=_controller_settings(tmp_path, builder_pub)) as controller:
        assert controller.reverse_acceptor is not None


async def test_reverse_wrong_builder_key_registers_nothing(tmp_path: Path) -> None:
    """A builder key the acceptor did not pin never registers. Issue #75."""
    builder_store_id = "test-rogue-builder"
    _builder_priv, builder_pub = _keypair(tmp_path, "builder")
    rogue_priv, _rogue_pub = _keypair(tmp_path, "rogue")

    ctrl_settings = _controller_settings(tmp_path, builder_pub)

    async with Server(settings=ctrl_settings) as controller:
        if controller.reverse_acceptor is None:
            pytest.fail("Reverse acceptor did not start")
        acceptor_port = controller.reverse_acceptor.get_port()

        builder_settings, builder_local = _builder_settings(tmp_path, acceptor_port, rogue_priv, builder_store_id)

        builder = Server(
            stores={StoreId("local"): builder_local},
            settings=builder_settings,
        )
        try:
            async with builder:
                for _ in range(20):
                    if StoreId(builder_store_id) in controller.stores:
                        pytest.fail("Rogue builder registered with an unpinned key")
                    await anyio.sleep(0.1)
        finally:
            rmtree_robust(STORE_PREFIX / builder_store_id)


_DELEGATED_EXPR = """derivation {
  name = "pynixd-delegation-probe"; system = builtins.currentSystem; builder = "/bin/sh";
  args = [ "-c" "echo delegated > $out" ];
}
"""
"""A trivial build the test routes to the reverse builder.

Not of nixpkgs: the client then adds the thousands of `.drv` files of its `stdenv` first."""

_CONTROLLER_STORE = STORE_PREFIX / "delegation-controller"


def _controller_without_local_builds(tmp_path: Path, builder_pub: Path) -> tuple[PynixdSettings, LocalEngineStore]:
    """Controller settings plus a local store that builds nothing.

    An empty feature matrix fails every `supports_derivation`, so the
    scheduler can never assign the local store: with a compatible reverse
    builder registered the build must delegate, and without one it must fail
    instead of hanging. That exclusivity is what proves delegation below.

    The store lives under `STORE_PREFIX`, not `tmp_path`: the managed daemon
    socket nests deep under the store, and the test name in `tmp_path` already
    spends most of the 107-byte Unix socket budget.
    """
    rmtree_robust(_CONTROLLER_STORE)
    local = LocalEngineStore(
        make_test_spec(store_id="local", store_path=_CONTROLLER_STORE, no_probe=True, feature_matrix={}),
    )
    return _controller_settings(tmp_path, builder_pub), local


_REGISTER_SECONDS = 60
"""A builder registers after its proof build (`ReverseStore.prove_serves`). With 16 tests at once in a krun guest,
that build ran past 5 s (2026-12-20): the bound is for a builder that never registers, not a slow one."""


async def _wait_for_builder(controller: Server, builder_store_id: str) -> None:
    """Polled: `Server` signals no added store."""
    store_id = StoreId(builder_store_id)
    with anyio.move_on_after(_REGISTER_SECONDS):
        while store_id not in controller.stores:
            await anyio.sleep(0.1)
        return
    pytest.fail(f"Builder did not register within {_REGISTER_SECONDS} seconds")


async def test_delegated_build_runs_on_the_builder(tmp_path: Path) -> None:
    """A build the controller cannot take runs on the reverse builder. Issue #79."""
    builder_store_id = "delegation-builder"
    builder_priv, builder_pub = _keypair(tmp_path, "builder")
    ctrl_settings, ctrl_local = _controller_without_local_builds(tmp_path, builder_pub)

    async with Server(
        stores={StoreId("local"): ctrl_local},
        settings=ctrl_settings,
    ) as controller:
        if controller.reverse_acceptor is None:
            pytest.fail("Reverse acceptor did not start")
        acceptor_port = controller.reverse_acceptor.get_port()

        builder_settings, builder_local = _builder_settings(tmp_path, acceptor_port, builder_priv, builder_store_id)
        builder = Server(
            stores={StoreId("local"): builder_local},
            settings=builder_settings,
        )
        try:
            async with builder:
                await _wait_for_builder(controller, builder_store_id)

                expr_path = tmp_path / "delegated.nix"
                expr_path.write_text(_DELEGATED_EXPR)  # noqa: ASYNC240 -- test setup
                uri = f"unix://{ctrl_settings.unix_path}?root={_CONTROLLER_STORE}"

                rc, stdout, stderr, _both = await run_subproc(
                    [
                        str(CLIENT_BIN),
                        "build",
                        "--file",
                        str(expr_path),
                        "--store",
                        uri,
                        "--no-link",
                        "--print-out-paths",
                        "--print-build-logs",
                        "--impure",
                    ],
                )
                assert rc == 0, stderr
                assert "/nix/store/" in stdout
                # The controller-local store supports no system, so no local
                # build was possible: the builder is the only store that could
                # have answered, and it says so on the client log.
                assert re.search(rf"pynixd: building \S+ on {re.escape(builder_store_id)}\n", stderr), stderr

                # The builder's own pynixd streams its host's samples, disk
                # included, with nothing else deployed. nixidae/nixidae#1016.
                reverse = controller.stores[StoreId(builder_store_id)]
                assert isinstance(reverse, DaemonStore)
                with anyio.fail_after(10):
                    while reverse.monitor is None or reverse.monitor.health.disk is None:
                        await anyio.sleep(0.1)
                assert reverse.monitor.health.meminfo is not None
        finally:
            rmtree_robust(STORE_PREFIX / builder_store_id)
            rmtree_robust(STORE_PREFIX / "delegation-controller")


_LABEL = "reverse-builder-label"

_LABELLED_EXPR = f"""with import <nixpkgs> {{}}; runCommand "pynixd-label-probe" {{
  requiredSystemFeatures = [ "{_LABEL}" ];
}} "echo labelled > $out"
"""


async def test_a_builder_builds_what_requires_a_label_it_registered_with(tmp_path: Path) -> None:
    """The builder's nix.conf does not name the label. nixidae/nixidae#2320."""
    builder_store_id = "labelled-builder"
    builder_priv, builder_pub = _keypair(tmp_path, "builder")
    ctrl_settings, ctrl_local = _controller_without_local_builds(tmp_path, builder_pub)
    async with Server(stores={StoreId("local"): ctrl_local}, settings=ctrl_settings) as controller:
        assert controller.reverse_acceptor is not None
        port = controller.reverse_acceptor.get_port()
        builder_settings, builder_local = _builder_settings(tmp_path, port, builder_priv, builder_store_id)
        builder_settings.reverse_initiator.system_features = [_LABEL, "kvm"]
        try:
            async with Server(stores={StoreId("local"): builder_local}, settings=builder_settings):
                await _wait_for_builder(controller, builder_store_id)
                expr_path = tmp_path / "labelled.nix"
                expr_path.write_text(_LABELLED_EXPR)  # noqa: ASYNC240 -- test setup
                uri = f"unix://{ctrl_settings.unix_path}?root={_CONTROLLER_STORE}"
                command = [str(CLIENT_BIN), "build", "--file", str(expr_path), "--store", uri, "--no-link", "--impure"]
                rc, _stdout, stderr, _both = await run_subproc(
                    [*command, "--print-out-paths", "--print-build-logs"], expected_retcode=None
                )
                assert rc == 0, stderr
                assert re.search(rf"pynixd: building \S+ on {re.escape(builder_store_id)}\n", stderr), stderr
                assert builder_local.sandbox_builder.registered_labels == {_LABEL}, "kvm is not a label"
        finally:
            rmtree_robust(STORE_PREFIX / builder_store_id)
            rmtree_robust(_CONTROLLER_STORE)


async def test_unbuildable_without_a_builder_fails_fast(tmp_path: Path) -> None:
    """No compatible store is a fast error, never a silent wait. Issue #79."""
    _builder_priv, builder_pub = _keypair(tmp_path, "builder")
    ctrl_settings, ctrl_local = _controller_without_local_builds(tmp_path, builder_pub)

    async with Server(
        stores={StoreId("local"): ctrl_local},
        settings=ctrl_settings,
    ):
        expr_path = tmp_path / "undelegated.nix"
        expr_path.write_text(_DELEGATED_EXPR)  # noqa: ASYNC240 -- test setup
        uri = f"unix://{ctrl_settings.unix_path}?root={_CONTROLLER_STORE}"

        try:
            started = time.monotonic()
            rc, _stdout, _stderr, _both = await run_subproc(
                [
                    str(CLIENT_BIN),
                    "build",
                    "--file",
                    str(expr_path),
                    "--store",
                    uri,
                    "--no-link",
                    "--print-out-paths",
                    "--impure",
                ],
                expected_retcode=None,
            )
            assert rc != 0
            assert time.monotonic() - started < 90.0
        finally:
            rmtree_robust(STORE_PREFIX / "delegation-controller")


async def test_builder_with_no_serve_path_registers_nothing(tmp_path: Path) -> None:
    """A builder that cannot serve never joins the scheduler. Issue #80."""
    builder_store_id = "unserving-builder"
    builder_priv, builder_pub = _keypair(tmp_path, "builder")
    ctrl_settings, ctrl_local = _controller_without_local_builds(tmp_path, builder_pub)

    async with Server(
        stores={StoreId("local"): ctrl_local},
        settings=ctrl_settings,
    ) as controller:
        if controller.reverse_acceptor is None:
            pytest.fail("Reverse acceptor did not start")
        acceptor_port = controller.reverse_acceptor.get_port()

        builder_settings, builder_local = _builder_settings(
            tmp_path,
            acceptor_port,
            builder_priv,
            builder_store_id,
            nix_bin="/nonexistent/pynixd-probe",
        )
        builder = Server(
            stores={StoreId("local"): builder_local},
            settings=builder_settings,
        )
        try:
            async with builder:
                # The builder redials about every second; every attempt must
                # refuse at the probe, so three seconds of dials prove refusal.
                await anyio.sleep(3.0)
                if StoreId(builder_store_id) in controller.stores:
                    pytest.fail("Builder with no serve path registered")
        finally:
            rmtree_robust(STORE_PREFIX / builder_store_id)
            rmtree_robust(STORE_PREFIX / "delegation-controller")


_REVERSE_FEATURES = ("recursive-nix", "ca-derivations")
"""What the reverse builder offers, and the controller cannot build."""


@contextlib.asynccontextmanager
async def _reverse_pair(tmp_path: Path, builder_store_id: str) -> AsyncIterator[tuple[str, Path]]:
    """A controller that builds nothing and a reverse builder with recursive Nix: the controller's URL and root."""
    builder_priv, builder_pub = _keypair(tmp_path, "builder")
    ctrl_settings, ctrl_local = _controller_without_local_builds(tmp_path, builder_pub)
    async with Server(stores={StoreId("local"): ctrl_local}, settings=ctrl_settings) as controller:
        if controller.reverse_acceptor is None:
            pytest.fail("Reverse acceptor did not start")
        builder_settings, _plain = _builder_settings(
            tmp_path, controller.reverse_acceptor.get_port(), builder_priv, builder_store_id
        )
        if builder_settings.reverse_initiator is None:
            pytest.fail("the builder's settings hold no reverse initiator")
        builder_settings.reverse_initiator.system_features = list(_REVERSE_FEATURES)
        builder_local = LocalEngineStore(
            make_test_spec(
                store_id="local",
                store_path=STORE_PREFIX / builder_store_id,
                no_probe=True,
                nix_config=for_test_store(substituters=(), experimental_features=_REVERSE_FEATURES),
            )
        )
        try:
            async with Server(stores={StoreId("local"): builder_local}, settings=builder_settings):
                await _wait_for_builder(controller, builder_store_id)
                yield f"unix://{ctrl_settings.unix_path}?root={_CONTROLLER_STORE}", _CONTROLLER_STORE
        finally:
            rmtree_robust(STORE_PREFIX / builder_store_id)
            rmtree_robust(_CONTROLLER_STORE)


async def _build(uri: str, expr: str) -> str:
    command = [str(NIX_BIN), "--extra-experimental-features", "ca-derivations", "build", "--store", uri]
    rc, stdout, stderr, _both = await run_subproc(
        [*command, "--no-link", "--print-out-paths", "--impure", "--expr", expr], expected_retcode=None
    )
    assert rc == 0, stderr
    return stdout.strip()


async def test_planners_at_once_on_a_reverse_builder_reach_the_controller_whole(tmp_path: Path) -> None:
    """Planners on a reverse builder: each adds a chain of `.drv` files the controller pulls back
    (`tests/_conftest/planner.py`)."""
    nix = str(Path(*Path(NIX_BIN).resolve().parts[:4]))
    async with _reverse_pair(tmp_path, "planner-builder") as (uri, _root):
        await run_subproc([str(NIX_BIN), "copy", "--no-check-sigs", "--to", uri, nix])
        closures: dict[str, list[str]] = {}

        async def plan(name: str) -> None:
            out = await _build(uri, planner.expression(name, nix))
            _rc, stdout, _err, _both = await run_subproc(
                [str(NIX_BIN.with_name("nix-store")), "--query", "--requisites", "--store", uri, out]
            )
            closures[name] = stdout.split()

        async with anyio.create_task_group() as tg:
            for i in range(planner.PLANNERS):
                tg.start_soon(plan, f"reverse-plan{i}")
    assert len(closures) == planner.PLANNERS
    for name, closure in sorted(closures.items()):
        chain = [path for path in closure if f"-{name}-" in path and path.endswith(".drv")]
        assert len(chain) == planner.LENGTH, (name, len(chain))


@pytest.mark.parametrize("shape", list(Shape))
async def test_a_reverse_builder_builds_each_shape_of_derivation(shape: Shape, tmp_path: Path) -> None:
    async with _reverse_pair(tmp_path, f"shape-builder-{shape}") as (uri, root):
        out = await _build(uri, expression(shape, f"reverse-{shape}-{tmp_path.name}"))
        text = (root / out.lstrip("/")).read_text()  # noqa: ASYNC240 -- the test reads its own store
    assert said(shape) in text, (shape, text)


def _stages(tag: str, *, refer: bool) -> str:
    """Stage A, which only stage B reads, and stage B; B names A in its output when *refer*."""
    copy = "echo ${a} > $out" if refer else "read -r x < ${a}; echo $x > $out"
    return f"""let
      run = name: script: derivation {{
        inherit name; system = builtins.currentSystem; builder = "/bin/sh"; args = [ "-c" script ];
      }};
      # 1 MiB, with what the shell has built in.
      a = run "deferred-a-{tag}" "x=x; for i in {" ".join(map(str, range(20)))}; do x=$x$x; done; echo $x > $out";
    in {{ inherit a; b = run "deferred-b-{tag}" "{copy}"; }}"""


async def _valid_on(uri: str, path: str) -> bool:
    rc, _out, _err, _both = await run_subproc(
        [str(NIX_BIN), "path-info", "--store", uri, path], expected_retcode=None, verbose=False
    )
    return rc == 0


async def _out_path(uri: str, expr: str, attr: str) -> str:
    rc, stdout, stderr, _both = await run_subproc(
        [str(NIX_BIN), "eval", "--raw", "--store", uri, "--impure", "--expr", f"({expr}).{attr}.outPath"],
        expected_retcode=None,
    )
    assert rc == 0, stderr
    return stdout.strip()


async def test_an_output_only_the_next_build_on_the_builder_reads_stays_there(tmp_path: Path) -> None:
    """``docs/design/deferred-outputs.md``, test 1: the client asks for B alone; A never reaches the controller."""
    async with _reverse_pair(tmp_path, "deferred-builder") as (uri, _root):
        expr = _stages("alone", refer=False)
        b = await _build(uri, f"({expr}).b")
        a = await _out_path(uri, expr, "a")

        assert await _valid_on(uri, b)
        assert not await _valid_on(uri, a), "A crossed the link though only B, on the builder, reads it"


async def test_an_output_the_pulled_output_refers_to_comes_too(tmp_path: Path) -> None:
    """Test 1, second half: B's output names A, so the closure of what the client gets holds A."""
    async with _reverse_pair(tmp_path, "deferred-ref-builder") as (uri, _root):
        expr = _stages("ref", refer=True)
        b = await _build(uri, f"({expr}).b")
        a = await _out_path(uri, expr, "a")

        assert await _valid_on(uri, b)
        assert await _valid_on(uri, a)


async def test_an_output_the_client_asks_for_is_pulled(tmp_path: Path) -> None:
    """Test 2: the client asks for A and B; A is a root goal's output, so it comes here."""
    async with _reverse_pair(tmp_path, "deferred-both-builder") as (uri, _root):
        expr = _stages("both", refer=False)
        rc, _out, stderr, _both = await run_subproc(
            [
                str(NIX_BIN),
                "build",
                "--store",
                uri,
                "--no-link",
                "--impure",
                "--expr",
                expr,
                "a",
                "b",
            ],
            expected_retcode=None,
        )
        assert rc == 0, stderr
        a = await _out_path(uri, expr, "a")
        b = await _out_path(uri, expr, "b")

        assert await _valid_on(uri, a)
        assert await _valid_on(uri, b)


@contextlib.asynccontextmanager
async def _one_builder(
    tmp_path: Path, controller: Server, priv: Path, store_id: str, feature: str
) -> AsyncIterator[LocalEngineStore]:
    """A reverse builder that alone offers *feature*, for as long as this lasts. Its store goes with it."""
    assert controller.reverse_acceptor is not None
    settings, local = _builder_settings(tmp_path, controller.reverse_acceptor.get_port(), priv, store_id)
    settings.unix_path = tmp_path / f"{store_id}.sock"
    assert settings.reverse_initiator is not None
    settings.reverse_initiator.system_features = [feature]
    try:
        async with Server(stores={StoreId("local"): local}, settings=settings):
            await _wait_for_builder(controller, store_id)
            yield local
    finally:
        rmtree_robust(STORE_PREFIX / store_id)


async def test_an_output_that_another_builder_needs_goes_straight_to_it(tmp_path: Path) -> None:
    """Test 3: A refers to a source that the controller holds. B's builder gets both, and the controller never holds A."""
    priv, pub = _keypair(tmp_path, "builder")
    settings, local = _controller_without_local_builds(tmp_path, pub)
    uri = f"unix://{settings.unix_path}?root={_CONTROLLER_STORE}"
    expr = """rec {
      run = name: feature: script: derivation {
        inherit name; system = builtins.currentSystem; builder = "/bin/sh"; args = [ "-c" script ];
        requiredSystemFeatures = [ feature ];
      };
      source = builtins.toFile "straight-source" "from the controller";
      a = run "straight-a" "stage-a" "echo ${source} > $out";
      b = run "straight-b" "stage-b" "read -r s < ${a}; read -r x < $s || true; echo $x > $out";
    }"""
    try:
        async with (
            Server(stores={StoreId("local"): local}, settings=settings) as controller,
            _one_builder(tmp_path, controller, priv, "straight-builder-a", "stage-a"),
            _one_builder(tmp_path, controller, priv, "straight-builder-b", "stage-b") as second,
        ):
            b = await _build(uri, f"({expr}).b")
            a = await _out_path(uri, expr, "a")

            assert await second.is_valid_path(StorePath(a))
            assert not await _valid_on(uri, a), "A came through the controller's store"
            assert await _valid_on(uri, b)
            rc, text, stderr, _both = await run_subproc(
                [str(NIX_BIN), "store", "cat", "--store", uri, b], expected_retcode=None
            )
            assert (rc, text.strip()) == (0, "from the controller"), stderr
    finally:
        rmtree_robust(_CONTROLLER_STORE)


@pytest.mark.allows(
    Invariant.DIRTY_CONNECTION, reason="the attempt that lost its input is cut while it roots the others on B's builder"
)
async def test_an_output_that_goes_with_its_builder_is_built_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``docs/design/end-notice.md``: A stays on its builder, which goes away as B needs A. The request builds A on another
    builder, and B then gets it."""
    priv, pub = _keypair(tmp_path, "builder")
    settings, local = _controller_without_local_builds(tmp_path, pub)
    uri = f"unix://{settings.unix_path}?root={_CONTROLLER_STORE}"
    expr = """let
      run = name: feature: script: derivation {
        inherit name; system = builtins.currentSystem; builder = "/bin/sh"; args = [ "-c" script ];
        requiredSystemFeatures = [ feature ];
      };
      a = run "lost-a" "stage-a" "x=x; for i in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; do x=$x$x; done; echo $x > $out";
    in run "lost-b" "stage-b" "read -r x < ${a}; echo $x > $out"
    """
    gone = anyio.Event()
    replaced = anyio.Event()
    send_held = RemoteBuild._send_held
    pull_held = Scheduler._pull_held
    asked: list[StoreId] = []

    async def send_after_the_loss(self: RemoteBuild[Any, Any], *args: Any, **kwargs: Any) -> Any:
        gone.set()
        await replaced.wait()
        return await send_held(self, *args, **kwargs)

    async def noted_pull(self: Scheduler, hold: Hold, store_id: StoreId, paths: Collection[StorePath]) -> Any:
        asked.append(store_id)
        return await pull_held(self, hold, store_id, paths)

    monkeypatch.setattr(RemoteBuild, "_send_held", send_after_the_loss)
    monkeypatch.setattr(Scheduler, "_pull_held", noted_pull)
    try:
        async with (
            Server(stores={StoreId("local"): local}, settings=settings) as controller,
            _one_builder(tmp_path, controller, priv, "lost-builder-b", "stage-b"),
            anyio.create_task_group() as tg,
        ):
            built = anyio.Event()

            async def the_first_then_another() -> None:
                async with _one_builder(tmp_path, controller, priv, "lost-builder-1", "stage-a"):
                    ready.set()
                    await gone.wait()
                while StoreId("lost-builder-1") in controller.stores:
                    await anyio.sleep(0.05)  # `Server` signals no removed store
                async with _one_builder(tmp_path, controller, priv, "lost-builder-2", "stage-a"):
                    replaced.set()
                    await built.wait()

            ready = anyio.Event()
            tg.start_soon(the_first_then_another)
            await ready.wait()
            rc, stdout, stderr, _both = await run_subproc(
                [str(NIX_BIN), "build", "--store", uri, "--no-link", "--print-out-paths", "--impure", "--expr", expr],
                expected_retcode=None,
            )
            assert rc == 0, stderr
            assert "lost-builder-1 went away" in stderr
            # The build that failed never got this far: the client reads the second one too.
            assert "on lost-builder-b" in stderr, stderr
            assert await _valid_on(uri, stdout.strip())
            built.set()
    finally:
        rmtree_robust(_CONTROLLER_STORE)
    assert "lost-builder-1" in asked
