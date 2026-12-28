"""A build lives while a request claims it, and a client that left gets nothing more of it. nixidae/security#108.

A request can end while a build that it joined goes on for somebody else: another part of it failed. Its client is still
connected, and the next bytes on that connection belong to its next operation. A client can also go away in the middle
of a build's log, and then nobody wants the build.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import anyio
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.config import ScheduleMode
from pynixd.serde import (
    BasicDerivation,
    BuildDerivationRequest,
    BuildMode,
    BuildPathsWithResultsRequest,
    BuildResultStatus,
    DerivationOutput,
    DerivedPath,
)
from pynixd.store import local_store_for
from pynixd.wire import UnixNixReader
from pynixd_store.store_path import StorePath
from tests._conftest.client_options import set_options
from tests._conftest.import_lab import client
from tests._conftest.nix_config import for_test_store
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from pathlib import Path

    from pynixd.build_queue import QueuedBuild
    from pynixd.connection import Connection

SYNC = "/left-sync"
DRVS = f"""
let
  mk = attrs: derivation ({{ system = builtins.currentSystem; builder = "/bin/sh"; }} // attrs);
  shared = mk {{
    name = "shared"; outputs = [ "out" "dev" ];
    args = [ "-c" "echo > {SYNC}/started; read go < {SYNC}/shared; echo a line; echo another; echo o > $out; echo d > $dev" ];
  }};
  needsOut = mk {{ name = "needs-out"; args = [ "-c" "read x < ${{shared}}; echo $x > $out" ]; }};
  needsDev = mk {{ name = "needs-dev"; args = [ "-c" "read x < ${{shared.dev}}; echo $x > $out" ]; }};
  bad = mk {{ name = "bad"; args = [ "-c" "read go < {SYNC}/bad; exit 1" ]; }};
in "${{bad.drvPath}} ${{shared.drvPath}} ${{needsOut.drvPath}} ${{needsDev.drvPath}}"
"""
SOON = 30.0
"""Long for something that is due now, on a busy host. Without the fix there is no end."""


def _server(root: Path, socket: Path, mode: ScheduleMode) -> Server:
    spec = make_test_spec(store_id="local", store_path=root, no_probe=True, nix_config=for_test_store(substituters=()))
    return Server(
        stores={StoreId("local"): local_store_for(spec)},
        unix_path=socket,
        ssh_port=None,
        http_port=None,
        schedule_mode=mode,
    )


async def _the_build(server: Server, drv: str) -> QueuedBuild:
    with anyio.fail_after(SOON):
        while True:
            for build in server.ctx.scheduler.queue.by_id.values() if server.ctx.scheduler else ():
                if str(build.request.drv_path) == drv:
                    return build
            await anyio.sleep(0.01)


@pytest.mark.parametrize(
    ("asks", "subscriptions"),
    [
        pytest.param(["bad!*", "needs-out!*"], 1, id="an input"),
        pytest.param(["bad!*", "shared!*", "needs-out!*"], 2, id="a root and an input"),
        pytest.param(["bad!*", "shared!out", "needs-dev!*"], 2, id="two outputs of one build"),
    ],
)
async def test_a_failed_request_gets_nothing_of_a_build_that_goes_on(
    tmp_path: Path, asks: list[str], subscriptions: int
) -> None:
    sync, root, socket = tmp_path / "sync", tmp_path / "store", tmp_path / "pynixd.sock"
    await anyio.Path(sync).mkdir()
    for name in ("started", "shared", "bad"):
        os.mkfifo(sync / name)
    url = f"unix://{socket}?root={root}"
    # Open until the builds end: a FIFO that nobody holds open loses what was written to it.
    started = os.open(sync / "started", os.O_RDONLY | os.O_NONBLOCK)
    go_shared, go_bad = (os.open(sync / name, os.O_RDWR) for name in ("shared", "bad"))
    try:
        async with _server(root, socket, ScheduleMode.auto) as server, anyio.create_task_group() as tg:
            _rc, out, _err, _both = await run_subproc(
                [NIX_BIN, "eval", "--store", url, "--impure", "--raw", "--expr", DRVS]
            )
            drvs = dict(zip(("bad", "shared", "needs-out", "needs-dev"), out.split(), strict=True))
            other_ended = anyio.Event()

            async def other() -> None:
                realise = [NIX_BIN.with_name("nix-store"), "--store", url, "--realise", drvs["shared"]]
                await run_subproc([*realise, "--option", "extra-sandbox-paths", f"{SYNC}={sync}"])
                other_ended.set()

            tg.start_soon(other)
            with anyio.fail_after(60):
                await anyio.wait_readable(started)
            build = await _the_build(server, drvs["shared"])
            before = set(build.subscribers)

            async def fails_once_it_joined() -> None:
                with anyio.fail_after(60):
                    while sum(n for c, n in build._subscriber_refs.items() if c not in before) < subscriptions:
                        await anyio.sleep(0.01)
                os.write(go_bad, b"\n")

            async with client(socket) as conn:
                # Two jobs or more: `bad` runs beside the shared build, which counts for this client too.
                options = set_options(max_build_jobs=4, overrides={"extra-sandbox-paths": f"{SYNC}={sync}"})
                await conn.call(options, raise_on_error=True)
                paths = [DerivedPath(drvs[ask.split("!")[0]] + "!" + ask.split("!")[1]) for ask in asks]
                tg.start_soon(fails_once_it_joined)
                with anyio.fail_after(60):
                    answer = await conn.call(
                        BuildPathsWithResultsRequest(derived_paths=paths, build_mode=BuildMode.NORMAL)
                    )
                assert BuildResultStatus.PERMANENT_FAILURE in [r.result.status for r in answer.results]
                assert not build.is_done
                assert set(build.subscribers) == before

                os.write(go_shared, b"\n")
                with anyio.fail_after(60):
                    await other_ended.wait()
                assert await _bytes_that_come(conn) == b""
            assert not build.subscribers
    finally:
        for fd in (started, go_shared, go_bad):
            os.close(fd)


async def _bytes_that_come(conn: Connection) -> bytes:
    with anyio.move_on_after(1):
        return await _receive(conn)
    return b""


async def _receive(conn: Connection) -> bytes:
    """Raw bytes: the size of a message is not what these tests ask."""
    assert isinstance(conn.r, UnixNixReader)
    return await conn.r.stream.receive(1 << 20)


async def test_a_client_that_goes_away_in_the_log_ends_its_build(tmp_path: Path) -> None:
    """`BuildDerivation`, as a build hook asks. The write of a log line can fail before the hang-up is seen, or after."""
    root, socket = tmp_path / "store", tmp_path / "pynixd.sock"
    base = "/nix/store/" + "c" * 32 + "-endless"
    line = "0123456789" * 10
    request = BuildDerivationRequest(
        drv_path=StorePath(f"{base}.drv"),
        derivation=BasicDerivation(
            platform="x86_64-linux",
            builder="/bin/sh",
            args=["-c", f"while echo {line}; do :; done"],
            env={"out": base, "name": "endless"},
            outputs={"out": DerivationOutput(path=base)},
        ),
        build_mode=BuildMode.NORMAL,
    )
    async with _server(root, socket, ScheduleMode.scheduler) as server:
        async with client(socket) as conn:
            await conn.send_request(request)
            await conn.w.drain()
            build = await _the_build(server, f"{base}.drv")
            read = 0
            with anyio.fail_after(60):
                while read < 4 << 20:
                    read += len(await _receive(conn))
        with anyio.move_on_after(SOON):
            await build.answer.wait()
        ended = build.is_done
        if not ended and server.ctx.scheduler is not None:
            await server.ctx.scheduler.queue.fail(build.build_id, "the test ends")
    assert ended, "the build runs on, and nobody wants it"
    assert not build.subscribers
