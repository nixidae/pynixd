"""Two clients share one build, and the first one's `--timeout` ends it: the second builds it again. nixidae/nixidae#2427."""

from __future__ import annotations

import contextlib
import os
from typing import TYPE_CHECKING

import anyio
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.connection import Connection
from pynixd.serde import BuildResultStatus
from pynixd.store import LocalStore, local_store_for
from pynixd.unix_socket import open_unix_connection
from pynixd.wire import UnixNixReader, UnixNixWriter
from tests._conftest.nix_config import for_test_store
from tests._conftest.reference_daemon import relayed_daemon
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator
    from pathlib import Path

    from pynixd.build_queue import QueuedBuild
    from pynixd.store import Store


WAITS = "read line < /gate; echo $line > $out"
"""It ends when the test lets it, and never by a clock: a process that stood still for 6.6 s let a build of 5 s end
before the time limit of 3 s was looked at."""


@contextlib.contextmanager
def _gate(tmp_path: Path) -> Iterator[int]:
    """A pipe that each build reads one line of, and its end for the test, which keeps a line until a build reads it."""
    os.mkfifo(tmp_path / "gate")
    (tmp_path / "gate").chmod(0o666)
    end = os.open(tmp_path / "gate", os.O_RDWR | os.O_NONBLOCK)
    try:
        yield end
    finally:
        os.close(end)


@contextlib.asynccontextmanager
async def _serve(tmp_path: Path, builds_on: str) -> AsyncIterator[tuple[Server, str, Path]]:
    """A pynixd whose builds run in its own sandbox, or on a builder that is a Nix daemon: its URL and its socket."""
    _, default, _, _ = await run_subproc([NIX_BIN, "config", "show", "sandbox-paths"])
    config = for_test_store(substituters=()).model_copy(
        update={"sandbox_paths": [*default.split(), f"/gate={tmp_path / 'gate'}"]}
    )
    here = make_test_spec(store_id="local", store_path=tmp_path / "local", no_probe=True, nix_config=config)
    socket = tmp_path / "s"
    async with contextlib.AsyncExitStack() as stack:
        stores: dict[StoreId, Store] = {}
        if builds_on == "a Nix daemon":
            there = make_test_spec(
                store_id="builder", store_path=tmp_path / "builder", no_probe=True, nix_config=config
            )
            relay = await stack.enter_async_context(relayed_daemon(there))
            stores[StoreId("builder")] = LocalStore(relay)
            here = here.model_copy(update={"feature_matrix": {}})
        stores[StoreId("local")] = local_store_for(here)
        server = Server(stores=stores, unix_path=socket, ssh_port=None, http_port=None)
        yield await stack.enter_async_context(server), f"unix://{socket}?root={tmp_path / 'local'}", socket


async def _shared_by(server: Server, clients: int) -> QueuedBuild:
    assert server.scheduler is not None
    with anyio.fail_after(30):
        while True:
            for build in server.scheduler.queue.queue:
                if build.started_at is not None and len(build.holders) + build.standalone == clients:
                    return build
            await anyio.sleep(0.02)  # the queue sends no event for a client that joins


@pytest.mark.parametrize(
    ("second", "builds_on"),
    [("nix build", "pynixd"), ("nix build", "a Nix daemon"), ("BuildDerivation", "pynixd")],
)
async def test_the_second_client_builds_again_after_the_first_ones_timeout(
    tmp_path: Path, second: str, builds_on: str
) -> None:
    """A Nix daemon writes the seconds in colour."""
    expr = (
        'derivation { name = "shared"; system = builtins.currentSystem; builder = "/bin/sh"; '
        f'args = [ "-c" "{WAITS}" ]; }}'
    )
    ended: dict[str, tuple[int | None, str]] = {}

    async def nix_build(name: str, url: str, *options: str) -> None:
        nix = [NIX_BIN, "build", "--impure", "--no-link", "--store", url, "--expr", expr]
        code, _, _, both = await run_subproc([*nix, *options], expected_retcode=None)
        ended[name] = (code, both)

    async def build_derivation(socket: Path, build: QueuedBuild) -> None:
        link = await open_unix_connection(socket)
        conn = Connection(UnixNixReader(link, identifier="t"), UnixNixWriter(link, identifier="t"), "t")
        await conn.connect()
        try:
            result = (await conn.call(build.request)).result
        finally:
            await conn.close()
        ended["second"] = (0 if result.status == BuildResultStatus.BUILT else 1, str(result.error_msg))

    with _gate(tmp_path) as gate, anyio.fail_after(60):
        async with _serve(tmp_path, builds_on) as (server, url, socket), anyio.create_task_group() as tg:

            async def first() -> None:
                await nix_build("first", url, "--timeout", "3")
                os.write(gate, b"made\n")

            tg.start_soon(first)
            build = await _shared_by(server, 1)
            if second == "nix build":
                tg.start_soon(nix_build, "second", url)
            else:
                tg.start_soon(build_derivation, socket, build)
            assert await _shared_by(server, 2) is build
    code, said = ended["first"]
    assert code != 0
    assert "timed out after" in said
    assert ended["second"][0] == 0, ended["second"][1]
