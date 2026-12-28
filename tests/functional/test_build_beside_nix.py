"""A build of pynixd takes the lock that a Nix on the same store takes for it (nixidae/nixidae#2318).

Both build a derivation in ``<drv>.chroot`` and delete what is there first. A derivation that names no output path
gives the two no output path to lock, so each locks ``<drv>.<output>``.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

import anyio
import anyio.to_thread
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.store import Store, local_store_for
from pynixd_store.add import PathLock
from tests._conftest.nix_config import for_test_store
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

FEATURES = ("nix-command", "ca-derivations", "impure-derivations")
FLOATING = '__contentAddressed = true; outputHashMode = "recursive"; outputHashAlgo = "sha256";'
IMPURE = '__impure = true; outputHashMode = "recursive"; outputHashAlgo = "sha256";'
# Each run makes another output, and takes 3 seconds of the clock, so that a second one overlaps it. Not a counted
# loop: on a busy runner one took half a minute. The sandbox's shell has no `sleep`.
RANDOM = (
    "read u < /proc/sys/kernel/random/uuid; read t rest < /proc/uptime; end=$((${t%%.*} + 3)); "
    "while [ ${t%%.*} -lt $end ]; do read t rest < /proc/uptime; done; echo $u > $out"
)


def _drv(name: str, kind: str, body: str) -> str:
    return (
        f'derivation {{ name = "{name}"; system = builtins.currentSystem; builder = "/bin/sh"; {kind} '
        f'args = [ "-c" "{body.replace("$", chr(92) + "$")}" ]; }}'
    )


@asynccontextmanager
async def _serve(tmp_path: Path) -> AsyncIterator[str]:
    root, socket = tmp_path / "store", tmp_path / "pynixd.sock"
    spec = make_test_spec(
        store_id="local",
        store_path=root,
        no_probe=True,
        managed=True,
        nix_config=for_test_store(substituters=(), experimental_features=FEATURES),
        # Nix opens the store beside pynixd, and without a `db.sqlite` it waits for the exclusive lock to make one.
        postgres=None,
    )
    stores: dict[StoreId, Store] = {StoreId("local"): local_store_for(spec)}
    async with Server(stores=stores, unix_path=socket, ssh_port=None, http_port=None):
        yield f"unix://{socket}?root={root}"


async def _nix(url: str, *args: str) -> str:
    features = ("--extra-experimental-features", " ".join(FEATURES))
    _rc, out, _err, _both = await run_subproc([NIX_BIN, *args, "--impure", "--store", url, *features])
    return out.strip()


async def _build(url: str, expr: str) -> str:
    with anyio.fail_after(90):
        return await _nix(url, "build", "--no-link", "--print-out-paths", "--substituters", "", "--expr", expr)


@pytest.mark.parametrize("kind", [FLOATING, IMPURE], ids=["floating", "impure"])
async def test_a_build_waits_for_the_other_ones_lock(tmp_path: Path, kind: str) -> None:
    expr = _drv("beside-lock", kind, "echo built > $out")
    async with _serve(tmp_path) as url:
        drv = tmp_path / "store" / (await _nix(url, "eval", "--raw", "--expr", f"({expr}).drvPath")).removeprefix("/")
        other = PathLock(drv.with_name(f"{drv.name}.out"))
        await anyio.to_thread.run_sync(other.acquire)
        # The build directory of the Nix that holds the lock.
        theirs = drv.with_name(f"{drv.name}.chroot")
        (theirs / "root").mkdir(parents=True)
        built: list[str] = []

        async def build() -> None:
            built.append(await _build(url, expr))

        async with anyio.create_task_group() as tg:
            tg.start_soon(build)
            await anyio.sleep(3)
            assert (theirs / "root").is_dir(), "pynixd deleted the running build of another process"
            assert not built
            other.release(delete=True)
        assert (tmp_path / "store" / built[0].removeprefix("/")).read_text() == "built\n"


async def test_nix_and_pynixd_build_a_floating_derivation_once(tmp_path: Path) -> None:
    """The one that waited takes the output of the other. Two runs would give two paths."""
    expr = _drv("beside-once", FLOATING, RANDOM)
    outputs: dict[str, str] = {}
    async with _serve(tmp_path) as url:

        async def build(name: str, store: str) -> None:
            outputs[name] = await _build(store, expr)

        async with anyio.create_task_group() as tg:
            tg.start_soon(build, "pynixd", url)
            tg.start_soon(build, "nix", f"local?root={tmp_path / 'store'}")
    assert outputs["pynixd"]
    assert outputs["pynixd"] == outputs["nix"]
