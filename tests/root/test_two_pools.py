"""Two stores with a pool of build users each, and the same users in both: a build in one leaves the other's alone.

A pool's lock is a file in the store's state directory (``pynixd_store/builder/users.py``). Two containers on one
machine have two pools, so both take the first user of the group. Here both stores are in one pid namespace, as for a
pod with ``hostPID`` and every container below it.
"""

from __future__ import annotations

import contextlib
import os
from typing import TYPE_CHECKING

import anyio
import pytest

from nix_daemon_protocol.store_dir import real_store_dir, set_real_store_dir, set_store_dir, store_dir
from tests._conftest.helpers import rmtree_robust
from tests._conftest.nix_config import for_test_store
from tests._conftest.reference_daemon import Side, serve
from tests.conftest import NIX_BIN, make_test_spec, run_subproc
from tests.root._own import GROUP, IDS_PER_BUILD, ROOT, START_ID

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator
    from pathlib import Path

HERE = ROOT / "two-pools"

pytestmark = pytest.mark.skipif(os.geteuid() != 0, reason="build users need root")


@pytest.fixture(autouse=True)
def _keep_store_dirs() -> Iterator[None]:
    """A server sets the process's store directories (`instance.py:113`); the session's server needs its own back."""
    saved, saved_real = store_dir(), real_store_dir()
    yield
    set_store_dir(saved)
    set_real_store_dir(saved_real)


@contextlib.asynccontextmanager
async def _serve(tmp_path: Path, side: Side, *, auto: bool = False) -> AsyncIterator[tuple[list[str], dict[str, str]]]:
    base = HERE / side.name
    nix_config = for_test_store(substituters=())
    nix_config.build_users_group = GROUP
    nix_config.sandbox = "false"
    if auto:
        nix_config.auto_allocate_uids = True
        nix_config.start_id = START_ID
        nix_config.id_count = IDS_PER_BUILD
        nix_config.experimental_features = [*(nix_config.experimental_features or []), "auto-allocate-uids"]
    spec = make_test_spec(
        store_id="local",
        store_path=base,
        no_probe=True,
        nix_config=nix_config,
        store_dir=base / "store",
        state_dir=base / "var/nix",
        log_dir=base / "var/log/nix",
    )
    env = {
        "NIX_STORE_DIR": str(base / "store"),
        "NIX_STATE_DIR": str(base / "client"),
        "NIX_LOG_DIR": str(base / "var/log/nix"),
    }
    socket = tmp_path / f"{side.name}.sock"
    async with serve(side, spec, socket):
        yield [str(NIX_BIN), "build", "--store", f"unix://{socket}", "--impure", "--no-link", "--expr"], env


def _drv(name: str, script: str) -> str:
    return (
        f'derivation {{ name = "{name}"; system = builtins.currentSystem; builder = "/bin/sh"; '
        f"args = [ (builtins.toFile \"{name}.sh\" ''\n{script}\n'') ]; }}"
    )


@pytest.mark.parametrize("auto", [False, True], ids=["same-users", "automatic-uids"])
async def test_a_build_leaves_the_builds_of_another_pool_alone(tmp_path: Path, auto: bool) -> None:
    rmtree_robust(HERE)
    HERE.mkdir(parents=True)
    # The builder writes here as a build user.
    shared = HERE / "shared"
    shared.mkdir()
    shared.chmod(0o777)
    uids, go = shared / "uids", shared / "go"
    os.mkfifo(go, 0o666)
    go.chmod(0o666)
    uids.touch()
    uids.chmod(0o666)
    who = f"while read k v rest; do [ $k = Uid: ] && echo $v >> {uids}; done < /proc/self/status"
    ended: list[tuple[int, str]] = []

    async def first(build: list[str], env: dict[str, str]) -> None:
        # The read ends when the test opens the pipe.
        script = f"{who}\nread x < {go}\necho $x > $out"
        rc, _out, err, _both = await run_subproc(
            [*build, _drv("first", script)], env=env, nix_config={"substituters": ""}, expected_retcode=None
        )
        ended.append((rc, err))

    async with (
        _serve(tmp_path, Side.daemon) as (there, there_env),
        _serve(tmp_path, Side.pynixd, auto=auto) as (here, here_env),
        anyio.create_task_group() as tg,
    ):
        tg.start_soon(first, there, there_env)
        with anyio.fail_after(60):
            while not uids.read_text().strip():
                await anyio.sleep(0.05)  # a build says nothing to its caller while it runs
        await run_subproc([*here, _drv("second", f"{who}\necho > $out")], env=here_env, nix_config={"substituters": ""})
        used = uids.read_text().split()
        # Only a builder that still reads lets this open succeed.
        with contextlib.suppress(OSError):
            fd = os.open(go, os.O_WRONLY | os.O_NONBLOCK)
            os.write(fd, b"done\n")
            os.close(fd)
    assert ended[0][0] == 0, (used, ended[0][1])
