"""Two versions of a tree and a pynixd for each end, for the tests of delta transfer (``docs/design/delta-transfer.md``)."""

from __future__ import annotations

import contextlib
import shutil
from typing import TYPE_CHECKING

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.config import ExternalUnixStoreSpec, ScheduleMode
from pynixd.store import ExternalUnixStore, local_store_for
from pynixd.store.engine_store import EngineStore
from pynixd_store.nar_fs import dump_path
from tests._conftest.nix_config import for_test_store
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

SAME = b"the same in both versions\n" * 400
CHANGED = (b"the first version\n" * 300, b"the second version, longer\n" * 300)
NEW = b"only in the second version\n" * 200
SCRIPT = b"#!/bin/sh\necho run\n"


def version(base: Path, number: int) -> Path:
    """A tree whose second version changes one file and adds one, held twice, beside unchanged ones."""
    tree = base / f"tree-{number}"
    (tree / "sub").mkdir(parents=True)
    (tree / "same").write_bytes(SAME)
    (tree / "sub" / "same-again").write_bytes(SAME)
    (tree / "changed").write_bytes(CHANGED[number - 1])
    script = tree / "run"
    script.write_bytes(SCRIPT)
    script.chmod(0o755)
    (tree / "link").symlink_to("same")
    if number == 2:
        (tree / "new").write_bytes(NEW)
        (tree / "sub" / "new-again").write_bytes(NEW)
    return tree


def renamed(tree: Path, name: str) -> Path:
    """*tree* copied under *name*: another store path with the same files."""
    copy = tree.parent / name
    shutil.copytree(tree, copy, symlinks=True)
    return copy


async def add(root: Path, tree: Path) -> str:
    """*tree* added to the plain local store at *root*, before pynixd opens it."""
    _rc, out, _err, _both = await run_subproc([NIX_BIN, "store", "add", "--store", root, tree])
    return out.strip()


async def copy(base: Path, sending: Path, receiving: Path, path: str) -> None:
    """``nix copy`` of *path* between the pynixds of stores ``base/a`` and ``base/b``: the NAR route."""
    await run_subproc(
        [
            NIX_BIN,
            "copy",
            "--no-check-sigs",
            "--from",
            f"unix://{sending}?root={base / 'a'}",
            "--to",
            f"unix://{receiving}?root={base / 'b'}",
            path,
        ]
    )


@contextlib.asynccontextmanager
async def pynixd(
    base: Path, name: str, *, optimise: bool, trusted: bool = True, mode: ScheduleMode = ScheduleMode.auto
) -> AsyncIterator[tuple[EngineStore, Path]]:
    """A pynixd serving a store at ``base/name``, and its socket."""
    root = base / name
    config = for_test_store(substituters=()).model_copy(
        update={"auto_optimise_store": optimise, "trusted_users": ["*"] if trusted else ["root"]}
    )
    store = local_store_for(make_test_spec(store_id="local", store_path=root, no_probe=True, nix_config=config))
    if not isinstance(store, EngineStore):
        raise TypeError(f"a test store is an engine store, not {type(store).__name__}")
    socket = base / f"{name}.sock"
    async with Server(
        stores={StoreId("local"): store}, unix_path=socket, ssh_port=None, http_port=None, schedule_mode=mode
    ):
        yield store, socket


@contextlib.asynccontextmanager
async def client(socket: Path, root: Path) -> AsyncIterator[ExternalUnixStore]:
    """pynixd's daemon client of the store at *socket*, connected once so that it knows the features named."""
    spec = ExternalUnixStoreSpec(store_id=StoreId("peer"), socket_path=socket, store_path=root)
    async with ExternalUnixStore(spec) as peer:
        async with peer.transfer_conn():
            pass
        yield peer


def nar(root: Path, path: str) -> bytes:
    """The NAR of *path*'s files in the store at *root*."""
    return b"".join(dump_path(root / path.removeprefix("/")))
