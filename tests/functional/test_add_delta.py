"""AddDelta (op 116): a pynixd sends a path as its manifest, and only the files the receiver lacks cross.

``docs/design/delta-transfer.md``, nixidae/nixidae#1976. The receiver names the op only when its store optimises,
so Nix and every other store keep the NAR route.
"""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.config import ExternalUnixStoreSpec
from pynixd.exceptions import BackendError
from pynixd.store import ExternalUnixStore, local_store_for
from pynixd.store.daemon_writes import DaemonWrites
from pynixd.store.engine_store import EngineStore
from pynixd_store.manifest import Outgoing, Scanned
from pynixd_store.nar_fs import dump_path
from pynixd_store.store_path import StorePath
from tests._conftest.nix_config import for_test_store
from tests._conftest.reference_daemon import nix_daemon
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    from nix_daemon_protocol.valid_path_info import ValidPathInfo

SAME = b"the same in both versions\n" * 400
CHANGED = (b"the first version\n" * 300, b"the second version, longer\n" * 300)
NEW = b"only in the second version\n" * 200


def _version(base: Path, number: int) -> Path:
    """A tree whose second version changes one file and adds one, held twice, beside unchanged ones."""
    tree = base / f"tree-{number}"
    (tree / "sub").mkdir(parents=True)
    (tree / "same").write_bytes(SAME)
    (tree / "sub" / "same-again").write_bytes(SAME)
    (tree / "changed").write_bytes(CHANGED[number - 1])
    script = tree / "run"
    script.write_text("#!/bin/sh\necho run\n")
    script.chmod(0o755)
    (tree / "link").symlink_to("same")
    if number == 2:
        (tree / "new").write_bytes(NEW)
        (tree / "sub" / "new-again").write_bytes(NEW)
    return tree


async def _add(root: Path, tree: Path) -> str:
    """*tree* added to the plain local store at *root*: the sender's store, before pynixd opens it."""
    _rc, out, _err, _both = await run_subproc([NIX_BIN, "store", "add", "--store", root, tree])
    return out.strip()


@contextlib.asynccontextmanager
async def _pynixd(
    base: Path, name: str, *, optimise: bool, trusted: bool = True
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
    async with Server(stores={StoreId("local"): store}, unix_path=socket, ssh_port=None, http_port=None):
        yield store, socket


@contextlib.asynccontextmanager
async def _client(socket: Path, root: Path) -> AsyncIterator[ExternalUnixStore]:
    """pynixd's daemon client of the store at *socket*, connected once so that it knows the features named."""
    spec = ExternalUnixStoreSpec(store_id=StoreId("peer"), socket_path=socket, store_path=root)
    async with ExternalUnixStore(spec) as client:
        async with client.transfer_conn():
            pass
        yield client


async def _sent(sender: EngineStore, path: str) -> tuple[ValidPathInfo, Outgoing]:
    info = await sender.engine.query_path_info(path)
    if info is None:
        raise AssertionError(f"the sender lacks {path}")
    return info, await sender.engine.outgoing(path)


def _nar(root: Path, path: str) -> bytes:
    return b"".join(dump_path(root / path.removeprefix("/")))


async def test_only_the_files_the_receiver_lacks_cross(tmp_path: Path) -> None:
    first = await _add(tmp_path / "a", _version(tmp_path, 1))
    second = await _add(tmp_path / "a", _version(tmp_path, 2))
    async with (
        _pynixd(tmp_path, "a", optimise=True) as (sender, sending),
        _pynixd(tmp_path, "b", optimise=True) as (receiver, socket),
        _client(socket, tmp_path / "b") as peer,
    ):
        await run_subproc(
            [
                NIX_BIN,
                "copy",
                "--no-check-sigs",
                "--from",
                f"unix://{sending}?root={tmp_path / 'a'}",
                "--to",
                f"unix://{socket}?root={tmp_path / 'b'}",
                first,
            ]
        )
        assert peer.takes_deltas
        info, outgoing = await _sent(sender, second)
        crossed = await DaemonWrites(peer).add_delta(info, outgoing, dont_check_sigs=True)
        assert crossed == len(CHANGED[1]) + len(NEW)
        assert await receiver.engine.is_valid_path_uncached(second)
    assert _nar(tmp_path / "b", second) == _nar(tmp_path / "a", second)


async def test_a_receiver_with_no_links_takes_every_file(tmp_path: Path) -> None:
    """The negative control: nothing in ``.links`` means every distinct file crosses, once."""
    second = await _add(tmp_path / "a", _version(tmp_path, 2))
    async with (
        _pynixd(tmp_path, "a", optimise=True) as (sender, _socket),
        _pynixd(tmp_path, "b", optimise=True) as (receiver, socket),
        _client(socket, tmp_path / "b") as peer,
    ):
        info, outgoing = await _sent(sender, second)
        crossed = await DaemonWrites(peer).add_delta(info, outgoing, dont_check_sigs=True)
        assert crossed == sum(outgoing.manifest.digests().values())
        assert crossed == len(SAME) + len(CHANGED[1]) + len(NEW) + len(b"#!/bin/sh\necho run\n")
        assert await receiver.engine.is_valid_path_uncached(second)
    assert _nar(tmp_path / "b", second) == _nar(tmp_path / "a", second)


async def test_a_path_the_receiver_holds_takes_no_file(tmp_path: Path) -> None:
    second = await _add(tmp_path / "a", _version(tmp_path, 2))
    async with (
        _pynixd(tmp_path, "a", optimise=True) as (sender, sending),
        _pynixd(tmp_path, "b", optimise=True) as (_receiver, socket),
        _client(socket, tmp_path / "b") as peer,
    ):
        await run_subproc(
            [
                NIX_BIN,
                "copy",
                "--no-check-sigs",
                "--from",
                f"unix://{sending}?root={tmp_path / 'a'}",
                "--to",
                f"unix://{socket}?root={tmp_path / 'b'}",
                second,
            ]
        )
        info, outgoing = await _sent(sender, second)
        assert await DaemonWrites(peer).add_delta(info, outgoing, dont_check_sigs=True) == 0
        # The session goes on: the exchange ended where the next operation starts.
        assert await peer.is_valid_path(StorePath(path=second))


async def test_content_that_does_not_match_its_digest_is_refused(tmp_path: Path) -> None:
    second = await _add(tmp_path / "a", _version(tmp_path, 2))
    async with (
        _pynixd(tmp_path, "a", optimise=True) as (sender, _socket),
        _pynixd(tmp_path, "b", optimise=True) as (receiver, socket),
        _client(socket, tmp_path / "b") as peer,
    ):
        info, outgoing = await _sent(sender, second)
        changed = next(entry.disk for entry in outgoing.scanned if entry.disk.endswith(b"/changed"))
        damaged = (tmp_path / "damaged").resolve()
        damaged.write_bytes(bytes(len(CHANGED[1])))
        scanned = tuple(
            Scanned(entry.item, bytes(damaged), entry.inode) if entry.disk == changed else entry
            for entry in outgoing.scanned
        )
        with pytest.raises(BackendError, match="does not match its digest"):
            await DaemonWrites(peer).add_delta(info, Outgoing(outgoing.manifest, scanned), dont_check_sigs=True)
        assert not await receiver.engine.is_valid_path_uncached(second)


@pytest.mark.parametrize("optimise", [False, True])
async def test_pynixd_names_the_op_only_when_its_store_optimises(tmp_path: Path, optimise: bool) -> None:
    async with (
        _pynixd(tmp_path, "b", optimise=optimise) as (_receiver, socket),
        _client(socket, tmp_path / "b") as peer,
    ):
        assert ("AddDelta" in peer.features) is optimise
        assert peer.takes_deltas is optimise


async def test_nix_daemon_names_no_delta_op(tmp_path: Path) -> None:
    root = tmp_path / "nix"
    spec = make_test_spec(
        store_id="local",
        store_path=root,
        no_probe=True,
        nix_config=for_test_store(substituters=()).model_copy(update={"auto_optimise_store": True}),
    )
    async with nix_daemon(spec) as socket, _client(socket, root) as peer:
        assert "AddDelta" not in peer.features
        assert not peer.takes_deltas


async def test_a_store_that_does_not_optimise_refuses_a_delta_and_closes(tmp_path: Path) -> None:
    """A sender that adds a delta unasked reads the refusal, and the session ends: the manifest was never read."""
    second = await _add(tmp_path / "a", _version(tmp_path, 2))
    async with (
        _pynixd(tmp_path, "a", optimise=True) as (sender, _socket),
        _pynixd(tmp_path, "b", optimise=False) as (receiver, socket),
        _client(socket, tmp_path / "b") as peer,
    ):
        info, outgoing = await _sent(sender, second)
        with pytest.raises(BackendError, match="takes no delta"):
            await DaemonWrites(peer).add_delta(info, outgoing, dont_check_sigs=True)
        assert not await receiver.engine.is_valid_path_uncached(second)


async def test_an_untrusted_client_may_not_add_a_delta(tmp_path: Path) -> None:
    """A ``.links`` name is a file's NAR hash, so a delta could read a file by its hash alone. Administrators only."""
    second = await _add(tmp_path / "a", _version(tmp_path, 2))
    async with (
        _pynixd(tmp_path, "a", optimise=True) as (sender, _socket),
        _pynixd(tmp_path, "b", optimise=True, trusted=False) as (receiver, socket),
        _client(socket, tmp_path / "b") as peer,
    ):
        info, outgoing = await _sent(sender, second)
        with pytest.raises(BackendError, match="requires administrative privileges"):
            await DaemonWrites(peer).add_delta(info, outgoing, dont_check_sigs=True)
        assert not await receiver.engine.is_valid_path_uncached(second)
