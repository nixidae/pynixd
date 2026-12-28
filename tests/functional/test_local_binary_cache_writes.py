"""Writes to a `file://` binary cache, read back by stock Nix. nixidae/nixidae#1841.

Nix is the oracle: `nix copy --from` the directory into an empty store checks every NAR hash and the
signature, and each narinfo is compared with the one `nix copy --to file://` writes for the same path.
"""

from __future__ import annotations

import contextlib
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.drv_output import DrvOutput
from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.realisation import Realisation
from nix_daemon_protocol.signature import Signature
from nix_daemon_protocol.store_path import StorePath
from pynixd import Server
from pynixd.config import LocalBinaryCacheSpec
from pynixd.exceptions import BackendError, CacheFault
from pynixd.store import LocalBinaryCacheStore, Store, local_store_for
from pynixd.store.abilities import WritableStore, require
from pynixd.store.s3_upload import Uploaded
from pynixd.store.served import ServedLocalStore
from pynixd.store.transfer import stream_paths_store_to_store
from pynixd_store.signing import PublicKey, SecretKey, check_signatures
from pynixd_store.source import Pieces
from tests._conftest.nix_config import for_test_store
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from pathlib import Path

_PARENT = (
    'with import <nixpkgs> {}; runCommand "pynixd-file-cache-parent" {} '
    '"echo ${builtins.toFile "pynixd-file-cache-child" "the child of the file cache test"} > $out"'
)

_DIFFERS = frozenset({"URL", "FileHash", "FileSize"})
"""What names the NAR object: pynixd names it by the NAR hash, Nix by the file hash; the xz encoders differ."""


@dataclass
class _Lab:
    tmp: Path
    source: Path
    cache: Path
    key: Path
    public: str
    parent: str
    child: str


async def _nix(*args: str, stdin: bytes | None = None) -> str:
    _rc, stdout, _stderr, _both = await run_subproc([str(NIX_BIN), *args], verbose=False, stdin=stdin)
    return stdout.strip()


@pytest.fixture
async def lab(tmp_path: Path) -> _Lab:
    source = tmp_path / "source"
    source.mkdir()
    parent = await _nix("build", "--impure", "--no-link", "--print-out-paths", "--expr", _PARENT)
    await _nix("copy", "--no-check-sigs", "--to", str(source), parent)
    child = next(
        p for p in (await _nix("path-info", "--store", str(source), "--recursive", parent)).split() if p != parent
    )
    key = tmp_path / "cache.sec"
    key.write_text(await _nix("key", "generate-secret", "--key-name", "file-cache-test"))  # noqa: ASYNC240 -- test setup
    public = await _nix("key", "convert-secret-to-public", stdin=key.read_bytes())
    return _Lab(tmp_path, source, tmp_path / "cache", key, public, parent, child)


@asynccontextmanager
async def _stores(lab: _Lab, *, writes: bool = True) -> AsyncIterator[tuple[ServedLocalStore, LocalBinaryCacheStore]]:
    """The source store and a `file://` cache on *lab*'s directory, started by a server."""
    local = local_store_for(
        make_test_spec(
            store_id="local", store_path=lab.source, no_probe=True, nix_config=for_test_store(substituters=())
        )
    )
    cache = LocalBinaryCacheSpec(path=lab.cache, secret_key=lab.key if writes else None).to_store("files")
    stores: dict[StoreId, Store] = {StoreId("local"): local, StoreId("files"): cache}
    async with Server(stores=stores, unix_path=lab.tmp / "pynixd.sock", ssh_port=None, http_port=None) as server:
        scheduler = server.ctx.scheduler
        assert scheduler is not None
        assert scheduler.stores_opened is not None
        await scheduler.stores_opened.wait()
        yield local, cache


def _fields(text: str) -> dict[str, list[str]]:
    fields: dict[str, list[str]] = {}
    for line in text.splitlines():
        name, _, value = line.partition(": ")
        fields.setdefault(name, []).append(value)
    return fields


async def _copy_back(lab: _Lab, public: str, path: str, target: str = "target") -> tuple[int, str]:
    # The harness sets `require-sigs = false` for every command.
    rc, _out, stderr, _both = await run_subproc(
        [
            str(NIX_BIN),
            "copy",
            "--option",
            "require-sigs",
            "true",
            "--option",
            "trusted-public-keys",
            public,
            "--from",
            f"file://{lab.cache}",
            "--to",
            str(lab.tmp / target),
            path,
        ],
        verbose=False,
        expected_retcode=None,
    )
    return rc, stderr


async def test_nix_copies_what_pynixd_wrote_and_checks_the_signature(lab: _Lab) -> None:
    async with _stores(lab) as (local, cache):
        for path in (lab.child, lab.parent):
            assert await cache.upload(local, StorePath(path)) is Uploaded.UPLOADED
        assert await cache.upload(local, StorePath(lab.parent)) is Uploaded.PRESENT
    assert (lab.cache / "nix-cache-info").read_text() == "StoreDir: /nix/store\n"
    rc, stderr = await _copy_back(lab, lab.public, lab.parent)
    assert rc == 0, stderr
    copied = set((await _nix("path-info", "--store", str(lab.tmp / "target"), "--all")).split())
    assert copied == {lab.parent, lab.child}
    # The control: under another key the copy fails, so the copy above checked the signature.
    other = lab.tmp / "other.sec"
    other.write_text(await _nix("key", "generate-secret", "--key-name", "file-cache-test"))  # noqa: ASYNC240 -- test setup
    public = await _nix("key", "convert-secret-to-public", stdin=other.read_bytes())
    rc, stderr = await _copy_back(lab, public, lab.parent, "control")
    assert rc != 0
    assert "lacks a signature by a trusted key" in stderr


async def test_each_narinfo_matches_what_nix_writes(lab: _Lab) -> None:
    """Every field but the NAR object's name, signature included: both sign with one key."""
    paths = (lab.child, lab.parent)
    async with _stores(lab) as (local, cache):
        for path in paths:
            await cache.upload(local, StorePath(path))
    reference = lab.tmp / "reference"
    await _nix(
        "copy", "--no-check-sigs", "--from", str(lab.source), "--to", f"file://{reference}?secret-key={lab.key}", *paths
    )
    for path in paths:
        name = f"{StorePath(path).hash_part()}.narinfo"
        ours = _fields((lab.cache / name).read_text())
        nixs = _fields((reference / name).read_text())
        assert list(ours) == list(nixs)
        assert {k: v for k, v in ours.items() if k not in _DIFFERS} == {
            k: v for k, v in nixs.items() if k not in _DIFFERS
        }
        assert ours["Compression"] == ["xz"]


async def test_a_transfer_ends_in_the_cache_signed(lab: _Lab) -> None:
    """The copy of a closure lands references first, and the store answers with its own signature."""
    async with _stores(lab) as (local, cache):
        moved = await stream_paths_store_to_store(local, cache, [StorePath(lab.parent)])
        assert moved > 0
        key = SecretKey.from_file(lab.key)
        info = await cache.query_path_info(StorePath(lab.parent))
        assert info is not None
        assert check_signatures(info, {key.name: PublicKey(key.name, key.public_key_bytes)}, cache.store_dir) == 1
        assert await stream_paths_store_to_store(local, cache, [StorePath(lab.parent)]) == 0
    rc, stderr = await _copy_back(lab, lab.public, lab.parent)
    assert rc == 0, stderr


async def test_a_nar_that_fails_its_hash_publishes_nothing(lab: _Lab) -> None:
    """Nix publishes it (`binary-cache-store.cc:320`, Lillecarl/nix#447); pynixd refuses before the narinfo."""
    async with _stores(lab) as (local, cache):
        parent = await local.query_path_info(StorePath(lab.parent))
        child = await local.query_path_info(StorePath(lab.child))
        assert parent is not None
        assert child is not None
        async with contextlib.aclosing(Pieces(local.read_nar(child.path, child.info.nar_size))) as wrong:
            # The child's NAR is the shorter one: it ends before the parent's size.
            with pytest.raises(BackendError, match="the NAR ended"):
                await require(cache, WritableStore).add_to_store(parent, wrong)
        assert not await cache.holds(StorePath(lab.parent))
    assert not (lab.cache / f"{StorePath(lab.parent).hash_part()}.narinfo").exists()
    assert list((lab.cache / "nar").iterdir()) == []


async def _bytes(data: bytes) -> AsyncIterator[bytes]:
    yield data


async def test_a_bad_stream_leaves_the_good_object_alone(lab: _Lab) -> None:
    """The object's name holds the claimed NAR hash; the check refuses before the rename (nixidae/nixidae#1843)."""
    path = StorePath(lab.child)
    async with _stores(lab) as (local, cache):
        assert await cache.upload(local, path) is Uploaded.UPLOADED
        info = await local.query_path_info(path)
        assert info is not None
        nar = b"".join([piece async for piece in local.read_nar(path, info.info.nar_size)])
        (good,) = (lab.cache / "nar").iterdir()
        before = good.read_bytes()  # noqa: ASYNC240 -- test check
        bad = bytearray(nar)
        bad[len(nar) // 2] ^= 0xFF
        with pytest.raises(BackendError, match="NAR hash"):
            await cache.stage_nar(info, Pieces(_bytes(bytes(bad))))
        assert good.read_bytes() == before  # noqa: ASYNC240 -- test check
    assert [p.name for p in (lab.cache / "nar").iterdir()] == [good.name]


async def test_a_text_file_lands_where_nix_names_it(lab: _Lab) -> None:
    """`add_text_to_store` takes the path `builtins.toFile` names, and Nix reads the file back from the cache."""
    text = f"the text file refers to {lab.child}\n"
    async with _stores(lab) as (_local, cache):
        path = await require(cache, WritableStore).add_text_to_store("pynixd-text", text.encode(), {lab.child})
    expr = f'builtins.toFile "pynixd-text" "the text file refers to ${{builtins.storePath "{lab.child}"}}\\n"'
    assert path == await _nix("eval", "--raw", "--read-only", "--impure", "--expr", expr)
    assert await _nix("store", "cat", "--store", f"file://{lab.cache}", path) == text.strip()
    _rc, references, _stderr, _both = await run_subproc(
        [str(NIX_BIN.with_name("nix-store")), "--store", f"file://{lab.cache}", "--query", "--references", path],
        verbose=False,
    )
    assert references.split() == [lab.child]


async def test_a_realisation_reads_back_in_both_layouts(lab: _Lab) -> None:
    """Nix 2.34 reads `realisations/`, 2.35 `build-trace-v2/`: the cache writes both."""
    drv = StorePath("/nix/store/00000000000000000000000000000000-pynixd-realised.drv")
    key = DrvOutput(drv_hash="sha256:" + "1" * 64, output_name="out")
    signature = Signature("file-cache-test:c2lnbmF0dXJl")
    async with _stores(lab) as (_local, cache):
        realisation = Realisation(id=key, out_path=StorePath(lab.child), signatures=[signature])
        await require(cache, WritableStore).register_drv_output(realisation, drv)
        for by_path in (False, True):
            found = await cache.find_realisation(key, drv, by_path=by_path)
            assert found is not None, by_path
            # The cache keeps the base name, as Nix's JSON does.
            assert (PurePosixPath(str(found.out_path)).name, found.signatures) == (
                StorePath(lab.child).name,
                [signature],
            )
    keyed = json.loads((lab.cache / "realisations" / f"{key}.doi").read_text())
    assert keyed == {
        "dependentRealisations": {},
        "id": str(key),
        "outPath": StorePath(lab.child).name,
        "signatures": [str(signature)],
    }


async def test_a_cache_with_no_key_takes_no_writes_and_stays_untouched(lab: _Lab) -> None:
    lab.cache.mkdir()
    async with _stores(lab, writes=False) as (local, cache):
        with pytest.raises(CacheFault, match="takes no writes"):
            await cache.upload(local, StorePath(lab.child))
    assert list(lab.cache.iterdir()) == []
