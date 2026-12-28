"""Each engine builds a Containerfile in pynixd's sandbox, through the `containerfile` plugin (nixidae/nixidae#1944).

The attributes come from `lib.containerfile.buildAttrs` on the host (`tests/derivations/containerfile.nix`): the
guest has no network and no nixpkgs. The test copies each case's inputs into a store pynixd serves with the
plugin, makes the derivation there (`containerfile.nix`), builds it, and reads the image the engine wrote.

The Containerfile's base is a store image with a setuid file, and its `RUN` step needs the file: the build passes
only with the syscall filter off, as the plugin sets it. Builds need build users of 65536 ids, so the guest's
`root` suite runs these, in a QEMU guest (`tests/root/test_uid_range.py` says why). Anywhere else they skip.
"""

from __future__ import annotations

import contextlib
import json
import os
import socket
import tarfile
from pathlib import Path
from typing import TYPE_CHECKING, Any

import anyio.to_thread
import pytest

from pynixd_store.builder.containerfile import ContainerfilePlugin
from tests._conftest.constants import _NO_PROBE_FEATURE_MATRIX
from tests._conftest.helpers import rmtree_robust
from tests._conftest.nix_config import for_test_store
from tests._conftest.reference_daemon import Side, serve
from tests.conftest import NIX_BIN, make_test_spec, run_subproc
from tests.root._own import IDS_PER_BUILD, RANGE_START_ID, ROOT

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

HERE = ROOT / "containerfile"
CASES_FILE = os.environ.get("PYNIXD_CONTAINERFILE_CASES")
EXPRESSION = Path(__file__).with_name("containerfile.nix")

pytestmark = [
    pytest.mark.skipif(os.geteuid() != 0, reason="build users need root"),
    pytest.mark.skipif(CASES_FILE is None, reason="PYNIXD_CONTAINERFILE_CASES names no Containerfile builds"),
]


def _cases() -> dict[str, Any]:
    return json.loads(Path(CASES_FILE or "/dev/null").read_text()) if CASES_FILE else {}


@pytest.fixture(autouse=True)
def _clean() -> None:
    rmtree_robust(HERE)


@contextlib.asynccontextmanager
async def _serve(tmp_path: Path, plugins: list[dict[str, Any]]) -> AsyncIterator[tuple[str, Path]]:
    root = HERE / "store"
    socket = tmp_path / "pynixd.sock"
    nix_config = for_test_store(substituters=(), experimental_features=("auto-allocate-uids", "cgroups"))
    nix_config.auto_allocate_uids = True
    nix_config.start_id = RANGE_START_ID
    nix_config.id_count = IDS_PER_BUILD
    nix_config.system_features = ["uid-range"]
    spec = make_test_spec(
        store_id="local",
        store_path=root,
        no_probe=True,
        # What a probe would find: `containerfile` only where the plugin is loaded (`SandboxBuilder.probe`).
        feature_matrix={
            system: {*features, "uid-range", *(["containerfile"] if plugins else [])}
            for system, features in _NO_PROBE_FEATURE_MATRIX.items()
        },
        nix_config=nix_config,
        derivation_plugins=plugins,
    )
    async with serve(Side.pynixd, spec, socket):
        yield f"unix://{socket}?root={root}", root


async def _nix(*args: str) -> str:
    rc, out, err, _both = await run_subproc([NIX_BIN, *args])
    assert rc == 0, err
    return out


def _build_args(url: str, case: str) -> list[str]:
    """`nix build` of *case* in the store at *url*, from the case's attributes (`containerfile.nix`)."""
    return [
        str(NIX_BIN),
        "build",
        "--store",
        url,
        "--impure",
        "--no-link",
        "--print-out-paths",
        "-L",
        "--file",
        str(EXPRESSION),
        "--argstr",
        "cases",
        CASES_FILE or "",
        "--argstr",
        "case",
        case,
    ]


async def _copy_inputs(url: str, case: str) -> None:
    await _nix("copy", "--to", url, "--no-check-sigs", *_cases()[case]["inputs"])


async def _build(tmp_path: Path, case: str) -> tuple[dict[str, bytes], Path]:
    """Build *case* through the plugin: the image's files, and the slot's cache of the case's engine."""
    async with _serve(tmp_path, [{"kind": "containerfile"}]) as (url, root):
        await _copy_inputs(url, case)
        out = (await _nix(*_build_args(url, case)[1:])).strip()
    files = await anyio.to_thread.run_sync(_image_files, root / out.lstrip("/"))
    engine = _cases()[case]["attrs"]["engine"]
    return files, root / "nix/var/nix/plugins/containerfile" / f"uid-{RANGE_START_ID}" / engine


def _image_files(layout: Path) -> dict[str, bytes]:
    """The regular files of the image in *layout*, by path, the upper layer's winning."""
    index = json.loads((layout / "index.json").read_text())
    (entry,) = index["manifests"]
    assert entry["annotations"]["org.opencontainers.image.ref.name"] == "test"

    def blob(digest: str) -> Path:
        algorithm, _, hex_digest = digest.partition(":")
        return layout / "blobs" / algorithm / hex_digest

    manifest = json.loads(blob(entry["digest"]).read_text())
    files: dict[str, bytes] = {}
    for layer in manifest["layers"]:
        with tarfile.open(blob(layer["digest"]), "r:*") as tar:
            for member in tar:
                extracted = tar.extractfile(member) if member.isreg() else None
                if extracted is not None:
                    files[member.name.removeprefix("./")] = extracted.read()
    return files


async def _kept(cache: Path) -> bool:
    return await anyio.Path(cache).is_dir() and bool([p async for p in anyio.Path(cache).iterdir()])


def _snapshots(cache: Path) -> list[Path]:
    """BuildKit's layers in *cache*: its worker's native snapshotter keeps one directory per snapshot."""
    return list(cache.glob("runc-*/snapshots/snapshots/*"))


def _buildah_images(cache: Path) -> list[dict[str, Any]]:
    """buildah's images in *cache*, as its `vfs` storage records them."""
    images = cache / "storage" / "vfs-images" / "images.json"
    return json.loads(images.read_text()) if images.exists() else []


@pytest.mark.extended  # the engine builds took 306 s of the root suite, past the standard set's 300 s budget
@pytest.mark.parametrize("engine", ["buildah", "buildkit"])
async def test_an_engine_builds_a_containerfile_in_the_sandbox(tmp_path: Path, engine: str) -> None:
    files, cache = await _build(tmp_path, engine)

    assert files["hello"] == b"hi from the context\n"
    assert files["ran"] == f"hi from the context\nhello from {engine}\n".encode(), "the RUN step did not run"
    assert await _kept(cache), "the engine kept nothing in the slot's cache"
    if engine == "buildkit":
        assert await anyio.to_thread.run_sync(_snapshots, cache), "the prune to BuildKit's default cap left no layer"
    else:
        images = await anyio.to_thread.run_sync(_buildah_images, cache)
        assert [image for image in images if not image.get("names")], "buildah kept no untagged image: no layer cache"
        ledger = json.loads(await anyio.Path(cache / "ledger.json").read_text())
        assert set(ledger["images"]) == {image["id"] for image in images}, "the ledger and the store disagree"


@pytest.mark.extended
@pytest.mark.parametrize("engine", ["buildah", "buildkit"])
async def test_an_engine_prunes_its_cache_to_the_cap_after_the_build(tmp_path: Path, engine: str) -> None:
    """A cap of one byte keeps no layer: the prune ran, least recently used first, after the build (#1946)."""
    async with _serve(tmp_path, [{"kind": "containerfile", "cache_max_bytes": 1}]) as (url, root):
        await _copy_inputs(url, engine)
        out = (await _nix(*_build_args(url, engine)[1:])).strip()
    files = await anyio.to_thread.run_sync(_image_files, root / out.lstrip("/"))

    assert files["ran"] == f"hi from the context\nhello from {engine}\n".encode()
    cache = root / "nix/var/nix/plugins/containerfile" / f"uid-{RANGE_START_ID}" / engine
    if engine == "buildkit":
        assert await anyio.to_thread.run_sync(_snapshots, cache) == []
    else:
        assert await anyio.to_thread.run_sync(_buildah_images, cache) == []
        layers = [path async for path in anyio.Path(cache / "storage" / "vfs" / "dir").iterdir()]
        assert layers == [], "a layer outlived its images"


async def _ledger(cache: Path) -> dict[str, float]:
    images: dict[str, float] = json.loads(await anyio.Path(cache / "ledger.json").read_text())["images"]
    return images


@pytest.mark.extended
async def test_buildah_stamps_each_image_a_second_build_reuses(tmp_path: Path) -> None:
    """The second build runs no step again, so only buildah's `--> Using cache` lines, and the layers under the
    images they name, can give its images a later time (#1946)."""
    async with _serve(tmp_path, [{"kind": "containerfile"}]) as (url, root):
        await _copy_inputs(url, "buildah")
        first = (await _nix(*_build_args(url, "buildah")[1:])).strip()
        cache = root / "nix/var/nix/plugins/containerfile" / f"uid-{RANGE_START_ID}" / "buildah"
        stamped = await _ledger(cache)
        await _nix("store", "delete", "--store", url, first)
        await _nix(*_build_args(url, "buildah")[1:])
    restamped = await _ledger(cache)

    assert stamped, "the first build stamped no image"
    assert set(restamped) == set(stamped), "the second build made an image: a step ran again"
    assert [image for image in stamped if restamped[image] <= stamped[image]] == []


@pytest.mark.extended
@pytest.mark.parametrize("engine", ["buildah", "buildkit"])
async def test_an_engine_builds_again_after_the_collector_deleted_its_cache(tmp_path: Path, engine: str) -> None:
    """The plugin's reclaim on a tree the engine wrote, as root of the slot, and an engine that starts on nothing.

    The collector's own pass over a plugin is `tests/functional/test_derivation_plugins.py`; here the plugin is
    called as the collector calls it (nixidae/nixidae#1946).
    """
    async with _serve(tmp_path, [{"kind": "containerfile"}]) as (url, root):
        await _copy_inputs(url, engine)
        first = (await _nix(*_build_args(url, engine)[1:])).strip()
        plugin = ContainerfilePlugin(root / "nix/var/nix/plugins/containerfile")
        (piece,) = await plugin.reclaimable()

        freed = await plugin.reclaim(piece, None)

        assert freed is not None
        assert freed > 0
        assert not await anyio.Path(plugin.cache_root, piece.name).exists()
        await _nix("store", "delete", "--store", url, first)
        again = (await _nix(*_build_args(url, engine)[1:])).strip()
    files = await anyio.to_thread.run_sync(_image_files, root / again.lstrip("/"))

    assert files["ran"] == f"hi from the context\nhello from {engine}\n".encode()
    assert await _kept(plugin.cache_root / piece.name / engine), "the second build kept nothing in a new cache"


def _reaches(host: str) -> bool:
    try:
        socket.getaddrinfo(host, 443)
    except OSError:
        return False
    return True


@pytest.mark.extended
@pytest.mark.parametrize("engine", ["buildah", "buildkit"])
async def test_an_engine_pulls_from_a_registry_and_fetches_in_a_run_step(tmp_path: Path, engine: str) -> None:
    """The case users bring: `FROM` a Docker Hub tag, and a `RUN` step that installs a package from the network.

    Extended, so no standard run reaches a registry; it skips where the guest resolves no name. By hand:
    `nix run --file . internal.tests.guest-extended.driver -- --out ./out --only root -- -k pulls`.
    """
    if not await anyio.to_thread.run_sync(_reaches, "registry-1.docker.io"):
        pytest.skip("the guest resolves no registry name: it has no uplink")
    files, cache = await _build(tmp_path, f"{engine}-network")

    assert "usr/bin/jq" in files, "the RUN step's apk add left no jq in the image"
    assert files["hello"] == b"hi from the context\n"
    assert await _kept(cache), "the engine kept nothing in the slot's cache"


async def test_a_store_without_the_plugin_refuses_the_build(tmp_path: Path) -> None:
    async with _serve(tmp_path, []) as (url, _root):
        await _copy_inputs(url, "buildah")
        _rc, _out, err, _both = await run_subproc(_build_args(url, "buildah"), expected_retcode=1)

    assert "missing system features" in err, err
    assert "containerfile" in err, err
