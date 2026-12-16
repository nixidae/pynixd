"""buildah: no daemon. Its image store is the workspace's cache, with the `vfs` driver and `chroot` isolation.

`vfs` copies each layer, where `overlay` would need a fresh mount for each: it is the driver that needs nothing
more of the sandbox. `chroot` isolation runs a `RUN` step in namespaces of its own, under the build's
namespace, with no OCI runtime.

A store image a `FROM` line names (`bases`) is pulled into the cache and tagged with that name for the build,
and untagged after it, so a later build's `FROM` of the same name reaches the registry again.

The built image gets no tag: the builder pushes it by the id `--iidfile` writes. `rmi` of a tag deletes the
untagged images under it too, one parent after the other, and those are the layer cache of `--layers`.

After the build, the builder prunes the cache to its cap, least recently used first (`buildah_cache`).
"""

from __future__ import annotations

import contextlib
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

import anyio
import anyio.to_thread

from .buildah_cache import (
    Ledger,
    StorageError,
    cache_hits,
    eviction_order,
    read_ledger,
    read_storage,
    sizes,
    stamp,
    used,
    write_ledger,
)
from .engine import EngineError, executable, max_cache_bytes, run, say

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Mapping
    from pathlib import Path

    from .engine import Workspace
    from .request import Request

IMAGE_REPOSITORY = "localhost/pynixd-containerfile"
PRUNE_SECONDS: Final = 300.0


def image_id_path(workspace: Workspace) -> Path:
    return workspace.root / "image-id"


def storage_path(workspace: Workspace) -> Path:
    return workspace.cache / "storage"


def ledger_path(workspace: Workspace) -> Path:
    return workspace.cache / "ledger.json"


def global_args(buildah: Path, workspace: Workspace) -> list[str]:
    return [
        str(buildah),
        "--root",
        str(storage_path(workspace)),
        "--runroot",
        str(workspace.root / "runroot"),
        "--storage-driver",
        "vfs",
        "--registries-conf",
        str(workspace.registries),
    ]


def pull_args(layout: Path, workspace: Workspace) -> list[str]:
    return ["pull", "--quiet", "--signature-policy", str(workspace.policy), f"oci:{layout}"]


def build_args(request: Request, workspace: Workspace) -> list[str]:
    args = [
        "build",
        "--signature-policy",
        str(workspace.policy),
        "--isolation",
        "chroot",
        "--layers",
        "--platform",
        request.platform,
        "--file",
        str(workspace.containerfile),
        "--iidfile",
        str(image_id_path(workspace)),
    ]
    for name, value in sorted(request.build_args.items()):
        args += ["--build-arg", f"{name}={value}"]
    if request.target is not None:
        args += ["--target", request.target]
    if request.no_cache:
        args.append("--no-cache")
    return [*args, str(request.context)]


def push_args(request: Request, workspace: Workspace, image_id: str) -> list[str]:
    return ["push", "--signature-policy", str(workspace.policy), image_id, f"oci:{request.out}"]


@dataclass(frozen=True, slots=True)
class Buildah:
    @property
    def name(self) -> str:
        return "buildah"

    async def build(self, request: Request, workspace: Workspace) -> None:
        base = global_args(executable(request, "buildah"), workspace)
        try:
            before = set((await anyio.to_thread.run_sync(read_storage, storage_path(workspace))).images)
        except StorageError as e:
            # buildah reads the same records and says more; the prune after the build then keeps the cache as it is.
            say(f"the cache's records are not readable: {e}")
            before = set()
        hits: set[str] = set()
        try:
            async with _bases(base, request.bases, workspace):
                await run(
                    [*base, *build_args(request, workspace)],
                    workspace,
                    on_line=lambda line: hits.update(cache_hits([line])),
                )
                image_id = (await anyio.Path(image_id_path(workspace)).read_text()).strip()
                if not image_id:
                    raise EngineError(f"buildah built and wrote no image id to {image_id_path(workspace)}")
                await run([*base, *push_args(request, workspace, image_id)], workspace)
        finally:
            # Shielded and bounded: a failed build prunes too, and a prune that fails costs only the cache.
            with anyio.CancelScope(shield=True), anyio.move_on_after(PRUNE_SECONDS):
                await _prune(base, workspace, before, hits)


async def _prune(base: list[str], workspace: Workspace, before: set[str], hits: set[str]) -> None:
    """Record what the build used, then delete images least recently used first until the cache fits its cap."""
    root = storage_path(workspace)
    path = ledger_path(workspace)
    try:
        storage = await anyio.to_thread.run_sync(read_storage, root)
        ledger = await anyio.to_thread.run_sync(read_ledger, path)
        now_used = used(storage, (set(storage.images) - before) | hits)
        images = stamp(ledger.images, storage, now_used, time.time())
        layers = await anyio.to_thread.run_sync(sizes, root, ledger, list(storage.parents))
        await anyio.to_thread.run_sync(write_ledger, path, Ledger(images, layers))
        max_bytes = await max_cache_bytes(workspace)
        total = sum(layers.values())
        for image in eviction_order(images, storage):
            if total <= max_bytes:
                break
            if image in storage.images:
                await run([*base, "rmi", "--force", image], workspace)
                storage = await anyio.to_thread.run_sync(read_storage, root)
                total = sum(size for layer, size in layers.items() if layer in storage.parents)
        kept = Ledger(
            {image: last for image, last in images.items() if image in storage.images},
            {layer: size for layer, size in layers.items() if layer in storage.parents},
        )
        await anyio.to_thread.run_sync(write_ledger, path, kept)
        say(f"the cache holds {len(kept.images)} images in {total} bytes; its cap is {max_bytes}")
    except (EngineError, OSError) as e:
        say(f"the cache stays as it is: {e}")


def local_name(name: str) -> str:
    """The name buildah stores for *name*: `localhost/` before a name with no registry, `:latest` after one with
    no tag or digest. `rmi` of the short name answered "image not known", measured."""
    first, slash, _rest = name.partition("/")
    has_registry = bool(slash) and ("." in first or ":" in first or first == "localhost")
    qualified = name if has_registry else f"localhost/{name}"
    last = qualified.rpartition("/")[2]
    return qualified if ":" in last or "@" in last else f"{qualified}:latest"


def store_image_name(layout: Path) -> str:
    """The name a store image keeps in the cache, so that removing its `FROM` name only untags it."""
    return f"{IMAGE_REPOSITORY}/base:{layout.name.partition('-')[0]}"


@contextlib.asynccontextmanager
async def _bases(base: list[str], bases: Mapping[str, Path], workspace: Workspace) -> AsyncIterator[None]:
    """Each store image, in the cache under its `FROM` name for the build.

    `FROM oci:<path>` and `--build-context name=container-image://oci:<path>` both fail: buildah reads the layout
    from a chroot of its own, where the store path is absent (`lstat ...: no such file or directory`).
    """
    tagged: list[str] = []
    try:
        for name, layout in sorted(bases.items()):
            image_id = (await run([*base, *pull_args(layout, workspace)], workspace, capture=True)).strip()
            if not image_id:
                raise EngineError(f"buildah pulled {layout} and named no image")
            await run([*base, "tag", image_id, store_image_name(layout), local_name(name)], workspace)
            tagged.append(local_name(name))
            say(f"{layout} is {name} for this build")
        yield
    finally:
        for name in tagged:
            await run([*base, "rmi", name], workspace)
