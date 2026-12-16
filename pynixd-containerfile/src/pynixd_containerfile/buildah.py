"""buildah: no daemon. Its image store is the workspace's cache, with the `vfs` driver and `chroot` isolation.

`vfs` copies each layer, where `overlay` would need a fresh mount for each: it is the driver that needs nothing
more of the sandbox. `chroot` isolation runs a `RUN` step in namespaces of its own, under the build's
namespace, with no OCI runtime.

A store image a `FROM` line names (`bases`) is pulled into the cache and tagged with that name for the build,
and untagged after it, so a later build's `FROM` of the same name reaches the registry again.
"""

from __future__ import annotations

import contextlib
from dataclasses import dataclass
from typing import TYPE_CHECKING

from .engine import EngineError, executable, run, say

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Mapping
    from pathlib import Path

    from .engine import Workspace
    from .request import Request

IMAGE_REPOSITORY = "localhost/pynixd-containerfile"


def image_name(request: Request) -> str:
    """The name the image has in the cache while it builds: the output's hash, so no two builds share it."""
    return f"{IMAGE_REPOSITORY}:{request.out.name.partition('-')[0]}"


def global_args(buildah: Path, workspace: Workspace) -> list[str]:
    return [
        str(buildah),
        "--root",
        str(workspace.cache / "storage"),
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
        "--tag",
        image_name(request),
    ]
    for name, value in sorted(request.build_args.items()):
        args += ["--build-arg", f"{name}={value}"]
    if request.target is not None:
        args += ["--target", request.target]
    if request.no_cache:
        args.append("--no-cache")
    return [*args, str(request.context)]


def push_args(request: Request, workspace: Workspace) -> list[str]:
    return ["push", "--signature-policy", str(workspace.policy), image_name(request), f"oci:{request.out}"]


@dataclass(frozen=True, slots=True)
class Buildah:
    @property
    def name(self) -> str:
        return "buildah"

    async def build(self, request: Request, workspace: Workspace) -> None:
        base = global_args(executable(request, "buildah"), workspace)
        async with _bases(base, request.bases, workspace):
            await run([*base, *build_args(request, workspace)], workspace)
            try:
                await run([*base, *push_args(request, workspace)], workspace)
            finally:
                await run([*base, "rmi", image_name(request)], workspace)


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
