"""The content of a ``local-overlay://`` store: Nix's ``LocalOverlayStore`` (``local-overlay-store.cc``).

The store is a plain local store whose database is the upper one, over a lower
store that it never writes (``Lower``). Each read Nix overrides asks the upper database,
then the lower one. ``isValidPathUncached`` alone writes: it copies a lower
path's info, with its closure, into the upper database, because
``LocalStore::registerValidPaths`` (``local-store.cc:985``) refuses a reference the
upper database does not hold.

``Refs.reference`` is a foreign key into the upper ``ValidPaths``, so the upper
database holds the closure of each path it holds. A closure query therefore
takes the upper closure of the paths the upper database holds and the lower
closure of the rest, and walks no path across the two.

The content here is the mount: a delete goes through the upper layer, and the mount then needs a remount.
"""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import TYPE_CHECKING

import anyio
import anyio.to_thread

from nix_daemon_protocol.protocol import Verbosity

from . import collect, optimise as hard_links
from .builder.hooks import status_text
from .content import DiskContent
from .errors import PynixdError
from .hintfmt import WARNING_PREFIX

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from .engine import Report
    from .store_layout import Overlay, StoreLayout


def _unescape_mount_field(field: str) -> str:
    """A field of ``/proc/self/mounts``: the kernel writes a space, a tab, a newline and ``\\`` as octal escapes."""
    return re.sub(r"\\([0-7]{3})", lambda match: chr(int(match.group(1), 8)), field)


def mounted_correctly(mounts: str, overlay: Overlay, real_store_dir: Path) -> bool:
    """``check-mount`` (``local-overlay-store.cc:49``): the last mount at *real_store_dir* is OverlayFS over these layers.

    Mounts stack, so the last entry at the directory is the mount in effect. It must be OverlayFS, its
    ``lowerdir`` the lower store's real store directory, alone, and its ``upperdir`` the upper layer.

    NIX-DEFECT (#23): Nix matches ``/proc/self/mounts`` with the regex ``(^|\\n)overlay <dir>``
    (``local-overlay-store.cc:54``). That reads the mount's source, which ``mount`` takes from its caller, and
    not the file system type, and it skips a later mount of another type over the overlay. pynixd splits the
    fields and compares the type of the last mount; Lillecarl/nix#431.
    """
    options: str | None = None
    for line in mounts.splitlines():
        fields = line.split(" ")
        if len(fields) >= 4 and Path(_unescape_mount_field(fields[1])) == real_store_dir:
            options = _unescape_mount_field(fields[3]) if fields[2] == "overlay" else None
    if options is None:
        return False
    found = dict(option.partition("=")[::2] for option in options.split(","))
    return found.get("lowerdir") == str(overlay.lower.real_store_dir) and found.get("upperdir") == str(
        overlay.upper_layer
    )


def check_mount(layout: StoreLayout) -> None:
    """Refuse an overlay store whose mount :func:`mounted_correctly` rejects, with Nix's text (``local-overlay-store.cc:71``).

    It blocks: run it in a thread.
    """
    if layout.overlay is None or not layout.overlay.check_mount:
        return
    mounts = Path("/proc/self/mounts").read_text()
    if not mounted_correctly(mounts, layout.overlay, layout.real_store_dir):
        raise PynixdError(f"overlay filesystem {collect.path_fmt(layout.real_store_dir)} mounted incorrectly")


async def _say_nothing(_level: Verbosity, _text: str) -> None:
    """A caller that takes no lines."""


class OverlayContent(DiskContent):
    """The files of a ``local-overlay://`` store: the OverlayFS mount over the lower store's directory."""

    def __init__(self, layout: StoreLayout) -> None:
        if layout.overlay is None:
            raise ValueError("an overlay content needs an overlay layout")
        super().__init__(layout)
        self.overlay: Overlay = layout.overlay
        #: ``_remountRequired``: a delete went through the upper layer, and the mount does not see it yet.
        self.remount_required = False

    async def remove(self, base_name: str, shared: dict[int, int] | None = None) -> int:
        """``LocalOverlayStore::deleteStorePath`` (``local-overlay-store.cc:214``).

        A path the upper layer lacks keeps its files. A path both layers hold
        goes from the upper layer, so OverlayFS writes no whiteout, and the
        store then needs a remount. Any other path goes through the mount.

        NIX-DEFECT (#23): with no upper copy, Nix sets no ``bytesFreed``, and
        ``deleteFromStore`` (``gc.cc:564``) declares it without a value, so the
        collector adds an undefined number to the bytes freed. Setting it to
        0 there would fix it. pynixd counts 0; Lillecarl/nix#407.
        """
        if not await anyio.to_thread.run_sync(os.path.lexists, self.overlay.upper_path(base_name)):
            return 0
        if await self._lower_holds(f"{self.layout.store_dir}/{base_name}"):
            freed = await anyio.to_thread.run_sync(collect.delete_path, self.overlay.upper_path(base_name), shared)
            self.remount_required = True
            return freed
        return await super().remove(base_name, shared)

    async def _lower_holds(self, path: str) -> bool:
        lower = self.engine.lower
        if lower is None:
            raise RuntimeError("an overlay content runs over no lower store")
        return await lower.engine.is_valid_path_uncached(path)

    async def remount_if_necessary(self, report: Report) -> None:
        """``LocalOverlayStore::remountIfNecessary`` (``local-overlay-store.cc:284``): run ``remount-hook`` with the store directory.

        A hook that fails keeps the flag, as Nix's exception does.
        """
        if not self.remount_required:
            return
        real_store_dir = self.layout.real_store_dir
        hook = self.overlay.remount_hook
        if hook is None:
            await report(
                Verbosity.WARN,
                f"{WARNING_PREFIX}{collect.path_fmt(real_store_dir)} needs remounting, "
                "set remount-hook to do this automatically",
            )
        else:
            # `runProgram` reads the hook's output and passes its errors through.
            done = await anyio.run_process([str(hook), str(real_store_dir)], check=False, stderr=None)
            if done.returncode != 0:
                raise PynixdError(f"program {collect.path_fmt(hook)} {status_text(done.returncode)}")
        self.remount_required = False

    async def optimise(
        self, *, hold: Callable[[str], Awaitable[None]], report: Report | None = None
    ) -> hard_links.OptimiseStats:
        """``LocalOverlayStore::optimiseStore`` (``local-overlay-store.cc:240``): drop each upper copy of a lower path.

        It hard-links nothing, takes no temporary root and prints no summary.
        """
        del hold
        engine = self.engine
        for path in await engine.query_all_valid_paths():
            if await self._lower_holds(path.path):
                await engine.delete_store_path(path.name)
        await self.remount_if_necessary(report or _say_nothing)
        return hard_links.OptimiseStats()

    async def collected(self, report: Report) -> None:
        """``LocalOverlayStore::collectGarbage`` (``local-overlay-store.cc:207``): collect, then remount."""
        await self.remount_if_necessary(report)
