"""The ``extra`` derivation plugins: host directories and variables that the settings give a name (``docs/design/build-terms.md``).

A plugin of this kind adds and changes nothing else, so a build can have several of them beside one plugin of another kind.
Its feature is ``extra-NAME``. The prefix tells everybody the kind from the feature alone, also a pynixd that has only heard of the
plugin from a builder.
"""

from __future__ import annotations

import contextlib
import errno
import os
import stat
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING, Final

import anyio
import anyio.to_thread

from nix_daemon_protocol.derivation_env import STRUCTURED_ATTRS, off_loop, text_size

from ..threads import own_thread
from .clone_mount import Held, Owner, mount_clone, unmount
from .env import SANDBOX_BUILD_DIR, parse_structured_attrs
from .plugin import (
    EXTRA_PREFIX,
    OnlyAdds,
    PluginError,
    SandboxAdditions,
    SandboxBind,
    SandboxShape,
    overlap,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Collection, Mapping
    from pathlib import Path

    from nix_daemon_protocol.basic_derivation import BasicDerivation

    from .plugin import PluginBuild
    from .users import BuildUser

OPEN_SECONDS: Final = 10
"""How long a source may take to open. A network mount whose server is gone never answers."""
_TEARDOWN_SECONDS: Final = 30

SANDBOX_MAKES: Final = ("/nix", SANDBOX_BUILD_DIR, "/proc", "/sys", "/dev", "/etc", "/bin", "/tmp", "/real-root")
"""What the sandbox makes itself. ``/real-root`` is where the host's root is for a moment (``child.py``)."""
SET_BY_PYNIXD: Final = frozenset(
    {
        *("PATH", "HOME", "PWD", "TERM", "TMPDIR", "TEMPDIR", "TMP", "TEMP"),
        *("NIX_STORE", "NIX_BUILD_TOP", "NIX_BUILD_CORES", "NIX_LOG_FD"),
        # For some builds, and after the plugins, so the check of the environment does not find them.
        *("NIX_REMOTE", "REAPI_SOCKET", "REAPI_ADDRESS"),
    }
)
"""Variables that no plugin can give, whatever the build."""
_NO_IDMAP: Final = frozenset({errno.EINVAL, errno.EOPNOTSUPP})
"""What the kernel says about a file system without idmapped mounts."""


@dataclass(frozen=True, slots=True)
class ExtraPath:
    source: Path
    target: str
    write: bool = False


def target_refusal(target: str) -> str | None:
    """Why nothing can be mounted at *target* in any sandbox, or ``None``. Pure."""
    parts = target.split("/")
    if parts[0] or len(parts) < 2 or any(part in {"", ".", ".."} for part in parts[1:]) or "\0" in target:
        return f"'{target}' is not an absolute path without '.', '..' and empty parts"
    if target.startswith(f"{SANDBOX_BUILD_DIR}/"):
        # The sandbox makes the directories above a target as root, and the build could not write there.
        return None if len(parts) == 3 else f"'{target}' is not directly in '{SANDBOX_BUILD_DIR}'"
    if taken := next((path for path in SANDBOX_MAKES if overlap(target, path)), None):
        return f"'{target}' is in the way of '{taken}', which the sandbox makes itself. Use a path below '{SANDBOX_BUILD_DIR}'"
    return None


def taken_variables(drv: BasicDerivation) -> set[str]:
    """The names that *drv* gives a meaning. A structured attribute counts, and so does each name in the attribute ``env``: stdenv
    exports these over the environment.
    It takes as long as the derivation is large."""
    text = drv.env.get(STRUCTURED_ATTRS)
    structured = {} if text is None else parse_structured_attrs(text)
    outputs, env = structured.get("outputs"), structured.get("env")
    named = [each for each in (outputs, env) if isinstance(each, (list, dict))]
    return {*drv.env, *drv.outputs, *structured, *(str(name) for each in named for name in each)}


@dataclass(frozen=True, slots=True)
class ExtraPlugin(OnlyAdds):
    label: str
    plugin_dir: Path
    """Holds the clones of the builds that run."""
    open_source: Callable[[Path, bool], int]
    """A descriptor of a directory that nobody but root and pynixd's user can put in its place. The flag makes a missing one."""
    env: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))
    paths: tuple[ExtraPath, ...] = ()

    def __post_init__(self) -> None:
        for path in self.paths:
            if self.plugin_dir.is_relative_to(path.source):
                raise PluginError(
                    f"'{path.source}' of '{self.name}' holds pynixd's own state, so each clone would hold the others"
                )

    @property
    def name(self) -> str:
        return self.feature

    @property
    def feature(self) -> str:
        return EXTRA_PREFIX + self.label

    def refusal(self, build: PluginBuild) -> str | None:
        if not build.on_host:
            return f"the plugin '{self.name}' works only in pynixd's sandbox on the host, not in a VM or pod"
        for path in self.paths:
            if at := _in_the_way(path.target, build.targets):
                return (
                    f"the plugin '{self.name}' puts a directory at '{path.target}', and the sandbox has '{at}' already"
                )
        return None

    def shape(self, drv: BasicDerivation) -> SandboxShape:
        del drv
        return SandboxShape()

    @contextlib.asynccontextmanager
    async def prepare(self, build: PluginBuild) -> AsyncIterator[SandboxAdditions]:
        if self.env:
            taken = await off_loop(text_size(build.drv.env), lambda: taken_variables(build.drv))
            if names := sorted(self.env.keys() & (taken | build.env.keys())):
                raise PluginError(f"it sets the variable '{names[0]}', and the build has it already")
        mounts = Held(unmount)
        try:
            binds = [SandboxBind(path.target, await self._mounted(path, build, mounts)) for path in self.paths]
            yield SandboxAdditions(binds=tuple(binds), env=self.env)
        finally:
            with anyio.CancelScope(shield=True), anyio.move_on_after(_TEARDOWN_SECONDS):
                await anyio.to_thread.run_sync(mounts.close, limiter=own_thread())

    async def _mounted(self, path: ExtraPath, build: PluginBuild, mounts: Held[Path]) -> Path:
        def mount() -> Path:
            return self._mount(path, build.drv_path.name, build.user, mounts)

        try:
            with anyio.fail_after(OPEN_SECONDS):
                return await anyio.to_thread.run_sync(mount, abandon_on_cancel=True, limiter=own_thread())
        except TimeoutError as e:
            raise PluginError(f"'{path.source}' did not open in {OPEN_SECONDS} seconds") from e
        except FileNotFoundError as e:
            raise PluginError(f"'{path.source}' is missing. pynixd makes only one with 'write'") from e
        except NotADirectoryError as e:
            raise PluginError(f"'{path.source}' is not a directory, or leads through a file") from e
        except OSError as e:
            # What is left is a fault of this machine, such as no memory, and another one can build.
            if e.errno not in _NO_IDMAP or not path.write:
                raise
            raise PluginError(
                f"the file system of '{path.source}' has no idmapped mounts, and 'write' needs them: {e}"
            ) from e

    def _mount(self, path: ExtraPath, build: str, user: BuildUser | None, mounts: Held[Path]) -> Path:
        source = self.open_source(path.source, path.write)
        try:
            if path.write and (mode := stat.S_IMODE(os.fstat(source).st_mode)) & 0o077:
                # `nosuid` is on the clone alone. A build without the syscall filter can leave a setuid file of root here.
                raise PluginError(f"others can open '{path.source}' (mode {mode:04o}), and 'write' needs mode 0700")
            # Without `write` the owners stay, so a file that only root may read stays closed to the build.
            owner = Owner.root_as(user) if path.write else None
            mount = mount_clone(self.plugin_dir, source, build, owner=owner, read_only=not path.write)
        finally:
            os.close(source)
        mounts.keep(mount)
        return mount


def _in_the_way(target: str, there: Collection[str]) -> str | None:
    """The path among *there* that a mount at *target* would cover or change. The build directory holds others."""
    return next((at for at in there if overlap(target, at) and not (at == SANDBOX_BUILD_DIR and target != at)), None)
