"""Derivation plugins: a required system feature that changes how pynixd's sandbox builds a derivation.

nixidae/nixidae#1918. A plugin owns one feature. A derivation that requires the feature builds in pynixd's
sandbox, changed as the plugin says. The derivation itself does not change, so its hash names the same inputs on
every store, and a store without the plugin refuses it as a missing system feature (:func:`~pynixd_store.builder.local.rejection` in ``local.py``).

A plugin answers three questions, in this order:

- :meth:`~DerivationPlugin.refusal`: why it does not build this derivation in this sandbox. Pure.
- :meth:`~DerivationPlugin.shape`: what it relaxes in the sandbox, decided before the sandbox is made. Pure.
- :meth:`~DerivationPlugin.prepare`: an async context around the builder, which gives what it adds to the sandbox. Its effects (a
  directory, a lock, a server) last as long as the builder runs. What has to last until the outputs are registered goes on
  :attr:`PluginBuild.lasting`.

A plugin is deployment code that the administrator configures, as nix.conf is. A client never loads one, and a
plugin that raises fails the build. Only a trusted client builds a derivation that requires a plugin's feature:
pynixd refuses an untrusted one before the build is queued (:func:`pynixd.trust.plugin_refusal`, nixidae/nixidae#1945).
A rule can also give a plugin to a build whose derivation does not require it (``docs/design/build-terms.md``). The plugin
sees no difference.

A plugin that keeps state between builds (an engine's layer cache) is also a :class:`ReclaimingPlugin`: pynixd's
collector deletes that state by the rules it deletes store paths by (nixidae/nixidae#1946).
"""

from __future__ import annotations

import contextlib
import re
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Final, Protocol, runtime_checkable

CONTAINERFILE_FEATURE: Final = "containerfile"
"""The feature of `containerfile.ContainerfilePlugin`."""
IMPURE_CACHE_FEATURE: Final = "impure-cache"
"""The feature of `impure_cache.ImpureCachePlugin`."""
EXTRA_PREFIX: Final = "extra-"
"""What the feature of each `extra.ExtraPlugin` starts with, and of no other plugin."""


def is_extra(feature: str) -> bool:
    """The plugin of *feature* only adds paths and variables, so it goes together with others."""
    return feature.startswith(EXTRA_PREFIX)


if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping
    from contextlib import AbstractAsyncContextManager
    from pathlib import Path

    from nix_daemon_protocol.basic_derivation import BasicDerivation
    from nix_daemon_protocol.store_path import StorePath

    from .users import BuildUser


class PluginError(ValueError):
    """The plugins configured for a store contradict each other, or what one of them needs is not there."""


@dataclass(frozen=True, slots=True)
class SandboxShape:
    """What a plugin relaxes in the sandbox. The defaults are Nix's sandbox for an input-addressed derivation."""

    network: bool = False
    """The builder shares the host's network, as a fixed-output build does, with the same ``/etc`` files."""
    filter_syscalls: bool = True
    """``False`` drops Nix's seccomp filter, which refuses setuid and setgid files and extended attributes."""

    @classmethod
    def of(cls, shapes: Iterable[SandboxShape]) -> SandboxShape:
        """What each of *shapes* relaxes, together."""
        every = tuple(shapes)
        return cls(any(shape.network for shape in every), all(shape.filter_syscalls for shape in every))


def _covers(directory: str, path: str) -> bool:
    return path == directory or path.startswith(directory.rstrip("/") + "/")


def overlap(one: str, other: str) -> bool:
    """One of the two paths is the other one, or is in it."""
    return _covers(one, other) or _covers(other, one)


@dataclass(frozen=True, slots=True)
class SandboxBind:
    """A host directory or file at *target* in the sandbox, writable."""

    target: str
    source: Path


@dataclass(frozen=True, slots=True)
class SandboxAdditions:
    """What a plugin adds to the sandbox for one build."""

    binds: tuple[SandboxBind, ...] = ()
    env: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))
    """Variables of the builder's environment. Each wins over a variable of the derivation with the same name."""

    def clash(self, other: SandboxAdditions) -> str | None:
        """What this one and *other* both add, or ``None``."""
        if names := sorted(self.env.keys() & other.env.keys()):
            return f"the variable '{names[0]}'"
        return next((f"'{a.target}'" for a in self.binds for b in other.binds if overlap(a.target, b.target)), None)


class Lasting(contextlib.AsyncExitStack[bool | None]):
    """Contexts of plugins that end after the outputs are registered, and before the client has its answer.

    They end too when the build fails, is cancelled, or never starts its builder. A build that runs out of memory starts its builder
    again, with a new one of these: the locks of the outputs are free in between, so a lock that a plugin kept would be taken before
    them, and two builds could wait for each other.
    """

    passed: bool = False
    """The builder ran, and its outputs are registered. A context reads it when it ends."""
    failed: bool = False
    """The build failed after its sandbox had started. Not for a build that was cancelled."""


MAIN_TREE: Final = "main"
"""The saved tree that all builds share when nobody names another one."""
TREE_NAME: Final = r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}"


def tree_name(name: str) -> str:
    """*name*, when a tree can have it. Raises :exc:`ValueError`: a name is a part of a path here and in a bucket."""
    if re.fullmatch(TREE_NAME, name) is None:
        raise ValueError(
            "a tree has a name of 1 to 64 letters, digits, '.', '_' and '-', which starts with a letter or a digit"
        )
    return name


@dataclass(frozen=True, slots=True)
class SavedTree:
    """Which saved tree a build starts from, and as which one its own is saved: ``docs/design/named-trees.md``."""

    to: str = MAIN_TREE
    """The build starts from this one, and is saved as it."""
    seed: str = MAIN_TREE
    """Where the build starts while :attr:`to` has no tree."""
    empty: bool = False
    """The build starts from nothing."""

    def __post_init__(self) -> None:
        tree_name(self.to)
        tree_name(self.seed)

    def words(self) -> str:
        if self.empty:
            return f"the tree '{self.to}', from nothing"
        return f"the tree '{self.to}'" + ("" if self.seed == MAIN_TREE else f", at first from '{self.seed}'")


SHARED_TREE: Final = SavedTree()


async def _say_nothing(text: str) -> None:
    del text


@dataclass(frozen=True, slots=True)
class PluginBuild:
    """One build, as a plugin sees it."""

    drv_path: StorePath
    drv: BasicDerivation
    user: BuildUser | None
    """The build user, or ``None`` without build users. A ``uid-range`` build owns ``user.count`` ids from ``user.uid``."""
    on_host: bool
    """The build runs in pynixd's namespace sandbox on this host: not in a VM, a pod, or without the chroot."""
    env: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))
    """The builder's environment, without what the plugins add."""
    targets: Collection[str] = ()
    """The paths that the sandbox binds, without those of the plugins."""
    lasting: Lasting | None = None
    say: Callable[[str], Awaitable[None]] = _say_nothing
    """Writes a line to the log that the client reads. The stored log has the lines from before the builder ended."""
    synced: bool = False
    """The store flushes each path before it registers it: what the plugin keeps has to survive a crash too."""
    ca_file: str | None = None
    """The certificates that the machine trusts, from ``ssl-cert-file``."""
    tree: SavedTree = SHARED_TREE
    """What a rule says about the saved tree. For ``impure-cache`` alone."""


@dataclass(frozen=True, slots=True)
class PluginContext:
    """What a store gives a plugin when it loads it."""

    state_dir: Path
    """The store's state directory. A plugin keeps what outlives one build under it."""


@runtime_checkable
class DerivationPlugin(Protocol):
    @property
    def name(self) -> str:
        """The plugin's name in the log and in an error."""
        ...

    @property
    def feature(self) -> str:
        """The system feature this plugin serves. A store that loads the plugin offers it."""
        ...

    def refusal(self, build: PluginBuild) -> str | None:
        """Why this plugin does not build *build*, in words for the client, or ``None``."""
        ...

    def shape(self, drv: BasicDerivation) -> SandboxShape:
        """What the sandbox of a build of *drv* relaxes."""
        ...

    def prepare(self, build: PluginBuild) -> AbstractAsyncContextManager[SandboxAdditions]:
        """Make what *build* needs. The context ends after the builder has exited."""
        ...


class OnlyAdds:
    """A plugin that adds paths and variables and does nothing else, so a build can have several of them."""

    __slots__ = ()


@dataclass(frozen=True, slots=True)
class Reclaimable:
    """State a plugin keeps between builds, which the collector may delete as one piece."""

    name: str
    """The piece's name in the log, unique within its plugin."""
    last_used: float
    """When a build last used it, in seconds since the epoch."""
    device: int
    """:attr:`~os.stat_result.st_dev` of the file system that a delete frees: pressure on the store's disk takes only its own."""
    garbage: bool = False
    """No build uses it again, such as what an interrupted delete left: it goes at every pass, whatever the rules."""


@runtime_checkable
class ReclaimingPlugin(Protocol):
    """A plugin whose state the collector reclaims. Optional: a plugin without state is no :class:`ReclaimingPlugin`."""

    @property
    def name(self) -> str: ...

    async def reclaimable(self) -> list[Reclaimable]:
        """Every piece the plugin holds now, in any order."""
        ...

    async def reclaim(self, piece: Reclaimable, need: int | None) -> int | None:
        """Delete *piece*, or at least *need* bytes of it; ``None`` needs all. Answers the bytes freed, or ``None``
        when a build uses the piece: it stays, and the next pass asks again."""
        ...


type PluginFactory = Callable[[Mapping[str, Any], PluginContext], DerivationPlugin]
"""What a plugin module exports: it takes the plugin's options, which are the configuration's JSON as it is
(each plugin owns their shape, so :obj:`Any`), and the store's context."""


@dataclass(frozen=True, slots=True)
class DerivationPlugins:
    """The plugins of one store, by the feature each one serves."""

    by_feature: Mapping[str, DerivationPlugin] = field(default_factory=lambda: MappingProxyType({}))

    @classmethod
    def of(cls, plugins: Iterable[DerivationPlugin]) -> DerivationPlugins:
        """One plugin per feature: a second plugin for a feature is a configuration error, not a chain."""
        by_feature: dict[str, DerivationPlugin] = {}
        for plugin in plugins:
            if (other := by_feature.get(plugin.feature)) is not None:
                raise PluginError(
                    f"the plugins {other.name} and {plugin.name} both serve the feature '{plugin.feature}'"
                )
            by_feature[plugin.feature] = plugin
        if reserved := sorted(
            f for f, plugin in by_feature.items() if is_extra(f) and not isinstance(plugin, OnlyAdds)
        ):
            raise PluginError(
                f"the feature '{reserved[0]}' starts with '{EXTRA_PREFIX}', which is for the kind 'extra'"
            )
        return cls(MappingProxyType(by_feature))

    @property
    def features(self) -> frozenset[str]:
        return frozenset(self.by_feature)

    @property
    def reclaiming(self) -> tuple[ReclaimingPlugin, ...]:
        """The plugins whose state the collector reclaims."""
        return tuple(plugin for plugin in self.by_feature.values() if isinstance(plugin, ReclaimingPlugin))

    def for_build(self, drv: BasicDerivation, added: Collection[str] = ()) -> tuple[DerivationPlugin, ...]:
        """The plugins that build *drv*: those whose feature it requires, or that a rule *added*. The ``extra`` ones last.

        Raises :exc:`PluginError` for a build with the features of two plugins that are not ``extra``: neither knows what the
        other changes, so no order of the two is right.
        """
        wanted = {*drv.required_system_features, *added}
        matched = [self.by_feature[f] for f in sorted(wanted, key=lambda f: (is_extra(f), f)) if f in self.by_feature]
        if len(alone := [plugin for plugin in matched if not is_extra(plugin.feature)]) > 1:
            names = ", ".join(f"'{plugin.feature}'" for plugin in alone)
            who = "the derivation requires" if not added else "the derivation and a rule ask for"
            raise PluginError(f"{who} the features {names}, of more than one plugin")
        return tuple(matched)
