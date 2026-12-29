"""Derivation plugins: a required system feature that changes how pynixd's sandbox builds a derivation.

nixidae/nixidae#1918. A plugin owns one feature. A derivation that requires the feature builds in pynixd's
sandbox, changed as the plugin says. The derivation itself does not change, so its hash names the same inputs on
every store, and a store without the plugin refuses it as a missing system feature (:func:`~pynixd_store.builder.local.rejection` in ``local.py``).

A plugin answers three questions, in this order:

- :meth:`~DerivationPlugin.refusal`: why it does not build this derivation in this sandbox. Pure.
- :meth:`~DerivationPlugin.shape`: what it relaxes in the sandbox, decided before the sandbox is made. Pure.
- :meth:`~DerivationPlugin.prepare`: an async context around the builder, which gives what it adds to the sandbox. Its effects (a
  directory, a lock, a server) last as long as the builder runs.

A plugin is deployment code that the administrator configures, as nix.conf is. A client never loads one, and a
plugin that raises fails the build. Only a trusted client builds a derivation that requires a plugin's feature:
pynixd refuses an untrusted one before the build is queued (:func:`pynixd.trust.plugin_refusal`, nixidae/nixidae#1945).
A rule can also give a plugin to a build whose derivation does not require it (``docs/design/build-terms.md``). The plugin
sees no difference.

A plugin that keeps state between builds (an engine's layer cache) is also a :class:`ReclaimingPlugin`: pynixd's
collector deletes that state by the rules it deletes store paths by (nixidae/nixidae#1946).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Final, Protocol, runtime_checkable

CONTAINERFILE_FEATURE: Final = "containerfile"
"""The feature of `containerfile.ContainerfilePlugin`."""
IMPURE_CACHE_FEATURE: Final = "impure-cache"
"""The feature of `impure_cache.ImpureCachePlugin`."""

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Iterable, Mapping
    from contextlib import AbstractAsyncContextManager
    from pathlib import Path

    from nix_daemon_protocol.basic_derivation import BasicDerivation
    from nix_daemon_protocol.store_path import StorePath

    from .users import BuildUser


class PluginError(ValueError):
    """The plugins configured for a store contradict each other."""


@dataclass(frozen=True, slots=True)
class SandboxShape:
    """What a plugin relaxes in the sandbox. The defaults are Nix's sandbox for an input-addressed derivation."""

    network: bool = False
    """The builder shares the host's network, as a fixed-output build does, with the same ``/etc`` files."""
    filter_syscalls: bool = True
    """``False`` drops Nix's seccomp filter, which refuses setuid and setgid files and extended attributes."""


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


@dataclass(frozen=True, slots=True)
class PluginBuild:
    """One build, as a plugin sees it."""

    drv_path: StorePath
    drv: BasicDerivation
    user: BuildUser | None
    """The build user, or ``None`` without build users. A ``uid-range`` build owns ``user.count`` ids from ``user.uid``."""
    on_host: bool
    """The build runs in pynixd's namespace sandbox on this host: not in a VM, a pod, or without the chroot."""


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
        return cls(MappingProxyType(by_feature))

    @property
    def features(self) -> frozenset[str]:
        return frozenset(self.by_feature)

    @property
    def reclaiming(self) -> tuple[ReclaimingPlugin, ...]:
        """The plugins whose state the collector reclaims."""
        return tuple(plugin for plugin in self.by_feature.values() if isinstance(plugin, ReclaimingPlugin))

    def for_build(self, drv: BasicDerivation, added: Collection[str] = ()) -> DerivationPlugin | None:
        """The plugin that builds *drv*: the one whose feature it requires, or that a rule *added*, or ``None``.

        Raises :exc:`PluginError` for a build with the features of two plugins: neither knows what the
        other changes, so no order of the two is right.
        """
        wanted = {*drv.required_system_features, *added}
        matched = [self.by_feature[f] for f in sorted(wanted) if f in self.by_feature]
        if len(matched) > 1:
            names = ", ".join(f"'{plugin.feature}'" for plugin in matched)
            who = "the derivation requires" if not added else "the derivation and a rule ask for"
            raise PluginError(f"{who} the features {names}, of more than one plugin")
        return matched[0] if matched else None
