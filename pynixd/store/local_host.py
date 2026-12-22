"""LocalHost: what a local store knows of itself and its machine, with a daemon or without one.

:class:`LocalStore` adds a Nix daemon to it for a relay, and :class:`NoDaemonStore` adds
none for a store pynixd manages (:attr:`LocalSocketStoreSpec.owned`). Both read nix.conf in the store's
environment, sample the machine, and read a derivation from its file.
nixidae/nixidae#1325.
"""

from __future__ import annotations

import contextlib
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import anyio
import structlog

from nix_daemon_protocol.store_dir import on_disk
from pynixd_store.autogc import AutoGCSettings
from pynixd_store.builder.helpers import Helpers
from pynixd_store.nix_config import nix_environment, read_nix_config
from pynixd_store.store_path import StorePath
from pynixd_store.temp_roots import RootWriter

from ..agent import local_monitor
from ..config import LocalSocketStoreSpec, PynixdSettings
from ..monitor import DummyResourceMonitor, local_build_memory
from ..session_options import DaemonHeader
from ..system_features import SystemFeature
from ..trust import TrustPolicy
from .base import get_current_system
from .scheduled import ScheduledStore

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable

    from pynixd_store.drv_parser import Derivation
    from pynixd_store.store_layout import StoreLayout

    from ..monitor import ResourceMonitor
    from ..psi import CgroupMemory

__all__ = ["BuildCapacity", "LocalHost", "disk_floor_from_nix_config", "feature_matrix_from_nix_config"]

_EXPERIMENTAL_SYSTEM_FEATURES: frozenset[str] = frozenset({SystemFeature.CA_DERIVATIONS, SystemFeature.RECURSIVE_NIX})
"""Experimental features whose name a store adds to its system features: the same name in both lists."""

log = structlog.get_logger(__name__)


def feature_matrix_from_nix_config(config: dict[str, Any]) -> dict[str, set[str]]:
    """What a daemon builds, from the output of ``nix config show --json``.

    The daemon decides with these settings whether it can build a
    derivation itself: ``system`` and ``extra-platforms`` for the platform,
    ``system-features`` for every one of them.

    The store adds a feature for each experimental feature in :data:`_EXPERIMENTAL_SYSTEM_FEATURES`
    (``Store::Config::getDefaultSystemFeatures``, ``store-api.cc:397``). ``nix config show`` prints the
    global setting without them.
    """
    systems = {config["system"]["value"], *config["extra-platforms"]["value"]}
    experimental = set(config.get("experimental-features", {}).get("value", ()))
    features = set(config["system-features"]["value"]) | (experimental & _EXPERIMENTAL_SYSTEM_FEATURES)
    return {system: set(features) for system in systems}


def disk_floor_from_nix_config(config: dict[str, Any]) -> int:
    """The free space under which this store's Nix collects as it builds: ``min-free``, from ``nix config show --json``."""
    return AutoGCSettings.from_nix_config(config, {}).min_free


@dataclass(frozen=True, slots=True)
class BuildCapacity:
    """What the machine's Nix allows its builds: ``max-jobs`` builds at once, ``cores`` each."""

    max_jobs: int | None
    """``None`` for ``max-jobs = 0``: this Nix builds nothing itself."""
    cores: int | None
    """``None`` for ``cores = 0``: every core."""

    @classmethod
    def from_nix_config(cls, config: dict[str, Any]) -> BuildCapacity:
        """Read from ``nix config show --json``; Nix resolves ``max-jobs = auto`` to the CPU count."""
        return cls(
            max_jobs=int(config["max-jobs"]["value"]) or None,
            cores=int(config["cores"]["value"]) or None,
        )


def _sandbox_fallback_arguments(layout: StoreLayout) -> list[str]:
    """Refuse the silent sandbox fallback for a store Nix has diverted.

    **A diverted store that falls back to no sandbox cannot build anything.**
    nix 2.34.8 ``derivation-builder.cc:2111`` forces the sandbox on when
    ``storeDir != realStoreDir``, because only the chroot puts the real
    directory at the store path the builder writes to. Twelve lines later, at
    ``:2120``, a system without mount and PID namespaces turns it back off with
    ``debug()`` and ``sandbox-fallback`` left at its default of true. The builder
    then writes to ``/nix/store/<hash>-<name>``, which is the store of the
    machine, and Nix looks for the output under the real directory and finds
    nothing.

    That is how a GitHub runner answered ``failed to produce output path`` for
    ``echo x86_64-linux > $out``. The runner blocks unprivileged user
    namespaces, so ``mountAndPidNamespacesSupported()`` is false there and true
    on every developer machine. The fallback is right for a store at
    ``/nix/store`` and wrong for every store pynixd relocates, so it goes off
    here and stays on there. Issue #47.
    """
    if layout.store_dir == layout.real_store_dir:
        return []
    return ["--option", "sandbox-fallback", "false"]


class LocalHost(ScheduledStore):
    """A store on this machine: its layout, its nix.conf, its machine's samples, its derivation files."""

    def __init__(self, spec: LocalSocketStoreSpec) -> None:
        super().__init__(spec)
        if spec.owned is self.runs_daemon:
            cell = "a store pynixd manages" if spec.owned else "a relay"
            raise ValueError(f"{type(self).__name__} cannot serve {cell}")
        self.managed = spec.owned
        self.monitor_enabled = spec.monitor
        self.nix_config = spec.nix_config
        self.extra_env = spec.environment
        #: Every temporary root of this store goes through it: the sessions' and the engine's.
        self.root_writer = RootWriter(self.layout.state_dir)
        #: The process that forks this store's sandbox helpers.
        self.helpers = Helpers()
        self._trust_policy: TrustPolicy | None = None
        self._daemon_header: DaemonHeader | None = None
        self.extra_args = spec.extra_args or []
        self.settings = spec.settings or PynixdSettings()
        self._probe_requested = spec.probe

        monitor: ResourceMonitor = (
            local_monitor(
                self.pressure_settings, self.on_pressure_sample, [get_current_system()], self._replace_monitor
            )
            if self.monitor_enabled
            else DummyResourceMonitor(self.pressure_settings, self.on_pressure_sample)
        )
        monitor.disk_fn = self.disk_sampler()
        monitor.build_memory_fn = self.build_memory_sampler()
        self.monitor = monitor

    def build_memory_sampler(self) -> Callable[[], Awaitable[CgroupMemory | None]] | None:
        """A sampler of the cgroup this store's builds run in, when the store knows it."""
        cgroup = self.build_cgroup()
        return None if cgroup is None else local_build_memory(cgroup)

    def build_cgroup(self) -> Path | None:
        """The cgroup this store's builds run in: the settings', since a daemon's builds run in the daemon's unit."""
        return self.pressure_settings.build_cgroup

    def _replace_monitor(self, monitor: ResourceMonitor) -> None:
        monitor.disk_fn = self.disk_sampler()
        monitor.build_memory_fn = self.build_memory_sampler()
        self.monitor = monitor
        monitor.start(self._background)

    @contextlib.asynccontextmanager
    async def _run(self) -> AsyncIterator[None]:
        """The root writer outlives the store's start and close: a session's roots close after its last operation."""
        async with self.root_writer, self.helpers, super()._run():
            yield

    async def start(self, sync_paths: bool = True) -> None:
        await self._prepare()
        self.disk_floor_bytes = disk_floor_from_nix_config(await self.read_nix_config())
        if self._features_from_config and self._feature_matrix is None and self._probe_requested is None:
            # The machine's own daemon, or none: nix.conf says what it builds.
            # Probing it with builds waits for free build slots before
            # READY=1, and missed systemd's start timeout on a busy machine
            # (#58).
            self._feature_matrix = feature_matrix_from_nix_config(await self.read_nix_config())
            self._probe = False
            log.info(
                "store_features_from_config",
                store_id=self.store_id,
                feature_matrix={k: sorted(v) for k, v in self._feature_matrix.items()},
            )
        await super().start(sync_paths=sync_paths)

    async def _prepare(self) -> None:
        """What :meth:`start` needs before the shared part."""

    @property
    def _features_from_config(self) -> bool:
        """Whether nix.conf, not a probe, says what the store builds."""
        return True

    def config_arguments(self) -> list[str]:
        """What a ``nix`` command line over this store sets of its settings; none for a store pynixd does not manage."""
        if not self.managed:
            return []
        return [
            *self.layout.daemon_arguments(),
            "--option",
            "build-dir",
            str(self.layout.build_dir),
            *_sandbox_fallback_arguments(self.layout),
            *self.extra_args,
            *self.layout.daemon_features(),
        ]

    async def trust_policy(self) -> TrustPolicy:
        """``trusted-users``, ``allowed-users`` and ``build-users-group``, as this store's Nix reads them.

        Read once: nix-daemon reads its configuration once, at start, too.
        """
        if self._trust_policy is None:
            self._trust_policy = TrustPolicy.from_nix_config(await self.read_nix_config())
        return self._trust_policy

    async def daemon_header(self) -> DaemonHeader:
        """The header settings nix-daemon has for a client that sends no ``SetOptions``, read once."""
        if self._daemon_header is None:
            self._daemon_header = DaemonHeader.from_nix_config(await self.read_nix_config())
        return self._daemon_header

    async def read_nix_config(self) -> dict[str, Any]:
        """``nix config show --json`` in the daemon's environment, so includes,
        ``extra-`` settings and ``NIX_CONFIG`` resolve as they do for nix-daemon."""
        return await read_nix_config(self.nix_bin, nix_environment(self.layout, self.extra_env))

    async def read_derivation(self, drv_store_path: StorePath | str) -> Derivation | None:
        """Fast-path: read .drv file directly from the filesystem."""
        from pynixd_store.drv_parser import drv_name, parse_drv_bytes

        # `on_disk` and not `self.store_path / "nix" / "store" / ...`.
        # `real_store_dir()` is where the files of the store are, and a chroot
        # store puts them somewhere other than the directory a store path
        # names. See `read_drv_file` in `drv_parser.py`.
        drv_file = anyio.Path(on_disk(str(StorePath(str(drv_store_path)))))
        try:
            contents = await drv_file.read_bytes()
        except (FileNotFoundError, OSError):
            return await self._read_derivation_without_file(drv_store_path)

        return await parse_drv_bytes(contents, drv_name(drv_store_path))

    async def _read_derivation_without_file(self, drv_store_path: StorePath | str) -> Derivation | None:
        """A derivation whose file is not there: nothing else holds it."""
        return None
