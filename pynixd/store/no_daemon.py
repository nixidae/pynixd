"""The daemon side of a daemonless local store: the store's facts, and no daemon (nixidae/nixidae#1155).

An engine store holds a :class:`NoDaemonStore` as its host, and a relay is a
:class:`LocalStore` (:attr:`LocalSocketStoreSpec.owned`). Both are a :class:`LocalHost`: the
layout, the monitor, nix.conf and what the store builds. This one has no
connection pool and no reconnect loop, and refuses every operation it would send
to a daemon. It builds nothing until :meth:`SandboxBuilder.probe` proves what
pynixd's sandbox builds (nixidae/nixidae#1541).
"""

from __future__ import annotations

import contextlib
from pathlib import Path
from typing import TYPE_CHECKING, Any

import anyio
import structlog

from nix_daemon_protocol.constants import FEATURE_DELETE_DEAD_SPECIFIC_REFERRERS, FEATURE_REALISATION_WITH_PATH
from pynixd_store.builder import cpu_yield, disk_yield, memory_floor, swap_hold
from pynixd_store.builder.cgroup import BUILDS, builds, delegation, place_below, placed
from pynixd_store.builder.machine_memory import Request
from pynixd_store.nix_config import nix_at_least, nix_environment, read_nix_version

from ..exceptions import NoDaemonError
from .local_host import LocalHost

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from nix_daemon_protocol.wire_ops import WireRequest

    from ..config import LocalSocketStoreSpec
    from ..connection import Connection
    from ..serde import SetOptionsRequest

__all__ = ["NoDaemonStore"]

log = structlog.get_logger(__name__)

_NO_DAEMON_FEATURES = frozenset({FEATURE_REALISATION_WITH_PATH, FEATURE_DELETE_DEAD_SPECIFIC_REFERRERS})
"""What a store with no daemon offers: ``WorkerProto::latest`` of Nix 2.35 (``worker-protocol.cc:20``).

:func:`open_local_store` gives a store of Nix 2.35 its schema, so its realisations are
in ``BuildTraceV3``, keyed by derivation path. A store of Nix 2.34 offers none: its
schema has the ``Realisations`` table, keyed by the derivation's hash. A store on
PostgreSQL has the schema of 2.35 with any Nix, as no Nix reads it.
"""


class NoDaemonStore(LocalHost):
    def __init__(self, spec: LocalSocketStoreSpec) -> None:
        super().__init__(spec)
        self._features = set(_NO_DAEMON_FEATURES)
        self._on_sqlite = spec.postgres is None
        configured = self.pressure_settings.build_cgroup
        if self.memory_floor is not None and configured is not None and configured != self._own_cgroup():
            log.warning(
                "memory_floor_not_read_by_placement",
                build_cgroup=str(configured),
                reason="placement reads the limit of pressure.build_cgroup, and memory_floor_mb moves another",
                remedy="remove pressure.build_cgroup",
            )
        if self._probe:
            # Fail closed: `None` takes every build, and nix.conf names systems the sandbox may not build.
            self._feature_matrix = {}

    @property
    def _features_from_config(self) -> bool:
        return False

    def build_cgroup(self) -> Path | None:
        """The settings' cgroup, else pynixd's own: its builds run below it, in a systemd unit and in a pod alike."""
        configured = super().build_cgroup()
        return self._own_cgroup() if configured is None else configured

    def _own_cgroup(self) -> Path | None:
        if self.pressure_settings.builds_parent is not None:
            return placed()
        try:
            own = delegation(Path("/proc/self/cgroup").read_text())
        except OSError:
            return None
        # The floor's limit is on the builds alone, and it is the room placement may fill.
        return own / BUILDS if own is not None and self.memory_floor is not None else own

    @property
    def memory_floor(self) -> int | None:
        """:attr:`PressureSettings.memory_floor_mb` in bytes."""
        floor = self.pressure_settings.memory_floor_mb
        return None if floor is None else floor * 1024 * 1024

    async def start(self, sync_paths: bool = True) -> None:
        if (parent := self.pressure_settings.builds_parent) is not None:
            await anyio.to_thread.run_sync(place_below, parent)
            if self.monitor is not None:
                self.monitor.build_memory_fn = self.build_memory_sampler()
        else:
            # Before pynixd grows: the kernel can swap out what it got in the cgroup that it started in.
            await anyio.to_thread.run_sync(builds)
        settings = self.pressure_settings
        other_end = None if settings.machine_memory_socket is None else Request(settings.machine_memory_socket)
        if (floor := self.memory_floor) is not None:
            self._background.spawn(memory_floor.keep, floor, settings.others_cgroup, other_end)
            if (request := self.pressure_settings.pod_request) is not None:
                from .pod_request import follow  # noqa: PLC0415 -- kr8s, for a builder pod only

                self._background.spawn(follow, request)
        if (hold := self.pressure_settings.swap_hold) is not None:
            if other_end is not None:
                self._background.spawn(other_end.hold_swap)
            else:
                self._background.spawn(swap_hold.keep, hold.swappiness, hold.lru_gen, hold.saved)
        if self.pressure_settings.yield_cpu:
            self._background.spawn(cpu_yield.keep, self.pressure_settings.yield_cpu_least_cores)
        if (wait := self.pressure_settings.yield_disk_ms) is not None:
            give = disk_yield.Give(
                wait,
                slowdown=self.pressure_settings.yield_disk_slowdown,
                least_bytes=self.pressure_settings.yield_disk_least_mb * 1024 * 1024,
                least_ios=self.pressure_settings.yield_disk_least_ios,
            )
            self._background.spawn(disk_yield.keep, await self.builds_write_to(), give)
        self.build_dir = await self._configured_build_dir()
        await super().start(sync_paths=sync_paths)

    async def _configured_build_dir(self) -> Path | None:
        configured = (await self.read_nix_config()).get("build-dir", {}).get("value")
        return Path(configured) if configured else None

    async def builds_write_to(self) -> Path:
        """Where the disk limit is: the build directories' volume with ``build-dir`` set, else the store's.

        On the store's file system the limit makes others wait for the data of the builds. A store that others write too
        gives the build directories a volume of their own.
        """
        if (configured := await self._configured_build_dir()) is None:
            return self.layout.real_store_dir
        await anyio.Path(configured).mkdir(parents=True, exist_ok=True)
        return configured

    @property
    def probes_own_builder(self) -> bool:
        """Whether :class:`EngineStore` proves what this store builds; not with ``probe: false`` or a ``feature_matrix``."""
        return self._probe

    async def _prepare(self) -> None:
        self.nix_version = await read_nix_version(self.nix_bin, nix_environment(self.layout, self.extra_env))
        # `WorkerProto::latest` of Nix 2.34 has no features (`worker-protocol.cc:17` of 2.34).
        if self._on_sqlite and not nix_at_least(self.nix_version, 2, 35):
            self._features = set()

    async def ensure_daemon(self) -> None:
        """There is no daemon to start or reach."""

    def _refuse(self, what: str) -> NoDaemonError:
        return NoDaemonError(str(self.store_id), what)

    async def call(
        self,
        request: WireRequest,
        suppress_last: bool = False,
        raise_on_error: bool = False,
        skip_probe: bool = False,
    ) -> Any:
        raise self._refuse(type(request).__name__)

    async def execute(
        self,
        request: WireRequest,
        suppress_last: bool = False,
        skip_probe: bool = False,
        mark: bool = True,
    ) -> Any:
        if not skip_probe:
            await self.probe()
        raise self._refuse(type(request).__name__)

    async def create_conn(self) -> Connection:
        raise self._refuse("a connection to the daemon")

    @contextlib.asynccontextmanager
    async def build_conn(self, options: SetOptionsRequest | None = None) -> AsyncIterator[Connection]:
        raise self._refuse("a connection to the daemon")
        yield  # pragma: no cover  # an async generator needs a yield; the raise comes first

    @contextlib.asynccontextmanager
    async def transfer_conn(self, options: SetOptionsRequest | None = None) -> AsyncIterator[Connection]:
        raise self._refuse("a connection to the daemon")
        yield  # pragma: no cover  # an async generator needs a yield; the raise comes first

    async def answer_handshake(self) -> None:
        raise self._refuse("a connection to the daemon")

    async def op_sign_path_info(self, request: Any, suppress_last: bool = False, conn: Connection | None = None) -> Any:
        raise self._refuse(type(request).__name__)

    async def op_is_valid_path(self, request: Any, suppress_last: bool = False) -> Any:
        raise self._refuse(type(request).__name__)

    async def op_query_path_info(self, request: Any, suppress_last: bool = False) -> Any:
        raise self._refuse(type(request).__name__)

    async def op_query_path_from_hash_part(self, request: Any, suppress_last: bool = False) -> Any:
        raise self._refuse(type(request).__name__)

    async def op_query_valid_paths(self, request: Any, suppress_last: bool = False) -> Any:
        raise self._refuse(type(request).__name__)

    async def op_nar_from_path(self, request: Any, suppress_last: bool = False) -> Any:
        raise self._refuse(type(request).__name__)
