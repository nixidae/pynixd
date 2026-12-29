"""The stores a trusted client names in its ``builders`` setting.

nix-daemon reads a trusted client's ``builders`` in place of its own, and its
build hook sends that client's builds to those machines (``daemon.cc:234``,
``build-remote.cc``). pynixd opens a store for each machine and places the
client's builds on those stores and the local store only. A build of any
other client never goes to such a store.

A line ``pynixd-pool://NAME`` names a provisioning pool, not a machine: the
client's builds may go to that pool's builders, and a waiting one launches
a builder there, though it lacks the pool's :obj:`mandatory_features`, all but
``unsandboxed`` (:attr:`ProvisioningPoolSettings.allow_no_chroot`). The
other columns of such a line are not read. nixidae/nixidae#1198.

An empty ``builders``, or one that names no machine, keeps the client's builds
on the local store, as in Nix (``Scheduler.reach``).
"""

from __future__ import annotations

import hashlib
import time
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Final
from urllib.parse import urlencode

import anyio
import structlog

from nix_daemon_protocol.ids import StoreId

from .config import LocalSocketStoreSpec, SSHSubprocessStoreSpec
from .machines import Machine, MachinesError, parse_config
from .store.base import get_current_system
from .store_url import SSH_NG_BUILDER_CONNECT_TIMEOUT, StoreReference, spec_for

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable

    from .config import PynixdSettings, StoreSpecBase
    from .store.base import Store

log = structlog.get_logger(__name__)

_LOCAL_SCHEMES = frozenset({"local"})

POOL_SCHEME = "pynixd-pool"
"""The scheme of a ``builders`` line that names a provisioning pool."""


@dataclass(frozen=True, slots=True)
class SessionTarget:
    """Where a client's ``builders`` lets its builds go, besides the local store."""

    stores: frozenset[StoreId]
    pools: tuple[str, ...] = ()


class SessionBuilderError(MachinesError):
    """A machine of ``builders`` that pynixd opens no store for."""


_CLIENT_TUNING: Final = frozenset({"max-connections", "max-connection-age", "path-info-cache-size"})
"""Settings of Nix's store client that change no answer (``remote-store.hh:36``, ``store-api.hh:286``).

NIX-DEVIATION (#27): pynixd accepts them and does not follow them: it sizes and ages its pools by the machine's
``maxJobs`` and its own settings. A builder whose URL sets one works, where a refusal would stop the build. Measure a
builder that needs its own limit to reverse this. nixidae/nixidae#2306.
"""


def _features(machine: Machine) -> set[str]:
    return set(machine.supported_features | machine.mandatory_features)


def _slots(machine: Machine) -> dict[str, object]:
    """``maxJobs``, column 4, as the store's build slots: one connection more serves transfers."""
    return {"max_connections": max(1, machine.max_jobs) + 1, "transfer_connections": 1}


def _local_root(machine: Machine) -> str | None:
    """The store root a machine names on this host, or ``None`` for another host.

    ``ssh-ng://localhost`` is Nix's fake SSH (``ssh.cc:84``): Nix runs the far
    command on this host with no SSH, so the store is ``remote-store`` here.
    """
    ref = machine.reference
    if ref.scheme in _LOCAL_SCHEMES:
        return ref.path or "/"
    if ref.scheme == "ssh-ng" and ref.authority == "localhost":
        return ref.params.get("remote-store", "/")
    return None


def builder_spec(machine: Machine, settings: PynixdSettings, nix_bin: str) -> StoreSpecBase:
    """The store spec of one machine; :exc:`SessionBuilderError` for a machine pynixd cannot open."""
    systems = set(machine.systems)
    features = _features(machine)
    digest = hashlib.sha256(repr((machine.store_uri, sorted(machine.params.items()))).encode()).hexdigest()[:12]
    store_id = StoreId(f"session-{digest}")
    common: dict[str, object] = {
        "store_id": store_id,
        "systems": systems,
        "system_features": features,
        "mandatory_features": set(machine.mandatory_features),
        "monitor": False,
        "probe": False,
        "gc_enabled": False,
        # The daemon's settings, as `PynixdSettings.to_stores` gives a configured store.
        "settings": settings,
        **_slots(machine),
    }

    root = _local_root(machine)
    if root is not None:
        inner = StoreReference.parse(root)
        if Path(inner.path) == Path("/"):
            # The machine's own store: Nix reaches it through the machine's daemon, and so does pynixd.
            return LocalSocketStoreSpec.model_validate(
                {**common, "store_path": Path("/"), "managed": False, "nix_bin": nix_bin}
            )
        # The store URL's `system-features` (`completeStoreReference`) is what that store builds; the
        # machine's column is what Nix sends it. A build needs both.
        if inner_features := inner.params.get("system-features"):
            common["system_features"] = features & set(inner_features.split())
        return LocalSocketStoreSpec.model_validate(
            {**common, "store_path": Path(inner.path), "managed": True, "nix_bin": nix_bin}
        )

    ref = machine.reference
    if ref.scheme == "ssh-ng":
        params = {k: v for k, v in ref.params.items() if k != "system-features" and k not in _CLIENT_TUNING}
        url = f"ssh-ng://{ref.authority}{ref.path}"
        if params:
            url += "?" + urlencode(params, safe="/:@?=")
        spec = spec_for(url)
        if not isinstance(spec, SSHSubprocessStoreSpec):
            raise SessionBuilderError(f"pynixd cannot open the builder '{machine.store_uri}'")
        return spec.model_copy(
            update={
                **common,
                "known_hosts": spec.known_hosts,
                "default_connect_timeout": SSH_NG_BUILDER_CONNECT_TIMEOUT,
                "no_schedule": False,
                "priority": 1.0,
            }
        )

    # NIX-DEVIATION (#27): `Machine::openStore` (`machines.cc:95`) opens any
    # store Nix knows. pynixd builds on a local root and on `ssh-ng://` only;
    # `ssh://` is the legacy serve protocol, below pynixd's protocol floor of
    # 1.35. The cost is an error for such a builder. Measure a client that
    # needs one to reverse this.
    raise SessionBuilderError(
        f"pynixd cannot build on '{machine.store_uri}': it builds on a local store and on ssh-ng:// only"
    )


class SessionBuilders:
    """The stores of every ``builders`` value a trusted client sent, opened once each.

    :meth:`reap` closes a store that no open session names and no unfinished build
    may use, once it has been so for :attr:`~PynixdSettings.session_builder_linger` seconds.
    nixidae/nixidae#1243.
    """

    def __init__(
        self,
        settings: PynixdSettings,
        nix_bin: str,
        add_store: Callable[[Store], Awaitable[bool]],
        remove_store: Callable[[StoreId], Awaitable[None]],
        live_values: Callable[[], Iterable[str]],
        pending_builders: Callable[[], Awaitable[Iterable[frozenset[StoreId] | None]]],
        *,
        enforce_sandbox: bool = False,
    ) -> None:
        self.settings = settings
        self.nix_bin = nix_bin
        self._add_store = add_store
        self._remove_store = remove_store
        self._live_values = live_values
        self._pending_builders = pending_builders
        self._enforce_sandbox = enforce_sandbox
        self._by_value: dict[str, SessionTarget] = {}
        self._open: dict[StoreId, Store] = {}
        self._last_needed: dict[StoreId, float] = {}
        # Held across a close too: a store id is a digest of its machine, so a
        # reopen during the close registers a store that the close then forgets.
        self._lock = anyio.Lock()

    def named_pools(self, names: Iterable[str]) -> tuple[str, ...]:
        """*names* as provisioning pools, in the order of the settings; raises :exc:`SessionBuilderError` for a name no
        pool has."""
        wanted = frozenset(names)
        known = [pool.name for pool in self.settings.provisioning.pools]
        for name in sorted(wanted.difference(known)):
            raise SessionBuilderError(f"pynixd has no provisioning pool '{name}'")
        return tuple(name for name in known if name in wanted)

    async def stores_for(self, builders: str) -> SessionTarget | None:
        """The stores and pools of *builders*, or ``None`` when it names neither; raises :exc:`MachinesError`."""
        async with self._lock:
            known = self._by_value.get(builders)
            if known is not None:
                now = time.monotonic()
                for store_id in known.stores:
                    self._last_needed[store_id] = now
                return known
            # `Machine::parseConfig({settings.thisSystem}, ...)`, `worker.cc:352`. In a thread: an `@<file>` line reads
            # a file.
            machines = await anyio.to_thread.run_sync(parse_config, {get_current_system()}, builders)
            if not machines:
                return None
            ids: set[StoreId] = set()
            pools: tuple[str, ...] = ()
            for machine in machines:
                if machine.reference.scheme == POOL_SCHEME:
                    pools = self.named_pools([*pools, machine.reference.authority])
                    continue
                if self._enforce_sandbox:
                    # Whichever machine it names: an SSH address may lead back to this one, and the client chooses
                    # the program that runs there (`remote-program`).
                    raise SessionBuilderError(
                        f"pynixd does not build on '{machine.store_uri}': its store builds only in the sandbox "
                        "('enforce_sandbox'), so a client names no builder but this pynixd's own pools"
                    )
                spec = builder_spec(machine, self.settings, self.nix_bin)
                if spec.store_id is None:
                    raise SessionBuilderError(f"no store id for '{machine.store_uri}'")
                if spec.store_id not in self._open:
                    await anyio.to_thread.run_sync(spec.load_backend)
                    store = spec.to_store(spec.store_id)
                    store.session_only = True
                    if not await self._add_store(store):
                        raise SessionBuilderError(f"pynixd cannot open the builder '{machine.store_uri}'")
                    log.info("session_builder_opened", store_id=spec.store_id, uri=machine.store_uri)
                    self._open[spec.store_id] = store
                self._last_needed[spec.store_id] = time.monotonic()
                ids.add(spec.store_id)
            result = SessionTarget(frozenset(ids), pools)
            self._by_value[builders] = result
            return result

    async def run(self) -> None:
        """Reap every half linger, so a store closes within one and a half lingers of its last need."""
        while True:
            await anyio.sleep(max(self.settings.session_builder_linger / 2, 1.0))
            await self.reap(time.monotonic())

    async def reap(self, now: float) -> list[StoreId]:
        """Close each store unneeded for the linger, and answer which ones it closed."""
        linger = self.settings.session_builder_linger
        async with self._lock:
            needed: set[StoreId] = set()
            for value in self._live_values():
                target = self._by_value.get(value)
                needed |= target.stores if target is not None else frozenset()
            for builders in await self._pending_builders():
                needed |= builders or frozenset()
            closed: list[StoreId] = []
            for store_id in list(self._open):
                if store_id in needed:
                    self._last_needed[store_id] = now
                elif now - self._last_needed.get(store_id, now) >= linger:
                    closed.append(store_id)
            for store_id in closed:
                del self._open[store_id]
                self._last_needed.pop(store_id, None)
                self._by_value = {v: t for v, t in self._by_value.items() if store_id not in t.stores}
                await self._remove_store(store_id)
                log.info("session_builder_closed", store_id=store_id)
            return closed
