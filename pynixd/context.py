"""
Shared application context for pynixd dependencies.
"""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import anyio
import structlog

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId

from ._lazy import ssh_errors
from .build_grant import Grants
from .exceptions import BackendError, InfrastructureError, NoDaemonError, StoreClosed
from .gc_activity import GCActivity
from .session_options import DaemonHeader
from .sessions import ClientSessions
from .ssh_key_sources import KeySources
from .tracing import NO_TRACING, Tracing
from .trust import TrustPolicy

if TYPE_CHECKING:
    from collections.abc import Mapping

    from nix_daemon_protocol.store_path import StorePath
    from pynixd_store.instance_state import InstanceState
    from pynixd_store.local_store_db import LocalStoreDB

    from .builder_spans import BuilderSpans
    from .config import PynixdSettings
    from .end_notice import EndNotice
    from .health import LoopLagMonitor
    from .housekeeping import Housekeeping
    from .kept_spans import SpanStore
    from .placement import StartFailure
    from .provisioning.provisioner import Provisioner
    from .routes import Rule, RulePlugin
    from .scheduler import Scheduler
    from .service import Builds
    from .session_builders import SessionBuilders
    from .signer import Signer
    from .store.base import Store
    from .store.local_daemon import LocalStore
    from .store.s3_binary_cache import S3BinaryCacheStore
    from .store.served import ServedLocalStore


log = structlog.get_logger(__name__)

OUTPUT_LOCATIONS_KEPT = 100_000
"""How many backend locations pynixd remembers: about 20 MB at 200 bytes an entry."""


@dataclass(frozen=True, slots=True)
class StoreStart:
    """A start of *store* that runs now: *since* is its :func:`time.monotonic`, *began* its wall-clock time.

    *began* is what a waiting client reads: a text that does not change from pass to pass, so it is told once.
    """

    store: Store
    since: float
    began: str


class OutputLocations(OrderedDict[str, StoreId]):
    """Where each pulled output lives, the newest :data:`OUTPUT_LOCATIONS_KEPT` of them.

    Every output pynixd ever pulled stayed here, so the map grew for the life
    of the daemon. The local store holds a pulled path anyway; the entry only
    serves a path the local collector removed since. nixidae/nixidae#1003.
    """

    def __setitem__(self, key: str, value: StoreId) -> None:
        super().__setitem__(key, value)
        self.move_to_end(key)
        while len(self) > OUTPUT_LOCATIONS_KEPT:
            self.popitem(last=False)


@dataclass
class PynixdContext:
    """Encapsulates shared services and state for dependency injection.

    All stores (including local) live in ``_stores``. The ``local_store``
    property looks up ``StoreId(\"local\")`` in the dict.
    """

    settings: PynixdSettings
    _stores: dict[StoreId, Store]
    failed_starts: dict[StoreId, StartFailure[Store]] = field(default_factory=dict)
    """Configured stores whose start failed, out of :attr:`_stores`; a build that only one of them could take names its
    error (nixidae/nixidae#1572)."""
    cold_store: S3BinaryCacheStore | None = None
    """The collector's cold tier (:attr:`gc_cold`): the one that serves, else the last one. :class:`Server` sets it. A store
    that fails or stops leaves :attr:`_stores`, and a collector that saw no cold tier then would delete the only copy of a
    path (nixidae/nixidae#2481)."""
    starting: dict[StoreId, StoreStart] = field(default_factory=dict)
    """Stores whose start runs now. The constructor puts every configured store here, so no pass counts one as
    started before :meth:`Server.add_store <pynixd.instance.Server.add_store>` runs; ``pynixd state`` shows them, so
    a start that hangs is named at once (nixidae/nixidae#2377)."""
    _start_ended: anyio.Event = field(default_factory=anyio.Event)
    db: LocalStoreDB | None = None
    """The local store's database as its catalog: the Nix tables and the store's own (liveness, access, held-by)."""
    instance_state: InstanceState | None = None
    """The instance's records (``docs/design/store-architecture.md``, "Data owners"); :meth:`Server.start` sets it over the
    local store's database, and it stays ``None`` when that store has none."""
    signer: Signer | None = None
    """The instance's ``secret-key-files`` (``docs/design/store-architecture.md``, "StoreService"); :meth:`Server.start` sets
    it over a local store pynixd writes, and it stays ``None`` over a daemon alone."""
    scheduler: Scheduler | None = None
    builds: Builds | None = None
    """What builds for the fronts' service (:obj:`service.served`); ``None`` is the goals. A build pod forwards to central."""
    session_builders: SessionBuilders | None = None
    """The stores of trusted clients' ``builders``; :class:`Server` sets it."""
    rule_plugin: RulePlugin | None = None
    """What reads a rule (``rules.plugin``); :class:`Server` loads it."""
    host_rules: tuple[Rule, ...] = ()
    """``rules.files``, which :class:`Server` reads at its start."""
    provisioner: Provisioner | None = None
    """The builders it launches, for ``pynixd state``; set when ``provisioning.pools`` is."""
    trust: TrustPolicy = field(default_factory=TrustPolicy)
    """Who may connect over the Unix listener, and who is trusted.

    :meth:`Server.start` replaces the default with what the local store's Nix reads.
    """
    daemon_header: DaemonHeader = field(default_factory=DaemonHeader)
    """The header settings the local store's Nix has, under a remote client's ``SetOptions``; :meth:`Server.start` reads it."""
    tracing: Tracing = NO_TRACING
    """The spans of client operations; :meth:`Server.start` sets it when ``tracing.endpoint`` is set."""
    sessions: ClientSessions = field(default_factory=ClientSessions)
    """Established client sessions, for the shutdown path.

    :meth:`DaemonProxy.run` registers each session on entry and unregisters on
    exit; :meth:`Server.close` answers and closes them after closing the
    listeners. Issue #64.
    """
    leaving: anyio.Event = field(default_factory=anyio.Event)
    """Set by :meth:`Server.leave`: this process takes no new work and ends."""
    housekeeping: Housekeeping | None = None
    """What this machine does for its pool after its builds; :class:`Server` sets it on a machine with a bucket."""
    end_notice: EndNotice | None = None
    """When the provider of this machine ends it; :class:`Server` sets it on a machine that dials a controller."""
    builder_spans: BuilderSpans | None = None
    """What fetches the spans of rented machines; :class:`Server` sets it with ``tracing.builders``."""
    kept_spans: SpanStore | None = None
    """The spans of this machine for the controller that rented it; :class:`Server` sets it where no collector is named."""
    gc_activity: GCActivity = field(default_factory=GCActivity)
    """What the collector does now and did last, for ``pynixd state``."""
    loop_lag: LoopLagMonitor | None = None
    """The event loop's stalls, for ``pynixd state``; :class:`Server` sets it."""
    grants: Grants = field(default_factory=Grants)
    """The SSH keys of central's build pods, each granted one derivation (nixidae/nixidae#1560, spike)."""
    key_sources: KeySources = field(default_factory=KeySources)
    """The SSH keys that plugins name (:attr:`server_plugins`)."""
    output_locations: dict[str, StoreId] = field(default_factory=OutputLocations)
    """The backend that built each output pynixd pulled.

    The local store can lose the path to a collection while the backend still
    holds it, and pynixd then serves reads from there. Every part of pynixd that asks
    "does this path exist" must consult this map as well as the local store,
    or it reports a path that pynixd can serve as missing.
    """

    def store_for_output_path(self, path: str) -> Store | None:
        """The store a builder built *path* into (:attr:`Builder.builds_into`), or ``None`` when no backend holds it.

        ``None`` means only that this map does not know the path. The local
        store may still hold it, and the caller asks the local store itself.

        This lives on the context, and not on :class:`DaemonProxy`, because both the
        proxy and the goal engine have to ask the question. It was a method of
        the proxy alone, so :class:`EnsureDerivedPathGoal` could not reach it and
        reported every backend-resident path as invalid -- issue nixidae/nixidae#199.
        """
        store_id = self.output_locations.get(path)
        if store_id is None:
            return None
        store = self._stores.get(store_id)
        # A store with no builder builds nothing, so a mapping to its id is another store's: an HTTP binary cache
        # that took the id of a builder that left.
        return None if store is None or store.local_builder is None else store

    async def backend_holds(self, paths: set[StorePath]) -> set[StorePath]:
        """Those of *paths* the backend :attr:`output_locations` names for each still holds.

        A mapping the backend denies is dropped. Nothing answers "valid" from the map alone: a backend that lost
        the path made ``IsValidPath`` say "valid" while ``QueryPathInfo`` said "not valid" (nixidae/nixidae#1381),
        and a goal read success and failed on the first read (nixidae/nixidae#1382).
        """
        by_store: dict[int, tuple[Store, set[StorePath]]] = {}
        for path in paths:
            store = self.store_for_output_path(str(path))
            if store is not None:
                by_store.setdefault(id(store), (store, set()))[1].add(path)
        held: set[StorePath] = set()
        for store, asked in by_store.values():
            try:
                found = await store.query_valid_paths(asked)
            except (
                TimeoutError,
                BackendError,
                InfrastructureError,
                NoDaemonError,
                StoreClosed,
                OSError,
                EOFError,
                *ssh_errors(),
            ) as error:
                # Unreachable is not "lost": the mapping stays for a later read.
                log.warning("output_location_unreachable", store_id=store.store_id, error=str(error))
                continue
            held |= found
            for path in asked - found:
                self.forget_output(str(path), store)
        return held

    def forget_output(self, path: str, store: Store) -> None:
        # Only this store's mapping: a build elsewhere may have remapped the
        # path while the read waited.
        if self.output_locations.get(path) != store.store_id:
            return
        log.info("output_location_stale", path=path, store_id=store.store_id)
        del self.output_locations[path]

    @property
    def local_store(self) -> LocalStore | ServedLocalStore:
        """The primary local Nix daemon store for this context."""
        return self._stores[LOCAL_STORE_ID]  # type: ignore[return-value]

    @property
    def stores(self) -> Mapping[StoreId, Store]:
        """Read-only view of the stores, the local one included.

        A configured store is here from construction, before its start ends, so its id stays its own and set-up
        code finds it. A reader that sends work to a store asks :meth:`started` first
        (``docs/design/store-architecture.md``, "The start of the stores").
        """
        return self._stores

    def started(self, store: Store) -> bool:
        """Whether *store*'s start has ended: a store whose start runs takes no build and answers no query.

        Ended, not succeeded: a store whose start failed is out of :attr:`stores` and in :attr:`failed_starts`.
        By identity: a reverse builder that reconnects starts a new store under the id the old one still serves.
        """
        start = self.starting.get(store.store_id)
        return start is None or start.store is not store

    async def until_started(self, store: Store) -> None:
        """Wait until :meth:`started` holds for *store*; the start limit, or the store's own start, ends the wait."""
        while not self.started(store):
            await self._start_ended.wait()

    def start_ended(self) -> None:
        """Wake :meth:`until_started`: a start has ended, or its store took its place in :attr:`stores`."""
        self._start_ended.set()
        self._start_ended = anyio.Event()
