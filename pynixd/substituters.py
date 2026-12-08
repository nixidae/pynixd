"""Substituter URLs, and the backends that stand for the ones a client names.

A client's `substituters` setting replaces the daemon's list: the Nix client
folds `extra-substituters` into it before it sends `SetOptions`
(`Config::set`, `configuration.cc:27`). For an untrusted client the handler
has already kept only the trusted ones (`trust.restrict_overrides`).
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING

import anyio
import anyio.to_thread
import structlog

from nix_daemon_protocol.ids import StoreId
from pynixd_store.background import Background
from pynixd_store.signing import check_signatures
from pynixd_store.url import display_url

from .config import BinaryCacheSpecBase
from .cooldown import Cooldown
from .exceptions import CacheUnopened, StoreDirMismatch
from .store.abilities import BuildingStore
from .store.base import unmarked
from .store_url import reference_key, substituter_spec

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Sequence
    from contextlib import AbstractAsyncContextManager

    from anyio.abc import TaskStatus

    from nix_daemon_protocol.derived_path import DerivedPath
    from nix_daemon_protocol.query_missing import QueryMissingResponse
    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd_store.store_path import StorePath

    from .config import PynixdSettings
    from .store import Store
    from .store.binary_cache import BinaryCacheStore

log = structlog.get_logger(__name__)


class Substituter:
    """A store and its policy as a substituter (`docs/design/store-architecture.md`, "Substituters").

    The spec makes it (`StoreSpecBase.to_substituter`), one for each backend, where the backend is made: the
    queue's lists compare substituters by identity.
    """

    __slots__ = ("_priority", "asked_last", "joins_every_client", "store", "trusted")

    def __init__(
        self,
        store: Store,
        *,
        priority: float,
        trusted: bool,
        asked_last: bool = False,
        joins_every_client: bool = False,
    ) -> None:
        self.store = store
        self._priority = priority
        self.trusted = trusted
        """Whether a substitution takes this store's paths with no signature check."""
        self.asked_last = asked_last
        """Whether a substitution asks this store only after every other one missed the path."""
        self.joins_every_client = joins_every_client
        """Whether this substituter joins the list of a client that names its own: no client can name it by URL."""

    def __repr__(self) -> str:
        return f"Substituter({self.store.store_id})"

    @property
    def store_id(self) -> StoreId:
        return self.store.store_id

    @property
    def priority(self) -> float:
        """Nix's `priority`: a lower number is asked first, and the listed order breaks a tie."""
        return self._priority

    @property
    def opened(self) -> bool:
        """Whether a query may ask this substituter; a store that is not a binary cache opens with its start."""
        return True

    def vouches_for(self, info: ValidPathInfo) -> bool:
        """Whether this store's own key signed *info*, so a substitution takes it whatever keys the client trusts."""
        del info
        return False


class CacheSubstituter(Substituter):
    """A binary cache as a substituter: its `nix-cache-info` and its own key decide what the spec leaves open."""

    __slots__ = ("_cache", "_priority_given", "_vouches")

    def __init__(
        self,
        cache: BinaryCacheStore,
        *,
        priority: float,
        priority_given: bool,
        trusted: bool,
        asked_last: bool = False,
        joins_every_client: bool = False,
        vouches: bool = False,
    ) -> None:
        """*vouches* lets the cache's own key admit a path (`vouches_for`)."""
        super().__init__(
            cache, priority=priority, trusted=trusted, asked_last=asked_last, joins_every_client=joins_every_client
        )
        self._cache = cache
        self._priority_given = priority_given
        self._vouches = vouches

    @property
    def priority(self) -> float:
        """`nix-cache-info` only sets the default: `?priority=` wins (`binary-cache-store.cc:66`)."""
        if self._priority_given or "Priority" not in self._cache.cache_info:
            return self._priority
        return float(self._cache.cache_info["Priority"])

    @property
    def opened(self) -> bool:
        """A binary cache whose `nix-cache-info` failed is in no substituter list."""
        return self._cache.opened

    def vouches_for(self, info: ValidPathInfo) -> bool:
        key = self._cache.own_key
        if not self._vouches or key is None:
            return False
        return check_signatures(info, {key.name: key}, self._cache.store_dir) > 0


class DaemonSubstitution:
    """The host daemon as a substituter: it fetches into its own store, which holds the served store's files.

    It reaches the substituters pynixd has no backend for (`--substituters file:///...`): the goals send it
    EnsurePath, then read validity in the served store. The substitution twin of the host-daemon builder, with
    the same invariant; it goes at daemonless (`docs/design/store-architecture.md`, "Substituters").
    """

    def __init__(self, daemon: BuildingStore, served: Store) -> None:
        self.daemon = daemon
        self.served = served

    @classmethod
    def of(cls, served: Store) -> DaemonSubstitution | None:
        """The daemon of *served* as a substituter, or `None` when *served* runs no daemon.

        It talks to the daemon itself: a routed store's EnsurePath and QueryMissing reach the daemon on every route.
        """
        daemon = served.daemon_client
        if not isinstance(daemon, BuildingStore):
            return None
        return cls(daemon, served)

    async def ensure_path(self, path: StorePath) -> None:
        """Ask the daemon's substituters for *path*; EnsurePath's error raises, and a miss is one.

        `Store::ensurePath` makes a substitution goal and nothing else, so this never starts a build.
        """
        with unmarked():
            await self.daemon.ensure_path(path)

    async def holds(self, path: StorePath) -> bool:
        """Whether the served store has *path*: the daemon's fetch lands in its files."""
        with unmarked():
            return await self.served.is_valid_path(path)

    async def plan(self, targets: Iterable[DerivedPath]) -> QueryMissingResponse:
        """The daemon's `queryMissing` for *targets*, over the substituters it reaches."""
        with unmarked():
            return await self.daemon.query_missing(targets)


class _StartFailed(Exception):
    """A backend whose start failed on a store with no daemon: it is left out while it cools down."""


class ClientSubstituters:
    """The backends for the substituters clients name, made on first use and kept.

    A backend the daemon's own list made already serves a client that names
    the same substituter, with its caches. Each new one has an id derived
    from its URL, so the queue's caches and health stay keyed the same
    across clients.
    """

    def __init__(
        self,
        settings: PynixdSettings,
        *,
        now: Callable[[], float] = time.monotonic,
        runs_daemon: Callable[[], bool] = lambda: True,
    ) -> None:
        """*runs_daemon* answers whether a Nix daemon takes the ops a backend cannot; it is asked at a failed start."""
        self._settings = settings
        self._now = now
        self._runs_daemon = runs_daemon
        self._made: dict[object, Substituter] = {}
        self._dropped: set[object] = set()
        self._left_out: set[str] = set()
        self._unopened: dict[object, Cooldown] = {}
        self._lock = anyio.Lock()
        self._held = Background("ClientSubstituters")

    def running(self) -> AbstractAsyncContextManager[None]:
        """Hold the backends open for the body of this block; outside it none is made."""
        return self._held.running()

    async def resolve(self, urls: Sequence[str], configured: Iterable[Substituter]) -> tuple[Substituter, ...] | None:
        """A backend for each of *urls*, in order, or `None` when one has none.

        *configured* is the daemon's list, opened or not. `None` sends the
        question to the daemon, which reaches every kind of substituter. With
        no daemon, a URL with no backend is left out, and the answer is never `None`.
        """
        backends = {key: store for store in configured if (key := store.store.reference_key) is not None}
        resolved: list[Substituter] = []
        for url in urls:
            key = reference_key(url)
            if key in self._dropped:
                continue
            if (cooldown := self._unopened.get(key)) is not None and cooldown.cooling:
                continue
            try:
                store = await self._backend(url, backends)
            except (StoreDirMismatch, CacheUnopened, _StartFailed):
                continue
            if store is None:
                if self._runs_daemon():
                    log.debug("client_substituter_only_the_daemon_reaches", url=display_url(url))
                    return None
                # No daemon reaches it either. Nix drops a substituter it cannot open, with a warning
                # (`store-registration.cc:88`), and the op answers without it. Each op asks again, so it warns once.
                if url not in self._left_out:
                    self._left_out.add(url)
                    log.warning("client_substituter_left_out", url=display_url(url))
                continue
            if not store.opened:
                continue
            if store not in resolved:
                resolved.append(store)
        return tuple(resolved)

    async def _backend(self, url: str, backends: dict[object, Substituter]) -> Substituter | None:
        key = reference_key(url)
        if key is None:
            return None
        if (known := backends.get(key) or self._made.get(key)) is not None:
            return known
        # Only a new backend waits here: its `start` reads `nix-cache-info`, 30 s for a dead host.
        async with self._lock:
            if (known := self._made.get(key)) is not None:
                return known
            # `substituter_spec` asks whether a `file://` directory is readable.
            spec = await anyio.to_thread.run_sync(lambda: substituter_spec(url, self._settings, prefix="client-"))
            if spec is None:
                return None
            if isinstance(spec, BinaryCacheSpecBase):
                spec = spec.model_copy(update={"drop_unopened": True})
            store = spec.to_store(str(spec.store_id))
            try:
                await self._held.start(self._hold, key, store, url)
            except StoreDirMismatch:
                # Nix's own refusal (`binary-cache-store.cc:58`): `getDefaultSubstituters` drops the cache
                # with a warning (`store-registration.cc:88`), so the daemon answers without it too.
                # NIX-DEFECT (#23): `HttpBinaryCacheStore::init` (`http-binary-cache-store.cc:69`) skips that
                # check on a hit in the narinfo disk cache, whose row holds the StoreDir unread, so Nix keeps
                # the cache once any client of `/nix/store` has used it. pynixd checks every time; the
                # cache's answers are for paths of another store. nixidae/nixidae#1241.
                log.warning("client_substituter_dropped", url=display_url(url), exc_info=True)
                self._dropped.add(key)
                raise
            except CacheUnopened:
                # NIX-DEVIATION (#27): `init` throws (`binary-cache-store.cc:48`), and `getDefaultSubstituters`
                # drops the cache with a warning (`store-registration.cc:88`). Nothing remembers that: each Nix
                # daemon worker opens the cache again, 30 s for a dead host. pynixd leaves the cache out for
                # every client while a `Cooldown` runs, and opens it again after. Measure how often a cache
                # opens on the first try after its cooldown to reverse it. nixidae/nixidae#1257.
                cooldown = self._unopened.setdefault(key, Cooldown(now=self._now))
                log.warning(
                    "client_substituter_unopened", url=display_url(url), retry_in=cooldown.failed(), exc_info=True
                )
                raise
            except Exception as e:
                # Another store opens without a connection: `RemoteStore`'s pool connects on first use
                # (`remote-store.cc:35`), so Nix keeps a dead ssh-ng host. The daemon answers for this one.
                if self._runs_daemon():
                    log.warning("client_substituter_start_failed", url=display_url(url), exc_info=True)
                    return None
                # NIX-DEVIATION (#27): Nix keeps the dead store (`remote-store.cc:35`), and each op fails when it
                # uses it. pynixd has no daemon here to answer for it, so `None` would fail every substituting op
                # with `NoDaemonError`. It leaves the backend out for every client while a `Cooldown` runs, and
                # starts it again after: the op answers without that substituter. Measure how often a start
                # succeeds on the first try after its cooldown to reverse it. nixidae/nixidae#1665.
                cooldown = self._unopened.setdefault(key, Cooldown(now=self._now))
                log.warning(
                    "client_substituter_start_failed", url=display_url(url), retry_in=cooldown.failed(), exc_info=True
                )
                raise _StartFailed(url) from e
            self._unopened.pop(key, None)
            substituter = spec.to_substituter(store)
            self._made[key] = substituter
            return substituter

    async def _hold(self, key: object, store: Store, url: str, *, task_status: TaskStatus[None]) -> None:
        """Keep *store* open, its loops in its own `async with`, as `Server._host_store` does.

        A failure before the start raises to `_backend`. One after it drops
        this backend alone: a group would cancel every other one.
        """
        started = False
        try:
            async with store:
                started = True
                task_status.started()
                await anyio.sleep_forever()
        except Exception:
            if not started:
                raise
            log.exception("client_substituter_failed", url=display_url(url))
        finally:
            if (made := self._made.get(key)) is not None and made.store is store:
                del self._made[key]

    def start_failed(self, url: str) -> float:
        """Count a failed start of a backend for *url* made elsewhere, and return the wait before one starts here."""
        return self._unopened.setdefault(reference_key(url), Cooldown(now=self._now)).failed()

    def substituters(self) -> tuple[Substituter, ...]:
        return tuple(self._made.values())

    async def close(self) -> None:
        await self._held.aclose()
        self._made.clear()
