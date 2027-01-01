"""Substituter URLs, and the backends that stand for the ones a client names.

A client's ``substituters`` setting replaces the daemon's list: the Nix client
folds ``extra-substituters`` into it before it sends ``SetOptions``
(``Config::set``, ``configuration.cc:27``). For an untrusted client the handler
has already kept only the trusted ones (:func:`trust.restrict_overrides`).
"""

from __future__ import annotations

import functools
import math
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
from .store_start import SharedStarts, start_limit
from .store_url import reference_key, substituter_spec

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Sequence
    from contextlib import AbstractAsyncContextManager

    from anyio.abc import TaskStatus

    from nix_daemon_protocol.valid_path_info import ValidPathInfo

    from .config import PynixdSettings
    from .store import Store
    from .store.binary_cache import BinaryCacheStore

log = structlog.get_logger(__name__)


class Substituter:
    """A store and its policy as a substituter (``docs/design/store-architecture.md``, "Substituters").

    The spec makes it (:meth:`StoreSpecBase.to_substituter`), one for each backend, where the backend is made: the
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
        """Nix's ``priority``: a lower number is asked first, and the listed order breaks a tie."""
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
    """A binary cache as a substituter: its ``nix-cache-info`` and its own key decide what the spec leaves open."""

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
        """*vouches* lets the cache's own key admit a path (:meth:`vouches_for`)."""
        super().__init__(
            cache, priority=priority, trusted=trusted, asked_last=asked_last, joins_every_client=joins_every_client
        )
        self._cache = cache
        self._priority_given = priority_given
        self._vouches = vouches

    @property
    def priority(self) -> float:
        """``nix-cache-info`` only sets the default: ``?priority=`` wins (``binary-cache-store.cc:66``)."""
        if self._priority_given or "Priority" not in self._cache.cache_info:
            return self._priority
        return float(self._cache.cache_info["Priority"])

    @property
    def opened(self) -> bool:
        """A binary cache whose ``nix-cache-info`` failed is in no substituter list."""
        return self._cache.opened

    def vouches_for(self, info: ValidPathInfo) -> bool:
        key = self._cache.own_key
        if not self._vouches or key is None:
            return False
        return check_signatures(info, {key.name: key}, self._cache.store_dir) > 0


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
    ) -> None:
        self._settings = settings
        self._now = now
        self._made: dict[object, Substituter] = {}
        self._dropped: set[object] = set()
        self._left_out: set[str] = set()
        self._unopened: dict[object, Cooldown] = {}
        self._held = Background("ClientSubstituters")
        self._starts: SharedStarts[object, Substituter | None] = SharedStarts(self._held.spawn)

    def running(self) -> AbstractAsyncContextManager[None]:
        """Hold the backends open for the body of this block; outside it none is made."""
        return self._held.running()

    async def resolve(self, urls: Sequence[str], configured: Iterable[Substituter]) -> tuple[Substituter, ...]:
        """A backend for each of *urls*, in order; a URL with no backend is left out.

        *configured* is the store's own list, opened or not.
        """
        backends = {key: store for store in configured if (key := store.store.reference_key) is not None}
        resolved: list[Substituter] = []
        for url in urls:
            key = reference_key(url)
            if key in self._dropped:
                continue
            if (cooldown := self._unopened.get(key)) is not None and cooldown.cooling:
                continue
            store = await self._backend(url, backends)
            if store is None or not store.opened:
                continue
            if store not in resolved:
                resolved.append(store)
        return tuple(resolved)

    async def _backend(self, url: str, backends: dict[object, Substituter]) -> Substituter | None:
        """The backend for *url*, or ``None`` when it has none now: it does not open, or its start failed."""
        key = reference_key(url)
        if key is None:
            self._warn_left_out(url)
            return None
        if (known := backends.get(key) or self._made.get(key)) is not None:
            return known
        return await self._starts.run(key, functools.partial(self._start, key, url))

    def _warn_left_out(self, url: str) -> None:
        """Nix drops a substituter it cannot open, with a warning (`store-registration.cc:88`), and the op answers
        without it. Each op asks again, so pynixd warns once."""
        if url not in self._left_out:
            self._left_out.add(url)
            log.warning("client_substituter_left_out", url=display_url(url))

    async def _start(self, key: object, url: str) -> Substituter | None:
        """Start a backend for *url*, within :func:`~pynixd.store_start.start_limit`; a failure is noted here, once."""
        # `substituter_spec` asks whether a `file://` directory is readable.
        spec = await anyio.to_thread.run_sync(lambda: substituter_spec(url, self._settings, prefix="client-"))
        if spec is None:
            self._warn_left_out(url)
            return None
        await anyio.to_thread.run_sync(spec.load_backend)
        if isinstance(spec, BinaryCacheSpecBase):
            spec = spec.model_copy(update={"drop_unopened": True})
        store = spec.to_store(str(spec.store_id))
        seconds = await start_limit(store)
        limit = anyio.CancelScope(deadline=math.inf if seconds is None else anyio.current_time() + seconds)
        try:
            with limit:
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
            return None
        except CacheUnopened:
            # NIX-DEVIATION (#27): `init` throws (`binary-cache-store.cc:48`), and `getDefaultSubstituters`
            # drops the cache with a warning (`store-registration.cc:88`). Nothing remembers that: each Nix
            # daemon worker opens the cache again, 30 s for a dead host. pynixd leaves the cache out for
            # every client while a `Cooldown` runs, and opens it again after. Measure how often a cache
            # opens on the first try after its cooldown to reverse it. nixidae/nixidae#1257.
            log.warning(
                "client_substituter_unopened", url=display_url(url), retry_in=self._cool_down(key), exc_info=True
            )
            return None
        except Exception:
            # Another store opens without a connection: `RemoteStore`'s pool connects on first use
            # (`remote-store.cc:35`), so Nix keeps a dead ssh-ng host.
            # NIX-DEVIATION (#27): Nix keeps the dead store (`remote-store.cc:35`), and each op fails when it
            # uses it. pynixd leaves the backend out for every client while a `Cooldown` runs, and
            # starts it again after: the op answers without that substituter. Measure how often a start
            # succeeds on the first try after its cooldown to reverse it. nixidae/nixidae#1665.
            log.warning(
                "client_substituter_start_failed", url=display_url(url), retry_in=self._cool_down(key), exc_info=True
            )
            return None
        if limit.cancelled_caught:
            log.warning(
                "client_substituter_start_failed",
                url=display_url(url),
                retry_in=self._cool_down(key),
                error=f"its start took longer than {seconds:g} s",
            )
            return None
        self._unopened.pop(key, None)
        substituter = spec.to_substituter(store)
        self._made[key] = substituter
        return substituter

    def _cool_down(self, key: object) -> float:
        """Count a failed start of *key*, and return the wait before the next one."""
        return self._unopened.setdefault(key, Cooldown(now=self._now)).failed()

    async def _hold(self, key: object, store: Store, url: str, *, task_status: TaskStatus[None]) -> None:
        """Keep *store* open, its loops in its own ``async with``, as :meth:`Server._host_store` does.

        A failure before the start raises to :meth:`_start`. One after it drops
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
        return self._cool_down(reference_key(url))

    def substituters(self) -> tuple[Substituter, ...]:
        return tuple(self._made.values())

    async def close(self) -> None:
        await self._held.aclose()
        self._made.clear()
