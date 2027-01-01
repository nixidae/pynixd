"""What a store can do beyond :class:`Store`: one stateless class per ability (``docs/design/store-architecture.md``).

Each ability inherits :class:`Store`, as Nix's ``GcStore : virtual Store`` does, and has no :meth:`__init__` and no field, so a
class may inherit several with no order to get wrong. A class inherits the abilities it has; a store that lacks
one is not an instance of it. ``isinstance(store, Ability)`` asks, and :func:`require` asks and refuses with Nix's
message (``store-cast.hh``). Nix refuses after ``startWork``, so the op fails and the session stays.

An ability with no method yet marks an op the store answers through :meth:`execute`; its methods come with the steps
of the design.
"""

from __future__ import annotations

from abc import abstractmethod
from dataclasses import dataclass
from typing import TYPE_CHECKING, ClassVar

from ..exceptions import PynixdError
from .base import Store

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Set as AbstractSet
    from pathlib import Path

    from nix_daemon_protocol.derived_path import DerivedPath
    from nix_daemon_protocol.query_missing import QueryMissingResponse
    from nix_daemon_protocol.signature import Signature
    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd_store.collect import OnDelete
    from pynixd_store.gc import GarbagePlanner
    from pynixd_store.source import Source
    from pynixd_store.store_path import StorePath

    from ..serde import Realisation

    # Holds one path against a collection, as Nix's `addTempRoot` does.
    type Root = Callable[[str], Awaitable[None]]


class Unsupported(PynixdError):
    """A store lacks the ability an op needs: Nix's ``require<T>`` (``store-cast.hh``)."""


class Ability(Store):
    """The root of the abilities; never a store's class on its own."""

    operation_name: ClassVar[str]
    """What Nix calls the ability in its refusal (``T::operationName``)."""


def require[A: Ability](store: Store, ability: type[A]) -> A:
    """*store* as *ability*, or :exc:`Unsupported` with Nix's text: "%s not supported by store '%s'"."""
    if not isinstance(store, ability):
        raise Unsupported(f"{ability.operation_name} not supported by store '{store.human_readable_uri()}'")
    return store


class WritableStore(Ability):
    """Adds paths and realisations: Nix's ``Store`` writes, which a read-only store refuses."""

    operation_name = "Writing to the store"

    @abstractmethod
    async def add_to_store(
        self, info: ValidPathInfo, source: Source, *, repair: bool = False, dont_check_sigs: bool = False
    ) -> None:
        """Nix's ``addToStore(info, source)``: the path *info* names, its NAR read from *source*."""

    async def add_multiple_to_store(
        self,
        count: int,
        paths: AsyncIterator[tuple[ValidPathInfo, Source]],
        *,
        repair: bool = False,
        dont_check_sigs: bool = False,
    ) -> None:
        """Nix's ``addMultipleToStore``: *count* paths, each NAR read to its end before the next path.

        Here each path goes through :meth:`add_to_store` in the order *paths* gives, as ``Store::addMultipleToStore``
        does (``store-api.cc:220``); a daemon takes them as one op 44.
        """
        del count
        async for info, nar in paths:
            await self.add_to_store(info, nar, repair=repair, dont_check_sigs=dont_check_sigs)

    @abstractmethod
    async def register_drv_output(
        self, realisation: Realisation, drv_path: StorePath, *, check_sigs: bool = True
    ) -> None:
        """Nix's ``registerDrvOutput``: *realisation* of an output of *drv_path*.

        *check_sigs* is Nix's ``CheckSigs``: false for what this pynixd built or found valid itself, true for what
        anybody else says. A store that checks no entry takes both.
        """

    @abstractmethod
    async def add_text_to_store(
        self, name: str, text: bytes, references: AbstractSet[str], *, root: Root | None = None
    ) -> str:
        """Nix's ``addTextToStore``: put a text file in the store, and answer the path it took.

        *text* is bytes, so that a caller with a large one encodes it off the event loop. *root* holds the path
        against a collection. A store on this machine calls it before it looks for the path.
        """


class IndexedStore(Ability):
    """Answers questions over every path: Nix's base ``Store`` refuses them (``store-api.hh:503``, ``:575``)."""

    operation_name = "Querying all paths"

    @abstractmethod
    async def query_all_valid_paths(self) -> set[StorePath]:
        """Nix's ``queryAllValidPaths``."""


class BuildingStore(Ability):
    """Builds and substitutes for its client: Nix's ``RemoteStore`` forwards these to its daemon."""

    operation_name = "Building"

    @abstractmethod
    async def ensure_path(self, path: StorePath) -> None:
        """Nix's ``ensurePath``: substitute *path* when the store lacks it."""

    @abstractmethod
    async def query_missing(self, targets: Iterable[DerivedPath]) -> QueryMissingResponse:
        """Nix's ``queryMissing``: what *targets* need built, substituted, or cannot be known."""


class LocalFSStore(Ability):
    """Its paths are files on this machine: Nix's ``LocalFSStore``."""

    operation_name = "Local Filesystem Store"

    @abstractmethod
    def files_of(self, path: StorePath) -> Path:
        """Where *path*'s files are on this machine."""


class InPlaceStore(Ability):
    """A substituter whose paths' files are already in the local store: a substitution registers them, and writes
    and deletes no file. pynixd's own (nixidae/nixidae#1975)."""

    operation_name = "Substituting in place"

    @abstractmethod
    async def closure_infos(self, path: StorePath) -> list[ValidPathInfo]:
        """The info of each path in *path*'s closure, *path* included."""


class GcStore(Ability):
    """Collects garbage and keeps roots: Nix's ``GcStore`` and ``IndirectRootStore``."""

    operation_name = "Garbage collection"


@dataclass(frozen=True, slots=True)
class DeadDeleted:
    """What :meth:`PolicyGcStore.delete_dead` deleted of the paths it was given."""

    deleted: frozenset[str]
    freed: int
    failed: bool
    """An error stopped the collection; the paths before it are gone, and :attr:`freed` is ``0``."""


class PolicyGcStore(GcStore):
    """Collects by pynixd's policy (age, liveness, held-by): pynixd's ops 101 and 110."""

    operation_name = "Garbage collection by policy"

    @abstractmethod
    def garbage_planner(self) -> GarbagePlanner:
        """What PolicyGC reads of this store: its roots, its database, and the disk that holds its files."""

    @abstractmethod
    async def delete_dead(self, paths: list[str], on_delete: OnDelete | None = None) -> DeadDeleted:
        """Nix's ``DELETE_DEAD`` within *paths*: each one no root, temporary root or unnamed referrer needs.

        One collection for all of *paths*: the lock, the roots socket and the walk of the roots once. A path
        that something still needs stays, where ``DELETE_SPECIFIC`` would refuse the whole request. So does a
        path that a client was told of a short time ago (:mod:`pynixd_store.asked`).
        *on_delete* gets each path once it is gone, and the client then gets no line per path.
        """


class LogStore(Ability):
    """Keeps build logs: Nix's ``LogStore``."""

    operation_name = "Build log storage and retrieval"


class SignatureStore(Ability):
    """Takes signatures for its paths: Nix's ``Store::addSignatures``."""

    operation_name = "Adding signatures"

    @abstractmethod
    async def add_signatures(self, path: StorePath, sigs: Iterable[Signature]) -> None:
        """Nix's ``addSignatures``: merge *sigs* into the signatures of *path*."""


class VerifyStore(Ability):
    """Checks its paths against its database: Nix's ``Store::verifyStore``."""

    operation_name = "Verifying the store"


class OptimiseStore(Ability):
    """Links identical files: Nix's ``Store::optimiseStore``."""

    operation_name = "Optimising the store"


class NarHashIndex(Ability):
    """Finds a path by its NAR hash: what the HTTP cache's ``/nar/<hash>`` needs. pynixd's own."""

    operation_name = "Finding a path by its NAR hash"

    @abstractmethod
    async def query_path_from_nar_hash(self, nar_hash: str) -> StorePath | None:
        """A valid path whose NAR has this base-16 SHA-256 hash, or ``None``: none, or no index to ask."""


class LocalBuildStore(LocalFSStore, WritableStore):
    """A sandbox build writes its outputs in place here: Nix's ``LocalBuildStoreConfig`` (``local-store.hh:36``)."""

    operation_name = "Building in place"
