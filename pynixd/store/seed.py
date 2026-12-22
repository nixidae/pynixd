"""A store's seed: another store whose paths this store takes in the first time a read names one.

``docs/design/store-seed.md``. The seed reads its store through the :class:`Store` interface alone, so any store serves:
``local?root=``, a binary cache, ``ssh-ng://``. A path taken in is the store's own from then on, with its NAR in the
store's content; the seed never answers for the store.
"""

from __future__ import annotations

import contextlib
import time
from typing import TYPE_CHECKING

import structlog

from nix_daemon_protocol.ids import StoreId
from pynixd_store.source import Pieces
from pynixd_store.url import display_url

from ..session import detached
from ..store_url import spec_for

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable, Iterable

    from nix_daemon_protocol.drv_output import DrvOutput
    from nix_daemon_protocol.realisation import Realisation
    from nix_daemon_protocol.store_path import StorePath
    from nix_daemon_protocol.valid_path_info import ValidPathInfo

    from ..config import PynixdSettings
    from ..write_router import EngineWrites
    from .base import Store

log = structlog.get_logger(__name__)


def references_first(infos: dict[StorePath, ValidPathInfo]) -> list[ValidPathInfo]:
    """*infos* ordered so that each path comes after every path of *infos* it references."""
    ordered: list[ValidPathInfo] = []
    done: set[StorePath] = set()
    for root in sorted(infos, key=str):
        stack: list[tuple[StorePath, bool]] = [(root, False)]
        while stack:
            path, expanded = stack.pop()
            if path in done:
                continue
            if expanded:
                done.add(path)
                ordered.append(infos[path])
                continue
            stack.append((path, True))
            stack.extend(
                (ref, False) for ref in infos[path].info.references if ref != path and ref in infos and ref not in done
            )
    return ordered


class Seed:
    """The seed of one store, and its take-in."""

    def __init__(self, store: Store, owner: str) -> None:
        self.store = store
        self._owner = owner

    @classmethod
    def from_url(cls, url: str, owner: str, settings: PynixdSettings | None) -> Seed:
        """The seed *url* names for store *owner*. A URL pynixd opens no store for is an error: the seed is config."""
        spec = spec_for(url)
        if spec is None:
            raise ValueError(f"store {owner}: seed {display_url(url)} is no store URL pynixd opens")
        store_id = StoreId(f"{owner}-seed")
        spec = spec.model_copy(update={"store_id": store_id, "settings": settings})
        return cls(spec.to_store(store_id), owner)

    async def start(self) -> None:
        await self.store.start()

    async def close(self) -> None:
        await self.store.close()

    async def held(self, paths: Iterable[StorePath]) -> set[StorePath]:
        """Which of *paths* the seed holds; none when it cannot say, as a substituter that fails holds none."""
        paths = set(paths)
        if not paths:
            return set()
        try:
            return await self.store.query_valid_paths(paths)
        except Exception as error:  # noqa: BLE001 -- any store's failure; the read answers "not held", logged here
            log.warning("seed_lookup_failed", store=self._owner, seed=str(self.store.store_id), error=str(error))
            return set()

    async def realisation(self, key: DrvOutput, drv_path: StorePath, *, by_path: bool) -> Realisation | None:
        """The seed's realisation of *key*, asked as a substituter is; ``None`` when it holds none or cannot say."""
        try:
            return await self.store.find_realisation(key, drv_path, by_path=by_path)
        except Exception as error:  # noqa: BLE001 -- as `held`
            log.warning("seed_lookup_failed", store=self._owner, seed=str(self.store.store_id), error=str(error))
            return None

    async def path_from_hash_part(self, hash_part: str) -> StorePath | None:
        """The seed's path of *hash_part*, or ``None``, also when it cannot say."""
        try:
            return await self.store.query_path_from_hash_part(hash_part)
        except Exception as error:  # noqa: BLE001 -- as `held`
            log.warning("seed_lookup_failed", store=self._owner, seed=str(self.store.store_id), error=str(error))
            return None

    async def take_in(
        self,
        paths: Iterable[StorePath],
        writes: EngineWrites,
        own: Callable[[Iterable[StorePath]], Awaitable[set[StorePath]]],
    ) -> set[StorePath]:
        """Take in each of *paths* the seed holds, with its closure; answer the ones it holds.

        *own* answers which paths the store holds already. A failure part way fails the caller: each path is one
        add, so the next read goes on from there.
        """
        held = await self.held(paths)
        if not held:
            return held
        started = time.monotonic()
        closure = await self._closure(held)
        present = await own(closure)
        missing = [info for info in references_first(closure) if info.path not in present]
        with detached():
            for info in missing:
                async with Pieces(self._nar(info)) as nar:
                    await writes.import_nar(info, nar, dont_check_sigs=True)
        if missing:
            log.info(
                "seed_taken_in",
                store=self._owner,
                seed=str(self.store.store_id),
                roots=sorted(str(path) for path in held)[:3],
                paths=len(missing),
                nar_bytes=sum(info.info.nar_size for info in missing),
                seconds=round(time.monotonic() - started, 2),
            )
        return held

    async def _closure(self, roots: set[StorePath]) -> dict[StorePath, ValidPathInfo]:
        """Each path of the closure of *roots* in the seed, with its info (Nix's ``computeFSClosure``)."""
        infos: dict[StorePath, ValidPathInfo] = {}
        todo = list(roots)
        while todo:
            path = todo.pop()
            if path in infos:
                continue
            info = await self.store.query_path_info(path)
            if info is None:
                raise LookupError(f"store {self._owner}: seed {self.store.store_id} lost '{path}' during the take-in")
            infos[path] = info
            todo.extend(ref for ref in info.info.references if ref not in infos)
        return infos

    async def _nar(self, info: ValidPathInfo) -> AsyncGenerator[bytes]:
        async with contextlib.aclosing(self.store.read_nar(info.path, info.info.nar_size)) as pieces:
            async for piece in pieces:
                yield piece
