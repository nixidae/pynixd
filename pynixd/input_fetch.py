"""A builder fetches a fixed-output input from upstream itself, so pynixd does not push it.

`RemoteBuild.prepare_build` asks the builder's substituters first, then pushes the rest. For a store with
`fetch_fixed_inputs_from`, this module goes between the two. The builder builds a missing fixed-output input from
its derivation, and the hash check of that build proves the content. `docs/design/fixed-input-fetch.md`.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

import anyio
import structlog

from nix_daemon_protocol.build_derivation import BuildDerivationRequest
from nix_daemon_protocol.build_result import BuildMode
from pynixd_store.parts import Kind, timed
from pynixd_store.store_path import StorePath

from . import metrics
from .build_result import result_succeeded
from .exceptions import BackendError, error_text
from .execution import add_temp_roots
from .goals.resolution import resolve_derivation
from .system_features import BUILTIN_SYSTEM

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Set

    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd_store.drv_parser import Derivation

    from .execution import Answers, BuildConn, Streams, Talks
    from .staging import ClosureReader

log = structlog.get_logger(__name__)

FIXED_ADDRESS_PREFIX: Final = "fixed:"
"""How `ContentAddress::render` begins the address of a fixed-output path; `text:` is a `.drv` or `toFile`."""


@dataclass(frozen=True, slots=True)
class Fetch:
    """One input the builder builds from its fixed-output derivation."""

    path: StorePath
    nar_size: int
    request: BuildDerivationRequest


@dataclass(frozen=True, slots=True)
class Fetched:
    """The inputs the builder fetched, and their NAR bytes."""

    paths: frozenset[StorePath] = frozenset()
    nar_bytes: int = 0


def candidates(infos: Iterable[ValidPathInfo], held: Set[StorePath], min_bytes: int) -> list[ValidPathInfo]:
    """The paths of *infos* that the builder does not hold, at least *min_bytes* big, with a fixed address."""
    return [
        info
        for info in infos
        if info.path not in held
        and info.info.nar_size >= min_bytes
        and str(info.info.ca).startswith(FIXED_ADDRESS_PREFIX)
    ]


def fetch_of(
    info: ValidPathInfo, drv_path: StorePath, drv: Derivation, inputs: Mapping[StorePath, Derivation | None]
) -> Fetch | None:
    """The build of *drv* that gives *info*'s path, or `None` when it cannot be built from what the store has.

    `resolve_derivation`, as `EnsureDerivedPathGoal` resolves every derivation, with the static output paths of the
    input derivations in *inputs*. `None` for a derivation that is not fixed-output or gives another path, and for an
    input derivation that is missing, is itself built, or has an output with no static path (content-addressed).
    """
    if not drv.is_fixed_output or info.path not in drv.output_paths().values():
        return None
    if drv.dynamic_input_drvs:
        return None
    resolved: dict[tuple[StorePath | str, ...], StorePath] = {}
    for input_drv_path, output_names in drv.input_drvs.items():
        input_drv = inputs.get(input_drv_path)
        if input_drv is None:
            return None
        static = input_drv.output_paths()
        for name in output_names:
            path = static.get(name)
            if not path:
                return None
            resolved[StorePath(input_drv_path), name] = path
    basic = resolve_derivation(drv, drv_path, resolved)
    return Fetch(
        info.path,
        info.info.nar_size,
        BuildDerivationRequest(drv_path=drv_path, derivation=basic, build_mode=BuildMode.NORMAL),
    )


class FixedInputFetch[T: Talks, L: Answers]:
    """Builders fetch the fixed-output inputs they lack, from the derivations in *local*.

    *stream* puts a fetcher's own inputs on the builder, as `RemoteBuild` puts a build's inputs there.
    """

    def __init__(self, local: L, stream: Streams[T | L]) -> None:
        self.local = local
        self.stream = stream

    async def __call__(
        self, target: T, conn: BuildConn, paths: Set[StorePath], min_bytes: int, closures: ClosureReader | None = None
    ) -> Fetched:
        """Have *target* fetch the fixed-output paths of the closure of *paths* it lacks; answer what it fetched.

        *conn* is the build's connection: it roots the fetchers' inputs for the build's life. Each fetch runs on a
        transfer connection of its own, the one the push of its path would take. A fetch takes its connection after
        every input is on *target*, so no fetch holds one connection and waits for another. A path that no fetch
        gives stays missing, and the caller's push sends it. *closures* reads the closure of *paths*: the local
        store, or the view of a build whose deferred inputs the local store does not hold.
        """
        try:
            fetches = await self.plan(target, paths, min_bytes, closures)
            if not fetches:
                return Fetched()
            fetches = await self._inputs_on(target, conn, fetches)
        except (BackendError, OSError, ConnectionError) as e:
            log.warning("fixed_input_fetch_skipped", store_id=target.store_id, error=error_text(e))
            return Fetched()
        except Exception:
            # The fetch only saves a push, so an unexpected error leaves every path to the push.
            log.exception("fixed_input_fetch_skipped", store_id=target.store_id)
            return Fetched()
        done: list[Fetch] = []
        async with anyio.create_task_group() as tg:
            for fetch in fetches:
                tg.start_soon(_fetch, target, fetch, done)
        return Fetched(frozenset(f.path for f in done), sum(f.nar_size for f in done))

    async def plan(
        self, target: T, paths: Set[StorePath], min_bytes: int, closures: ClosureReader | None = None
    ) -> list[Fetch]:
        """The fetches that give *target* the fixed-output paths of the closure of *paths* it lacks."""
        infos = await (closures if closures is not None else self.local).query_closure_with_info(paths)
        with timed("store answer", Kind.STORE_ANSWER):
            held = await target.query_valid_paths({info.path for info in infos}, substitute=True)
        found = candidates(infos, held, min_bytes)
        fetches: list[Fetch] = []
        for info in found:
            if (fetch := await self._fetch_from_any_deriver(info, target.systems)) is not None:
                fetches.append(fetch)
        log.info(
            "fixed_input_fetch_planned",
            store_id=target.store_id,
            candidates=len(found),
            fetches=len(fetches),
            nar_bytes=sum(f.nar_size for f in fetches),
        )
        return fetches

    async def _fetch_from_any_deriver(self, info: ValidPathInfo, systems: Set[str] | None) -> Fetch | None:
        """The fetch of *info*'s path from the first derivation in the store that gives it and *systems* build.

        The recorded deriver is only the first derivation that made the path. Another evaluation makes other `.drv`
        files with the same fixed output, and a collection can delete the first: on dynhetz 86 of the 90 recorded
        derivers of Domicile's large inputs were gone. `queryValidDerivers` names the ones there are. A fixed output
        is the same on every platform, so an x86_64 evaluation's `.drv` gives the path too, and an aarch64 builder
        refuses it.
        """
        # The wire says "no deriver" with an empty path, not `None`.
        recorded = [StorePath(str(info.info.deriver))] if info.info.deriver else []
        others = sorted(await self.local.query_valid_derivers(info.path) - set(recorded), key=str)
        for drv_path in [*recorded, *others]:
            drv = await self.local.read_derivation(drv_path)
            if drv is None or (systems is not None and drv.platform not in {*systems, BUILTIN_SYSTEM}):
                continue
            inputs = {StorePath(path): await self.local.read_derivation(path) for path in drv.input_drvs}
            if (fetch := fetch_of(info, drv_path, drv, inputs)) is not None:
                return fetch
        return None

    async def _inputs_on(self, target: T, conn: BuildConn, fetches: list[Fetch]) -> list[Fetch]:
        """Root the inputs of *fetches* on *conn*, put them on *target*, and answer the fetches whose inputs are there.

        Roots first, then the validity check, as `RemoteBuild.hold_inputs_on` says why. An input that *target*'s
        substituters lack and the local store lacks too drops its fetch.
        """
        inputs = {StorePath(str(path)) for fetch in fetches for path in fetch.request.derivation.input_srcs}
        local_held = await self.local.query_valid_paths(inputs)
        closure = {info.path for info in await self.local.query_closure_with_info(local_held)} if local_held else set()
        await add_temp_roots(conn, inputs | closure)
        missing = inputs - await target.query_valid_paths(inputs, substitute=True)
        nowhere = missing - local_held
        if sendable := missing - nowhere:
            await self.stream(
                self.local, target, sendable, peer_store_id=target.store_id, direction="out", substitute=True
            )
        kept: list[Fetch] = []
        for fetch in fetches:
            if nowhere.isdisjoint(StorePath(str(p)) for p in fetch.request.derivation.input_srcs):
                kept.append(fetch)
                continue
            log.info(
                "fixed_input_fetch_dropped", store_id=target.store_id, path=str(fetch.path), reason="input nowhere"
            )
            metrics.FIXED_INPUT_FETCHES.labels(store_id=target.store_id, result="dropped").inc()
        return kept


async def _fetch(target: Talks, fetch: Fetch, done: list[Fetch]) -> None:
    """Build *fetch* on *target*; append it to *done* when its path is there."""
    started = time.monotonic()
    try:
        async with target.transfer_conn() as conn:
            response = await conn.call(fetch.request, raise_on_error=True)
    except (BackendError, OSError, ConnectionError) as e:
        error = error_text(e)
    except Exception as e:
        log.exception("fixed_input_fetch_crashed", store_id=target.store_id, path=str(fetch.path))
        error = error_text(e)
    else:
        if result_succeeded(response.result):
            done.append(fetch)
            log.info(
                "fixed_input_fetched",
                store_id=target.store_id,
                path=str(fetch.path),
                nar_size=fetch.nar_size,
                seconds=round(time.monotonic() - started, 1),
            )
            metrics.FIXED_INPUT_FETCHES.labels(store_id=target.store_id, result="fetched").inc()
            metrics.FIXED_INPUT_FETCHED_BYTES.labels(store_id=target.store_id).inc(fetch.nar_size)
            return
        error = str(response.result.error_msg)
    log.warning("fixed_input_fetch_failed", store_id=target.store_id, path=str(fetch.path), error=error)
    metrics.FIXED_INPUT_FETCHES.labels(store_id=target.store_id, result="failed").inc()
