"""Asking a source again: Nix's backoff for a failed transfer, and one fetch per key however many callers wait."""

from __future__ import annotations

import errno
import random
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final, cast

import anyio
import pyfuse3
import structlog

from .source import SourceFault

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Hashable

_log = structlog.get_logger()

RATE_LIMITED: Final = frozenset({429, 503})


@dataclass(frozen=True, slots=True)
class Retry:
    """Nix's defaults (`filetransfer.hh`): `download-attempts` 5, `filetransfer-retry-delay` 100 ms,
    `filetransfer-retry-delay-rate-limited` 5 s for 429 and 503, `filetransfer-retry-max-delay` 60 s."""

    attempts: int = 5
    delay: float = 0.1
    rate_limited_delay: float = 5.0
    ceiling: float = 60.0

    def backoff(self, attempt: int, status: int | None, rng: random.Random) -> float:
        """Seconds to wait after failed attempt *attempt* (1-based): uniform over `[0, base * 2**(attempt-1)]`,
        capped, as Nix's jitter spreads it."""
        base = self.rate_limited_delay if status in RATE_LIMITED else self.delay
        return rng.uniform(0, min(base * 2 ** (attempt - 1), self.ceiling))


NIX_RETRY: Final = Retry()


async def retrying[V](retry: Retry, op: Callable[[], Awaitable[V]], *, what: str, path: str) -> V:
    """*op*'s answer, asked again after each transient `SourceFault` until `retry.attempts` run out."""
    rng = random.Random()  # noqa: S311 -- jitter, not a secret
    attempt = 1
    while True:
        try:
            return await op()
        except SourceFault as e:
            if not e.transient or attempt >= retry.attempts:
                raise
            delay = retry.backoff(attempt, e.status, rng)
            _log.warning("fuse_source_retry", what=what, path=path, attempt=attempt, delay=delay, error=str(e))
        await anyio.sleep(delay)
        attempt += 1


@dataclass(eq=False, slots=True)
class _Flight[V]:
    done: anyio.Event = field(default_factory=anyio.Event)
    value: V | None = None
    errno: int | None = None


class SingleFlight[K: Hashable, V]:
    """At most one run of an operation per key: a caller that arrives while one runs takes its outcome.

    Without it, each reader queued behind a failing download downloads again, through every retry of its own.
    A follower of a run that failed gets the run's `FUSEError`, or EIO for any other failure.
    """

    def __init__(self) -> None:
        self._flights: dict[K, _Flight[V]] = {}

    async def run(self, key: K, op: Callable[[], Awaitable[V]]) -> V:
        flight = self._flights.get(key)
        if flight is not None:
            await flight.done.wait()
            if flight.errno is not None:
                raise pyfuse3.FUSEError(flight.errno)
            # A run that ends without an errno set its value.
            return cast(V, flight.value)
        flight = _Flight[V]()
        self._flights[key] = flight
        try:
            value = await op()
            flight.value = value
        except pyfuse3.FUSEError as e:
            flight.errno = e.errno
            raise
        except BaseException:
            flight.errno = errno.EIO
            raise
        finally:
            del self._flights[key]
            flight.done.set()
        return value
