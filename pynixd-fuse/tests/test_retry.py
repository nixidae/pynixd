"""`Retry.backoff`, `retrying` and `SingleFlight`, with no mount."""

from __future__ import annotations

import errno
import random

import anyio
import anyio.lowlevel
import pyfuse3
import pytest

from pynixd_fuse.retry import Retry, SingleFlight, retrying
from pynixd_fuse.source import SourceFault

pytestmark = pytest.mark.anyio


class _Top(random.Random):
    """Jitter that always takes the top of its range."""

    def uniform(self, a: float, b: float) -> float:
        del a
        return b


@pytest.mark.parametrize(
    ("attempt", "status", "seconds"),
    [
        (1, None, 0.1),
        (2, 500, 0.2),
        (4, 408, 0.8),
        (1, 429, 5.0),
        (2, 503, 10.0),
        (20, None, 60.0),
        (20, 429, 60.0),
    ],
)
def test_backoff_doubles_from_nix_s_delays_up_to_the_ceiling(attempt: int, status: int | None, seconds: float) -> None:
    assert Retry().backoff(attempt, status, _Top()) == pytest.approx(seconds)


def test_backoff_jitters_down_to_zero() -> None:
    rng = random.Random(1)
    delays = [Retry().backoff(3, None, rng) for _ in range(200)]
    assert min(delays) < 0.05
    assert max(delays) <= 0.4


async def test_retrying_stops_at_a_permanent_fault() -> None:
    calls = 0

    async def op() -> int:
        nonlocal calls
        calls += 1
        raise SourceFault("HTTP 404", transient=False, status=404)

    with pytest.raises(SourceFault):
        await retrying(Retry(delay=0), op, what="test", path="p")
    assert calls == 1


async def test_retrying_gives_up_after_its_attempts() -> None:
    calls = 0

    async def op() -> int:
        nonlocal calls
        calls += 1
        raise SourceFault("reset", transient=True)

    with pytest.raises(SourceFault):
        await retrying(Retry(attempts=3, delay=0), op, what="test", path="p")
    assert calls == 3


async def _run_together(flight: SingleFlight[str, int], op_result: object) -> tuple[int, list[object]]:
    """Eight callers of one key while its run waits: how often the operation ran, and what each caller got."""
    release = anyio.Event()
    runs = 0
    results: list[object] = []

    async def op() -> int:
        nonlocal runs
        runs += 1
        await release.wait()
        if isinstance(op_result, BaseException):
            raise op_result
        assert isinstance(op_result, int)
        return op_result

    async def caller() -> None:
        try:
            results.append(await flight.run("k", op))
        except pyfuse3.FUSEError as e:
            results.append(e.errno)
        except ValueError as e:
            results.append(e)

    async with anyio.create_task_group() as tg:
        for _ in range(8):
            tg.start_soon(caller)
        await anyio.wait_all_tasks_blocked()
        release.set()
    return runs, results


async def test_single_flight_shares_a_value() -> None:
    assert await _run_together(SingleFlight(), 7) == (1, [7] * 8)


async def test_single_flight_shares_a_fuse_error() -> None:
    runs, results = await _run_together(SingleFlight(), pyfuse3.FUSEError(errno.ENOENT))
    assert (runs, results) == (1, [errno.ENOENT] * 8)


async def test_single_flight_gives_followers_eio_for_another_failure() -> None:
    runs, results = await _run_together(SingleFlight(), ValueError("boom"))
    assert runs == 1
    assert sum(isinstance(r, ValueError) for r in results) == 1
    assert results.count(errno.EIO) == 7


async def test_single_flight_runs_again_after_a_failure() -> None:
    flight: SingleFlight[str, int] = SingleFlight()

    async def fail() -> int:
        raise pyfuse3.FUSEError(errno.EIO)

    async def succeed() -> int:
        await anyio.lowlevel.checkpoint()
        return 1

    with pytest.raises(pyfuse3.FUSEError):
        await flight.run("k", fail)
    assert await flight.run("k", succeed) == 1
