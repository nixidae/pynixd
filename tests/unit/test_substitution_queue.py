"""Unit tests for scheduler-owned substitution queue state."""

from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import anyio
import pytest

from nix_daemon_protocol.content_address import ContentAddress
from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.nar_hash import NARHash
from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
from nix_daemon_protocol.store_dir import store_dir
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from nix_daemon_protocol.wire_time import Time
from pynixd import substitution_queue
from pynixd.config import PynixdSettings
from pynixd.serde import QueryPathInfoResponse
from pynixd.store.abilities import LocalFSStore
from pynixd.substituters import Substituter
from pynixd.substitution_queue import (
    SubstitutionCandidate,
    SubstitutionHealthLog,
    SubstitutionImportResult,
    SubstitutionQueryResult,
    SubstitutionQueue,
)
from pynixd_store.parts import Kind, Part, observe
from pynixd_store.store_path import StorePath
from tests._conftest.all_of import all_of
from tests._conftest.bare_store import bare
from tests._conftest.wire_answers import path_info_over_execute

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd.context import PynixdContext
    from pynixd.store import Store


class FakeSubstituter:
    no_schedule = True
    opened = True
    store_dir = store_dir()

    def __init__(
        self,
        store_id: str,
        *,
        valid: bool,
        delay: float = 0.0,
        nar_size: int = 10,
        priority: float = 1.0,
        asked_last: bool = False,
    ) -> None:
        self.asked_last = asked_last
        self.joins_every_client = asked_last
        self.store_id = StoreId(store_id)
        self.valid = valid
        self.delay = delay
        self.nar_size = nar_size
        self.priority = priority
        self.queries = 0

    query_path_info = path_info_over_execute

    @property
    def spec(self) -> FakeSubstituter:
        """The fake is its own spec: its substituter takes the policy it names."""
        return self

    def to_substituter(self, store: object) -> Substituter:
        del store
        return Substituter(
            cast("Store", self),
            priority=self.priority,
            trusted=False,
            asked_last=self.asked_last,
            joins_every_client=self.joins_every_client,
        )

    async def execute(self, request: WireRequest, **kwargs: Any) -> QueryPathInfoResponse:
        del request, kwargs
        self.queries += 1
        await anyio.sleep(self.delay)
        if not self.valid:
            return QueryPathInfoResponse(valid=False)
        return QueryPathInfoResponse(
            valid=True,
            info=UnkeyedValidPathInfo(
                deriver=None,
                nar_hash=NARHash(hash="0" * 52),
                references=set(),
                registration_time=Time(ts=0),
                nar_size=self.nar_size,
                ultimate=False,
                sigs=set(),
                ca=ContentAddress(value=""),
            ),
        )

    async def download_size(self, path: StorePath) -> int:
        del path
        return 0


def test_new_substitution_health_log_is_healthy_until_minimum_fill() -> None:
    settings = PynixdSettings(
        substitution_health_window=10,
        substitution_health_min_fill_ratio=0.10,
    )
    health = SubstitutionHealthLog(settings)

    assert health.is_healthy

    health.record(query_succeeded=False)

    assert not health.is_healthy


def test_substitution_queue_records_positive_and_negative_results() -> None:
    ctx = cast("PynixdContext", SimpleNamespace(started=lambda store: True, settings=PynixdSettings()))
    queue = SubstitutionQueue(ctx)
    path = StorePath("/nix/store/00000000000000000000000000000000-example")
    store_id = StoreId("cache")

    queue.record_query_result(
        path,
        SubstitutionQueryResult(store_id=store_id, path_info=None, query_succeeded=True),
    )

    assert path in queue.negative
    assert queue.negative[path][store_id].query_succeeded
    assert queue.should_wait_for(store_id)


@pytest.mark.anyio
async def test_can_substitute_returns_first_positive_and_keeps_probing() -> None:
    path = StorePath("/nix/store/00000000000000000000000000000000-example")
    slow_missing = FakeSubstituter("slow-missing", valid=False, delay=0.05)
    fast_hit = FakeSubstituter("fast-hit", valid=True, nar_size=123)
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(
            started=lambda store: True,
            settings=PynixdSettings(),
            stores={
                StoreId("local"): SimpleNamespace(no_schedule=False),
                slow_missing.store_id: slow_missing,
                fast_hit.store_id: fast_hit,
            },
        ),
    )
    queue = SubstitutionQueue(ctx)

    async with queue.running():
        availability = await queue.can_substitute(path)

        assert availability.available
        assert availability.nar_size == 123
        assert fast_hit.queries == 1
        await anyio.sleep(0.06)
        assert slow_missing.queries == 1


@pytest.mark.anyio
async def test_a_store_asked_last_is_asked_only_after_every_other_missed() -> None:
    """The GitHub Actions cache: each question is an entry download of 1500 a minute (nixidae/nixidae#1398)."""
    path = StorePath("/nix/store/00000000000000000000000000000000-example")
    other = FakeSubstituter("other", valid=True)
    last = FakeSubstituter("last", valid=True, asked_last=True)
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(
            started=lambda store: True,
            settings=PynixdSettings(),
            stores={StoreId("local"): SimpleNamespace(no_schedule=False), other.store_id: other, last.store_id: last},
        ),
    )
    queue = SubstitutionQueue(ctx)
    async with queue.running():
        assert (await queue.can_substitute(path)).available
        candidate = await queue.get_substituter(path)
        assert candidate is not None
        assert candidate.substituter.store_id == other.store_id
        assert last.queries == 0

        other.valid = False
        missing = StorePath("/nix/store/11111111111111111111111111111111-example")
        assert (await queue.can_substitute(missing)).available
        assert last.queries == 1


@pytest.mark.anyio
async def test_can_substitute_does_not_wait_for_unhealthy_slow_store() -> None:
    path = StorePath("/nix/store/00000000000000000000000000000000-example")
    slow_hit = FakeSubstituter("slow-hit", valid=True, delay=0.05)
    fast_missing = FakeSubstituter("fast-missing", valid=False)
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(
            started=lambda store: True,
            settings=PynixdSettings(substitution_health_window=10),
            stores={
                StoreId("local"): SimpleNamespace(no_schedule=False),
                slow_hit.store_id: slow_hit,
                fast_missing.store_id: fast_missing,
            },
        ),
    )
    queue = SubstitutionQueue(ctx)
    queue.health_for(slow_hit.store_id).record(query_succeeded=False)

    async with queue.running():
        availability = await queue.can_substitute(path)

        assert not availability.available
        assert fast_missing.queries == 1
        assert slow_hit.queries == 1


@pytest.mark.anyio
async def test_a_probe_that_raises_costs_only_its_own_answer() -> None:
    path = StorePath("/nix/store/00000000000000000000000000000000-example")
    hit = FakeSubstituter("hit", valid=True)
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(
            started=lambda store: True,
            settings=PynixdSettings(),
            stores={StoreId("local"): SimpleNamespace(no_schedule=False), hit.store_id: hit},
        ),
    )
    queue = SubstitutionQueue(ctx)

    async def broken() -> None:
        raise RuntimeError("probe bug")

    async with queue.running():
        queue._spawn_probe(broken)
        await anyio.sleep(0)
        availability = await queue.can_substitute(path)

    assert availability.available


@pytest.mark.anyio
async def test_a_slow_query_is_slow_and_not_absent() -> None:
    """Nix sets no deadline on a query; pynixd waits as long. nixidae/nixidae#1265."""
    path = StorePath("/nix/store/00000000000000000000000000000000-example")
    slow_hit = FakeSubstituter("slow-hit", valid=True, delay=2.2)
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(
            started=lambda store: True,
            settings=PynixdSettings(),
            stores={StoreId("local"): SimpleNamespace(no_schedule=False), slow_hit.store_id: slow_hit},
        ),
    )
    queue = SubstitutionQueue(ctx)

    async with queue.running():
        availability = await queue.can_substitute(path)

    assert availability.available
    assert queue.positive[path][slow_hit.store_id].query_succeeded


class FailingSubstituter(FakeSubstituter):
    async def execute(self, request: WireRequest, **kwargs: Any) -> QueryPathInfoResponse:
        del request, kwargs
        self.queries += 1
        raise OSError("connection refused")


@pytest.mark.anyio
async def test_a_failed_query_is_no_substitute_and_not_an_error() -> None:
    """Nix throws the query's error without `--fallback` (`substitution-goal.cc:147`); pynixd builds.

    NIX-DEVIATION, nixidae/nixidae#1262.
    """
    path = StorePath("/nix/store/00000000000000000000000000000000-example")
    dead = FailingSubstituter("dead", valid=True)
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(
            started=lambda store: True,
            settings=PynixdSettings(),
            stores={StoreId("local"): SimpleNamespace(no_schedule=False), dead.store_id: dead},
        ),
    )
    queue = SubstitutionQueue(ctx)

    async with queue.running():
        availability = await queue.can_substitute(path)

    assert not availability.available
    assert dead.queries == 1
    assert not queue.negative[path][dead.store_id].query_succeeded


@pytest.mark.anyio
async def test_close_cancels_the_stragglers() -> None:
    path = StorePath("/nix/store/00000000000000000000000000000000-example")
    fast_hit = FakeSubstituter("fast-hit", valid=True)
    stuck = FakeSubstituter("stuck", valid=False, delay=3600)
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(
            started=lambda store: True,
            settings=PynixdSettings(),
            stores={
                StoreId("local"): SimpleNamespace(no_schedule=False),
                fast_hit.store_id: fast_hit,
                stuck.store_id: stuck,
            },
        ),
    )
    queue = SubstitutionQueue(ctx)

    with anyio.fail_after(5):
        async with queue.running():
            assert (await queue.can_substitute(path)).available
            await queue.close()

    assert stuck.queries == 1
    assert path not in queue.negative


@pytest.mark.anyio
async def test_get_substituter_selects_highest_priority_positive_store() -> None:
    path = StorePath("/nix/store/00000000000000000000000000000000-example")
    low_priority = FakeSubstituter("low-priority", valid=True, priority=50)
    high_priority = FakeSubstituter("high-priority", valid=True, priority=10)
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(
            started=lambda store: True,
            settings=PynixdSettings(),
            stores={
                StoreId("local"): SimpleNamespace(no_schedule=False),
                low_priority.store_id: low_priority,
                high_priority.store_id: high_priority,
            },
        ),
    )
    queue = SubstitutionQueue(ctx)

    candidate = await queue.get_substituter(path)

    assert candidate is not None
    assert candidate.substituter.store is high_priority  # type: ignore[comparison-overlap]  # the fake substituter stands in for a Store; the test checks identity only


@pytest.mark.anyio
async def test_substitute_deduplicates_active_imports(monkeypatch: pytest.MonkeyPatch) -> None:
    path = StorePath("/nix/store/00000000000000000000000000000000-example")
    store = FakeSubstituter("cache", valid=True)
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(
            started=lambda store: True,
            settings=PynixdSettings(),
            stores={
                StoreId("local"): SimpleNamespace(no_schedule=False),
                store.store_id: store,
            },
        ),
    )
    queue = SubstitutionQueue(ctx)
    imports = 0

    async def fake_import(
        path_arg: StorePath, candidate: object, *, repair: bool = False, checked: bool = False
    ) -> None:
        nonlocal imports
        del path_arg, candidate
        imports += 1
        await anyio.sleep(0.01)

    monkeypatch.setattr(queue, "_import_nar", fake_import)

    async with queue.running():
        first, second = await all_of(queue.substitute(path), queue.substitute(path))

    assert first.substituted
    assert second.substituted
    assert imports == 1
    assert store.queries == 1


@pytest.mark.anyio
async def test_a_waiter_that_leaves_leaves_the_import_to_the_others(monkeypatch: pytest.MonkeyPatch) -> None:
    path = StorePath("/nix/store/00000000000000000000000000000000-example")
    store = FakeSubstituter("cache", valid=True)
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(
            started=lambda store: True,
            settings=PynixdSettings(),
            stores={
                StoreId("local"): SimpleNamespace(no_schedule=False),
                store.store_id: store,
            },
        ),
    )
    queue = SubstitutionQueue(ctx)
    importing = anyio.Event()
    release = anyio.Event()
    imports = 0
    results: list[SubstitutionImportResult] = []

    async def fake_import(
        path_arg: StorePath, candidate: object, *, repair: bool = False, checked: bool = False
    ) -> None:
        nonlocal imports
        del path_arg, candidate
        imports += 1
        importing.set()
        await release.wait()

    monkeypatch.setattr(queue, "_import_nar", fake_import)

    async def stay() -> None:
        results.append(await queue.substitute(path))

    with anyio.fail_after(5):
        async with queue.running(), anyio.create_task_group() as tg:
            with anyio.CancelScope() as leaver:
                tg.start_soon(stay)
                await importing.wait()
                leaver.cancel()
                await queue.substitute(path)
            await anyio.sleep(0)
            release.set()

    assert [result.substituted for result in results] == [True]
    assert imports == 1


@pytest.mark.anyio
async def test_imports_stream_max_substitution_jobs_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """`substitution-goal.cc:200`: no more imports than `max-substitution-jobs`, and one at 0."""
    store = FakeSubstituter("cache", valid=True)
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(
            started=lambda store: True,
            settings=PynixdSettings(),
            stores={
                StoreId("local"): SimpleNamespace(no_schedule=False),
                store.store_id: store,
            },
        ),
    )
    queue = SubstitutionQueue(ctx)
    queue.set_import_slots(2)
    running = peak = 0

    async def fake_import(
        path_arg: StorePath, candidate: object, *, repair: bool = False, checked: bool = False
    ) -> None:
        nonlocal running, peak
        del path_arg, candidate
        running += 1
        peak = max(peak, running)
        await anyio.sleep(0.01)
        running -= 1

    monkeypatch.setattr(queue, "_import_nar", fake_import)
    paths = [StorePath(f"/nix/store/{i:032d}-example") for i in range(6)]
    async with queue.running():
        results = await all_of(*(queue.substitute(path) for path in paths))

    assert all(result.substituted for result in results)
    assert peak == 2
    queue.set_import_slots(0)
    assert queue.import_limit.total_tokens == 1


@pytest.mark.anyio
async def test_a_slow_cache_shows_its_answer_and_its_download_apart() -> None:
    """The time that the import itself takes between two pieces is no time of the cache."""
    path = StorePath("/nix/store/00000000000000000000000000000000-example")

    async def read_nar(_path: StorePath, _size: int) -> AsyncIterator[bytes]:
        for piece in (b"a", b"b"):
            await anyio.sleep(0.03)
            yield piece

    store = FakeSubstituter("cache", valid=True, delay=0.05)
    store.read_nar = read_nar  # type: ignore[attr-defined]  # the fake answers queries alone
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(
            started=lambda store: True,
            settings=PynixdSettings(),
            stores={StoreId("local"): SimpleNamespace(no_schedule=False), store.store_id: store},
        ),
    )
    queue = SubstitutionQueue(ctx)

    async def slow_import(path: StorePath, candidate: SubstitutionCandidate, **_: bool) -> None:
        async for _piece in queue._nar_pieces(path, candidate):
            await anyio.sleep(0.2)

    told: list[Part] = []
    observe(told.append)
    try:
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(queue, "_import_nar", slow_import)
            async with queue.running():
                assert (await queue.substitute(path)).substituted
    finally:
        observe(None)
    seconds = {kind: part.seconds for part in told for kind in part.spent}
    # uvloop counts in whole milliseconds: a sleep can end up to one early when something else wakes the loop.
    assert seconds[Kind.CACHE_ANSWER] >= 0.049
    assert 0.058 <= seconds[Kind.CACHE_DOWNLOAD] < 0.2


@pytest.mark.anyio
async def test_a_store_on_this_machine_hands_its_files_to_the_import(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A `LocalFSStore` substituter gives the import the path's files; the kernel copies them, not a NAR."""
    path = StorePath("/nix/store/00000000000000000000000000000000-example")
    there = tmp_path / path.name

    async def no_nar(_path: StorePath, _size: int) -> AsyncIterator[bytes]:
        raise AssertionError("the import read the NAR")
        yield b""  # an async generator, so the raise waits for the first read

    store = bare(LocalFSStore, files_of=lambda asked: tmp_path / asked.name, read_nar=no_nar, trusted=True)
    info = ValidPathInfo(
        path=path,
        info=UnkeyedValidPathInfo(
            nar_hash=NARHash(hash="0" * 52),
            references=set(),
            registration_time=Time(ts=0),
            nar_size=8,
            ultimate=False,
            sigs=set(),
            ca=ContentAddress(value=""),
        ),
    )
    trees: list[Path | None] = []

    class Router:
        async def import_nar(self, _info: ValidPathInfo, _source: object, **kwargs: Any) -> None:
            trees.append(kwargs["tree"])

    monkeypatch.setattr(substitution_queue, "write_router", lambda _store: Router())
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(started=lambda store: True, settings=PynixdSettings(), stores={}, local_store=object()),
    )
    candidate = SubstitutionCandidate(
        substituter=Substituter(cast("Store", store), priority=1.0, trusted=False), path_info=info
    )
    await SubstitutionQueue(ctx)._import_nar(path, candidate)  # noqa: SLF001 -- the import step alone
    assert trees == [there]
