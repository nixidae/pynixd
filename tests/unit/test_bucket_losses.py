"""`BucketLossWatch`: what a read that finds an object gone changes in the database. nixidae/nixidae#2042."""

from __future__ import annotations

from typing import TYPE_CHECKING

import anyio
import pytest
from structlog.testing import capture_logs

from nix_daemon_protocol.protocol import GCAction
from pynixd import bucket_losses
from pynixd.bucket_losses import BucketLossWatch
from pynixd_store.collect import GCOptions, GCSettings
from pynixd_store.database import DatabaseError
from pynixd_store.errors import BucketFault
from pynixd_store.store_path import StorePath
from tests.unit.test_bucket_content import (
    HELLO,
    TWIN,
    _content,
    _Failing,
    _lab,
    _objects,
    _say_nothing,
    _two_paths,
)

if TYPE_CHECKING:
    from pathlib import Path

    from pynixd_store.engine import StoreEngine


class _ClosedQueue:
    """The substitution queue of a server that stops."""

    async def substitute(self, path: StorePath, *, repair: bool) -> object:
        raise RuntimeError("the substitution queue closed during the import")


def _watch(engine: StoreEngine) -> BucketLossWatch:
    return BucketLossWatch(engine, _content(engine), _ClosedQueue())  # type: ignore[arg-type]  # one method


async def test_a_lost_path_goes_with_its_narinfo(tmp_path: Path) -> None:
    async with _lab(tmp_path) as (engine, cache):
        stored = await _two_paths(engine)
        (cache.path / stored.url).unlink()  # noqa: ASYNC240 -- test setup
        assert await _watch(engine)._corrected(HELLO)
        assert not await engine.is_valid_path_uncached(HELLO)
        assert await engine.db.bucket_nar.find(HELLO) is None
        assert await cache.get_narinfo(StorePath(path=HELLO)) is None
        assert await engine.is_valid_path_uncached(TWIN)


async def test_an_object_that_is_there_keeps_its_path(tmp_path: Path) -> None:
    async with _lab(tmp_path) as (engine, cache):
        await _two_paths(engine)
        before = _objects(cache)
        assert await _watch(engine)._corrected(HELLO)
        assert await engine.is_valid_path_uncached(HELLO)
        assert _objects(cache) == before


async def test_a_bucket_that_lacks_everything_removes_nothing(tmp_path: Path) -> None:
    """A proxy with no route, or a directory not mounted, says no for every object."""
    async with _lab(tmp_path) as (engine, cache):
        await _two_paths(engine)
        cache.path.rename(tmp_path / "unmounted")  # noqa: ASYNC240 -- test setup
        assert not await _watch(engine)._corrected(HELLO)
        assert await engine.is_valid_path_uncached(HELLO)
        assert await engine.db.bucket_nar.find(HELLO) is not None


async def test_the_next_try_finishes_what_a_fault_stopped(tmp_path: Path) -> None:
    async with _lab(tmp_path) as (engine, cache):
        stored = await _two_paths(engine)
        (cache.path / stored.url).unlink()  # noqa: ASYNC240 -- test setup
        _content(engine).bucket = _Failing(cache, "delete_nar")
        watch = _watch(engine)
        assert not await watch._corrected(HELLO)
        assert await engine.db.bucket_nar.find(HELLO) is not None
        assert await watch._corrected(HELLO)
        assert await engine.db.bucket_nar.find(HELLO) is None


async def test_an_object_that_came_back_since_the_question_keeps_its_path(tmp_path: Path) -> None:
    async with _lab(tmp_path) as (engine, _cache):
        await _two_paths(engine)

        async def invalidate() -> None:
            raise AssertionError("the path is whole")

        assert not await _content(engine).lost(HELLO, invalidate)
        assert await engine.is_valid_path_uncached(HELLO)


async def test_a_delete_the_database_refused_goes_later(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async with _lab(tmp_path) as (engine, _cache):
        await _two_paths(engine)
        await engine.db.nix.invalidate_path(HELLO)

        async def refuse(_path: str) -> None:
            raise DatabaseError("server closed the connection unexpectedly")

        with monkeypatch.context() as patch:
            patch.setattr(engine.db.bucket_nar, "forget", refuse)
            with pytest.raises(DatabaseError):
                await _content(engine).remove(StorePath(path=HELLO).name)
        with anyio.fail_after(5):
            assert await _content(engine).lost_nars.take() == {HELLO}
        assert await _watch(engine)._corrected(HELLO)
        assert await engine.db.bucket_nar.unfinished() == []


async def test_what_the_task_gave_up_on_is_tried_again_unless_an_add_works_on_it(tmp_path: Path) -> None:
    """An outage may last longer than the tries. An add in progress has a row whose path is not valid either."""
    async with _lab(tmp_path) as (engine, _cache):
        await _two_paths(engine)
        content = _content(engine)
        for path in (HELLO, TWIN):
            await engine.db.nix.invalidate_path(path)
        async with content.hold(TWIN):
            await content.retry_unfinished()
        with anyio.fail_after(5):
            assert await content.lost_nars.take() == {HELLO}


async def test_an_object_a_collection_could_not_delete_goes_later(tmp_path: Path) -> None:
    """The path is not valid any more, so no later plan names it: its object filled the bucket until a restart."""
    async with _lab(tmp_path) as (engine, cache):
        await _two_paths(engine)
        _content(engine).bucket = _Failing(cache, "delete_nar")
        with pytest.raises(BucketFault, match="on purpose"):
            await engine.collect_garbage(
                GCOptions(GCAction.DELETE_DEAD, paths=frozenset({HELLO, TWIN})),
                settings=GCSettings(),
                report=_say_nothing,
            )
        left = {path for path, _url in await engine.db.bucket_nar.unfinished()}
        assert left
        assert (await engine.db.bucket_nar.usage())[1] > 0

        with anyio.fail_after(5):
            lost = await _content(engine).lost_nars.take()
        assert lost == left
        for path in lost:
            assert await _watch(engine)._corrected(path)
        assert await engine.db.bucket_nar.unfinished() == []


async def test_no_failure_leaves_the_task_and_the_tries_end(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """An error that left it ended the daemon: a stop closes the queue under a restore."""
    monkeypatch.setattr(bucket_losses, "RETRY", 0.0)
    monkeypatch.setattr(bucket_losses, "TRIES", 3)
    async with _lab(tmp_path) as (engine, cache):
        stored = await _two_paths(engine)
        (cache.path / stored.url).unlink()  # noqa: ASYNC240 -- test setup

        async def referrers(_path: str) -> set[StorePath]:
            return {StorePath(path=TWIN)}

        monkeypatch.setattr(engine, "query_referrers", referrers)
        with capture_logs() as logs:
            async with anyio.create_task_group() as tg:
                tg.start_soon(_watch(engine).run)
                _content(engine).lost_nars.add(HELLO)
                with anyio.fail_after(10):
                    # Polled: the task tells nobody but the log.
                    while not any(entry["event"] == "bucket_loss_given_up" for entry in logs):
                        await anyio.sleep(0.01)
                tg.cancel_scope.cancel()
        assert [entry["event"] for entry in logs].count("bucket_loss_unhandled") == 2
        assert await engine.is_valid_path_uncached(HELLO)
