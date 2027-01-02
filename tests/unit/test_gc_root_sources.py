"""The GC roots that plugins name, on a real store. nixidae/nixidae#1873.

``docs/design/gc-root-sources.md`` is the design. ``tests/functional/test_gc_root_plugin.py`` has a whole server.
"""

from __future__ import annotations

import errno
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

import anyio
import pytest
import structlog

from nix_daemon_protocol.protocol import GCAction, Verbosity
from pynixd import gc_root_sources
from pynixd.gc_root_sources import PLUGIN_ROOTS, RootSet, make_root_sets, sync_links, tell_others
from pynixd.store import local_store_for
from pynixd.store.engine_store import EngineStore
from pynixd_store.collect import GCOptions, GCSettings, Spare
from pynixd_store.errors import CollectionsWait
from tests.conftest import make_test_spec

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Collection, Hashable
    from pathlib import Path

MISSING = "/nix/store/00000000000000000000000000000001-not-here"


def _full(_link: str, _target: str) -> None:
    raise OSError(errno.ENOSPC, "No space left on device")


@asynccontextmanager
async def _store(root: Path) -> AsyncIterator[EngineStore]:
    store = local_store_for(make_test_spec(store_path=root, no_probe=True))
    assert isinstance(store, EngineStore)
    async with store:
        # Else a path that the test itself asked about stays for 15 minutes.
        store.engine.asked.hold_seconds = 0
        yield store


async def _no_root(_path: str) -> None:
    """The client that added the path is gone."""


async def _add(store: EngineStore, name: str, *references: str) -> str:
    return str(await store.add_text_to_store(name, name.encode(), set(references), root=_no_root))


async def _collect(store: EngineStore) -> None:
    async def report(_level: Verbosity, _text: str) -> None:
        """No client."""

    await store.engine.collect_garbage(
        GCOptions(GCAction.DELETE_DEAD, spare=Spare.SESSIONS), settings=GCSettings(), report=report
    )


async def _here(store: EngineStore, *paths: str) -> list[bool]:
    valid = {str(path) for path in await store.engine.query_valid_paths(paths)}
    return [path in valid for path in paths]


def _roots(store: EngineStore, name: str = "one", *, writes_links: bool = True) -> RootSet:
    return RootSet(store.engine, name, f"plugin:{name}", writes_links=lambda: writes_links)


def _links(store: EngineStore) -> set[str]:
    tree = store.engine.layout.state_dir / PLUGIN_ROOTS
    return {str(link.relative_to(tree).parent) for link in tree.rglob("*") if link.is_symlink()}


async def test_each_source_ends_its_own_wait_alone(tmp_path: Path) -> None:
    async with _store(tmp_path / "store") as store:
        one, two = _roots(store, "one"), _roots(store, "two")
        with pytest.raises(CollectionsWait, match=r"'one'.*plugin:one.* and .*'two'.*plugin:two"):
            await _collect(store)
        await one.replace({})
        await one.replace({})
        with pytest.raises(CollectionsWait, match="'two'"):
            await _collect(store)
        await two.replace({})
        await _collect(store)


async def test_a_root_keeps_its_closure_until_it_is_not_named(tmp_path: Path) -> None:
    async with _store(tmp_path / "store") as store:
        needed = await _add(store, "needed")
        system, dead = await _add(store, "system", needed), await _add(store, "dead")
        roots = _roots(store)
        assert await roots.replace({"ns/a": [system, MISSING], "b": []}) == frozenset()
        assert await roots.missing() == {MISSING}
        assert await roots.missing([system]) == frozenset()
        await _collect(store)
        assert await _here(store, system, needed, dead) == [True, True, False]
        assert _links(store) == {"one/ns/a"}
        await roots.replace({"c": [system]})
        assert _links(store) == {"one/c"}
        # One name goes on where the other ends.
        assert await roots.replace({"c": [system], "c/d": [system], "cd": [system]}) == frozenset()
        assert _links(store) == {"one/c", "one/c/d", "one/cd"}
        await roots.replace({})
        await _collect(store)
        assert await _here(store, system, needed) == [False, False]
        assert _links(store) == set()


async def test_two_paths_with_one_hash_part_are_both_held(tmp_path: Path) -> None:
    """One is a typing error of somebody, and the other is what their system needs."""
    async with _store(tmp_path / "store") as store:
        system = await _add(store, "system")
        roots = _roots(store)
        for paths in ([system, f"{system}-typo"], [f"{system}-typo", system, system]):
            assert await roots.replace({"a": paths}) == frozenset()
            assert await roots.missing() == {f"{system}-typo"}
            assert set(store.engine.asked._holders) == set(paths)
            tree = store.engine.layout.state_dir / PLUGIN_ROOTS / "one/a"
            assert {str(link.readlink()) for link in tree.iterdir()} == set(paths)
            await _collect(store)
            assert await _here(store, system) == [True]


async def test_a_server_that_ends_waits_for_nothing(tmp_path: Path) -> None:
    async with _store(tmp_path / "store") as store:
        await _roots(store).let_go()
        await _collect(store)


@pytest.mark.parametrize("name", ["", "/a", "a/", "a//b", "..", "a/../b", "a/.", "a\0", "n" * 256, "a/=b"])
async def test_a_bad_name_changes_nothing(tmp_path: Path, name: str) -> None:
    async with _store(tmp_path / "store") as store:
        roots = _roots(store)
        with pytest.raises(ValueError, match="not a name"):
            await roots.replace({"good": [MISSING], name: [MISSING]})
        assert store.engine.gc_waits_for is not None
        assert not store.engine.asked.holds(MISSING)
        assert _links(store) == set()


@pytest.mark.parametrize("path", ["/etc/passwd", "/nix/store/../x", f"{MISSING}/bin", "not-here", ""])
async def test_a_bad_path_leaves_the_roots_before(tmp_path: Path, path: str) -> None:
    async with _store(tmp_path / "store") as store:
        system = await _add(store, "system")
        roots = _roots(store)
        await roots.replace({"a": [system]})
        with pytest.raises(ValueError, match="store"):
            await roots.replace({"a": [path]})
        await _collect(store)
        assert await _here(store, system) == [True]
        assert _links(store) == {"one/a"}


async def test_a_full_disk_refuses_the_links_and_not_the_collection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with _store(tmp_path / "store") as store:
        system, dead = await _add(store, "system"), await _add(store, "dead")
        roots = _roots(store)

        def full(link: str, target: str) -> None:
            assert store.engine.gc_waits_for is None, "collections wait for a disk that only they can empty"
            _full(link, target)

        with monkeypatch.context() as patch:
            patch.setattr(gc_root_sources, "make_symlink", full)
            assert await roots.replace({"ns/a": [system], "b": []}) == {"ns/a"}
        await _collect(store)
        assert await _here(store, system, dead) == [True, False]
        assert await roots.replace({"ns/a": [system], "b": []}) == frozenset()


async def test_what_a_full_disk_refused_comes_later_with_no_new_call(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The temporary root too: a collector of another process reads nothing of this one's memory."""
    async with _store(tmp_path / "store") as store:
        system = await _add(store, "system")
        roots, asked = _roots(store), store.engine.asked
        new_file = asked.new_file
        assert new_file is not None
        with monkeypatch.context() as patch:
            patch.setattr(gc_root_sources, "make_symlink", _full)
            patch.setattr(asked, "new_file", lambda: None)
            await roots.replace({"ns/a": [system]})
            assert asked.files() == frozenset()
            await roots.relink()
            assert asked.files() == frozenset()
        await roots.relink()
        assert _links(store) == {"one/ns/a"}
        (name,) = asked.files()
        assert system in (store.engine.layout.state_dir / "temproots" / name).read_text()
        await roots.relink()
        assert asked.files() == {name}, "a look at links that are right took a new holder"


async def test_a_path_that_moves_on_a_full_disk_keeps_its_old_link(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with _store(tmp_path / "store") as store:
        roots = _roots(store)
        await roots.replace({"a": [MISSING], "gone": [f"{MISSING}-2"]})
        with monkeypatch.context() as patch:
            patch.setattr(gc_root_sources, "make_symlink", _full)
            assert await roots.replace({"b": [MISSING]}) == {"b"}
        assert _links(store) == {"one/a"}
        await roots.relink()
        assert _links(store) == {"one/b"}


async def test_a_link_that_somebody_removed_comes_back(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The process before this one still ran, and its list had no such root."""
    monkeypatch.setattr(gc_root_sources, "RELINK_SECONDS", 0.01)
    async with _store(tmp_path / "store") as store, anyio.create_task_group() as tg:
        roots = _roots(store)
        await roots.replace({"a": [MISSING]})
        tree = store.engine.layout.state_dir / PLUGIN_ROOTS / "one"
        sync_links(tree, {})
        assert _links(store) == set()
        tg.start_soon(gc_root_sources.keep_links, [roots])
        # Polled: the loop under test tells nobody.
        with anyio.fail_after(20):
            while not _links(store):
                await anyio.sleep(0.01)
        tg.cancel_scope.cancel()


async def test_a_cancelled_call_holds_nothing_more_and_keeps_what_was(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(gc_root_sources, "PATHS_PER_HOLDER", 1)
    async with _store(tmp_path / "store") as store:
        system = await _add(store, "system")
        roots, asked = _roots(store), store.engine.asked
        await roots.replace({"a": [system]})
        before, hold, reached = dict(asked._holders), asked.hold, anyio.Event()

        async def slow(paths: Collection[str], holder: Hashable) -> None:
            await hold(paths, holder)
            if len(asked._of) > 2:
                reached.set()
                await anyio.sleep_forever()

        monkeypatch.setattr(asked, "hold", slow)
        others = [f"/nix/store/{n:032}-other" for n in range(3)]
        async with anyio.create_task_group() as tg:
            tg.start_soon(roots.replace, {"a": others})
            await reached.wait()
            tg.cancel_scope.cancel()
        assert asked._holders == before
        monkeypatch.setattr(asked, "hold", hold)
        await roots.replace({"a": others})
        assert set(asked._holders) == set(others)


async def test_a_slow_older_call_does_not_come_after_a_newer_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with _store(tmp_path / "store") as store:
        old, new = await _add(store, "old"), await _add(store, "new")
        roots, asked = _roots(store), store.engine.asked
        hold, reached, goes_on = asked.hold, anyio.Event(), anyio.Event()

        async def slow(paths: Collection[str], holder: Hashable) -> None:
            if old in paths:
                reached.set()
                await goes_on.wait()
            await hold(paths, holder)

        monkeypatch.setattr(asked, "hold", slow)
        async with anyio.create_task_group() as tg:
            tg.start_soon(roots.replace, {"a": [old]})
            await reached.wait()
            tg.start_soon(roots.replace, {"a": [new]})
            await anyio.wait_all_tasks_blocked()
            goes_on.set()
        monkeypatch.undo()
        await _collect(store)
        assert await _here(store, old, new) == [False, True]


async def test_a_process_that_drains_holds_and_leaves_the_links(tmp_path: Path) -> None:
    """They belong to the process that took over, whose list can be another one."""
    async with _store(tmp_path / "store") as store:
        mine, theirs = await _add(store, "mine"), await _add(store, "theirs")
        assert await _roots(store).replace({"a": [theirs]}) == frozenset()
        drains = _roots(store, writes_links=False)
        assert await drains.replace({"a": [theirs], "b": [mine]}) == {"b"}
        assert _links(store) == {"one/a"}
        await _collect(store)
        assert await _here(store, mine, theirs) == [True, True]


def test_the_links_of_a_plugin_that_nobody_names_are_told_and_stay(tmp_path: Path) -> None:
    with structlog.testing.capture_logs() as logs:
        tell_others(tmp_path, {"known"})
        for name in ("known", "other"):
            sync_links(tmp_path / PLUGIN_ROOTS / name, {"ns/a/x": MISSING})
        (tmp_path / PLUGIN_ROOTS / "empty").mkdir()
        tell_others(tmp_path, {"known"})
    assert [(one["event"], one["links"]) for one in logs] == [
        ("gc_roots_without_plugin", str(tmp_path / PLUGIN_ROOTS / "other"))
    ]
    assert (tmp_path / PLUGIN_ROOTS / "other/ns/a/x").is_symlink()


async def test_roots_that_no_collection_would_wait_for_are_refused(tmp_path: Path) -> None:
    async with _store(tmp_path / "store") as store:
        with pytest.raises(ValueError, match="same gc_roots: one"):
            make_root_sets([("a", "one"), ("b", "one")], store, writes_links=bool)
        store.engine.gc_elsewhere = True
        with pytest.raises(ValueError, match="needs a store that pynixd collects"):
            make_root_sets([("a", "one")], store, writes_links=bool)
        assert make_root_sets([], store, writes_links=bool) == {}
        assert store.engine.gc_waits_for is None
