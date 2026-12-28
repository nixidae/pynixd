"""`LocalEngineStore.add_text_to_store` on a store with no daemon: the path `builtins.toFile` gives, in the store's database."""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

import anyio
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.store import Store, local_store_for
from pynixd.store.local_engine_store import LocalEngineStore
from pynixd.write_router import EngineWrites
from pynixd_store.nix_tables import NixTables
from tests._conftest.import_lab import REFS, rows
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

#: `toFile` puts the reference's path in the text, and that makes it a reference.
EXPR = 'let r = builtins.toFile "r" "x"; in [ r (builtins.toFile "t" "refers to ${r}") ]'
AT_ONCE = 200


async def _nix(*args: str) -> str:
    _rc, stdout, _stderr, _both = await run_subproc([str(NIX_BIN), *args], verbose=False)
    return stdout.strip()


@asynccontextmanager
async def _serving(tmp_path: Path) -> AsyncIterator[tuple[LocalEngineStore, Path]]:
    store_path = tmp_path / "store"
    store_path.mkdir()
    store = local_store_for(make_test_spec(store_id="local", store_path=store_path, no_probe=True, managed=True))
    assert isinstance(store, LocalEngineStore)
    stores: dict[StoreId, Store] = {StoreId("local"): store}
    async with Server(stores=stores, ssh_port=None, http_port=None):
        yield store, store_path


@pytest.fixture
def calls(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The name of each whole add, read of an info and shared read of validity, in the order they began."""
    seen: list[str] = []

    def counted(owner: type, name: str) -> None:
        real = getattr(owner, name)

        async def call(*args: Any, **kwargs: Any) -> Any:
            seen.append(name)
            return await real(*args, **kwargs)

        monkeypatch.setattr(owner, name, call)

    counted(EngineWrites, "add_to_store_from_dump")
    counted(NixTables, "path_info")
    counted(NixTables, "_valid")
    return seen


async def test_a_text_file_takes_the_path_nix_gives_it(tmp_path: Path) -> None:
    reference, text = json.loads(await _nix("eval", "--store", str(tmp_path / "nix"), "--json", "--expr", EXPR))
    async with _serving(tmp_path) as (store, store_path):
        # The second time of each is the answer for a path that is there already.
        for _ in range(2):
            assert await store.add_text_to_store("r", b"x", set()) == reference
            assert await store.add_text_to_store("t", f"refers to {reference}".encode(), {reference}) == text

    (ca,) = rows(store_path, f"select ca from ValidPaths where path = '{text}'")[0]
    assert ca.startswith("text:sha256:")
    assert [ref for referrer, ref in rows(store_path, REFS) if referrer == text] == [reference]


async def test_a_text_that_is_there_is_not_added_again(tmp_path: Path, calls: list[str]) -> None:
    """Each goal that resolves a derivation stores it, and most are there already (nixidae/nixidae#2401)."""
    async with _serving(tmp_path) as (store, _):
        path = await store.add_text_to_store("r", b"x", set())
        assert "add_to_store_from_dump" in calls
        calls.clear()

        answers: list[str] = []

        async def again() -> None:
            answers.append(await store.add_text_to_store("r", b"x", set()))

        async with anyio.create_task_group() as tg:
            for _ in range(AT_ONCE):
                tg.start_soon(again)

        assert answers == [path] * AT_ONCE
        # Reads that begin while one runs join the next.
        assert set(calls) == {"_valid"}
        assert len(calls) <= 3


@pytest.mark.parametrize("there", [False, True])
async def test_the_root_comes_before_the_look_for_the_path(tmp_path: Path, there: bool) -> None:
    """A collection that ends while the root is taken leaves no answer that names a path without files."""
    async with _serving(tmp_path) as (store, _):
        rooted: list[str] = []
        if there:
            await store.add_text_to_store("r", b"x", set())

        async def root(path: str) -> None:
            rooted.append(path)
            if there:
                await store.engine.invalidate_path(path)
                await anyio.Path(store.engine.layout.real_path(path)).unlink()

        path = await store.add_text_to_store("r", b"x", set(), root=root)
        assert rooted == [path]
        assert await anyio.Path(store.engine.layout.real_path(path)).read_bytes() == b"x"
        assert await store.engine.is_valid_path(path)
