"""Staging imports a build's deferred inputs only where the build needs them, and costs nothing without them.

``docs/design/deferred-inputs.md``, nixidae/nixidae#2022.
"""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING, Any

import pytest

from nix_daemon_protocol.store_path import StorePath
from pynixd.deferred import DeferredPath
from pynixd.staging import InputsUnavailable, Stager, deferred_closure
from tests._conftest.probe import info

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Collection, Set

    from nix_daemon_protocol.valid_path_info import ValidPathInfo

CLANG = StorePath("/nix/store/11111111111111111111111111111111-clang")
LLVM = StorePath("/nix/store/22222222222222222222222222222222-llvm")
LIBC = StorePath("/nix/store/33333333333333333333333333333333-glibc")
SRC = StorePath("/nix/store/44444444444444444444444444444444-source")

ABSENT = {
    CLANG: DeferredPath(info(str(CLANG), str(LLVM), str(LIBC)), ("r2",)),
    LLVM: DeferredPath(info(str(LLVM), str(LIBC)), ("r2",)),
    SRC: DeferredPath(info(str(SRC)), ("cache.nixos.org",), (("trusted-public-keys", "k"),)),
}


class _Store:
    def __init__(self, valid: Collection[StorePath]) -> None:
        self.valid = set(valid)
        self.queries: list[str] = []

    async def query_valid_paths(self, paths: Set[StorePath], /, *, substitute: bool = False) -> set[StorePath]:
        self.queries.append("valid")
        return set(paths) & self.valid

    async def query_closure_with_info(self, paths: Set[StorePath], /) -> list[ValidPathInfo]:
        self.queries.append("closure")
        return [info(str(p)) for p in paths if p in self.valid]


class _Imports:
    def __init__(self, gives: Collection[StorePath]) -> None:
        self.gives = set(gives)
        self.calls: list[tuple[list[StorePath], tuple[str, ...], Any]] = []
        self.roots_opened = 0

    def importer(self, _hold: Any) -> Any:
        async def run(paths: Collection[StorePath], ids: tuple[str, ...], keys: Any) -> set[StorePath]:
            self.calls.append((sorted(paths, key=str), ids, keys))
            return set(paths) & self.gives

        return run

    @contextlib.asynccontextmanager
    async def roots(self) -> AsyncIterator[Any]:
        self.roots_opened += 1

        async def hold(_paths: Collection[StorePath]) -> None:
            pass

        yield hold


def test_the_deferred_closure_follows_deferred_references_only() -> None:
    assert set(deferred_closure([CLANG], ABSENT)) == {CLANG, LLVM}
    assert deferred_closure([LIBC], ABSENT) == {}


@pytest.mark.anyio
async def test_nothing_deferred_opens_no_session_and_asks_nothing() -> None:
    local, imports = _Store([LIBC]), _Imports([])
    stager = Stager(local, imports.importer, imports.roots)

    async with stager.staging("x.drv", {}) as staged:
        assert await staged.into_local([LIBC]) == set()
        assert await staged.view.query_closure_with_info({LIBC}) == [info(str(LIBC))]

    assert imports.roots_opened == 0
    assert local.queries == ["closure"]


@pytest.mark.anyio
async def test_the_view_answers_the_deferred_part_from_the_narinfos() -> None:
    stager = Stager(_Store([LIBC]), _Imports([]).importer, _Imports([]).roots)

    async with stager.staging("x.drv", ABSENT) as staged:
        closure = {i.path for i in await staged.view.query_closure_with_info({CLANG})}

    assert closure == {CLANG, LLVM, LIBC}


@pytest.mark.anyio
async def test_a_builder_that_holds_every_deferred_input_makes_the_local_store_import_nothing() -> None:
    imports = _Imports([CLANG, LLVM])
    stager = Stager(_Store([LIBC]), imports.importer, imports.roots)

    async with stager.staging("x.drv", ABSENT) as staged:
        assert await staged.into_local([CLANG], target=_Store([CLANG, LLVM, LIBC])) == set()

    assert imports.calls == []


@pytest.mark.anyio
async def test_only_what_the_builder_lacks_is_imported_under_its_own_trust() -> None:
    imports = _Imports([CLANG, SRC])
    stager = Stager(_Store([LIBC]), imports.importer, imports.roots)
    builder = _Store([LLVM, LIBC])

    async with stager.staging("x.drv", ABSENT) as staged:
        got = await staged.into_local([CLANG, SRC], target=builder)

    assert got == {CLANG, SRC}
    assert builder.queries == ["valid"]
    assert sorted(imports.calls, key=str) == sorted(
        [([CLANG], ("r2",), ()), ([SRC], ("cache.nixos.org",), (("trusted-public-keys", "k"),))], key=str
    )


@pytest.mark.anyio
async def test_an_input_no_import_gives_fails_the_build_by_name() -> None:
    imports = _Imports([])
    stager = Stager(_Store([LIBC]), imports.importer, imports.roots)

    async with stager.staging("x.drv", ABSENT) as staged:
        with pytest.raises(InputsUnavailable) as raised:
            await staged.into_local([SRC])

    assert raised.value.paths == {SRC}
    assert "x.drv" in str(raised.value)
