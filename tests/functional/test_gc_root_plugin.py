"""A plugin of the server names GC roots: a whole pynixd, and clients that collect. nixidae/nixidae#1873.

``tests/unit/test_gc_root_sources.py`` has the rules of the roots.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, ClassVar

import anyio
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.gc_root_sources import PLUGIN_ROOTS
from pynixd.server_plugins import ServerPlugin
from pynixd.store import local_store_for
from tests._conftest.nix_config import for_test_store
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Mapping
    from pathlib import Path

    from pynixd.server_plugins import RootSet, ServerHooks


class Roots(ServerPlugin):
    """It names what the test gives it."""

    made: ClassVar[list[Roots]] = []

    def __init__(self, options: Mapping[str, Any]) -> None:
        if options.get("fails") == "constructor":
            raise OSError("no")
        self.fails = options.get("fails")
        Roots.made.append(self)

    def attach(self, hooks: ServerHooks) -> None:
        if self.fails == "takes none":
            return
        self.roots: RootSet = hooks.gc_roots()
        if self.fails == "attach":
            raise OSError("no")

    async def run(self) -> None:
        if self.fails == "run":
            raise OSError("no")
        await anyio.sleep_forever()


HERE = f"{__name__}:Roots"


@pytest.fixture(autouse=True)
def made() -> list[Roots]:
    Roots.made = []
    return Roots.made


@asynccontextmanager
async def _serving(tmp_path: Path, *plugins: dict[str, object], managed: bool = True) -> AsyncGenerator[Server]:
    spec = make_test_spec(
        store_id="local", store_path=tmp_path / "store", no_probe=True, nix_config=for_test_store(substituters=())
    )
    store = local_store_for(spec)
    if not managed:
        store.engine.gc_elsewhere = True  # type: ignore[union-attr]  # the store of `make_test_spec` has an engine
    async with Server(
        stores={StoreId("local"): store},
        unix_path=tmp_path / "pynixd.sock",
        ssh_port=None,
        http_port=None,
        server_plugins=list(plugins),
    ) as server:
        yield server


def _url(tmp_path: Path) -> list[str]:
    return ["--store", f"unix://{tmp_path / 'pynixd.sock'}?root={tmp_path / 'store'}"]


async def _add(tmp_path: Path, name: str) -> str:
    text = tmp_path / name
    await anyio.Path(text).write_text(name)
    _rc, out, _err, _both = await run_subproc([str(NIX_BIN), "store", "add-path", *_url(tmp_path), str(text)])
    return out.strip()


async def _collects(tmp_path: Path) -> tuple[bool, str]:
    rc, _out, _err, both = await run_subproc([str(NIX_BIN), "store", "gc", *_url(tmp_path)], expected_retcode=None)
    return rc == 0, both


def _here(tmp_path: Path, path: str) -> bool:
    return (tmp_path / "store" / path.lstrip("/")).exists()


@pytest.mark.parametrize("fails", ["import", "constructor", "attach", "takes none", "run"])
async def test_no_collection_deletes_while_a_plugin_has_not_given_its_roots(tmp_path: Path, fails: str) -> None:
    use = "no_such_module:Roots" if fails == "import" else HERE
    async with _serving(tmp_path, {"use": use, "options": {"fails": fails}, "gc_roots": "outside"}):
        path = await _add(tmp_path, "named-by-a-source")
        done, said = await _collects(tmp_path)
        assert not done
        assert "'outside'" in said
        assert use in said
        assert _here(tmp_path, path)
        rc, *_rest = await run_subproc([str(NIX_BIN), "store", "info", *_url(tmp_path)], expected_retcode=None)
        assert rc == 0, "pynixd does not serve"


async def test_a_plugin_without_the_setting_gets_no_roots_and_nothing_waits(tmp_path: Path, made: list[Roots]) -> None:
    async with _serving(tmp_path, {"use": HERE}):
        assert not hasattr(made[0], "roots")
        done, said = await _collects(tmp_path)
        assert done, said


async def test_a_collection_keeps_what_the_plugin_names_also_after_a_start(tmp_path: Path, made: list[Roots]) -> None:
    async with _serving(tmp_path, {"use": HERE, "gc_roots": "outside"}):
        kept, dead = await _add(tmp_path, "kept"), await _add(tmp_path, "dead")
        assert await made[0].roots.replace({"ns/a": [kept]}) == frozenset()
        done, said = await _collects(tmp_path)
        assert done, said
        assert (_here(tmp_path, kept), _here(tmp_path, dead)) == (True, False)

    # The link alone holds it, for a pynixd that does not know the plugin.
    async with _serving(tmp_path):
        done, said = await _collects(tmp_path)
        assert done, said
        assert _here(tmp_path, kept)

    async with _serving(tmp_path, {"use": HERE, "gc_roots": "outside"}):
        await made[1].roots.replace({})
        done, said = await _collects(tmp_path)
        assert done, said
        assert not _here(tmp_path, kept), "the server before still holds it"


async def test_a_process_that_drains_writes_no_link(tmp_path: Path, made: list[Roots]) -> None:
    async with _serving(tmp_path, {"use": HERE, "gc_roots": "outside"}) as server:
        path = await _add(tmp_path, "path")
        await server.drain()
        assert await made[0].roots.replace({"a": [path]}) == {"a"}
        assert not (server.ctx.local_store.layout.state_dir / PLUGIN_ROOTS / "outside").exists()


async def test_a_store_that_another_process_collects_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="needs a store that pynixd collects"):
        async with _serving(tmp_path, {"use": HERE, "gc_roots": "outside"}, managed=False):
            pass
