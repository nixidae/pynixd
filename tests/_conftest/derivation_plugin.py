"""A derivation plugin for tests: it marks what it touches, so a test can see each step of the interface.

`tests/functional/test_derivation_plugins.py` loads it through the configuration, as an administrator would:
`{"kind": "python", "factory": "tests._conftest.derivation_plugin:make"}`.
"""

from __future__ import annotations

import contextlib
import shutil
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

import anyio
import anyio.to_thread

from pynixd_store.builder.plugin import (
    Lasting,
    PluginBuild,
    PluginContext,
    Reclaimable,
    SandboxAdditions,
    SandboxBind,
    SandboxShape,
)
from tests._conftest.postgres import store_rows

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Mapping
    from pathlib import Path

    from nix_daemon_protocol.basic_derivation import BasicDerivation

MOUNT: Final = "/marking"
VARIABLE: Final = "PYNIXD_MARKING"
REFUSE: Final = "refuseMarking"
"""A derivation with this attribute set is refused by the plugin."""
FAIL: Final = "failMarking"
"""A derivation with this attribute set makes the plugin's `prepare` raise."""


@dataclass(frozen=True, slots=True)
class MarkingPlugin:
    name: str
    feature: str
    state_dir: Path
    network: bool

    def refusal(self, build: PluginBuild) -> str | None:
        return "the derivation asks to be refused" if REFUSE in build.drv.env else None

    def shape(self, drv: BasicDerivation) -> SandboxShape:
        del drv
        return SandboxShape(network=self.network)

    @contextlib.asynccontextmanager
    async def prepare(self, build: PluginBuild) -> AsyncIterator[SandboxAdditions]:
        if FAIL in build.drv.env:
            raise OSError("the derivation asks prepare to fail")
        mark = anyio.Path(self.directory(build.drv_path.name))
        await mark.mkdir(parents=True)
        await mark.chmod(0o777)
        await (mark / "prepared").touch()
        if build.lasting is not None:
            await build.lasting.enter_async_context(self._until_registered(build, build.lasting))
            await build.say("said before the builder")
        yield SandboxAdditions(binds=(SandboxBind(MOUNT, self.directory(build.drv_path.name)),), env={VARIABLE: "set"})
        await (mark / "finished").touch()

    @contextlib.asynccontextmanager
    async def _until_registered(self, build: PluginBuild, lasting: Lasting) -> AsyncIterator[None]:
        """At its end, notes how the build ended and whether the outputs are registered then."""
        try:
            yield
        finally:
            mark = self.directory(build.drv_path.name)
            out = build.drv.env["out"]
            ((there,),) = store_rows(
                self.state_dir / "db/db.sqlite", f"select count(*) from ValidPaths where path = '{out}'"
            )
            (mark / "ended").write_text(
                f"finished={(mark / 'finished').exists()} passed={lasting.passed} there={there}"
            )
            await build.say("said after the builder")

    def directory(self, drv_name: str) -> Path:
        return self.state_dir / "marking" / drv_name

    async def reclaimable(self) -> list[Reclaimable]:
        """Each build's marks: the collector reclaims them as it reclaims an engine's cache."""
        pieces: list[Reclaimable] = []
        root = anyio.Path(self.state_dir / "marking")
        if not await root.exists():
            return pieces
        async for mark in root.iterdir():
            st = await mark.stat()
            pieces.append(Reclaimable(mark.name, st.st_mtime, st.st_dev))
        return pieces

    async def reclaim(self, piece: Reclaimable, need: int | None) -> int | None:
        del need
        mark = self.directory(piece.name)
        await anyio.to_thread.run_sync(lambda: shutil.rmtree(mark))
        return 1


def make(options: Mapping[str, Any], context: PluginContext) -> MarkingPlugin:
    return MarkingPlugin(
        name=str(options.get("name", "marking")),
        feature=str(options.get("feature", "marking")),
        state_dir=context.state_dir,
        network=bool(options.get("network", False)),
    )


def not_a_plugin(options: Mapping[str, Any], context: PluginContext) -> object:
    del options, context
    return object()
