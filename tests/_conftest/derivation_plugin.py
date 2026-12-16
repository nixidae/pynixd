"""A derivation plugin for tests: it marks what it touches, so a test can see each step of the interface.

`tests/functional/test_derivation_plugins.py` loads it through the configuration, as an administrator would:
`{"kind": "python", "factory": "tests._conftest.derivation_plugin:make"}`.
"""

from __future__ import annotations

import contextlib
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

import anyio

from pynixd_store.builder.plugin import PluginBuild, PluginContext, SandboxAdditions, SandboxBind, SandboxShape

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
        yield SandboxAdditions(binds=(SandboxBind(MOUNT, self.directory(build.drv_path.name)),), env={VARIABLE: "set"})
        await (mark / "finished").touch()

    def directory(self, drv_name: str) -> Path:
        return self.state_dir / "marking" / drv_name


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
