"""Plugins of the whole server: one that fails takes nothing else with it. nixidae/nixidae#2509."""

from __future__ import annotations

import asyncio
import sys
from types import ModuleType
from typing import TYPE_CHECKING, Any

import anyio
import asyncssh
import pytest
from pydantic import ValidationError

from pynixd import metrics
from pynixd.config import PynixdSettings, ServerPluginSpec
from pynixd.server_plugins import LoadedPlugin, ServerHooks, ServerPlugin, load_server_plugins
from pynixd.ssh_key_sources import KeySources

if TYPE_CHECKING:
    from collections.abc import Mapping

    from pynixd.server_plugins import KeySet

MODULE = "a_plugin_from_outside"


class _Keys(ServerPlugin):
    def __init__(self, options: Mapping[str, Any]) -> None:
        self.options = options
        self.keys: KeySet | None = None

    def attach(self, hooks: ServerHooks) -> None:
        self.keys = hooks.ssh_keys()
        assert hooks.ssh_keys() is self.keys

    async def run(self) -> None:
        await anyio.sleep_forever()


class _BadConstructor(_Keys):
    def __init__(self, options: Mapping[str, Any]) -> None:
        raise OSError("no")


class _BadAttach(_Keys):
    def attach(self, hooks: ServerHooks) -> None:
        super().attach(hooks)
        raise SystemExit("no")


class _NoSubclass:
    """It has each method, and nothing says that it is made for this."""

    def __init__(self, options: Mapping[str, Any]) -> None:
        del options

    def attach(self, hooks: ServerHooks) -> None:
        hooks.ssh_keys()

    async def run(self) -> None:
        pass


@pytest.fixture(autouse=True)
def module(monkeypatch: pytest.MonkeyPatch) -> None:
    made = ModuleType(MODULE)
    for one in (_Keys, _BadConstructor, _BadAttach, _NoSubclass):
        setattr(made, one.__name__, one)
    made.other = dict  # type: ignore[attr-defined]  # a module that the test makes
    monkeypatch.setitem(sys.modules, MODULE, made)


def _spec(name: str, **options: object) -> ServerPluginSpec:
    return ServerPluginSpec(use=f"{MODULE}:{name}", options=options)


async def test_those_that_do_not_load_leave_the_others() -> None:
    sources = KeySources()
    loaded = await load_server_plugins(
        [
            ServerPluginSpec(use="no_such_module:Keys"),
            _spec("Missing"),
            _spec("other"),
            _spec("_NoSubclass"),
            _spec("_BadConstructor"),
            _spec("_BadAttach"),
            _spec("_Keys", url="u"),
            _spec("_Keys"),
        ],
        sources,
    )
    assert [one.name for one in loaded] == [f"{MODULE}:_Keys", f"{MODULE}:_Keys#2"]
    first = loaded[0].plugin
    assert isinstance(first, _Keys)
    assert first.options == {"url": "u"}
    assert [one.name for one in sources._sets] == [one.name for one in loaded], "a plugin that failed left its keys"


@pytest.mark.parametrize("value", [{"use": "module"}, {"use": ":Keys"}, {"use": "a:b", "unknown": 1}, {}])
def test_a_setting_of_another_shape_is_refused(value: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        PynixdSettings.model_validate({"server_plugins": [value]})


class _PanicError(BaseException):
    pass


class _Ends(_Keys):
    """Ends in each way, and then runs."""

    def __init__(self) -> None:
        super().__init__({})
        self.ways = ["return", "raise", "group", "exit", "cancelled"]
        self.runs = anyio.Event()

    async def run(self) -> None:
        if not self.ways:
            self.runs.set()
            await anyio.sleep_forever()
        match self.ways.pop(0):
            case "raise":
                raise RuntimeError("no")
            case "group":
                # As a panic of an extension in Rust, in a group of the plugin's own.
                raise BaseExceptionGroup("no", [_PanicError()])
            case "exit":
                raise SystemExit(3)
            case "cancelled":
                # As from `await` of a task that somebody cancelled.
                raise asyncio.CancelledError  # noqa: TID251 -- what the test is about
            case _:
                return


async def test_a_plugin_that_ends_runs_again() -> None:
    plugin, sources, key = _Ends(), KeySources(), asyncssh.generate_private_key("ssh-ed25519")
    plugin.attach(ServerHooks("ends", sources))
    assert plugin.keys is not None
    await plugin.keys.replace([(" ".join(key.export_public_key().decode().split()[:2]), "mine")])
    ran_again = False
    runs = metrics.SERVER_PLUGIN_RUNS.labels(plugin="ends")
    async with anyio.create_task_group() as tg:

        async def keep() -> None:
            await LoadedPlugin("ends", plugin).keep_running(first_pause=0.001, longest_pause=0.002)

        tg.start_soon(keep)
        await plugin.runs.wait()
        ran_again = True
        assert runs._value.get() == 1
        assert sources.labels_of(key.public_data) == ("mine",), "the keys went with the run that failed"
        tg.cancel_scope.cancel()
    assert ran_again
