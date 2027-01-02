"""Plugins of the whole server (:attr:`server_plugins`): a class outside of pynixd that feeds one of its hooks.

A plugin subclasses :class:`ServerPlugin`. It runs in pynixd's process, with all its rights. One that fails takes nothing
else with it: pynixd goes on, also without it. ``docs/design/ssh-key-sources.md``, ``docs/design/gc-root-sources.md``.
"""

from __future__ import annotations

import time
from abc import ABC, abstractmethod
from collections import Counter
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

import anyio
import anyio.to_thread
import structlog

from pynixd_store.builder.plugin import PluginError

from . import metrics
from .gc_root_sources import RootSet as RootSet  # the name that a plugin imports
from .plugins import find_callable
from .ssh_key_sources import KeySet as KeySet  # the name that a plugin imports

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from .config import ServerPluginSpec
    from .ssh_key_sources import KeySources

log = structlog.get_logger(__name__)

FIRST_PAUSE: Final = 1.0
LONGEST_PAUSE: Final = 60.0
END_TIMEOUT: Final = 5.0


class ServerPlugin(ABC):
    """A plugin of the whole server.

    The constructor and :meth:`attach` run on the event loop while pynixd starts, so they do no I/O.
    """

    def __init__(self, options: Mapping[str, Any]) -> None:  # noqa: B027 -- a plugin without options needs no constructor
        """Take ``options`` of the plugin's setting. They are JSON, and their shape is the plugin's own."""

    @abstractmethod
    def attach(self, hooks: ServerHooks) -> None:
        """Take the hooks that this plugin feeds, before a listener opens."""

    @abstractmethod
    async def run(self) -> None:
        """The plugin's work, for as long as pynixd runs.

        pynixd runs it again after a pause when it raises or returns, and cancels it at the end. It waits
        :data:`END_TIMEOUT` seconds for the plugin to end then, and closes the store without it.
        """


class ServerHooks:
    """What one plugin may feed."""

    def __init__(self, name: str, key_sources: KeySources, roots: RootSet | None = None) -> None:
        self._name = name
        self._key_sources = key_sources
        self._ssh_keys: KeySet | None = None
        self._roots = roots
        self._took_roots = False

    def ssh_keys(self) -> KeySet:
        """The SSH keys that this plugin names. Each call answers the same set."""
        if self._ssh_keys is None:
            self._ssh_keys = self._key_sources.new_set(self._name)
        return self._ssh_keys

    def gc_roots(self) -> RootSet:
        """The GC roots that this plugin names. Its setting has ``gc_roots``, or this is an error."""
        if self._roots is None:
            raise PluginError(f"'{self._name}' feeds GC roots, and its entry in server_plugins has no gc_roots")
        self._took_roots = True
        return self._roots

    def check(self) -> None:
        """Refuse a plugin whose setting promises what it does not feed: collections would wait for it, and say nothing
        of the mistake."""
        if self._roots is not None and not self._took_roots:
            raise PluginError(f"'{self._name}' has gc_roots in server_plugins, and feeds no GC roots")

    def drop(self) -> None:
        """Take back every hook, for a plugin that did not load. Collections go on waiting for its GC roots."""
        if self._ssh_keys is not None:
            self._key_sources.drop(self._ssh_keys)
            self._ssh_keys = None


@dataclass(frozen=True, slots=True)
class LoadedPlugin:
    name: str
    """Its ``use``, with a number when a second one has the same."""
    plugin: ServerPlugin

    async def keep_running(self, *, first_pause: float = FIRST_PAUSE, longest_pause: float = LONGEST_PAUSE) -> None:
        """Run the plugin until the caller is cancelled. What the plugin set stays while it waits."""
        running = metrics.SERVER_PLUGIN_RUNS.labels(plugin=self.name)
        pause = first_pause
        while True:
            began = time.monotonic()
            running.set(1)
            # A group of its own: a plugin that awaits a task that somebody cancelled raises the cancellation itself, and
            # only this keeps it from looking like the end of pynixd.
            async with anyio.create_task_group() as alone:
                alone.start_soon(self._run_once)
            running.set(0)
            if time.monotonic() - began >= longest_pause:
                pause = first_pause
            log.error("server_plugin_stopped", plugin=self.name, again_in=pause)
            await anyio.sleep(pause)
            pause = min(pause * 2, longest_pause)

    async def _run_once(self) -> None:
        try:
            await self.plugin.run()
        except anyio.get_cancelled_exc_class():
            raise
        except BaseException:  # a plugin's own group, `sys.exit` and a panic in Rust are no `Exception`
            log.exception("server_plugin_failed", plugin=self.name)


def named(specs: Iterable[ServerPluginSpec]) -> list[tuple[str, ServerPluginSpec]]:
    """*specs*, each with the name of its plugin in the log and the metrics (:attr:`LoadedPlugin.name`)."""
    found: list[tuple[str, ServerPluginSpec]] = []
    seen: Counter[str] = Counter()
    for spec in specs:
        seen[spec.use] += 1
        found.append((spec.use if seen[spec.use] == 1 else f"{spec.use}#{seen[spec.use]}", spec))
    return found


async def load_server_plugins(
    specs: Iterable[ServerPluginSpec], key_sources: KeySources, roots: Mapping[str, RootSet]
) -> list[LoadedPlugin]:
    """The plugins of *specs* that load. One that does not is an error in the log, and pynixd starts without it.

    *roots* has the GC roots of each plugin whose setting names them, by the plugin's name.
    """
    loaded: list[LoadedPlugin] = []
    for name, spec in named(specs):
        metrics.SERVER_PLUGIN_RUNS.labels(plugin=name).set(0)
        hooks = ServerHooks(name, key_sources, roots.get(name))
        try:
            make = await anyio.to_thread.run_sync(find_callable, spec.use)
            if not isinstance(make, type) or not issubclass(make, ServerPlugin):
                raise PluginError(f"'{spec.use}' is no subclass of pynixd.server_plugins.ServerPlugin")
            plugin = make(spec.options)
            plugin.attach(hooks)
            hooks.check()
        except anyio.get_cancelled_exc_class():
            raise
        except BaseException:  # as in `_run_once`
            hooks.drop()
            log.exception("server_plugin_not_loaded", plugin=name, collections_wait=name in roots)
            continue
        loaded.append(LoadedPlugin(name, plugin))
        log.info("server_plugin_loaded", plugin=name)
    return loaded
