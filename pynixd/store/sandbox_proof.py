"""What pynixd's own sandbox proves it builds, with as few probe builds as tell its systems apart (nixidae/nixidae#2351).

A daemon's probe asks every system and every feature on each system (:mod:`.probe`), as nothing here knows how that
daemon builds. This sandbox is pynixd's own, so systems that it builds in the same way share one probe.
"""

from __future__ import annotations

import sys
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

import anyio

from pynixd_store.builder.spec import runs_32bit

from .probe import probe_features, probe_systems

if TYPE_CHECKING:
    from pynixd_store.builder.settings import BuildSettings

type Answer = tuple[str, bool, str]
"""A probe's name, whether the sandbox built it, and why it did not."""

type BuildProbe = Callable[[str, str, str, list[str], dict[str, str] | None], Awaitable[Answer | None]]
"""Build one probe: its name, system, required feature, arguments and environment. ``None``: no answer in time."""

_SANDBOX: Final = "pynixd's sandbox"


@dataclass(frozen=True, slots=True)
class Proof:
    """What the probes proved, and whether every one of them answered."""

    matrix: dict[str, set[str]]
    complete: bool
    """``False`` after a timeout: a system or feature that *matrix* lacks may be one this machine builds."""


def way_of_building(system: str, settings: BuildSettings) -> str:
    """What names the way a build for *system* runs: one feature probe answers for every system with the same.

    Every Linux build runs the same shell in the same sandbox, whatever system it names: Nix takes
    ``x86_64-v1-linux`` and its siblings from the CPU (``globals.cc:251``), and no probe can tell them apart. An
    external builder gets the system's name, and a Mac starts each system's builder for its own CPU type.
    """
    if not sys.platform.startswith("linux") or any(system in b.systems for b in settings.external_builders):
        return system
    return _SANDBOX


def _groups[K](systems: Iterable[str], own: str, key: Callable[[str], K]) -> dict[str, set[str]]:
    """*systems* by *key*, each group under the one to probe: *own*, this machine's system, where it is a member."""
    groups: dict[K, set[str]] = {}
    for system in systems:
        groups.setdefault(key(system), set()).add(system)
    return {own if own in group else min(group): group for group in groups.values()}


class SandboxProbes:
    """The probes of one sandbox. It keeps each answer, so :meth:`run` again builds only what had none."""

    def __init__(self, store_id: str, build: BuildProbe) -> None:
        self._store_id = store_id
        self._build = build
        self._answers: dict[tuple[str, str], Answer] = {}

    async def run(self, settings: BuildSettings, features: set[str]) -> Proof:
        """What the sandbox builds of the systems of *settings*, each with those of *features* that built."""
        systems = {settings.system, *settings.extra_platforms}
        by_system = _groups(
            systems, settings.system, lambda system: (way_of_building(system, settings), runs_32bit(system))
        )
        by_way = _groups(systems, settings.system, lambda system: way_of_building(system, settings))
        complete = True

        async def send(
            name: str, system: str, required: str, args: list[str], extra_env: dict[str, str] | None = None, /
        ) -> Answer:
            nonlocal complete
            answer = self._answers.get((system, required))
            if answer is None:
                answer = await self._build(name, system, required, args, extra_env)
                if answer is None:
                    complete = False
                    return name, False, "the probe did not end in time"
                self._answers[system, required] = answer
            return answer

        proven: set[str] = set()
        tested: dict[str, set[str]] = {}

        async def prove_systems() -> None:
            built = await probe_systems(self._store_id, send, set(by_system), limiter)
            proven.update(*(by_system[system] for system in built))

        async def prove_features() -> None:
            tested.update(await probe_features(self._store_id, send, set(by_way), features, limiter))

        # All at once: `PROBE_CONCURRENCY` is for an SSH server's sessions, and no SSH runs here. A start waits for
        # them, so one time limit bounds them all: two in a row pass systemd's 90 s.
        limiter = anyio.CapacityLimiter(len(by_system) + max(1, len(by_way) * len(features)))
        async with anyio.create_task_group() as tg:
            tg.start_soon(prove_systems)
            tg.start_soon(prove_features)
        built_on = {system: tested[probed] for probed, group in by_way.items() for system in group}
        return Proof({system: set(built_on[system]) for system in proven}, complete)
