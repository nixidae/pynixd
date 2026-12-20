"""Planners in build pods: each writes a chain of derivations through its daemon socket, at once. nixidae/nixidae#1967.

A pydd planner on recursive Nix adds hundreds of `.drv` files, each naming the ones it added before. On sg1 one
add failed with "path '...drv' is not valid" for a derivation the same planner had added earlier (2026-12-20,
on a nixkube-builder). Here `nix-instantiate` in the builder does the same adds: every `.drv` of the chain goes
through AddToStore with the one before it as a reference. Several planners run at once on each arm, so their
adds interleave in one builder store.
"""

from __future__ import annotations

import shlex
from typing import TYPE_CHECKING

import anyio
from cloud_helpers import nix_string
from daemon_helpers import as_tester
from vivarium_runner import MachineError

if TYPE_CHECKING:
    from collections.abc import Mapping

    from vivarium_runner import Machine, Machines

LENGTH = 200
"""Derivations in each planner's chain: the size of a small npm graph."""
PLANNERS = 4
"""Planners of one arm at once."""


def chain(name: str, busybox: str) -> str:
    """A chain of *LENGTH* derivations, each naming the one before.

    No `${`: the text sits in a string of the outer expression, which would interpolate it.
    """
    return (
        f'let b = builtins.storePath "{busybox}"; step = prev: i: derivation {{'
        f' name = "{name}-" + toString i; system = builtins.currentSystem;'
        ' builder = b + "/bin/sh"; args = [ "-c" ("echo " + toString i + " > $out") ];'
        ' prev = if prev == null then "" else prev; };'
        f" in builtins.foldl' step null (builtins.genList (i: i + 1) {LENGTH})"
    )


async def _plan(cp: Machine, settings: Mapping[str, str], feature: str, name: str) -> None:
    """One planner build: it instantiates its chain in the pod, and its output names the last `.drv`."""
    script = (
        f"export HOME=$TMPDIR; echo {shlex.quote(chain(name, settings['busybox']))} > e.nix;"
        " d=$(${nix}/bin/nix-instantiate e.nix) || exit 3; echo $d > $out"
    )
    expression = (
        f'let bb = builtins.storePath "{settings["busybox"]}"; nix = builtins.storePath "{settings["nix"]}"; in'
        " derivation {"
        f" name = {nix_string(name)};"
        f' system = "{settings["system"]}";'
        ' builder = "${bb}/bin/sh";'
        f' args = [ "-c" {nix_string(script)} ];'
        f' requiredSystemFeatures = [ {nix_string(feature)} "recursive-nix" ]; }}'
    )
    out = (await as_tester(cp, f"nix-build --no-out-link --expr {shlex.quote(expression)}", timeout=900)).strip()
    last = (await cp.succeed(f"cat {out}")).stdout.strip()
    if not last.endswith(f"-{name}-{LENGTH}.drv"):
        raise MachineError(f"[cp] {name}: the planner's output names {last!r}, not the last derivation of its chain")
    await cp.succeed(f"nix-store --verify-path {shlex.quote(last)}")
    closure = (await cp.succeed(f"nix-store --query --requisites {shlex.quote(last)}")).stdout.split()
    planned = [path for path in closure if f"-{name}-" in path and path.endswith(".drv")]
    if len(planned) != LENGTH:
        raise MachineError(f"[cp] {name}: central holds {len(planned)} of the {LENGTH} derivations of the chain")


async def test(vms: Machines) -> None:
    cp, settings = vms.cp, vms.settings
    await cp.wait_for_unit("pynixd.service")
    for arm, feature in (("pod", settings["podBuildFeature"]), ("farm", settings["podFarmFeature"])):
        async with anyio.create_task_group() as tg:
            for i in range(PLANNERS):
                tg.start_soon(_plan, cp, settings, feature, f"{arm}plan{i}")
        print(f"[test] {arm}: {PLANNERS} planners at once each added a chain of {LENGTH} derivations")
