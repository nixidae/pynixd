"""A store of a few content-addressed derivations in dicts, and what Nix's client finds in it.

:func:`client_output` is ``outputs-query.cc`` of Nix written down step by step, with recursion and no memory.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, cast

import anyio
import anyio.lowlevel

from pynixd.goals.built import BuiltOutputs
from pynixd.goals.resolution import resolve_derivation, resolved_drv_path
from pynixd.serde import Realisation
from pynixd_store.drv_parser import parse_drv
from pynixd_store.store_path import StorePath

if TYPE_CHECKING:
    from collections.abc import Collection, Iterable

    from pynixd.store.base import Store
    from pynixd_store.drv_parser import Derivation

FLOATING, DEFERRED, NAMED, IMPURE = "floating", "deferred", "named", "impure"


def store_path(number: int, name: str) -> str:
    return f"/nix/store/{number:032d}-{name}"


@dataclass
class Model:
    """A store in dicts, which counts what it is asked."""

    drvs: dict[str, Derivation] = field(default_factory=dict)
    rows: dict[tuple[str, str], str] = field(default_factory=dict)
    gone: set[str] = field(default_factory=set)
    """Collected: no file, and not valid."""
    left: set[str] = field(default_factory=set)
    """Not valid, and the file is still there."""
    held: list[str] = field(default_factory=list)
    asked: Counter[str] = field(default_factory=Counter)
    log: list[str] = field(default_factory=list)
    number: int = 0

    def add(
        self,
        name: str,
        inputs: Iterable[str] = (),
        *,
        produced: Iterable[str] = (),
        kind: str = FLOATING,
        outputs: Collection[str] = ("out",),
    ) -> str:
        """A derivation that uses `out` of *inputs*, and `out` of what `out` of each of *produced* is."""
        self.number += 1
        path = store_path(self.number, f"{name}.drv")
        written = ",".join(
            {
                FLOATING: f'("{o}","","r:sha256","")',
                IMPURE: f'("{o}","","r:sha256","impure")',
                DEFERRED: f'("{o}","","","")',
                NAMED: f'("{o}","{store_path(self.number, name)}-{o}","","")',
            }[kind]
            for o in sorted(outputs)
        )
        static = [(i, f'("{i}",["out"])') for i in inputs]
        dynamic = [(i, f'("{i}",([],[("out",["out"])]))') for i in produced]
        uses = ",".join(text for _, text in sorted(static + dynamic))
        head = 'DrvWithVersion("xp-dyn-drv",' if dynamic else "Derive("
        text = f'{head}[{written}],[{uses}],[],"x86_64-linux","/bin/sh",[],[("name","{name}")])'
        self.drvs[path] = parse_drv(text)
        return path

    def build(self, drv: str, output: str = "out", *, to: str | None = None, original: bool = False) -> str:
        """The row that a build of *drv* leaves: under the resolved derivation, or under *drv* for a substituted one."""
        self.number += 1
        made = to or store_path(self.number, "made")
        under = drv if original else str(client(self, drv)[1])
        self.rows[under, output] = made
        return made

    async def read_derivations(self, paths: Iterable[str]) -> dict[str, Derivation | None]:
        found = {}
        for path in paths:
            self.asked["read"] += 1
            self.log.append(f"read {path}")
            found[path] = None if path in self.gone else self.drvs.get(path)
        await anyio.lowlevel.checkpoint()
        return found

    async def is_valid_path(self, path: StorePath) -> bool:
        self.log.append(f"valid {path}")
        await anyio.lowlevel.checkpoint()
        return str(path) not in self.gone | self.left

    async def hold(self, paths: Collection[StorePath]) -> None:
        self.log += [f"hold {path}" for path in paths]
        self.held += [str(path) for path in paths]

    async def find_realisation(self, key: Any, drv_path: StorePath, *, by_path: bool) -> Realisation | None:
        del by_path  # the layout of a binary cache
        self.asked["row"] += 1
        await anyio.lowlevel.checkpoint()
        found = self.rows.get((str(drv_path), key.output_name))
        return None if found is None else Realisation(id=key, out_path=StorePath(found))

    def built(self) -> BuiltOutputs:
        return BuiltOutputs(cast("Store", self), self.hold)


class ClientStopsError(Exception):
    """The client throws: a `.drv` that it reads is not there."""


def client(model: Model, path: str) -> tuple[Derivation, StorePath]:
    """`resolveDerivation`: the derivation, and the path that its realisations are asked under.

    It looks at every input before it gives up. Nix gives up at the first one with no path, and so misses that the `.drv` of
    a later one is gone. The walk is as strict as this.
    """
    drv = model.drvs.get(path)
    if drv is None or path in model.gone:
        raise ClientStopsError(path)
    if not drv.should_resolve(ca_derivations=True):
        return drv, StorePath(path)
    found: dict[tuple[StorePath | str, ...], StorePath | None] = {}
    for child, names in drv.input_drvs.items():
        for name in names:
            found[child, name] = client_output(model, str(child), name)
    for child, node in drv.dynamic_input_drvs.items():
        assert list(node.children) == ["out"]
        produced = client_output(model, str(child), "out")
        found[child, "out", "out"] = None if produced is None else client_output(model, str(produced), "out")
    inputs = {place: output for place, output in found.items() if output is not None}
    if len(inputs) < len(found):
        return drv, StorePath(path)
    return drv, resolved_drv_path(resolve_derivation(drv, StorePath(path), inputs), StorePath(path))


def client_output(model: Model, path: str, name: str) -> StorePath | None:
    """`deepQueryPartialDerivationOutputImpl`."""
    drv = model.drvs.get(path)
    if drv is None or path in model.gone:
        raise ClientStopsError(path)
    named = drv.output_paths()[name]
    if named.base():
        return named
    if drv.is_impure:
        return None
    found = model.rows.get((str(client(model, path)[1]), name))
    return None if found is None else StorePath(found)
