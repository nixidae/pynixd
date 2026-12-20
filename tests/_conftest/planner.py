"""A planner as pydd's: a recursive-nix build that adds a chain of derivations, each naming the one before.

On sg1 one add failed with "path '...drv' is not valid" for a derivation its planner had added (2026-12-20,
nixidae/nixidae#1967). Several planners at once interleave their adds in one store.
"""

from __future__ import annotations

from typing import Final

LENGTH: Final = 200
"""Derivations in each chain: the size of a small npm graph."""
PLANNERS: Final = 4
"""Planners at once."""


def expression(name: str, nix: str) -> str:
    """The planner *name*: its output holds the last `.drv` of its chain. *nix* is a Nix in the store."""
    return f"""
derivation {{
  name = "{name}"; system = builtins.currentSystem; builder = "/bin/sh";
  requiredSystemFeatures = [ "recursive-nix" ];
  PATH = "${{builtins.storePath "{nix}"}}/bin";
  chain = builtins.toFile "{name}.nix" ''
    let step = prev: i: derivation {{
      name = "{name}-" + toString i; system = builtins.currentSystem; builder = "/bin/sh";
      args = [ "-c" ("echo " + toString i + " > $out") ]; prev = if prev == null then "" else prev;
    }};
    in builtins.foldl' step null (builtins.genList (i: i + 1) {LENGTH})
  '';
  args = [ "-c" "export HOME=$TMPDIR; nix-instantiate $chain > $out" ];
}}
"""


def missing(name: str, last: str, valid: set[str], refs: set[tuple[str, str]]) -> str | None:
    """What the store lacks of planner *name*'s chain, or `None`: *last* its output's text, *refs* (referrer, reference)."""
    if not last.endswith(f"-{name}-{LENGTH}.drv"):
        return f"{name}: the output names {last!r}, not the last derivation of its chain"
    chain = {path for path in valid if f"-{name}-" in path and path.endswith(".drv")}
    if len(chain) != LENGTH:
        return f"{name}: the store holds {len(chain)} of the {LENGTH} derivations"
    linked = {reference for referrer, reference in refs if referrer in chain and reference in chain}
    if len(linked) != LENGTH - 1:
        return f"{name}: {len(linked)} of the {LENGTH - 1} links of the chain are registered"
    return None
