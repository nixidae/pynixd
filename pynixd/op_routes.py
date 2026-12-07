"""Which side answers a protocol operation of the local store: the daemon, or pynixd.

nixidae/nixidae#1155 moves the store's work into pynixd one operation at a
time, and `docs/design/daemonless.md` lists the operations. An operation that
pynixd can answer has three routes:

- `daemon`: the daemon answers, and pynixd's answer is not computed.
- `shadow`: the daemon answers. pynixd computes its own answer too, compares
  the two and counts the outcome (`pynixd_op_shadow_total`). Only for an
  answer that writes nothing, because both sides run.
- `pynixd`: pynixd answers. A case it cannot answer still goes to the daemon,
  and `pynixd_op_fallthrough_total` counts each one. The operation is pynixd's
  alone when that counter stays at zero under real traffic.

An operation that pynixd cannot answer always goes to the daemon.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING

from nix_daemon_protocol.operations import STANDARD_OPERATIONS

if TYPE_CHECKING:
    from collections.abc import Mapping

__all__ = ["OPERATION_NAMES", "OpRoute", "Owned", "Routes", "routes_for"]

#: The name of each standard operation, as `op_routes` in the config spells it.
OPERATION_NAMES: frozenset[str] = frozenset(op.name for op in STANDARD_OPERATIONS)
_OP_CODES = {op.name: op.code for op in STANDARD_OPERATIONS}
_OP_NAMES = {op.code: op.name for op in STANDARD_OPERATIONS}


class OpRoute(StrEnum):
    daemon = "daemon"
    shadow = "shadow"
    pynixd = "pynixd"


@dataclass(frozen=True)
class Owned:
    """pynixd's answer to one operation: the store method, and its default route."""

    method: str
    #: The route when the config names none. A new answer starts at `daemon`,
    #: and moves to `pynixd` once shadow traffic shows it agrees.
    default: OpRoute = OpRoute.daemon
    #: An answer that writes cannot run beside the daemon's, so it has no shadow.
    writes: bool = False
    #: List fields of the response whose order Nix leaves unspecified. The
    #: shadow sorts them before it compares: `FindRoots` walks an unordered map.
    unordered: frozenset[str] = frozenset()


@dataclass(frozen=True)
class Routes:
    """The route of each operation pynixd can answer, and the routes the config sets by hand."""

    routes: dict[int, OpRoute]
    configured: dict[int, OpRoute]


def routes_for(
    owned: Mapping[int, Owned], named: Mapping[str, OpRoute], *, has_daemon: bool, pynixd_writes: bool
) -> Routes:
    """The routes of *owned*, from the config's *named* routes; `ValueError` for a route the store cannot take.

    An answer that writes defaults to the daemon even with writes on: only a route set by hand takes it.
    With no daemon, every answer is pynixd's.
    """
    configured = {_OP_CODES[name]: route for name, route in named.items()}
    for op, route in configured.items():
        if route is OpRoute.daemon:
            continue
        answer = owned.get(op)
        if answer is None:
            raise ValueError(f"op_routes: pynixd has no answer to {_OP_NAMES[op]}; its route is daemon")
        if route is OpRoute.shadow and answer.writes:
            raise ValueError(f"op_routes: {_OP_NAMES[op]} writes, so it cannot run beside the daemon in shadow")
        if answer.writes and not pynixd_writes:
            raise ValueError(f"op_routes: {_OP_NAMES[op]} writes the store, and pynixd_writes is off")
    routes = {
        op: configured.get(
            op, OpRoute.pynixd if not has_daemon else OpRoute.daemon if answer.writes else answer.default
        )
        for op, answer in owned.items()
    }
    return Routes(routes=routes, configured=configured)
