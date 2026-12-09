"""The two sides of a parity test: pynixd's store, or a reference Nix daemon over the same kind of store."""

from __future__ import annotations

from enum import StrEnum

__all__ = ["Side"]


class Side(StrEnum):
    pynixd = "pynixd"
    daemon = "daemon"
