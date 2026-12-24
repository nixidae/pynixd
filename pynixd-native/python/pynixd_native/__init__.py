"""pynixd's per-file work in Rust, run with the GIL released (nixidae/nixidae#2153)."""

from __future__ import annotations

from ._native import link_names

__all__ = ["link_names"]
