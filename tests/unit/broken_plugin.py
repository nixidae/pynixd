"""A module that fails at its import, with another error than a missing module: `test_routes.py`."""

from __future__ import annotations

raise RuntimeError("no engine here")
