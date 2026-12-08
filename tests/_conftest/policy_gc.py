"""`PolicyGcStore` for a test fake with a `layout` and a `db`, as the collector's fakes have."""

from __future__ import annotations

from typing import Any

from pynixd_store.gc import GarbagePlanner


def planner_over_layout(
    store: Any,  # noqa: ANN401 -- any fake with a `layout` and a `db`
) -> GarbagePlanner:
    """`PolicyGcStore.garbage_planner` for such a fake: `garbage_planner = planner_over_layout`."""
    return GarbagePlanner(store.layout, store.db)
