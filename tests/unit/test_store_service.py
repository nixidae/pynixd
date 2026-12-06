"""`StoreService`: the store a front serves, and what builds for it (`docs/design/store-architecture.md`)."""

from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING, cast

from pynixd.goals.engine import GoalEngine
from pynixd.service import Goals

if TYPE_CHECKING:
    from pynixd.context import PynixdContext


def test_each_request_to_the_goals_is_its_own_engine() -> None:
    """The build queue tells apart the requests that still want a build by their engine's id (nixidae/nixidae#325)."""
    ctx = cast("PynixdContext", SimpleNamespace())
    goals = Goals(ctx)

    first, second = goals.request(), goals.request()

    assert isinstance(first, GoalEngine)
    assert first is not second
    assert first.request_id != second.request_id
    assert first.ctx is ctx
