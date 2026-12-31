"""No order of events breaks the shared pool store, and without any one of its rules some order does. ``docs/design/shared-pool-store.md``."""

from __future__ import annotations

import dataclasses

import pytest

from tests._conftest.shared_pool_model import REF, TOP, Case, Rules, explore

TWO_ADDS = Case(machines=((REF, TOP), (TOP,)), unanswered=1)


@pytest.mark.parametrize(
    ("start", "states"),
    # The counts say that a change of the model changed what it tries.
    [("empty", 348_495), ("both", 71_765), ("ref", 343_188), ("late", 578_578)],
)
def test_no_order_of_events_breaks_the_store(start: str, states: int) -> None:
    assert explore(dataclasses.replace(TWO_ADDS, start=start)) == (states, set())


def test_no_order_breaks_two_collections_with_two_deaths() -> None:
    case = Case(machines=((REF, TOP),), collectors=(1, 1), deaths=2, start="both")
    assert explore(case)[1] == set()


@pytest.mark.parametrize("rule", [rule.name for rule in dataclasses.fields(Rules)])
def test_each_rule_is_needed(rule: str) -> None:
    assert explore(TWO_ADDS, dataclasses.replace(Rules(), **{rule: False}))[1]
