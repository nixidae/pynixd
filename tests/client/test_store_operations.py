"""Nix's own client code drives `nix daemon` and pynixd with the same generated operations (nixidae/nixidae#1249).

huggorm binds libstore's `Store`, so each operation here is the call a Nix
command makes, with a typed result. Each example starts both daemons on empty
stores, applies one list of operations to both, and compares each result or
error. hypothesis shrinks a divergence to the shortest list that shows it.

A difference that makes pynixd better is not loosened here: it gets a
`NIX-DEVIATION` or `NIX-DEFECT` marker and a test of its own.
"""

from __future__ import annotations

import itertools
import os
from pathlib import Path

import anyio
import huggorm  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
import pytest
from hypothesis import HealthCheck, Phase, given, settings
from hypothesis.database import DirectoryBasedExampleDatabase

from tests.client.arms import open_arms
from tests.client.ops import Abandon, Body, Build, Make, Op, Outcome, Race, operations, run
from tests.client.parsers import every_lane

_examples = itertools.count()
_SLOW = [HealthCheck.too_slow, HealthCheck.data_too_large]
# Not `Phase.explain`: it ran one failing example 509 times, 306 s, to say which part of it mattered.
_PHASES = [Phase.explicit, Phase.reuse, Phase.generate, Phase.target, Phase.shrink]


def _database() -> DirectoryBasedExampleDatabase | None:
    # A shrunk failure outlives the guest only under `/artifacts`.
    logs = os.environ.get("PYNIXD_TEST_LOG_DIR")
    return None if logs is None else DirectoryBasedExampleDatabase(Path(logs) / "hypothesis")


# The standard set: the same few lists every run, and no example database, because `/work` is a store copy.
STANDARD = settings(
    max_examples=8, derandomize=True, database=None, deadline=None, suppress_health_check=_SLOW, phases=_PHASES
)
EXTENDED = settings(max_examples=300, database=_database(), deadline=None, suppress_health_check=_SLOW, phases=_PHASES)


async def _compare(ops: list[Op], answers: list[Outcome] | None) -> None:
    example = next(_examples)
    async with open_arms(example) as arms, huggorm.AsyncSession() as session:
        uris = [f"unix://{arms.control}", f"unix://{arms.pynixd}"]
        stores = {uri: session.store(uri) for uri in uris}
        staging = session.store("dummy://?read-only=false")
        divergence = await run(stores, ops, arms.control.parent / f"data{example}", staging, session.store, answers)
    if divergence is not None:
        pytest.fail(divergence.describe(), pytrace=False)


# Each way a build ends, as the control's first and second build of one derivation say it.
ENDS = {
    Body.WRITE: ("success", "built", "success", "already-valid"),
    Body.FAIL: ("failure", "permanent-failure", "failure", "permanent-failure"),
    Body.FIXED: ("success", "built", "success", "already-valid"),
    Body.FIXED_WRONG: ("failure", "output-rejected", "failure", "output-rejected"),
}


@pytest.mark.parametrize("body", list(Body))
def test_a_build_ends_the_same(body: Body) -> None:
    """Lists the sample may not draw: each way a build ends, then the same build again."""
    answers: list[Outcome] = []
    anyio.run(_compare, [Make(name=f"client-{body}", body=body, text="hello"), Build(1), Build(1)], answers)
    make, first, second = answers[:3]
    assert make.error is None, make
    assert isinstance(first.value, tuple), first
    assert isinstance(second.value, tuple), second
    assert (*first.value[:2], *second.value[:2]) == ENDS[body], (first, second)


# A slow builder, given up half-way, and the same derivation built by three clients at once. The fixed output with
# a wrong hash is the shape of nixidae/nixidae#1903: its client went away, and the next build waited for ever.
CONTESTED = {
    f"{body}-{name}": [Make(name=f"client-{body}", body=body, text="hello", slow=True), op, Build(1)]
    for body in Body
    for name, op in (("abandoned", Abandon(1, after=0.5)), ("raced", Race(1, clients=3)))
}


@pytest.mark.parametrize("ops", CONTESTED.values(), ids=list(CONTESTED))
def test_a_contested_build_ends_the_same(ops: list[Op]) -> None:
    anyio.run(_compare, ops, None)


@every_lane
@pytest.mark.parametrize("body", list(Body))
def test_a_derivation_with_no_name_is_refused_the_same(body: Body, run: str) -> None:
    """A `.drv` named `-.drv`, whose output path is blank. The extended set found that Nix before 2.36 words the
    refusal its own way, and that master leaves the derivation's name out of it (`_on_purpose`)."""
    answers: list[Outcome] = []
    anyio.run(_compare, [Make(name="", body=body, text="")], answers)
    assert answers[0].error is not None, answers[0]


@STANDARD
@given(ops=operations)
def test_the_daemons_answer_the_same_sample(ops: list[Op]) -> None:
    anyio.run(_compare, ops, None)


@pytest.mark.extended
@EXTENDED
@given(ops=operations)
def test_the_daemons_answer_the_same(ops: list[Op]) -> None:
    anyio.run(_compare, ops, None)
