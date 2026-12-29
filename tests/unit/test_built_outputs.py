"""What is built of a content-addressed closure (`pynixd/goals/built.py`), against a store of a few derivations.

The walk must give what Nix's client then finds by itself (`tests/closure_model.py`). nixidae/nixidae#2420.
"""

from __future__ import annotations

import random
from typing import TYPE_CHECKING

import anyio
import pytest

from pynixd.goals.built import BuiltOutputs, Under
from pynixd.goals.resolution import resolve_derivation, resolved_drv_path
from pynixd_store.store_path import StorePath
from tests._conftest.all_of import all_of
from tests.closure_model import (
    DEFERRED,
    FLOATING,
    IMPURE,
    NAMED,
    ClientStopsError,
    Model,
    client_output,
    store_path,
)

if TYPE_CHECKING:
    from pynixd.serde import DrvOutput, Realisation


async def _out(built: BuiltOutputs, drv: str) -> str | None:
    found = await built.find(StorePath(drv), {"out"})
    return None if found is None else str(found["out"].path)


@pytest.mark.anyio
async def test_a_built_closure_answers_from_the_rows_of_the_resolved_ones() -> None:
    model = Model()
    base = model.add("base", kind=NAMED)
    middle = model.add("middle", [base])
    top = model.add("top", [middle, base], kind=DEFERRED)
    model.build(middle)
    made = model.build(top)
    assert (top, "out") not in model.rows

    assert await _out(model.built(), top) == made


@pytest.mark.anyio
async def test_a_content_addressed_producer_is_looked_up_under_its_resolved_path() -> None:
    """The shape of dynhetz: the producer has inputs, so no row carries its own path."""
    model = Model()
    base = model.add("base")
    producer = model.add("inner.drv", [base])
    inner = model.add("inner")
    top = model.add("top", produced=[producer])
    model.build(base)
    model.build(producer, to=inner)
    model.build(inner)
    made = model.build(top)

    assert await _out(model.built(), top) == made


@pytest.mark.anyio
async def test_a_produced_drv_is_rooted_before_its_validity_is_asked() -> None:
    """Nothing else roots it, and the client reads it after this request. nixidae/nixidae#1636."""
    model = Model()
    producer = model.add("inner.drv")
    inner = model.add("inner")
    top = model.add("top", produced=[producer])
    model.build(producer, to=inner)
    model.build(inner)
    model.build(top)

    await _out(model.built(), top)

    assert model.held == [inner]
    assert model.log.index(f"hold {inner}") < model.log.index(f"valid {inner}")


@pytest.mark.anyio
@pytest.mark.parametrize("own_row", [False, True])
@pytest.mark.parametrize("file", ["gone", "left"])
async def test_a_collected_produced_drv_leaves_no_answer(own_row: bool, file: str) -> None:
    """The client would stop there, so a row of the top derivation does not help. nixidae/nixidae#1245."""
    model = Model()
    producer = model.add("inner.drv")
    inner = model.add("inner")
    top = model.add("top", produced=[producer])
    user = model.add("user", [top])
    model.build(producer, to=inner)
    model.build(inner)
    model.build(top)
    model.build(user)
    if own_row:
        model.build(top, original=True)
        model.build(user, original=True)
    (model.gone if file == "gone" else model.left).add(inner)

    built = model.built()
    assert await _out(built, user) is None
    assert await _out(built, top) is None


@pytest.mark.anyio
async def test_an_input_that_was_never_realised_leaves_the_derivations_own_row() -> None:
    """A cache gave `top` under its own path, and nobody built `dep` here: the client asks under that path too."""
    model = Model()
    dep = model.add("dep")
    top = model.add("top", [dep])
    made = model.build(top, original=True)

    found = await model.built().find(StorePath(top), {"out"})

    assert found is not None
    assert str(found["out"].path) == made
    assert found["out"].under is Under.ORIGINAL


@pytest.mark.anyio
async def test_a_row_under_the_original_alone_answers_for_itself_and_not_for_an_input() -> None:
    """`dep` resolves, so a client that asks for `top` looks for `dep` under the resolved path, and finds nothing."""
    model = Model()
    base = model.add("base")
    dep = model.add("dep", [base])
    top = model.add("top", [dep])
    model.build(base)
    made = model.build(dep, original=True)

    built = model.built()

    assert await _out(built, top) is None
    assert await _out(built, dep) == made


@pytest.mark.anyio
async def test_an_impure_derivation_has_no_answer() -> None:
    model = Model()
    impure = model.add("impure", kind=IMPURE)
    top = model.add("top", [impure], kind=IMPURE)
    model.rows[impure, "out"] = store_path(90, "old")

    built = model.built()

    assert await _out(built, impure) is None
    assert await _out(built, top) is None


@pytest.mark.anyio
async def test_rows_that_lead_in_a_circle_end_the_walk() -> None:
    """No build makes them, and a trusted client can register any row."""
    model = Model()
    producer = model.add("inner.drv")
    top = model.add("top", produced=[producer])
    user = model.add("user", [top])
    model.build(producer, to=top)

    built = model.built()

    with anyio.fail_after(5):
        assert await _out(built, user) is None
        assert await _out(built, top) is None


@pytest.mark.anyio
async def test_each_wanted_output_must_be_built() -> None:
    model = Model()
    base = model.add("base")
    model.build(base)
    top = model.add("top", [base], outputs=("dev", "out"))
    out = model.build(top)
    built = model.built()

    assert await built.find(StorePath(top), {"dev", "out"}) is None
    assert await _out(built, top) == out
    dev = model.build(top, "dev")
    both = await model.built().find(StorePath(top), {"dev", "out"})
    assert both is not None
    assert {name: str(output.path) for name, output in both.items()} == {"dev": dev, "out": out}


@pytest.mark.anyio
async def test_a_second_output_of_an_opened_derivation_is_asked_for() -> None:
    """Two derivations of one walk use two outputs of a third, and one of them comes later."""
    model = Model()
    shared = model.add("shared", outputs=("dev", "out"))
    model.build(shared)
    model.build(shared, "dev")
    late = model.add("late", [shared])
    model.drvs[late].input_drvs[next(iter(model.drvs[late].input_drvs))] = ["dev"]
    model.build(late)
    top = model.add("top", [shared, late])
    made = model.build(top)

    assert await _out(model.built(), top) == made


@pytest.mark.anyio
async def test_a_request_reads_and_asks_once() -> None:
    """A chain with nothing built at its end, asked from the top down as the goals do."""
    model = Model()
    chain = [model.add("link-0")]
    for number in range(1, 200):
        chain.append(model.add(f"link-{number}", [chain[-1]]))
    built = model.built()

    for drv in reversed(chain):
        assert await _out(built, drv) is None

    assert model.asked["read"] == len(chain)
    # Once in the walk, and once more for the goal's own answer.
    assert model.asked["row"] == 2 * len(chain)


@pytest.mark.anyio
async def test_a_deep_chain_and_a_wide_derivation() -> None:
    model = Model()
    drv = model.add("deep-0")
    made = model.build(drv)
    for number in range(1, 2_000):
        above = StorePath(model.add(f"deep-{number}", [drv]))
        # Not `Model.build`, which walks the whole chain for each one.
        resolved = resolve_derivation(model.drvs[str(above)], above, {(StorePath(drv), "out"): StorePath(made)})
        made = store_path(500_000 + number, "made")
        model.rows[str(resolved_drv_path(resolved, above)), "out"] = made
        drv = str(above)
    wide = model.add("wide", [model.add(f"leaf-{n}", kind=NAMED) for n in range(2_000)] + [drv])

    built = model.built()

    assert await _out(built, drv) == made
    assert await _out(built, wide) is None


@pytest.mark.anyio
async def test_goals_that_start_together_share_one_walk() -> None:
    model = Model()
    base = model.add("base")
    model.build(base)
    tops = [model.add(f"top-{n}", [base]) for n in range(20)]
    made = [model.build(top) for top in tops]
    built = model.built()

    assert await all_of(*(_out(built, top) for top in [*tops, *tops])) == [*made, *made]
    assert model.asked["read"] == 21


@pytest.mark.anyio
async def test_an_input_built_to_another_path_voids_what_was_resolved_with_the_old_one() -> None:
    """The old output was collected and the new build differs: the client resolves `top` with the new path."""
    model = Model()
    dep = model.add("dep")
    top = model.add("top", [dep])
    model.build(dep)
    old = model.build(top)
    built = model.built()
    assert await _out(built, top) == old

    new = StorePath(model.build(dep))
    built.note(StorePath(dep), {"out": new})

    assert await _out(built, top) is None


@pytest.mark.anyio
async def test_the_same_path_again_keeps_the_memory() -> None:
    model = Model()
    dep = model.add("dep")
    made = model.build(dep)
    built = model.built()
    await _out(built, dep)

    built.note(StorePath(dep), {"out": StorePath(made)})
    await _out(built, dep)

    assert model.asked["read"] == 1


@pytest.mark.anyio
@pytest.mark.parametrize("seed", range(150))
async def test_the_answer_is_what_the_client_finds(seed: int) -> None:
    """Random closures, partly built. An answer is what the client finds, or a row under the derivation's own path."""
    dice = random.Random(seed)
    model = Model()
    drvs: list[str] = []
    producers: list[str] = []
    for number in range(dice.randint(3, 14)):
        inputs = dice.sample(drvs, dice.randint(0, min(3, len(drvs))))
        produced = [p for p in dice.sample(producers, min(1, len(producers))) if p not in inputs]
        kind = dice.choices([FLOATING, DEFERRED, NAMED, IMPURE], [6, 2, 2, 0.3])[0]
        if kind == DEFERRED and not inputs and not produced:
            kind = FLOATING
        drv = model.add(f"d{number}", inputs, produced=produced, kind=kind)
        fate = dice.random()
        if kind in (FLOATING, DEFERRED):
            try:
                if fate < 0.75:
                    model.build(drv)
                if fate > 0.65:
                    model.build(drv, original=True)
            except ClientStopsError:
                pass
        if drvs and dice.random() < 0.3:
            producer = model.add(f"p{number}.drv", dice.sample(drvs, 1))
            try:
                model.build(producer, to=dice.choice(drvs))
            except ClientStopsError:
                continue
            producers.append(producer)
        drvs.append(drv)
        if dice.random() < 0.04:
            model.gone.add(dice.choice(drvs))

    built = model.built()
    for drv in dice.sample(drvs, len(drvs)):
        if drv in model.gone:
            continue
        got = await _out(built, drv)
        own = model.rows.get((drv, "out"))
        try:
            client = client_output(model, drv, "out")
        except ClientStopsError:
            assert got is None, drv
            continue
        expected = str(client) if client is not None else (None if model.drvs[drv].is_impure else own)
        assert got == expected, drv


@pytest.mark.anyio
async def test_a_missing_drv_below_a_deep_chain_is_no_answer() -> None:
    """The word goes up by a list: by calls it took three frames a level, and Python's stack has a thousand."""
    model = Model()
    producer = model.add("inner.drv")
    inner = model.add("inner")
    model.build(producer, to=inner)
    model.gone.add(inner)
    drv = model.add("deep-0", produced=[producer])
    for number in range(1, 2_000):
        drv = model.add(f"deep-{number}", [drv])

    assert await _out(model.built(), drv) is None


@pytest.mark.anyio
@pytest.mark.parametrize("how", ["note", "a_drv_came"])
async def test_a_drv_that_is_made_again_gives_its_built_outputs_back(how: str) -> None:
    """The output of the produced derivation is still there, so nothing builds it again."""
    model = Model()
    producer = model.add("inner.drv")
    inner = model.add("inner")
    other = model.add("other")
    top = model.add("top", [other], produced=[producer])
    model.build(other)
    model.build(producer, to=inner)
    made = model.build(inner)
    above = model.build(top)
    model.gone.add(inner)
    built = model.built()
    assert await _out(built, top) is None
    assert await _out(built, inner) is None

    model.gone.remove(inner)
    if how == "note":
        built.note(StorePath(producer), {"out": StorePath(inner)})
    else:
        built.a_drv_came()

    assert await _out(built, inner) == made
    assert await _out(built, top) == above
    assert model.log.count(f"read {other}") == 1


@pytest.mark.anyio
async def test_an_input_built_at_last_voids_an_answer_that_leaned_on_its_absence() -> None:
    """`top` did not resolve, so its own row answered. Now it resolves, and the client looks under another path."""
    model = Model()
    dep = model.add("dep")
    top = model.add("top", [dep])
    user = model.add("user", [top])
    model.build(top, original=True)
    old = model.build(user)
    assert await _out(model.built(), user) == old
    built = model.built()
    await _out(built, top)

    built.note(StorePath(dep), {"out": StorePath(model.build(dep))})

    assert client_output(model, user, "out") is None
    assert await _out(built, user) is None


@pytest.mark.anyio
async def test_a_first_build_of_another_input_keeps_the_memory() -> None:
    """Each build of a closure ends with a path that was unknown. To forget all then would cost a walk for each."""
    model = Model()
    drvs = [model.add(f"d{number}") for number in range(5)]
    top = model.add("top", drvs)
    built = model.built()
    await _out(built, top)
    reads = model.asked["read"]

    for drv in drvs:
        built.note(StorePath(drv), {"out": StorePath(model.build(drv))})
        await _out(built, top)

    assert model.asked["read"] == reads


@pytest.mark.anyio
async def test_a_produced_drv_is_rooted_and_checked_when_its_outputs_were_answered_before() -> None:
    model = Model()
    producer = model.add("inner.drv")
    inner = model.add("inner")
    model.build(producer, to=inner)
    model.build(inner)
    top = model.add("top", produced=[producer])
    second = model.add("second", produced=[producer])
    model.build(top)
    made = model.build(second)
    model.left.add(inner)
    built = model.built()

    await _out(built, inner)
    assert model.held == []
    assert await _out(built, top) is None
    assert model.held == [inner]

    model.left.remove(inner)
    built.a_drv_came()
    assert await _out(built, second) == made
    held = len(model.held)
    third = model.add("third", produced=[producer])
    assert await _out(built, third) is None
    assert len(model.held) == held


class _Failing(Model):
    """A store that fails, or waits for ever, at one question for a realisation."""

    at = 3
    waits = False

    async def find_realisation(self, key: DrvOutput, drv_path: StorePath, *, by_path: bool) -> Realisation | None:
        if self.asked["row"] == self.at:
            self.asked["row"] += 1
            if self.waits:
                await anyio.sleep_forever()
            raise OSError("the database is gone")
        return await super().find_realisation(key, drv_path, by_path=by_path)


@pytest.mark.anyio
@pytest.mark.parametrize("waits", [False, True], ids=["fails", "is-cancelled"])
async def test_a_walk_that_ends_early_leaves_nothing_wrong_behind(waits: bool) -> None:
    model = _Failing()
    model.waits = waits
    drv = model.add("d0")
    made = model.build(drv)
    for number in range(1, 8):
        drv = model.add(f"d{number}", [drv])
        made = model.build(drv)
    built: BuiltOutputs = model.built()

    if waits:
        with anyio.move_on_after(0.05) as scope:
            await _out(built, drv)
        assert scope.cancelled_caught
    else:
        with pytest.RaisesGroup(OSError):
            await _out(built, drv)

    with anyio.fail_after(5):
        assert await _out(built, drv) == made
