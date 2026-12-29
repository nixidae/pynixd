"""The goal of a content-addressed derivation asks what is built before it goes to its inputs. nixidae/nixidae#2420."""

from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest

from nix_daemon_protocol.constants import FEATURE_REALISATION_WITH_PATH
from nix_daemon_protocol.derived_path import DerivedPath
from pynixd.goals.ensure import EnsureDerivedPathGoal
from pynixd.goals.results import GoalResult, goal_success
from pynixd.serde import BuildMode
from pynixd_store.drv_hash import output_hashes
from pynixd_store.store_path import StorePath
from tests.closure_model import IMPURE, NAMED, Model
from tests.goal_fakes import FakeGoalEngine
from tests.goal_group import result_of

if TYPE_CHECKING:
    from pynixd.goals.engine import GoalEngine
    from pynixd_store.drv_hash import OutputHashes
    from pynixd_store.drv_parser import Derivation


class _Store(Model):
    """The model as a goal's local store, which keys realisations by path."""

    features: frozenset[str] = frozenset({FEATURE_REALISATION_WITH_PATH})

    async def read_derivation(self, path: str) -> Derivation | None:
        return (await self.read_derivations([str(path)]))[str(path)]

    async def output_hashes(self, parsed: Derivation) -> OutputHashes | None:
        return await output_hashes(parsed, self.read_derivation)

    async def add_text_to_store(self, name: str, text: bytes, references: set[str], *, root: object = None) -> str:
        del text, references, root
        self.asked["written"] += 1
        return f"/nix/store/{'9' * 32}-{name}"


class _Engine(FakeGoalEngine):
    def __init__(self, store: _Store) -> None:
        super().__init__()
        self.ctx = SimpleNamespace(local_store=store, trust=SimpleNamespace(experimental_features=frozenset()))

    def mark_contents_good(self, path: StorePath) -> None:
        del path


def _goal(engine: _Engine, path: str, mode: BuildMode = BuildMode.NORMAL) -> EnsureDerivedPathGoal:
    return EnsureDerivedPathGoal(
        engine=cast("GoalEngine", engine),
        derived_path=DerivedPath(path),
        build_mode=mode,
        substituter_ids=(),
    )


def _built_closure() -> tuple[_Store, str, str]:
    """A top above a content-addressed producer with an input, all built: no row is under an original path."""
    store = _Store()
    base = store.add("base")
    producer = store.add("inner.drv", [base])
    inner = store.add("inner")
    top = store.add("top", produced=[producer])
    store.build(base)
    store.build(producer, to=inner)
    store.build(inner)
    return store, top, store.build(top)


def _built_above_a_named_one() -> tuple[_Store, str, str]:
    """As :func:`_built_closure`, and simple enough that the goal can go on to a build with fake inputs."""
    store = _Store()
    top = store.add("top", [store.add("base", kind=NAMED)])
    return store, top, store.build(top)


@pytest.mark.anyio
async def test_a_built_closure_starts_no_goal_and_writes_nothing() -> None:
    store, top, made = _built_closure()
    engine = _Engine(store)

    result = await result_of(_goal(engine, f"{top}!out"))

    assert str(result.resolved_outputs["out"]) == made
    assert (engine.child_goals, engine.build_goals, store.asked["written"]) == ([], [], 0)
    # A manifest of a whole cluster is one derivation of 37 MB, so nobody reads it twice (nixidae/nixidae#2319).
    assert store.log.count(f"read {top}") == 1


@pytest.mark.anyio
async def test_the_answer_is_under_the_id_of_the_original() -> None:
    """A client of the older shape reads the path by this id, and Nix computes it from the derivation that it has."""
    store, top, made = _built_closure()

    result = await result_of(_goal(_Engine(store), f"{top}!out"))

    hashes = await store.output_hashes(store.drvs[top])
    assert hashes is not None
    built = result.result.built_outputs
    assert built is not None
    assert {key: StorePath(str(realisation.out_path)) for key, realisation in built.items()} == {
        f"sha256:{hashes['out']}!out": StorePath(made)
    }


@pytest.mark.anyio
async def test_an_output_that_is_gone_is_no_answer() -> None:
    store, top, made = _built_above_a_named_one()
    store.gone.add(made)
    engine = _Engine(store)

    await result_of(_goal(engine, f"{top}!out"))

    assert len(engine.build_goals) == 1


@pytest.mark.anyio
@pytest.mark.parametrize("mode", [BuildMode.CHECK, BuildMode.REPAIR])
async def test_a_check_and_a_repair_do_not_ask(mode: BuildMode, monkeypatch: pytest.MonkeyPatch) -> None:
    store, top, _made = _built_above_a_named_one()

    async def asked(*_: object) -> None:
        pytest.fail("a check and a repair build again")

    goal = _goal(_Engine(store), f"{top}!out", mode)
    monkeypatch.setattr(goal, "_what_is_built", asked)

    async def nothing(*_: Any) -> None:
        return None

    monkeypatch.setattr(goal, "_repair_if_valid", nothing)
    await result_of(goal)


@pytest.mark.anyio
@pytest.mark.parametrize("features", [{FEATURE_REALISATION_WITH_PATH}, set()], ids=["by-path", "by-hash"])
async def test_an_impure_derivation_is_not_asked_for(features: set[str]) -> None:
    store = _Store()
    store.features = frozenset(features)
    impure = store.add("impure", kind=IMPURE)
    store.rows[impure, "out"] = store.build(store.add("other"))
    engine = _Engine(store)

    await result_of(_goal(engine, f"{impure}!out"))

    assert len(engine.build_goals) == 1


async def _end_with(engine: _Engine, path: str, output: str) -> None:
    """A goal for *path* that ends with *output*."""
    goal = _goal(engine, path)

    async def produce() -> GoalResult:
        made = goal_success()
        made.resolved_outputs = {"out": StorePath(output)}
        return made

    goal._produce = produce  # type: ignore[method-assign]  # noqa: SLF001 -- how it got there does not matter
    await result_of(goal)


@pytest.mark.anyio
@pytest.mark.parametrize("nested", [False, True])
async def test_a_goal_that_ends_with_another_path_empties_the_memory(nested: bool) -> None:
    """The outputs of a nested path are of the derivation that a build made, so they say nothing of the producer."""
    store, top, _made = _built_closure()
    engine = _Engine(store)
    await engine.built.find(StorePath(top), {"out"})
    reads = store.asked["read"]

    await _end_with(engine, f"{top}!out!out" if nested else f"{top}!out", f"/nix/store/{'8' * 32}-other")
    await engine.built.find(StorePath(top), {"out"})

    assert (store.asked["read"] == reads) is nested
