"""An input goal answers a served output without importing it, when its parent cannot build here.

``docs/design/deferred-inputs.md``: the local store imports a deferred input only when a build needs it there.
The goal still names the output's path, so the parent can write its build, and it carries the narinfo of each
path the local store lacks, so the build knows its input closure. nixidae/nixidae#2022.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.derived_path import DerivedPath
from pynixd.deferred import DeferredPath
from pynixd.goals import substitute
from pynixd.goals.ensure import EnsureDerivedPathGoal
from pynixd.goals.results import goal_success
from pynixd.serde import BuildMode, StorePath
from pynixd.write_router import Signatures
from tests._conftest.probe import Local, Queue, Router, engine, info

if TYPE_CHECKING:
    from pynixd.goals.results import GoalResult

DRV = "/nix/store/00000000000000000000000000000000-clang.drv"
OUT = "/nix/store/11111111111111111111111111111111-clang"
LIBC = "/nix/store/22222222222222222222222222222222-glibc"


@pytest.fixture(autouse=True)
def _router(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(substitute, "write_router", lambda _store: Router(Signatures.TRUSTED))


async def _defer(local: Local, queue: Queue) -> GoalResult | None:
    goals = engine(local, queue)
    async with goals.running():
        goal = await goals.get_ensure_derived_path_goal(
            DerivedPath(f"{DRV}!out"), BuildMode.NORMAL, ("cache",), deferrable=True
        )
        return await goal._defer_known_outputs({"out": StorePath(path=OUT)})  # noqa: SLF001 -- the step under test


@pytest.mark.anyio
async def test_a_served_output_is_named_and_not_imported() -> None:
    result = await _defer(Local([LIBC]), Queue({OUT: info(OUT, LIBC)}))

    assert result is not None
    assert result.resolved_outputs == {"out": StorePath(path=OUT)}
    assert result.produced_paths == set()
    assert set(result.absent) == {StorePath(path=OUT)}


@pytest.mark.anyio
async def test_an_output_no_one_serves_takes_the_usual_path() -> None:
    assert await _defer(Local([]), Queue({})) is None


@pytest.mark.anyio
async def test_a_valid_output_takes_the_usual_path() -> None:
    assert await _defer(Local([OUT]), Queue({})) is None


@pytest.mark.anyio
async def test_a_deferring_goal_and_an_importing_goal_are_two_goals() -> None:
    goals = engine(Local([]), Queue({}))
    path = DerivedPath(f"{DRV}!out")

    deferring = await goals.get_ensure_derived_path_goal(path, BuildMode.NORMAL, (), deferrable=True)
    importing = await goals.get_ensure_derived_path_goal(path, BuildMode.NORMAL, ())

    assert deferring is not importing
    assert isinstance(importing, EnsureDerivedPathGoal)
    assert not importing.deferrable


def test_a_copy_keeps_what_the_store_lacks() -> None:
    result = goal_success()
    result.absent[StorePath(path=OUT)] = DeferredPath(info(OUT), ("cache",))

    assert set(result.copy().absent) == {StorePath(path=OUT)}
