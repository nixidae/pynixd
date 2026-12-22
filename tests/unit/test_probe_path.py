"""A probe answers whether a path could be substituted, by the substitute goal's own rules, and imports nothing.

A deferred input (``docs/design/deferred-inputs.md``) is one the local store
does not import while it waits for the build. Whether an input may wait is the
question :class:`SubstitutePathGoal` answers with ``found``: a candidate whose
signatures the client's keys accept, and every reference found too. A probe that
asked a looser question would defer an input that the import later cannot
have. nixidae/nixidae#2022.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from pynixd.goals import substitute
from pynixd.serde import StorePath
from pynixd.write_router import Signatures
from tests._conftest.probe import Local, Queue, Router, engine, info

if TYPE_CHECKING:
    from pynixd.goals.substitute import Availability

TOOLCHAIN = "/nix/store/11111111111111111111111111111111-clang"
LIBC = "/nix/store/22222222222222222222222222222222-glibc"
HERE = "/nix/store/33333333333333333333333333333333-bash"


@pytest.fixture(autouse=True)
def _router(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(substitute, "write_router", lambda _store: Router(Signatures.TRUSTED))


async def _probe(path: str, local: Local, queue: Queue) -> Availability:
    goals = engine(local, queue)
    async with goals.running():
        goal = await goals.get_probe_path_goal(StorePath(path=path), ("cache",))
        return await goal.result()


@pytest.mark.anyio
async def test_a_served_path_is_available_with_the_infos_of_what_the_store_lacks() -> None:
    queue = Queue({TOOLCHAIN: info(TOOLCHAIN, LIBC, HERE), LIBC: info(LIBC)})

    probe = await _probe(TOOLCHAIN, Local([HERE]), queue)

    assert probe.found
    assert set(probe.absent) == {StorePath(path=TOOLCHAIN), StorePath(path=LIBC)}
    deferred = probe.absent[StorePath(path=TOOLCHAIN)]
    assert deferred.info.info.nar_size == 1000
    assert deferred.substituter_ids == ("cache",)


@pytest.mark.anyio
async def test_a_valid_path_is_available_and_lacks_nothing() -> None:
    probe = await _probe(HERE, Local([HERE]), Queue({}))

    assert probe.found
    assert probe.absent == {}


@pytest.mark.anyio
async def test_a_path_whose_reference_no_one_serves_is_not_available() -> None:
    probe = await _probe(TOOLCHAIN, Local([]), Queue({TOOLCHAIN: info(TOOLCHAIN, LIBC)}))

    assert not probe.found


@pytest.mark.anyio
async def test_an_unsigned_substitute_is_not_available(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(substitute, "write_router", lambda _store: Router(Signatures.UNTRUSTED))

    probe = await _probe(LIBC, Local([]), Queue({LIBC: info(LIBC)}, trusted=False))

    assert not probe.found
