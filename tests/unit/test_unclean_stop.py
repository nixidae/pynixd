"""After a machine stop with writes in flight, the paths registered last are hashed again (nixidae/nixidae#1699).

sg1's central came back from a watchdog reset with 95 valid paths whose files were empty.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from pynixd_store import unclean
from pynixd_store.nar_fs import dump_path
from pynixd_store.payload import Nar
from pynixd_store.source import Pieces
from tests.unit.test_import_off_loop import PATH, _engine, _info, _pieces, _tree

if TYPE_CHECKING:
    from pathlib import Path

    from pynixd_store.engine import StoreEngine

pytestmark = pytest.mark.anyio

REFERRER = StorePath(path=f"/nix/store/{'2' * 32}-referrer")


async def _add(engine: StoreEngine, info: ValidPathInfo, nar: bytes) -> None:
    await engine.add_to_store(info, Nar(Pieces(_pieces(nar))), repair=False)


def _referrer(at: Path) -> tuple[ValidPathInfo, bytes]:
    at.write_text(str(PATH))
    nar = b"".join(dump_path(at))
    unkeyed = _info(nar).info
    unkeyed.references = {PATH}
    return ValidPathInfo(path=REFERRER, info=unkeyed), nar


def _empty(file: Path) -> None:
    """What a machine stop leaves of a file whose data never reached the disk."""
    file.chmod(0o644)
    os.truncate(file, 0)


async def test_a_damaged_path_loses_its_row_and_its_files(tmp_path: Path) -> None:
    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine:
        await _add(engine, _info(nar), nar)
        _empty(engine.layout.real_path(PATH) / "data")

        removed, kept = await engine.check_after_unclean_stop(0)

        assert (removed, kept) == ([str(PATH)], [])
        assert not await engine.is_valid_path_uncached(str(PATH))
        assert not os.path.lexists(engine.layout.real_path(PATH))


async def test_a_good_path_and_an_older_damaged_one_stay(tmp_path: Path) -> None:
    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine:
        await _add(engine, _info(nar), nar)

        assert await engine.check_after_unclean_stop(0) == ([], [])
        _empty(engine.layout.real_path(PATH) / "data")
        # Registered before the window: the check does not look at it.
        assert await engine.check_after_unclean_stop(2**40) == ([], [])
        assert await engine.is_valid_path_uncached(str(PATH))


async def test_a_damaged_path_with_a_valid_referrer_stays(tmp_path: Path) -> None:
    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine:
        await _add(engine, _info(nar), nar)
        info, referrer_nar = _referrer(tmp_path / "referrer")
        await _add(engine, info, referrer_nar)
        _empty(engine.layout.real_path(PATH) / "data")

        assert await engine.check_after_unclean_stop(0) == ([], [str(PATH)])
        assert await engine.is_valid_path_uncached(str(PATH))
        assert await engine.is_valid_path_uncached(str(REFERRER))


async def test_a_damaged_referrer_goes_first_and_frees_what_it_refers_to(tmp_path: Path) -> None:
    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine:
        await _add(engine, _info(nar), nar)
        info, referrer_nar = _referrer(tmp_path / "referrer")
        await _add(engine, info, referrer_nar)
        _empty(engine.layout.real_path(PATH) / "data")
        _empty(engine.layout.real_path(REFERRER))

        removed, kept = await engine.check_after_unclean_stop(0)

        assert (removed, kept) == ([str(REFERRER), str(PATH)], [])


def test_the_marker_says_whether_the_last_run_stopped_cleanly(tmp_path: Path) -> None:
    assert unclean.last_heartbeat(tmp_path) is None
    unclean.beat(tmp_path, 1_796_300_000)
    assert unclean.last_heartbeat(tmp_path) == 1_796_300_000
    unclean.clear(tmp_path)
    assert unclean.last_heartbeat(tmp_path) is None
    assert sorted(os.listdir(tmp_path)) == []
