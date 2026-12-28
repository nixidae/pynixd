"""After a machine stop with writes in flight, the paths registered last are hashed again (nixidae/nixidae#1699).

sg1's central came back from a watchdog reset with 95 valid paths whose files were empty.
"""

from __future__ import annotations

import os
import sys
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Final

import anyio
import anyio.to_thread
import pytest

from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from nix_daemon_protocol.wire_time import Time
from pynixd_store import add, unclean, verify
from pynixd_store.nar_fs import dump_path
from pynixd_store.payload import Nar
from pynixd_store.source import Pieces
from tests.unit.test_import_off_loop import PATH, _engine, _info, _pieces, _tree

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    from pynixd_store.engine import StoreEngine

pytestmark = pytest.mark.anyio

PRESENT = StorePath(path=f"/nix/store/{'3' * 32}-present")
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

        repaired = await engine.check_after_unclean_stop(0)

        assert repaired == ([str(PATH)], [])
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


async def test_a_path_with_a_row_is_checked_whatever_its_time(tmp_path: Path) -> None:
    """A copied path keeps the ``registrationTime`` of its source, so no time finds it."""
    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine:
        info = _info(nar)
        info.info.registration_time = Time(ts=1)
        await _add(engine, info, nar)
        _empty(engine.layout.real_path(PATH) / "data")
        assert await engine.check_after_unclean_stop() == ([], [])

        await engine.register_valid_paths([info])  # As a caller that did not sync the files.

        assert await engine.check_after_unclean_stop() == ([str(PATH)], [])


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

        repaired = await engine.check_after_unclean_stop(0)

        assert repaired == ([str(REFERRER), str(PATH)], [])


async def _add_present(engine: StoreEngine, at: Path) -> None:
    """A path with its files: a store directory with none of the valid paths reads as not mounted."""
    at.write_text("here")
    nar = b"".join(dump_path(at))
    await _add(engine, ValidPathInfo(path=PRESENT, info=_info(nar).info), nar)


async def test_an_old_path_with_no_files_loses_its_row(tmp_path: Path) -> None:
    """A collection unlinked both, and the machine stopped before the delete of their rows was on the disk."""
    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine:
        await _add_present(engine, tmp_path / "present")
        await _add(engine, _info(nar), nar)
        info, referrer_nar = _referrer(tmp_path / "referrer")
        await _add(engine, info, referrer_nar)
        add.delete_path(engine.layout.real_path(PATH))
        add.delete_path(engine.layout.real_path(REFERRER))

        repaired = await engine.check_after_unclean_stop(2**40)

        assert repaired == ([str(REFERRER), str(PATH)], [])
        assert not await engine.is_valid_path_uncached(str(PATH))
        assert not await engine.is_valid_path_uncached(str(REFERRER))
        assert await engine.is_valid_path_uncached(str(PRESENT))


@pytest.mark.parametrize("since", [0, 2**40])
async def test_a_path_with_no_files_stays_for_a_referrer_that_has_them(tmp_path: Path, since: int) -> None:
    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine:
        await _add(engine, _info(nar), nar)
        info, referrer_nar = _referrer(tmp_path / "referrer")
        await _add(engine, info, referrer_nar)
        add.delete_path(engine.layout.real_path(PATH))

        assert await engine.check_after_unclean_stop(since) == ([], [str(PATH)])
        assert await engine.is_valid_path_uncached(str(PATH))


async def test_a_store_directory_that_is_not_mounted_costs_no_row(tmp_path: Path) -> None:
    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine:
        await _add(engine, _info(nar), nar)
        engine.layout.real_store_dir.rename(tmp_path / "elsewhere")
        engine.layout.real_store_dir.mkdir()

        assert await engine.check_after_unclean_stop(2**40) is None
        assert await engine.is_valid_path_uncached(str(PATH))


async def test_a_path_that_cannot_be_read_stays_and_the_check_goes_on(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Raised, the error ended this start and each one after it the same way."""
    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine:
        await _add_present(engine, tmp_path / "present")
        await _add(engine, _info(nar), nar)
        _empty(engine.layout.real_path(PRESENT))
        hashed = verify.nar_hash_and_size

        def unreadable(path: Path) -> tuple[str, int]:
            if path.name == PATH.name:
                raise OSError(5, "Input/output error")
            return hashed(path)

        monkeypatch.setattr(verify, "nar_hash_and_size", unreadable)
        heard: list[tuple[int, int]] = []

        repaired = await engine.check_after_unclean_stop(0, lambda done, total: heard.append((done, total)))

        assert repaired == ([str(PRESENT)], [str(PATH)])
        assert await engine.is_valid_path_uncached(str(PATH))
        assert heard == [(0, 2), (1, 2), (2, 2)]


async def test_an_io_error_is_not_a_missing_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """``os.path.lexists`` answers False for one, and the path then lost its row and its files."""
    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine:
        await _add(engine, _info(nar), nar)
        real, there = os.lstat, engine.layout.real_path(PATH)

        def failing(path: Path) -> os.stat_result:
            if path == there:
                raise OSError(5, "Input/output error")
            return real(path)

        monkeypatch.setattr(os, "lstat", failing)

        assert await engine.check_after_unclean_stop(0) == ([], [str(PATH)])


async def test_a_path_that_another_process_writes_is_judged_after_that_write(tmp_path: Path) -> None:
    """The machine's Nix repairs a path the check already found damaged: the repaired path stays."""
    nar = _tree(tmp_path / "src")
    async with _engine(tmp_path / "root") as engine:
        await _add(engine, _info(nar), nar)
        data = engine.layout.real_path(PATH) / "data"
        good = data.read_bytes()
        _empty(data)
        outcome: list[tuple[list[str], list[str]] | None] = []

        async def check() -> None:
            outcome.append(await engine.check_after_unclean_stop(0))

        other = add.PathLock(engine.layout.real_path(PATH))
        await anyio.to_thread.run_sync(other.acquire)
        async with anyio.create_task_group() as tg:
            tg.start_soon(check)
            await anyio.wait_all_tasks_blocked()
            await anyio.sleep(0.3)
            assert not outcome, "the check judged the path under another writer's lock"
            data.write_bytes(good)
            other.release(delete=True)

        assert outcome == [([], [])]
        assert await engine.is_valid_path_uncached(str(PATH))


_OTHER_PROCESS: Final = """
import sys, time
from pathlib import Path
from pynixd_store import unclean
lock = unclean.RunLock(Path(sys.argv[1]))
if len(sys.argv) > 2:
    # The marker of a pynixd from before `PynixdUnsynced`, beside its lock.
    lock._path.with_suffix("").write_text(sys.argv[2])
print("ready", flush=True)
time.sleep(600)
"""


@asynccontextmanager
async def _other_pynixd(state_dir: Path, beat: int | None = None) -> AsyncIterator[None]:
    """Another process that runs on the store, an older one with *beat*. It dies with SIGKILL: no clean stop."""
    beats = [] if beat is None else [str(beat)]
    process = await anyio.open_process([sys.executable, "-c", _OTHER_PROCESS, str(state_dir), *beats])
    try:
        assert process.stdout is not None
        with anyio.fail_after(30):
            assert await process.stdout.receive() == b"ready\n"
        yield
    finally:
        process.kill()
        with anyio.CancelScope(shield=True):
            await process.aclose()


def test_a_clean_stop_leaves_nothing(tmp_path: Path) -> None:
    unclean.RunLock(tmp_path).release()
    assert unclean.find(tmp_path) == unclean.Found(live=False, last=None, dead=())


@pytest.mark.parametrize("beat", [None, 100])
async def test_a_live_process_is_no_crash_and_a_killed_one_is(tmp_path: Path, beat: int | None) -> None:
    async with _other_pynixd(tmp_path, beat):
        assert unclean.find(tmp_path) == unclean.Found(live=True, last=None, dead=())
    found = unclean.find(tmp_path)
    assert (found.live, found.last, len(found.dead)) == (False, beat, 1 if beat is None else 2)
    unclean.remove(found.dead)
    assert unclean.find(tmp_path) == unclean.Found(live=False, last=None, dead=())


async def test_a_clean_stop_leaves_the_files_of_another_process(tmp_path: Path) -> None:
    async with _other_pynixd(tmp_path, 100):
        unclean.RunLock(tmp_path).release()
        assert unclean.find(tmp_path).live
    assert unclean.find(tmp_path).last == 100


async def test_the_newest_heartbeat_of_every_crashed_run_counts(tmp_path: Path) -> None:
    async with _other_pynixd(tmp_path, 300), _other_pynixd(tmp_path, 100):
        pass
    (tmp_path / unclean.SINGLE_MARKER).write_text("200\n")
    assert unclean.find(tmp_path).last == 300


def test_the_single_marker_of_an_older_pynixd_counts_and_goes_at_a_clean_stop(tmp_path: Path) -> None:
    single = tmp_path / unclean.SINGLE_MARKER
    single.write_text("100\n")
    assert unclean.find(tmp_path).last == 100
    unclean.RunLock(tmp_path).release()
    assert not single.exists()


def test_a_marker_cut_short_puts_the_whole_store_in_question(tmp_path: Path) -> None:
    (tmp_path / unclean.SINGLE_MARKER).write_text("")
    assert unclean.find(tmp_path).last == 0


async def test_a_second_start_waits_for_the_first_ones_check(tmp_path: Path) -> None:
    order: list[str] = []

    async def second() -> None:
        async with unclean.checking(tmp_path):
            order.append("second")

    async with anyio.create_task_group() as tg, unclean.checking(tmp_path):
        tg.start_soon(second)
        await anyio.sleep(0.3)
        order.append("first")
    assert order == ["first", "second"]
