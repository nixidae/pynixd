"""Which builds get nowhere, from what they read. nixidae/nixidae#2502, ``docs/design/builds-that-get-nowhere.md``."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from pynixd.config import PressureSettings
from pynixd.daemon_extensions.pynixd_host_health import HEALTH_JSON
from pynixd.monitor import GenericResourcePoller
from pynixd.psi import BuildsSample, CgroupMemory, StuckBuild, SystemHealth
from pynixd.read_watch import PART_SECONDS, ReadWatch, Used, used_by
from pynixd_store.active_builds import ActiveBuild

GIB = 2**30
HERE = Path("/build-1")
BESIDE = Path("/build-2")


def _after(*read_gib: float, hold_gib: float = 4) -> dict[str, StuckBuild]:
    """What one build shows after parts in which it read *read_gib*."""
    watch, read = ReadWatch(), 0.0
    found = watch.look({HERE: ("a.drv", Used(0, GIB))}, int((hold_gib - 1) * GIB), 0.0)
    for part, more in enumerate(read_gib, 1):
        read += more
        used = {HERE: ("a.drv", Used(int(read * GIB), GIB))}
        found = watch.look(used, int((hold_gib - 1) * GIB), part * PART_SECONDS)
    return found


def test_a_build_that_reads_51_times_what_builds_can_hold_gets_nowhere() -> None:
    assert _after(68, 68, 68) == {"a.drv": StuckBuild(204 * GIB, 4 * GIB)}


def test_a_build_that_reads_49_times_as_much_gets_on() -> None:
    assert _after(65, 65, 65) == {}


def test_less_than_100_gib_is_never_too_much() -> None:
    assert _after(33, 33, 33, hold_gib=1) == {}
    assert _after(34, 34, 34, hold_gib=1) != {}


def test_one_burst_is_no_sign() -> None:
    """A kernel build read 3,251 GiB in ten minutes and was done after 17.5."""
    assert _after(3251, 1, 1) == {}
    assert _after(1, 1, 3251) == {}


def test_two_parts_say_nothing_yet() -> None:
    assert _after(900, 900) == {}


def test_a_sign_ends_with_the_first_part_without_it() -> None:
    assert _after(68, 68, 68, 1) == {}


def test_it_is_found_when_it_begins_late() -> None:
    assert _after(1, 1, 68, 68, 68) != {}


def test_what_builds_can_hold_counts_what_every_build_keeps() -> None:
    watch = ReadWatch()
    for part in range(4):
        used = {
            HERE: ("a.drv", Used(part * 68 * GIB, GIB)),
            BESIDE: ("b.drv", Used(0, 2 * GIB)),
        }
        found = watch.look(used, GIB, part * PART_SECONDS)
    assert found == {"a.drv": StuckBuild(204 * GIB, 4 * GIB)}


def test_a_moment_with_much_memory_hides_nothing() -> None:
    watch, found = ReadWatch(), {}
    for step in range(31):
        used = {HERE: ("a.drv", Used(step * 30 * GIB, 0))}
        found = watch.look(used, (64 if step == 25 else 4) * GIB, step * PART_SECONDS / 10)
    assert found["a.drv"].could_hold_bytes == 10 * GIB


def test_a_new_attempt_begins_at_no_bytes() -> None:
    """A build that the kernel ended builds again on fewer cores, in another cgroup."""
    watch = ReadWatch()
    for part in range(4):
        watch.look({HERE: ("a.drv", Used(part * 900 * GIB, 0))}, 4 * GIB, part * PART_SECONDS)
    assert watch.look({BESIDE: ("a.drv", Used(0, 0))}, 4 * GIB, 4 * PART_SECONDS) == {}


def test_hours_with_no_look_are_no_part() -> None:
    watch = ReadWatch()
    for part in range(3):
        watch.look({HERE: ("a.drv", Used(part * 900 * GIB, 0))}, 4 * GIB, part * PART_SECONDS)
    assert watch.look({HERE: ("a.drv", Used(9000 * GIB, 0))}, 4 * GIB, 12 * PART_SECONDS) == {}


def _cgroup(path: Path) -> Path:
    path.mkdir()
    (path / "io.stat").write_text("8:0 rbytes=5 wbytes=70 rios=1\n8:16 rbytes=6 wbytes=0 rios=1\n")
    (path / "memory.current").write_text("100\n")
    stat = "anon 40\nfile 45\nshmem 5\nslab_reclaimable 15\nactive_file 10\ninactive_file 30\n"
    (path / "memory.stat").write_text(stat)
    return path


def test_what_a_build_used_comes_from_its_cgroup(tmp_path: Path) -> None:
    here = _cgroup(tmp_path / "a")
    builds = (
        ActiveBuild(1, 0, here, 0, "a.drv"),
        ActiveBuild(1, 0, None, 0, "no-cgroup.drv"),
        ActiveBuild(1, 0, tmp_path / "gone", 0, "ended.drv"),
        ActiveBuild(1, 0, _cgroup(tmp_path / "vm"), 0, "vm.drv", in_vm=True),
    )

    used = used_by(builds)

    assert used == {here: ("a.drv", Used(11, 60, 45)), tmp_path / "vm": ("vm.drv", Used(None, 60, 45))}
    assert ReadWatch().sample(used, GIB, 0.0) == BuildsSample({"a.drv": 45, "vm.drv": 45}, {})


def test_a_build_in_a_vm_counts_for_the_memory_alone() -> None:
    watch, found = ReadWatch(), {}
    for part in range(4):
        used = {HERE: ("a.drv", Used(part * 68 * GIB, GIB)), BESIDE: ("vm.drv", Used(None, 2 * GIB))}
        found = watch.look(used, GIB, part * PART_SECONDS)
    assert found == {"a.drv": StuckBuild(204 * GIB, 4 * GIB)}


@pytest.mark.parametrize("fails", [False, True])
async def test_a_sample_names_the_builds(*, fails: bool) -> None:
    """And a sample goes out also when nobody can say what they hold."""
    asked: list[int] = []

    async def none(path: str) -> str | None:
        del path
        return None

    async def builds(available: int) -> BuildsSample:
        asked.append(available)
        if fails:
            raise OSError("gone")
        return BuildsSample({"b.drv": 7}, {"a.drv": StuckBuild(3, 2)})

    heard: list[SystemHealth] = []
    monitor = GenericResourcePoller(PressureSettings(), heard.append, none)
    monitor.builds_fn = builds
    await monitor._publish_sample(SystemHealth(build_memory=CgroupMemory(limit_bytes=4 * GIB, available_bytes=GIB)))

    [health] = heard
    assert asked == [GIB]
    assert health.stuck == ({} if fails else {"a.drv": StuckBuild(3, 2)})
    assert health.held == ({} if fails else {"b.drv": 7})
    got = HEALTH_JSON.validate_json(HEALTH_JSON.dump_json(health))
    assert (got.stuck, got.held) == (health.stuck, health.held)


def test_a_sample_from_another_release_is_read() -> None:
    sent = json.loads(HEALTH_JSON.dump_json(SystemHealth(load1=3.0)))
    del sent["stuck"], sent["held"]

    got = HEALTH_JSON.validate_json(json.dumps(sent))
    assert (got.stuck, got.held) == ({}, {})
