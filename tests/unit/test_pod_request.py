"""When a builder pod asks the scheduler for more memory, and when for less (nixidae/nixidae#1544)."""

from __future__ import annotations

from pynixd.store.pod_request import IGNORED_BYTES, MIB, Follower, wanted_mib


def test_the_request_is_the_base_and_whole_steps() -> None:
    assert wanted_mib(0, 128, 512) == 128
    assert wanted_mib(IGNORED_BYTES + 1, 128, 512) == 640
    assert wanted_mib(IGNORED_BYTES + 512 * MIB, 128, 512) == 640
    assert wanted_mib(IGNORED_BYTES + 512 * MIB + 1, 128, 512) == 1152


def test_what_the_kernel_keeps_after_a_build_is_no_step() -> None:
    """Measured on an idle builder: 160 KiB."""
    assert wanted_mib(160 * 1024, 1, 512) == 1


def test_the_first_sample_writes_whatever_the_pod_asked_before() -> None:
    """A container that restarts finds the request of the builds that died with it."""
    assert Follower(30).next(128, 0) == 128


def test_a_rise_is_written_at_once() -> None:
    follower = Follower(30, asked=640)
    assert follower.next(1152, 0) == 1152


def test_a_fall_is_written_once_it_has_lasted() -> None:
    follower = Follower(30, asked=1152)
    assert follower.next(640, 100) is None
    assert follower.next(640, 129) is None
    assert follower.next(128, 130) == 128


def test_small_builds_one_after_another_are_no_patches() -> None:
    follower = Follower(30, asked=640)
    writes = [follower.next(128 if second % 10 < 5 else 640, second) for second in range(120)]
    assert writes == [None] * 120


def test_a_failed_patch_is_tried_again() -> None:
    follower = Follower(30, asked=128)
    assert follower.next(640, 0) == 640
    assert follower.next(640, 1) == 640
    follower.wrote(640)
    assert follower.next(640, 2) is None
