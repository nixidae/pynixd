"""When a builder pod asks the scheduler for more memory, and when for less (nixidae/nixidae#1544)."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from pynixd.store.pod_request import IGNORED_BYTES, MIB, Follower, Room, read_room, wanted_mib

if TYPE_CHECKING:
    from pynixd.provisioning.kubernetes import Manifest


def _room(asks: str = "1Mi", *, name: str = "room-a", leaves: bool = False) -> Manifest:
    metadata = {"name": name} | ({"deletionTimestamp": "2026-12-24T12:00:00Z"} if leaves else {})
    return {
        "metadata": metadata,
        "spec": {"containers": [{"name": "room", "resources": {"requests": {"memory": asks}}}]},
    }


def _builder(name: str, minute: int, *, phase: str = "Running", ready: bool = True) -> Manifest:
    return {
        "metadata": {"name": name, "creationTimestamp": f"2026-12-24T12:{minute:02}:00Z"},
        "status": {"phase": phase, "conditions": [{"type": "Ready", "status": str(ready)}]},
    }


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


def test_the_room_is_the_placeholder_that_stays() -> None:
    gone, stays = _room("1Gi", name="gone", leaves=True), _room("513Mi", name="stays")
    assert read_room([gone, stays], [], None, "room") == Room("stays", 513)
    assert read_room([_room("1Gi")], [], None, "room") == Room("room-a", 1024)
    assert read_room([gone], [], None, "room") is None


@pytest.mark.parametrize(
    ("me", "others", "older", "newer"),
    [
        ("new", [_builder("old", 1)], True, False),
        ("new", [_builder("old", 1, ready=False)], True, False),
        ("new", [_builder("old", 1, phase="Failed")], False, False),
        ("old", [_builder("new", 2)], False, True),
        ("old", [_builder("new", 2, ready=False)], False, False),
        ("old", [_builder("new", 2, phase="Pending")], False, False),
    ],
)
def test_a_builder_knows_whether_it_replaces_another(me: str, others: list[Manifest], older: bool, newer: bool) -> None:
    mine = _builder(me, 2 if me == "new" else 1)
    assert read_room([_room()], [mine, *others], me, "room") == Room("room-a", 1, older, newer)


def test_a_new_builder_asks_for_what_the_old_one_still_holds() -> None:
    """It wrote its own 1 MiB, and the scheduler lost sight of the builds that the old one ended."""
    new = Follower(30)
    new.sees(Room("room-a", 1025, older=True))
    assert new.next(1 + new.others, 0) == 1025
    new.wrote(1025)
    assert new.next(513 + new.others, 1) == 1537
    new.wrote(1537)
    new.sees(Room("room-a", 1537))
    assert new.next(513 + new.others, 2) is None
    assert new.next(513 + new.others, 32) == 513


def test_a_new_builder_counts_a_rise_that_the_old_one_wrote() -> None:
    new = Follower(30)
    new.sees(Room("room-a", 513, older=True))
    new.wrote(513)
    new.sees(Room("room-a", 1025, older=True))
    assert new.others == 1024
    assert new.next(1 + new.others, 0) is None


def test_a_placeholder_that_was_preempted_gets_both_builders_back() -> None:
    new = Follower(30)
    new.sees(Room("room-a", 1025, older=True))
    new.wrote(1025)
    new.sees(Room("room-b", 1, older=True))
    assert new.next(1 + new.others, 0) == 1025


def test_a_builder_that_leaves_watches_and_writes_again_when_the_new_one_fails() -> None:
    old = Follower(30, asked=513, pod="room-a")
    old.sees(Room("room-a", 513, newer=True))
    assert old.leaves
    assert old.watches
    old.sees(Room("room-a", 513))
    assert not old.leaves


def test_a_failed_patch_is_tried_again() -> None:
    follower = Follower(30, asked=128)
    assert follower.next(640, 0) == 640
    assert follower.next(640, 1) == 640
    follower.wrote(640)
    assert follower.next(640, 2) is None
