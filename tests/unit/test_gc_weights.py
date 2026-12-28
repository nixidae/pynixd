"""The collector deletes by bytes times idle seconds, and pressure bounds the pass.

`by_weight` and `take_until_below_target` are pure on purpose: the order
a pass deletes in, and where a bounded pass stops, are asserted here,
without a daemon, a store, or a disk. What they order -- sizes from the
path infos, ages from the access table -- is read elsewhere; these two
only decide.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from pynixd_store.gc import by_weight, sync_filesystem, take_until_below_target, take_until_freed

GB = 10**9
DAY = 86_400


def test_a_big_path_used_a_minute_ago_goes_after_an_idle_one() -> None:
    """nixidae/nixidae#1650: the size-led blend deleted vllm on sg1 first at 97% full.

    20 GB idle 60 s costs 1.2e12 byte-seconds; 1 GB idle 90 days costs 7.8e15.
    """
    weights = {"vllm": (20 * GB, 60), "stale": (1 * GB, 90 * DAY)}
    assert by_weight(weights) == ["stale", "vllm"]


def test_a_big_idle_path_goes_before_a_small_idle_one() -> None:
    weights = {"small": (1 * GB, 30 * DAY), "big": (20 * GB, 30 * DAY)}
    assert by_weight(weights) == ["big", "small"]


def test_equal_scores_go_bigger_first_then_by_path() -> None:
    """Age 0 (registered this second) and size 0 both score 0: the bigger path still goes first."""
    weights = {"b": (100, 100), "a": (100, 100), "fresh-big": (500, 0), "fresh-small": (400, 0), "empty": (0, 100)}
    assert by_weight(weights) == ["a", "b", "fresh-big", "fresh-small", "empty"]


def test_empty_weights_delete_nothing() -> None:
    assert by_weight({}) == []


def test_a_target_already_met_takes_nothing() -> None:
    """Usage under the target is a pass that stays home."""
    assert take_until_below_target([("a", 100)], used=10, total=100, target=0.5) == []


def test_the_walk_stops_at_the_first_prefix_at_or_under_target() -> None:
    """Pressure bounds the pass: two big deletes relieve what the plan would
    have emptied at once."""
    ordered = [("big", 40), ("mid", 30), ("small", 20)]
    assert take_until_below_target(ordered, used=95, total=100, target=0.5) == ["big", "mid"]


def _store(tmp_path: Path) -> tuple[Path, dict[str, int]]:
    """An optimised store: `shared` is one inode with `live` and a `.links` entry, `unique` has its entry, `plain` none.

    Returns the store directory and the block bytes of each dead path's file.
    """
    store = tmp_path / "store"
    links = store / ".links"
    links.mkdir(parents=True)
    (store / "aaa-live").write_bytes(os.urandom(20_000))
    os.link(store / "aaa-live", store / "bbb-shared")
    os.link(store / "aaa-live", links / "shared-entry")
    (store / "ccc-unique").write_bytes(os.urandom(30_000))
    os.link(store / "ccc-unique", links / "unique-entry")
    (store / "ddd-plain").write_bytes(os.urandom(40_000))
    blocks = {name: (store / name).stat().st_blocks * 512 for name in ("bbb-shared", "ccc-unique", "ddd-plain")}
    return store, blocks


def test_a_file_a_live_path_shares_frees_nothing(tmp_path: Path) -> None:
    store, blocks = _store(tmp_path)
    ordered = ["/nix/store/bbb-shared", "/nix/store/ccc-unique", "/nix/store/ddd-plain"]

    batch, freed = take_until_freed(ordered, store, need=10**12)

    assert batch == ordered
    assert freed == blocks["ccc-unique"] + blocks["ddd-plain"]


def test_the_walk_stops_once_the_counted_blocks_cover_the_need(tmp_path: Path) -> None:
    """`shared` counts nothing, so the walk goes on to `unique`, which covers the need alone."""
    store, blocks = _store(tmp_path)
    ordered = ["/nix/store/bbb-shared", "/nix/store/ccc-unique", "/nix/store/ddd-plain"]

    assert take_until_freed(ordered, store, need=blocks["ccc-unique"]) == (ordered[:2], blocks["ccc-unique"])
    assert take_until_freed(ordered, store, need=0) == ([], 0)


def test_a_count_with_no_time_left_has_one_path(tmp_path: Path) -> None:
    store, blocks = _store(tmp_path)
    ordered = ["/nix/store/ccc-unique", "/nix/store/ddd-plain"]

    assert take_until_freed(ordered, store, need=10**12, seconds=0) == (ordered[:1], blocks["ccc-unique"])


def test_a_file_a_path_holds_twice_counts_once(tmp_path: Path) -> None:
    """Two names in the path and its `.links` entry: one inode, counted when the second name joins."""
    store = tmp_path / "store"
    (store / ".links").mkdir(parents=True)
    path = store / "eee-twice"
    path.mkdir()
    (path / "one").write_bytes(os.urandom(50_000))
    os.link(path / "one", path / "two")
    os.link(path / "one", store / ".links" / "entry")
    expected = path.stat().st_blocks * 512 + (path / "one").stat().st_blocks * 512

    assert take_until_freed(["/nix/store/eee-twice"], store, need=10**12) == (["/nix/store/eee-twice"], expected)


def test_a_path_that_goes_while_it_is_counted_ends_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A collection or a build beside the pass removes a directory between its `lstat` and its listing."""
    store = tmp_path / "store"
    for name in ("aaa-going", "bbb-stays"):
        (store / name).mkdir(parents=True)
        (store / name / "file").write_bytes(os.urandom(50_000))
    listdir = os.listdir

    def gone(path: Path) -> list[str]:
        if Path(path).name == "aaa-going":
            raise FileNotFoundError(2, "No such file or directory")
        return listdir(path)

    monkeypatch.setattr(os, "listdir", gone)
    taken, freed = take_until_freed(["/nix/store/aaa-going", "/nix/store/bbb-stays"], store, need=10**12)

    assert taken == ["/nix/store/aaa-going", "/nix/store/bbb-stays"]
    assert freed >= 50_000


def test_sync_filesystem_commits_a_directory(tmp_path: Path) -> None:
    sync_filesystem(tmp_path)
    with pytest.raises(FileNotFoundError):
        sync_filesystem(tmp_path / "gone")


def test_a_target_no_prefix_meets_takes_everything() -> None:
    assert take_until_below_target([("a", 10)], used=100, total=100, target=0.0) == ["a"]


def test_exactly_at_target_takes_nothing_more() -> None:
    """At the line the disk is relieved already; one more delete is churn."""
    assert take_until_below_target([("a", 50)], used=50, total=100, target=0.5) == []
