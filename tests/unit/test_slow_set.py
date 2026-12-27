"""The rules of the slow set (`tests/_conftest/slow.py`, nixidae/nixidae#1247): when a run leaves tests out, and what
makes it fail. Every full run holds `tests/slow.toml` itself to the tests that exist."""

from __future__ import annotations

from tests._conftest.slow import LIMIT, ROOT, Listed, load, names_tests, stale, summary, unlisted

HERE = "tests/unit/test_slow_set.py"
MARGIN = 2.0
OVER = LIMIT * MARGIN + 1
NOTHING = Listed({}, {})


def test_every_listed_test_is_over_the_limit() -> None:
    listed = load()
    assert listed.seconds
    assert not {name: seconds for name, seconds in listed.seconds.items() if seconds < LIMIT}


def test_a_kept_test_has_a_reason_and_is_not_left_out() -> None:
    listed = load()
    assert all(listed.kept.values())
    assert not listed.kept.keys() & listed.seconds.keys()


def test_a_run_of_directories_names_no_test() -> None:
    assert not names_tests(["tests/unit", "tests"], "", ROOT)


def test_a_file_a_node_id_and_an_expression_name_tests() -> None:
    assert names_tests([HERE], "", ROOT)
    assert names_tests([f"{HERE}::test_x"], "", ROOT)
    assert names_tests(["tests/unit"], "planners", ROOT)


def test_a_listed_test_that_is_gone_is_stale_in_its_own_suite_only() -> None:
    listed = ["tests/unit/test_a.py::test_gone", "tests/unit/test_a.py::test_here"]
    found = ["tests/unit/test_a.py::test_here"]
    assert stale(listed, found, [ROOT / "tests/unit"]) == [listed[0]]
    assert stale(listed, found, [ROOT / "tests"]) == [listed[0]]
    assert stale(listed, found, [ROOT / "tests/functional"]) == []


def test_an_unlisted_slow_test_is_named_slowest_first() -> None:
    assert list(unlisted({"a": OVER, "b": OVER * 2, "c": LIMIT}, NOTHING, MARGIN)) == ["b", "a"]
    assert unlisted({"a": OVER, "b": OVER}, Listed({"a": LIMIT}, {"b": "a reason"}), MARGIN) == {}


def test_the_limit_grows_with_the_machine_and_never_shrinks() -> None:
    listed = Listed({"x": 10.0, "y": 20.0, "absent": 1.0}, {})
    assert unlisted({"x": 30.0, "y": 60.0, "new": OVER}, listed, MARGIN) == {}
    assert list(unlisted({"x": 30.0, "y": 60.0, "new": OVER * 3}, listed, MARGIN)) == ["new"]
    assert list(unlisted({"x": 1.0, "y": 2.0, "new": OVER}, listed, MARGIN)) == ["new"]


def test_the_summary_says_how_many_and_how_to_run_them() -> None:
    assert summary([], 0) == []
    [line] = summary([], 12)
    assert "12 slow tests left out" in line
    assert "PYNIXD_SLOW=1" in line
