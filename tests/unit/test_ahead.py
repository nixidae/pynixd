"""The builds ahead of the queue, as the scheduler sums them. nixidae/nixidae#1740."""

from __future__ import annotations

from pynixd.ahead import Ahead, AheadKind, Tally
from pynixd.serde import BuildMode

ARM = AheadKind("aarch64-linux", frozenset(), BuildMode.NORMAL, build_local=False, builders=None, pools=frozenset())
X86 = AheadKind("x86_64-linux", frozenset(), BuildMode.NORMAL, build_local=False, builders=None, pools=frozenset())


def test_builds_ahead_sum_by_kind() -> None:
    ahead = Ahead()
    ahead.hold("a.drv", ARM, 10.0)
    ahead.hold("b.drv", ARM, None)
    ahead.hold("c.drv", X86, 5.0)
    assert ahead.tallies() == {
        ARM: Tally(builds=2, known_seconds=10.0, unknown=1),
        X86: Tally(builds=1, known_seconds=5.0),
    }


def test_a_build_two_goals_wait_for_counts_once_until_both_release_it() -> None:
    """Two requests that need one derivation each run a goal for it."""
    ahead = Ahead()
    ahead.hold("a.drv", ARM, 10.0)
    ahead.hold("a.drv", ARM, 10.0)
    assert ahead.tallies() == {ARM: Tally(builds=1, known_seconds=10.0)}
    ahead.release("a.drv")
    assert len(ahead) == 1
    ahead.release("a.drv")
    assert ahead.tallies() == {}
    assert len(ahead) == 0
