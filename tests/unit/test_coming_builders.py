"""Which builders may still register for a build: docs/design/builder-platforms.md, nixidae/nixidae#2343."""

from __future__ import annotations

from nix_daemon_protocol.ids import StoreId
from pynixd.coming_builders import ComingBuilders, matrix_supports

A, B = StoreId("a"), StoreId("b")


def test_a_connected_builder_is_not_one_that_may_come() -> None:
    coming = ComingBuilders()
    coming.remember(A, {"x86_64-linux": {"kvm"}})
    coming.remember(B, {"aarch64-linux": set()})
    assert coming.coming({A, B}) == []
    assert coming.coming({A}) == [{"aarch64-linux": set()}]


def test_the_declared_platforms_always_count() -> None:
    coming = ComingBuilders()
    coming.declare({"aarch64-darwin": {"big-parallel"}})
    coming.remember(A, {"x86_64-linux": set()})
    assert coming.coming({A}) == [{"aarch64-darwin": {"big-parallel"}}]


def test_features_of_two_builders_do_not_add_up() -> None:
    """Neither builder has both, so neither takes a build that needs both; the union still lists each."""
    coming = ComingBuilders()
    coming.remember(A, {"x86_64-linux": {"kvm"}})
    coming.remember(B, {"x86_64-linux": {"big-parallel"}})
    assert not any(matrix_supports(m, "x86_64-linux", {"kvm", "big-parallel"}) for m in coming.coming(set()))
    assert coming.known() == {"x86_64-linux": {"kvm", "big-parallel"}}


def test_a_new_registration_replaces_the_features_of_its_systems() -> None:
    coming = ComingBuilders()
    coming.remember(A, {"x86_64-linux": {"kvm"}, "i686-linux": set()})
    coming.remember(A, {"x86_64-linux": set()})
    assert coming.coming(set()) == [{"x86_64-linux": set(), "i686-linux": set()}]


def test_builtin_runs_on_any_system_of_one_builder() -> None:
    assert matrix_supports({"x86_64-linux": {"kvm"}}, "builtin", {"kvm"})
    assert not matrix_supports(
        {"x86_64-linux": {"kvm"}, "aarch64-linux": {"nixos-test"}}, "builtin", {"kvm", "nixos-test"}
    )
    assert not matrix_supports({}, "builtin", set())


def test_builders_with_the_same_matrix_count_once() -> None:
    """A pod that restarts registers under a new id each time; placement reads the list for each waiting build."""
    coming = ComingBuilders()
    for index in range(100):
        coming.remember(StoreId(f"builder-{index}"), {"x86_64-linux": {"kvm"}})
    assert coming.coming(set()) == [{"x86_64-linux": {"kvm"}}]
