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


OLD, NEW = StoreId("builder-old"), StoreId("builder-new")


def test_a_pod_that_another_of_its_node_replaced_may_not_come() -> None:
    """A DaemonSet's new pod registers under a new id; the old pod's id stays remembered."""
    coming = ComingBuilders()
    coming.remember(OLD, {"x86_64-linux": {"kvm"}}, "node-1")
    coming.remember(NEW, {"x86_64-linux": {"kvm"}}, "node-1")
    assert coming.coming({NEW}) == []
    assert coming.coming({OLD}) == [], "the old pod finishes its builds beside the new one"
    assert coming.coming(set()) == [{"x86_64-linux": {"kvm"}}]


def test_the_pod_that_registered_last_stands_for_its_node() -> None:
    """A feature that only the old pod had does not hold a build while the node is away."""
    coming = ComingBuilders()
    coming.remember(OLD, {"x86_64-linux": {"kvm"}}, "node-1")
    coming.remember(NEW, {"x86_64-linux": set()}, "node-1")
    assert coming.coming(set()) == [{"x86_64-linux": set()}]
    coming.remember(OLD, {"x86_64-linux": {"kvm"}}, "node-1")
    assert coming.coming(set()) == [{"x86_64-linux": {"kvm"}}]


def test_builders_of_one_node_with_other_systems_stay_apart() -> None:
    coming = ComingBuilders()
    coming.remember(A, {"x86_64-linux": set()}, "node-1")
    coming.remember(B, {"aarch64-linux": set()}, "node-1")
    assert coming.coming({A}) == [{"aarch64-linux": set()}]


def test_a_builder_on_another_node_is_not_a_replacement() -> None:
    coming = ComingBuilders()
    coming.remember(A, {"x86_64-linux": set()}, "node-1")
    coming.remember(B, {"x86_64-linux": {"kvm"}}, "node-2")
    assert coming.coming({B}) == [{"x86_64-linux": set()}]


def test_a_registration_with_no_node_forgets_the_node() -> None:
    coming = ComingBuilders()
    coming.remember(A, {"x86_64-linux": set()}, "node-1")
    coming.remember(B, {"x86_64-linux": set()}, "node-1")
    coming.remember(A, {"x86_64-linux": set()})
    assert coming.coming({B}) == [{"x86_64-linux": set()}]


def test_a_builder_that_answered_the_build_with_a_fault_may_not_come_for_it() -> None:
    """A stopped unit took the node builder away 70 ms after its fault; the build waited for it (nixidae/nixidae#2343)."""
    coming = ComingBuilders()
    coming.remember(A, {"x86_64-linux": set()})
    coming.remember(OLD, {"aarch64-linux": set()}, "node-1")
    assert coming.coming(set(), {A, OLD}) == []
    assert coming.coming(set(), {B}) == [{"x86_64-linux": set()}, {"aarch64-linux": set()}]


def test_a_node_whose_newest_pod_did_not_fail_may_come() -> None:
    coming = ComingBuilders()
    coming.remember(OLD, {"x86_64-linux": set()}, "node-1")
    coming.remember(NEW, {"x86_64-linux": set()}, "node-1")
    assert coming.coming(set(), {OLD}) == [{"x86_64-linux": set()}]
    assert coming.coming(set(), {NEW}) == []
