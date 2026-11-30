"""Topological sort against `src/libutil-tests/topo-sort.cc` (nixidae/nixidae#1693).

`topoSort` is `collect.topo_sort_paths`: a referrer comes before each path it references. That order is what
`AddMultipleToStore` and the collector rely on. Nix's cases name nodes `A`, `B`, ...; pynixd sorts by base name,
which a bare letter is.
"""

from __future__ import annotations

import re

import pytest

from pynixd_store.collect import CycleError, topo_sort_paths
from tests._conftest.nix_golden import unaccounted

SOURCE = "libutil-tests/topo-sort.cc"

PORTED = {"TopoSortTest.ProducesCorrectResult"}

NOT_PORTED: dict[str, str] = {}

DATA: dict[str, str | None] = {}

Edges = dict[str, set[str]]

SORTED: list[tuple[str, str, Edges, list[str] | None]] = [
    ("EmptySet", "", {}, []),
    ("SingleNode", "A", {}, ["A"]),
    ("TwoIndependentNodes", "AB", {}, None),
    ("SimpleChain", "ABC", {"A": {"B"}, "B": {"C"}}, ["A", "B", "C"]),
    ("SimpleDag", "ABCD", {"A": {"B", "C"}, "B": {"D"}, "C": {"D"}}, None),
    ("DiamondDependency", "ABCD", {"A": {"B", "C"}, "B": {"D"}, "C": {"D"}}, None),
    ("DisconnectedComponents", "ABCD", {"A": {"B"}, "C": {"D"}}, None),
    ("NodeWithNoReferences", "ABC", {"A": {"B"}}, None),
    ("MissingReferences", "AB", {"A": {"B", "Z"}}, ["A", "B"]),
    (
        "ComplexDag",
        "ABCDEFGH",
        {"A": {"B", "C", "D"}, "B": {"E", "F"}, "C": {"E", "F"}, "D": {"G"}, "E": {"H"}, "F": {"H"}, "G": {"H"}},
        None,
    ),
    ("LongChain", "ABCDEFGH", {a: {b} for a, b in zip("ABCDEFG", "BCDEFGH", strict=True)}, list("ABCDEFGH")),
    ("SelfLoopIgnored", "A", {"A": {"A"}}, ["A"]),
    ("SelfLoopInChainIgnored", "ABC", {"A": {"B"}, "B": {"B", "C"}}, ["A", "B", "C"]),
]

CYCLES: list[tuple[str, str, Edges, set[str]]] = [
    ("TwoNodeCycle", "AB", {"A": {"B"}, "B": {"A"}}, {"A", "B"}),
    ("ThreeNodeCycle", "ABC", {"A": {"B"}, "B": {"C"}, "C": {"A"}}, {"A", "B", "C"}),
    ("CycleInLargerGraph", "ABCD", {"A": {"B"}, "B": {"C"}, "C": {"A"}, "D": {"A"}}, {"A", "B", "C"}),
    ("MultipleCycles", "ABCD", {"A": {"B"}, "B": {"A"}, "C": {"D"}, "D": {"C"}}, {"A", "B", "C", "D"}),
    (
        "ComplexCycleWithBranches",
        "ABCDE",
        {"A": {"B", "C"}, "B": {"D"}, "C": {"D"}, "D": {"E"}, "E": {"B"}},
        {"B", "D", "E"},
    ),
]

CYCLE = re.compile(r"cycle detected in the references of '(?P<parent>[^']*)' from '(?P<path>[^']*)'")


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


def respects(order: list[str], edges: Edges) -> bool:
    position = {node: i for i, node in enumerate(order)}
    return all(
        position[parent] <= position[child]
        for parent, children in edges.items()
        for child in children
        if parent in position and child in position
    )


@pytest.mark.parametrize(("name", "nodes", "edges", "expected"), SORTED, ids=[case[0] for case in SORTED])
def test_a_graph_sorts_as_nix_sorts_it(name: str, nodes: str, edges: Edges, expected: list[str] | None) -> None:
    order = topo_sort_paths(set(nodes), edges)
    assert sorted(order) == sorted(nodes)
    assert respects(order, edges)
    if expected is not None:
        assert order == expected


@pytest.mark.parametrize(("name", "nodes", "edges", "involved"), CYCLES, ids=[case[0] for case in CYCLES])
def test_a_cycle_is_refused_naming_an_edge_of_it(name: str, nodes: str, edges: Edges, involved: set[str]) -> None:
    with pytest.raises(CycleError) as refused:
        topo_sort_paths(set(nodes), edges)
    found = CYCLE.search(str(refused.value))
    assert found is not None
    assert {found["parent"], found["path"]} <= involved
    assert found["path"] in edges[found["parent"]]
