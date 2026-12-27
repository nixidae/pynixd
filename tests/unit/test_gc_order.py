"""A GC batch follows the whole reference graph, rather than weight order alone."""

from __future__ import annotations

import time
from types import SimpleNamespace
from typing import Any

from pynixd.gc import Collector
from pynixd.store.base import marking
from pynixd_store.gc_sql import referrer_first
from tests.unit.test_gc_collector import FakeContext, FakeLocal


def test_referrers_precede_references_across_priority_levels() -> None:
    assert referrer_first(["child", "other", "parent"], {"parent": {"child"}}) == [
        "other",
        "parent",
        "child",
    ]


def test_self_references_do_not_block_deletion() -> None:
    assert referrer_first(["a", "b"], {"a": {"a", "outside"}}) == ["a", "b"]


def test_cycles_stay_without_blocking_independent_paths() -> None:
    assert referrer_first(["a", "b", "c"], {"a": {"b"}, "b": {"a"}}) == ["c"]


async def test_205_child_first_paths_order_referrer_first() -> None:
    paths = [f"/nix/store/{i:032d}-path" for i in range(205)]
    references = {paths[i]: {paths[i - 1]} for i in range(1, len(paths))}

    class GraphLocal(FakeLocal):
        async def execute(self, request: Any, **kwargs: Any) -> Any:
            assert not kwargs
            assert not marking()
            return SimpleNamespace(
                infos=[
                    SimpleNamespace(path=path, info=SimpleNamespace(references=references.get(str(path), set())))
                    for path in request.paths
                ]
            )

    local = GraphLocal()
    collector = Collector(FakeContext(local=local, cache=None))  # type: ignore[arg-type]  # test store
    ordered = await collector._order_batch(local, paths)  # type: ignore[arg-type]  # test store
    assert ordered == paths[::-1]


async def test_missing_graph_metadata_plans_no_deletion() -> None:
    local = FakeLocal()
    collector = Collector(FakeContext(local=local, cache=None))  # type: ignore[arg-type]  # test store
    assert await collector._order_batch(local, ["/nix/store/00000000000000000000000000000000-path"]) == []  # type: ignore[arg-type]  # test store


def test_a_large_batch_orders_in_time_linear_in_its_references() -> None:
    """dynhetz's controller ordered a batch of 104,073 paths on its event loop for minutes (nixidae/nixidae#2146).

    Each path's children were its references meet every other path of the batch: a copy of the batch per path. The
    stalled loop lost a builder's session, and the builder with it.
    """
    paths = [f"p{i}" for i in range(50_000)]
    references = {path: {paths[i + 1], path} for i, path in enumerate(paths[:-1])}
    # Processor time: on a busy machine the wall clock says how busy it is.
    started = time.thread_time()
    ordered = referrer_first(paths, references)
    assert time.thread_time() - started < 5.0
    assert ordered == paths
