"""A build pod's pull brings its outputs and nothing central lacks besides (nixidae/nixidae#1560, spike).

Central pulls a pod's outputs with their closure. A pod whose pynixd a build took over could name a path of its
own choosing as a reference, and central would add it. The grant on central's SSH listener refused that when pods
pushed (`kubernetes_pod_refused.py`); `only` refuses it on the pull.
"""

from __future__ import annotations

from typing import Any, cast

import pytest

from pynixd.exceptions import BackendError
from pynixd.serde import QueryValidPathsResponse, StorePath
from pynixd.store.abilities import WritableStore
from pynixd.store.transfer import stream_paths_store_to_store
from tests._conftest.wire_answers import valid_over_execute
from tests.unit.test_transfer_refuses_an_unsized_path import _info, _Source


@WritableStore.register
class _Holding:
    """Holds *held*, and adds nothing."""

    store_id = "central"

    def __init__(self, held: set[StorePath]) -> None:
        self._held = held

    query_valid_paths = valid_over_execute

    async def execute(self, _request: object) -> QueryValidPathsResponse:
        return QueryValidPathsResponse(paths=self._held)

    async def add_multiple_to_store(self, *_args: object, **_kwargs: object) -> None:
        raise AssertionError("a refused transfer must not add a path")


OUT, INPUT, FORGED = _info("o", nar_size=96), _info("i", nar_size=96), _info("f", nar_size=96)


async def _pull(held: set[StorePath], *, only: frozenset[StorePath]) -> None:
    await stream_paths_store_to_store(
        cast("Any", _Source([OUT, INPUT, FORGED])), cast("Any", _Holding(held)), [OUT.path], only=only
    )


async def test_a_reference_central_lacks_and_no_output_is_refused_before_a_write() -> None:
    with pytest.raises(BackendError, match=f"source may not add {FORGED.path}"):
        await _pull({INPUT.path}, only=frozenset({OUT.path}))


async def test_an_output_and_what_central_holds_reach_the_copy() -> None:
    with pytest.raises(AssertionError, match="must not add a path"):
        await _pull({INPUT.path, FORGED.path}, only=frozenset({OUT.path}))
