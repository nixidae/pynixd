"""A `reapi` build needs a sandbox whose store serves the Remote Execution API (nixidae/nixidae#1599).

Without the `reapi` setting, pynixd refuses such a build, so the feature stays off.
"""

from __future__ import annotations

from pynixd_store.builder.capabilities import RUNNER, Sandbox, shape_refusal
from pynixd_store.drv_parser import REAPI


def test_a_sandbox_without_the_server_refuses_reapi() -> None:
    assert shape_refusal(REAPI, Sandbox("pynixd's sandbox", builder_server=True)) == (
        "pynixd's sandbox serves no Remote Execution API"
    )
    assert shape_refusal(REAPI, RUNNER) is not None


def test_a_sandbox_with_the_server_takes_reapi() -> None:
    assert shape_refusal(REAPI, Sandbox("pynixd's sandbox", builder_server=False, action_server=True)) is None
