""":class:`BuildResult` values that every stage of the build pipeline makes and reads: below goals, the scheduler and execution."""

from __future__ import annotations

from typing import TYPE_CHECKING

from nix_daemon_protocol.unkeyed_realisation import UnkeyedRealisation

from .serde import BuildResult, BuildResultStatus

if TYPE_CHECKING:
    from collections.abc import Mapping

    from pynixd_store.store_path import StorePath


def failure(message: str, status: BuildResultStatus = BuildResultStatus.MISC_FAILURE) -> BuildResult:
    """Create a BuildResult representing a failure with the given message and status."""
    return BuildResult(
        status=status,
        error_msg=message,
        times_built=0,
        is_non_deterministic=0,
        start_time=0,
        stop_time=0,
        built_outputs={},
    )


def success(status: BuildResultStatus = BuildResultStatus.ALREADY_VALID) -> BuildResult:
    """Create a BuildResult representing a successful outcome."""
    return BuildResult(
        status=status,
        error_msg="",
        times_built=0,
        is_non_deterministic=0,
        start_time=0,
        stop_time=0,
        built_outputs={},
    )


def already_valid(outputs: Mapping[str, StorePath]) -> BuildResult:
    """The answer for a build whose *outputs*, by name, a store holds: it built nothing for this request."""
    by_name = {name: UnkeyedRealisation(out_path=path) for name, path in outputs.items()}
    return success().model_copy(update={"built_outputs": None, "built_outputs_by_name": by_name})


def result_succeeded(result: BuildResult) -> bool:
    """Return True if the BuildResult status indicates success."""
    try:
        return BuildResultStatus(result.status).is_success
    except ValueError:
        return False
