"""PynixdBuildJob: a build pod asks central for the `BuildDerivation` request its key was granted (nixidae/nixidae#1724).

The request does not fit a Secret: ekn's `manifest.json.drv` is 31.8 MB, and a Secret holds 1 MiB. The pod reads
it over the session it opens anyway, as every other builder gets its derivation over the wire.
"""

from __future__ import annotations

from typing import ClassVar

from nix_daemon_protocol.wire_ops import WireRequest, WireResponse


class PynixdBuildJobResponse(WireResponse):
    """The request in the job's own wire form (`build_job.JOB_FEATURES`), whatever features the session agreed."""

    request: bytes = b""


class PynixdBuildJobRequest(WireRequest):
    """The job of the build pod whose key opened this session."""

    op: ClassVar[int] = 115
    is_extension: ClassVar[bool] = True
    response_type = PynixdBuildJobResponse

    version: int = 1
