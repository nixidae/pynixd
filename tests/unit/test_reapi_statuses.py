"""The gRPC status of an error of the REAPI server."""

from __future__ import annotations

from typing import cast

import pytest
from google.rpc import error_details_pb2
from grpclib.const import Status
from grpclib.exceptions import GRPCError

from pynixd.reapi.blobs import Digest, MissingBlobError
from pynixd.reapi.server import _statuses


def test_blobs_an_action_misses_are_a_failed_precondition_that_names_each() -> None:
    """An action that misses a blob reads its inputs in a task group, which raises a group.

    INTERNAL makes Siso run the step again without the blob; one blob failed 11,614 steps so (nixidae/nixidae#1599).
    """
    first, second = Digest("a" * 64, 1), Digest("b" * 64, 2)
    group = ExceptionGroup("inputs", [MissingBlobError(first), MissingBlobError(second)])

    with pytest.raises(GRPCError) as raised, _statuses():
        raise group

    assert raised.value.status is Status.FAILED_PRECONDITION
    (failure,) = cast("list[error_details_pb2.PreconditionFailure]", raised.value.details)
    assert [(v.type, v.subject) for v in failure.violations] == [
        ("MISSING", f"blobs/{first}"),
        ("MISSING", f"blobs/{second}"),
    ]


def test_a_group_with_another_error_stays_as_it_is() -> None:
    group = ExceptionGroup("inputs", [MissingBlobError(Digest("a" * 64, 1)), OSError("disk")])

    with pytest.raises(ExceptionGroup), _statuses():
        raise group
