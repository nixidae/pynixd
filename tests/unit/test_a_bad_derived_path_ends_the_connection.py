"""A request whose derived path Nix refuses ends the session (nixidae/nixidae#1005, nixidae/nixidae#1716).

`WorkerProto::Serialise<DerivedPath>::read` parses each path while `performOp` reads the request, before
`startWork` (`derived-path.cc:117`, `path.cc:12`), so `errorAllowed` at `daemon.cc:1218` is false and Nix closes
the connection. pynixd parses the path in the wire codec, so the close is the decode's.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast

import pytest

from nix_daemon_protocol.build_paths import BuildPathsRequest
from nix_daemon_protocol.build_paths_with_results import BuildPathsWithResultsRequest
from nix_daemon_protocol.constants import PROTOCOL_VERSION
from nix_daemon_protocol.derived_path import DerivedPath
from nix_daemon_protocol.io import BytesReader, BytesWriter
from nix_daemon_protocol.query_missing import QueryMissingRequest
from pynixd.exceptions import ClosingError
from pynixd.proxy import DaemonProxy
from pynixd.serde.context import ReadContext

DRV = f"/nix/store/{'0' * 32}-a.drv"
OPS = [BuildPathsRequest, BuildPathsWithResultsRequest, QueryMissingRequest]


def _body(op: type[Any], text: str) -> bytes:
    writer = BytesWriter()
    writer.write_uint64(1)
    writer.write_string(text)
    if op is not QueryMissingRequest:
        writer.write_uint64(0)
    return writer.bytes()


async def _dispatch(op: type[Any], text: str) -> list[object]:
    executed: list[object] = []

    async def execute(request: object) -> None:
        executed.append(request)

    proxy = SimpleNamespace(
        grant=None,
        read_context=ReadContext(reader=BytesReader(_body(op, text)), version=PROTOCOL_VERSION),
        execute=execute,
    )
    await DaemonProxy.dispatch(cast("DaemonProxy", proxy), op.op)
    return executed


@pytest.mark.parametrize("op", OPS, ids=lambda op: op.__name__)
async def test_an_empty_output_name_closes_the_session(op: type[Any]) -> None:
    with pytest.raises(ClosingError, match="name must not be empty"):
        await _dispatch(op, f"{DRV}!")


@pytest.mark.parametrize("op", OPS, ids=lambda op: op.__name__)
async def test_a_good_derived_path_reaches_the_operation_parsed(op: type[Any]) -> None:
    (request,) = await _dispatch(op, f"{DRV}!out")
    assert list(cast("Any", request).derived_paths) == [DerivedPath(f"{DRV}!out")]
