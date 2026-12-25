"""A 2.34 realisation on the daemon protocol is read as Nix 2.34 reads it (nixidae/nixidae#1709).

Without `realisation-with-path-not-hash`, RegisterDrvOutput carries one JSON string and QueryRealisation one
`<hash>!<output>` string. Nix reads both after `startWork` (`daemon.cc:958`, `:972` of 2.34): a field it refuses is an
error the session survives, and text that is no JSON ends the session (`daemon.cc:1119`). The key reaches the store in
base16, as `DrvOutput::to_string` keys Nix's database.
"""

from __future__ import annotations

import base64
import json
from types import SimpleNamespace
from typing import Any, cast

import pytest

from nix_daemon_protocol.constants import PROTOCOL_VERSION
from nix_daemon_protocol.io import BytesReader, BytesWriter
from nix_daemon_protocol.query_realisation import QueryRealisationRequest
from nix_daemon_protocol.register_drv_output import RegisterDrvOutputRequest
from pynixd.exceptions import ClosingError, PynixdError
from pynixd.proxy import DaemonProxy
from pynixd.serde.auth import Role
from pynixd.serde.context import ReadContext

DIGEST = bytes(range(32))
BASE16 = f"sha256:{DIGEST.hex()}"
SRI = f"sha256-{base64.b64encode(DIGEST).decode()}"
OUT = f"{'1' * 32}-out"


async def _dispatch(op: int, text: str) -> list[Any]:
    executed: list[Any] = []

    async def execute(request: object) -> None:
        executed.append(request)

    writer = BytesWriter()
    writer.write_string(text)
    proxy = SimpleNamespace(
        grant=None,
        read_context=ReadContext(reader=BytesReader(writer.bytes()), version=PROTOCOL_VERSION),
        execute=execute,
    )
    proxy.request_context = SimpleNamespace(proxy=proxy, role=Role.ADMIN)
    await DaemonProxy.dispatch(cast("DaemonProxy", proxy), op)
    return executed


async def test_a_realisation_reaches_the_store_keyed_in_base16() -> None:
    (request,) = await _dispatch(RegisterDrvOutputRequest.op, json.dumps({"id": f"{SRI}!out", "outPath": OUT}))
    assert request.realisation.id == f"{BASE16}!out"
    assert request.realisation.out_path.base() == OUT


@pytest.mark.parametrize(
    ("doc", "words"),
    [
        ({"id": f"{BASE16}!out", "outPath": "../../../etc/passwd"}, "too short to be a valid store path"),
        ({"id": f"{BASE16}!out", "outPath": f"../../../{'0' * 32}"}, "illegal base-32 character"),
        ({"id": f"{BASE16}!out"}, "to contain key"),
        ({"id": f"{BASE16[:-2]}!out", "outPath": OUT}, "wrong length"),
        ({"id": BASE16, "outPath": OUT}, "Invalid derivation output id"),
    ],
)
async def test_a_realisation_nix_refuses_is_an_error_the_session_survives(doc: object, words: str) -> None:
    with pytest.raises(PynixdError, match=words) as raised:
        await _dispatch(RegisterDrvOutputRequest.op, json.dumps(doc))
    assert not isinstance(raised.value, ClosingError)


async def test_a_realisation_that_is_no_json_ends_the_session() -> None:
    with pytest.raises(ClosingError, match="parse_error"):
        await _dispatch(RegisterDrvOutputRequest.op, "{")


async def test_a_key_reaches_the_store_in_base16() -> None:
    (request,) = await _dispatch(QueryRealisationRequest.op, f"{SRI}!a!b")
    assert request.drv_output == f"{BASE16}!a!b"


async def test_a_key_nix_refuses_is_an_error_the_session_survives() -> None:
    with pytest.raises(PynixdError, match="does not include a type") as raised:
        await _dispatch(QueryRealisationRequest.op, f"{DIGEST.hex()}!out")
    assert not isinstance(raised.value, ClosingError)
