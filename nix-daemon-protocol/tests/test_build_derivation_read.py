"""A `BuildDerivation` request is read as `daemon.cc:584` reads it.

`Derivation::nameFromPath` requires a `.drv` path (`path.cc:73`) before a byte of the derivation is read, and the
name it gives is the one each fixed output's path is checked against. huggorm's reader takes the name, so
`tests/client/test_parse_wire_derivation.py` cannot see this step. Both codecs read the request, so each case runs on
both.
"""

from __future__ import annotations

import re
import struct

import pytest

from nix_daemon_protocol import wire_message
from nix_daemon_protocol.address import fixed_output_address
from nix_daemon_protocol.build_derivation import BuildDerivationRequest
from nix_daemon_protocol.context import ReadContext
from nix_daemon_protocol.exceptions import DaemonProtocolError
from nix_daemon_protocol.io import BytesReader
from nix_daemon_protocol.store_dir_config import content_addressed_path

ANSI = re.compile(r"\x1b\[[0-9;]*m")
HEX = "0" * 64
NEXT_OP = 11


def _frame(token: bytes | int) -> bytes:
    if isinstance(token, int):
        return struct.pack("<Q", token)
    return struct.pack("<Q", len(token)) + token + b"\0" * (-len(token) % 8)


def _request(drv_path: str, output_path: str, mode: int = 0) -> bytes:
    output: list[bytes | int] = [b"out", output_path.encode(), b"r:sha256", HEX.encode()]
    derivation: list[bytes | int] = [1, *output, 0, b"x86_64-linux", b"/bin/sh", 0, 0]
    return b"".join(map(_frame, [drv_path.encode(), *derivation, mode, NEXT_OP]))


@pytest.fixture(params=["compiled", "interpreted"])
def codec(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> str:
    if request.param == "interpreted":
        monkeypatch.setattr(wire_message, "_compiled_or_none", lambda *_, **__: None)
    return str(request.param)


def _fixed(name: str) -> str:
    return content_addressed_path(fixed_output_address("r:sha256", HEX), name, [], "/nix/store")


@pytest.mark.usefixtures("codec")
async def test_the_path_names_the_derivation_its_fixed_output_is_checked_against() -> None:
    reader = BytesReader(_request(f"/nix/store/{'b' * 32}-x.drv", _fixed("x")))
    request = await BuildDerivationRequest.from_reader(ReadContext(reader=reader, version=(1 << 8) | 38))
    assert request.derivation.outputs["out"].path == _fixed("x")
    assert await reader.read_uint64() == NEXT_OP


@pytest.mark.usefixtures("codec")
async def test_a_fixed_output_of_another_name_is_refused() -> None:
    reader = BytesReader(_request(f"/nix/store/{'b' * 32}-y.drv", _fixed("x")))
    with pytest.raises(ValueError, match="which does not match its content address"):
        await BuildDerivationRequest.from_reader(ReadContext(reader=reader, version=(1 << 8) | 38))


@pytest.mark.usefixtures("codec")
async def test_a_path_that_is_no_derivation_is_refused_before_the_derivation_is_read() -> None:
    data = _request(f"/nix/store/{'b' * 32}-x", _fixed("x"))
    reader = BytesReader(data)
    with pytest.raises(ValueError, match="is not a valid derivation path") as refused:
        await BuildDerivationRequest.from_reader(ReadContext(reader=reader, version=(1 << 8) | 38))
    assert ANSI.sub("", str(refused.value)) == f"store path '{'b' * 32}-x' is not a valid derivation path"
    assert reader.tell() == len(_frame(f"/nix/store/{'b' * 32}-x".encode()))


@pytest.mark.usefixtures("codec")
@pytest.mark.parametrize(
    ("mode", "words"), [(3, "Invalid build mode"), (256, "serialised integer 256 is too large for type 'h'")]
)
async def test_a_mode_that_names_none_is_refused_in_nix_words(mode: int, words: str) -> None:
    """`WorkerProto::Serialise<BuildMode>::read` (`worker-protocol.cc:73`), which `daemon.cc:641` calls."""
    reader = BytesReader(_request(f"/nix/store/{'b' * 32}-x.drv", _fixed("x"), mode))
    with pytest.raises(DaemonProtocolError) as refused:
        await BuildDerivationRequest.from_reader(ReadContext(reader=reader, version=(1 << 8) | 38))
    assert ANSI.sub("", str(refused.value)) == words
