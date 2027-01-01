"""A path info's numbers and signatures are read as `WorkerProto::Serialise<UnkeyedValidPathInfo>::read` reads them.

`registrationTime` is a `time_t` and `ultimate` a `bool`, each through `readNum<T>` (`serialise.hh:568`), which
refuses a number that does not fit. Each signature goes through `Signature::parse` (`common-protocol.cc:103`).
Both codecs read them, so each case runs on both.
"""

from __future__ import annotations

import re
import struct

import pytest

from nix_daemon_protocol import wire_message
from nix_daemon_protocol.context import ReadContext
from nix_daemon_protocol.exceptions import SerialisationError
from nix_daemon_protocol.io import BytesReader
from nix_daemon_protocol.valid_path_info import ValidPathInfo

GOOD = f"/nix/store/{'a' * 32}-x"
ANSI = re.compile(r"\x1b\[[0-9;]*m")
SIG = "k:" + "A" * 86 + "=="


def _frame(token: bytes | int) -> bytes:
    if isinstance(token, int):
        return struct.pack("<Q", token)
    return struct.pack("<Q", len(token)) + token + b"\0" * (-len(token) % 8)


def _path_info(*, nar_hash: bytes = b"0" * 64, time: int = 0, ultimate: int = 0, sigs: tuple[str, ...] = ()) -> bytes:
    tokens: list[bytes | int] = [GOOD.encode(), b"", nar_hash, 0, time, 0, ultimate, len(sigs)]
    return b"".join(map(_frame, [*tokens, *(s.encode() for s in sigs), b""]))


@pytest.fixture(params=["compiled", "interpreted"])
def codec(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> str:
    if request.param == "interpreted":
        monkeypatch.setattr(wire_message, "_compiled_or_none", lambda *_, **__: None)
    return str(request.param)


async def _read(data: bytes) -> ValidPathInfo:
    return await ValidPathInfo.from_reader(ReadContext(reader=BytesReader(data), version=(1 << 8) | 38))


@pytest.mark.usefixtures("codec")
@pytest.mark.parametrize(
    ("time", "ultimate", "words"),
    [
        (1 << 63, 0, "serialised integer 9223372036854775808 is too large for type 'l'"),
        ((1 << 64) - 1, 0, "serialised integer 18446744073709551615 is too large for type 'l'"),
        (0, 2, "serialised integer 2 is too large for type 'b'"),
    ],
)
async def test_a_number_that_does_not_fit_is_refused(time: int, ultimate: int, words: str) -> None:
    with pytest.raises(SerialisationError) as refused:
        await _read(_path_info(time=time, ultimate=ultimate))
    assert ANSI.sub("", str(refused.value)) == words


@pytest.mark.usefixtures("codec")
async def test_the_largest_numbers_that_fit_are_read() -> None:
    info = await _read(_path_info(time=(1 << 63) - 1, ultimate=1))
    assert info.info.registration_time == (1 << 63) - 1
    assert info.info.ultimate is True


@pytest.mark.usefixtures("codec")
@pytest.mark.parametrize("sig", ["k", "k:", ":AAAA", "k:@@@@", "k:="])
async def test_a_signature_nix_cannot_parse_is_refused(sig: str) -> None:
    with pytest.raises(ValueError, match=r"key name|Base64") as refused:
        await _read(_path_info(sigs=(sig,)))
    assert "signature" in str(refused.value) or "Base64" in str(refused.value)


@pytest.mark.usefixtures("codec")
async def test_a_signature_reads_as_nix_renders_it() -> None:
    info = await _read(_path_info(sigs=(SIG, "k:AAA")))
    assert info.info.sigs == {SIG, "k:AAA="}


@pytest.mark.usefixtures("codec")
async def test_a_nar_hash_of_bytes_that_are_no_text_is_refused_in_nix_s_words() -> None:
    """`baseFromSize` counts bytes: 64 of them are Base16's length, and the decoder then refuses them."""
    with pytest.raises(ValueError, match=r"invalid base16 hash") as refused:
        await _read(_path_info(nar_hash=b"\xff" * 64))
    assert "length 0 != expected length 32" in ANSI.sub("", str(refused.value))
