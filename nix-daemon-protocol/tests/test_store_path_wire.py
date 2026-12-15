"""A store path off the wire is read as `CommonProto::Serialise<StorePath>::read` reads it: `parseStorePathCanonical`.

The daemon names files after the paths a client sends, so a path that names no store path is refused where it is
read, in Nix master's words. Only the spelling `printStorePath` writes is a store path: Nix before 2.37 cleaned
`/nix/store//x/` with `canonPath` first. An absent optional path is the empty string (`common-protocol.cc:53`).
"""

from __future__ import annotations

import re
import struct

import pytest

from nix_daemon_protocol.context import ReadContext
from nix_daemon_protocol.exceptions import SerialisationError
from nix_daemon_protocol.io import BytesReader
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.valid_path_info import ValidPathInfo

GOOD = f"{'a' * 32}-x"
ANSI = re.compile(r"\x1b\[[0-9;]*m")


def _frame(token: bytes | int) -> bytes:
    if isinstance(token, int):
        return struct.pack("<Q", token)
    return struct.pack("<Q", len(token)) + token + b"\0" * (-len(token) % 8)


def _path_info(path: str, deriver: str = "", references: tuple[str, ...] = ()) -> bytes:
    tokens: list[bytes | int] = [
        path.encode(),
        deriver.encode(),
        b"0" * 64,
        len(references),
        *(r.encode() for r in references),
    ]
    return b"".join(map(_frame, [*tokens, 0, 0, 0, 0, b""]))


async def _read(data: bytes) -> ValidPathInfo:
    return await ValidPathInfo.from_reader(ReadContext(reader=BytesReader(data), version=(1 << 8) | 38))


@pytest.mark.parametrize(
    ("path", "words"),
    [
        ("/nix/store/.", "'.' is too short to be a valid store path basename"),
        ("/nix/store/", "'' is too short to be a valid store path basename"),
        ("/nix/store/..", "'..' is too short to be a valid store path basename"),
        (f"/nix/store/{GOOD}/x", "name 'x/x' contains illegal character '/'"),
        (f"/other/{GOOD}", f"path '/other/{GOOD}' is not in the Nix store"),
        ("", "path '' is not in the Nix store"),
        (GOOD, f"path '{GOOD}' is not in the Nix store"),
        (f"/nix/store//{GOOD}/", "contains illegal base-32 character '/'"),
        (f"/nix/store/{'e' * 32}-x", "contains illegal base-32 character 'e'"),
        (f"/nix/store/{'a' * 32}-a b", "contains illegal character ' '"),
    ],
)
async def test_a_path_that_names_no_store_path_is_refused(path: str, words: str) -> None:
    for data in (_path_info(path), _path_info(f"/nix/store/{GOOD}", references=(path,))):
        with pytest.raises(ValueError, match=r"path|base-32|illegal") as refused:
            await _read(data)
        assert words in ANSI.sub("", str(refused.value))


async def test_an_absent_deriver_is_none() -> None:
    info = await _read(_path_info(f"/nix/store/{GOOD}", deriver=""))
    assert info.path == StorePath(GOOD)
    assert info.info.deriver is None


async def test_a_store_path_longer_than_any_is_refused_unread() -> None:
    """`maxCanonicalStorePathLen`: the length alone, with no bytes after it, is refused."""
    too_long = StorePath.max_wire_length() + 1
    path = _frame(f"/nix/store/{GOOD}".encode())
    # The path, then the deriver, an optional store path.
    for data in (_frame(too_long), path + _frame(too_long)):
        with pytest.raises(SerialisationError, match=r"^string is too long$"):
            await _read(data)


async def test_a_bad_deriver_is_refused() -> None:
    with pytest.raises(ValueError, match="too short"):
        await _read(_path_info(f"/nix/store/{GOOD}", deriver="/nix/store/x"))
