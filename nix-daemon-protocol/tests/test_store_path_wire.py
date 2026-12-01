"""A store path off the wire is read as `CommonProto::Serialise<StorePath>::read` reads it: `parseStorePath`.

The daemon names files after the paths a client sends, so a path that names no store path is refused where it is
read, in Nix's words. An absent optional path is the empty string (`common-protocol.cc:53`).
"""

from __future__ import annotations

import re
import struct

import pytest

from nix_daemon_protocol.context import ReadContext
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
        ("/nix/store/.", 'path "/nix/store" is not in the Nix store'),
        ("/nix/store/", 'path "/nix/store" is not in the Nix store'),
        ("/nix/store/..", 'path "/nix" is not in the Nix store'),
        (f"/nix/store/{GOOD}/x", f'path "/nix/store/{GOOD}/x" is not in the Nix store'),
        (f"/other/{GOOD}", f'path "/other/{GOOD}" is not in the Nix store'),
        ("", "empty path is not a valid store path"),
        (GOOD, f'not an absolute path: "{GOOD}"'),
        (f"/nix/store/{'e' * 32}-x", "contains illegal base-32 character 'e'"),
        (f"/nix/store/{'a' * 32}-a b", "contains illegal character ' '"),
    ],
)
async def test_a_path_that_names_no_store_path_is_refused(path: str, words: str) -> None:
    for data in (_path_info(path), _path_info(f"/nix/store/{GOOD}", references=(path,))):
        with pytest.raises(ValueError, match=r"path|base-32|illegal") as refused:
            await _read(data)
        assert words in ANSI.sub("", str(refused.value))


async def test_an_absent_deriver_is_none_and_a_spelling_canonpath_cleans_is_read() -> None:
    info = await _read(_path_info(f"/nix/store//{GOOD}/", deriver=""))
    assert info.path == StorePath(GOOD)
    assert info.info.deriver is None


async def test_a_bad_deriver_is_refused() -> None:
    with pytest.raises(ValueError, match="too short"):
        await _read(_path_info(f"/nix/store/{GOOD}", deriver="/nix/store/x"))
