"""A text file as a path: its content address, its NAR and its path info, as ``Store::addTextToStore`` computes them."""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING

from nix_daemon_protocol.content_address import ContentAddress as WireContentAddress
from nix_daemon_protocol.nar_hash import NARHash
from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from nix_daemon_protocol.wire_time import Time

from .content_address import ContentAddress, Method, content_addressed_path
from .nar_parse import NAR_MAGIC

if TYPE_CHECKING:
    from collections.abc import Set as AbstractSet


def regular_framing(size: int) -> tuple[bytes, bytes]:
    """What a NAR of one regular file of *size* bytes holds before the file and after it."""

    def string(text: bytes) -> bytes:
        return len(text).to_bytes(8, "little") + text + b"\0" * (-len(text) % 8)

    head = b"".join(map(string, (NAR_MAGIC, b"(", b"type", b"regular", b"contents"))) + size.to_bytes(8, "little")
    return head, b"\0" * (-size % 8) + string(b")")


def text_path(name: str, text: bytes, references: AbstractSet[str], store_dir: str) -> tuple[ValidPathInfo, bytes]:
    """The info and the NAR of *text* added as ``text:sha256`` under *name*, referring to *references*."""
    ca = ContentAddress(Method.TEXT, "sha256", hashlib.sha256(text).digest())
    path = content_addressed_path(ca, name, frozenset(references), store_dir)
    head, tail = regular_framing(len(text))
    nar = head + text + tail
    info = ValidPathInfo(
        path=StorePath(path=path),
        info=UnkeyedValidPathInfo(
            nar_hash=NARHash(hash=hashlib.sha256(nar).hexdigest()),
            references={StorePath(path=ref) for ref in references},
            registration_time=Time(ts=0),
            nar_size=len(nar),
            ultimate=False,
            sigs=set(),
            ca=WireContentAddress(value=ca.render()),
        ),
    )
    return info, nar
