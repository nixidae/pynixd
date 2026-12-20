"""Content addresses and the store paths they give, as Nix computes them.

``content-address.cc`` of Nix parses and renders the address, and
``store-dir-config.cc`` turns it into a path (``makeFixedOutputPathFromCA``).
"""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING, Protocol

import blake3

from nix_daemon_protocol.address import (
    ContentAddress as ContentAddress,
    fixed_output_address as fixed_output_address,
    output_method as output_method,
)
from nix_daemon_protocol.content_address import Method as Method, parse_method_prefix
from nix_daemon_protocol.hash import (
    HASH_SIZES as HASH_SIZES,
    parse_any as parse_any,
    parse_any_prefixed as parse_any_prefixed,
    parse_any_sha256 as parse_any_sha256,
    parse_digest as parse_digest,
    parse_hash_algo as parse_hash_algo,
)
from nix_daemon_protocol.store_dir_config import (
    content_addressed_path as content_addressed_path,
    make_store_path as make_store_path,
    text_needs_sha256 as text_needs_sha256,
)
from nix_daemon_protocol.store_path import check_name as check_name

if TYPE_CHECKING:
    from collections.abc import Iterable


class Hasher(Protocol):
    def update(self, data: bytes, /) -> object: ...
    def digest(self) -> bytes: ...


def new_hash(algo: str) -> Hasher:
    """The ``HashSink`` of *algo* (``hash.cc:296``). :mod:`hashlib` has no BLAKE3, so that one comes from :mod:`blake3`."""
    if algo == "blake3":
        return blake3.blake3()
    return hashlib.new(algo)


def parse_method_algo(text: str, features: frozenset[str]) -> tuple[Method, str]:
    """``ContentAddressMethod::parseWithAlgo`` (``content-address.cc:203``): ``fixed:r:sha256`` and the like.

    :exc:`ValueError` in Nix's words for any form Nix refuses, and for a feature *features* lacks. Nix appends
    a ``:`` and parses up to the algorithm, so it ignores what follows it.
    """
    method, algo, _ = parse_method_prefix(f"{text}:", features)
    return method, algo


def store_path_name(path: str) -> str:
    """The name of a printed store path: what follows the hash part."""
    return path.rsplit("/", 1)[-1].split("-", 1)[1]


def is_content_addressed(path: str, ca: str, references: Iterable[str], store_dir: str) -> bool:
    """``ValidPathInfo::isContentAddressed`` at ``path-info.cc:108``: whether *ca* and *references* give *path*.

    A malformed *ca* raises :exc:`ValueError`; an address that Nix cannot turn into a path is ``False``.
    """
    if not ca:
        return False
    address = ContentAddress.parse(ca)
    references = set(references)
    try:
        expected = content_addressed_path(
            address, store_path_name(path), references - {path}, store_dir, self_reference=path in references
        )
    except ValueError:
        return False
    return expected == path
