"""Store paths from content, as `store-dir-config.cc` of Nix makes and reads them."""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING

from .content_address import Method
from .hash import nix32_encode
from .hintfmt import magenta
from .store_dir import store_dir
from .store_path import StorePath, check_base, check_name

if TYPE_CHECKING:
    from collections.abc import Iterable

    from .address import ContentAddress


def compress_hash(data: bytes, new_size: int) -> bytes:
    """XOR-fold a hash digest into *new_size* bytes.

    Matches Nix's ``hash::compressHash`` (used by ``Store::makeStorePath``).
    """
    if len(data) == new_size:
        return data
    if len(data) < new_size:
        raise ValueError(f"cannot compress a {len(data)}-byte hash to {new_size} bytes")
    result = bytearray(data[:new_size])
    for i in range(new_size, len(data)):
        result[i % new_size] ^= data[i]
    return bytes(result)


def text_needs_sha256(name: str, algo: str) -> str:
    """The refusal of a text address with another algorithm than SHA-256, in the words of `remote-store.cc:363`.

    NIX-DEFECT (#23): the daemon (protocol >= 1.25) parses `text:sha1` and
    adds the dump; `makeFixedOutputPathFromCA` then asserts SHA-256
    (`store-dir-config.cc:137`), and the worker aborts. The client reads a
    closed connection, not an error. pynixd refuses with the client's own
    check (`remote-store.cc:363`) instead. Lillecarl/nix#414.
    """
    return f"When adding text-hashed data called '{magenta(name)}', only SHA-256 is supported but '{magenta(algo)}' was given"


def make_store_path(kind: str, algo: str, digest: bytes, name: str, store_dir: str) -> str:
    """`StoreDirConfig::makeStorePath`. Like the `StorePath` it makes, it refuses a name `checkName` refuses.

    The name is bytes read off the wire (`surrogateescape`), and is hashed as those bytes, before `checkName` reads it.
    """
    clear = f"{kind}:{algo}:{digest.hex()}:{store_dir}:{name}"
    base = f"{nix32_encode(compress_hash(hashlib.sha256(clear.encode(errors='surrogateescape')).digest(), 20))}-{name}"
    try:
        check_name(name)
    except ValueError as error:
        # `checkPathName` (`path.cc:40`).
        raise ValueError(f"path '{magenta(base)}' is not a valid store path: {error}") from None
    return f"{store_dir}/{base}"


def _make_type(kind: str, references: Iterable[str], self_reference: bool) -> str:
    """`makeType` at `store-dir-config.cc:93`. `StorePathSet` is ordered by path."""
    parts = [kind, *sorted(references)]
    if self_reference:
        parts.append("self")
    return ":".join(parts)


def content_addressed_path(
    ca: ContentAddress,
    name: str,
    references: Iterable[str],
    store_dir: str,
    *,
    self_reference: bool = False,
) -> str:
    """`makeFixedOutputPathFromCA` at `store-dir-config.cc:129`.

    *references* are the others; a path that refers to itself says so in
    *self_reference*, which a text address cannot.
    """
    references = set(references)
    if ca.method is Method.TEXT:
        if ca.algo != "sha256":
            raise ValueError(text_needs_sha256(name, ca.algo))
        if self_reference:
            raise ValueError("self-reference not allowed with text hashing")
        return make_store_path(_make_type("text", references, False), ca.algo, ca.digest, name, store_dir)
    if ca.method is Method.GIT and ca.algo not in ("sha1", "sha256"):
        raise ValueError(f"Git file ingestion must use SHA-1 or SHA-256 hash, but instead using: {magenta(ca.algo)}")
    if ca.algo == "sha256" and ca.method is Method.NAR:
        return make_store_path(_make_type("source", references, self_reference), ca.algo, ca.digest, name, store_dir)
    if references or self_reference:
        raise ValueError(
            f"fixed output derivation '{magenta(name)}' is not allowed to refer to other store paths.\n"
            "You may need to use the 'unsafeDiscardReferences' derivation attribute, see the manual for more details."
        )
    payload = f"fixed:out:{ca.method}{ca.algo}:{ca.digest.hex()}:"
    return make_store_path("output:out", "sha256", hashlib.sha256(payload.encode()).digest(), name, store_dir)


def parse_store_path_canonical(path: str) -> StorePath:
    """`StoreDirConfig::parseStorePathCanonical` (`store-dir-config.cc:30`) and `StorePath::StorePath` (`path.cc:49`).

    NixOS/nix#16287: a store path in a derivation has one spelling, so `/nix/store/x/../y` is refused.

    NIX-DEFECT (#23): the second check (`store-dir-config.cc:37`) names the path after `remove_prefix` cut the store
    directory off, so `/nix/store\0a-x` is refused as `path '\0a-x'`. pynixd names it as Nix does, for parity.
    Lillecarl/nix#444.
    """
    directory = store_dir()
    if not path.startswith(directory):
        raise ValueError(f"path '{magenta(path)}' is not in the Nix store")
    rest = path[len(directory) :]
    if not rest.startswith("/"):
        raise ValueError(f"path '{magenta(rest)}' is not in the Nix store")
    base = rest[1:]
    check_base(base)
    return StorePath(base)
