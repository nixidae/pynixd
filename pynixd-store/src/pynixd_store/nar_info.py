"""A ``.narinfo`` as Nix reads it: ``NarInfo::NarInfo`` (``nar-info.cc:10``).

A narinfo comes from a binary cache, or from a client that uploads one, and neither is trusted. So this refuses every
text Nix calls corrupt, at Nix's point and in Nix's words, and keeps nothing it has not checked: each path is a store
path base name, each hash and signature is read, each size is a 64-bit count. ``tests/client/test_parse_nar_info.py``
compares it with Nix's own constructor (nixidae/nixidae#1709).
"""

from __future__ import annotations

import contextlib
from dataclasses import dataclass

from nix_daemon_protocol.content_address import ContentAddress as WireContentAddress, parse_method_prefix
from nix_daemon_protocol.experimental_features import experimental_features
from nix_daemon_protocol.nar_hash import NARHash
from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
from nix_daemon_protocol.signature import Signature
from nix_daemon_protocol.store_path import check_base
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from nix_daemon_protocol.wire_time import Time

from .content_address import ContentAddress, parse_any, parse_digest, parse_hash_algo
from .hintfmt import magenta
from .signing import parse_signature
from .store_path import StorePath

COMPRESSIONS = frozenset(
    {"none", "br", "bzip2", "compress", "grzip", "gzip", "lrzip", "lz4", "lzip", "lzma", "lzop", "xz", "zstd"}
)
"""``NIX_FOR_EACH_COMPRESSION_ALGO`` (``compression-algo.hh:10``): the names a narinfo's ``Compression`` may take."""

_UINT64_MAX = 2**64 - 1

type Hashed = tuple[str, bytes]
"""An algorithm and a digest."""


@dataclass(frozen=True, slots=True)
class NarInfo:
    """What a narinfo says. Paths are base names: the narinfo's store directory is the reader's."""

    path: StorePath
    url: str
    compression: str
    file_hash: Hashed | None
    file_size: int
    nar_hash: Hashed
    nar_size: int
    references: frozenset[str]
    deriver: str | None
    sigs: frozenset[str]
    """Each ``<key name>:<base64>``, as ``Signature::to_string`` prints it again."""
    ca: ContentAddress | None
    provenance: str
    """Determinate's ``Provenance:`` line as written (``nar-info.cc:94`` of Determinate v3.24.0), or empty."""

    def path_info(self) -> ValidPathInfo:
        """The :class:`ValidPathInfo` part, as the worker protocol carries it: the NAR hash in Base16 with no algorithm,
        as ``worker-protocol.cc:356`` writes it."""
        return ValidPathInfo(
            path=self.path,
            info=UnkeyedValidPathInfo(
                deriver=None if self.deriver is None else StorePath(self.deriver),
                nar_hash=NARHash(hash=self.nar_hash[1].hex()),
                references={StorePath(base) for base in self.references},
                registration_time=Time(ts=0),
                nar_size=self.nar_size,
                ultimate=False,
                sigs={Signature(**Signature.from_str(sig)) for sig in self.sigs},
                ca=WireContentAddress(value="" if self.ca is None else self.ca.render()),
                provenance=self.provenance,
            ),
        )


def _uint64(text: str) -> int | None:
    """``string2Int<uint64_t>`` (``util.cc:105``): ``boost::lexical_cast``, which takes one leading ``+`` and no space.
    Probed on Nix 2.35: ``+5`` and ``05`` are 5; ``" 5"``, ``"5 "``, ``+``, ``-0`` and 2**64 are refused."""
    digits = text.removeprefix("+")
    if not digits.isascii() or not digits.isdigit():
        return None
    value = int(digits)
    return value if value <= _UINT64_MAX else None


def _algorithm_of(text: str) -> None:
    """The check ``parseAnyHelper`` (``hash.cc:200``) makes of a named algorithm, which escapes ``parseHashField`` as
    a ``UsageError`` of its own: only a ``BadHash`` becomes "bad hash"."""
    prefix, colon, _ = text.partition(":")
    if not colon:
        prefix, dash, _ = text.partition("-")
        if not dash:
            return
    parse_hash_algo(prefix)


class _Corrupt(ValueError):
    pass


def parse_nar_info(text: str, store_dir: str, whence: str) -> NarInfo:
    """*text* as a narinfo of the store at *store_dir*. :exc:`ValueError` in Nix's words for one Nix refuses, naming
    *whence* where Nix calls the file corrupt.

    Nix reads bytes, so this does too: the value starts two bytes after the ``:``, whatever the second one is.
    """
    data = text.encode(errors="surrogateescape")
    line = 1

    def corrupt(reason: str) -> _Corrupt:
        where = f" at line {line}" if line > 0 else ""
        return _Corrupt(f"NAR info file '{magenta(whence)}' is corrupt: {magenta(reason + where)}")

    def hashed(value: str) -> Hashed:
        # `Hash::parseAnyPrefixed` (`hash.cc:229`): the algorithm named, by `<algo>:` or SRI's `<algo>-`.
        _algorithm_of(value)
        if ":" not in value and "-" not in value:
            raise corrupt("bad hash")
        try:
            return parse_any(value)
        except ValueError:
            raise corrupt("bad hash") from None

    path: StorePath | None = None
    url, compression, provenance = "", "", ""
    file_hash: Hashed | None = None
    nar_hash: Hashed | None = None
    file_size = nar_size = 0
    references: set[str] = set()
    deriver: str | None = None
    sigs: set[str] = set()
    ca: ContentAddress | None = None

    pos = 0
    while pos < len(data):
        colon = data.find(b":", pos)
        if colon < 0:
            raise corrupt("expecting ':'")
        name = data[pos:colon]
        eol = data.find(b"\n", colon + 2)
        if eol < 0:
            raise corrupt("expecting '\\n'")
        raw = data[colon + 2 : eol]
        # A field's own check refuses a value that is no UTF-8, in Nix's words: the bytes survive as surrogates.
        # NIX-DEVIATION (#27): Nix keeps the URL and a signature's key name as bytes (`nar-info.cc:53`, `:87`), so
        # either reads when it is no UTF-8. pynixd holds both as text, and refuses such a value with
        # `UnicodeDecodeError`, a `ValueError`.
        value = raw.decode() if name in {b"URL", b"Sig"} else raw.decode(errors="surrogateescape")

        if name == b"StorePath":
            path = StorePath.in_store(value, store_dir)
        elif name == b"URL":
            url = value
        elif name == b"Compression":
            if value and value not in COMPRESSIONS:
                raise corrupt("invalid Compression")
            compression = value or "bzip2"
        elif name == b"FileHash":
            file_hash = hashed(value)
        elif name == b"FileSize":
            if (size := _uint64(value)) is None:
                raise corrupt("invalid FileSize")
            file_size = size
        elif name == b"NarHash":
            nar_hash = hashed(value)
        elif name == b"NarSize":
            if (size := _uint64(value)) is None:
                raise corrupt("invalid NarSize")
            nar_size = size
        elif name == b"References":
            if references:
                raise corrupt("extra References")
            for base in filter(None, value.split(" ")):
                check_base(base)
                references.add(base)
        elif name == b"Deriver":
            if value != "unknown-deriver":
                check_base(value)
                deriver = value
        elif name == b"Sig":
            sigs.add(parse_signature(value))
        elif name == b"CA":
            if ca is not None:
                raise corrupt("extra CA")
            if value:
                # `ContentAddress::parse` requires `git-hashing` and `blake3-hashes` of the process (#1732).
                method, algo, digest = parse_method_prefix(value, experimental_features())
                ca = ContentAddress(method, algo, parse_digest(digest, algo))
        elif name == b"Provenance":
            # Only Determinate reads the line, and only with `provenance`; text that is no UTF-8 is no JSON.
            with contextlib.suppress(UnicodeDecodeError):
                provenance = raw.decode()

        pos = eol + 1
        line += 1

    line = 0
    if path is None:
        raise corrupt("StorePath missing")
    if nar_hash is None:
        raise corrupt("NarHash missing")
    if not url:
        raise corrupt("URL missing")
    if nar_size == 0:
        raise corrupt("NarSize missing or zero")
    return NarInfo(
        path=path,
        url=url,
        compression=compression or "bzip2",
        file_hash=file_hash,
        file_size=file_size,
        nar_hash=nar_hash,
        nar_size=nar_size,
        references=frozenset(references),
        deriver=deriver,
        sigs=frozenset(sigs),
        ca=ca,
        provenance=provenance,
    )
