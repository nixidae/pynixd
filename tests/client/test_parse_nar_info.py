"""Narinfos: pynixd's `parse_nar_info` against Nix's `NarInfo` constructor (nixidae/nixidae#1709).

A narinfo is what a binary cache, or a client that uploads to pynixd, says about a path, and neither is trusted.
Both sides must accept a text or both refuse it, and an accepted one must mean the same in every field.
"""

from __future__ import annotations

import base64
import re
import string
from typing import TYPE_CHECKING, NamedTuple

import huggorm  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
import pytest
from huggorm.errors import NixError  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
from hypothesis import assume, given, strategies as st

from pynixd_store.nar_info import COMPRESSIONS, parse_nar_info
from pynixd_store.utils import NIX32_CHARS, nix32_encode
from tests.client.parsers import (
    ANSI,
    CHECKS_THE_DASH,
    EMPTY_PATH_ABORTS,
    EXTENDED,
    MASTER_WORDS,
    NOT_TEXT,
    STANDARD,
    STORE,
    Accepted,
    Refused,
    base_skips_the_dash,
    mutated,
    skips_the_dash,
    text_of,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

FEATURES = "git-hashing blake3-hashes"
"""What Nix needs to read every `CA:` line. pynixd reads a content address with no settings (nixidae/nixidae#1732)."""

type Hashed = tuple[str, bytes]
"""An algorithm and a digest."""


class Parts(NamedTuple):
    path: str
    url: str
    compression: str
    file_hash: Hashed | None
    file_size: int
    nar_hash: Hashed
    nar_size: int
    references: tuple[str, ...]
    deriver: str | None
    sigs: tuple[str, ...]
    ca: str | None


_bases = st.builds(
    lambda h, n: f"{h}-{n}",
    st.text(alphabet=NIX32_CHARS, min_size=32, max_size=32),
    st.text(alphabet=string.ascii_letters + string.digits + "+-._?=", min_size=1, max_size=8),
)
_digests = st.binary(min_size=32, max_size=32)


@st.composite
def _hash_texts(draw: st.DrawFn) -> str:
    digest = draw(_digests)
    b64 = base64.b64encode(digest).decode()
    return draw(st.sampled_from([f"sha256:{nix32_encode(digest)}", f"sha256:{digest.hex()}", f"sha256-{b64}"]))


@st.composite
def _nar_infos(draw: st.DrawFn) -> str:
    """A narinfo Nix reads, its lines in any order, each optional line present or not."""
    lines = [
        f"StorePath: {STORE}/{draw(_bases)}",
        f"URL: nar/{draw(st.text(alphabet=NIX32_CHARS, min_size=1, max_size=8))}.nar",
        f"NarHash: {draw(_hash_texts())}",
        f"NarSize: {draw(st.integers(1, 2**40))}",
    ]
    optional = [
        f"Compression: {draw(st.sampled_from(sorted(COMPRESSIONS)))}",
        f"FileHash: {draw(_hash_texts())}",
        f"FileSize: {draw(st.integers(0, 2**40))}",
        f"References: {' '.join(draw(st.lists(_bases, max_size=3)))}",
        f"Deriver: {draw(st.one_of(st.just('unknown-deriver'), _bases.map(lambda b: b + '.drv')))}",
        f"Sig: {draw(st.sampled_from(['cache-1', 'k']))}:{base64.b64encode(draw(st.binary(min_size=64, max_size=64))).decode()}",
        f"CA: fixed:r:sha256:{nix32_encode(draw(_digests))}",
    ]
    lines += [line for line in optional if draw(st.booleans())]
    return "".join(line + "\n" for line in draw(st.permutations(lines)))


nar_infos = mutated(_nar_infos())


@pytest.fixture(scope="module")
def store() -> Iterator[huggorm.Store]:
    features = huggorm.get_setting("experimental-features")
    huggorm.set_setting("extra-experimental-features", FEATURES)
    try:
        yield huggorm.Store("dummy://")
    finally:
        huggorm.set_setting("experimental-features", features)


def _nix_hash(hashed: huggorm.Hash) -> Hashed:
    return (str(hashed.algorithm()), hashed.digest())


def nix(store: huggorm.Store, text: str) -> Accepted[Parts] | Refused:
    try:
        info = store.parse_nar_info(text, "x.narinfo")
    except NixError as error:
        return Refused(text_of(error))
    url, sigs = info.url(), [s.to_string() for s in info.path_info().sigs()]
    compression = str(info.compression())
    path_info = info.path_info()
    file_hash, deriver, ca = info.file_hash(), path_info.deriver(), path_info.ca()
    return Accepted(
        Parts(
            path=store.print_store_path(path_info.path()),
            url=url,
            compression=compression,
            file_hash=None if file_hash is None else _nix_hash(file_hash),
            file_size=info.file_size(),
            nar_hash=_nix_hash(path_info.nar_hash()),
            nar_size=path_info.nar_size(),
            references=tuple(sorted(p.to_string() for p in path_info.references())),
            deriver=None if deriver is None else deriver.to_string(),
            sigs=tuple(sorted(sigs)),
            ca=None if ca is None else ca.render(),
        )
    )


def pynixd(text: str) -> Accepted[Parts] | Refused:
    try:
        info = parse_nar_info(text, STORE, "x.narinfo")
    except ValueError as error:
        return Refused(ANSI.sub("", str(error)))
    return Accepted(
        Parts(
            path=str(info.path),
            url=info.url,
            compression=info.compression,
            file_hash=info.file_hash,
            file_size=info.file_size,
            nar_hash=info.nar_hash,
            nar_size=info.nar_size,
            references=tuple(sorted(info.references)),
            deriver=info.deriver,
            sigs=tuple(sorted(info.sigs)),
            ca=None if info.ca is None else info.ca.render(),
        )
    )


_MINIMAL = f"StorePath: {STORE}/{'0' * 32}-x\nURL: u\nNarHash: sha256:{'0' * 52}\nNarSize: 1\n"


def _checks_compression() -> bool:
    try:
        huggorm.Store("dummy://").parse_nar_info(_MINIMAL + "Compression: nope\n", "probe")
    except NixError:
        return True
    return False


CHECKS_COMPRESSION = _checks_compression()
"""Whether this lane's Nix refuses a `Compression:` it does not know, as pynixd does. Nix 2.34 keeps the word as
written (`nar-info.cc:55` of 2.34)."""

_EMPTY_STORE_PATH = re.compile(r"(?:\A|\n)StorePath:[^\n]\n")
_BASE64_CHAR = re.compile(r"(Base64 string: ').", re.DOTALL)


def _lane_reads_more(ours: Refused, theirs: Accepted[Parts]) -> bool:
    """Whether this lane's Nix reads *theirs* only because it checks less than pynixd: the `-` after a hash on
    2.34 (the NIX-DEFECT of `check_base`), or the word of `Compression:` on 2.34."""
    bases = [*theirs.parts.references, *filter(None, [theirs.parts.deriver])]
    if skips_the_dash(theirs.parts.path) or any(base_skips_the_dash(base) for base in bases):
        return True
    return not CHECKS_COMPRESSION and "invalid Compression" in ours.why


def _not_text(text: str) -> bool:
    """Whether *text* holds a byte that is no UTF-8, as huggorm reads one: a lone surrogate."""
    return any("\udc80" <= char <= "\udcff" for char in text)


def _deviates(ours: Refused, theirs: Accepted[Parts]) -> bool:
    """The NIX-DEVIATION of `parse_nar_info`: Nix reads a URL or a key name that is no UTF-8, and pynixd refuses it."""
    held = [theirs.parts.url, *(sig.partition(":")[0] for sig in theirs.parts.sigs)]
    return ours.why.startswith("'utf-8' codec") and any(map(_not_text, held))


def _words(ours: Refused, theirs: Refused) -> tuple[str, str]:
    """Both refusals' words, as far as this lane compares them.

    A base name is refused in master's words by pynixd, and in its own by a Nix without them (`MASTER_WORDS`).
    Where pynixd refuses at a line Nix reads, Nix refuses a later line, if any: a base name with no `-` after its
    hash or a `Compression:` it does not know on Nix 2.34, and a URL or key name that is no UTF-8 (the NIX-DEVIATION
    of `parse_nar_info`). Nix names a bad Base64 character as the ESC of its colour (the NIX-DEFECT of
    `decode_base64`), so pynixd's character is named the same way here.
    """
    if theirs.why == NOT_TEXT or (not MASTER_WORDS and "store path" in theirs.why):
        return "", ""
    if not CHECKS_THE_DASH and "hash part is not followed by a '-'" in ours.why:
        return "", ""
    if (not CHECKS_COMPRESSION and "invalid Compression" in ours.why) or ours.why.startswith("'utf-8' codec"):
        return "", ""
    if "Base64 string: '\x1b'" in theirs.why:
        return _BASE64_CHAR.sub("\\1\x1b", ours.why), theirs.why
    return ours.why, theirs.why


def compare(store: huggorm.Store, text: str) -> None:
    # 2.34's `canonPath` asserts a non-empty path: an empty `StorePath:` would end the test run.
    assume(not (EMPTY_PATH_ABORTS and _EMPTY_STORE_PATH.search(text)))
    ours, theirs = pynixd(text), nix(store, text)
    if (
        isinstance(ours, Refused)
        and isinstance(theirs, Accepted)
        and (_lane_reads_more(ours, theirs) or _deviates(ours, theirs))
    ):
        return
    assert ours == theirs
    if isinstance(ours, Refused) and isinstance(theirs, Refused):
        mine, other = _words(ours, theirs)
        assert mine == other


_FOUND_HEAD = f"StorePath: /nix/store/{'0' * 32}-x\n"
_FOUND_TAIL = f"NarHash: sha256:{'0' * 52}\nNarSize: 1\n"


@pytest.mark.parametrize(
    "text",
    [
        # Nix skips two bytes after the `:`, and the second is half of the `é`: the URL starts with `\xa9`.
        f"{_FOUND_HEAD}URL:é nar/0.nar\n{_FOUND_TAIL}",
        f"{_FOUND_HEAD}URL: nar/0.nar\nSig:é cache-1:{'A' * 86}==\n{_FOUND_TAIL}",
    ],
    ids=["url", "key-name"],
)
def test_a_found_nar_info_reads_the_same(store: huggorm.Store, text: str) -> None:
    """Texts the extended run found once huggorm read bytes that are no UTF-8 (nixidae/nixidae#1711)."""
    compare(store, text)


@STANDARD
@given(text=nar_infos)
def test_a_nar_info_reads_the_same_sample(store: huggorm.Store, text: str) -> None:
    compare(store, text)


@pytest.mark.extended
@EXTENDED
@given(text=nar_infos)
def test_a_nar_info_reads_the_same(store: huggorm.Store, text: str) -> None:
    compare(store, text)
