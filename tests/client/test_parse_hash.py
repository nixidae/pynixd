"""Hashes: pynixd's `parse_any` against Nix's `Hash::parseAny` (nixidae/nixidae#1709).

A hash reaches pynixd in a narinfo, on the wire and in a content address, and pynixd refuses a bad one in Nix's
words. So the comparison takes the verdict, the algorithm and the digest, and on a refusal the message too, without
its colours.
"""

from __future__ import annotations

import base64
import re

import huggorm  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
import pytest
from huggorm.errors import NixError  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
from hypothesis import given, strategies as st

from pynixd_store.content_address import HASH_SIZES, parse_any
from pynixd_store.utils import nix32_encode
from tests.client.parsers import EXTENDED, STANDARD, Accepted, Refused, mutated

type Parts = tuple[str, bytes]
"""The algorithm and the digest."""

ALGOS = ["md5", "sha1", "sha256", "sha512"]
"""Not BLAKE3: Nix reads it only with `blake3-hashes`, and pynixd without (`parse_hash_algo`)."""

_ANSI = re.compile(r"\x1b\[[0-9;]*m")


@st.composite
def _hashes(draw: st.DrawFn) -> str:
    algo = draw(st.sampled_from(ALGOS))
    digest = draw(st.binary(min_size=HASH_SIZES[algo], max_size=HASH_SIZES[algo]))
    b64 = base64.b64encode(digest).decode()
    text, sri = draw(st.sampled_from([(digest.hex(), False), (nix32_encode(digest), False), (b64, False), (b64, True)]))
    if sri:
        return f"{algo}-{text}"
    return draw(st.sampled_from(["", f"{algo}:", f"{draw(st.sampled_from(ALGOS))}:"])) + text


texts = mutated(_hashes())
algos = st.sampled_from([None, *ALGOS])


def message(text: str) -> str:
    return _ANSI.sub("", text)


def nix(text: str, algo: str | None) -> Accepted[Parts] | Refused:
    try:
        parsed = huggorm.parse_hash(text, None if algo is None else huggorm.HashAlgorithm(algo))
    except NixError as error:
        # `info.msg()`, not `str(error)`: that one ends at a NUL byte of the input (nixidae/nixidae#1712).
        return Refused(message(error.info.msg()))
    return Accepted((str(parsed.algorithm()), parsed.digest()))


def pynixd(text: str, algo: str | None) -> Accepted[Parts] | Refused:
    try:
        return Accepted(parse_any(text, algo))
    except ValueError as error:
        return Refused(message(str(error)))


def compare(text: str, algo: str | None) -> None:
    ours, theirs = pynixd(text, algo), nix(text, algo)
    assert ours == theirs
    if isinstance(ours, Refused) and isinstance(theirs, Refused):
        assert ours.why == theirs.why


@pytest.mark.parametrize("text", ["sha256:", "x", "foo-bar", "e" * 52, "sha1:" + "0" * 64, "md5-AAAA"])
def test_a_known_case_reads_the_same(text: str) -> None:
    compare(text, "sha256")


@STANDARD
@given(text=texts, algo=algos)
def test_a_hash_reads_the_same_sample(text: str, algo: str | None) -> None:
    compare(text, algo)


@pytest.mark.extended
@EXTENDED
@given(text=texts, algo=algos)
def test_a_hash_reads_the_same(text: str, algo: str | None) -> None:
    compare(text, algo)
