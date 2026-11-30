"""Content addresses: pynixd's `ContentAddress.parse` against Nix's `ContentAddress::parse` (nixidae/nixidae#1709).

A content address reaches pynixd in a narinfo, on the wire and in the `ValidPaths` table. Both sides render an
accepted address again, so the comparison covers the method, the algorithm and the digest. On a refusal the message
must match too, without its colours.
"""

from __future__ import annotations

import base64
from typing import TYPE_CHECKING

import huggorm  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
import pytest
from huggorm.errors import NixError  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
from hypothesis import given, strategies as st

from pynixd_store.content_address import HASH_SIZES, ContentAddress
from pynixd_store.utils import nix32_encode
from tests.client.parsers import ANSI, EXTENDED, STANDARD, Accepted, Refused, mutated, text_of

if TYPE_CHECKING:
    from collections.abc import Iterator

FEATURES = "git-hashing blake3-hashes"
"""What Nix needs to read `fixed:git:` and `blake3`. pynixd's parser takes no settings and reads both."""

_algos = st.sampled_from([*HASH_SIZES, "sha", "SHA256", ""])
_methods = st.sampled_from(["text:", "fixed:", "fixed:r:", "fixed:git:", "fixed:text:", "nar:", "r:", ":", ""])


@st.composite
def _addresses(draw: st.DrawFn) -> str:
    """A method, an algorithm, and a digest of the size of that algorithm or another, in some encoding."""
    algo = draw(_algos)
    size = HASH_SIZES.get(algo) or HASH_SIZES[draw(st.sampled_from(list(HASH_SIZES)))]
    digest = draw(st.binary(min_size=size, max_size=size))
    b64 = base64.b64encode(digest).decode()
    encoded = draw(st.sampled_from([digest.hex(), nix32_encode(digest), b64, f"{algo}-{b64}", f"{algo}:{b64}"]))
    return f"{draw(_methods)}{algo}:{encoded}"


@st.composite
def _well_formed(draw: st.DrawFn) -> str:
    algo = draw(st.sampled_from(list(HASH_SIZES)))
    digest = draw(st.binary(min_size=HASH_SIZES[algo], max_size=HASH_SIZES[algo]))
    encoded = draw(st.sampled_from([digest.hex(), nix32_encode(digest), base64.b64encode(digest).decode()]))
    return f"{draw(st.sampled_from(['text:', 'fixed:', 'fixed:r:', 'fixed:git:']))}{algo}:{encoded}"


# The well-formed arm keeps accepted texts common: mutated alone, 82 of 2000 were (2026-11-30).
addresses = st.one_of(_well_formed(), mutated(st.one_of(_well_formed(), _addresses())))


@pytest.fixture(scope="module", autouse=True)
def _features() -> Iterator[None]:
    features = huggorm.get_setting("experimental-features")
    huggorm.set_setting("extra-experimental-features", FEATURES)
    try:
        yield
    finally:
        huggorm.set_setting("experimental-features", features)


def nix(text: str) -> Accepted[str] | Refused:
    try:
        return Accepted(huggorm.parse_content_address(text).render())
    except NixError as error:
        return Refused(text_of(error))


def pynixd(text: str) -> Accepted[str] | Refused:
    try:
        return Accepted(ContentAddress.parse(text).render())
    except ValueError as error:
        return Refused(ANSI.sub("", str(error)))


def compare(text: str) -> None:
    ours, theirs = pynixd(text), nix(text)
    assert ours == theirs
    if isinstance(ours, Refused) and isinstance(theirs, Refused):
        assert ours.why == theirs.why


@pytest.mark.parametrize(
    "text",
    [
        "fixed:r:sha256:1lr187v6dck1rjh2j6svpikcfz53wyl3qrlcbb405zlh13x0khhh",
        "text:sha256:" + "0" * 64,
        "fixed:git:sha1:" + "0" * 40,
        "fixed:blake3:" + "0" * 64,
        "fixed:sha256",
        "nar:sha256:x",
        "fixed:r:sha256:sha256-" + "A" * 43 + "=",
    ],
)
def test_a_known_case_reads_the_same(text: str) -> None:
    compare(text)


@STANDARD
@given(text=addresses)
def test_a_content_address_reads_the_same_sample(text: str) -> None:
    compare(text)


@pytest.mark.extended
@EXTENDED
@given(text=addresses)
def test_a_content_address_reads_the_same(text: str) -> None:
    compare(text)
