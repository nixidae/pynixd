"""Store paths: pynixd's `StorePath` against Nix's `StorePath` and `parseStorePath` (nixidae/nixidae#1709).

`check_base` is `StorePath::StorePath(baseName)`, which huggorm binds as the `StorePath` constructor. `in_store` is
`StoreDirConfig::parseStorePath`, which huggorm binds on a store: a `dummy://` one, in `/nix/store`. Both sides must
accept or refuse, agree on the base name, and refuse in the same words, without colours. pynixd follows Nix
master's words for a base name (`MASTER_WORDS`).
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

import huggorm  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
import pytest
from huggorm.errors import NixError  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
from hypothesis import given, strategies as st

from nix_daemon_protocol.store_path import NIX32_CHARS, StorePath, canon_path, check_base
from tests.client.parsers import EXTENDED, STANDARD, Accepted, Refused, mutated

if TYPE_CHECKING:
    from collections.abc import Callable

STORE = "/nix/store"
_ANSI = re.compile(r"\x1b\[[0-9;]*m")

_hashes = st.text(alphabet=sorted(NIX32_CHARS), min_size=32, max_size=32)
_names = st.one_of(
    st.sampled_from(["hello-2.12", "foo.drv", "a+b_c?d=e", ".", "..", ".-x", "..-x", "x" * 211, "x" * 212]),
    st.text(alphabet="abcXYZ019+-._?=", min_size=1, max_size=12),
)
bases = mutated(st.builds(lambda h, n: f"{h}-{n}", _hashes, _names))
paths = mutated(
    st.builds(
        lambda spelling, base: spelling.format(base),
        st.sampled_from(["/nix/store/{}", "/nix/store//{}/", "/nix/./store/{}", "/nix/store/x/../{}", "/nix/{}"]),
        bases,
    )
)


NOT_TEXT = "<not UTF-8>"
"""Nix names an illegal non-ASCII character by its first byte, so its message is no text; pynixd names the whole
character (`check_name`). Such a refusal is compared by verdict alone."""


def text_of(error: NixError) -> str:
    # `info.msg_bytes()`, not `str(error)`: that one ends at a NUL byte of the input (nixidae/nixidae#1712).
    try:
        return _ANSI.sub("", error.info.msg_bytes().decode())
    except UnicodeDecodeError:
        return NOT_TEXT


def _has_master_words() -> bool:
    try:
        huggorm.StorePath("e" * 33)
    except NixError as error:
        return "basename" in text_of(error)
    raise AssertionError("Nix accepted a base name of 'e'")


MASTER_WORDS = _has_master_words()
"""Whether this lane's Nix checks a base name in master's order and words (NixOS/nix#16580), as pynixd does. On an
older Nix, a refusal of the base name is compared by verdict alone."""


def ours(read: Callable[[], str]) -> Accepted[str] | Refused:
    try:
        return Accepted(read())
    except ValueError as error:
        return Refused(_ANSI.sub("", str(error)))


def theirs(read: Callable[[], object]) -> Accepted[str] | Refused:
    try:
        return Accepted(str(read()).removeprefix(f"{STORE}/"))
    except NixError as error:
        return Refused(text_of(error))


def same(a: Accepted[str] | Refused, b: Accepted[str] | Refused, *, words: bool = True) -> None:
    assert a == b
    if words and isinstance(a, Refused) and isinstance(b, Refused) and NOT_TEXT not in {a.why, b.why}:
        assert a.why == b.why


def _base(base: str) -> str:
    check_base(base)
    return base


def compare_base(base: str) -> None:
    same(ours(lambda: _base(base)), theirs(lambda: huggorm.StorePath(base)), words=MASTER_WORDS)


@pytest.fixture(scope="module")
def store() -> Callable[[str], object]:
    """`parse_store_path` of one `dummy://` store, through huggorm's sync surface."""
    parse: Callable[[str], object] = huggorm.Store("dummy://").parse_store_path
    return parse


def compare_path(parse: Callable[[str], object], path: str) -> None:
    try:
        in_store = canon_path(path).rpartition("/")[0] == STORE
    except ValueError:
        in_store = False
    words = MASTER_WORDS or not in_store
    same(ours(lambda: StorePath.in_store(path, STORE).name), theirs(lambda: parse(path)), words=words)


@STANDARD
@given(base=bases)
def test_a_base_name_reads_the_same_sample(base: str) -> None:
    compare_base(base)


@pytest.mark.extended
@EXTENDED
@given(base=bases)
def test_a_base_name_reads_the_same(base: str) -> None:
    compare_base(base)


@STANDARD
@given(path=paths)
def test_a_store_path_reads_the_same_sample(store: Callable[[str], object], path: str) -> None:
    compare_path(store, path)


@pytest.mark.extended
@EXTENDED
@given(path=paths)
def test_a_store_path_reads_the_same(store: Callable[[str], object], path: str) -> None:
    compare_path(store, path)
