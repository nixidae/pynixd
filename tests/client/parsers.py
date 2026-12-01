"""What the parser comparisons share: the verdicts, the generated text, and the run settings (nixidae/nixidae#1709).

Each format's test feeds one text to Nix's parser through huggorm and to pynixd's, and compares the verdicts. Both
accept and agree on the parts, or both refuse. Random text proves little, because both sides refuse it. So the text
starts from Nix's golden files and from generators that build a well-formed value, and then a mutation inserts,
deletes or replaces characters drawn from `TRICKY`.
"""

from __future__ import annotations

import os
import re
import string
from dataclasses import dataclass, field
from pathlib import Path

import huggorm  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
from huggorm.errors import NixError  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
from hypothesis import HealthCheck, settings, strategies as st
from hypothesis.database import DirectoryBasedExampleDatabase

from nix_daemon_protocol.store_path import HASH_LEN, canon_path, check_base

STORE = "/nix/store"
ANSI = re.compile(r"\x1b\[[0-9;]*m")


@dataclass(frozen=True, slots=True)
class Accepted[T]:
    """The parser read the text as *parts*."""

    parts: T


@dataclass(frozen=True, slots=True)
class Refused:
    """The parser refused the text, and *why*. The message is not compared: a format's test says why, where it does
    compare."""

    why: str = field(default="", compare=False)


TRICKY = string.printable + "\x00\x7fé円"
"""Characters a parser has a rule for: every printable ASCII character, the whitespace, NUL, DEL and non-ASCII."""

_pieces = st.sampled_from([*TRICKY, "%41", "%2F", "%zz", "%4", "%%"])
"""What a mutation inserts: a character, a good escape, an escaped slash, or a bad escape."""


@st.composite
def mutated(draw: st.DrawFn, base: st.SearchStrategy[str]) -> str:
    """A text from *base* with up to three edits: an insertion, a deletion or a replacement at a drawn position."""
    text = draw(base)
    for _ in range(draw(st.integers(0, 3))):
        at = draw(st.integers(0, len(text)))
        edit = draw(st.sampled_from(("insert", "delete", "replace")))
        piece = "" if edit == "delete" else draw(_pieces)
        text = text[:at] + piece + text[at + (edit != "insert") :]
    return text


NOT_TEXT = "<not UTF-8>"
"""Nix names an illegal non-ASCII character by its first byte, so its message is no text; pynixd names the whole
character (`check_name`). Such a refusal is compared by verdict alone."""


def text_of(error: NixError) -> str:
    # `info.msg_bytes()`, not `str(error)`: that one ends at a NUL byte of the input (nixidae/nixidae#1712).
    try:
        return ANSI.sub("", error.info.msg_bytes().decode())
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


def base_words_compare(path: str) -> bool:
    """Whether a refusal of *path* compares in words on this lane: always with `MASTER_WORDS`, else unless the
    refusal is of a base name in the store."""
    if MASTER_WORDS:
        return True
    try:
        parent, _, base = canon_path(path).rpartition("/")
    except ValueError:
        return True
    if parent != STORE:
        return True
    try:
        check_base(base)
    except ValueError:
        return False
    return True


def _checks_the_dash() -> bool:
    try:
        huggorm.StorePath("0" * 33 + "-x")
    except NixError:
        return True
    return False


CHECKS_THE_DASH = _checks_the_dash()
"""Whether this lane's Nix refuses a base name with no `-` after the hash, as pynixd does. Nix 2.34 does not (the
NIX-DEFECT of `check_base`)."""


def base_skips_the_dash(base: str) -> bool:
    """Whether this lane's Nix reads the base name *base* only because it skips the `-` after the hash.

    *base* is taken whole: `<hash>/-x` is a base name with `/` where the `-` belongs."""
    raw = base.encode()
    return not CHECKS_THE_DASH and len(raw) > HASH_LEN and raw[HASH_LEN : HASH_LEN + 1] != b"-"


def skips_the_dash(path: str) -> bool:
    """Whether this lane's Nix reads the base name of *path* only because it skips the `-` after the hash."""
    return base_skips_the_dash(path.rstrip("/").rpartition("/")[2])


_VERSION = re.match(r"(\d+)\.(\d+)", huggorm.nix_version())
EMPTY_PATH_ABORTS = _VERSION is not None and (int(_VERSION[1]), int(_VERSION[2])) < (2, 35)
"""Whether this lane's `canonPath` asserts a non-empty path (Nix 2.34, `file-system.cc:99`), so an empty store path
ends the process instead of raising. Not probed: the probe would end the test run."""


def _database() -> DirectoryBasedExampleDatabase | None:
    # A shrunk failure outlives the guest only under `/artifacts`.
    logs = os.environ.get("PYNIXD_TEST_LOG_DIR")
    return None if logs is None else DirectoryBasedExampleDatabase(Path(logs) / "hypothesis-parsers")


# A parse takes microseconds, so even the standard set is large. Derandomised: the same texts every run.
STANDARD = settings(max_examples=2000, derandomize=True, database=None, deadline=None)
# Sized to the client phase's 2400 s timeout, with every parser test in one guest. At 100 000 examples on the git
# lane (2026-11-30): derivations 6 min, derived paths 21 min, hashes 8 min, base names past 15 min.
EXTENDED = settings(
    max_examples=20_000, database=_database(), deadline=None, suppress_health_check=[HealthCheck.too_slow]
)
