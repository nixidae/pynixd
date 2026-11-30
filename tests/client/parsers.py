"""What the parser comparisons share: the verdicts, the generated text, and the run settings (nixidae/nixidae#1709).

Each format's test feeds one text to Nix's parser through huggorm and to pynixd's, and compares the verdicts. Both
accept and agree on the parts, or both refuse. Random text proves little, because both sides refuse it. So the text
starts from Nix's golden files and from generators that build a well-formed value, and then a mutation inserts,
deletes or replaces characters drawn from `TRICKY`.
"""

from __future__ import annotations

import os
import string
from dataclasses import dataclass, field
from pathlib import Path

from hypothesis import HealthCheck, settings, strategies as st
from hypothesis.database import DirectoryBasedExampleDatabase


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


def _database() -> DirectoryBasedExampleDatabase | None:
    # A shrunk failure outlives the guest only under `/artifacts`.
    logs = os.environ.get("PYNIXD_TEST_LOG_DIR")
    return None if logs is None else DirectoryBasedExampleDatabase(Path(logs) / "hypothesis-parsers")


# A parse takes microseconds, so even the standard set is large. Derandomised: the same texts every run.
STANDARD = settings(max_examples=2000, derandomize=True, database=None, deadline=None)
EXTENDED = settings(
    max_examples=100_000, database=_database(), deadline=None, suppress_health_check=[HealthCheck.too_slow]
)
