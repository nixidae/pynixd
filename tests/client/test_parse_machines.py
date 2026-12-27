"""The `builders` setting: pynixd's `parse_config` against Nix's `Machine::parseConfig` (nixidae/nixidae#1709).

A client names its builders in this setting, and pynixd opens a store for each machine it reads. Both sides must accept
a value or both refuse it, and an accepted one must name the same machines with the same columns. A refusal of the
machine file compares in words. A refusal of a store URL compares by verdict, as in `test_parse_store_reference`.
"""

from __future__ import annotations

import re
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING, Any

import huggorm  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
import pytest
from huggorm.errors import NixError  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
from hypothesis import example, given, strategies as st

from pynixd.machines import parse_config
from pynixd.store_url import StoreURLError
from tests.client.parsers import ANSI, EXTENDED, STANDARD, Accepted, Refused, mutated, text_of

if TYPE_CHECKING:
    pass

type Row = tuple[Any, ...]
"""One machine: the store URL rendered by Nix, then each column, then the parameters of the complete reference."""

URL = "<URL>"
"""The refusal of a store URL, compared by verdict."""

SYSTEMS = ["x86_64-linux"]
KEY = "c3NoLWVkMjU1MTkgQUFBQQ=="
_COLUMNS = [
    ["host", "ssh://h", "ssh-ng://u@h:22", "local", "daemon", "auto", "/tmp/x", "?a=b", "h?x=1", "un%2", "ssh://[::1]"],
    ["x86_64-linux", "a,b", ",", "a,,b"],
    ["/key", "~/k"],
    ["1", "4", "+3", "-1", "0", "4294967296", "x", "1e3"],
    [
        "1",
        "2.5",
        "1.1",
        "0",
        "-1",
        "-0",
        "inf",
        "nan",
        ".5",
        "1e3",
        "x",
        "1.",
        "0x10",
        "1_0",
        "3.5e38",
        "1e-40",
        "1e-50",
    ],
    ["kvm", "kvm,big", ","],
    ["big"],
    [KEY, "!", "AAAA", "AA", "AAA=", "A", "AA=A", "A=A"],
]
_SPACES = [" ", "\t", "  ", "\r", "\x0b", "\x0c", "\x1c", "\u00a0", "\u2003"]
"""Nix splits columns at the first four alone (`tokenizeString`); the rest stay inside a column."""
_SEPARATORS = ["\n", ";", "\r\n", " ; ", "\n\n", "# c\n", "\x85", "\u2028"]
_EMPTY = Path(tempfile.gettempdir()) / "pynixd-builders-empty"
"""An empty file the test makes. Not `/dev/null`: one edit of a mutation makes it `/dev/full`, which never ends, and
Nix and pynixd both read it until memory runs out."""
_FILES = ["@/nonexistent/x", "@", "@ ", "@/", f"@{_EMPTY}", f"@{_EMPTY}/x"]
"""Each way `@` can fail to name a file: none there, no path, a directory, an empty file, a file as a directory."""


@pytest.fixture(autouse=True, scope="module")
def _empty_file() -> None:
    """It stays after the module: another worker may still read it, and its path is in the test ids."""
    _EMPTY.touch()


@st.composite
def _lines(draw: st.DrawFn) -> str:
    if draw(st.integers(0, 9)) == 0:
        return draw(st.sampled_from(_FILES))
    columns = [draw(st.sampled_from([*_COLUMNS[i], "-"])) for i in range(draw(st.integers(1, 8)))]
    line = columns[0]
    for column in columns[1:]:
        line += draw(st.sampled_from(_SPACES)) + column
    return draw(st.sampled_from(["", " ", "\t"])) + line + draw(st.sampled_from(["", " ", "# x", "\t"]))


@st.composite
def _configs(draw: st.DrawFn) -> str:
    lines = draw(st.lists(_lines(), min_size=1, max_size=3))
    config = lines[0]
    for line in lines[1:]:
        config += draw(st.sampled_from(_SEPARATORS)) + line
    return config


configs = st.one_of(_configs(), mutated(_configs()))

_URL_WORDS = re.compile(r"Cannot parse Nix store|invalid URI")
_BASE64_CHAR = re.compile(r"(Base64 string: ').", re.DOTALL)


def nix(config: str) -> Accepted[list[Row]] | Refused:
    try:
        machines = huggorm.parse_machines(SYSTEMS, config)
    except NixError as error:
        words = text_of(error)
        return Refused(URL if _URL_WORDS.match(words) else words)
    return Accepted(
        [
            (
                m.store_uri(),
                sorted(m.system_types()),
                m.ssh_key(),
                m.max_jobs(),
                repr(m.speed_factor()),
                sorted(m.supported_features()),
                sorted(m.mandatory_features()),
                m.ssh_public_host_key(),
                dict(m.complete_store_reference().params()),
            )
            for m in machines
        ]
    )


def pynixd(config: str) -> Accepted[list[Row]] | Refused:
    try:
        machines = parse_config(SYSTEMS, config)
    except StoreURLError:
        return Refused(URL)
    except ValueError as error:
        # The message, without the trace Nix keeps apart from it.
        return Refused(ANSI.sub("", str(error)).partition("\nwhile parsing")[0])
    # pynixd keeps the URL as the line gives it; Nix's own reader renders it, which `test_parse_store_reference` holds.
    return Accepted(
        [
            (
                huggorm.parse_store_reference(m.store_uri).render(),
                sorted(m.systems),
                m.ssh_key,
                m.max_jobs,
                repr(m.speed_factor),
                sorted(m.supported_features),
                sorted(m.mandatory_features),
                m.ssh_public_host_key,
                dict(m.params),
            )
            for m in machines
        ]
    )


def compare(config: str) -> None:
    ours, theirs = pynixd(config), nix(config)
    assert ours == theirs
    if isinstance(ours, Refused) and isinstance(theirs, Refused):
        # Nix names a bad Base64 character as the ESC of its colour, the NIX-DEFECT of `decode_base64`.
        mine = _BASE64_CHAR.sub("\\1\x1b", ours.why) if "Base64 string: '\x1b'" in theirs.why else ours.why
        assert mine == theirs.why


@STANDARD
@given(config=configs)
@example(config="host\x0bx86_64-linux")  # one column to Nix, two to `str.split`
@example(config="host - - x - - - !")  # column 4 refuses before column 8
@example(config="h?x=1 - - - -1")  # the URL refuses before the speed's sign
def test_a_builders_value_reads_the_same_sample(config: str) -> None:
    compare(config)


@pytest.mark.parametrize("config", _FILES)
def test_a_file_reads_the_same(config: str) -> None:
    compare(config)


@pytest.mark.extended
@EXTENDED
@given(config=configs)
def test_a_builders_value_reads_the_same(config: str) -> None:
    compare(config)
