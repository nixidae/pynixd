"""What the parser comparisons share: the verdicts, the generated text, and the run settings (nixidae/nixidae#1709).

Each format's test feeds one text to Nix's parser through huggorm and to pynixd's, and compares the verdicts. Both
accept and agree on the parts, or both refuse. Random text proves little, because both sides refuse it. So the text
starts from Nix's golden files and from generators that build a well-formed value, and then a mutation inserts,
deletes or replaces characters drawn from `TRICKY`.
"""

from __future__ import annotations

import json
import os
import re
import string
import struct
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

import huggorm  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
import pytest
from huggorm.errors import NixError  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
from hypothesis import HealthCheck, settings, strategies as st
from hypothesis.database import DirectoryBasedExampleDatabase

from nix_daemon_protocol.io import BytesReader
from nix_daemon_protocol.store_path import HASH_LEN, StorePath, canon_path, check_base

if TYPE_CHECKING:
    from collections.abc import Callable

STORE = "/nix/store"
JSON_NUL = "cannot process __json attribute: a NUL byte"
"""The NIX-DEFECT of `read_structured_attrs`: pynixd refuses a NUL in `__json`, and Nix may read what comes before it."""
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
    raw = enc(base)
    return not CHECKS_THE_DASH and len(raw) > HASH_LEN and raw[HASH_LEN : HASH_LEN + 1] != b"-"


def skips_the_dash(path: str) -> bool:
    """Whether this lane's Nix reads the base name of *path* only because it skips the `-` after the hash."""
    return base_skips_the_dash(path.rstrip("/").rpartition("/")[2])


_VERSION = re.match(r"(\d+)\.(\d+)", huggorm.nix_version())
EMPTY_PATH_ABORTS = _VERSION is not None and (int(_VERSION[1]), int(_VERSION[2])) < (2, 35)
"""Whether this lane's `canonPath` asserts a non-empty path (Nix 2.34, `file-system.cc:99`), so an empty store path
ends the process instead of raising. Not probed: the probe would end the test run."""


every_lane = pytest.mark.parametrize("run", ["standard", pytest.param("extended", marks=pytest.mark.extended)])
"""A lane runs the extended set alone, and the standard run has the default lane alone: a known case runs in both."""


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


TOO_BIG = range(1 << 24, 1 << 64)
"""A string length the test never hands Nix. Nix 2.34, 2.35 and Determinate allocate the length before they read
the bytes (`readString`); master grows the string with the data instead (NixOS/nix#16398). Below 2^48 the allocation
succeeds on this host's overcommit and takes the memory. Above it, 2.34 and 2.35 raise `std::length_error` or
`std::bad_alloc`, and Determinate ends the process: "error: ran out of memory", exit 12, from 2^48 on (measured
2026-12-01). `Lengths` finds such a length before Nix reads; `Give` stops one below 2^48 that pynixd did not reach,
because it cannot tell a length from a number there."""

TAKES_MEMORY = range(1 << 24, 1 << 48)


def frame(token: bytes | int) -> bytes:
    if isinstance(token, int):
        return struct.pack("<Q", token)
    return struct.pack("<Q", len(token)) + token + b"\0" * (-len(token) % 8)


def enc(text: str) -> bytes:
    return text.encode(errors="surrogateescape")


class _Silent:
    """A :class:`~nix_daemon_protocol.logging.ProtocolLogger` that drops what it gets."""

    def exception(self, event: str, /, **fields: object) -> None:
        pass


SILENT = _Silent()
"""For the `ReadContext` of a drawn case. Most cases are refused, and the default logger renders each refusal's
traceback, which costs more than both reads together (nixidae/nixidae#1741)."""


class Give(huggorm.Source):  # type: ignore[misc]  # the type gate has no huggorm; see default.nix
    """The bytes of a case, to Nix's reader. A number in `TAKES_MEMORY` ends them and marks the case."""

    def __init__(self, data: bytes) -> None:
        super().__init__()
        self.data = data
        self.too_big = False

    def read(self, n: int) -> bytes:
        out: bytes = self.data[:n]
        if n == 8 and len(out) == 8 and struct.unpack("<Q", out)[0] in TAKES_MEMORY:
            self.too_big = True
            self.data = b""
            return b""
        self.data = self.data[n:]
        return out


class Lengths(BytesReader):
    """pynixd's reader, noting the longest string length it meets. pynixd reads in Nix's order, so a case whose
    length is in `TOO_BIG` never reaches Nix: `Give` cannot tell a length from a number, both 8 bytes."""

    longest = 0

    async def read_bytes(self, limit: int | None = None) -> bytes:
        head = self.remaining()[:8]
        if len(head) == 8:
            self.longest = max(self.longest, struct.unpack("<Q", head)[0])
        return await super().read_bytes(limit)


def _reads_canonical_wire_paths() -> bool:
    try:
        huggorm.Store("dummy://").read_store_path_wire(Give(frame(enc(f"{STORE}//{'a' * 32}-x"))), (1 << 8) | 38, [])
    except NixError:
        return True
    return False


CANONICAL_WIRE_PATHS = _reads_canonical_wire_paths()
"""Whether this lane's Nix reads a store path off the wire as master does, and as pynixd does on every lane:
`parseStorePathCanonical`, after a string capped at `maxCanonicalStorePathLen` (`common-protocol.cc:30`, Nix 2.37).
Before, `parseStorePath` cleaned a spelling such as `/nix/store//x` with `canonPath`, and the string had any length."""


def _wire_verdict(read: Callable[[], StorePath]) -> tuple[str, str]:
    try:
        return ("accepted", read().name)
    except ValueError as error:
        return ("refused", ANSI.sub("", str(error)))


def canonical_only_refuses(path: str) -> bool:
    """Whether pynixd's wire reader refuses *path* where `parseStorePath` reads it, or refuses it in other words."""
    lenient = _wire_verdict(lambda: StorePath.in_store(path, STORE))
    if len(enc(path)) > StorePath.max_wire_length():
        return True
    return lenient != _wire_verdict(lambda: StorePath.canonical_in_store(path, STORE))


def master_only_wire_refusal(error: BaseException) -> bool:
    """Whether *error*, pynixd's refusal, is of a store path read off the wire where this lane reads it otherwise.

    True only off a `CANONICAL_WIRE_PATHS` lane: a string past the cap (`check_length`), or a spelling
    `canonical_only_refuses`. Such a lane's Nix reads on past where pynixd stopped, so it is not asked.
    """
    if CANONICAL_WIRE_PATHS:
        return False
    trace = error.__traceback__
    while trace is not None:
        frame_ = trace.tb_frame
        if frame_.f_code.co_name == "check_length":
            return True
        if frame_.f_code.co_name == "canonical_in_store":
            return canonical_only_refuses(frame_.f_locals["path"])
        trace = trace.tb_next
    return False


NO_DASH = "can't name a store path because the hash part is not followed by a '-'"
_BASE_NAME = re.compile(r"store path basename|illegal base-32 character|can't name a store path|too short to be")


def _build_trace_refusal(signature: str) -> str:
    """What this lane's Nix says to a build-trace entry with *signature*, and nothing when it reads it."""
    try:
        huggorm.parse_build_trace_value(json.dumps({"outPath": f"{'0' * 32}-x", "signatures": [signature]}))
    except NixError as error:
        return text_of(error)
    return ""


CHECKS_KEY_NAMES = _build_trace_refusal("a b:AA==") != ""
"""Whether this lane's Nix refuses a key name with a space or a control character, as pynixd does. Nix up to 2.36
takes any name (the NIX-DEFECT of `check_key_name`)."""


def reads_the_key_name(ours: str) -> bool:
    """Whether pynixd stopped, with *ours*, at a key name that this lane's Nix reads. That Nix accepts the value or
    refuses a later part, so the two verdicts say nothing about each other."""
    return not CHECKS_KEY_NAMES and ours.startswith("invalid key name")


def _names_a_path_as_spelled() -> bool:
    try:
        huggorm.Store("dummy://").parse_store_path("x")
    except NixError as error:
        return "is not in the Nix store" in text_of(error)
    raise AssertionError("Nix accepted the store path 'x'")


NAMES_A_PATH_AS_SPELLED = _names_a_path_as_spelled()
"""Whether this lane's Nix names a path outside the store as the client spelled it, a relative one too: Determinate."""

# What `parse_colon_base64` says of a signature with no usable key name or data.
#   matches: signature with key name 'k' has no base64-encoded data after the ':'
#   rejects: key has an empty key name
_SIGNATURE_FAULT = re.compile(
    r"signature (?:is missing a key name|has an empty key name|with key name '.*' has ).*", re.DOTALL
)
_BASE64_CHAR = re.compile(r"(Base64 string: ').", re.DOTALL)
_NOT_IN_STORE = re.compile(r'path "(.*)" is not in the Nix store', re.DOTALL)


def _refuses_a_signature(ours: str) -> bool:
    return _SIGNATURE_FAULT.fullmatch(ours) is not None or ours.startswith(
        ("invalid key name", "invalid character in Base64 string")
    )


def as_nix_words(ours: str, theirs: str) -> str:
    """*ours* as this lane's Nix words it. The NIX-DEFECT of `decode_base64` (Lillecarl/nix#441): Nix names the
    colour code's first byte, and not the character it refuses.

    `NAMES_A_PATH_AS_SPELLED`: every other lane names what `canonPath` makes of the path, or says that it is not
    absolute, as pynixd does. So the words are equal when they are pynixd's about the path that lane names.

    Nix up to 2.36 has one sentence for each fault of a signature that master, and pynixd, name apart."""
    if theirs == "signature is corrupt" and _SIGNATURE_FAULT.fullmatch(ours):
        return theirs
    if theirs in {"EOF", "string is too long", "non-zero padding"} and CHECKS_KEY_NAMES and _refuses_a_signature(ours):
        # Master reads each signature off the wire before it looks at the first one, and one of them cannot be read.
        # pynixd names the bad one that came before it.
        return theirs
    named = _NOT_IN_STORE.fullmatch(theirs) if NAMES_A_PATH_AS_SPELLED else None
    if named is not None and ("refused", ours) == _wire_verdict(lambda: StorePath.in_store(named[1], STORE)):
        return theirs
    return _BASE64_CHAR.sub("\\1\x1b", ours) if "Base64 string: '\x1b'" in theirs else ours


def words_compare(theirs: str) -> bool:
    """Whether Nix's words for this refusal are the ones pynixd must match on this lane."""
    if theirs == NOT_TEXT:
        return False
    return MASTER_WORDS or not _BASE_NAME.search(theirs)
