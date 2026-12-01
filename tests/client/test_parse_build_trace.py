"""Build-trace files: pynixd's `parse_build_trace_value` against Nix's (nixidae/nixidae#1709).

A binary cache answers a realisation with one JSON file, and the cache is not trusted. Both sides must accept a text
or both refuse it, and an accepted one must name the same output path and signatures. A refusal compares in words
where Nix words it; what nlohmann refuses (`JSONError` on both sides) compares by verdict, since pynixd's JSON parser
is Python's and not nlohmann.
"""

from __future__ import annotations

import base64
import json
import re
import string
from typing import Any

import huggorm  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
import pytest
from huggorm.errors import (  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
    JSONError,
    NixError,
)
from hypothesis import given, strategies as st

from pynixd_store import build_trace
from pynixd_store.utils import NIX32_CHARS
from tests.client.parsers import (
    ANSI,
    EXTENDED,
    MASTER_WORDS,
    NOT_TEXT,
    STANDARD,
    Accepted,
    Refused,
    base_skips_the_dash,
    mutated,
    text_of,
)

type Parts = tuple[str, tuple[str, ...]]
"""The output path's base name, and each signature as `<key name>:<base64>`, sorted."""

JSON = "<JSON>"
"""The refusal of what nlohmann refuses, compared by verdict."""

_bases = st.builds(
    lambda h, n: f"{h}-{n}",
    st.text(alphabet=NIX32_CHARS, min_size=32, max_size=32),
    st.text(alphabet=string.ascii_letters + string.digits + "+-._?=", min_size=1, max_size=8),
)
_out_paths = st.one_of(
    _bases,
    _bases.map(lambda b: f"/nix/store/{b}"),
    _bases.map(lambda b: f"../../{b}"),
    st.sampled_from(["", "../../../etc/passwd", "/etc/passwd", "x", "a/b"]),
    st.integers(),
    st.none(),
)
_raw = st.binary(min_size=64, max_size=64).map(lambda raw: base64.b64encode(raw).decode())
_signatures = st.one_of(
    st.builds(lambda k, b64: f"{k}:{b64}", st.sampled_from(["k", "cache-1"]), _raw),
    st.builds(lambda k, b64: {"keyName": k, "sig": b64}, st.sampled_from(["k", ""]), _raw),
    st.sampled_from(["", "k", "k:", "k:!!", ":AAAA", 5, None, {"keyName": "k"}, {"sig": "AAAA"}]),
)


@st.composite
def _documents(draw: st.DrawFn) -> str:
    """The JSON of a build-trace value, or of one edited at the level of its values."""
    doc: dict[str, Any] = {"outPath": draw(_out_paths)}
    if draw(st.booleans()):
        doc["signatures"] = draw(st.one_of(st.lists(_signatures, max_size=3), st.sampled_from(["k:AAAA", None, {}])))
    match draw(
        st.sampled_from(["none", "none", "none", "drop", "rename", "extra", "array", "scalar", "twice", "trail"])
    ):
        case "drop":
            del doc["outPath"]
        case "rename":
            doc["out_path"] = doc.pop("outPath")
        case "extra":
            doc["id"] = "sha256:x!out"
            doc["dependentRealisations"] = {}
        case "array":
            return json.dumps([doc])
        case "scalar":
            return json.dumps(draw(st.sampled_from(["x", 1, None, True])))
        case "twice":
            return json.dumps(doc)[:-1] + ', "outPath": ' + json.dumps(draw(_out_paths)) + "}"
        case "trail":
            return json.dumps(doc) + draw(st.sampled_from([" ", "\n", " x", "{}"]))
    return json.dumps(doc)


texts = st.one_of(_documents(), mutated(_documents()))


def _reads_signature_objects() -> bool:
    try:
        huggorm.parse_build_trace_value(
            json.dumps({"outPath": f"{'0' * 32}-x", "signatures": [{"keyName": "k", "sig": "AA=="}]})
        )
    except NixError:
        return False
    return True


READS_SIGNATURE_OBJECTS = _reads_signature_objects()
"""Whether this lane's Nix reads a signature written as an object, as pynixd does. Nix 2.34 reads a string only
(`local-keys.cc:184` of 2.34)."""

_BASE64_CHAR = re.compile(r"(Base64 string: ').", re.DOTALL)


def nix(text: str) -> Accepted[Parts] | Refused:
    try:
        value = huggorm.parse_build_trace_value(text)
    except JSONError:
        return Refused(JSON)
    except NixError as error:
        return Refused(text_of(error))
    signatures = (f"{s.key_name()}:{base64.b64encode(s.sig()).decode()}" for s in value.signatures())
    return Accepted((value.out_path().to_string(), tuple(sorted(signatures))))


def pynixd(text: str) -> Accepted[Parts] | Refused:
    try:
        value = build_trace.parse_build_trace_value(text)
    except build_trace.JSONError:
        return Refused(JSON)
    except ValueError as error:
        return Refused(ANSI.sub("", str(error)))
    return Accepted((value.out_path.base(), tuple(sorted(value.signatures))))


def _out_path(text: str) -> object:
    try:
        doc = json.loads(text)
    except ValueError:
        return None
    return doc.get("outPath") if isinstance(doc, dict) else None


def _signature_non_strings(text: str) -> bool:
    """Whether a listed signature is something other than a string, which only a Nix from 2.35 reads first as an
    object."""
    try:
        doc = json.loads(text)
    except ValueError:
        return False
    listed = doc.get("signatures") if isinstance(doc, dict) else None
    return isinstance(listed, list) and any(not isinstance(item, str) for item in listed)


def _lane_reads_less(ours: Accepted[Parts] | Refused, theirs: Accepted[Parts] | Refused, text: str) -> bool:
    """Whether the two differ only by what this lane's Nix reads that pynixd does not, or the reverse: a base name
    with no `-` after its hash (Nix 2.34, the NIX-DEFECT of `check_base`), or a signature object (before 2.35)."""
    out_path = _out_path(text)
    if isinstance(ours, Refused) and isinstance(theirs, Accepted) and isinstance(out_path, str):
        return base_skips_the_dash(out_path)
    return not READS_SIGNATURE_OBJECTS and _signature_non_strings(text)


def _words(ours: Refused, theirs: Refused, text: str) -> tuple[str, str]:
    """Both refusals' words, as far as this lane compares them: not for what nlohmann refuses, nor for a base name
    on a Nix without master's words (`MASTER_WORDS`), nor beside a signature object on a Nix that refuses one at a
    field pynixd reads. Nix names a bad Base64 character as the ESC of its colour (the
    NIX-DEFECT of `decode_base64`), so pynixd's character is named the same way here."""
    if JSON in {ours.why, theirs.why} or theirs.why == NOT_TEXT:
        return "", ""
    if not READS_SIGNATURE_OBJECTS and _signature_non_strings(text):
        return "", ""
    if not MASTER_WORDS and "store path" in theirs.why:
        return "", ""
    if "Base64 string: '\x1b'" in theirs.why:
        return _BASE64_CHAR.sub("\\1\x1b", ours.why), theirs.why
    return ours.why, theirs.why


def compare(text: str) -> None:
    ours, theirs = pynixd(text), nix(text)
    if ours != theirs and _lane_reads_less(ours, theirs, text):
        return
    assert ours == theirs
    if isinstance(ours, Refused) and isinstance(theirs, Refused):
        mine, other = _words(ours, theirs, text)
        assert mine == other


@STANDARD
@given(text=texts)
def test_a_build_trace_value_reads_the_same_sample(text: str) -> None:
    compare(text)


@pytest.mark.extended
@EXTENDED
@given(text=texts)
def test_a_build_trace_value_reads_the_same(text: str) -> None:
    compare(text)
