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
from typing import TYPE_CHECKING, Any

import huggorm  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
import pytest
from huggorm.errors import (  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
    JSONError,
    NixError,
)
from hypothesis import example, given, strategies as st

from pynixd_store import build_trace
from pynixd_store.content_address import HASH_SIZES
from pynixd_store.utils import NIX32_CHARS, nix32_encode
from tests.client.parsers import (
    ANSI,
    EXTENDED,
    MASTER_WORDS,
    NOT_TEXT,
    STANDARD,
    Accepted,
    Refused,
    as_nix_words,
    base_skips_the_dash,
    mutated,
    reads_the_key_name,
    text_of,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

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


def _lane_reads_less[T](ours: Accepted[T] | Refused, theirs: Accepted[T] | Refused, text: str) -> bool:
    """Whether the two differ only by what this lane's Nix reads that pynixd does not, or the reverse: a base name
    with no `-` after its hash (Nix 2.34, the NIX-DEFECT of `check_base`), or a signature object (before 2.35)."""
    out_path = _out_path(text)
    if isinstance(ours, Refused) and isinstance(theirs, Accepted) and isinstance(out_path, str):
        return base_skips_the_dash(out_path)
    return not READS_SIGNATURE_OBJECTS and _signature_non_strings(text)


def _words(ours: Refused, theirs: Refused, text: str) -> tuple[str, str]:
    """Both refusals' words, as far as this lane compares them: not for what nlohmann refuses, nor for a base name
    on a Nix without master's words (`MASTER_WORDS`), nor beside a signature object on a Nix that refuses one at a
    field pynixd reads. `as_nix_words` holds the other differences."""
    if JSON in {ours.why, theirs.why} or theirs.why == NOT_TEXT:
        return "", ""
    if not READS_SIGNATURE_OBJECTS and _signature_non_strings(text):
        return "", ""
    if not MASTER_WORDS and "store path" in theirs.why:
        return "", ""
    out_path = _out_path(text)
    if isinstance(out_path, str) and base_skips_the_dash(out_path):
        # This lane's Nix reads the base name, so it refuses a later field.
        return "", ""
    return _by_value(as_nix_words(ours.why, theirs.why)), _by_value(theirs.why)


# A JSON number with an exponent, as a refusal prints the whole value.
#   matches: 2.2237759117457438e+25
#   rejects: 222377591
_EXPONENT = re.compile(r"\d(?:\.\d+)?e[+-]\d+")


def _by_value(words: str) -> str:
    """*words* with each such number as Python prints it. nlohmann's last digit can be another one of the same number:
    it prints 22237759117457435352104961 as `2.2237759117457438e+25`, and Python as `2.2237759117457437e+25`."""
    return _EXPONENT.sub(lambda found: repr(float(found[0])), words)


def compare(text: str) -> None:
    ours, theirs = pynixd(text), nix(text)
    if ours != theirs and _lane_reads_less(ours, theirs, text):
        return
    if isinstance(ours, Refused) and reads_the_key_name(ours.why):
        return
    assert ours == theirs
    if isinstance(ours, Refused) and isinstance(theirs, Refused):
        mine, other = _words(ours, theirs, text)
        assert mine == other


@STANDARD
@given(text=texts)
@example(text=json.dumps({"outPath": f"{'0' * 32}-x"}) + "\0junk")  # nlohmann ends the input at a NUL
@example(text='{"outPath": "\0"}')
@example(text=json.dumps({"outPath": f"{'0' * 32}-x", "signatures": [{"keyName": "", "sig": "AA=="}]}))
@example(text=json.dumps({"outPath": f"{'0' * 32}-x", "signatures": [{"keyName": "a b", "sig": "*"}]}))
def test_a_build_trace_value_reads_the_same_sample(text: str) -> None:
    compare(text)


@pytest.mark.extended
@EXTENDED
@given(text=texts)
def test_a_build_trace_value_reads_the_same(text: str) -> None:
    compare(text)


KEYS_BY_HASH = hasattr(huggorm, "parse_drv_output")
"""Whether this lane's Nix keys a realisation by a hash, and carries it on the daemon protocol as one JSON string:
2.34. From 2.35 the key is a derivation's store path, and the protocol carries the fields."""

by_hash = pytest.mark.skipif(not KEYS_BY_HASH, reason="the daemon protocol carries no realisation as JSON here")

FEATURES = "blake3-hashes"
"""What Nix needs to read a BLAKE3 key. pynixd reads one with no settings (nixidae/nixidae#1732)."""


@pytest.fixture(scope="module", autouse=True)
def _blake3() -> Iterator[None]:
    features = huggorm.get_setting("experimental-features")
    huggorm.set_setting("extra-experimental-features", FEATURES)
    try:
        yield
    finally:
        huggorm.set_setting("experimental-features", features)


@st.composite
def _hashes(draw: st.DrawFn) -> str:
    """A hash in each spelling `Hash::parseAnyPrefixed` reads, or near one."""
    algo = draw(st.sampled_from(["sha256", "sha1", "sha512", "md5", "blake3", "foo"]))
    digest = draw(st.binary(min_size=HASH_SIZES.get(algo, 32), max_size=HASH_SIZES.get(algo, 32)))
    match draw(st.sampled_from(["base16", "nix32", "base64", "sri", "bare", "short", "other"])):
        case "base16":
            return f"{algo}:{digest.hex()}"
        case "nix32":
            return f"{algo}:{nix32_encode(digest)}"
        case "base64":
            return f"{algo}:{base64.b64encode(digest).decode()}"
        case "sri":
            return f"{algo}-{base64.b64encode(digest).decode()}"
        case "bare":
            return digest.hex()
        case "short":
            return f"{algo}:{digest.hex()[:-2]}"
        case _:
            return draw(st.sampled_from(["", "sha256:", "sha256-", ":ab", "-ab"]))


_ids = st.one_of(
    st.builds(lambda h, n: f"{h}!{n}", _hashes(), st.sampled_from(["out", "dev", "", "a!b", "o u t", "../x"])),
    _hashes(),
    st.sampled_from([5, None, ["x"]]),
)


@st.composite
def _entries(draw: st.DrawFn) -> str:
    """The JSON of a 2.34 realisation, or of one edited at the level of its values."""
    doc: dict[str, Any] = {"id": draw(_ids), "outPath": draw(_out_paths)}
    if draw(st.booleans()):
        doc["signatures"] = draw(st.lists(_signatures, max_size=2))
    if draw(st.booleans()):
        doc["dependentRealisations"] = draw(st.sampled_from([{}, {"a": "b"}, 5, None]))
    match draw(st.sampled_from(["none", "none", "none", "drop_id", "drop_out", "trail"])):
        case "drop_id":
            del doc["id"]
        case "drop_out":
            del doc["outPath"]
        case "trail":
            return json.dumps(doc) + " x"
    return json.dumps(doc)


entry_texts = st.one_of(_entries(), mutated(_entries()))

type Entry = tuple[str, Parts]
"""The key as `DrvOutput::to_string` prints it, and the value's parts."""


def nix_entry(text: str) -> Accepted[Entry] | Refused:
    try:
        realisation = huggorm.parse_realisation(text)
    except JSONError:
        return Refused(JSON)
    except NixError as error:
        return Refused(text_of(error))
    signatures = (f"{s.key_name()}:{base64.b64encode(s.sig()).decode()}" for s in realisation.signatures())
    value = (realisation.out_path().to_string(), tuple(sorted(signatures)))
    return Accepted((realisation.id().to_string(), value))


def pynixd_entry(text: str) -> Accepted[Entry] | Refused:
    try:
        entry = build_trace.parse_build_trace_entry(text)
    except build_trace.JSONError:
        return Refused(JSON)
    except ValueError as error:
        return Refused(ANSI.sub("", str(error)))
    value = (entry.value.out_path.base(), tuple(sorted(entry.value.signatures)))
    return Accepted((entry.key.to_string(), value))


def compare_entry(text: str) -> None:
    ours, theirs = pynixd_entry(text), nix_entry(text)
    if ours != theirs and _lane_reads_less(ours, theirs, text):
        return
    if isinstance(ours, Refused) and reads_the_key_name(ours.why):
        return
    assert ours == theirs
    if isinstance(ours, Refused) and isinstance(theirs, Refused):
        mine, other = _words(ours, theirs, text)
        assert mine == other


@by_hash
@STANDARD
@given(text=entry_texts)
@example(text='{"id": 5, "outPath": 22237759117457435352104961}')
def test_a_realisation_reads_the_same_sample(text: str) -> None:
    compare_entry(text)


@by_hash
@pytest.mark.extended
@EXTENDED
@given(text=entry_texts)
def test_a_realisation_reads_the_same(text: str) -> None:
    compare_entry(text)
