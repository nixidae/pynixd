"""A signature is a string in 2.34's `Realisation`, and a string or an object in 2.35's (nixidae/nixidae#1771)."""

from __future__ import annotations

import json

import pytest

from pynixd_store.build_trace import parse_build_trace_entry, parse_build_trace_value

OUT = "00000000000000000000000000000001-hello"
SIG_OBJECT = {"keyName": "cache.example", "sig": "AAAA"}


def test_a_2_34_realisation_refuses_a_signature_object_before_its_key() -> None:
    text = json.dumps({"id": "foo:0!out", "outPath": OUT, "signatures": [SIG_OBJECT]})
    with pytest.raises(ValueError, match=r"Expected JSON value to be of type .*string.* but it is of type .*object"):
        parse_build_trace_entry(text)


def test_a_2_35_value_reads_a_signature_object() -> None:
    value = parse_build_trace_value(json.dumps({"outPath": OUT, "signatures": [SIG_OBJECT]}))
    assert value.signatures == frozenset({"cache.example:AAAA"})
