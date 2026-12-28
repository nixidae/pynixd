"""Large texts of a derivation are read and rewritten in pieces, with the result of the whole. nixidae/nixidae#2319."""

from __future__ import annotations

import json
import random
import tracemalloc
from typing import TYPE_CHECKING

import pytest

from pynixd.goals import resolution
from pynixd_store.builder import env as env_module
from pynixd_store.drv_parser import _Parser  # noqa: PLC2701 -- the string reader is the unit

if TYPE_CHECKING:
    from collections.abc import Callable

PLACEHOLDER = "/1rz4g4znpzjwh1xymhjpm42vipw92pr73vdgl6xs1hycac8kf2n9"
PARTS = ["a", " ", "é", "€", "\U0001f600", "\\\\", '\\"', "\\n", "\\/", "\\u0041", "\\ud83d\\ude00", "\\u00e9"]
"""JSON as a client may write it: each UTF-8 width, each kind of escape, an escaped surrogate pair."""


@pytest.mark.parametrize("piece", [1, 16, 17, 19, 23, 64])
def test_a_large_json_string_reads_as_the_whole(piece: int, monkeypatch: pytest.MonkeyPatch) -> None:
    rng = random.Random(piece)
    monkeypatch.setattr(env_module, "_PIECE", piece)
    for _ in range(200):
        body = "".join(rng.choices(PARTS, k=rng.randrange(60)))
        raw = f'{{"text":"{body}","n":[1,2.5,{{"k":true}}],"text2":"{body}x","é":null}}'
        assert env_module.parse_structured_attrs(raw) == json.loads(raw)


@pytest.mark.parametrize(
    ("body", "reason"),
    [
        ('"' + "x" * 40 + '\\ud83d"', "surrogate"),
        ('"' + "x" * 40 + '\\ude00"', "surrogate"),
        ('"' + "x" * 40 + '\\ud83d\\u0041"', "surrogate"),
        ("1" * 40, "the number"),
        ("[1e999, " + "1," * 40 + "1]", "the number"),
    ],
    ids=["high", "low", "high-then-letter", "integer", "float"],
)
def test_a_large_value_is_refused_as_a_small_one(body: str, reason: str, monkeypatch: pytest.MonkeyPatch) -> None:
    raw = f'{{"a":{body}}}'
    refusals: list[str] = []
    for piece in (16, len(raw)):
        monkeypatch.setattr(env_module, "_PIECE", piece)
        with pytest.raises(ValueError, match=reason) as refused:
            env_module.parse_structured_attrs(raw)
        refusals.append(str(refused.value))
    assert refusals[0] == refusals[1]


@pytest.mark.parametrize("raw", ['["' + "x" * 40 + '"]', '{"a":"' + "x" * 40, '{"a":NaN,"b":"' + "x" * 40 + '"}'])
def test_what_is_no_object_or_no_json_is_refused(raw: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(env_module, "_PIECE", 16)
    with pytest.raises(ValueError, match=r"."):
        env_module.parse_structured_attrs(raw)


@pytest.mark.parametrize("piece", [1, 2, 7, 53, 200])
def test_a_large_text_is_rewritten_as_the_whole(piece: int, monkeypatch: pytest.MonkeyPatch) -> None:
    """A piece may end inside a placeholder, and one placeholder may follow another at once."""
    rng = random.Random(piece)
    monkeypatch.setattr(resolution, "PIECE", piece)
    parts = ["x", "/", PLACEHOLDER, PLACEHOLDER[:30], "\U0001f600"]
    for _ in range(100):
        text = "".join(rng.choices(parts, k=rng.randrange(12)))
        for old, new in ((PLACEHOLDER, "/nix/store/x-out"), ("xx", "x"), ("x", "xx")):
            assert resolution._rewrite_strings(text, {old: new}) == text.replace(old, new)


_LARGE = "x" * (8 * 1024 * 1024)


@pytest.mark.parametrize(
    "read",
    [
        lambda: _Parser(f'"{_LARGE}"'.encode()).parse_string(),
        lambda: env_module._large_string(f'"{_LARGE}"'.encode()),
        lambda: resolution._rewrite_strings(_LARGE + PLACEHOLDER, {PLACEHOLDER: "y"}),
    ],
    ids=["parse", "json", "rewrite"],
)
def test_a_large_text_grows_in_place(read: Callable[[], str]) -> None:
    """A join holds the text twice, and copies it in one call that keeps the event loop waiting."""
    tracemalloc.start()
    try:
        text = read()
        _now, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert len(text) >= len(_LARGE)
    # The argument, encoded or put together, and the result: a join has a third.
    assert peak < 2.6 * len(_LARGE)
