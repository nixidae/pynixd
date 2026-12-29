"""pynixd's ATerm codec against Nix's golden derivations, `src/libstore-tests/derivation/external-formats.cc`.

The expected derivation comes from the JSON beside each `.drv`, so a parse and an unparse that share a mistake
still fail. nixidae/nixidae#1693.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

import pytest

from pynixd_store.drv_parser import MAX_NESTED_INPUTS, drv_bytes, drv_text, parse_drv
from pynixd_store.store_path import DrvOutput, StorePath
from tests._conftest.nix_golden import gtest_cases, nix_src, unit_test_data
from tests._conftest.nix_golden_derivation import comparable, load

if TYPE_CHECKING:
    from collections.abc import Callable

SOURCE = "libstore-tests/derivation/external-formats.cc"

ANSI = re.compile(r"\x1b\[[0-9;]*m")

NO_JSON = (
    "pynixd has no codec for Nix's derivation JSON: it reads and writes the ATerm alone, and the JSON is the "
    "expected value of the ATerm cases here"
)
UNIX_ONLY = (
    "pynixd serves a Unix store directory, which holds no character the ATerm escapes: it has no "
    "`supportWindowsStoreDir`"
)

NOT_PORTED: dict[str, str] = {
    "DerivationTest.BadJSON_inputDrvNotDerivation": NO_JSON,
    "DerivationTest.BadJSON_inputDrvNoOutputs": NO_JSON,
    "DerivationTest.BadJSON_basicInputsNotArray": NO_JSON,
    "MAKE_OUTPUT_JSON_TEST_P.DerivationOutputJsonTest": NO_JSON,
    "MAKE_OUTPUT_JSON_TEST_P.DynDerivationOutputJsonTest": NO_JSON,
    "MAKE_OUTPUT_JSON_TEST_P.CaDerivationOutputJsonTest": NO_JSON,
    "MAKE_OUTPUT_JSON_TEST_P.ImpureDerivationOutputJsonTest": NO_JSON,
    "WindowsStoreDirTest.unsupportedIsUnreadable": UNIX_ONLY,
    "WindowsStoreDirTest.escapeRejectedWhenUnsupported": UNIX_ONLY,
    "WindowsStoreDirTest.unixUnaffected": UNIX_ONLY,
}
"""Each case of the file with no port here, and why. `MAKE_TEST_P` ports `from_aterm` and `to_aterm`;
its `from_json` and `to_json` are `NO_JSON`."""

ROUND_TRIP = ["simple-derivation", "dyn-dep-derivation"]
"""The parameters of `MAKE_TEST_P` that pynixd parses and writes."""

DATA: dict[str, str | None] = {
    **{f"{stem}{suffix}": None for stem in ROUND_TRIP for suffix in (".drv", ".json")},
    "aterm-encoding.drv": None,
    "bad-input-drv-not-derivation.drv": None,
    "bad-ca-fixed-path.drv": None,
    "bad-old-version-dyn-deps.drv": None,
    "windows-store-dir.drv": UNIX_ONLY,
    "windows-store-dir.json": UNIX_ONLY,
    **{
        f"output-{name}.json": NO_JSON
        for name in ("inputAddressed", "caFixedFlat", "caFixedNAR", "deferred", "caFixedText", "caFloating", "impure")
    },
}
"""The files of `data/derivation` this file reads: `None` for a port, else the reason there is none."""

HAND_PORTED: set[str] = set()


def ports[F](*keys: str) -> Callable[[F], F]:
    def mark(test: F) -> F:
        HAND_PORTED.update(keys)
        return test

    return mark


def data(name: str) -> str:
    return (unit_test_data(SOURCE) / "derivation" / name).read_text(encoding="utf-8")


def refusal(text: str, name: str) -> str:
    with pytest.raises(ValueError) as refused:  # noqa: PT011 -- the message is the assertion
        parse_drv(text, name=name)
    return ANSI.sub("", str(refused.value))


def test_every_case_is_ported_or_has_a_reason() -> None:
    keys = {c.key for c in gtest_cases(SOURCE)}
    assert keys, "the scan found no case"
    assert sorted(keys - HAND_PORTED - NOT_PORTED.keys()) == []
    assert sorted((HAND_PORTED | NOT_PORTED.keys()) - keys) == [], "an entry names no case of the pinned Nix"
    assert sorted(HAND_PORTED & NOT_PORTED.keys()) == [], "a case is both ported and not"


@ports("MAKE_TEST_P.DerivationJsonAtermTest", "MAKE_TEST_P.DynDerivationJsonAtermTest")
@pytest.mark.parametrize("stem", ROUND_TRIP)
def test_pynixd_reads_the_aterm_of_nix(stem: str) -> None:
    """`from_aterm` (`external-formats.cc:218`)."""
    expected = load(unit_test_data(SOURCE) / "derivation" / f"{stem}.json")
    assert comparable(parse_drv(data(f"{stem}.drv"), name=stem)) == comparable(expected)


@pytest.mark.parametrize("stem", ROUND_TRIP)
def test_pynixd_writes_the_aterm_of_nix(stem: str) -> None:
    """`to_aterm` (`external-formats.cc:231`)."""
    expected = load(unit_test_data(SOURCE) / "derivation" / f"{stem}.json")
    assert expected.serialize() == data(f"{stem}.drv")


CXX_TOKEN = re.compile(
    r'(?P<comment>/\*.*?\*/|//[^\n]*)|R"(?P<delim>[^(\s]*)\((?P<raw>.*?)\)(?P=delim)"|"(?P<plain>(?:[^"\\]|\\.)*)"s?'
    r"|(?P<open>[{(\[])|(?P<close>[})\]])|(?P<comma>,)|(?P<other>[^\s])",
    re.DOTALL,
)
C_ESCAPE = re.compile(rb"\\(x[0-9a-fA-F]+|[0-7]{1,3}|.)", re.DOTALL)
C_SIMPLE = {b"n": b"\n", b"t": b"\t", b"r": b"\r", b'"': b'"', b"\\": b"\\", b"'": b"'", b"?": b"?"}


def c_bytes(body: str) -> bytes:
    """The bytes of a C++ string literal's *body*: `\\xff` is one byte, as the compiler makes it."""

    def one(escape: re.Match[bytes]) -> bytes:
        code = escape[1]
        if code[:1] == b"x":
            return bytes([int(code[1:], 16)])
        if code[:1].isdigit():
            return bytes([int(code, 8)])
        return C_SIMPLE[code]

    return C_ESCAPE.sub(one, body.encode())


def malformed_aterms() -> list[tuple[bytes, str, str]]:
    """`(aterm, msg, description)` of each `MalformedATermTestCase` in the pinned source, in order.

    An argument is the string literals in it: a raw string, a plain one, or the one a lambda returns.
    """
    text = (nix_src() / SOURCE).read_text(encoding="utf-8")
    result: list[tuple[bytes, str, str]] = []
    for start in (m.end() for m in re.finditer(r"MalformedATermTestCase\{", text)):
        args: list[bytes] = [b""]
        depth = 1
        for token in CXX_TOKEN.finditer(text, start):
            if token["open"]:
                depth += 1
            elif token["close"]:
                depth -= 1
                if depth == 0:
                    break
            elif token["comma"] and depth == 1:
                args.append(b"")
            elif token["raw"] is not None:
                args[-1] += token["raw"].encode()
            elif token["plain"] is not None:
                args[-1] += c_bytes(token["plain"])
        if args[-1] == b"":
            args.pop()  # a trailing comma
        aterm, msg, description = args
        result.append((aterm, msg.decode(), description.decode()))
    return result


MALFORMED = malformed_aterms()


def test_the_scan_finds_each_malformed_aterm() -> None:
    text = (nix_src() / SOURCE).read_text(encoding="utf-8")
    assert len(MALFORMED) == text.count("MalformedATermTestCase{") > 0
    assert len({description for *_, description in MALFORMED}) == len(MALFORMED)


@ports("MalformedATermTest.throwsFormatError")
@pytest.mark.parametrize(
    ("aterm", "msg"),
    [(aterm, msg) for aterm, msg, _description in MALFORMED],
    ids=[description for *_, description in MALFORMED],
)
def test_a_malformed_aterm_is_refused_in_nix_words(aterm: bytes, msg: str) -> None:
    """`MalformedATermTest` (`external-formats.cc:29`): the message holds Nix's, without colours."""
    assert msg in refusal(drv_text(aterm), "foo")


@ports("DerivationTest.BadATerm_inputDrvNotDerivation")
def test_an_input_derivation_that_is_no_drv_is_refused() -> None:
    """`StorePath::requireDerivation` (`path.cc:97`) names the base name."""
    assert refusal(data("bad-input-drv-not-derivation.drv"), "simple-derivation") == (
        "store path 'c015dhfh5l0lp6wxyvdn7bmwhbbr6hr9-dep2' is not a valid derivation path"
    )


@ports("RoundtripATermTest.everythingGoes")
def test_every_byte_reads_and_writes_as_nix_encodes_it() -> None:
    """`RoundtripATermTest.everythingGoes` (`external-formats.cc:177`): the derivation the test builds, read from and
    written to `aterm-encoding.drv`. The platform is written raw, so a byte the parser takes as an escape is a NUL in
    it; every other string holds each byte."""
    every = bytes(range(256))
    platform = bytes(0 if byte in b'\\\n\t\r"' else byte for byte in every)
    output_name = "+_-._?=abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ01234567890"
    output_path = f"/nix/store/j5v9jrrqr8yn981qi5x5dvcx075j29gm-foo-{output_name}"
    raw = (unit_test_data(SOURCE) / "derivation" / "aterm-encoding.drv").read_bytes()

    parsed = parse_drv(drv_text(raw), "foo")

    assert parsed.outputs == [DrvOutput(hash_algo="", hash_value="", output_name=output_name, path=output_path)]
    assert parsed.input_drvs == {}
    assert parsed.input_srcs == set()
    assert drv_bytes(parsed.platform) == platform
    assert drv_bytes(parsed.builder) == every
    assert [drv_bytes(a) for a in parsed.args] == [every, every]
    assert {drv_bytes(k): drv_bytes(v) for k, v in parsed.env.items()} == {
        every: every,
        output_name.encode(): output_path.encode(),
    }
    assert StorePath(output_path).base_name() == f"foo-{output_name}"
    assert drv_bytes(parsed.unparse()) == raw


@ports("DerivationTest.CAFixedPathMismatch")
def test_a_fixed_output_whose_path_disagrees_is_refused() -> None:
    assert refusal(data("bad-ca-fixed-path.drv"), "fixed") == (
        "derivation output 'out' has path '/nix/store/c015dhfh5l0lp6wxyvdn7bmwhbbr6hr9-fixed', "
        "which does not match its content address"
    )


@ports("DynDerivationTest.BadATerm_oldVersionDynDeps")
def test_a_dynamic_input_in_the_old_format_is_refused() -> None:
    assert refusal(data("bad-old-version-dyn-deps.drv"), "dyn-dep-derivation") == "expected '[' character"


def nested_inputs(depth: int) -> str:
    """`nestedDynDepsATerm` (`external-formats.cc:274`)."""
    node = '([],[("out",' * depth + '["out"]' + ")])" * depth
    dep = "/nix/store/g1w7hy3qg1w7hy3qg1w7hy3qg1w7hy3q-dep.drv"
    return f'DrvWithVersion("xp-dyn-drv",[],[("{dep}",{node})],[],"x86_64-linux","foo",[],[])'


@ports("DynDerivationTest.ATerm_nestedDynDeps")
@pytest.mark.parametrize("depth", [16, MAX_NESTED_INPUTS - 1])
def test_nested_dynamic_inputs_read_and_write(depth: int) -> None:
    assert parse_drv(nested_inputs(depth)).unparse() == nested_inputs(depth)


@ports("DynDerivationTest.BadATerm_deeplyNestedDynDeps")
@pytest.mark.parametrize("depth", [MAX_NESTED_INPUTS, 100_000])
def test_inputs_nested_too_deep_are_refused(depth: int) -> None:
    """The NIX-DEFECT at `MAX_NESTED_INPUTS`: no `RecursionError`, which no caller expects."""
    with pytest.raises(ValueError, match=r"nested more than .*256.* levels deep"):
        parse_drv(nested_inputs(depth))
