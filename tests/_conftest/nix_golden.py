"""The cases of Nix's C++ unit tests, read from the Nix source the tests pin (nixidae/nixidae#1693).

`NIX_UNIT_TESTS` names that source's `src` directory: `nixVersions.git`, set by the dev shell, the
guest and the pytest derivation. A run without it fails rather than skips, so a runner that loses
the variable cannot pass with the port switched off.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable

CASE_MACRO = re.compile(
    r"^(?P<macro>(?:VERSIONED_(?:READ_|WRITE_)?)?CHARACTERIZATION_TEST(?:_NO_JSON)?|TEST_F|TEST)\(",
    re.MULTILINE,
)
DEFAULT_VERSION = re.compile(r"defaultVersion = \{\s*\.number =\s*\{\s*\.major = (\d+),\s*\.minor = (\d+),")
MAJOR = re.compile(r"\.major = (\d+)")
MINOR = re.compile(r"\.minor = (\d+)")
FEATURES = re.compile(r"\.features = \{([^}]*)\}")


@dataclass(frozen=True, slots=True)
class Case:
    """One test of a Nix unit-test file. A characterization macro is one case for all the tests it expands to."""

    source: str
    """The file, relative to `src`: `libstore-tests/worker-protocol.cc`."""
    name: str
    line: int
    stem: str | None = None
    """The golden file's name without `.bin` or `.json`; `None` for a plain `TEST_F`."""
    version: int = 0
    """`(major << 8) | minor`, as `GET_PROTOCOL_MAJOR` reads it; 0 for a protocol with no version."""
    features: frozenset[str] = frozenset()
    reads: bool = False
    writes: bool = False


def nix_src() -> Path:
    """The `src` directory of the Nix whose unit tests pynixd ports."""
    try:
        src = Path(os.environ["NIX_UNIT_TESTS"])
    except KeyError:
        raise RuntimeError("NIX_UNIT_TESTS is unset: run in the dev shell or the guest") from None
    if not (src / "libstore-tests").is_dir():
        raise RuntimeError(f"NIX_UNIT_TESTS={src} holds no libstore-tests")
    return src


def golden(source: str, stem: str, suffix: str) -> Path:
    """The golden file of *stem* beside the data directory *source* reads: `<dir>/data/<protocol>/<stem><suffix>`."""
    src = nix_src()
    test_dir = Path(source).parent
    protocol = Path(source).stem
    return src / test_dir / "data" / protocol / f"{stem}{suffix}"


def unit_test_data(source: str) -> Path:
    """`getUnitTestData()` of the suite that holds *source*: `libstore-tests/data`."""
    return nix_src() / Path(source).parts[0] / "data"


def arguments(text: str, start: int) -> tuple[list[str], int]:
    """The top-level arguments of the call whose `(` is at *start*, and the index after its `)`."""
    depth, quote, escaped = 0, "", False
    pieces: list[str] = []
    piece_start = start + 1
    for index in range(start, len(text)):
        char = text[index]
        if quote:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == quote:
                quote = ""
            continue
        if char in "\"'":
            quote = char
        elif char in "([{":
            depth += 1
        elif char in ")]}":
            depth -= 1
            if depth == 0:
                pieces.append(text[piece_start:index].strip())
                return pieces, index + 1
        elif char == "," and depth == 1:
            pieces.append(text[piece_start:index].strip())
            piece_start = index + 1
    raise ValueError(f"unbalanced call at offset {start}")


def version_of(argument: str, default: int) -> tuple[int, frozenset[str]]:
    """The version and features a `WorkerProto::Version{...}` argument names, or the fixture's default."""
    if argument.strip("() ") == "defaultVersion":
        return default, frozenset()
    major, minor = MAJOR.search(argument), MINOR.search(argument)
    if major is None or minor is None:
        raise ValueError(f"no version in {argument!r}")
    features = FEATURES.search(argument)
    named = frozenset(re.findall(r'"([^"]+)"', features[1])) if features else frozenset()
    return (int(major[1]) << 8) | int(minor[1]), named


TOP_LEVEL_CALL = re.compile(r"^(?P<indent>[ \t]*)(?P<macro>[A-Z][A-Z0-9_]*)\((?P<rest>.*)$", re.MULTILINE)
"""A call at the start of a line. Indented, it counts only as a gtest macro outside a `#define`: `logging.cc`
indents its cases inside a namespace, and a body indents `ASSERT_EQ(`."""

GTEST_MACROS = frozenset(
    {
        "TEST",
        "TEST_F",
        "TEST_P",
        "TYPED_TEST",
        "BENCHMARK_CAPTURE",
        "RC_GTEST_PROP",
        "RC_GTEST_FIXTURE_PROP",
        "RC_GTEST_TYPED_FIXTURE_PROP",
    }
)
"""The macros whose first two arguments are the fixture and the test's name."""

NOT_A_CASE = frozenset(
    {"INSTANTIATE_TEST_SUITE_P", "INSTANTIATE_TEST_CASE_P", "TYPED_TEST_SUITE", "JSON_IMPL", "MATCHER_P"}
)
"""Macros that declare no test: they name the parameters or the types of tests declared elsewhere, or a matcher."""


@dataclass(frozen=True, slots=True)
class GtestCase:
    """One top-level test declaration of a Nix unit-test file.

    A file's own macro (`MAKE_TEST_P(X)`, `TEST_ATERM_JSON(a, "b")`) is a case too, its fixture the macro and its
    name the arguments: a macro the scan does not know still needs a port or a reason.
    """

    fixture: str
    name: str
    line: int
    args: tuple[str, ...] = ()
    """The macro's arguments as the source spells them."""

    @property
    def key(self) -> str:
        return f"{self.fixture}.{self.name}"


def gtest_cases(source: str) -> list[GtestCase]:
    """Every top-level test declaration of *source*, a path relative to `src`, in file order."""
    text = (nix_src() / source).read_text(encoding="utf-8")
    result = []
    for match in TOP_LEVEL_CALL.finditer(text):
        macro = match["macro"]
        if macro in NOT_A_CASE:
            continue
        if match["indent"] and (macro not in GTEST_MACROS or match["rest"].rstrip().endswith("\\")):
            continue
        args, _ = arguments(text, match.start("rest") - 1)
        line = text.count("\n", 0, match.start()) + 1
        if macro in GTEST_MACROS:
            result.append(GtestCase(args[0], args[1], line, tuple(args)))
        else:
            result.append(GtestCase(macro, ",".join(a.strip('"') for a in args), line, tuple(args)))
    return result


C_TOKEN = re.compile(r'\s*(?:"(?P<literal>(?:[^"\\]|\\.)*)"|(?P<name>[A-Za-z_][A-Za-z0-9_]*))')


def c_string(expression: str, defines: dict[str, str]) -> str:
    """The string a C++ expression of adjacent literals and macros names: `STORE_DIR HASH_PART "-foo"`."""
    pieces, pos = [], 0
    while pos < len(expression.rstrip()):
        token = C_TOKEN.match(expression, pos)
        if token is None:
            raise ValueError(f"not a string expression: {expression!r}")
        literal = token["literal"]
        pieces.append(defines[token["name"]] if literal is None else literal.encode().decode("unicode_escape"))
        pos = token.end()
    return "".join(pieces)


def unaccounted(source: str, ported: Iterable[str], reasons: Iterable[str]) -> tuple[list[str], list[str]]:
    """The cases of *source* with neither a port nor a reason, and the entries that name no case of it.

    A key two declarations share would hide one of them, so a duplicate raises.
    """
    found = [c.key for c in gtest_cases(source)]
    if not found:
        raise AssertionError(f"the scan found no case in {source}")
    if len(set(found)) != len(found):
        raise AssertionError(f"two cases of {source} share a key: {sorted(k for k in found if found.count(k) > 1)}")
    claimed = set(ported) | set(reasons)
    return sorted(set(found) - claimed), sorted(claimed - set(found))


def cases(source: str) -> list[Case]:
    """Every test of *source*, a path relative to `src`, in file order."""
    text = (nix_src() / source).read_text(encoding="utf-8")
    found = DEFAULT_VERSION.search(text)
    default = (int(found[1]) << 8) | int(found[2]) if found else 0
    result = []
    for match in CASE_MACRO.finditer(text):
        macro = match["macro"]
        args, _ = arguments(text, match.end() - 1)
        line = text.count("\n", 0, match.start()) + 1
        if macro in {"TEST_F", "TEST"}:
            result.append(Case(source, args[1], line))
            continue
        if not macro.startswith("VERSIONED_"):
            # `CHARACTERIZATION_TEST(NAME, STEM, VALUE)` of `common-protocol.cc`, which has no version.
            result.append(Case(source, args[0], line, stem=args[1].strip('"'), reads=True, writes=True))
            continue
        version, features = version_of(args[3], default)
        result.append(
            Case(
                source,
                args[1],
                line,
                stem=args[2].strip('"'),
                version=version,
                features=features,
                reads="WRITE_" not in macro,
                writes="READ_" not in macro,
            )
        )
    return result
