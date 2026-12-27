"""A `BuildDerivation` request's derivation: pynixd's reader against Nix's `readDerivation` (nixidae/nixidae#1709).

huggorm's `Store.read_derivation_wire` runs Nix's reader on the same bytes. Both accept and agree on every part
and on the bytes left, or both refuse. On a refusal the message must match too, without its colours.

Each case draws the daemon's experimental features and gives both sides the same set: a floating, impure, text or
Git output, and `blake3`, depend on it.

pynixd checks each output as Nix master does (`parseOutput`, `aterm.cc:308`) on every lane. 2.34, 2.35 and
Determinate check less (`parseDerivationOutput`, `derivations.cc:312`): a path only for its leading `/`, a fixed
output's path not at all, and a hash with no algorithm not at all. On those lanes a case pynixd refuses in one of
master's own words (`_MASTER_ONLY`) may read in Nix, or be refused in other words. `MASTER_READER` names the lanes
that compare every verdict.
"""

from __future__ import annotations

import json
import re
import traceback
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import anyio
import huggorm  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
import pytest
from huggorm.errors import NixError  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
from hypothesis import given, reject, strategies as st

from nix_daemon_protocol.address import fixed_output_address, output_method
from nix_daemon_protocol.basic_derivation import STRUCTURED_ATTRS, BasicDerivation
from nix_daemon_protocol.context import ReadContext
from nix_daemon_protocol.derivation_output import OutputKind
from nix_daemon_protocol.exceptions import DaemonProtocolError
from nix_daemon_protocol.store_dir_config import content_addressed_path
from tests.client.parsers import (
    ANSI,
    CHECKS_THE_DASH,
    EMPTY_PATH_ABORTS,
    EXTENDED,
    NO_DASH,
    SILENT,
    STANDARD,
    STORE,
    TOO_BIG,
    Give,
    Lengths,
    enc,
    frame,
    master_only_wire_refusal,
    text_of,
    words_compare,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

    from nix_daemon_protocol.derivation_output import DerivationOutput

NIX = huggorm.Store("dummy://")
NAME = "x"
GOOD = f"{STORE}/{'a' * 32}-x"
DRV = f"{STORE}/{'b' * 32}-y.drv"
NIX32 = "1" * 52
HEX = "0" * 64
FIXED = content_addressed_path(fixed_output_address("r:sha256", HEX), NAME, [], STORE)
FIXED_DEV = content_addressed_path(fixed_output_address("r:sha256", HEX), f"{NAME}-dev", [], STORE)

PATHS = [GOOD, DRV, FIXED, FIXED_DEV, "", "/", f"{STORE}/", f"{STORE}/.", f"{STORE}/{'e' * 32}-x",
         f"{STORE}/{'a' * 31}-x", f"{STORE}/{'a' * 32}-", f"{STORE}/{'a' * 32}0x", f"/other/{'a' * 32}-x",
         f"{'a' * 32}-x", f"{GOOD}/y", f"{STORE}//{'a' * 32}-x", f"{STORE}/x/../{'a' * 32}-x"]  # fmt: skip
METHODS = ["", "r:sha256", "sha256", "text:sha256", "git:sha1", "git:sha256", "r:blake3", "r:md5", "nope", "r:",
           "text:sha1", "git:md5", "r:sha512"]  # fmt: skip
HASHES = ["", "impure", HEX, NIX32, "0" * 63, "zz", "sha256:" + HEX, "sha256-" + "A" * 43 + "="]
OUTPUT_NAMES = ["out", "dev", "", "out"]
ENV = [("PATH", "/bin"), (STRUCTURED_ATTRS, '{"a":[1,"b"],"c":{"d":null}}'), (STRUCTURED_ATTRS, "{bad"),
       (STRUCTURED_ATTRS, "[1,2]"), ("PATH", "/usr"), ("", "")]  # fmt: skip
XP = ["ca-derivations", "impure-derivations", "dynamic-derivations", "git-hashing", "blake3-hashes"]

OUTPUTS = [
    ("out", GOOD, "", ""),
    ("out", "", "", ""),
    ("out", "", "r:sha256", ""),
    ("out", "", "r:sha256", "impure"),
    ("out", FIXED, "r:sha256", HEX),
    ("dev", FIXED_DEV, "r:sha256", HEX),
    ("out", "", "text:sha256", ""),
    ("out", "", "git:sha1", ""),
    ("out", "", "r:blake3", ""),
]
"""One well-formed output of each kind: input-addressed, deferred, floating, impure, fixed, text and Git."""


def _versions() -> tuple[int, int]:
    found = re.match(r"(\d+)\.(\d+)", huggorm.nix_version())
    if found is None:
        raise AssertionError(f"no version in {huggorm.nix_version()!r}")
    return int(found[1]), int(found[2])


MASTER_READER = _versions() >= (2, 36)
"""Whether this lane reads an output as master does (`derivation::read`), and pynixd's every verdict must match."""

_MASTER_ONLY = re.compile(
    r"hash specified without hash algorithm|is not in the Nix store|which does not match its content address"
    r"|store path basename|illegal base-32 character|can't name a store path|too short to be|is not a valid store path"
)
"""pynixd's refusals of an output that only master's reader shares. An input source's path is read alike on every lane
that reads store paths canonically (`CANONICAL_WIRE_PATHS`), so the same words there are compared
(`Refusal.in_output`, `Refusal.master_only`)."""


@dataclass(frozen=True)
class Case:
    data: bytes
    name: str
    features: frozenset[str]


def _derivation(
    outputs: list[tuple[str, str, str, str]], srcs: list[str], args: list[str], env: list[tuple[str, str]]
) -> list[bytes | int]:
    return [
        len(outputs),
        *(enc(part) for output in outputs for part in output),
        len(srcs),
        *map(enc, srcs),
        enc("x86_64-linux"),
        enc("/bin/sh"),
        len(args),
        *map(enc, args),
        len(env),
        *(enc(part) for pair in env for part in pair),
    ]


@st.composite
def _well_formed(draw: st.DrawFn) -> list[bytes | int]:
    outputs = draw(st.lists(st.sampled_from(OUTPUTS), max_size=2))
    srcs = draw(st.lists(st.sampled_from([GOOD, DRV]), max_size=2))
    args = draw(st.lists(st.sampled_from(["-c", "echo"]), max_size=2))
    env = draw(st.lists(st.sampled_from(ENV[:2]), max_size=2))
    return _derivation(outputs, srcs, args, env)


_any_output = st.tuples(
    st.sampled_from(OUTPUT_NAMES), st.sampled_from(PATHS), st.sampled_from(METHODS), st.sampled_from(HASHES)
)


@st.composite
def _any_field(draw: st.DrawFn) -> list[bytes | int]:
    outputs = draw(st.lists(st.one_of(st.sampled_from(OUTPUTS), _any_output), max_size=3))
    srcs = draw(st.lists(st.sampled_from(PATHS), max_size=2))
    env = draw(st.lists(st.sampled_from(ENV), max_size=3))
    return _derivation(outputs, srcs, ["-c"], env)


@st.composite
def cases(draw: st.DrawFn) -> Case:
    """A derivation whose fields are drawn well formed or not, with up to two token edits and a cut, a changed byte
    or bytes after it."""
    tokens = draw(st.one_of(_well_formed(), _any_field()))
    for _ in range(draw(st.integers(0, 2))):
        at = draw(st.integers(0, len(tokens)))
        edit = draw(st.sampled_from(("insert", "delete", "replace")))
        piece = draw(
            st.one_of(st.sampled_from([0, 1, 2, 1 << 63]), st.sampled_from([*PATHS, *METHODS, *HASHES]).map(enc))
        )
        tokens[at : at + (edit != "insert")] = [] if edit == "delete" else [piece]
    data = b"".join(map(frame, tokens))
    match draw(st.integers(0, 5)):
        case 0:
            data = data[: draw(st.integers(0, len(data)))]
        case 1 if data:
            at = draw(st.integers(0, len(data) - 1))
            data = data[:at] + bytes([draw(st.integers(0, 255))]) + data[at + 1 :]
        case 2:
            data += draw(st.binary(min_size=1, max_size=9))
        case _:
            pass
    return Case(data, draw(st.sampled_from([NAME, "y"])), frozenset(draw(st.sets(st.sampled_from(XP)))))


@dataclass(frozen=True)
class Read:
    """An accepted derivation, part by part, and the bytes the reader left."""

    parts: tuple[object, ...]
    left: int


@dataclass(frozen=True)
class Refusal:
    why: str
    longest: int = field(default=0, compare=False)
    """pynixd's alone: the longest string length its reader met."""
    in_output: bool = field(default=False, compare=False)
    """pynixd's alone: whether `check_output` refused, and not the read of another part."""
    master_only: bool = field(default=False, compare=False)
    """pynixd's alone: whether only a master lane reads the store path it refused so (`master_only_wire_refusal`)."""


@pytest.fixture(scope="module", autouse=True)
def _restore_features() -> Iterator[None]:
    features = huggorm.get_setting("experimental-features")
    try:
        yield
    finally:
        huggorm.set_setting("experimental-features", features)


def _nix_output(output: Any) -> tuple[str, ...]:  # noqa: ANN401 -- huggorm's output arms, untyped here
    """An output of huggorm's, by kind: what the comparison holds of it."""
    match output:
        case huggorm.DerivationOutputInputAddressed():
            return ("input-addressed", NIX.print_store_path(output.path()))
        case huggorm.DerivationOutputCAFixed():
            return ("fixed", output.ca().render())
        case huggorm.DerivationOutputCAFloating():
            return ("floating", str(output.method()), str(output.hash_algo()))
        case huggorm.DerivationOutputDeferred():
            return ("deferred",)
        case huggorm.DerivationOutputImpure():
            return ("impure", str(output.method()), str(output.hash_algo()))
    raise AssertionError(f"an output of no known kind: {output!r}")


def _attrs(text: str | None) -> object:
    return None if text is None else json.loads(text)


def nix(case: Case) -> Read | Refusal:
    huggorm.set_setting("experimental-features", " ".join(sorted(case.features)))
    source = Give(case.data)
    try:
        drv = NIX.read_derivation_wire(source, case.name)
    except NixError as error:
        if source.too_big:
            reject()
        why = text_of(error)
        return Refusal("EOF" if why == "the Source ended" else why)
    if source.too_big:
        reject()
    return Read(
        (
            {name: _nix_output(output) for name, output in drv.outputs().items()},
            tuple(sorted(NIX.print_store_path(path) for path in drv.input_srcs())),
            drv.system(),
            drv.builder(),
            tuple(drv.args()),
            dict(drv.env()),
            _attrs(drv.structured_attrs()),
        ),
        len(source.data),
    )


def _pynixd_output(output: DerivationOutput) -> tuple[str, ...]:
    method, algo = output_method(output.method)
    match output.kind:
        case OutputKind.INPUT_ADDRESSED:
            return ("input-addressed", output.path)
        case OutputKind.CA_FIXED:
            return ("fixed", fixed_output_address(output.method, output.hash_digest).render())
        case OutputKind.CA_FLOATING:
            return ("floating", method.render(), algo)
        case OutputKind.DEFERRED:
            return ("deferred",)
        case OutputKind.IMPURE:
            return ("impure", method.render(), algo)


def pynixd(case: Case) -> Read | Refusal:
    reader = Lengths(case.data)
    context = ReadContext(reader=reader, version=(1 << 8) | 38, experimental_features=case.features, logger=SILENT)
    try:
        drv = anyio.run(BasicDerivation.read, context, case.name)
    except EOFError:
        return Refusal("EOF", reader.longest)
    except (ValueError, DaemonProtocolError) as error:
        in_output = any(frame.name == "check_output" for frame in traceback.extract_tb(error.__traceback__))
        return Refusal(ANSI.sub("", str(error)), reader.longest, in_output, master_only_wire_refusal(error))
    env = dict(drv.env)
    attrs = env.pop(STRUCTURED_ATTRS, None)
    return Read(
        (
            {name: _pynixd_output(output) for name, output in drv.outputs.items()},
            tuple(sorted(map(str, drv.input_srcs))),
            drv.platform,
            drv.builder,
            tuple(drv.args),
            env,
            _attrs(attrs),
        ),
        len(reader.remaining()),
    )


_JSON = "cannot process __json attribute: "


def compare(case: Case) -> None:
    ours = pynixd(case)
    if isinstance(ours, Refusal) and ours.longest in TOO_BIG:
        reject()
    if isinstance(ours, Refusal) and ours.master_only:
        # This lane reads a store path off the wire as Nix before 2.37 did. Nix is not asked: it reads on past
        # where pynixd stopped.
        return
    if EMPTY_PATH_ABORTS and isinstance(ours, Refusal) and ours.why == "empty path is not a valid store path":
        # pynixd reads in Nix's order, so Nix 2.34 reaches the same empty path, and its `canonPath` asserts.
        reject()
    if not CHECKS_THE_DASH and isinstance(ours, Refusal) and NO_DASH in ours.why:
        # The NIX-DEFECT of `check_base`: Nix 2.34 reads on past where pynixd stopped. Nix is not asked.
        return
    if not MASTER_READER and isinstance(ours, Refusal) and ours.in_output and _MASTER_ONLY.search(ours.why):
        # The NIX-DEFECT of `check_output`: this lane reads what master refuses, or refuses it in other words. Nix
        # is not asked, because it reads on past where pynixd stopped, past `Lengths`.
        return
    theirs = nix(case)
    assert type(ours) is type(theirs), (ours, theirs)
    if isinstance(ours, Refusal) and isinstance(theirs, Refusal):
        if theirs.why.startswith(_JSON):
            # The words after the colon are the JSON parser's: msgspec's against nlohmann's.
            assert ours.why.startswith(_JSON), (ours, theirs)
        elif words_compare(theirs.why):
            assert ours.why == theirs.why
        return
    assert ours == theirs


def _tokens(*outputs: tuple[str, str, str, str], env: tuple[tuple[str, str], ...] = ()) -> bytes:
    return b"".join(map(frame, _derivation(list(outputs), [GOOD], ["-c"], list(env))))


ALL = frozenset(XP)


@pytest.mark.parametrize(
    "case",
    [
        *(Case(_tokens(output) + b"after", NAME, ALL) for output in OUTPUTS),
        *(Case(_tokens(output), NAME, frozenset()) for output in OUTPUTS),
        Case(_tokens(OUTPUTS[0], ("out", "", "", "")), NAME, ALL),
        Case(_tokens(OUTPUTS[4]), "y", ALL),
        Case(_tokens(("out", GOOD, "", HEX)), NAME, ALL),
        Case(_tokens(("out", f"{STORE}/x/../{'a' * 32}-x", "", "")), NAME, ALL),
        Case(_tokens(("out", "", "r:nope", "")), NAME, ALL),
        Case(_tokens(("out", GOOD, "r:sha256", "")), NAME, ALL),
        Case(_tokens(("out", GOOD, "r:sha256", "impure")), NAME, ALL),
        Case(_tokens(OUTPUTS[0], env=(ENV[1],)), NAME, ALL),
        Case(_tokens(OUTPUTS[0], env=(ENV[2],)), NAME, ALL),
        Case(_tokens(OUTPUTS[0], env=(ENV[0], ENV[4])), NAME, ALL),
        Case(_tokens(OUTPUTS[0])[:-8], NAME, ALL),
    ],
    ids=lambda case: f"{case.name}-{len(case.features)}-{case.data[:96].hex()}",
)
def test_a_known_case_reads_the_same(case: Case) -> None:
    compare(case)


@STANDARD
@given(case=cases())
def test_a_derivation_reads_the_same_sample(case: Case) -> None:
    compare(case)


@pytest.mark.extended
@EXTENDED
@given(case=cases())
def test_a_derivation_reads_the_same(case: Case) -> None:
    compare(case)
