"""A client's path info: pynixd's wire reader against `WorkerProto::Serialise<ValidPathInfo>::read` (nixidae/nixidae#1709).

AddToStoreNar and AddMultipleToStore read one from the client, and pynixd names files after it. huggorm's
`Store.read_path_info_wire` runs Nix's reader on the same bytes. Both accept and agree on every field and on the bytes
left, or both refuse. On a refusal the message must match too, without its colours, except where a lane's words
differ from master's (`parsers.MASTER_WORDS`) or Nix names a byte that is no text.

Each case draws the daemon's experimental features and gives both sides the same set: `fixed:git:` and `blake3`
depend on it.
"""

from __future__ import annotations

import base64
import re
import struct
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import anyio
import huggorm  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
import pytest
from huggorm.errors import NixError  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
from hypothesis import given, reject, strategies as st

from nix_daemon_protocol.context import ReadContext
from nix_daemon_protocol.exceptions import DaemonProtocolError
from nix_daemon_protocol.io import BytesReader
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from tests.client.parsers import (
    ANSI,
    CHECKS_THE_DASH,
    EMPTY_PATH_ABORTS,
    EXTENDED,
    MASTER_WORDS,
    NOT_TEXT,
    STANDARD,
    text_of,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

STORE = huggorm.Store("dummy://")
GOOD = f"/nix/store/{'a' * 32}-x"
DRV = f"/nix/store/{'b' * 32}-y.drv"
NIX32 = "1" * 52
SIG = "k:" + base64.b64encode(bytes(64)).decode()

PATHS = [GOOD, DRV, "", "/nix/store/", "/nix/store/.", "/nix/store/..", f"/nix/store/{'e' * 32}-x",
         f"/nix/store/{'a' * 31}-x", f"/nix/store/{'a' * 32}-", f"/nix/store/{'a' * 32}-a b", f"/nix/store/{'a' * 32}0x",
         f"/other/{'a' * 32}-x", f"{'a' * 32}-x", f"{GOOD}/y", f"/nix/store//{'a' * 32}-x/", f"/nix/store/{'a' * 32}-."]  # fmt: skip
HASHES = ["0" * 64, "sha256:" + "0" * 64, NIX32, "A" * 43 + "=", "sha256-" + "A" * 43 + "=", "sha512:" + "0" * 128,
          "md5:" + "0" * 32, "0" * 63, "g" * 64, "", "sha256:", "blake3:" + "0" * 64, "blake3-" + "A" * 43 + "="]  # fmt: skip
SIGS = [SIG, "k:", ":AAAA", "nocolon", "", "k:!!!!", "a:b:c", "k:AAA"]
CAS = ["", f"fixed:r:sha256:{NIX32}", f"text:sha256:{NIX32}", f"fixed:sha256:{NIX32}", "fixed:git:sha1:" + "1" * 32,
       f"fixed:git:sha256:{NIX32}", f"fixed:r:blake3:{NIX32}", "fixed:r:sha256:" + "0" * 64, "bad", "fixed:",
       "fixed:r:sha256:", "fixed:r:sha256:zz", "text:sha256", f"nar:sha256:{NIX32}"]  # fmt: skip
NUMBERS = [0, 1, 2, 7, (1 << 63) - 1, 1 << 63, (1 << 64) - 1]
XP = ["git-hashing", "blake3-hashes"]

TOO_BIG = range(1 << 24, 1 << 64)
"""A string length the test never hands Nix. Nix 2.34, 2.35 and Determinate allocate the length before they read
the bytes (`readString`); master grows the string with the data instead (NixOS/nix#16398). Below 2^48 the allocation
succeeds on this host's overcommit and takes the memory. Above it, 2.34 and 2.35 raise `std::length_error` or
`std::bad_alloc`, and Determinate ends the process: "error: ran out of memory", exit 12, from 2^48 on (measured
2026-12-01). `_Lengths` finds such a length before Nix reads; `_Give` stops one below 2^48 that pynixd did not reach,
because it cannot tell a length from a number there."""

TAKES_MEMORY = range(1 << 24, 1 << 48)


@dataclass(frozen=True)
class Case:
    data: bytes
    version: int
    features: frozenset[str]


def _frame(token: bytes | int) -> bytes:
    if isinstance(token, int):
        return struct.pack("<Q", token)
    return struct.pack("<Q", len(token)) + token + b"\0" * (-len(token) % 8)


def _enc(text: str) -> bytes:
    return text.encode(errors="surrogateescape")


@st.composite
def _well_formed(draw: st.DrawFn) -> list[bytes | int]:
    refs = draw(st.lists(st.sampled_from([GOOD, DRV]), max_size=2))
    sigs = draw(st.lists(st.sampled_from([SIG, "j:" + base64.b64encode(bytes(range(64))).decode()]), max_size=2))
    return [
        _enc(draw(st.sampled_from([GOOD, DRV]))),
        _enc(draw(st.sampled_from(["", DRV]))),
        _enc(draw(st.sampled_from(HASHES[:5]))),
        len(refs),
        *map(_enc, refs),
        draw(st.sampled_from(NUMBERS[:5])),
        draw(st.sampled_from(NUMBERS[:5])),
        draw(st.sampled_from([0, 1])),
        len(sigs),
        *map(_enc, sigs),
        _enc(draw(st.sampled_from(CAS[:5]))),
    ]


@st.composite
def _any_field(draw: st.DrawFn) -> list[bytes | int]:
    refs = draw(st.lists(st.sampled_from(PATHS), max_size=3))
    sigs = draw(st.lists(st.sampled_from(SIGS), max_size=2))
    return [
        _enc(draw(st.sampled_from(PATHS))),
        _enc(draw(st.sampled_from(["", *PATHS[:4]]))),
        _enc(draw(st.sampled_from(HASHES))),
        len(refs),
        *map(_enc, refs),
        draw(st.sampled_from(NUMBERS)),
        draw(st.sampled_from(NUMBERS)),
        draw(st.sampled_from([0, 1, 2])),
        len(sigs),
        *map(_enc, sigs),
        _enc(draw(st.sampled_from(CAS))),
    ]


@st.composite
def cases(draw: st.DrawFn) -> Case:
    """A path info whose fields are drawn well formed or not, with up to two token edits and a cut, a changed byte
    or bytes after it."""
    tokens = draw(st.one_of(_well_formed(), _any_field()))
    for _ in range(draw(st.integers(0, 2))):
        at = draw(st.integers(0, len(tokens)))
        edit = draw(st.sampled_from(("insert", "delete", "replace")))
        piece = draw(st.one_of(st.sampled_from(NUMBERS), st.sampled_from([*PATHS, *HASHES, *SIGS, *CAS]).map(_enc)))
        tokens[at : at + (edit != "insert")] = [] if edit == "delete" else [piece]
    data = b"".join(map(_frame, tokens))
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
    return Case(data, (1 << 8) | draw(st.integers(35, 38)), frozenset(draw(st.sets(st.sampled_from(XP)))))


class _Give(huggorm.Source):  # type: ignore[misc]  # the type gate has no huggorm; see default.nix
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


@dataclass(frozen=True)
class Read:
    """An accepted path info, field by field, and the bytes Nix's reader left."""

    fields: tuple[object, ...]
    left: int


@dataclass(frozen=True)
class Refusal:
    why: str
    longest: int = field(default=0, compare=False)
    """pynixd's alone: the longest string length its reader met."""


@pytest.fixture(scope="module", autouse=True)
def _restore_features() -> Iterator[None]:
    features = huggorm.get_setting("experimental-features")
    try:
        yield
    finally:
        huggorm.set_setting("experimental-features", features)


def nix(case: Case) -> Read | Refusal:
    huggorm.set_setting("experimental-features", " ".join(sorted(case.features)))
    source = _Give(case.data)
    try:
        info = STORE.read_path_info_wire(source, case.version, [])
    except NixError as error:
        if source.too_big:
            reject()
        why = text_of(error)
        return Refusal("EOF" if why == "the Source ended" else why)
    if source.too_big:
        reject()
    deriver = info.deriver()
    ca = info.ca()
    return Read(
        (
            STORE.print_store_path(info.path()),
            None if deriver is None else STORE.print_store_path(deriver),
            info.nar_hash().base16(),
            tuple(sorted(STORE.print_store_path(r) for r in info.references())),
            # huggorm answers `None` for Nix's 0, "unknown".
            info.registration_time() or 0,
            info.nar_size(),
            info.ultimate(),
            tuple(sorted(s.to_string() for s in info.sigs())),
            "" if ca is None else ca.render(),
        ),
        len(source.data),
    )


class _Lengths(BytesReader):
    """pynixd's reader, noting the longest string length it meets. pynixd reads in Nix's order, so a case whose
    length is in `TOO_BIG` never reaches Nix: `_Give` cannot tell a length from a number, both 8 bytes."""

    longest = 0

    async def read_bytes(self) -> bytes:
        head = self.remaining()[:8]
        if len(head) == 8:
            self.longest = max(self.longest, struct.unpack("<Q", head)[0])
        return await super().read_bytes()


def pynixd(case: Case) -> Read | Refusal:
    reader = _Lengths(case.data)
    context = ReadContext(reader=reader, version=case.version, experimental_features=case.features)
    try:
        read = anyio.run(ValidPathInfo.from_reader, context)
    except EOFError:
        return Refusal("EOF", reader.longest)
    except (ValueError, DaemonProtocolError) as error:
        return Refusal(ANSI.sub("", str(error)), reader.longest)
    info = read.info
    return Read(
        (
            str(read.path),
            None if info.deriver is None else str(info.deriver),
            str(info.nar_hash),
            tuple(sorted(map(str, info.references))),
            int(info.registration_time),
            info.nar_size,
            info.ultimate,
            tuple(sorted(map(str, info.sigs))),
            str(info.ca),
        ),
        len(reader.remaining()),
    )


_NO_DASH = "can't name a store path because the hash part is not followed by a '-'"
_BASE64_CHAR = re.compile(r"(Base64 string: ').", re.DOTALL)
_BASE_NAME = re.compile(r"store path basename|illegal base-32 character|can't name a store path|too short to be")


def _words_compare(theirs: str) -> bool:
    """Whether Nix's words for this refusal are the ones pynixd must match on this lane."""
    if theirs == NOT_TEXT:
        return False
    return MASTER_WORDS or not _BASE_NAME.search(theirs)


def compare(case: Case) -> None:
    ours = pynixd(case)
    if isinstance(ours, Refusal) and ours.longest in TOO_BIG:
        reject()
    if EMPTY_PATH_ABORTS and isinstance(ours, Refusal) and ours.why == "empty path is not a valid store path":
        # pynixd reads in Nix's order, so Nix 2.34 reaches the same empty path, and its `canonPath` asserts.
        reject()
    if not CHECKS_THE_DASH and isinstance(ours, Refusal) and _NO_DASH in ours.why:
        # The NIX-DEFECT of `check_base`: Nix 2.34 reads a hash with no `-` after it, and reads on past where pynixd
        # stopped, so neither guard above holds for what it reads next. Nix is not asked.
        return
    theirs = nix(case)
    assert type(ours) is type(theirs), (ours, theirs)
    if isinstance(ours, Refusal) and isinstance(theirs, Refusal):
        if _words_compare(theirs.why):
            # The NIX-DEFECT of `decode_base64` (Lillecarl/nix#441): Nix names the colour code's first byte.
            mine = _BASE64_CHAR.sub("\\1\x1b", ours.why) if "Base64 string: '\x1b'" in theirs.why else ours.why
            assert mine == theirs.why
        return
    assert ours == theirs


def _tokens(*tokens: bytes | int) -> bytes:
    return b"".join(map(_frame, tokens))


def _info(
    nar_hash: str = "0" * 64, time: int = 0, ultimate: int = 0, sigs: tuple[str, ...] = (), ca: str = ""
) -> bytes:
    return _tokens(_enc(GOOD), b"", _enc(nar_hash), 0, time, 0, ultimate, len(sigs), *map(_enc, sigs), _enc(ca))


V38 = (1 << 8) | 38


@pytest.mark.parametrize(
    "case",
    [
        Case(_info(sigs=(SIG, "k:AAA"), ca=f"fixed:r:sha256:{'0' * 64}") + b"after", V38, frozenset()),
        Case(_info(nar_hash="sha256-" + "A" * 43 + "="), V38, frozenset()),
        Case(_info(nar_hash="nope"), V38, frozenset()),
        Case(_info(nar_hash="blake3:" + "0" * 64), V38, frozenset()),
        Case(_info(nar_hash="blake3:" + "0" * 64), V38, frozenset({"blake3-hashes"})),
        Case(_info(ca="fixed:git:sha1:" + "1" * 32), V38, frozenset()),
        Case(_info(ca="fixed:git:sha1:" + "1" * 32), V38, frozenset({"git-hashing"})),
        Case(_info(sigs=("k",)), V38, frozenset()),
        Case(_info(time=1 << 63), V38, frozenset()),
        Case(_info(ultimate=2), V38, frozenset()),
        Case(_info()[:-8], V38, frozenset()),
        Case(_tokens(_enc("/nix/store/.")), V38, frozenset()),
    ],
    ids=lambda case: case.data[:48].hex(),
)
def test_a_known_case_reads_the_same(case: Case) -> None:
    compare(case)


@STANDARD
@given(case=cases())
def test_a_path_info_reads_the_same_sample(case: Case) -> None:
    compare(case)


@pytest.mark.extended
@EXTENDED
@given(case=cases())
def test_a_path_info_reads_the_same(case: Case) -> None:
    compare(case)
