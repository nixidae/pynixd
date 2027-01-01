"""A client's request, as far as the daemon reads it before work starts: pynixd's readers against Nix's
(nixidae/nixidae#1709).

`BuildPaths` and `BuildPathsWithResults` carry `DerivedPaths`, then a `BuildMode` (`daemon.cc:585`). huggorm's
`Store.read_derived_paths_wire` and `read_build_mode_wire` run Nix's readers, in that order, on the bytes that
`BuildPathsRequest.from_reader` reads. `QueryMissing` carries the `DerivedPaths` alone. `AddToStore` starts with a
name, a method and an algorithm, the references and a repair flag (`daemon.cc:452`). `AddMultipleToStore`,
`AddToStoreNar`, `VerifyStore` and `QueryValidPaths` carry flags and a `readInt`. `CollectGarbage` starts with a
`GCAction`, `read_gc_action_wire`. `SetOptions` reads twelve numbers and the overrides, `AddBuildLog` a base name and
`AddPermRoot` a store path and a root. `RegisterDrvOutput` reads a realisation and `QueryRealisation` its key, from
2.35 as fields under `realisation-with-path-not-hash`, on 2.34 as one string that `handlers/realisation.py` reads
with `build_trace`. Both sides accept and agree, or both refuse in the same words, except where a
lane's words differ from master's (`parsers.words_compare`). Each case runs on both of pynixd's codecs, which must
agree.

Each case draws the daemon's experimental features: a nested derived path needs `dynamic-derivations`.
"""

from __future__ import annotations

import base64
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import anyio
import huggorm  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
import pytest
from huggorm.errors import (  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
    JSONError,
    NixError,
)
from hypothesis import given, reject, settings, strategies as st

from nix_daemon_protocol import wire_message
from nix_daemon_protocol.add_build_log import AddBuildLogRequest
from nix_daemon_protocol.add_indirect_root import AddIndirectRootRequest
from nix_daemon_protocol.add_multiple_to_store import AddMultipleToStoreRequest
from nix_daemon_protocol.add_perm_root import AddPermRootRequest
from nix_daemon_protocol.add_signatures import AddSignaturesRequest
from nix_daemon_protocol.add_temp_root import AddTempRootRequest
from nix_daemon_protocol.add_temp_roots import AddTempRootsRequest
from nix_daemon_protocol.add_to_store import AddToStoreRequest
from nix_daemon_protocol.add_to_store_nar import AddToStoreNarRequest
from nix_daemon_protocol.build_derivation import BuildDerivationRequest
from nix_daemon_protocol.build_paths import BuildPathsRequest
from nix_daemon_protocol.build_paths_with_results import BuildPathsWithResultsRequest
from nix_daemon_protocol.collect_garbage import CollectGarbageRequest
from nix_daemon_protocol.constants import FEATURE_REALISATION_WITH_PATH
from nix_daemon_protocol.context import ReadContext
from nix_daemon_protocol.ensure_path import EnsurePathRequest
from nix_daemon_protocol.exceptions import DaemonProtocolError
from nix_daemon_protocol.is_valid_path import IsValidPathRequest
from nix_daemon_protocol.nar_from_path import NarFromPathRequest
from nix_daemon_protocol.query_derivation_output_map import QueryDerivationOutputMapRequest
from nix_daemon_protocol.query_missing import QueryMissingRequest
from nix_daemon_protocol.query_path_from_hash_part import QueryPathFromHashPartRequest
from nix_daemon_protocol.query_path_info import QueryPathInfoRequest
from nix_daemon_protocol.query_path_infos import QueryPathInfosRequest
from nix_daemon_protocol.query_realisation import QueryRealisationRequest
from nix_daemon_protocol.query_referrers import QueryReferrersRequest
from nix_daemon_protocol.query_substitutable_path_info import QuerySubstitutablePathInfoRequest
from nix_daemon_protocol.query_substitutable_path_infos import QuerySubstitutablePathInfosRequest
from nix_daemon_protocol.query_substitutable_paths import QuerySubstitutablePathsRequest
from nix_daemon_protocol.query_valid_derivers import QueryValidDeriversRequest
from nix_daemon_protocol.query_valid_paths import QueryValidPathsRequest
from nix_daemon_protocol.register_drv_output import RegisterDrvOutputRequest
from nix_daemon_protocol.set_options import SetOptionsRequest
from nix_daemon_protocol.verify_store import VerifyStoreRequest
from pynixd_store import build_trace
from tests.client.parsers import (
    ANSI,
    CHECKS_THE_DASH,
    EMPTY_PATH_ABORTS,
    EXTENDED,
    NO_DASH,
    SILENT,
    STANDARD,
    TAKES_MEMORY,
    TOO_BIG,
    Give,
    Lengths,
    as_nix_words,
    base_skips_the_dash,
    enc,
    every_lane,
    frame,
    master_only_wire_refusal,
    reads_the_key_name,
    skips_the_dash,
    text_of,
    words_compare,
)
from tests.client.test_parse_wire_derivation import FIXED, HEX, MASTER_READER, NAME, _derivation

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Sequence
    from typing import Any

    from nix_daemon_protocol.wire_ops import WireRequest

STORE = huggorm.Store("dummy://")
GOOD = f"/nix/store/{'a' * 32}-x"
DRV = f"/nix/store/{'b' * 32}-y.drv"
PATHS = [GOOD, DRV, f"{DRV}!out", f"{DRV}!*", f"{DRV}!out,dev", f"{DRV}!out!lib", f"{DRV}!out!*", f"{DRV}!a!b!c",
         f"{DRV}!", f"{DRV}!!", f"{DRV}!a b", f"{DRV}!out!", f"{GOOD}!out", "", "!out", "/nix/store/",
         f"/nix/store/{'a' * 31}-x", f"/nix/store/{'a' * 32}0x", f"/other/{'a' * 32}-x", f"{GOOD}/y",
         f"/nix/store/{'e' * 32}-x!out!lib"]  # fmt: skip
NUMBERS = [0, 1, 2, 3, 4, 255, 256, (1 << 32) - 1, 1 << 32, (1 << 64) - 1]
XP = ["dynamic-derivations"]
V38 = (1 << 8) | 38


@dataclass(frozen=True)
class Case:
    data: bytes
    version: int
    features: frozenset[str]
    protocol: frozenset[str] = frozenset()
    """The negotiated protocol features; `features` is the daemon's experimental features."""


def _mutated(draw: st.DrawFn, tokens: list[bytes | int], pieces: st.SearchStrategy[bytes | int]) -> bytes:
    """*tokens* with up to two token edits and a cut, a changed byte or bytes after it."""
    for _ in range(draw(st.integers(0, 2))):
        at = draw(st.integers(0, len(tokens)))
        edit = draw(st.sampled_from(("insert", "delete", "replace")))
        piece = draw(pieces)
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
    return data


@st.composite
def build_requests(draw: st.DrawFn) -> Case:
    """Derived paths and a mode, mutated."""
    paths = draw(st.lists(st.sampled_from(PATHS), max_size=3))
    tokens: list[bytes | int] = [len(paths), *map(enc, paths), draw(st.sampled_from(NUMBERS))]
    data = _mutated(draw, tokens, st.one_of(st.sampled_from(NUMBERS), st.sampled_from(PATHS).map(enc)))
    return Case(data, (1 << 8) | draw(st.integers(35, 38)), frozenset(draw(st.sets(st.sampled_from(XP)))))


@dataclass(frozen=True)
class Read:
    """An accepted request, field by field, and the bytes Nix's readers left."""

    fields: tuple[object, ...]
    left: int


@dataclass(frozen=True)
class Refusal:
    why: str
    longest: int = field(default=0, compare=False)
    """pynixd's alone: the longest string length its reader met."""
    master_only: bool = field(default=False, compare=False)
    """pynixd's alone: whether only a master lane reads the store path it refused so (`master_only_wire_refusal`)."""


@pytest.fixture(scope="module", autouse=True)
def _restore_features() -> Iterator[None]:
    features = huggorm.get_setting("experimental-features")
    try:
        yield
    finally:
        huggorm.set_setting("experimental-features", features)


class Numbers(huggorm.Source):  # type: ignore[misc]  # the type gate has no huggorm; see default.nix
    """The bytes of a fixed case whose string lengths are all small: `Give` would hold back a large flag or number in
    `TAKES_MEMORY` for nothing."""

    def __init__(self, data: bytes) -> None:
        super().__init__()
        self.data = data
        self.too_big = False

    def read(self, n: int) -> bytes:
        out: bytes = self.data[:n]
        self.data = self.data[n:]
        return out


def nix(
    case: Case, read: Callable[[Give | Numbers], tuple[object, ...]], source_type: type[Give | Numbers] = Give
) -> Read | Refusal:
    huggorm.set_setting("experimental-features", " ".join(sorted(case.features)))
    source = source_type(case.data)
    try:
        fields = read(source)
    except NixError as error:
        if source.too_big:
            reject()
        why = text_of(error)
        return Refusal("EOF" if why == "the Source ended" else why)
    if source.too_big:
        reject()
    return Read(fields, len(source.data))


def nix_build_request(case: Case) -> Read | Refusal:
    def read(source: Give | Numbers) -> tuple[object, ...]:
        paths = STORE.read_derived_paths_wire(source, case.version, [])
        mode = STORE.read_build_mode_wire(source, case.version, [])
        # huggorm answers a word as a `str`.
        return (tuple(STORE.print_derived_path(p) for p in paths), str(mode))

    return nix(case, read)


def nix_query_missing(case: Case) -> Read | Refusal:
    def read(source: Give | Numbers) -> tuple[object, ...]:
        paths = STORE.read_derived_paths_wire(source, case.version, [])
        return (frozenset(STORE.print_derived_path(p) for p in paths),)

    return nix(case, read)


def _pynixd_reads[R: WireRequest](
    case: Case, request_type: type[R], fields: Callable[[R], tuple[object, ...]]
) -> Read | Refusal:
    reader = Lengths(case.data)
    context = ReadContext(
        reader=reader,
        version=case.version,
        features=case.protocol,
        experimental_features=case.features,
        logger=SILENT,
    )
    try:
        request = anyio.run(request_type.from_reader, context)
    except EOFError:
        return Refusal("EOF", reader.longest)
    except (ValueError, DaemonProtocolError) as error:
        return Refusal(ANSI.sub("", str(error)), reader.longest, master_only_wire_refusal(error))
    return Read(fields(request), len(reader.remaining()))


def pynixd_on_one_codec(case: Case) -> Read | Refusal:
    return _pynixd_reads(
        case,
        BuildPathsRequest,
        lambda request: (tuple(p.to_string() for p in request.derived_paths), request.build_mode.name.lower()),
    )


def pynixd_interpreted(case: Case) -> Read | Refusal:
    with _interpreted():
        return pynixd_on_one_codec(case)


@contextmanager
def _interpreted() -> Iterator[None]:
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(wire_message, "_compiled_or_none", lambda *_, **__: None)
        yield


CODECS: tuple[Callable[[Case], Read | Refusal], ...] = (pynixd_on_one_codec, pynixd_interpreted)


def pynixd_query_missing(case: Case) -> Read | Refusal:
    # A set: pynixd collapses a repeated path, and `queryMissing` answers in sets.
    return _pynixd_reads(
        case, QueryMissingRequest, lambda request: (frozenset(p.to_string() for p in request.derived_paths),)
    )


def pynixd_query_missing_interpreted(case: Case) -> Read | Refusal:
    with _interpreted():
        return pynixd_query_missing(case)


QUERY_MISSING_CODECS: tuple[Callable[[Case], Read | Refusal], ...] = (
    pynixd_query_missing,
    pynixd_query_missing_interpreted,
)


def pynixd(case: Case, codecs: tuple[Callable[[Case], Read | Refusal], ...]) -> Read | Refusal:
    """The answer of each codec in *codecs*, which must agree."""
    first, *others = (codec(case) for codec in codecs)
    assert all(other == first for other in others), (first, others)
    return first


def compare(
    case: Case,
    codecs: tuple[Callable[[Case], Read | Refusal], ...] = CODECS,
    nix_reads: Callable[[Case], Read | Refusal] = nix_build_request,
) -> None:
    ours = pynixd(case, codecs)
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
        # The NIX-DEFECT of `check_base`: Nix 2.34 reads a hash with no `-` after it. Nix is not asked.
        return
    theirs = nix_reads(case)
    assert type(ours) is type(theirs), (ours, theirs)
    if isinstance(ours, Refusal) and isinstance(theirs, Refusal):
        if words_compare(theirs.why):
            assert as_nix_words(ours.why, theirs.why) == theirs.why
        return
    assert ours == theirs


def _request(*paths: str, mode: int = 0) -> bytes:
    return b"".join(map(frame, [len(paths), *map(enc, paths), mode]))


@every_lane
@pytest.mark.parametrize("path", ["x", "\0", "\0/nix", "/nix/store/", "/nix/store/..", f"/other//{'a' * 32}-x"])
def test_a_path_outside_the_store_is_refused_the_same(path: str, run: str) -> None:
    """The extended set drew a NUL and `/nix/store/` on the Determinate lane, whose words differ (`as_nix_words`)."""
    compare(Case(_request(path), V38, frozenset()))


NESTED = frozenset(XP)


@pytest.mark.parametrize(
    "case",
    [
        Case(_request(GOOD, f"{DRV}!out,dev") + b"after", V38, frozenset()),
        Case(_request(f"{DRV}!out!lib"), V38, frozenset()),
        Case(_request(f"{DRV}!out!lib"), V38, NESTED),
        Case(_request(f"{DRV}!out!a b"), V38, frozenset()),
        Case(_request(f"/other/{'a' * 32}-x!out!lib"), V38, frozenset()),
        Case(_request(GOOD, mode=2), V38, frozenset()),
        Case(_request(GOOD, mode=3), V38, frozenset()),
        Case(_request(GOOD, mode=256), V38, frozenset()),
        Case(_request(GOOD, mode=(1 << 64) - 1), V38, frozenset()),
        Case(_request(GOOD)[:-4], V38, frozenset()),
        Case(frame(1 << 60) + frame(enc(GOOD)), V38, frozenset()),
    ],
    ids=[
        "two",
        "nested",
        "nested-enabled",
        "nested-bad-outputs",
        "nested-bad-path",
        "check",
        "mode-3",
        "mode-256",
        "mode-max",
        "cut",
        "count",
    ],
)
@pytest.mark.parametrize(
    "request_type", [BuildPathsRequest, BuildPathsWithResultsRequest], ids=["plain", "with-results"]
)
def test_a_known_build_request_reads_the_same(case: Case, request_type: type[BuildPathsRequest]) -> None:
    """`BuildPathsWithResults` reads what `BuildPaths` reads (`daemon.cc:585`)."""

    def fields(r: BuildPathsRequest) -> tuple[object, ...]:
        return (tuple(p.to_string() for p in r.derived_paths), r.build_mode.name.lower())

    def plain(case: Case) -> Read | Refusal:
        return _pynixd_reads(case, request_type, fields)

    def interpreted(case: Case) -> Read | Refusal:
        with _interpreted():
            return plain(case)

    compare(case, (plain, interpreted))


# One codec per drawn example, and fewer examples than `EXTENDED`: a refusal costs about 55 ms in the test guest, most
# of it the traceback pynixd logs (nixidae/nixidae#1741). 20 000 examples took 1100 s of the client phase's 2400 s,
# where every other parser test together takes about 1300 s (2026-12-01). The fixed cases above read both codecs.
_one_codec = st.sampled_from(CODECS).map(lambda codec: (codec,))
_EXTENDED_BUILD_REQUESTS = settings(EXTENDED, max_examples=4000)


@STANDARD
@given(case=build_requests(), codecs=_one_codec)
def test_a_build_request_reads_the_same_sample(case: Case, codecs: tuple[Callable[[Case], Read | Refusal]]) -> None:
    compare(case, codecs)


@pytest.mark.extended
@_EXTENDED_BUILD_REQUESTS
@given(case=build_requests(), codecs=_one_codec)
def test_a_build_request_reads_the_same(case: Case, codecs: tuple[Callable[[Case], Read | Refusal]]) -> None:
    compare(case, codecs)


def _paths(*paths: str) -> bytes:
    return b"".join(map(frame, [len(paths), *map(enc, paths)]))


@pytest.mark.parametrize(
    "case",
    [
        Case(_paths(GOOD, f"{DRV}!out,dev") + b"after", V38, frozenset()),
        Case(_paths(GOOD, GOOD, f"{DRV}!*"), V38, frozenset()),
        Case(_paths(f"{DRV}!out!lib"), V38, frozenset()),
        Case(_paths(f"{DRV}!out!lib"), V38, NESTED),
        Case(_paths(f"{DRV}!"), V38, frozenset()),
        Case(_paths(GOOD)[:-4], V38, frozenset()),
        Case(frame(1 << 60) + frame(enc(GOOD)), V38, frozenset()),
    ],
    ids=["two", "repeated", "nested", "nested-enabled", "no-outputs", "cut", "count"],
)
def test_a_known_query_missing_reads_the_same(case: Case) -> None:
    """`QueryMissing` reads `DerivedPaths` alone (`daemon.cc:1008`)."""
    compare(case, QUERY_MISSING_CODECS, nix_query_missing)


@STANDARD
@given(case=build_requests())
def test_a_query_missing_reads_the_same_sample(case: Case) -> None:
    """The build mode a drawn case ends with is bytes `QueryMissing` leaves unread."""
    compare(case, QUERY_MISSING_CODECS, nix_query_missing)


NAMES = ["x", "x.drv", "", "a b", ".x", "é", "-x"]
CAMS = ["text:sha256", "fixed:r:sha256", "fixed:git:sha1", "fixed:sha512", "", "nonsense"]
STORE_PATHS = [GOOD, DRV, "", "/nix/store/", f"/other/{'a' * 32}-x", f"/nix/store/{'a' * 31}-x", f"{GOOD}/y"]


@st.composite
def add_to_store_headers(draw: st.DrawFn) -> Case:
    """A name, a method and an algorithm, references and a repair flag, mutated. Without `provenance`."""
    refs = draw(st.lists(st.sampled_from(STORE_PATHS), max_size=3))
    tokens: list[bytes | int] = [
        enc(draw(st.sampled_from(NAMES))),
        enc(draw(st.sampled_from(CAMS))),
        len(refs),
        *map(enc, refs),
        draw(st.sampled_from(NUMBERS)),
    ]
    data = _mutated(draw, tokens, st.one_of(st.sampled_from(NUMBERS), st.sampled_from(STORE_PATHS).map(enc)))
    return Case(data, (1 << 8) | draw(st.integers(35, 38)), frozenset())


def nix_add_to_store(case: Case) -> Read | Refusal:
    def read(source: Give | Numbers) -> tuple[object, ...]:
        name = huggorm.read_string(source)
        cam = huggorm.read_string(source)
        refs = STORE.read_store_paths_wire(source, case.version, [])
        return (name, cam, tuple(sorted(STORE.print_store_path(p) for p in refs)), huggorm.read_bool(source))

    return nix(case, read)


def pynixd_add_to_store(case: Case) -> Read | Refusal:
    return _pynixd_reads(
        case,
        AddToStoreRequest,
        lambda r: (enc(r.path_name), enc(r.cam), tuple(sorted(str(p) for p in r.references)), r.repair),
    )


def pynixd_add_to_store_interpreted(case: Case) -> Read | Refusal:
    with _interpreted():
        return pynixd_add_to_store(case)


ADD_TO_STORE_CODECS: tuple[Callable[[Case], Read | Refusal], ...] = (
    pynixd_add_to_store,
    pynixd_add_to_store_interpreted,
)


def _header(name: str, cam: str, *refs: str, repair: int = 0) -> bytes:
    return b"".join(map(frame, [enc(name), enc(cam), len(refs), *map(enc, refs), repair]))


@pytest.mark.parametrize(
    "case",
    [
        Case(_header("x", "text:sha256", GOOD, DRV) + b"frames", V38, frozenset()),
        Case(_header("x", "text:sha256", GOOD, GOOD), V38, frozenset()),
        Case(_header("x", "nonsense", repair=1), V38, frozenset()),
        Case(_header("x", "text:sha256", repair=2), V38, frozenset()),
        Case(_header("x", "text:sha256", f"/other/{'a' * 32}-x"), V38, frozenset()),
        Case(frame(b"\xffx") + frame(enc("text:sha256")) + frame(0) + frame(0), V38, frozenset()),
        Case(frame(b"x") + frame(b"text:sha256")[:-1] + b"\1" + frame(0) + frame(0), V38, frozenset()),
        Case(_header("x", "text:sha256")[:-3], V38, frozenset()),
    ],
    ids=["two-refs", "repeated-ref", "cam-unread", "repair-2", "bad-ref", "not-utf-8", "padding", "cut"],
)
def test_a_known_add_to_store_header_reads_the_same(case: Case) -> None:
    compare(case, ADD_TO_STORE_CODECS, nix_add_to_store)


@STANDARD
@given(case=add_to_store_headers())
def test_an_add_to_store_header_reads_the_same_sample(case: Case) -> None:
    compare(case, ADD_TO_STORE_CODECS, nix_add_to_store)


def _both_codecs[R: WireRequest](
    case: Case, request_type: type[R], fields: Callable[[R], tuple[object, ...]]
) -> Read | Refusal:
    def interpreted(case: Case) -> Read | Refusal:
        with _interpreted():
            return _pynixd_reads(case, request_type, fields)

    return pynixd(case, (lambda case: _pynixd_reads(case, request_type, fields), interpreted))


FLAGS = [(0, 0), (1, 0), (0, 1), (1, 1), (2, 0), (0, 2), (1 << 32, 1), ((1 << 64) - 1, 0)]
TWO_FLAGS: dict[str, tuple[type[WireRequest], Callable[[Any], tuple[object, ...]]]] = {
    "AddMultipleToStore": (AddMultipleToStoreRequest, lambda r: (r.repair, r.dont_check_sigs)),
    "VerifyStore": (VerifyStoreRequest, lambda r: (r.check_contents, r.repair)),
}


@pytest.mark.parametrize("op", TWO_FLAGS)
@pytest.mark.parametrize(
    "data", [*(frame(a) + frame(b) for a, b in FLAGS), frame(1) + frame(0)[:3]], ids=[*map(str, FLAGS), "cut"]
)
def test_two_flags_read_the_same(op: str, data: bytes) -> None:
    """`AddMultipleToStore` and `VerifyStore` start with two flags, `conn.from >> a >> b` (`daemon.cc:538`, `:929`):
    `readNum<bool>` each."""
    case = Case(data, V38, frozenset())
    theirs = nix(case, lambda source: (huggorm.read_bool(source), huggorm.read_bool(source)), Numbers)
    assert _both_codecs(case, *TWO_FLAGS[op]) == theirs


SOME_PATH_INFO = b"".join(map(frame, [enc(GOOD), b"", b"0" * 63 + b"1", 0, 0, 7, 0, 0, b""]))
"""`GOOD`, no deriver, a hash, no references, a time of 0, a size of 7, not ultimate, no signatures, no address."""


@pytest.mark.parametrize("flags", [*FLAGS, None], ids=[*map(str, FLAGS), "cut"])
def test_add_to_store_nar_reads_the_same(flags: tuple[int, int] | None) -> None:
    """`AddToStoreNar` reads a path info in `Serialise<ValidPathInfo>`'s order, then two flags (`daemon.cc:958`)."""
    data = SOME_PATH_INFO + (frame(1) + frame(0)[:3] if flags is None else frame(flags[0]) + frame(flags[1]))
    case = Case(data, V38, frozenset())

    def read(source: Give | Numbers) -> tuple[object, ...]:
        info = STORE.read_path_info_wire(source, case.version, [])
        return (STORE.print_store_path(info.path()), huggorm.read_bool(source), huggorm.read_bool(source))

    ours = _both_codecs(case, AddToStoreNarRequest, lambda r: (str(r.info.path), r.repair, r.dont_check_sigs))
    assert ours == nix(case, read, Numbers)


@pytest.mark.parametrize("substitute", [*NUMBERS, None], ids=[*map(str, NUMBERS), "cut"])
def test_query_valid_paths_reads_the_same(substitute: int | None) -> None:
    """`QueryValidPaths` reads a set of store paths, then `readInt`; any number but 0 substitutes (`daemon.cc:375`)."""
    data = frame(2) + frame(enc(DRV)) + frame(enc(GOOD)) + (frame(0)[:5] if substitute is None else frame(substitute))
    case = Case(data, V38, frozenset())

    def read(source: Give | Numbers) -> tuple[object, ...]:
        paths = STORE.read_store_paths_wire(source, case.version, [])
        return (tuple(sorted(STORE.print_store_path(p) for p in paths)), huggorm.read_int(source) != 0)

    ours = _both_codecs(
        case, QueryValidPathsRequest, lambda r: (tuple(sorted(str(p) for p in r.paths)), bool(r.substitute))
    )
    assert ours == nix(case, read, Numbers)


GC_REST = frame(0) + frame(0) + frame(0) + frame(0) + frame(0) + frame(0)
"""The rest of a `CollectGarbage` request without `delete-dead-specific-referrers`: no paths, `ignoreLiveness`,
`maxFreed` and the three obsolete fields. Nix's reader of the action reads none of it."""


@pytest.mark.parametrize("data", [*(frame(n) for n in NUMBERS), frame(0)[:5]], ids=[*map(str, NUMBERS), "cut"])
def test_a_gc_action_reads_the_same(data: bytes) -> None:
    rest = GC_REST if len(data) == 8 else b""
    case = Case(data + rest, V38, frozenset())
    theirs = nix(case, lambda source: (str(STORE.read_gc_action_wire(source, case.version, [])),), Numbers)
    reader = Lengths(case.data)
    context = ReadContext(reader=reader, version=case.version, experimental_features=case.features, logger=SILENT)
    try:
        request = anyio.run(CollectGarbageRequest.from_reader, context)
    except EOFError:
        ours: Read | Refusal = Refusal("EOF")
    except (ValueError, DaemonProtocolError) as error:
        ours = Refusal(ANSI.sub("", str(error)))
    else:
        ours = Read((request.action.name.lower().replace("_", "-"),), len(rest))
    assert ours == theirs


READ_VERBOSITY = getattr(STORE, "read_verbosity_wire", None)
"""Nix's `Serialise<Verbosity>::read`, on a lane that has it: master. Nix 2.34, 2.35 and Determinate 3.24 cast
`readInt` to a level with no clamp. A level above `lvlVomit` logs what `lvlVomit` logs there, because each log call tests `level <= verbosity`."""
VOMIT = 7
SMALL = [n for n in NUMBERS if n not in TAKES_MEMORY]
"""The numbers `Give` hands Nix. The fixed cases take the rest through `Numbers`."""
SETTINGS = ["cores", "", "é", "\udcff", "a b"]


def _set_options(numbers: list[int], overrides: list[tuple[str, str]]) -> list[bytes | int]:
    return [*numbers, len(overrides), *(enc(text) for pair in overrides for text in pair)]


@st.composite
def set_options_requests(draw: st.DrawFn) -> Case:
    """Twelve numbers and the overrides, a name repeated now and then, mutated."""
    numbers = draw(st.lists(st.sampled_from(SMALL), min_size=12, max_size=12))
    overrides = draw(st.lists(st.tuples(st.sampled_from(SETTINGS), st.sampled_from(SETTINGS)), max_size=3))
    pieces = st.one_of(st.sampled_from(SMALL), st.sampled_from(SETTINGS).map(enc))
    data = _mutated(draw, _set_options(numbers, overrides), pieces)
    return Case(data, (1 << 8) | draw(st.integers(35, 38)), frozenset())


def nix_set_options(case: Case, source_type: type[Give | Numbers] = Give) -> Read | Refusal:
    """The reads of `daemon.cc:836`: each number is `readInt`, a build is verbose when its verbosity is 0, and the
    overrides `emplace` into a `StringMap`, so a repeated name keeps its first value."""

    def read(source: Give | Numbers) -> tuple[object, ...]:
        head = [huggorm.read_int(source) for _ in range(3)]
        if READ_VERBOSITY is None:
            verbosity = min(huggorm.read_int(source), VOMIT)
        else:
            verbosity = READ_VERBOSITY(source, case.version, [])
        rest = [huggorm.read_int(source) for _ in range(8)]
        rest[3] = rest[3] == 0
        overrides: dict[bytes, bytes] = {}
        for _ in range(huggorm.read_int(source)):
            name = huggorm.read_string(source)
            overrides.setdefault(name, huggorm.read_string(source))
        return (*head, verbosity, *rest, tuple(sorted(overrides.items())))

    return nix(case, read, source_type)


def _set_options_fields(r: SetOptionsRequest) -> tuple[object, ...]:
    return (
        r.keep_failed,
        r.keep_going,
        r.try_fallback,
        int(r.verbosity),
        r.max_build_jobs,
        int(r.max_silent_time),
        r.obsolete_use_build_hook,
        r.build_verbosity == 0,
        r.obsolete_log_type,
        r.obsolete_print_build_trace,
        r.build_cores,
        r.use_substitutes,
        tuple(sorted((enc(name), enc(value)) for name, value in r.overrides.items())),
    )


ZEROS = [0] * 12


def _with(at: int, number: int) -> list[int]:
    numbers = list(ZEROS)
    numbers[at] = number
    return numbers


@pytest.mark.parametrize(
    "data",
    [
        *(
            b"".join(map(frame, _set_options(_with(at, n), [])))
            for at in range(12)
            for n in (7, 8, (1 << 32) - 1, 1 << 32)
        ),
        b"".join(map(frame, _set_options(ZEROS, [("cores", "1"), ("cores", "2")]))),
        b"".join(map(frame, [*ZEROS, 1 << 32])),
        b"".join(map(frame, [*ZEROS, 1, b"\xff", b""])),
        b"".join(map(frame, ZEROS))[:-3],
    ],
    ids=[
        *(f"{at}-{n}" for at in range(12) for n in ("7", "8", "2^32-1", "2^32")),
        "repeated-name",
        "count-2^32",
        "not-utf-8",
        "cut",
    ],
)
def test_a_known_set_options_reads_the_same(data: bytes) -> None:
    case = Case(data, V38, frozenset())
    assert _both_codecs(case, SetOptionsRequest, _set_options_fields) == nix_set_options(case, Numbers)


@STANDARD
@given(case=set_options_requests())
def test_a_set_options_reads_the_same_sample(case: Case) -> None:
    ours = _both_codecs(case, SetOptionsRequest, _set_options_fields)
    if isinstance(ours, Refusal) and ours.longest in TOO_BIG:
        reject()
    assert ours == nix_set_options(case)


def _same_verdict(ours: Read | Refusal, theirs: Read | Refusal) -> None:
    if isinstance(ours, Refusal) and ours.master_only:
        # This lane reads a store path off the wire as Nix before 2.37 did, so its verdict is not pynixd's.
        return
    if isinstance(ours, Refusal) and reads_the_key_name(ours.why):
        return
    assert type(ours) is type(theirs), (ours, theirs)
    if isinstance(ours, Refusal) and isinstance(theirs, Refusal):
        if words_compare(theirs.why):
            assert as_nix_words(ours.why, theirs.why) == theirs.why
        return
    assert ours == theirs


BASES = [
    f"{'a' * 32}-x",
    f"{'b' * 32}-y.drv",
    "",
    "x",
    "e" * 33,
    f"{'a' * 32}-",
    f"{'a' * 32}-a b",
    f"{'a' * 32}-\udcff",
    f"{'e' * 32}-x",
    f"/nix/store/{'a' * 32}-x",
]


@pytest.mark.parametrize("base", BASES)
def test_an_add_build_log_path_reads_the_same(base: str) -> None:
    """`AddBuildLog` reads a base name, `StorePath{readString(...)}` (`daemon.cc:1065`), before `startWork`."""
    if base_skips_the_dash(base):
        pytest.skip("the NIX-DEFECT of `check_base`: this Nix reads a hash with no `-` after it")
    case = Case(frame(enc(base)) + frame(0), V38, frozenset())

    def read(source: Give | Numbers) -> tuple[object, ...]:
        return (huggorm.StorePath(huggorm.read_string(source).decode(errors="surrogateescape")).to_string(),)

    theirs = nix(case, read, Numbers)
    ours = _both_codecs(case, AddBuildLogRequest, lambda r: (str(r.path),))
    _same_verdict(ours, theirs)


@pytest.mark.parametrize("path", [*STORE_PATHS, f"{DRV}/"])
@pytest.mark.parametrize("root", ["/tmp/r", "\udcff"])
def test_an_add_perm_root_reads_the_same(path: str, root: str) -> None:
    """`AddPermRoot` reads a store path, `Serialise<StorePath>`, then the root's path (`daemon.cc:743`)."""
    if skips_the_dash(path):
        pytest.skip("the NIX-DEFECT of `check_base`: this Nix reads a hash with no `-` after it")
    case = Case(frame(enc(path)) + frame(enc(root)), V38, frozenset())

    if EMPTY_PATH_ABORTS and not path:
        pytest.skip("Nix 2.34's `canonPath` asserts on the empty path, which ends the process")

    def read(source: Give | Numbers) -> tuple[object, ...]:
        store_path = STORE.read_store_path_wire(source, V38, [])
        return (STORE.print_store_path(store_path), huggorm.read_string(source))

    ours = _both_codecs(case, AddPermRootRequest, lambda r: (str(r.store_path), enc(r.gc_root)))
    theirs = nix(case, read, Numbers)
    _same_verdict(ours, theirs)


KEYS_BY_HASH = hasattr(huggorm, "parse_drv_output")
"""Whether this lane's Nix carries a realisation as one JSON string and its key as `<hash>!<output>`: 2.34. From 2.35
`Serialise<DrvOutput>` reads a store path and an output name, and `Serialise<Realisation>` the key, a store path and a
set of signatures, both only with `realisation-with-path-not-hash` negotiated (`worker-protocol.cc:543`, `:571`)."""

by_path = pytest.mark.skipif(KEYS_BY_HASH, reason="this Nix keys a realisation by a hash")
WITH_PATH = frozenset({FEATURE_REALISATION_WITH_PATH})
SIG = "k:" + base64.b64encode(bytes(64)).decode()
OUTPUTS = ["out", "", "a!b", "a b", "\udcff"]
SIGNATURES = [SIG, "k:", ":" + SIG[2:], "k:!!", "nocolon", "k:" + SIG[2:-2]]


def _signature(sig: Any) -> str:
    return f"{sig.key_name()}:{base64.b64encode(sig.sig()).decode()}"


def _key_tokens(drv: str, output: str) -> list[bytes | int]:
    return [enc(drv), enc(output)]


def _realisation_tokens(drv: str, output: str, out: str, sigs: Sequence[str]) -> list[bytes | int]:
    return [*_key_tokens(drv, output), enc(out), len(sigs), *map(enc, sigs)]


def nix_realisation(case: Case, source_type: type[Give | Numbers] = Give) -> Read | Refusal:
    """`RegisterDrvOutput` reads `Serialise<Realisation>` after `startWork` (`daemon.cc:1073`)."""

    def read(source: Give | Numbers) -> tuple[object, ...]:
        realisation = STORE.read_realisation_wire(source, case.version, sorted(case.protocol))
        key = realisation.id()
        return (
            STORE.print_store_path(key.drv_path()),
            key.output_name(),
            STORE.print_store_path(realisation.out_path()),
            tuple(sorted(map(_signature, realisation.signatures()))),
        )

    return nix(case, read, source_type)


def _realisation_fields(r: RegisterDrvOutputRequest) -> tuple[object, ...]:
    assert r.keyed_drv_output is not None
    assert r.unkeyed_realisation is not None
    return (
        str(r.keyed_drv_output.drv_path),
        r.keyed_drv_output.output_name,
        str(r.unkeyed_realisation.out_path),
        tuple(sorted(r.unkeyed_realisation.signatures)),
    )


def nix_drv_output(case: Case, source_type: type[Give | Numbers] = Give) -> Read | Refusal:
    """`QueryRealisation` reads `Serialise<DrvOutput>` after `startWork` (`daemon.cc:1081`)."""

    def read(source: Give | Numbers) -> tuple[object, ...]:
        key = STORE.read_drv_output_wire(source, case.version, sorted(case.protocol))
        return (STORE.print_store_path(key.drv_path()), key.output_name())

    return nix(case, read, source_type)


def _drv_output_fields(r: QueryRealisationRequest) -> tuple[object, ...]:
    assert r.keyed_drv_output is not None
    return (str(r.keyed_drv_output.drv_path), r.keyed_drv_output.output_name)


def _realisation_case(tokens: list[bytes | int], cut: int = 0) -> Case:
    data = b"".join(map(frame, tokens))
    return Case(data[: len(data) - cut], V38, frozenset(), WITH_PATH)


KNOWN_REALISATIONS = {
    "good": _realisation_tokens(DRV, "out", GOOD, [SIG]),
    "no-signature": _realisation_tokens(DRV, "out", GOOD, []),
    "repeated-signature": _realisation_tokens(DRV, "out", GOOD, [SIG, SIG]),
    **{f"output-{o!r}": _realisation_tokens(DRV, o, GOOD, [SIG]) for o in OUTPUTS},
    **{f"drv-{p!r}": _realisation_tokens(p, "out", GOOD, []) for p in STORE_PATHS},
    **{f"out-{p!r}": _realisation_tokens(DRV, "out", p, []) for p in STORE_PATHS},
    **{f"signature-{s!r}": _realisation_tokens(DRV, "out", GOOD, [s]) for s in SIGNATURES},
    "count-2^32": [*_key_tokens(DRV, "out"), enc(GOOD), 1 << 32],
}


@by_path
@every_lane
@pytest.mark.parametrize("tokens", KNOWN_REALISATIONS.values(), ids=KNOWN_REALISATIONS)
def test_a_known_realisation_reads_the_same(tokens: list[bytes | int], run: str) -> None:
    case = _realisation_case(tokens)
    ours = _both_codecs(case, RegisterDrvOutputRequest, _realisation_fields)
    _same_verdict(ours, nix_realisation(case, Numbers))
    if tokens is KNOWN_REALISATIONS["good"]:
        assert isinstance(ours, Read), ours


@by_path
@every_lane
@pytest.mark.parametrize("cut", [1, 8, 9, 30, 60])
def test_a_cut_realisation_reads_the_same(cut: int, run: str) -> None:
    case = _realisation_case(_realisation_tokens(DRV, "out", GOOD, [SIG]), cut)
    ours = _both_codecs(case, RegisterDrvOutputRequest, _realisation_fields)
    _same_verdict(ours, nix_realisation(case, Numbers))


@st.composite
def realisations(draw: st.DrawFn) -> Case:
    """A realisation from the pieces above, mutated."""
    paths = st.sampled_from([*STORE_PATHS, DRV])
    tokens = _realisation_tokens(
        draw(paths),
        draw(st.sampled_from(OUTPUTS)),
        draw(paths),
        draw(st.lists(st.sampled_from(SIGNATURES), max_size=2)),
    )
    pieces = st.one_of(st.sampled_from(SMALL), st.sampled_from([*STORE_PATHS, *OUTPUTS, *SIGNATURES]).map(enc))
    return Case(_mutated(draw, tokens, pieces), V38, frozenset(), WITH_PATH)


def _compare_realisation(case: Case) -> None:
    ours = _both_codecs(case, RegisterDrvOutputRequest, _realisation_fields)
    if isinstance(ours, Refusal) and ours.longest in TOO_BIG:
        reject()
    _same_verdict(ours, nix_realisation(case))


@by_path
@STANDARD
@given(case=realisations())
def test_a_realisation_reads_the_same_sample(case: Case) -> None:
    _compare_realisation(case)


_EXTENDED_REALISATIONS = settings(EXTENDED, max_examples=4000)
"""20 000 examples took 207 s on the git lane (2026-12-02), and the client phase on 2.34 already takes 1840 s of its
2400."""


@by_path
@pytest.mark.extended
@pytest.mark.no_profile  # Rendering the profile of 20 000 examples took 725 s.
@_EXTENDED_REALISATIONS
@given(case=realisations())
def test_a_realisation_reads_the_same(case: Case) -> None:
    _compare_realisation(case)


KNOWN_KEYS = {
    "good": _key_tokens(DRV, "out"),
    **{f"output-{o!r}": _key_tokens(DRV, o) for o in OUTPUTS},
    **{f"drv-{p!r}": _key_tokens(p, "out") for p in STORE_PATHS},
}


@by_path
@every_lane
@pytest.mark.parametrize("tokens", KNOWN_KEYS.values(), ids=KNOWN_KEYS)
def test_a_known_drv_output_reads_the_same(tokens: list[bytes | int], run: str) -> None:
    case = _realisation_case(tokens)
    ours = _both_codecs(case, QueryRealisationRequest, _drv_output_fields)
    _same_verdict(ours, nix_drv_output(case, Numbers))
    if tokens is KNOWN_KEYS["good"]:
        assert isinstance(ours, Read), ours


by_hash = pytest.mark.skipif(not KEYS_BY_HASH, reason="this Nix keys a realisation by a store path")
HASH = "sha256:" + "ab" * 32
JSON = "<JSON>"
"""What nlohmann refuses, on either side: compared by verdict."""


def nix_by_hash(case: Case, read: Callable[[Give | Numbers], tuple[object, ...]]) -> Read | Refusal:
    try:
        return nix(case, read, Numbers)
    except JSONError:
        return Refusal(JSON)


def pynixd_by_hash[T](
    case: Case, parse: Callable[[str], T], fields: Callable[[T], tuple[object, ...]]
) -> Read | Refusal:
    """What `handlers/realisation.py` reads without `realisation-with-path-not-hash`: one string, decoded as Nix's bytes,
    and then a port of Nix's reader."""
    reader = Lengths(case.data)
    try:
        value = parse(anyio.run(reader.read_bytes, None).decode(errors="surrogateescape"))
    except EOFError:
        return Refusal("EOF")
    except build_trace.JSONError:
        return Refusal(JSON)
    except ValueError as error:
        return Refusal(ANSI.sub("", str(error)))
    return Read(fields(value), len(reader.remaining()))


def _json_verdict(ours: Read | Refusal, theirs: Read | Refusal) -> None:
    if isinstance(theirs, Refusal) and theirs.why == JSON:
        assert ours == Refusal(JSON)
        return
    _same_verdict(ours, theirs)


KEYS_AS_TEXT = [f"{HASH}!out", f"{HASH}!", f"{HASH}!a!b", HASH, f"sha256:{'ab' * 31}!out", "!out", "", "x!out"]


@by_hash
@every_lane
@pytest.mark.parametrize("cut", [0, 1])
@pytest.mark.parametrize("text", KEYS_AS_TEXT)
def test_a_known_drv_output_by_hash_reads_the_same(text: str, cut: int, run: str) -> None:
    """Nix 2.34 reads a `QueryRealisation` key as one string, `DrvOutput::parse` (`common-protocol.cc:67`)."""
    data = frame(enc(text))
    case = Case(data[: len(data) - cut], V38, frozenset())
    theirs = nix(case, lambda source: (STORE.read_drv_output_wire(source, case.version, []).to_string(),), Numbers)
    ours = pynixd_by_hash(case, build_trace.parse_drv_output, lambda key: (key.to_string(),))
    _same_verdict(ours, theirs)
    if text == KEYS_AS_TEXT[0] and not cut:
        assert isinstance(ours, Read), ours


REALISATIONS_AS_TEXT = [
    f'{{"id": "{HASH}!out", "outPath": "{GOOD[11:]}", "signatures": ["{SIG}", "{SIG}"]}}',
    f'{{"id": "{HASH}!out", "outPath": "{GOOD[11:]}"}}',
    f'{{"id": "{HASH}!out", "outPath": "{GOOD}"}}',
    f'{{"id": "{HASH}!out", "outPath": "{GOOD[11:]}", "signatures": ["nocolon"]}}',
    f'{{"id": "{HASH}!out", "outPath": "{GOOD[11:]}", "signatures": ["k:!!"]}}',
    f'{{"id": "{HASH}!out", "outPath": "{GOOD[11:]}", "dependentRealisations": {{"a": "b"}}}}',
    f'{{"id": "x!out", "outPath": "{GOOD[11:]}"}}',
    f'{{"outPath": "{GOOD[11:]}"}}',
    f'{{"id": "{HASH}!out"}}',
    "{",
    "",
]


@by_hash
@every_lane
@pytest.mark.parametrize("text", REALISATIONS_AS_TEXT, ids=range(len(REALISATIONS_AS_TEXT)))
def test_a_known_realisation_by_hash_reads_the_same(text: str, run: str) -> None:
    """Nix 2.34 reads a `RegisterDrvOutput` realisation as one string of JSON (`common-protocol.cc:50`)."""
    case = Case(frame(enc(text)), V38, frozenset())

    def read(source: Give | Numbers) -> tuple[object, ...]:
        realisation = STORE.read_realisation_wire(source, case.version, [])
        return (
            realisation.id().to_string(),
            STORE.print_store_path(realisation.out_path()),
            tuple(sorted(map(_signature, realisation.signatures()))),
        )

    def fields(entry: build_trace.BuildTraceEntry) -> tuple[object, ...]:
        return (entry.key.to_string(), str(entry.value.out_path), tuple(sorted(entry.value.signatures)))

    ours = pynixd_by_hash(case, build_trace.parse_build_trace_entry, fields)
    _json_verdict(ours, nix_by_hash(case, read))
    if text == REALISATIONS_AS_TEXT[0]:
        assert isinstance(ours, Read), ours


SINGLE_PATH: dict[str, type[WireRequest]] = {
    "IsValidPath": IsValidPathRequest,
    "QueryReferrers": QueryReferrersRequest,
    "EnsurePath": EnsurePathRequest,
    "AddTempRoot": AddTempRootRequest,
    "QuerySubstitutablePathInfo": QuerySubstitutablePathInfoRequest,
    "QueryPathInfo": QueryPathInfoRequest,
    "QueryValidDerivers": QueryValidDeriversRequest,
    "NarFromPath": NarFromPathRequest,
    "QueryDerivationOutputMap": QueryDerivationOutputMapRequest,
}
"""The requests that start with one `Serialise<StorePath>` and read nothing more before `startWork`."""
ONE_PATH = [*STORE_PATHS, f"{DRV}/", f"/nix/store/{'e' * 32}-x", f"/nix/store/{'a' * 32}-\udcff"]


def _skip_unaskable(path: str) -> None:
    """Skip a store path this lane's Nix cannot be asked to read."""
    if EMPTY_PATH_ABORTS and not path:
        pytest.skip("Nix 2.34's `canonPath` asserts on an empty path")
    if skips_the_dash(path):
        pytest.skip("the NIX-DEFECT of `check_base`: this Nix reads a hash with no `-` after it")


def _store_path_case(path: str) -> Case:
    _skip_unaskable(path)
    return Case(frame(enc(path)), V38, frozenset())


def nix_store_path(source: Give | Numbers) -> str:
    return str(STORE.print_store_path(STORE.read_store_path_wire(source, V38, [])))


def _the_path(r: Any) -> tuple[object, ...]:  # Any: nine request types, each with its own `path` field
    return (str(r.path),)


def _the_paths(r: Any) -> tuple[object, ...]:  # Any: three request types, each with its own `paths` field
    return (tuple(sorted(str(p) for p in r.paths)),)


def _the_text(r: Any) -> tuple[object, ...]:  # Any: two request types, each with its own `path` string
    return (enc(r.path),)


@every_lane
@pytest.mark.parametrize("op", SINGLE_PATH)
@pytest.mark.parametrize("path", ONE_PATH)
def test_a_single_path_request_reads_the_same(op: str, path: str, run: str) -> None:
    """Each reads `Serialise<StorePath>`, `parseStorePath` of a string, before `startWork` (`daemon.cc`)."""
    case = _store_path_case(path)
    ours = _both_codecs(case, SINGLE_PATH[op], _the_path)
    _same_verdict(ours, nix(case, lambda source: (nix_store_path(source),), Numbers))
    if path == GOOD:
        assert isinstance(ours, Read), ours


PATH_SETS: dict[str, type[WireRequest]] = {
    "QuerySubstitutablePaths": QuerySubstitutablePathsRequest,
    "AddTempRoots": AddTempRootsRequest,
    "QueryPathInfos": QueryPathInfosRequest,
}
"""The requests that carry one `Serialise<StorePathSet>`. `AddTempRoots` and `QueryPathInfos` are Determinate's."""
SETS = {
    "two": [frame(2), frame(enc(DRV)), frame(enc(GOOD))],
    "repeated": [frame(2), frame(enc(GOOD)), frame(enc(GOOD))],
    "none": [frame(0)],
    "bad": [frame(2), frame(enc(GOOD)), frame(enc(f"/other/{'a' * 32}-x"))],
    "short": [frame(1), frame(enc(f"/nix/store/{'a' * 31}-x"))],
    "cut": [frame(2), frame(enc(GOOD))],
    "count-2^32": [frame(1 << 32)],
}


@every_lane
@pytest.mark.parametrize("op", PATH_SETS)
@pytest.mark.parametrize("data", SETS.values(), ids=SETS)
def test_a_path_set_request_reads_the_same(op: str, data: list[bytes], run: str) -> None:
    case = Case(b"".join(data), V38, frozenset())

    def read(source: Give | Numbers) -> tuple[object, ...]:
        return (tuple(sorted(STORE.print_store_path(p) for p in STORE.read_store_paths_wire(source, V38, []))),)

    ours = _both_codecs(case, PATH_SETS[op], _the_paths)
    _same_verdict(ours, nix(case, read, Numbers))
    if data is SETS["two"]:
        assert isinstance(ours, Read), ours


SIGNATURE_SETS: dict[str, list[str]] = {
    "one": [SIG],
    "none": [],
    "repeated": [SIG, SIG],
    **{f"bad-{i}": [SIG, s] for i, s in enumerate(SIGNATURES[1:])},
}


@every_lane
@pytest.mark.parametrize("path", [GOOD, f"/other/{'a' * 32}-x"])
@pytest.mark.parametrize("sigs", SIGNATURE_SETS.values(), ids=SIGNATURE_SETS)
def test_an_add_signatures_reads_the_same(path: str, sigs: list[str], run: str) -> None:
    """`AddSignatures` reads a store path, then `Serialise<std::set<Signature>>` (`daemon.cc:986`)."""
    case = Case(b"".join(map(frame, [enc(path), len(sigs), *map(enc, sigs)])), V38, frozenset())

    def read(source: Give | Numbers) -> tuple[object, ...]:
        store_path = nix_store_path(source)
        return (store_path, tuple(sorted(map(_signature, STORE.read_signatures_wire(source, V38, [])))))

    ours = _both_codecs(case, AddSignaturesRequest, lambda r: (str(r.path), tuple(sorted(r.sigs))))
    _same_verdict(ours, nix(case, read, Numbers))
    if path == GOOD and sigs is SIGNATURE_SETS["one"]:
        assert isinstance(ours, Read), ours


SHA256 = "1" * 52
"""A SHA-256 hash in Nix32. Its first digit holds the top bit alone, so a `z` there overflows."""
ADDRESS = f"fixed:r:sha256:{SHA256}"
ADDRESSES = [
    "",
    ADDRESS,
    f"text:sha256:{SHA256}",
    "fixed:sha256:" + "ab" * 32,
    "fixed:r:sha256:" + base64.b64encode(bytes(32)).decode(),
    "fixed:git:sha1:" + "1" * 32,
    "fixed:r:md5:" + "1" * 26,
    "text:sha1:" + "1" * 32,
    f"fixed:r:sha256:{SHA256[1:]}",
    f"fixed:r:sha256:z{SHA256[1:]}",
    "fixed:r:sha256",
    "fixed:sha256-" + base64.b64encode(bytes(32)).decode(),
    "nonsense",
]
"""Content addresses as `QuerySubstitutablePathInfos` sends them: Nix renders each in Nix32 (`common-protocol.cc`)."""
GIT = frozenset({"git-hashing"})


def _ca_map_tokens(entries: Sequence[tuple[str, str]]) -> list[bytes | int]:
    return [len(entries), *(enc(text) for entry in entries for text in entry)]


def nix_ca_map(source: Give | Numbers) -> tuple[object, ...]:
    paths = STORE.read_store_path_ca_map_wire(source, V38, [])
    read = ((str(STORE.print_store_path(p)), None if ca is None else ca.render()) for p, ca in paths.items())
    return (tuple(sorted(read)),)


def _ca_map_fields(r: QuerySubstitutablePathInfosRequest) -> tuple[object, ...]:
    return (tuple(sorted((str(p), str(ca) or None) for p, ca in r.paths.items())),)


def _compare_ca_map(case: Case, source_type: type[Give | Numbers] = Give) -> Read | Refusal:
    """pynixd's verdict, after Nix's agrees with it. pynixd reads in Nix's order, so its refusal says what Nix meets
    first."""
    ours = _both_codecs(case, QuerySubstitutablePathInfosRequest, _ca_map_fields)
    if isinstance(ours, Refusal) and ours.longest in TOO_BIG:
        reject()
    if isinstance(ours, Refusal) and ours.master_only:
        # Nix is not asked, as in `compare`: it reads on past where pynixd stopped, and Nix 2.34 aborts on an empty path.
        return ours
    if not CHECKS_THE_DASH and isinstance(ours, Refusal) and NO_DASH in ours.why:
        return ours
    _same_verdict(ours, nix(case, nix_ca_map, source_type))
    return ours


KNOWN_CA_MAPS: dict[str, list[tuple[str, str]]] = {
    "one": [(GOOD, ADDRESS)],
    "none": [],
    "two": [(GOOD, ""), (DRV, ADDRESS)],
    "repeated": [(GOOD, ADDRESS), (GOOD, "")],
    **{f"address-{i}": [(GOOD, a)] for i, a in enumerate(ADDRESSES)},
    **{f"path-{i}": [(GOOD, ""), (p, ADDRESS)] for i, p in enumerate(STORE_PATHS[2:])},
}


@every_lane
@pytest.mark.parametrize("features", [frozenset(), GIT], ids=["no-xp", "git-hashing"])
@pytest.mark.parametrize("entries", KNOWN_CA_MAPS.values(), ids=KNOWN_CA_MAPS)
def test_a_path_ca_map_reads_the_same(entries: list[tuple[str, str]], features: frozenset[str], run: str) -> None:
    """`QuerySubstitutablePathInfos` reads `Serialise<StorePathCAMap>` (`daemon.cc`): a count, then each path and its
    content address, `ContentAddress::parseOpt`. A path sent twice keeps the address sent last.

    No path is skipped: `_compare_ca_map` must itself keep from Nix a path that ends the process."""
    ours = _compare_ca_map(Case(b"".join(map(frame, _ca_map_tokens(entries))), V38, features), Numbers)
    if entries is KNOWN_CA_MAPS["one"]:
        assert isinstance(ours, Read), ours


@every_lane
@pytest.mark.parametrize("cut", [1, 9, 17])
def test_a_cut_path_ca_map_reads_the_same(cut: int, run: str) -> None:
    data = b"".join(map(frame, _ca_map_tokens([(GOOD, ADDRESS)])))
    assert isinstance(_compare_ca_map(Case(data[:-cut], V38, frozenset()), Numbers), Refusal)


@st.composite
def path_ca_maps(draw: st.DrawFn) -> Case:
    """Paths and content addresses, mutated."""
    paths = st.sampled_from([*STORE_PATHS, DRV])
    entries = draw(st.lists(st.tuples(paths, st.sampled_from(ADDRESSES)), max_size=3))
    pieces = st.one_of(st.sampled_from(SMALL), st.sampled_from([*STORE_PATHS, *ADDRESSES]).map(enc))
    return Case(_mutated(draw, _ca_map_tokens(entries), pieces), V38, draw(st.sampled_from([frozenset(), GIT])))


@STANDARD
@given(case=path_ca_maps())
def test_a_path_ca_map_reads_the_same_sample(case: Case) -> None:
    _compare_ca_map(case)


@pytest.mark.extended
@pytest.mark.no_profile  # The profile of a long hypothesis run takes minutes to render (nixidae/nixidae#1769).
@settings(EXTENDED, max_examples=2000)
@given(case=path_ca_maps())
def test_a_path_ca_map_reads_the_same_extended(case: Case) -> None:
    _compare_ca_map(case)


TEXTS = ["", "abc", "\udcff", "a\0b", "/tmp/r"]


@every_lane
@pytest.mark.parametrize("op", [QueryPathFromHashPartRequest, AddIndirectRootRequest], ids=["hash-part", "indirect"])
@pytest.mark.parametrize("text", TEXTS)
def test_a_string_request_reads_the_same(op: type[WireRequest], text: str, run: str) -> None:
    """`QueryPathFromHashPart` and `AddIndirectRoot` read one string, `readString`, and check nothing before
    `startWork`; `AddIndirectRoot` then takes `absPath` of it."""
    case = Case(frame(enc(text)), V38, frozenset())
    ours = _both_codecs(case, op, _the_text)
    assert ours == nix(case, lambda source: (huggorm.read_string(source),), Numbers)


FIXED_DRV = _derivation([("out", FIXED, "r:sha256", HEX)], [], [], [])
"""A derivation whose one output is fixed: its path holds the derivation's name, `NAME`."""
NAMED = f"/nix/store/{'b' * 32}-{NAME}.drv"
BUILD_DERIVATIONS = {
    "good": [enc(NAMED), *FIXED_DRV, 0],
    "check": [enc(NAMED), *FIXED_DRV, 2],
    "other-name": [enc(DRV), *FIXED_DRV, 0],
    "no-drv": [enc(f"/nix/store/{'b' * 32}-{NAME}"), *FIXED_DRV, 0],
    "bad-path": [enc(f"/other/{'b' * 32}-{NAME}.drv"), *FIXED_DRV, 0],
    "mode-3": [enc(NAMED), *FIXED_DRV, 3],
    "no-mode": [enc(NAMED), *FIXED_DRV],
}


@every_lane
@pytest.mark.parametrize("tokens", BUILD_DERIVATIONS.values(), ids=BUILD_DERIVATIONS)
def test_a_build_derivation_reads_the_same(tokens: list[bytes | int], run: str) -> None:
    """`BuildDerivation` reads a store path, then the derivation under `nameFromPath` of it, then a mode
    (`daemon.cc:629`). The derivation's own reader is compared in `test_parse_wire_derivation`."""
    case = Case(b"".join(map(frame, tokens)), V38, frozenset())

    def read(source: Give | Numbers) -> tuple[object, ...]:
        path = STORE.read_store_path_wire(source, V38, [])
        drv = STORE.read_derivation_wire(source, huggorm.derivation_name_from_path(path))
        mode = STORE.read_build_mode_wire(source, V38, [])
        return (STORE.print_store_path(path), tuple(sorted(drv.outputs())), drv.builder(), str(mode))

    def fields(r: BuildDerivationRequest) -> tuple[object, ...]:
        return (str(r.drv_path), tuple(sorted(r.derivation.outputs)), r.derivation.builder, r.build_mode.name.lower())

    ours = _both_codecs(case, BuildDerivationRequest, fields)
    if tokens is BUILD_DERIVATIONS["good"]:
        assert isinstance(ours, Read), ours
    if (
        not MASTER_READER
        and isinstance(ours, Refusal)
        and ours.why.endswith("which does not match its content address")
    ):
        # The NIX-DEFECT of `check_output`: this lane reads a fixed output under another name, which master refuses.
        # pynixd refuses as master does; `test_parse_wire_derivation` holds the rest of that rule.
        return
    _same_verdict(ours, nix(case, read, Numbers))
